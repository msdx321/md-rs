use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Context;
use grammers_client::Client;
use grammers_mtsender::InvocationError;
use grammers_session::types::PeerRef;
use indicatif::MultiProgress;
use log::{debug, error, info, trace, warn};
use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};
use tokio::sync::Mutex;
use tokio::task::JoinSet;

use crate::runtime::download_slots::DownloadSlots;
use crate::telegram::api::{ApiState, ChatScanReport, ScanReport};
use crate::telegram::config::{ChatConfig, Config};
use crate::telegram::downloader::paths::media_key;
use crate::telegram::downloader::{
    download_media_inner, file_extension_value, media_duration_value, media_file_name_value,
    media_file_size_value, media_matches_config, media_resolution_value, media_type_value,
    message_date_value,
};
use crate::telegram::filter::{Parser, Value, VarLookup};
use crate::telegram::storage::ChatData;

use super::shutdown::{Shutdown, sleep_cancellable, wait_paused};
use super::state::{persist_state, sync_retry_set};

const ITER_ERROR_RETRY_LIMIT: u32 = 3;
const RETRY_FETCH_BATCH_SIZE: usize = 100;

/// Outcome of scanning one chat.
///
/// `completed` is false when the scan was interrupted or errored. `advance_cursor`
/// is true only when the full message range was scanned without error (and not
/// aborted by process shutdown), so unseen messages are never skipped.
struct ChatOutcome {
    completed: bool,
    advance_cursor: bool,
    last_id: i32,
    error: Option<String>,
    report: ChatScanReport,
}

pub(super) struct DownloadRuntime {
    pub(super) file_ids: Arc<Mutex<HashMap<String, u64>>>,
    pub(super) downloads: Arc<DownloadSlots>,
    pub(super) mp: Arc<MultiProgress>,
    pub(super) web_state: Arc<ApiState>,
}

/// Counters for the per-chat scan summary, updated by spawned download tasks.
#[derive(Default)]
struct ChatStats {
    scanned: AtomicU64,
    downloaded: AtomicU64,
    skipped: AtomicU64,
    failed: AtomicU64,
}

/// Downloads of a chat whose scan has finished, still running in the shared
/// slot pool while the next chat is scanned.
struct PendingChat<'a> {
    chat_cfg: &'a ChatConfig,
    live_retry: Arc<Mutex<HashSet<i32>>>,
    scan: ChatScan,
}

/// Run one scan pass over every configured chat.
///
/// Returns `true` if the whole cycle ran to completion, `false` if it was cut
/// short by shutdown. In either case `data_chats` is left holding the live
/// retry sets, which `run_downloader` persists immediately after this returns.
///
/// A chat's remaining downloads overlap the next chat's scan so free slots
/// are refilled; its cursor becomes durable once those downloads drain.
pub(super) async fn run_check_cycle(
    client: &Client,
    cfg: &mut Config,
    runtime: &DownloadRuntime,
    data_chats: &mut HashMap<String, ChatData>,
    shutdown: &Shutdown,
    report: &mut ScanReport,
) -> anyhow::Result<bool> {
    let chats = cfg.chat.clone();
    let mut dialogs = DialogLookup::new(client);
    let mut pending: Option<PendingChat> = None;
    let mut completed = true;
    for chat_cfg in &chats {
        if shutdown.is_cancelled() {
            completed = false;
            break;
        }
        let chat_id = chat_cfg.chat_id.clone();
        // Retry ids live in SQLite (data_chats). The scan mutates this set
        // in place as downloads succeed or fail, so an interrupt still leaves a
        // correct resume set behind.
        let old_retry: HashSet<i32> = data_chats
            .get(&chat_id)
            .map(|dc| dc.ids_to_retry.iter().copied().collect())
            .unwrap_or_default();
        let live_retry = Arc::new(Mutex::new(old_retry));

        let scanned = process_chat(
            client,
            cfg,
            chat_cfg,
            data_chats
                .get(&chat_id)
                .map_or(0, |data| data.last_read_message_id),
            live_retry.clone(),
            runtime,
            shutdown,
            &mut dialogs,
        )
        .await;
        let (previous, error) = match scanned {
            Ok(scan) => (
                pending.replace(PendingChat {
                    chat_cfg,
                    live_retry: live_retry.clone(),
                    scan,
                }),
                None,
            ),
            Err(e) => (pending.take(), Some(e)),
        };
        if let Some(previous) = previous {
            match finish_chat(runtime, data_chats, shutdown, report, previous).await {
                Ok(done) => completed &= done,
                Err(error) => {
                    // Never abort a running chat's transfers by dropping them.
                    if let Some(current) = pending.take() {
                        let chat_id = &current.chat_cfg.chat_id;
                        drain_chat(current.chat_cfg, current.scan, shutdown).await;
                        sync_retry_set(data_chats, chat_id, &current.live_retry).await;
                    }
                    return Err(error);
                }
            }
        }
        if let Some(e) = error {
            report.chats.push(ChatScanReport {
                chat_id: chat_id.clone(),
                error: Some(format!("{e:#}")),
                ..ChatScanReport::default()
            });
            // A real error (peer resolution, etc.). Still flush the live
            // retry set so partial progress survives, then keep going unless
            // we were also asked to shut down.
            sync_retry_set(data_chats, &chat_id, &live_retry).await;
            error!("chat {chat_id}: {e:#}");
            completed &= !shutdown.is_cancelled();
        }
        if !completed {
            break;
        }
    }
    if let Some(last) = pending.take() {
        completed &= finish_chat(runtime, data_chats, shutdown, report, last).await?;
    }
    // Only once no transfer can be between creating its directory and file.
    super::temp::clean_empty_dirs(&cfg.temp_path).await;
    Ok(completed)
}

/// Drain one chat's downloads and record its outcome. Returns `false` when
/// the scan was interrupted and the cycle must stop.
async fn finish_chat(
    runtime: &DownloadRuntime,
    data_chats: &mut HashMap<String, ChatData>,
    shutdown: &Shutdown,
    report: &mut ScanReport,
    pending: PendingChat<'_>,
) -> anyhow::Result<bool> {
    let PendingChat {
        chat_cfg,
        live_retry,
        scan,
    } = pending;
    let chat_id = &chat_cfg.chat_id;
    let outcome = drain_chat(chat_cfg, scan, shutdown).await;
    report.chats.push(outcome.report);
    sync_retry_set(data_chats, chat_id, &live_retry).await;

    if outcome.advance_cursor
        && let Some(data) = data_chats.get_mut(chat_id)
    {
        data.last_read_message_id = data.last_read_message_id.max(outcome.last_id);
    }
    if outcome.advance_cursor || outcome.error.is_some() {
        // The cursor and drained retry IDs must become durable together.
        persist_state(
            &runtime.web_state.database,
            &runtime.file_ids,
            data_chats,
            runtime.web_state.history_cutoff(),
        )
        .await?;
    }
    if let Some(err) = &outcome.error {
        error!("chat {chat_id}: {err}");
        Ok(!shutdown.is_cancelled())
    } else if outcome.completed {
        debug!(
            "chat {chat_id}: scan complete - last_read advanced to {}, {} id(s) pending retry",
            outcome.last_id,
            data_chats
                .get(chat_id)
                .map(|d| d.ids_to_retry.len())
                .unwrap_or(0)
        );
        Ok(true)
    } else {
        info!(
            "chat {chat_id}: scan interrupted at msg {} - {}",
            outcome.last_id,
            if outcome.advance_cursor {
                "cursor advanced past cancelled batch"
            } else {
                "state preserved for resume"
            }
        );
        Ok(false)
    }
}

/// A finished message scan whose downloads may still be running.
struct ChatScan {
    tasks: JoinSet<()>,
    stats: Arc<ChatStats>,
    last_read_message_id: i32,
    last_id: i32,
    scan_completed: bool,
    error: Option<anyhow::Error>,
}

#[allow(clippy::too_many_arguments)]
async fn process_chat(
    client: &Client,
    cfg: &Config,
    chat_cfg: &ChatConfig,
    last_read_message_id: i32,
    live_retry: Arc<Mutex<HashSet<i32>>>,
    runtime: &DownloadRuntime,
    shutdown: &Shutdown,
    dialogs: &mut DialogLookup,
) -> anyhow::Result<ChatScan> {
    let mut outstanding_retries: HashSet<i32> = {
        let mut live = live_retry.lock().await;
        live.retain(|&id| id > 0);
        live.clone()
    };
    let mut last_id = last_read_message_id;
    let stats = Arc::new(ChatStats::default());

    debug!(
        "chat {}: beginning scan (from msg {}, {} id(s) to retry)",
        chat_cfg.chat_id,
        last_id,
        outstanding_retries.len()
    );

    let filter = prepare_filter(chat_cfg);
    if let Some(parser) = &filter {
        parser.validate_filter().map_err(anyhow::Error::msg)?;
    }
    let (peer, channel_name) = resolve_chat(client, &chat_cfg.chat_id, dialogs).await?;
    if let Some(name) = channel_name {
        runtime
            .web_state
            .set_channel_name(&chat_cfg.chat_id, &name)
            .await;
    }

    let mut messages = client.iter_messages(peer);

    let task_cfg = Arc::new(cfg.clone());
    let mut tasks = JoinSet::new();
    let mut history_finished = false;
    let mut scan_error: Option<anyhow::Error> = None;
    let mut iter_errors: u32 = 0;

    loop {
        if shutdown.is_cancelled() {
            break;
        }
        if !wait_paused(&runtime.web_state, shutdown).await {
            break;
        }

        let msg = tokio::select! {
            r = messages.next() => match r {
                Ok(Some(m)) => {
                    iter_errors = 0;
                    m
                }
                Ok(None) => {
                    history_finished = true;
                    break;
                }
                Err(e) => match classify_iter_error(&e) {
                    IterErrorAction::FloodWait(secs) => {
                        warn!(
                            "chat {}: FLOOD_WAIT - sleeping {secs}s ({e:#})",
                            chat_cfg.chat_id
                        );
                        if sleep_cancellable(shutdown, Duration::from_secs(secs)).await {
                            break;
                        }
                        continue;
                    }
                    IterErrorAction::Fail => {
                        warn!("chat {}: message scan failed: {e:#}", chat_cfg.chat_id);
                        scan_error = Some(e.into());
                        break;
                    }
                    IterErrorAction::Retry => {
                        iter_errors += 1;
                        if iter_errors >= ITER_ERROR_RETRY_LIMIT {
                            warn!("chat {}: message scan failed: {e:#}", chat_cfg.chat_id);
                            scan_error = Some(e.into());
                            break;
                        }
                        let secs = u64::from(iter_errors);
                        warn!(
                            "chat {}: iterator error ({iter_errors}/{ITER_ERROR_RETRY_LIMIT}) - sleeping {secs}s: {e:#}",
                            chat_cfg.chat_id
                        );
                        if sleep_cancellable(shutdown, Duration::from_secs(secs)).await {
                            break;
                        }
                        continue;
                    }
                },
            },
            _ = shutdown.cancelled() => break,
        };

        stats.scanned.fetch_add(1, Ordering::Relaxed);
        let msg_id = msg.id();

        if msg_id <= last_read_message_id {
            history_finished = true;
            break;
        }

        let was_retry = outstanding_retries.remove(&msg_id);
        if msg_id > last_id {
            last_id = msg_id;
        }

        match enqueue_message(
            client,
            &task_cfg,
            &chat_cfg.chat_id,
            msg,
            was_retry,
            filter.as_ref(),
            &live_retry,
            &stats,
            runtime,
            shutdown,
            &mut tasks,
        )
        .await
        {
            Ok(true) => {}
            Ok(false) => break,
            Err(error) => {
                scan_error = Some(error);
                break;
            }
        }
    }

    let mut retries_finished = history_finished && scan_error.is_none();
    if retries_finished && !outstanding_retries.is_empty() {
        let mut remaining: Vec<i32> = outstanding_retries.into_iter().collect();
        remaining.sort_unstable_by(|a, b| b.cmp(a));
        for batch in remaining.chunks(RETRY_FETCH_BATCH_SIZE) {
            if shutdown.is_cancelled() || !wait_paused(&runtime.web_state, shutdown).await {
                retries_finished = false;
                break;
            }
            let fetched =
                match fetch_retry_batch(client, peer, batch, &chat_cfg.chat_id, shutdown).await {
                    Ok(Some(fetched)) => fetched,
                    Ok(None) => {
                        retries_finished = false;
                        break;
                    }
                    Err(e) => {
                        scan_error = Some(e);
                        retries_finished = false;
                        break;
                    }
                };
            debug_assert_eq!(fetched.len(), batch.len());
            let mut live_messages = Vec::new();
            let mut missing = Vec::new();
            for (&id, slot) in batch.iter().zip(fetched) {
                match slot {
                    Some(msg)
                        if !matches!(msg.raw, grammers_client::tl::enums::Message::Empty(_)) =>
                    {
                        live_messages.push(msg);
                    }
                    _ => missing.push(id),
                }
            }
            if !missing.is_empty() {
                let mut live = live_retry.lock().await;
                for id in &missing {
                    live.remove(id);
                }
                debug!(
                    "chat {}: pruned {} deleted or missing retry id(s)",
                    chat_cfg.chat_id,
                    missing.len()
                );
            }
            for msg in live_messages {
                if shutdown.is_cancelled() || !wait_paused(&runtime.web_state, shutdown).await {
                    retries_finished = false;
                    break;
                }
                stats.scanned.fetch_add(1, Ordering::Relaxed);
                match enqueue_message(
                    client,
                    &task_cfg,
                    &chat_cfg.chat_id,
                    msg,
                    true,
                    filter.as_ref(),
                    &live_retry,
                    &stats,
                    runtime,
                    shutdown,
                    &mut tasks,
                )
                .await
                {
                    Ok(true) => continue,
                    Ok(false) => {}
                    Err(error) => scan_error = Some(error),
                }
                retries_finished = false;
                break;
            }
            if !retries_finished {
                break;
            }
        }
    }

    let scan_completed = history_finished && retries_finished && scan_error.is_none();
    Ok(ChatScan {
        tasks,
        stats,
        last_read_message_id,
        last_id,
        scan_completed,
        error: scan_error,
    })
}

#[allow(clippy::too_many_arguments)]
async fn enqueue_message(
    client: &Client,
    task_cfg: &Arc<Config>,
    chat_id: &str,
    msg: grammers_client::message::Message,
    was_retry: bool,
    filter: Option<&Parser>,
    live_retry: &Arc<Mutex<HashSet<i32>>>,
    stats: &Arc<ChatStats>,
    runtime: &DownloadRuntime,
    shutdown: &Shutdown,
    tasks: &mut JoinSet<()>,
) -> anyhow::Result<bool> {
    let msg_id = msg.id();
    let Some(media) = msg.media() else {
        if was_retry {
            live_retry.lock().await.remove(&msg_id);
        }
        return Ok(true);
    };
    if !media_matches_config(&media, task_cfg) {
        trace!("chat={chat_id} msg={msg_id}: media type not in config, skipped");
        if was_retry {
            live_retry.lock().await.remove(&msg_id);
        }
        return Ok(true);
    }

    if let Some(parser) = filter
        && !matches!(
            parser
                .parse(&MessageVars(&msg))
                .map_err(anyhow::Error::msg)
                .with_context(|| format!("filter failed for message {msg_id}"))?,
            Value::Bool(true)
        )
    {
        trace!("chat={chat_id} msg={msg_id}: filtered out");
        if was_retry {
            live_retry.lock().await.remove(&msg_id);
        }
        return Ok(true);
    }

    let Some(permit) = runtime
        .downloads
        .acquire(
            Some(&media_key(&media)),
            || Some(task_cfg.max_download_task),
            shutdown.cancelled(),
        )
        .await
    else {
        return Ok(false);
    };

    let client = client.clone();
    let cfg = Arc::clone(task_cfg);
    let file_ids = runtime.file_ids.clone();
    let live_retry = live_retry.clone();
    let stats = stats.clone();
    let shutdown = shutdown.clone();
    let mp = runtime.mp.clone();
    let web_state = runtime.web_state.clone();
    let chat_id = chat_id.to_string();
    tasks.spawn(async move {
        let _permit = permit;
        match download_media_inner(
            &client,
            &msg,
            &cfg,
            &file_ids,
            mp.as_ref(),
            &web_state,
            &shutdown,
        )
        .await
        {
            Ok(true) => {
                stats.downloaded.fetch_add(1, Ordering::Relaxed);
                live_retry.lock().await.remove(&msg.id());
            }
            Ok(false) => {
                stats.skipped.fetch_add(1, Ordering::Relaxed);
                live_retry.lock().await.remove(&msg.id());
            }
            Err(e) => {
                if shutdown.is_cancelled() {
                    debug!(
                        "chat={chat_id} msg={}: interrupted - kept for resume",
                        msg.id()
                    );
                } else {
                    error!("chat={chat_id} msg={}: download failed - {e:#}", msg.id());
                    stats.failed.fetch_add(1, Ordering::Relaxed);
                    live_retry.lock().await.insert(msg.id());
                }
            }
        }
    });
    drain_finished_tasks(tasks);
    Ok(true)
}

async fn fetch_retry_batch(
    client: &Client,
    peer: PeerRef,
    batch: &[i32],
    chat_id: &str,
    shutdown: &Shutdown,
) -> anyhow::Result<Option<Vec<Option<grammers_client::message::Message>>>> {
    let mut errors: u32 = 0;
    loop {
        if shutdown.is_cancelled() {
            return Ok(None);
        }
        let fetched = tokio::select! {
            r = client.get_messages_by_id(peer, batch) => r,
            _ = shutdown.cancelled() => return Ok(None),
        };
        match fetched {
            Ok(messages) => return Ok(Some(messages)),
            Err(e) => match classify_iter_error(&e) {
                IterErrorAction::FloodWait(secs) => {
                    warn!("chat {chat_id}: FLOOD_WAIT fetching retries - sleeping {secs}s ({e:#})");
                    if sleep_cancellable(shutdown, Duration::from_secs(secs)).await {
                        return Ok(None);
                    }
                }
                IterErrorAction::Fail => return Err(e.into()),
                IterErrorAction::Retry => {
                    errors += 1;
                    if errors >= ITER_ERROR_RETRY_LIMIT {
                        return Err(e.into());
                    }
                    let secs = u64::from(errors);
                    warn!(
                        "chat {chat_id}: retry fetch error ({errors}/{ITER_ERROR_RETRY_LIMIT}) - sleeping {secs}s: {e:#}"
                    );
                    if sleep_cancellable(shutdown, Duration::from_secs(secs)).await {
                        return Ok(None);
                    }
                }
            },
        }
    }
}

enum IterErrorAction {
    FloodWait(u64),
    Retry,
    Fail,
}

fn classify_iter_error(err: &InvocationError) -> IterErrorAction {
    match err {
        InvocationError::Rpc(rpc) if rpc.code == 420 || rpc.is("FLOOD_WAIT*") => {
            let secs = rpc.value.filter(|&v| v > 0).map(u64::from).unwrap_or(60);
            IterErrorAction::FloodWait(secs)
        }
        // Client, auth, and permission errors (4xx except 420) are permanent.
        InvocationError::Rpc(rpc) if (400..500).contains(&rpc.code) => IterErrorAction::Fail,
        // Session, runner shutdown, invalid DC, and auth failures will not recover via retry.
        InvocationError::Session(_)
        | InvocationError::Dropped(_)
        | InvocationError::InvalidDc
        | InvocationError::Authentication(_) => IterErrorAction::Fail,
        // 5xx RPC, I/O, transport, and deserialize errors get bounded retries.
        InvocationError::Rpc(_)
        | InvocationError::Io(_)
        | InvocationError::Transport(_)
        | InvocationError::Deserialize(_) => IterErrorAction::Retry,
    }
}

async fn drain_chat(chat_cfg: &ChatConfig, scan: ChatScan, shutdown: &Shutdown) -> ChatOutcome {
    let ChatScan {
        mut tasks,
        stats,
        last_read_message_id,
        last_id,
        scan_completed,
        error,
    } = scan;
    // Process shutdown preserves partial files. User cancellation drains writers
    // cooperatively before the worker deletes their files and checkpoints.
    if shutdown.process_cancelled() {
        tasks.abort_all();
    }
    while let Some(result) = tasks.join_next().await {
        match result {
            Ok(()) => {}
            Err(e) if e.is_cancelled() => {}
            Err(e) => error!("chat={}: download task panicked: {e}", chat_cfg.chat_id),
        }
    }

    let error = error.map(|e| format!("{e:#}"));
    let completed = scan_completed && error.is_none() && !shutdown.is_cancelled();
    // Advance the cursor only when the entire message range was actually scanned.
    // On user cancellation after a completed scan, advancing avoids restarting
    // downloads the user explicitly discarded; on an incomplete scan or process
    // shutdown, keep the prior cursor so unseen messages are revisited next run.
    let advance_cursor = completed
        || (scan_completed
            && error.is_none()
            && shutdown.work_cancelled()
            && !shutdown.process_cancelled());
    let last_id = if advance_cursor {
        last_id
    } else {
        last_read_message_id
    };
    let level = if error.is_some() || stats.failed.load(Ordering::Relaxed) > 0 {
        log::Level::Warn
    } else if stats.downloaded.load(Ordering::Relaxed) > 0 || !completed {
        log::Level::Info
    } else {
        log::Level::Debug
    };
    log::log!(
        level,
        "chat {}: scanned {} msg(s) - downloaded {}, skipped {}, failed {}, last_id={}{}",
        chat_cfg.chat_id,
        stats.scanned.load(Ordering::Relaxed),
        stats.downloaded.load(Ordering::Relaxed),
        stats.skipped.load(Ordering::Relaxed),
        stats.failed.load(Ordering::Relaxed),
        last_id,
        if error.is_some() {
            " [error]"
        } else if completed {
            ""
        } else {
            " [interrupted]"
        }
    );

    ChatOutcome {
        completed,
        advance_cursor,
        last_id,
        error: error.clone(),
        report: ChatScanReport {
            chat_id: chat_cfg.chat_id.clone(),
            scanned: stats.scanned.load(Ordering::Relaxed),
            downloaded: stats.downloaded.load(Ordering::Relaxed),
            skipped: stats.skipped.load(Ordering::Relaxed),
            failed: stats.failed.load(Ordering::Relaxed),
            completed,
            error,
        },
    }
}

pub(super) async fn run_message_download(
    client: &Client,
    cfg: &Config,
    runtime: &DownloadRuntime,
    peer: PeerRef,
    message_id: i32,
    shutdown: &Shutdown,
) -> anyhow::Result<()> {
    if !wait_paused(&runtime.web_state, shutdown).await {
        anyhow::bail!("download interrupted");
    }

    let message = client
        .get_messages_by_id(peer, &[message_id])
        .await?
        .into_iter()
        .next()
        .flatten()
        .with_context(|| format!("message {message_id} was not found"))?;
    let media = message
        .media()
        .with_context(|| format!("message {message_id} has no media"))?;
    if !media_matches_config(&media, cfg) {
        anyhow::bail!("message {message_id} media type is disabled by config");
    }

    let _permit = runtime
        .downloads
        .acquire(
            Some(&media_key(&media)),
            || Some(cfg.max_download_task),
            shutdown.cancelled(),
        )
        .await
        .context("download interrupted")?;
    let result = download_media_inner(
        client,
        &message,
        cfg,
        &runtime.file_ids,
        runtime.mp.as_ref(),
        &runtime.web_state,
        shutdown,
    )
    .await;
    super::temp::clean_empty_dirs(&cfg.temp_path).await;
    result.map(|_| ())
}

/// Dialogs read so far, shared by the lookups of one scan cycle. The listing
/// is paged only as far as the requested chat, and never twice per cycle.
pub(crate) struct DialogLookup {
    dialogs: grammers_client::client::DialogIter,
    exhausted: bool,
    seen: HashMap<i64, (PeerRef, Option<String>)>,
}

impl DialogLookup {
    pub(crate) fn new(client: &Client) -> Self {
        Self {
            dialogs: client.iter_dialogs(),
            exhausted: false,
            seen: HashMap::default(),
        }
    }

    async fn find(&mut self, dialog_id: i64) -> anyhow::Result<Option<(PeerRef, Option<String>)>> {
        if let Some(found) = self.seen.get(&dialog_id) {
            return Ok(Some(found.clone()));
        }
        while !self.exhausted {
            let Some(dialog) = self.dialogs.next().await? else {
                self.exhausted = true;
                break;
            };
            let Some(id) = dialog.peer_id().bot_api_dialog_id() else {
                continue;
            };
            let entry = (dialog.peer_ref(), dialog.peer().name().map(str::to_string));
            self.seen.insert(id, entry.clone());
            if id == dialog_id {
                return Ok(Some(entry));
            }
        }
        Ok(None)
    }
}

pub(crate) async fn resolve_chat(
    client: &Client,
    chat_id: &str,
    dialogs: &mut DialogLookup,
) -> anyhow::Result<(PeerRef, Option<String>)> {
    if let Ok(dialog_id) = chat_id.parse::<i64>() {
        return dialogs
            .find(dialog_id)
            .await?
            .with_context(|| format!("chat {chat_id} is not accessible to the signed-in account"));
    }

    let peer = client
        .resolve_username(chat_id)
        .await?
        .context("cannot resolve peer")?;
    let name = peer.name().map(str::to_string);
    let peer = peer
        .to_ref()
        .await
        .map_err(|error| anyhow::anyhow!("{error}"))?
        .context("peer not found")?;
    Ok((peer, name))
}

fn drain_finished_tasks(tasks: &mut JoinSet<()>) {
    while let Some(result) = tasks.try_join_next() {
        match result {
            Ok(()) => {}
            Err(e) if e.is_cancelled() => {}
            Err(e) => error!("download task panicked: {e}"),
        }
    }
}

/// Filter literals are independent of the directory naming format.
fn prepare_filter(chat_cfg: &ChatConfig) -> Option<Parser> {
    chat_cfg.download_filter.as_deref().map(Parser::new)
}

struct MessageVars<'a>(&'a grammers_client::message::Message);

impl VarLookup for MessageVars<'_> {
    fn get_var(&self, name: &str) -> Option<Value> {
        let msg = self.0;
        Some(match name {
            "message_date" => Value::DateTime(message_date_value(msg).naive_utc()),
            "message_id" | "id" => Value::Int(msg.id() as i64),
            "message_caption" | "caption" => Value::Str(msg.text().to_string()),
            "sender_name" => Value::Str(
                msg.peer()
                    .and_then(|p| p.name())
                    .map(str::to_string)
                    .unwrap_or_default(),
            ),
            "sender_id" | "message_thread_id" | "topic_id" => Value::Int(0),
            "reply_to_message_id" => Value::Int(msg.reply_to_message_id().unwrap_or(0) as i64),
            "media_type" => Value::Str(media_type_value(msg)),
            "file_extension" => Value::Str(file_extension_value(msg)),
            "media_file_name" | "file_name" => Value::Str(media_file_name_value(msg)),
            "media_file_size" | "file_size" => Value::Int(media_file_size_value(msg)),
            "media_duration" => Value::Int(media_duration_value(msg)),
            "media_width" => Value::Int(media_resolution_value(msg).0),
            "media_height" => Value::Int(media_resolution_value(msg).1),
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filter_preparation_preserves_timestamps_independent_of_directory_format() {
        let boundary = chrono::NaiveDate::from_ymd_opt(2024, 2, 29)
            .unwrap()
            .and_hms_opt(12, 34, 56)
            .unwrap();
        for cfg in [
            Config::default(),
            Config {
                date_format: "%Y/%m".into(),
                ..Config::default()
            },
            Config {
                date_format: "%Y-%m-%d".into(),
                ..Config::default()
            },
        ] {
            let cfg = Config {
                chat: vec![ChatConfig {
                    chat_id: "fixture".into(),
                    download_filter: Some("message_date >= 2024-02-29 12:34:56".into()),
                }],
                ..cfg
            };
            let parser = prepare_filter(&cfg.chat[0]).unwrap();
            for (seconds, expected) in [(-1, false), (0, true), (1, true)] {
                let vars = std::collections::HashMap::from([(
                    "message_date".into(),
                    Value::DateTime(boundary + chrono::Duration::seconds(seconds)),
                )]);
                assert!(
                    matches!(parser.parse(&vars), Ok(Value::Bool(value)) if value == expected),
                    "{}: {seconds}",
                    cfg.date_format
                );
            }
        }
        let chat = ChatConfig {
            chat_id: "fixture".into(),
            download_filter: None,
        };
        assert!(prepare_filter(&chat).is_none());
        let invalid = ChatConfig {
            download_filter: Some("message_date >= 2024-02-30 12:34:56".into()),
            ..chat
        };
        let vars = std::collections::HashMap::<String, Value>::new();
        assert!(prepare_filter(&invalid).unwrap().parse(&vars).is_err());
    }
}
