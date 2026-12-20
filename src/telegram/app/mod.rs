mod auth;
mod cancellation;
pub(crate) mod scan;
pub(crate) mod setup;
mod shutdown;
mod state;
mod temp;

use std::collections::BTreeMap;
use std::sync::{Arc, atomic::Ordering};
use std::time::Instant;

use anyhow::Context;
use grammers_client::Client;
use grammers_mtsender::{ConnectionParams, SenderPool};
use grammers_session::storages::SqliteSession;
use grammers_session::types::PeerRef;
use indicatif::MultiProgress;
use log::{debug, info, warn};
use tokio::sync::{Mutex, mpsc};

use crate::runtime::download_slots::DownloadSlots;
use crate::telegram::api::{ApiState, ChatRequest, ChatTarget, ScanReport};
use crate::telegram::config::{ChatConfig, Config, FILE};
use crate::telegram::flood::FileRetryPolicy;
use crate::telegram::storage::ChatData;

use auth::authorize_web;
use scan::{DownloadRuntime, run_check_cycle};
pub(crate) use shutdown::{Shutdown, sleep_cancellable, wait_paused};
use state::{log_config_summary, log_shutdown_summary, persist_state};

const SESSION_FILE: &str = "sessions/tmd.session";

pub(crate) async fn run_downloader(
    mut cfg: Config,
    web_state: Arc<ApiState>,
    download_rx: &mut mpsc::Receiver<ChatRequest>,
    shutdown: Shutdown,
    schedule: tokio::sync::watch::Receiver<crate::configuration::app::Config>,
) -> anyhow::Result<()> {
    cfg.save_path = schedule.borrow().telegram_download_path.clone();
    cfg.temp_path = schedule.borrow().temp_path.join("telegram");
    web_state.set_status("running").await;

    let data = crate::telegram::storage::load(&web_state.database).await?;
    tokio::fs::create_dir_all(&cfg.save_path).await?;
    tokio::fs::create_dir_all("sessions").await?;

    let session = Arc::new(SqliteSession::open(SESSION_FILE).await?);
    let SenderPool {
        runner,
        handle: pool_handle,
        ..
    } = SenderPool::with_configuration(
        session,
        cfg.api_id,
        ConnectionParams {
            retry_policy: Box::new(FileRetryPolicy),
            ..Default::default()
        },
    );
    let client = Client::new(pool_handle);
    let _runner_handle = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(runner.run()));

    if !client.is_authorized().await.unwrap_or(false) {
        tokio::select! {
            result = authorize_web(&client, &cfg.api_hash, &web_state) => result?,
            _ = shutdown.cancelled() => return Ok(()),
        }
        info!("Session saved to {SESSION_FILE}");
    }
    web_state
        .login_status("ready", "Connected to Telegram")
        .await;
    info!("Authorized - ready");
    match load_channel_names(&client, &cfg.chat).await {
        Ok(names) => web_state.set_channel_names(names).await,
        Err(error) => warn!("cannot load Telegram chat names: {error:#}"),
    }

    let file_ids = Arc::new(Mutex::new(data.downloaded_file_ids));

    let _browse_session = web_state
        .enable_browsing(client.clone(), file_ids.clone())
        .await;

    let mut data_chats = data.chat;

    let concurrency = cfg.max_download_task;
    let downloads = Arc::new(DownloadSlots::new());
    let mp = Arc::new(MultiProgress::new());
    let mut runtime = DownloadRuntime {
        file_ids: file_ids.clone(),
        downloads,
        mp,
        web_state: web_state.clone(),
    };

    log_config_summary(&cfg, &data_chats, concurrency);

    let mut settings_rx = web_state.settings_changed.subscribe();
    let started = Instant::now();
    let mut timer = crate::runtime::schedule::Timer::new(
        schedule.clone(),
        crate::runtime::schedule::Module::Telegram,
    );
    let mut scan_due = None;
    let mut cycle_no: u64 = 0;
    loop {
        if web_state.cancelling.load(Ordering::Relaxed) {
            let _cancellation = web_state.download_cancel.lock().await;
            while download_rx.try_recv().is_ok() {}
            let retained = cancellation::discard_pending(
                &web_state.database,
                &mut data_chats,
                &[&cfg.temp_path, &cfg.save_path],
            )
            .await?;
            temp::clean_empty_dirs(&cfg.temp_path).await;
            persist_state(
                &web_state.database,
                &file_ids,
                &data_chats,
                web_state.history_cutoff(),
            )
            .await?;
            web_state.cancelling.store(false, Ordering::Relaxed);
            web_state
                .set_status(if retained == 0 {
                    "Cancelled. Partial files and retry data deleted."
                } else {
                    "Cancelled. Unsafe legacy partial files/checkpoints retained; see logs."
                })
                .await;
        }
        let work_shutdown = shutdown.with_work(web_state.download_cancel.lock().await.clone());
        if !wait_paused(&web_state, &work_shutdown).await {
            if shutdown.is_cancelled() {
                break;
            }
            if web_state.cancelling.load(Ordering::Relaxed) {
                continue;
            }
            // A cancelled token stays cancelled until Resume. Do not spin while paused.
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = web_state.wait_if_paused() => {},
            }
            continue;
        }
        settings_rx.borrow_and_update();
        // Each scan drains its transfers before returning. A fresh slot pool
        // applies the cycle's capacity without disturbing an active download.
        {
            let _edit = web_state.config_update.lock().await;
            cfg = FILE.load_optional_off_thread().await?.unwrap_or(cfg);
            cfg.save_path = schedule.borrow().telegram_download_path.clone();
            cfg.temp_path = schedule.borrow().temp_path.join("telegram");
            for (chat_id, cursor) in
                crate::telegram::storage::cursors::apply(&web_state.database).await?
            {
                let chat = data_chats
                    .entry(chat_id.clone())
                    .or_insert_with(|| ChatData {
                        chat_id,
                        ..ChatData::default()
                    });
                chat.last_read_message_id = cursor;
            }
        }
        runtime.downloads = Arc::new(DownloadSlots::new());
        tokio::fs::create_dir_all(&cfg.save_path).await?;
        if let Some(trigger) = scan_due.take() {
            cycle_no += 1;
            let cycle_started = Instant::now();
            let mut report = ScanReport {
                trigger,
                started_at: chrono::Utc::now().to_rfc3339(),
                finished_at: None,
                total_chats: cfg.chat.len(),
                chats: Vec::new(),
                stopped: false,
                error: None,
            };
            web_state.start_scan().await;
            let result: anyhow::Result<bool> = async {
                let completed = run_check_cycle(
                    &client,
                    &cfg,
                    &runtime,
                    &mut data_chats,
                    &work_shutdown,
                    &mut report,
                )
                .await?;

                // Persist after full and interrupted cycles before reporting success.
                persist_state(
                    &web_state.database,
                    &file_ids,
                    &data_chats,
                    web_state.history_cutoff(),
                )
                .await?;
                Ok(completed)
            }
            .await;
            report.finished_at = Some(chrono::Utc::now().to_rfc3339());
            report.stopped = work_shutdown.is_cancelled() || matches!(result, Ok(false));
            report.error = result.as_ref().err().map(|error| format!("{error:#}"));
            web_state.prune_history().await;
            web_state.finish_scan(report).await;
            let completed = result?;
            debug!(
                "cycle {cycle_no}: persisted state to SQLite ({} file ids, {} chats pending)",
                file_ids.lock().await.len(),
                data_chats
                    .values()
                    .map(|c| c.ids_to_retry.len())
                    .sum::<usize>()
            );

            if shutdown.is_cancelled() {
                break;
            }
            if !completed || work_shutdown.is_cancelled() {
                continue;
            }
            debug!(
                "cycle {cycle_no} complete in {:.1}s",
                cycle_started.elapsed().as_secs_f64()
            );
            timer.finished();
        }
        web_state.set_schedule(timer.next).await;
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = work_shutdown.cancelled() => continue,
            _ = settings_rx.changed() => {},
            due = timer.tick() => { scan_due = due.then_some("scheduled"); }
            request = download_rx.recv() => {
                cfg = FILE.load_optional_off_thread().await?.unwrap_or(cfg);
            cfg.save_path = schedule.borrow().telegram_download_path.clone();
            cfg.temp_path = schedule.borrow().temp_path.join("telegram");
                runtime.downloads = Arc::new(DownloadSlots::new());
                tokio::fs::create_dir_all(&cfg.save_path).await?;
                match request {
                    Some(ChatRequest::Scan) => { scan_due = Some("manual"); }
                    Some(ChatRequest::Once(target, message_id)) => {
                        let label = match &target {
                            ChatTarget::DialogId(id) => web_state.channel_name(&id.to_string()).await,
                            ChatTarget::Username(username) => web_state.channel_name(username).await,
                            ChatTarget::Invite(_) => None,
                        }
                        .unwrap_or_else(|| target.label());
                        web_state.set_status("running").await;
                        web_state
                            .set_request_status(&format!("Opening message {message_id} from {label}"))
                            .await;
                        match download_message(
                            &client,
                            &cfg,
                            &runtime,
                            target,
                            message_id,
                            &work_shutdown,
                        )
                        .await
                        {
                            Ok(channel_name) => {
                                persist_state(&web_state.database, &file_ids, &data_chats, web_state.history_cutoff()).await?;
                                web_state
                                    .set_request_status(&format!(
                                        "Finished downloading message {message_id} from {channel_name}"
                                    ))
                                    .await;
                            }
                            Err(error) => web_state
                                .set_request_status(&format!(
                                    "Could not download message {message_id} from {label}: {error:#}"
                                ))
                                .await,
                        }
                    }
                    Some(ChatRequest::Subscribe(target)) => {
                        let label = match &target {
                            ChatTarget::DialogId(id) => web_state.channel_name(&id.to_string()).await,
                            ChatTarget::Username(username) => web_state.channel_name(username).await,
                            ChatTarget::Invite(_) => None,
                        }
                        .unwrap_or_else(|| target.label());
                        web_state
                            .set_request_status(&format!("Opening {label}"))
                            .await;
                        match subscribe_chat(&client, &mut cfg, target, &web_state).await {
                            Ok((_, true, channel_name)) => web_state
                                .set_request_status(&format!("Subscribed to {channel_name}"))
                                .await,
                            Ok((_, false, channel_name)) => web_state
                                .set_request_status(&format!("Already subscribed to {channel_name}"))
                                .await,
                            Err(error) => web_state
                                .set_request_status(&format!("Could not subscribe to {label}: {error:#}"))
                                .await,
                        }
                    }
                    None => {}
                }
                web_state.prune_history().await;
            }
        }
        web_state.set_status("running").await;
    }

    web_state.set_status("shutting down").await;
    log_shutdown_summary(&cfg, &data_chats, &file_ids, started).await;
    info!("graceful shutdown complete");
    Ok(())
}

async fn download_message(
    client: &Client,
    cfg: &Config,
    runtime: &DownloadRuntime,
    target: ChatTarget,
    message_id: i32,
    shutdown: &Shutdown,
) -> anyhow::Result<String> {
    let (chat_id, peer, channel_name) = resolve_target(client, target).await?;
    if let Some(name) = &channel_name {
        runtime.web_state.set_channel_name(&chat_id, name).await;
    }
    scan::run_message_download(client, cfg, runtime, peer, message_id, shutdown).await?;
    Ok(channel_name.unwrap_or(chat_id))
}

async fn subscribe_chat(
    client: &Client,
    cfg: &mut Config,
    target: ChatTarget,
    state: &ApiState,
) -> anyhow::Result<(String, bool, String)> {
    if let ChatTarget::Username(username) = &target
        && cfg.chat.iter().any(|chat| chat.chat_id == *username)
    {
        let name = state
            .channel_name(username)
            .await
            .unwrap_or_else(|| username.clone());
        return Ok((username.clone(), false, name));
    }

    let (chat_id, _, channel_name) = resolve_target(client, target).await?;
    let channel_name = channel_name.unwrap_or_else(|| chat_id.clone());
    state.set_channel_name(&chat_id, &channel_name).await;
    let _edit = state.config_update.lock().await;
    let mut next = FILE
        .load_optional_off_thread()
        .await?
        .unwrap_or_else(|| cfg.clone());
    if next.chat.iter().any(|chat| chat.chat_id == chat_id) {
        return Ok((chat_id, false, channel_name));
    }
    next.chat.push(ChatConfig {
        chat_id: chat_id.clone(),
        download_filter: None,
    });
    let next = FILE.save_off_thread(next).await?;
    *cfg = next;
    Ok((chat_id, true, channel_name))
}

async fn load_channel_names(
    client: &Client,
    chats: &[ChatConfig],
) -> anyhow::Result<BTreeMap<String, String>> {
    let wanted: BTreeMap<_, _> = chats
        .iter()
        .map(|chat| {
            (
                chat.chat_id
                    .trim()
                    .trim_start_matches('@')
                    .to_ascii_lowercase(),
                (),
            )
        })
        .collect();
    let mut names = BTreeMap::new();
    if wanted.is_empty() {
        return Ok(names);
    }

    let mut dialogs = client.iter_dialogs();
    while let Some(dialog) = dialogs.next().await? {
        let Some(name) = dialog.peer().name().filter(|name| !name.trim().is_empty()) else {
            continue;
        };
        let name = name.to_string();
        if let Some(id) = dialog.peer_id().bot_api_dialog_id() {
            let id = id.to_string();
            if wanted.contains_key(&id) {
                names.insert(id, name.clone());
            }
        }
        let usernames = dialog
            .peer()
            .username()
            .into_iter()
            .chain(dialog.peer().usernames());
        for username in usernames {
            let username = username.to_ascii_lowercase();
            if wanted.contains_key(&username) {
                names.insert(username, name.clone());
            }
        }
        if names.len() == wanted.len() {
            break;
        }
    }
    Ok(names)
}

async fn resolve_target(
    client: &Client,
    target: ChatTarget,
) -> anyhow::Result<(String, PeerRef, Option<String>)> {
    if let ChatTarget::DialogId(id) = target {
        let chat_id = id.to_string();
        let (peer, name) =
            scan::resolve_chat(client, &chat_id, &mut scan::DialogLookup::new(client)).await?;
        return Ok((chat_id, peer, name));
    }

    let peer = match target {
        ChatTarget::Username(username) => client
            .resolve_username(&username)
            .await?
            .with_context(|| format!("@{username} was not found"))?,
        ChatTarget::Invite(link) => client
            .accept_invite_link(&link)
            .await?
            .context("the invite did not return a chat")?,
        ChatTarget::DialogId(_) => unreachable!(),
    };
    let chat_id = peer.id().to_string();
    let name = peer.name().map(str::to_string);
    let peer = peer
        .to_ref()
        .await
        .map_err(|error| anyhow::anyhow!("{error}"))?
        .context("peer not found")?;
    Ok((chat_id, peer, name))
}

#[cfg(test)]
mod tests {
    use grammers_client::tl;
    use grammers_mtsender::{InvocationError, RpcError};

    use crate::telegram::flood::rpc_wait_secs;

    fn rpc_error(code: i32, message: &str) -> InvocationError {
        InvocationError::Rpc(
            tl::types::RpcError {
                error_code: code,
                error_message: message.into(),
            }
            .into(),
        )
    }

    #[test]
    fn flood_wait_parses_grammers_value_form() {
        use tl::{Identifiable, functions::upload::GetFile};
        let err = InvocationError::Rpc(RpcError {
            code: 420,
            name: "FLOOD_PREMIUM_WAIT".into(),
            caused_by: Some(GetFile::CONSTRUCTOR_ID),
            value: Some(16),
        });
        assert_eq!(rpc_wait_secs(&err), Some(16));
    }

    #[test]
    fn flood_wait_parses_raw_error_type() {
        assert_eq!(rpc_wait_secs(&rpc_error(420, "FLOOD_WAIT_90")), Some(90));
    }

    #[test]
    fn flood_wait_non_flood_error_is_none() {
        assert_eq!(
            rpc_wait_secs(&rpc_error(401, "AUTH_KEY_UNREGISTERED")),
            None
        );
    }

    #[test]
    fn flood_wait_unreadable_defaults_to_60() {
        assert_eq!(rpc_wait_secs(&rpc_error(420, "FLOOD_WAIT")), Some(60));
    }
}
