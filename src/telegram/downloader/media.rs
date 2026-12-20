use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use grammers_client::Client;
use grammers_client::media::{Downloadable, Media};
use grammers_client::message::Message;
use indicatif::{MultiProgress, ProgressBar};
use log::{debug, info, trace, warn};
use rustc_hash::FxHashMap as HashMap;
use tokio::sync::Mutex;

use crate::telegram::api::ApiState;
use crate::telegram::app::scan::fetch_message;
use crate::telegram::app::{Shutdown, sleep_cancellable, wait_paused};
use crate::telegram::config::Config;
use crate::telegram::format::format_byte;

use super::chunks::{download_concurrent, download_unknown_size, is_file_reference_error};
use super::finalize::{discard_partial, finalize_download};
use super::paths::{build_media_paths, media_key};
use super::progress::{DownloadProgress, progress_style, resume_offset};

const RETRY_LIMIT: u32 = 3;
const RETRY_DELAY_SECS: u64 = 5;

async fn refresh_media(
    client: &Client,
    msg: &Message,
    fid: &str,
    shutdown: &Shutdown,
) -> anyhow::Result<Media> {
    let peer = msg
        .peer_ref()
        .await
        .map_err(anyhow::Error::from_boxed)?
        .context("original chat is unavailable")?;
    let media = fetch_message(client, peer, msg.id(), shutdown)
        .await?
        .media()
        .context("original message no longer has media")?;
    // An edit can replace the attachment while we hold the old file's slot and checkpoint.
    anyhow::ensure!(
        matches!(media, Media::Photo(_) | Media::Document(_))
            && media.to_raw_input_location().is_some()
            && media_key(&media) == fid,
        "original media changed or is no longer downloadable"
    );
    Ok(media)
}

pub(crate) async fn download_media_inner(
    client: &Client,
    msg: &Message,
    cfg: &Config,
    file_ids: &Arc<Mutex<HashMap<String, u64>>>,
    mp: &MultiProgress,
    web_state: &Arc<ApiState>,
    shutdown: &Shutdown,
) -> anyhow::Result<bool> {
    let Some(mut media) = msg.media() else {
        return Ok(false);
    };
    let msg_id = msg.id();
    if let Media::Document(doc) = &media
        && doc
            .mime_type()
            .is_some_and(|mime| mime.starts_with("video/"))
        && let Some(reason) = crate::runtime::video_resolution::rejection(
            web_state.minimum_video_resolution(),
            doc.resolution().and_then(|(width, height)| {
                Some((u64::try_from(width).ok()?, u64::try_from(height).ok()?))
            }),
        )
    {
        debug!("msg={msg_id}: {reason}");
        return Ok(false);
    }
    let source_name = msg
        .peer()
        .and_then(|peer| peer.name())
        .unwrap_or_default()
        .to_string();
    let paths = build_media_paths(msg, &media, cfg)?;
    let temp_path = &paths.temp;
    let final_path = &paths.final_path;

    let fid = media_key(&media);
    if web_state.already_downloaded(&fid, file_ids).await? {
        trace!("msg={msg_id}: already downloaded, skipped");
        return Ok(false);
    }

    tokio::fs::create_dir_all(temp_path.parent().unwrap_or(Path::new("."))).await?;

    paths.validate_temp()?;
    paths.validate_final()?;

    let expected_size = media.size().map(|size| size as u64);
    let total = expected_size.unwrap_or_default();
    let existing = resume_offset(temp_path, total, &web_state.database).await?;
    let transfer_id = web_state
        .download_started(msg_id, final_path, existing, total, &source_name)
        .await;

    let result: anyhow::Result<bool> = async {
        if total > 0 && existing == total {
            info!(
                "msg={msg_id}: already complete, finalizing {}",
                format_byte(total as f64)
            );
        } else if existing > 0 {
            info!(
                "msg={msg_id}: resuming from {} of {}",
                format_byte(existing as f64),
                format_byte(total as f64)
            );
        } else {
            info!(
                "msg={msg_id}: downloading {} -> {}",
                format_byte(total as f64),
                final_path.display()
            );
        }

        let mut downloaded = existing;
        let mut refreshed_at = None;
        let mut attempt = 1;
        let actual = loop {
            // A complete checkpoint only needs publication, even after a restart.
            if total > 0 && downloaded == total {
                break total;
            }
            anyhow::ensure!(wait_paused(web_state, shutdown).await, "download interrupted");
            paths.validate_temp()?;
            let pb = mp.add(ProgressBar::new(total));
            pb.set_style(progress_style());
            pb.set_message(format!("{msg_id}"));
            pb.set_position(downloaded);

            let progress = DownloadProgress {
                pb: &pb,
                web_state,
                transfer_id,
                msg_id,
            };
            let outcome = if total == 0 {
                download_unknown_size(client, &media, temp_path, &progress, shutdown).await
            } else {
                download_concurrent(
                    client,
                    &media,
                    temp_path,
                    downloaded..total,
                    cfg.download_connections.max(1) as u64,
                    &progress,
                    shutdown,
                )
                .await
            };
            pb.finish_and_clear();
            drop(pb);

            let error = match outcome {
                Ok(()) => {
                    let actual = tokio::fs::metadata(temp_path).await?.len();
                    if expected_size.is_none_or(|size| actual == size) {
                        break actual;
                    }
                    discard_partial(&paths, &web_state.database).await;
                    anyhow::anyhow!("size mismatch ({actual} vs {total})")
                }
                Err(error) => {
                    anyhow::ensure!(!shutdown.is_cancelled(), "download interrupted");
                    if total == 0 {
                        discard_partial(&paths, &web_state.database).await;
                    }
                    error
                }
            };

            if total > 0 {
                paths.validate_temp()?;
                downloaded = resume_offset(temp_path, total, &web_state.database).await?;
            }
            if is_file_reference_error(&error) {
                // A long download can outlive several references, but never refresh
                // twice without advancing the durable checkpoint.
                if refreshed_at.is_some_and(|offset| downloaded <= offset) {
                    return Err(error.context("refreshed file reference rejected without progress"));
                }
                anyhow::ensure!(wait_paused(web_state, shutdown).await, "download interrupted");
                info!("msg={msg_id}: refreshing file reference at offset {downloaded} after: {error:#}");
                media = refresh_media(client, msg, &fid, shutdown)
                    .await
                    .context("cannot refresh file reference")?;
                refreshed_at = Some(downloaded);
                continue;
            }

            if attempt == RETRY_LIMIT {
                discard_partial(&paths, &web_state.database).await;
                return Err(error);
            }
            attempt += 1;
            warn!("msg={msg_id}: retry {attempt}/{RETRY_LIMIT} in {RETRY_DELAY_SECS}s after: {error:#}");
            if sleep_cancellable(shutdown, Duration::from_secs(RETRY_DELAY_SECS)).await {
                anyhow::bail!("download interrupted");
            }
        };

        finalize_download(
            transfer_id,
            msg_id,
            &fid,
            file_ids,
            &paths,
            actual,
            web_state,
        )
        .await?;
        Ok(true)
    }
    .await;

    if result.is_err() {
        web_state.download_finished(transfer_id, 0, None).await;
    }
    result
}
