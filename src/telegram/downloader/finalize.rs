use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use log::info;
use rustc_hash::FxHashMap as HashMap;
use tokio::sync::Mutex;

use crate::telegram::api::ApiState;
use crate::telegram::format::format_byte;

use super::paths::MediaPaths;
use super::progress::clear_progress;

const MAX_FILE_ID_CACHE: usize = 4096;

#[cfg(target_os = "linux")]
unsafe extern "C" {
    fn posix_fallocate(fd: i32, offset: i64, len: i64) -> i32;
}

/// Promote a completed `.part` file to its final name, record its file id in
/// the dedup cache, and notify the web UI. The caller has already validated
/// `actual` against the expected size.
pub(super) async fn finalize_download(
    transfer_id: u64,
    msg_id: i32,
    fid: &str,
    file_ids: &Arc<Mutex<HashMap<String, u64>>>,
    paths: &MediaPaths,
    actual: u64,
    web_state: &Arc<ApiState>,
) -> anyhow::Result<()> {
    paths.validate_temp()?;
    paths.validate_final()?;
    let temp_path = &paths.temp;
    let final_path = &paths.final_path;
    tokio::fs::create_dir_all(final_path.parent().unwrap_or(Path::new("."))).await?;
    paths.validate_final()?;
    let source = temp_path.clone();
    let target = final_path.clone();
    let final_path = tokio::task::spawn_blocking(move || publish(&source, &target)).await??;
    clear_progress(temp_path, &web_state.database).await?;

    remember_file_id(msg_id, fid, file_ids, web_state).await;

    info!(
        "msg={msg_id}: saved {} -> {}",
        format_byte(actual as f64),
        final_path.display()
    );
    web_state
        .download_finished(transfer_id, actual, Some((&final_path, fid)))
        .await;
    Ok(())
}

/// The filesystem decides which writer gets the requested name, including
/// aliases on case-insensitive volumes. Never replace an existing destination.
fn publish(source: &Path, target: &Path) -> std::io::Result<PathBuf> {
    let mut partial = tempfile::TempPath::try_from_path(source)?;
    partial.disable_cleanup(true);
    let mut staged = false;
    let mut candidate = target.to_owned();
    let mut number = 1u64;
    loop {
        match partial.persist_noclobber(&candidate) {
            Ok(()) => {
                if staged {
                    std::fs::remove_file(source)?;
                }
                return Ok(candidate);
            }
            Err(error) if error.error.kind() == ErrorKind::AlreadyExists => {
                partial = error.path;
                let stem = target.file_stem().unwrap_or_default().to_string_lossy();
                let ext = target.extension().unwrap_or_default().to_string_lossy();
                candidate = target.with_file_name(format!("{stem} ({number}).{ext}"));
                number += 1;
            }
            Err(error) if error.error.kind() == ErrorKind::CrossesDevices && !staged => {
                let staging =
                    tempfile::NamedTempFile::new_in(target.parent().unwrap_or(Path::new(".")))?;
                std::fs::copy(source, staging.path())?;
                staging.as_file().sync_all()?;
                partial = staging.into_temp_path();
                staged = true;
            }
            Err(error) => return Err(error.error),
        }
    }
}

/// Record a completed file ID in the bounded dedup cache and its database copy.
pub(super) async fn remember_file_id(
    msg_id: i32,
    fid: &str,
    file_ids: &Arc<Mutex<HashMap<String, u64>>>,
    web_state: &Arc<ApiState>,
) {
    if fid.is_empty() {
        return;
    }
    let now = crate::telegram::api::now_millis();
    let evicted = {
        let mut cache = file_ids.lock().await;
        // HashMap order is arbitrary, so this evicts a random entry (not truly
        // the oldest). Fine for a dedup cache: the worst case is a one-off
        // re-download of the evicted file.
        let evicted = (cache.len() >= MAX_FILE_ID_CACHE && !cache.contains_key(fid))
            .then(|| cache.keys().next().cloned())
            .flatten();
        if let Some(evicted) = &evicted {
            cache.remove(evicted);
        }
        cache.insert(fid.to_string(), now);
        evicted
    };
    if let Err(error) =
        crate::telegram::storage::record_file_id(&web_state.database, fid, now, evicted.as_deref())
            .await
    {
        log::warn!("msg={msg_id}: cannot save file id: {error:#}");
    }
}

/// Drop a partial `.part` download and its sidecar so the next attempt starts
/// fresh.
pub(super) async fn discard_partial(paths: &MediaPaths, database: &crate::storage::Database) {
    if let Err(error) = paths.validate_temp() {
        log::warn!("refusing unsafe partial cleanup: {error}");
        return;
    }
    let temp_path = &paths.temp;
    let _ = tokio::fs::remove_file(temp_path).await;
    if let Err(error) = clear_progress(temp_path, database).await {
        log::warn!("cannot clear resume checkpoint: {error}");
    }
}

/// Preallocate `size` bytes for `file`, preferring real block allocation
/// (`posix_fallocate`) so network-attached storage doesn't grow the file
/// incrementally during chunked writes. Falls back to a sparse `set_len` when
/// preallocation is unavailable (or on non-Linux hosts). No-op for `size == 0`.
pub(super) async fn preallocate(file: &tokio::fs::File, size: u64) -> anyhow::Result<()> {
    if size == 0 {
        return Ok(());
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        // Duplicate the handle so aborting the task cannot close the descriptor
        // while `posix_fallocate` is still running on the blocking pool.
        let Ok(owned) = file.try_clone().await else {
            file.set_len(size).await?;
            return Ok(());
        };
        let owned = owned.into_std().await;
        let len = i64::try_from(size)?;
        // posix_fallocate is a blocking syscall; run it off the async thread.
        let rc = tokio::task::spawn_blocking(move || unsafe {
            posix_fallocate(owned.as_raw_fd(), 0, len)
        })
        .await?;
        if rc != 0 {
            // ENOTSUP (e.g. over NFS) / EDQUOT / etc.: fall back to a sparse truncate.
            file.set_len(size).await?;
        }
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        // No portable fallocate here; reserve the size sparsely instead.
        file.set_len(size).await?;
        Ok(())
    }
}
