//! Coordinate Telegram file requests across downloads and network thumbnails.
use std::ops::ControlFlow;
use std::pin::Pin;
use std::sync::Mutex;
use std::time::Duration;

use futures_util::{Stream, StreamExt};
use grammers_client::client::DownloadIter;
use grammers_client::tl::{Identifiable, functions::upload::GetFile};
use grammers_mtsender::{AutoSleep, InvocationError, RetryContext, RetryPolicy};
use tokio::time::{Instant, sleep_until};

use super::api::ApiState;
use crate::runtime::download_limiter::DownloadModule;

pub(super) fn file_stream(
    reader: DownloadIter,
) -> impl Stream<Item = Result<Vec<u8>, InvocationError>> {
    futures_util::stream::try_unfold(reader, |mut reader| async move {
        Ok(reader.next().await?.map(|chunk| (chunk, reader)))
    })
}

// Let the first getFile flood reach the shared wait instead of letting
// grammers sleep and retry independently in every worker.
pub(super) struct FileRetryPolicy;

impl RetryPolicy for FileRetryPolicy {
    fn should_retry(&self, ctx: &RetryContext) -> ControlFlow<(), Duration> {
        if let InvocationError::Rpc(rpc) = &ctx.error
            && rpc.caused_by == Some(GetFile::CONSTRUCTOR_ID)
            && rpc.code == 420
        {
            return ControlFlow::Break(());
        }
        AutoSleep::default().should_retry(ctx)
    }
}

/// Grammers extracts the seconds from both FLOOD_WAIT_X and
/// FLOOD_PREMIUM_WAIT_X into the same RPC field.
pub(super) fn rpc_wait_secs(error: &InvocationError) -> Option<u64> {
    match error {
        InvocationError::Rpc(rpc) if rpc.code == 420 => {
            Some(u64::from(rpc.value.filter(|&v| v > 0).unwrap_or(60)))
        }
        _ => None,
    }
}

#[derive(Default)]
pub(super) struct FileWait {
    until: Mutex<Option<Instant>>,
    probe: tokio::sync::Mutex<()>,
}

pub(super) enum FileRequest {
    Download(usize),
    Thumbnail(usize),
}

impl FileWait {
    // In-flight requests can extend the deadline while we sleep.
    async fn wait(&self) -> Option<Instant> {
        loop {
            let until = (*self.until.lock().unwrap())?;
            if until <= Instant::now() {
                return Some(until);
            }
            sleep_until(until).await;
        }
    }

    // Only the first request after a flood probes Telegram. A cancelled
    // probe drops its permit and lets the next waiter take over.
    async fn probe(&self) -> Option<(tokio::sync::MutexGuard<'_, ()>, Instant)> {
        (*self.until.lock().unwrap())?;
        let permit = self.probe.lock().await;
        let deadline = self.wait().await?;
        Some((permit, deadline))
    }

    fn defer(&self, seconds: u64, error: &InvocationError) {
        let now = Instant::now();
        let deadline = now + Duration::from_secs(seconds);
        let mut until = self.until.lock().unwrap();
        let first = until.is_none_or(|current| current <= now);
        *until = Some(until.map_or(deadline, |current| current.max(deadline)));
        drop(until);
        if first {
            log::warn!("Telegram file requests paused for {seconds}s: {error}");
        }
    }
}

impl ApiState {
    /// Callers race the entire read against shutdown or a thumbnail timeout.
    /// A failed grammers iterator loses its request, so reopen at the same
    /// offset after a flood without counting it as a failed transfer attempt.
    pub(super) async fn next_file_chunk<S: Stream<Item = Result<Vec<u8>, InvocationError>>>(
        &self,
        mut stream: Pin<&mut S>,
        mut reopen: impl FnMut() -> S,
        request: FileRequest,
    ) -> Result<Option<Vec<u8>>, InvocationError> {
        let (bytes, pausable) = match request {
            FileRequest::Download(bytes) => (bytes, true),
            FileRequest::Thumbnail(bytes) => (bytes, false),
        };
        // Do not drain other modules' bandwidth during a Telegram cooldown.
        // Charge once per piece, outside both the retry loop and probe lock.
        self.file_wait.wait().await;
        if pausable {
            self.wait_if_paused().await;
        }
        self.download_limiter
            .acquire(DownloadModule::Telegram, bytes)
            .await;

        let mut retry = false;
        loop {
            let probe = self.file_wait.probe().await;
            if pausable && self.is_paused() {
                drop(probe);
                self.wait_if_paused().await;
                continue;
            }
            if retry {
                stream.set(reopen());
            }
            let result = stream.next().await.transpose();
            if let Err(error) = &result
                && let Some(seconds) = rpc_wait_secs(error)
            {
                self.file_wait.defer(seconds, error);
                retry = true;
                continue;
            }
            if let Some((_permit, deadline)) = probe
                && result.is_ok()
            {
                // A late response cannot clear a newer flood from another RPC.
                let mut until = self.file_wait.until.lock().unwrap();
                if *until == Some(deadline) {
                    *until = None;
                }
            }
            return result;
        }
    }
}
