use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::telegram::api::ApiState;

#[derive(Clone)]
pub(crate) struct Shutdown {
    token: CancellationToken,
    work: CancellationToken,
}

impl Shutdown {
    pub(crate) fn new() -> Self {
        Self {
            token: CancellationToken::new(),
            work: CancellationToken::new(),
        }
    }

    pub(crate) fn with_work(&self, work: CancellationToken) -> Self {
        Self {
            token: self.token.clone(),
            work,
        }
    }

    pub(crate) fn cancel(&self) {
        self.token.cancel();
    }

    pub(crate) fn process_cancelled(&self) -> bool {
        self.token.is_cancelled()
    }

    pub(crate) fn work_cancelled(&self) -> bool {
        self.work.is_cancelled()
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.token.is_cancelled() || self.work.is_cancelled()
    }

    pub(crate) async fn cancelled(&self) {
        tokio::select! {
            _ = self.token.cancelled() => {},
            _ = self.work.cancelled() => {},
        }
    }
}

/// Wait while the web UI has paused downloads, but bail out immediately when
/// `shutdown` is tripped. Returns `false` if shutdown was requested.
pub(crate) async fn wait_paused(web_state: &ApiState, shutdown: &Shutdown) -> bool {
    tokio::select! {
        _ = shutdown.cancelled() => false,
        _ = web_state.wait_if_paused() => !shutdown.is_cancelled(),
    }
}

/// Sleep for `dur`, returning early (`true`) if `shutdown` is tripped.
pub(crate) async fn sleep_cancellable(shutdown: &Shutdown, dur: Duration) -> bool {
    tokio::select! {
        _ = shutdown.cancelled() => true,
        _ = tokio::time::sleep(dur) => false,
    }
}
