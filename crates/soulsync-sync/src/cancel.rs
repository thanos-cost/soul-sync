//! How a pipeline run, a poll cycle, or a delivery batch is told to stop: [`CancelToken`].
//!
//! `Scheduler` creates one token per run and cancels it on sleep, on shutdown, or when the
//! built-in engine stops. `Pipeline`, `Transfers`, and `Delivery` check it between stages, between
//! paced searches, and between items, then return a typed outcome that says the run was
//! interrupted. Cancellation is cooperative: no task is aborted in the middle of a database
//! transaction or a file placement.

use std::sync::Arc;

use tokio::sync::watch;

/// Cloneable, cooperative stop signal shared by every task working on one run.
#[derive(Debug, Clone)]
pub struct CancelToken {
    sender: Arc<watch::Sender<bool>>,
}

impl Default for CancelToken {
    fn default() -> Self {
        Self::new()
    }
}

impl CancelToken {
    /// A token that has not been cancelled.
    pub fn new() -> Self {
        let (sender, _receiver) = watch::channel(false);
        Self {
            sender: Arc::new(sender),
        }
    }

    /// Signal every clone. Idempotent.
    pub fn cancel(&self) {
        self.sender.send_replace(true);
    }

    /// `true` once any clone called [`Self::cancel`].
    pub fn is_cancelled(&self) -> bool {
        *self.sender.borrow()
    }

    /// Resolve once the token is cancelled, at once if it already is.
    pub async fn cancelled(&self) {
        let mut receiver = self.sender.subscribe();
        loop {
            if *receiver.borrow_and_update() {
                return;
            }
            if receiver.changed().await.is_err() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn cancel_reaches_every_clone_and_wakes_waiters() {
        let token = CancelToken::new();
        let clone = token.clone();
        assert!(!clone.is_cancelled());

        let waiter = tokio::spawn({
            let token = token.clone();
            async move { token.cancelled().await }
        });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());

        clone.cancel();
        waiter.await.expect("waiter resolves after cancel");
        assert!(token.is_cancelled());

        token.cancel();
        token.cancelled().await;
    }
}
