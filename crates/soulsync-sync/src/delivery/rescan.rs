//! The port `Delivery` calls after a commit so the library rescans the dest root.
//!
//! The shell implements it with an off-thread, coalescing call to
//! `LibraryState::rescan(Some("dest"))`, which queues analysis and fill-empty writes for new
//! files. A failed or slow rescan never rolls back or blocks the committed delivery: `Delivery`
//! logs the error as a warning.

use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use crate::clock::Clock;
use crate::fault::FaultPlan;

/// Object-safe boxed future returned by [`LibraryRescanTrigger::request_dest_rescan`].
pub type RescanFuture<'a> = Pin<Box<dyn Future<Output = Result<(), RescanError>> + Send + 'a>>;

/// Typed errors of [`LibraryRescanTrigger`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RescanError {
    /// The library refused the request (a test refusal, or the library is shutting down).
    Refused { detail: String },
    /// No library is loaded to rescan.
    Unavailable { detail: String },
}

impl fmt::Display for RescanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused { detail } => write!(f, "dest rescan refused: {detail}"),
            Self::Unavailable { detail } => write!(f, "dest rescan unavailable: {detail}"),
        }
    }
}

impl Error for RescanError {}

/// Request a rescan of the dest root after files were placed or deleted there.
pub trait LibraryRescanTrigger: Send + Sync {
    /// Queue a rescan and return once it is queued, not once it finishes.
    fn request_dest_rescan(&self) -> RescanFuture<'_>;
}

/// Test trigger that counts requests and can delay or refuse them.
pub struct FakeRescanTrigger {
    clock: Arc<dyn Clock>,
    plan: FaultPlan<RescanError>,
}

impl FakeRescanTrigger {
    /// Delays run on `clock`, so a `FakeClock` controls them.
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            plan: FaultPlan::new(),
        }
    }

    /// Delay every later request by `delay`, or stop delaying with `None`.
    pub fn set_delay(&self, delay: Option<Duration>) {
        self.plan.set_delay(delay);
    }

    /// Refuse the next request with `error`.
    pub fn refuse_next(&self, error: RescanError) {
        self.plan.refuse_next(error);
    }

    /// Refuse every later request with `error`, or stop with `None`.
    pub fn refuse_always(&self, error: Option<RescanError>) {
        self.plan.refuse_always(
            error.map(|error| -> Box<dyn Fn() -> RescanError + Send + Sync> {
                Box::new(move || error.clone())
            }),
        );
    }

    /// Number of requests received, refused ones included.
    pub fn requests(&self) -> usize {
        self.plan.calls()
    }
}

impl LibraryRescanTrigger for FakeRescanTrigger {
    fn request_dest_rescan(&self) -> RescanFuture<'_> {
        Box::pin(async move { self.plan.enter(self.clock.as_ref()).await })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::FakeClock;
    use chrono::{DateTime, Utc};

    #[tokio::test(flavor = "current_thread")]
    async fn fake_rescan_trigger_counts_delays_and_refuses() {
        let clock = FakeClock::new(
            DateTime::parse_from_rfc3339("2026-12-08T00:00:00Z")
                .expect("timestamp")
                .with_timezone(&Utc),
        );
        let trigger = Arc::new(FakeRescanTrigger::new(Arc::new(clock.clone())));
        assert_eq!(trigger.request_dest_rescan().await, Ok(()));

        trigger.refuse_next(RescanError::Refused {
            detail: "library closing".to_string(),
        });
        assert!(trigger.request_dest_rescan().await.is_err());

        trigger.set_delay(Some(Duration::from_secs(2)));
        let delayed = tokio::spawn({
            let trigger = Arc::clone(&trigger);
            async move { trigger.request_dest_rescan().await }
        });
        clock.wait_for_waiters(1).await;
        clock.advance(Duration::from_secs(2));
        assert_eq!(delayed.await.expect("delayed rescan"), Ok(()));

        trigger.set_delay(None);
        trigger.refuse_always(Some(RescanError::Unavailable {
            detail: "no library".to_string(),
        }));
        assert!(trigger.request_dest_rescan().await.is_err());
        assert_eq!(trigger.requests(), 4);
    }
}
