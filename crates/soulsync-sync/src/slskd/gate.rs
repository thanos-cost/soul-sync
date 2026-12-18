//! [`SearchGate`]: the one pacing gate every automated and manual slskd search passes through.
//!
//! The gate ports rows 1, 2 and 10 of the pacing contract for `SearchGate` and
//! `Pipeline`, with every number taken
//! from [`crate::pacing`]:
//!
//! - Row 1: [`pacing::SEARCHES_IN_FLIGHT`] search at a time, from start to the end of its result
//!   wait. A manual search opened during a pipeline run waits for the running search. Waiting
//!   searches are served in arrival order.
//! - Row 2: two search starts are at least [`pacing::MIN_SEARCH_START_GAP`] apart on the gate's
//!   [`Clock`].
//! - Row 10: a `POST /api/v0/searches` answered with `429` is retried after
//!   [`pacing::RATE_LIMIT_RETRY_DELAYS`], or after slskd's `Retry-After` when it is at most
//!   [`pacing::RATE_LIMIT_MAX_RETRY_AFTER`]; a longer `Retry-After` or a fourth `429` returns
//!   [`SlskdError::RateLimited`].
//!
//! [`Slskd::ensure_ready`] runs before the gate is entered, so a slow or failing login check
//! never holds up another search.
//!
//! Rows 7 to 9 (search timeouts, request fields, polling) travel in the [`SearchOptions`] the
//! caller passes: [`SearchOptions::track_search`], [`SearchOptions::album_search`] or
//! [`SearchOptions::manual_search`]. Rows 3 to 5 (delays after a match or a miss) belong to the
//! loops in `Pipeline` and `Transfers`, which sleep on their own `Clock` between searches.
//!
//! Dropping the future returned by [`SearchGate::search`] (for example in a `select!` on a
//! `CancelToken`) frees the gate at once. The adapter keeps the search ID in its owned-search
//! registry and stops and deletes the search on slskd; see [`Slskd::finish_search`].

use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use chrono::{DateTime, Utc};
use tokio::sync::Semaphore;

use super::types::{SearchOptions, SearchResponse, SlskdError, StartedSearch};
use super::Slskd;
use crate::clock::Clock;
use crate::pacing;

/// Shared pacing gate for slskd searches. Clones share one gate; build one per engine and hand
/// a clone to `ManualSearchService`, `Pipeline`, and `Transfers`.
#[derive(Clone)]
pub struct SearchGate {
    clock: Arc<dyn Clock>,
    in_flight: Arc<Semaphore>,
    last_start: Arc<Mutex<Option<DateTime<Utc>>>>,
}

impl fmt::Debug for SearchGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SearchGate")
            .field("free_slots", &self.in_flight.available_permits())
            .field("last_start", &self.read_last_start())
            .finish_non_exhaustive()
    }
}

impl SearchGate {
    /// A gate that has started no search yet, timed by `clock`.
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            in_flight: Arc::new(Semaphore::new(pacing::SEARCHES_IN_FLIGHT)),
            last_start: Arc::new(Mutex::new(None)),
        }
    }

    /// Run one search on `slskd` through the gate: check readiness, wait for a free slot and the
    /// start gap, start with bounded `429` retries, then wait for the results.
    ///
    /// Returns the adapter's [`SlskdError`] unchanged: [`SlskdError::Unavailable`] when slskd is
    /// down or logged out, [`SlskdError::RateLimited`] after the retries above, and
    /// [`SlskdError::Cancelled`] when the adapter's shutdown signal fired.
    pub async fn search(
        &self,
        slskd: &dyn Slskd,
        query: &str,
        options: SearchOptions,
    ) -> Result<Vec<SearchResponse>, SlskdError> {
        slskd.ensure_ready().await?;
        // The semaphore is never closed, so acquire fails only if that invariant breaks.
        let _slot = self
            .in_flight
            .acquire()
            .await
            .map_err(|_| SlskdError::Cancelled)?;
        let started = self.start_with_retry(slskd, query, options).await?;
        slskd.finish_search(started, options).await
    }

    async fn start_with_retry(
        &self,
        slskd: &dyn Slskd,
        query: &str,
        options: SearchOptions,
    ) -> Result<StartedSearch, SlskdError> {
        let mut retries = 0usize;
        loop {
            self.wait_for_start_gap().await;
            match slskd.start_search(query, options).await {
                Ok(started) => {
                    self.record_start();
                    return Ok(started);
                }
                Err(SlskdError::RateLimited {
                    retry_after,
                    detail,
                }) => {
                    let Some(&backoff) = pacing::RATE_LIMIT_RETRY_DELAYS.get(retries) else {
                        return Err(SlskdError::rate_limited(retry_after, detail));
                    };
                    let wait = match retry_after {
                        Some(hint) if hint > pacing::RATE_LIMIT_MAX_RETRY_AFTER => {
                            return Err(SlskdError::rate_limited(Some(hint), detail));
                        }
                        Some(hint) => hint,
                        None => backoff,
                    };
                    retries += 1;
                    tracing::debug!(
                        retry = retries,
                        wait_ms = wait.as_millis() as u64,
                        "slskd answered 429 on search start; retrying"
                    );
                    self.clock.sleep(wait).await;
                }
                Err(other) => return Err(other),
            }
        }
    }

    async fn wait_for_start_gap(&self) {
        let Some(last) = self.read_last_start() else {
            return;
        };
        let Ok(gap) = chrono::Duration::from_std(pacing::MIN_SEARCH_START_GAP) else {
            return;
        };
        let deadline = last + gap;
        if self.clock.now_utc() < deadline {
            self.clock.sleep_until(deadline).await;
        }
    }

    fn record_start(&self) {
        let now = self.clock.now_utc();
        *self
            .last_start
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(now);
    }

    fn read_last_start(&self) -> Option<DateTime<Utc>> {
        *self
            .last_start
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::clock::FakeClock;
    use crate::slskd::{InMemorySlskd, ServerState, SlskdCall, UnavailableReason};

    fn start_time() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-12-08T10:00:00Z")
            .expect("timestamp")
            .with_timezone(&Utc)
    }

    fn setup() -> (SearchGate, Arc<InMemorySlskd>, FakeClock) {
        let clock = FakeClock::new(start_time());
        let shared: Arc<dyn Clock> = Arc::new(clock.clone());
        let slskd = Arc::new(InMemorySlskd::with_clock(Arc::clone(&shared)));
        (SearchGate::new(shared), slskd, clock)
    }

    async fn settle() {
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
    }

    fn spawn_search(
        gate: &SearchGate,
        slskd: &Arc<InMemorySlskd>,
        query: &'static str,
    ) -> tokio::task::JoinHandle<Result<Vec<SearchResponse>, SlskdError>> {
        let gate = gate.clone();
        let slskd = Arc::clone(slskd);
        tokio::spawn(async move {
            gate.search(slskd.as_ref(), query, SearchOptions::track_search())
                .await
        })
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_next_search_starts_two_seconds_after_the_previous_start() {
        let (gate, slskd, clock) = setup();
        gate.search(slskd.as_ref(), "first", SearchOptions::track_search())
            .await
            .expect("first search");

        let second = spawn_search(&gate, &slskd, "second");
        clock.wait_for_waiters(1).await;
        settle().await;
        assert_eq!(slskd.recorded_searches().expect("searches"), vec!["first"]);

        clock.advance(Duration::from_millis(1_999));
        settle().await;
        assert_eq!(slskd.call_count(SlskdCall::StartSearch), 1);

        clock.advance(Duration::from_millis(1));
        second.await.expect("join").expect("second search");
        assert_eq!(
            slskd.recorded_searches().expect("searches"),
            vec!["first", "second"]
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_search_waits_for_the_running_search_to_finish() {
        let (gate, slskd, clock) = setup();
        slskd.set_call_delay(SlskdCall::FinishSearch, Some(Duration::from_secs(5)));
        let pipeline = spawn_search(&gate, &slskd, "pipeline");
        clock.wait_for_waiters(1).await;
        slskd.set_call_delay(SlskdCall::FinishSearch, None);

        let manual = spawn_search(&gate, &slskd, "manual");
        settle().await;
        assert_eq!(slskd.call_count(SlskdCall::StartSearch), 1);
        assert_eq!(slskd.call_count(SlskdCall::EnsureReady), 2);

        // The running search started 5 s ago, past the 2 s gap, so the manual search starts as
        // soon as the slot frees, with no further wait.
        clock.advance(Duration::from_secs(5));
        pipeline.await.expect("join").expect("pipeline search");
        manual.await.expect("join").expect("manual search");
        assert_eq!(
            slskd.recorded_searches().expect("searches"),
            vec!["pipeline", "manual"]
        );
        assert_eq!(clock.now_utc(), start_time() + chrono::Duration::seconds(5));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_slow_readiness_check_does_not_hold_the_gate() {
        let (gate, slskd, clock) = setup();
        slskd.set_call_delay(SlskdCall::EnsureReady, Some(Duration::from_secs(10)));
        let slow = spawn_search(&gate, &slskd, "slow");
        clock.wait_for_waiters(1).await;
        slskd.set_call_delay(SlskdCall::EnsureReady, None);

        let quick = spawn_search(&gate, &slskd, "quick");
        quick.await.expect("join").expect("quick search");
        assert_eq!(slskd.recorded_searches().expect("searches"), vec!["quick"]);
        assert!(!slow.is_finished());

        clock.advance(Duration::from_secs(10));
        slow.await.expect("join").expect("slow search");
        assert_eq!(
            slskd.recorded_searches().expect("searches"),
            vec!["quick", "slow"]
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_logged_out_slskd_starts_nothing_and_frees_the_gate() {
        let (gate, slskd, _clock) = setup();
        slskd
            .set_server_state(ServerState::disconnected())
            .expect("logged out");
        let err = gate
            .search(slskd.as_ref(), "nothing", SearchOptions::track_search())
            .await
            .expect_err("logged out");
        assert!(matches!(
            err,
            SlskdError::Unavailable {
                reason: UnavailableReason::LoggedOut { .. },
                ..
            }
        ));
        assert_eq!(slskd.call_count(SlskdCall::StartSearch), 0);

        slskd
            .set_server_state(ServerState::logged_in())
            .expect("logged in");
        gate.search(slskd.as_ref(), "after", SearchOptions::track_search())
            .await
            .expect("first start has no gap to wait for");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_429_on_start_retries_after_50_150_and_300_ms_then_gives_up() {
        let (gate, slskd, clock) = setup();
        for _ in 0..4 {
            slskd.refuse_next_call(
                SlskdCall::StartSearch,
                SlskdError::rate_limited(None, "Only one concurrent operation is permitted."),
            );
        }
        let search = spawn_search(&gate, &slskd, "busy");
        for (wait_ms, attempts_after) in [(50, 2), (150, 3), (300, 4)] {
            clock.wait_for_waiters(1).await;
            settle().await;
            assert_eq!(slskd.call_count(SlskdCall::StartSearch), attempts_after - 1);
            clock.advance(Duration::from_millis(wait_ms - 1));
            settle().await;
            assert_eq!(
                slskd.call_count(SlskdCall::StartSearch),
                attempts_after - 1,
                "retry {attempts_after} came early"
            );
            clock.advance(Duration::from_millis(1));
            settle().await;
            assert_eq!(slskd.call_count(SlskdCall::StartSearch), attempts_after);
        }
        let err = search
            .await
            .expect("join")
            .expect_err("fourth 429 gives up");
        assert!(err.is_rate_limited());
        assert!(slskd.stored_search_ids().expect("stored").is_empty());
        assert_eq!(clock.pending_waiters(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_429_retry_honours_retry_after_up_to_two_seconds() {
        let (gate, slskd, clock) = setup();
        slskd.refuse_next_call(
            SlskdCall::StartSearch,
            SlskdError::rate_limited(Some(Duration::from_secs(1)), "busy"),
        );
        let search = spawn_search(&gate, &slskd, "hinted");
        clock.wait_for_waiters(1).await;
        clock.advance(Duration::from_millis(999));
        settle().await;
        assert_eq!(slskd.call_count(SlskdCall::StartSearch), 1);
        clock.advance(Duration::from_millis(1));
        search.await.expect("join").expect("retried search");
        assert_eq!(slskd.call_count(SlskdCall::StartSearch), 2);

        // A Retry-After over 2 s ends the retries at once (after the 2 s start gap).
        slskd.refuse_next_call(
            SlskdCall::StartSearch,
            SlskdError::rate_limited(Some(Duration::from_secs(3)), "busy"),
        );
        let long = spawn_search(&gate, &slskd, "long hint");
        clock.wait_for_waiters(1).await;
        clock.advance(Duration::from_secs(2));
        let err = long.await.expect("join").expect_err("long Retry-After");
        assert!(matches!(
            err,
            SlskdError::RateLimited {
                retry_after: Some(hint),
                ..
            } if hint == Duration::from_secs(3)
        ));
        assert_eq!(slskd.call_count(SlskdCall::StartSearch), 3);
        assert_eq!(clock.pending_waiters(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropping_a_search_mid_wait_frees_the_gate_and_cleans_up_the_search() {
        let (gate, slskd, clock) = setup();
        slskd.set_call_delay(SlskdCall::FinishSearch, Some(Duration::from_secs(60)));
        let abandoned = spawn_search(&gate, &slskd, "abandoned");
        clock.wait_for_waiters(1).await;
        assert_eq!(slskd.stored_search_ids().expect("stored").len(), 1);
        abandoned.abort();
        assert!(abandoned.await.expect_err("aborted").is_cancelled());
        assert!(slskd.stored_search_ids().expect("stored").is_empty());
        assert!(slskd.owned_search_ids().expect("owned").is_empty());

        slskd.set_call_delay(SlskdCall::FinishSearch, None);
        let next = spawn_search(&gate, &slskd, "next");
        clock.wait_for_waiters(1).await;
        clock.advance(pacing::MIN_SEARCH_START_GAP);
        next.await.expect("join").expect("next search");
    }
}
