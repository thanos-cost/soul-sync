//! Where the sync engine gets time: the [`Clock`] seam, [`SystemClock`], and [`FakeClock`].
//!
//! Every Phase 5 module that waits or timestamps (`SearchGate` pacing, stall counters,
//! `Scheduler` ticks, wake settle checks, event coalescing, `pipeline_runs` timestamps) takes an
//! `Arc<dyn Clock>`. Tests pass a [`FakeClock`] and move time with [`FakeClock::advance`], so no
//! test sleeps for real time.
//!
//! The clock reports UTC wall time. macOS stops monotonic timers while the Mac sleeps, so
//! [`SystemClock::sleep_until`] re-reads wall time at least every
//! [`SYSTEM_CLOCK_MAX_SLEEP_SLICE`] instead of trusting one long timer. Callers that measure
//! active time between ticks (stall counters) must still treat a negative or very large delta
//! as suspect and clamp it, because wall time can jump.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tokio::sync::Notify;

/// Object-safe boxed future returned by [`Clock::sleep_until`] and [`Clock::sleep`].
pub type ClockSleep<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

/// The longest single timer [`SystemClock`] waits before it re-reads wall time.
pub const SYSTEM_CLOCK_MAX_SLEEP_SLICE: Duration = Duration::from_secs(30);

/// Source of UTC wall time and of sleeps measured against it.
pub trait Clock: Send + Sync {
    /// Current UTC time.
    fn now_utc(&self) -> DateTime<Utc>;

    /// Resolve once [`Self::now_utc`] is at or after `deadline`. A deadline in the past resolves
    /// on the first poll.
    fn sleep_until(&self, deadline: DateTime<Utc>) -> ClockSleep<'_>;

    /// Resolve once `duration` has passed on this clock.
    fn sleep(&self, duration: Duration) -> ClockSleep<'_> {
        self.sleep_until(deadline_after(self.now_utc(), duration))
    }
}

/// `now + duration`, saturating at the latest representable time.
fn deadline_after(now: DateTime<Utc>, duration: Duration) -> DateTime<Utc> {
    TimeDelta::from_std(duration)
        .ok()
        .and_then(|delta| now.checked_add_signed(delta))
        .unwrap_or(DateTime::<Utc>::MAX_UTC)
}

/// Production [`Clock`] over `chrono::Utc::now` and `tokio::time::sleep`.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_utc(&self) -> DateTime<Utc> {
        Utc::now()
    }

    fn sleep_until(&self, deadline: DateTime<Utc>) -> ClockSleep<'_> {
        Box::pin(async move {
            loop {
                let now = Utc::now();
                if now >= deadline {
                    return;
                }
                let remaining = (deadline - now).to_std().unwrap_or(Duration::ZERO);
                tokio::time::sleep(remaining.min(SYSTEM_CLOCK_MAX_SLEEP_SLICE)).await;
            }
        })
    }
}

/// Test [`Clock`] whose time moves only when a test calls [`FakeClock::advance`] or
/// [`FakeClock::set`].
///
/// Clones share one timeline. Sleepers whose deadline has passed wake in deadline order (ties in
/// the order they first waited), so a test can start sleepers out of order and still observe them
/// finish in deadline order on a current-thread runtime. Time never moves backwards.
#[derive(Debug, Clone)]
pub struct FakeClock {
    shared: Arc<FakeClockShared>,
}

#[derive(Debug)]
struct FakeClockShared {
    state: Mutex<FakeClockState>,
    waiter_registered: Notify,
}

#[derive(Debug)]
struct FakeClockState {
    now: DateTime<Utc>,
    next_seq: u64,
    waiters: BTreeMap<(DateTime<Utc>, u64), Waker>,
}

impl FakeClock {
    /// Start a fake timeline at `start`.
    pub fn new(start: DateTime<Utc>) -> Self {
        Self {
            shared: Arc::new(FakeClockShared {
                state: Mutex::new(FakeClockState {
                    now: start,
                    next_seq: 0,
                    waiters: BTreeMap::new(),
                }),
                waiter_registered: Notify::new(),
            }),
        }
    }

    /// Move time forward by `duration` and wake every sleeper whose deadline has passed, in
    /// deadline order.
    pub fn advance(&self, duration: Duration) {
        let target = deadline_after(self.now_utc(), duration);
        self.set(target);
    }

    /// Move time forward to `target` and wake every sleeper whose deadline has passed, in
    /// deadline order. A `target` at or before the current time changes nothing.
    pub fn set(&self, target: DateTime<Utc>) {
        let due = {
            let mut state = self.lock_state();
            if target <= state.now {
                return;
            }
            state.now = target;
            let keys: Vec<(DateTime<Utc>, u64)> = state
                .waiters
                .range(..=(target, u64::MAX))
                .map(|(key, _)| *key)
                .collect();
            keys.into_iter()
                .filter_map(|key| state.waiters.remove(&key))
                .collect::<Vec<Waker>>()
        };
        for waker in due {
            waker.wake();
        }
    }

    /// Move time to the earliest pending deadline and wake the sleepers due then. Returns the new
    /// time, or `None` when nothing is waiting.
    pub fn advance_to_next_deadline(&self) -> Option<DateTime<Utc>> {
        let next = self.lock_state().waiters.keys().next().map(|(at, _)| *at)?;
        self.set(next);
        Some(self.now_utc())
    }

    /// Number of sleepers that have been polled at least once and are still waiting.
    pub fn pending_waiters(&self) -> usize {
        self.lock_state().waiters.len()
    }

    /// Earliest deadline among pending sleepers.
    pub fn next_deadline(&self) -> Option<DateTime<Utc>> {
        self.lock_state().waiters.keys().next().map(|(at, _)| *at)
    }

    /// Wait without real time until at least `count` sleepers are pending. Use it after spawning
    /// tasks and before [`Self::advance`], so the advance reaches sleepers that have registered.
    pub async fn wait_for_waiters(&self, count: usize) {
        loop {
            let notified = self.shared.waiter_registered.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.pending_waiters() >= count {
                return;
            }
            notified.await;
        }
    }

    fn lock_state(&self) -> MutexGuard<'_, FakeClockState> {
        self.shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl Clock for FakeClock {
    fn now_utc(&self) -> DateTime<Utc> {
        self.lock_state().now
    }

    fn sleep_until(&self, deadline: DateTime<Utc>) -> ClockSleep<'_> {
        Box::pin(FakeSleep {
            shared: Arc::clone(&self.shared),
            deadline,
            key: None,
        })
    }
}

struct FakeSleep {
    shared: Arc<FakeClockShared>,
    deadline: DateTime<Utc>,
    key: Option<(DateTime<Utc>, u64)>,
}

impl Future for FakeSleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let registered_now = {
            let shared = Arc::clone(&self.shared);
            let mut state = shared.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.now >= self.deadline {
                if let Some(key) = self.key.take() {
                    state.waiters.remove(&key);
                }
                return Poll::Ready(());
            }
            match self.key {
                Some(key) => {
                    state.waiters.insert(key, cx.waker().clone());
                    false
                }
                None => {
                    let key = (self.deadline, state.next_seq);
                    state.next_seq += 1;
                    state.waiters.insert(key, cx.waker().clone());
                    self.key = Some(key);
                    true
                }
            }
        };
        if registered_now {
            self.shared.waiter_registered.notify_waiters();
        }
        Poll::Pending
    }
}

impl Drop for FakeSleep {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            let mut state = self
                .shared
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.waiters.remove(&key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn start() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-12-08T00:00:00Z")
            .expect("timestamp")
            .with_timezone(&Utc)
    }

    #[test]
    fn fake_clock_starts_at_the_chosen_time_and_never_moves_backwards() {
        let clock = FakeClock::new(start());
        assert_eq!(clock.now_utc(), start());
        clock.advance(Duration::from_secs(90));
        assert_eq!(clock.now_utc(), start() + TimeDelta::seconds(90));
        clock.set(start());
        assert_eq!(clock.now_utc(), start() + TimeDelta::seconds(90));
        let shared = clock.clone();
        shared.advance(Duration::from_secs(10));
        assert_eq!(clock.now_utc(), start() + TimeDelta::seconds(100));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn sleepers_started_out_of_order_wake_in_deadline_order() {
        let clock = FakeClock::new(start());
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut handles = Vec::new();
        for secs in [30_u64, 10, 20] {
            let clock = clock.clone();
            let order = Arc::clone(&order);
            handles.push(tokio::spawn(async move {
                clock.sleep(Duration::from_secs(secs)).await;
                order.lock().expect("order lock").push(secs);
            }));
        }
        clock.wait_for_waiters(3).await;
        assert_eq!(
            clock.next_deadline(),
            Some(start() + TimeDelta::seconds(10))
        );

        clock.advance(Duration::from_secs(30));
        for handle in handles {
            handle.await.expect("sleeper task");
        }
        assert_eq!(*order.lock().expect("order lock"), vec![10, 20, 30]);
        assert_eq!(clock.pending_waiters(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn advance_wakes_only_due_sleepers_and_step_advances_follow_deadlines() {
        let clock = FakeClock::new(start());
        let early = tokio::spawn({
            let clock = clock.clone();
            async move { clock.sleep(Duration::from_secs(5)).await }
        });
        let late = tokio::spawn({
            let clock = clock.clone();
            async move { clock.sleep(Duration::from_secs(60)).await }
        });
        clock.wait_for_waiters(2).await;

        clock.advance(Duration::from_secs(5));
        early.await.expect("early sleeper");
        assert_eq!(clock.pending_waiters(), 1);
        assert!(!late.is_finished());

        assert_eq!(
            clock.advance_to_next_deadline(),
            Some(start() + TimeDelta::seconds(60))
        );
        late.await.expect("late sleeper");
        assert_eq!(clock.advance_to_next_deadline(), None);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn past_deadlines_resolve_at_once_and_dropped_sleepers_unregister() {
        let clock = FakeClock::new(start());
        clock.sleep_until(start() - TimeDelta::seconds(1)).await;
        clock.sleep(Duration::ZERO).await;
        assert_eq!(clock.pending_waiters(), 0);

        let pending = tokio::spawn({
            let clock = clock.clone();
            async move { clock.sleep(Duration::from_secs(3600)).await }
        });
        clock.wait_for_waiters(1).await;
        pending.abort();
        let _ = pending.await;
        assert_eq!(clock.pending_waiters(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn system_clock_reports_wall_time_and_past_deadlines_resolve_without_waiting() {
        let clock = SystemClock;
        let before = Utc::now();
        let now = clock.now_utc();
        assert!(now >= before);
        clock.sleep_until(now - TimeDelta::seconds(5)).await;
        clock.sleep(Duration::ZERO).await;
    }

    #[test]
    fn deadline_after_saturates_instead_of_overflowing() {
        assert_eq!(
            deadline_after(start(), Duration::MAX),
            DateTime::<Utc>::MAX_UTC
        );
    }
}
