//! Delay and refusal controls shared by the Phase 5 fakes.
//!
//! Each fake port (`FakeSyncEventObserver`, `FakeRescanTrigger`, `FakePipelineRunner`,
//! `FakePowerSource`) holds a [`FaultPlan`] per call kind. A test sets a delay, measured on the
//! fake's [`Clock`] so a `FakeClock` controls it, and queues refusals. Every call counts, refused
//! or not.

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use crate::clock::Clock;

type RefusalFactory<E> = Box<dyn Fn() -> E + Send + Sync>;

pub(crate) struct FaultPlan<E> {
    state: Mutex<FaultState<E>>,
}

struct FaultState<E> {
    delay: Option<Duration>,
    refusals: VecDeque<E>,
    refuse_always: Option<RefusalFactory<E>>,
    calls: usize,
}

impl<E> FaultPlan<E> {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(FaultState {
                delay: None,
                refusals: VecDeque::new(),
                refuse_always: None,
                calls: 0,
            }),
        }
    }

    /// Delay every later call by `delay` on the fake's clock, or remove the delay with `None`.
    pub(crate) fn set_delay(&self, delay: Option<Duration>) {
        self.lock().delay = delay;
    }

    /// Refuse the next call that has no earlier queued refusal with `error`.
    pub(crate) fn refuse_next(&self, error: E) {
        self.lock().refusals.push_back(error);
    }

    /// Refuse every call (after queued refusals run out) with a fresh error from `factory`, or
    /// stop with `None`.
    pub(crate) fn refuse_always(&self, factory: Option<RefusalFactory<E>>) {
        self.lock().refuse_always = factory;
    }

    pub(crate) fn calls(&self) -> usize {
        self.lock().calls
    }

    /// Count the call, wait the configured delay on `clock`, then return the next refusal if any.
    pub(crate) async fn enter(&self, clock: &dyn Clock) -> Result<(), E> {
        let (delay, refusal) = {
            let mut state = self.lock();
            state.calls += 1;
            let refusal = match state.refusals.pop_front() {
                Some(error) => Some(error),
                None => state.refuse_always.as_ref().map(|factory| factory()),
            };
            (state.delay, refusal)
        };
        if let Some(delay) = delay {
            clock.sleep(delay).await;
        }
        match refusal {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, FaultState<E>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::FakeClock;
    use chrono::{DateTime, Utc};
    use std::sync::Arc;

    #[tokio::test(flavor = "current_thread")]
    async fn plan_delays_on_the_fake_clock_refuses_in_order_and_counts_calls() {
        let clock = FakeClock::new(
            DateTime::parse_from_rfc3339("2026-12-08T00:00:00Z")
                .expect("timestamp")
                .with_timezone(&Utc),
        );
        let plan: Arc<FaultPlan<&'static str>> = Arc::new(FaultPlan::new());
        plan.refuse_next("first");
        assert_eq!(plan.enter(&clock).await, Err("first"));
        assert_eq!(plan.enter(&clock).await, Ok(()));

        plan.refuse_always(Some(Box::new(|| "always")));
        assert_eq!(plan.enter(&clock).await, Err("always"));
        plan.refuse_always(None);

        plan.set_delay(Some(Duration::from_secs(5)));
        let delayed = tokio::spawn({
            let plan = Arc::clone(&plan);
            let clock = clock.clone();
            async move { plan.enter(&clock).await }
        });
        clock.wait_for_waiters(1).await;
        assert!(!delayed.is_finished());
        clock.advance(Duration::from_secs(5));
        assert_eq!(delayed.await.expect("delayed call"), Ok(()));
        assert_eq!(plan.calls(), 4);
    }
}
