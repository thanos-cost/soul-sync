//! The port `Scheduler` drives: [`PipelineRunner`], with [`FakePipelineRunner`] for its tests.
//!
//! `Scheduler` decides when; `PipelineRunner` decides what. `Pipeline` implements the port over
//! `Sources`, `Transfers`, and `Delivery`, so `Scheduler` never holds those services and
//! its tests run beside `Delivery`, `Transfers`, and `Pipeline` on the fake.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use crate::cancel::CancelToken;
use crate::clock::Clock;
use crate::delivery::DeliveryBatchOutcome;
use crate::fault::FaultPlan;
use crate::status::EngineRunCounts;

use super::{
    HeadlineLevel, PipelineError, PipelineRunOutcome, PipelineRunStatus, PollAndDeliverOutcome,
    RunTrigger, StartupPreparation,
};

/// Object-safe boxed future returned by [`PipelineRunner`] methods.
pub type PipelineFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, PipelineError>> + Send + 'a>>;

/// Everything `Scheduler` asks of the pipeline. `Scheduler` guarantees at most one call of any
/// method runs at a time.
pub trait PipelineRunner: Send + Sync {
    /// One full run. Returns status `interrupted` (not an error) when `cancel` fires.
    fn run_once<'a>(
        &'a self,
        trigger: RunTrigger,
        cancel: &'a CancelToken,
    ) -> PipelineFuture<'a, PipelineRunOutcome>;

    /// One active tick between runs: a transfer poll, then delivery of anything ready.
    fn poll_and_deliver<'a>(
        &'a self,
        cancel: &'a CancelToken,
    ) -> PipelineFuture<'a, PollAndDeliverOutcome>;

    /// Deliver everything ready now (Deliver Now on the Activity page).
    fn deliver_now<'a>(
        &'a self,
        cancel: &'a CancelToken,
    ) -> PipelineFuture<'a, DeliveryBatchOutcome>;

    /// Before the first run after startup: sweep `.soulsync.tmp.*` from the dest root and
    /// reconcile source folders renamed while the app was closed.
    fn prepare_at_startup(&self) -> PipelineFuture<'_, StartupPreparation>;
}

/// The kinds of [`PipelineRunner`] call, for scripting [`FakePipelineRunner`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunnerCallKind {
    RunOnce,
    PollAndDeliver,
    DeliverNow,
    PrepareAtStartup,
}

/// One recorded [`FakePipelineRunner`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunnerCall {
    RunOnce(RunTrigger),
    PollAndDeliver,
    DeliverNow,
    PrepareAtStartup,
}

/// Test runner that records calls, can delay or refuse each kind, and measures how many calls ran
/// at once.
///
/// Delays run on the [`Clock`] given at construction. A delayed `run_once` that sees its
/// `CancelToken` fire returns status `interrupted` at once, as `Pipeline` does between stages.
pub struct FakePipelineRunner {
    clock: Arc<dyn Clock>,
    run_plan: FaultPlan<PipelineError>,
    poll_plan: FaultPlan<PipelineError>,
    deliver_plan: FaultPlan<PipelineError>,
    prepare_plan: FaultPlan<PipelineError>,
    calls: Mutex<Vec<RunnerCall>>,
    active: AtomicUsize,
    max_active: AtomicUsize,
    next_run_id: AtomicI64,
}

impl FakePipelineRunner {
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            run_plan: FaultPlan::new(),
            poll_plan: FaultPlan::new(),
            deliver_plan: FaultPlan::new(),
            prepare_plan: FaultPlan::new(),
            calls: Mutex::new(Vec::new()),
            active: AtomicUsize::new(0),
            max_active: AtomicUsize::new(0),
            next_run_id: AtomicI64::new(1),
        }
    }

    /// Delay every later call of `kind` by `delay` on the clock, or stop with `None`.
    pub fn set_delay(&self, kind: RunnerCallKind, delay: Option<Duration>) {
        self.plan(kind).set_delay(delay);
    }

    /// Refuse the next call of `kind` with [`PipelineError::Refused`].
    pub fn refuse_next(&self, kind: RunnerCallKind, detail: &str) {
        self.plan(kind).refuse_next(PipelineError::Refused {
            detail: detail.to_string(),
        });
    }

    /// Refuse every later call of `kind`, or stop with `None`.
    pub fn refuse_always(&self, kind: RunnerCallKind, detail: Option<&str>) {
        self.plan(kind).refuse_always(detail.map(|detail| {
            let detail = detail.to_string();
            Box::new(move || PipelineError::Refused {
                detail: detail.clone(),
            }) as Box<dyn Fn() -> PipelineError + Send + Sync>
        }));
    }

    /// Every call received, in order, refused ones included.
    pub fn calls(&self) -> Vec<RunnerCall> {
        lock(&self.calls).clone()
    }

    /// The most calls of any kind that were in progress at the same moment.
    pub fn max_concurrent_calls(&self) -> usize {
        self.max_active.load(Ordering::SeqCst)
    }

    fn plan(&self, kind: RunnerCallKind) -> &FaultPlan<PipelineError> {
        match kind {
            RunnerCallKind::RunOnce => &self.run_plan,
            RunnerCallKind::PollAndDeliver => &self.poll_plan,
            RunnerCallKind::DeliverNow => &self.deliver_plan,
            RunnerCallKind::PrepareAtStartup => &self.prepare_plan,
        }
    }

    fn begin(&self, call: RunnerCall) -> ActiveCall<'_> {
        lock(&self.calls).push(call);
        let now_active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_active.fetch_max(now_active, Ordering::SeqCst);
        ActiveCall {
            active: &self.active,
        }
    }
}

struct ActiveCall<'a> {
    active: &'a AtomicUsize,
}

impl Drop for ActiveCall<'_> {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
    }
}

impl PipelineRunner for FakePipelineRunner {
    fn run_once<'a>(
        &'a self,
        trigger: RunTrigger,
        cancel: &'a CancelToken,
    ) -> PipelineFuture<'a, PipelineRunOutcome> {
        Box::pin(async move {
            let _active = self.begin(RunnerCall::RunOnce(trigger));
            let started = self.clock.now_utc();
            let status = tokio::select! {
                entered = self.run_plan.enter(self.clock.as_ref()) => {
                    entered?;
                    PipelineRunStatus::Completed
                }
                () = cancel.cancelled() => PipelineRunStatus::Interrupted,
            };
            let duration = (self.clock.now_utc() - started)
                .to_std()
                .unwrap_or(Duration::ZERO);
            Ok(PipelineRunOutcome {
                run_id: self.next_run_id.fetch_add(1, Ordering::SeqCst),
                trigger,
                status,
                counts: EngineRunCounts::default(),
                headline: format!("fake run {}", status.as_str()),
                level: HeadlineLevel::Info,
                duration,
            })
        })
    }

    fn poll_and_deliver<'a>(
        &'a self,
        cancel: &'a CancelToken,
    ) -> PipelineFuture<'a, PollAndDeliverOutcome> {
        Box::pin(async move {
            let _active = self.begin(RunnerCall::PollAndDeliver);
            let mut outcome = PollAndDeliverOutcome::default();
            tokio::select! {
                entered = self.poll_plan.enter(self.clock.as_ref()) => entered?,
                () = cancel.cancelled() => outcome.poll.cancelled = true,
            }
            Ok(outcome)
        })
    }

    fn deliver_now<'a>(
        &'a self,
        cancel: &'a CancelToken,
    ) -> PipelineFuture<'a, DeliveryBatchOutcome> {
        Box::pin(async move {
            let _active = self.begin(RunnerCall::DeliverNow);
            tokio::select! {
                entered = self.deliver_plan.enter(self.clock.as_ref()) => entered?,
                () = cancel.cancelled() => {}
            }
            Ok(DeliveryBatchOutcome::default())
        })
    }

    fn prepare_at_startup(&self) -> PipelineFuture<'_, StartupPreparation> {
        Box::pin(async move {
            let _active = self.begin(RunnerCall::PrepareAtStartup);
            self.prepare_plan.enter(self.clock.as_ref()).await?;
            Ok(StartupPreparation::default())
        })
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::FakeClock;
    use chrono::{DateTime, Utc};

    fn clock() -> FakeClock {
        FakeClock::new(
            DateTime::parse_from_rfc3339("2026-12-08T00:00:00Z")
                .expect("timestamp")
                .with_timezone(&Utc),
        )
    }

    #[tokio::test(flavor = "current_thread")]
    async fn fake_runner_records_refuses_delays_and_honours_cancel() {
        let clock = clock();
        let runner = Arc::new(FakePipelineRunner::new(Arc::new(clock.clone())));
        let cancel = CancelToken::new();

        runner.refuse_next(RunnerCallKind::PrepareAtStartup, "disk asleep");
        assert!(matches!(
            runner.prepare_at_startup().await,
            Err(PipelineError::Refused { .. })
        ));

        let first = runner
            .run_once(RunTrigger::Manual, &cancel)
            .await
            .expect("first run");
        assert_eq!(first.status, PipelineRunStatus::Completed);
        assert_eq!(first.run_id, 1);

        runner.set_delay(RunnerCallKind::RunOnce, Some(Duration::from_secs(600)));
        let slow = tokio::spawn({
            let runner = Arc::clone(&runner);
            let cancel = cancel.clone();
            async move { runner.run_once(RunTrigger::Scheduled, &cancel).await }
        });
        clock.wait_for_waiters(1).await;
        clock.advance(Duration::from_secs(60));
        cancel.cancel();
        let interrupted = slow.await.expect("slow run task").expect("slow run");
        assert_eq!(interrupted.status, PipelineRunStatus::Interrupted);
        assert_eq!(interrupted.duration, Duration::from_secs(60));

        assert_eq!(
            runner.calls(),
            vec![
                RunnerCall::PrepareAtStartup,
                RunnerCall::RunOnce(RunTrigger::Manual),
                RunnerCall::RunOnce(RunTrigger::Scheduled),
            ]
        );
        assert_eq!(runner.max_concurrent_calls(), 1);

        runner.refuse_always(RunnerCallKind::PollAndDeliver, Some("slskd down"));
        let fresh = CancelToken::new();
        assert!(runner.poll_and_deliver(&fresh).await.is_err());
        runner.refuse_always(RunnerCallKind::PollAndDeliver, None);
        assert!(runner.poll_and_deliver(&fresh).await.is_ok());
        assert!(runner.deliver_now(&fresh).await.is_ok());
    }
}
