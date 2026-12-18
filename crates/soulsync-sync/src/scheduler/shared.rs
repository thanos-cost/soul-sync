//! What the scheduler loop, Deliver Now, shutdown, and every handle share.
//!
//! One `work` lock is held for the whole of every [`crate::PipelineRunner`] call, so no two calls
//! ever run at once. A [`Call`] guard records the call in [`State`] and tidies up after it,
//! however it ends.

use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use chrono::{DateTime, Utc};
use tokio::sync::{Notify, OwnedMutexGuard};

use crate::cancel::CancelToken;
use crate::events::{SyncChange, SyncDomain, SyncEventObserver};
use crate::logging;
use crate::pipeline::{HeadlineLevel, PipelineRunStatus, PipelineStage, RunTrigger};
use crate::status::EngineRunStatus;

use super::{schedule, SchedulerDeps, SchedulerError};

pub(super) struct Shared {
    pub(super) deps: SchedulerDeps,
    state: Mutex<State>,
    pub(super) work: Arc<tokio::sync::Mutex<()>>,
    /// Something in [`State`] changed and the loop should look again.
    pub(super) wake: Notify,
    /// Cancelled once nothing more will start.
    pub(super) stop: CancelToken,
    /// Cancelled once startup recovery is done. Nothing is delivered before then.
    pub(super) recovered: CancelToken,
    /// Cancelled when shutdown stops waiting for the call in progress.
    pub(super) abandon: CancelToken,
    pub(super) shutting_down: tokio::sync::Mutex<()>,
    /// Held by [`super::Scheduler::set_paused`] from the check of `State::paused` to the write of
    /// both it and `EngineStatus::paused`, so the two never disagree.
    pub(super) pausing: Mutex<()>,
}

#[derive(Default)]
pub(super) struct State {
    pub(super) loop_started: bool,
    /// [`super::Scheduler::shutdown`] has begun, and now owns the run history.
    pub(super) shutdown: bool,
    /// The loop is past startup, awake, and (after a wake or resume) has seen slskd logged in.
    /// Read it through [`State::ready`], which also takes the pause into account.
    pub(super) gate_open: bool,
    /// The owner paused the engine with [`super::Scheduler::set_paused`]. Held in memory only.
    pub(super) paused: bool,
    /// Counts the flips of `paused`.
    pub(super) pause_epoch: u64,
    /// The `pause_epoch` the loop has acted on. While it lags, a flip is still to be handled, so
    /// a pause and a resume that arrive before the loop looks again still make it wait for slskd.
    pub(super) pause_handled: u64,
    /// The one run asked for and not yet started.
    pub(super) pending: Option<RunTrigger>,
    pub(super) active: Option<Active>,
    /// When the last runner call ended. `None` makes a poll tick due at once.
    pub(super) idle_since: Option<DateTime<Utc>>,
    /// [`super::Scheduler::reschedule`] changed the daily time.
    pub(super) rescheduled: bool,
    preparation: Preparation,
    /// Something the Activity page shows has changed and no event has gone out yet.
    pub(super) activity_changed: bool,
}

/// The runner call in progress.
pub(super) struct Active {
    pub(super) is_run: bool,
    pub(super) cancel: CancelToken,
}

/// `PipelineRunner::prepare_at_startup`, which is owed until it succeeds with the dest root there.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Preparation {
    #[default]
    Due,
    /// Still due, and the reason is already logged.
    Failing,
    Done,
}

impl State {
    /// Runs and poll ticks may start: the loop's gate is open and the loop has handled every
    /// pause and resume. A pause shows at once, because the loop has not handled it yet. Once it
    /// has, it holds the gate shut until the resume.
    pub(super) fn ready(&self) -> bool {
        self.gate_open && self.pause_handled == self.pause_epoch
    }

    /// Close the gate: nothing new starts, and the call in progress is cancelled. Sleep and pause
    /// both start here.
    pub(super) fn close_gate(&mut self) {
        self.gate_open = false;
        if let Some(active) = &self.active {
            active.cancel.cancel();
        }
    }

    /// A run is in progress, has not been told to stop, and, by `reported_live`, has not reported
    /// itself finished.
    pub(super) fn running(&self, reported_live: bool) -> bool {
        reported_live
            && self
                .active
                .as_ref()
                .is_some_and(|active| active.is_run && !active.cancel.is_cancelled())
    }
}

impl Shared {
    pub(super) fn new(deps: SchedulerDeps) -> Self {
        Self {
            deps,
            state: Mutex::new(State::default()),
            work: Arc::new(tokio::sync::Mutex::new(())),
            wake: Notify::new(),
            stop: CancelToken::new(),
            recovered: CancelToken::new(),
            abandon: CancelToken::new(),
            shutting_down: tokio::sync::Mutex::new(()),
            pausing: Mutex::new(()),
        }
    }

    pub(super) fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The first scheduled time after now.
    pub(super) fn next_scheduled(&self) -> Result<DateTime<Utc>, SchedulerError> {
        Ok(schedule::next_occurrence(
            self.deps.time_zone,
            self.deps.settings.scheduled_time()?,
            self.deps.clock.now_utc(),
        ))
    }

    pub(super) fn persist_next_run_at(&self, at: DateTime<Utc>) -> Result<(), SchedulerError> {
        self.deps.settings.set_next_run_at(Some(at))?;
        self.state().activity_changed = true;
        Ok(())
    }

    /// Sweep temp files and reconcile source folders, unless that already succeeded.
    pub(super) async fn prepare(&self) {
        if self.state().preparation == Preparation::Done {
            return;
        }
        let result = self.deps.runner.prepare_at_startup().await;
        let next = match &result {
            Ok(prepared) if !prepared.dest_unavailable => Preparation::Done,
            _ => Preparation::Failing,
        };
        let previous = std::mem::replace(&mut self.state().preparation, next);
        if previous == Preparation::Due {
            match result {
                Ok(prepared) if prepared.dest_unavailable => {
                    tracing::warn!("dest root unavailable, startup preparation will be retried");
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::error!(cause = %error, "startup preparation failed");
                }
            }
        }
    }

    /// Run `call`, or drop it unfinished once shutdown stops waiting.
    pub(super) async fn unless_abandoned<T>(&self, call: impl Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            output = call => Some(output),
            () = self.abandon.cancelled() => None,
        }
    }

    /// Close the `running` row of a run that is no longer running, as `interrupted` or `failed`.
    /// Returns how many rows it closed.
    pub(super) fn close_leftover_run(
        &self,
        status: PipelineRunStatus,
    ) -> Result<usize, SchedulerError> {
        let lifecycle = &self.deps.lifecycle;
        let Some(run) = lifecycle.store().get_running_pipeline_run()? else {
            return Ok(0);
        };
        let now = self.deps.clock.now_utc();
        let level = if status == PipelineRunStatus::Interrupted {
            lifecycle.mark_run_interrupted(run.id, now)?;
            HeadlineLevel::Warning
        } else {
            lifecycle.mark_stale_running_runs_failed(now)?;
            HeadlineLevel::Error
        };
        logging::run_finished(run.id, status, level);
        Ok(1)
    }

    /// Whether `EngineStatus::current_run` is set. The scheduler sets it when a run starts, and the
    /// runner clears it when it reports the run finished, before its call returns. The Activity
    /// page shows the pipeline idle from then on, so the scheduler accepts the next run from then
    /// on too. Read it before taking the [`State`] lock.
    pub(super) fn run_reported_live(&self) -> bool {
        self.deps
            .status
            .snapshot()
            .map_or(true, |status| status.current_run().is_some())
    }

    /// Show the run as live from the moment it starts, before the runner reports its first stage.
    pub(super) fn mark_run_live(&self) {
        let starting = EngineRunStatus::new(PipelineStage::Starting.display_text());
        if let Err(error) = self.deps.status.set_current_run(Some(starting)) {
            tracing::error!(cause = %error, "could not show the run as live");
        }
    }

    pub(super) fn clear_current_run(&self) {
        if let Err(error) = self.deps.status.set_current_run(None) {
            tracing::error!(cause = %error, "could not clear the live run status");
        }
    }
}

/// Tell the webview the Activity page is stale. A refusal is logged and dropped.
pub(super) async fn emit_activity_change(events: Arc<dyn SyncEventObserver>) {
    let change = SyncChange::new([SyncDomain::Activity]);
    if let Err(error) = events.sync_changed(change).await {
        tracing::warn!(cause = %error, "sync event not delivered");
    }
}

/// One runner call, from the moment it holds the work lock until it is over.
pub(super) struct Call {
    shared: Arc<Shared>,
    permit: Option<OwnedMutexGuard<()>>,
    is_run: bool,
    pub(super) cancel: CancelToken,
}

impl Call {
    /// Record a call as active. `None` once the scheduler has stopped.
    pub(super) fn begin(
        shared: &Arc<Shared>,
        permit: OwnedMutexGuard<()>,
        is_run: bool,
    ) -> Option<Self> {
        let cancel = CancelToken::new();
        let mut state = shared.state();
        if state.shutdown || shared.stop.is_cancelled() {
            return None;
        }
        state.active = Some(Active {
            is_run,
            cancel: cancel.clone(),
        });
        drop(state);
        Some(Self {
            shared: Arc::clone(shared),
            permit: Some(permit),
            is_run,
            cancel,
        })
    }

    pub(super) fn shared(&self) -> &Shared {
        &self.shared
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        let shared = &self.shared;
        // `Pipeline` closes its own row. One still open here means the run errored, panicked, or
        // was dropped. During shutdown that is for `shutdown` to record.
        let shutting_down = shared.state().shutdown;
        if self.is_run && !shutting_down {
            let status = if self.cancel.is_cancelled() {
                PipelineRunStatus::Interrupted
            } else {
                PipelineRunStatus::Failed
            };
            if let Err(error) = shared.close_leftover_run(status) {
                tracing::error!(cause = %error, "could not close the run history row");
            }
            shared.clear_current_run();
        }
        {
            let mut state = shared.state();
            state.active = None;
            state.idle_since = Some(shared.deps.clock.now_utc());
            state.activity_changed |= self.is_run;
        }
        drop(self.permit.take());
        shared.wake.notify_one();
    }
}
