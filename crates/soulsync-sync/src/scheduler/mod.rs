//! `Scheduler`: when the pipeline runs. Daily schedule, Run Now, active poll ticks, sleep and
//! wake, one run at a time, and graceful shutdown.
//!
//! # Architecture and design choice
//!
//! Two shapes were compared.
//!
//! 1. Each caller (daily timer, Activity page, `run-now`, wake catch-up) starts a run itself and
//!    shares a lock. Sleep handling, the wake settle, and the "already running" answer would be
//!    repeated at each caller, and a caller could forget the lock.
//! 2. One [`Scheduler::run`] loop owns every start. Callers ask through
//!    [`Scheduler::trigger_run`], which answers with a [`TriggerOutcome`]. Power events arrive
//!    through a [`PowerEventSource`]. The loop drives a [`PipelineRunner`], so it depends on no
//!    concrete pipeline service.
//!
//! This module uses shape 2.
//!
//! # Behavior
//!
//! - Startup, before anything else: close the `running` row a crash left as `failed`, reset stuck
//!   `searching` songs to `new` (both through `SongLifecycle`), then
//!   `PipelineRunner::prepare_at_startup` (dest temp sweep and source folder reconcile). The
//!   preparation is retried before each later runner call until it succeeds with the dest root
//!   there, so a drive plugged in late is reconciled before anything is delivered to it.
//! - Launch: one catch-up run when a scheduled time passed since the last run that started and
//!   was not interrupted, or when sleep cut a run short and the app quit before it ran again, and
//!   none otherwise. It waits for slskd as a wake does.
//! - Daily schedule: the next local `ScheduledTime` in [`ScheduleTimeZone`], compared with
//!   `Clock::now_utc` after every wait. A time that arrives during a run starts no second run.
//!   `engine.next_run_at` holds the earliest scheduled time no run has served, so a catch-up that
//!   never started is still owed at the next launch.
//! - Active ticks: `PipelineRunner::poll_and_deliver` one `SchedulerIntervals::active_poll` after
//!   the last runner call ended, while awake. Never during a run.
//! - `PowerEvent::Sleep`: cancel the call in progress and stop ticking. No tick means no stall
//!   counter advances. A run that sleep cancels is owed again and starts after the wake settles,
//!   because sleep pauses the scheduler. `engine.next_run_at` then holds the moment
//!   sleep cut it short, so a quit before the rerun starts leaves it owed at the next launch.
//! - `PowerEvent::Wake`: require `SchedulerIntervals::wake_checks_required` consecutive
//!   `Slskd::ensure_ready` passes `wake_check_gap` apart (a failure resets the count) before any
//!   tick or run. Run one catch-up when a scheduled time passed during sleep.
//! - [`Scheduler::set_paused`]: pause is sleep that the owner asks for, and resume is the wake
//!   that follows it. The loop holds one gate for both. Sleep and pause each close it the same
//!   way (cancel the call in progress, start nothing). It opens only when the Mac is awake and
//!   the engine is not paused, and then waits for slskd as a wake does. A wake while paused and a
//!   resume while the Mac sleeps therefore open nothing. The pause lives in memory: a new
//!   `Scheduler` starts unpaused. `EngineStatus::paused` mirrors it.
//! - [`Scheduler::shutdown`]: cancel the active run, wait up to `shutdown_grace` for it to return
//!   (`Pipeline` finishes its own row as `interrupted`), drop it if it has not, mark a row still
//!   `running` as `interrupted`, call `Slskd::cleanup_owned_searches`, and end the loop.

mod activity;
mod error;
mod power;
mod run_loop;
mod schedule;
mod shared;

use std::sync::{Arc, PoisonError};
use std::time::Duration;

use chrono::FixedOffset;

pub use activity::{ActivityService, ActivitySnapshot, PipelineRunSummary, PipelineStatus};
pub use error::SchedulerError;
pub use power::{
    ChannelPowerSource, FakePowerSource, PowerEvent, PowerEventError, PowerEventSender,
    PowerEventSource, PowerFuture,
};

use crate::clock::Clock;
use crate::delivery::DeliveryBatchOutcome;
use crate::events::SyncEventObserver;
use crate::pacing;
use crate::pipeline::{PipelineRunStatus, PipelineRunner, RunTrigger};
use crate::settings::{EngineSettings, ScheduledTime};
use crate::slskd::Slskd;
use crate::songs::SongLifecycle;
use crate::status::EngineStatusStore;

use shared::{emit_activity_change, Call, Shared};

/// Time zone in which the daily `"HH:MM"` schedule is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScheduleTimeZone {
    /// The Mac's local time zone, daylight saving included. Production.
    SystemLocal,
    /// A fixed UTC offset. Tests.
    Fixed(FixedOffset),
}

/// Scheduler timings. [`Default`] takes them from [`crate::pacing`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchedulerIntervals {
    pub active_poll: Duration,
    pub wake_check_gap: Duration,
    pub wake_checks_required: u32,
    pub shutdown_grace: Duration,
}

impl Default for SchedulerIntervals {
    fn default() -> Self {
        Self {
            active_poll: pacing::ACTIVE_POLL_INTERVAL,
            wake_check_gap: pacing::LOGIN_CHECK_GAP,
            wake_checks_required: pacing::LOGIN_CHECKS_REQUIRED,
            shutdown_grace: pacing::SHUTDOWN_GRACE,
        }
    }
}

/// Everything [`Scheduler`] depends on.
#[derive(Clone)]
pub struct SchedulerDeps {
    pub runner: Arc<dyn PipelineRunner>,
    pub slskd: Arc<dyn Slskd>,
    pub power: Arc<dyn PowerEventSource>,
    pub clock: Arc<dyn Clock>,
    pub settings: EngineSettings,
    pub status: Arc<EngineStatusStore>,
    pub lifecycle: SongLifecycle,
    pub events: Arc<dyn SyncEventObserver>,
    pub time_zone: ScheduleTimeZone,
    pub intervals: SchedulerIntervals,
}

/// The answer to [`Scheduler::trigger_run`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerOutcome {
    /// A run started.
    Started,
    /// A run is already in progress; no second run started.
    AlreadyRunning,
    /// The scheduler is starting, the Mac is asleep, or slskd has not been seen logged in since
    /// the wake, resume or launch. The run starts once that is over.
    Deferred,
    /// The owner paused the engine. The run starts after the resume, once slskd is seen logged
    /// in. A pause that is still waiting for the loop to handle it answers `Paused` too.
    Paused,
}

/// How [`Scheduler::run`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchedulerExit {
    /// [`Scheduler::shutdown`] was called.
    Shutdown,
    /// The power event source closed and the loop stopped.
    PowerSourceClosed,
}

/// What [`Scheduler::shutdown`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShutdownOutcome {
    /// A run was in progress when shutdown began.
    pub run_was_active: bool,
    /// `pipeline_runs` rows the scheduler marked `interrupted` itself, after the grace period.
    pub runs_marked_interrupted: usize,
    /// Searches removed from slskd by `cleanup_owned_searches`.
    pub searches_cleaned: usize,
}

/// Cloneable handle to the one scheduler loop.
#[derive(Clone)]
pub struct Scheduler {
    shared: Arc<Shared>,
}

impl Scheduler {
    pub fn new(deps: SchedulerDeps) -> Self {
        Self {
            shared: Arc::new(Shared::new(deps)),
        }
    }

    /// Run startup recovery, then the scheduling loop until [`Self::shutdown`] or until the power
    /// source closes. The shell spawns this once on the engine runtime. A second call returns
    /// [`SchedulerError::AlreadyStarted`].
    pub async fn run(&self) -> Result<SchedulerExit, SchedulerError> {
        if std::mem::replace(&mut self.shared.state().loop_started, true) {
            return Err(SchedulerError::AlreadyStarted);
        }
        if self.shared.stop.is_cancelled() {
            return Ok(SchedulerExit::Shutdown);
        }
        self.show_paused_in_status();
        run_loop::run(&self.shared).await
    }

    /// A new scheduler starts unpaused, so `EngineStatus` must not keep saying paused for a
    /// scheduler that no longer exists.
    fn show_paused_in_status(&self) {
        let _one_at_a_time = self
            .shared
            .pausing
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let paused = self.shared.state().paused;
        if let Err(error) = self.shared.deps.status.set_paused(paused) {
            tracing::warn!(cause = %error, "could not show the pause in the engine status");
        }
    }

    /// Ask for a run now. Never starts a second run.
    ///
    /// [`TriggerOutcome::Started`] means the run is accepted. It begins as soon as a poll tick or
    /// delivery already in progress returns. A run that has reported itself finished no longer
    /// counts as in progress, because the Activity page already shows the pipeline idle. The new
    /// run is accepted and begins once that run's call returns.
    pub fn trigger_run(&self, trigger: RunTrigger) -> Result<TriggerOutcome, SchedulerError> {
        if self.shared.stop.is_cancelled() {
            return Err(SchedulerError::Stopped);
        }
        let reported_live = self.shared.run_reported_live();
        let outcome = {
            let mut state = self.shared.state();
            if state.running(reported_live) || (state.ready() && state.pending.is_some()) {
                TriggerOutcome::AlreadyRunning
            } else {
                state.pending.get_or_insert(trigger);
                state.activity_changed = true;
                if state.ready() {
                    TriggerOutcome::Started
                } else if state.paused {
                    TriggerOutcome::Paused
                } else {
                    TriggerOutcome::Deferred
                }
            }
        };
        self.shared.wake.notify_one();
        Ok(outcome)
    }

    /// Pause or resume the engine, as a sleep and a wake do. Pausing cancels the run in progress
    /// (it ends `interrupted` and runs again after the resume) and holds scheduled runs, catch-up
    /// runs and transfer polling. Resuming waits for slskd to report logged in on
    /// `SchedulerIntervals::wake_checks_required` checks in a row, then runs one catch-up run if a
    /// scheduled time passed. A request that matches the current state changes and logs nothing.
    ///
    /// Fails with [`SchedulerError::Stopped`] after shutdown, and with [`SchedulerError::Status`]
    /// when `EngineStatus` refuses, as while the built-in engine is off. Nothing changes then.
    /// [`Self::deliver_now`] is the owner's own request and still runs while paused.
    pub fn set_paused(&self, paused: bool) -> Result<(), SchedulerError> {
        if self.shared.stop.is_cancelled() {
            return Err(SchedulerError::Stopped);
        }
        let _one_at_a_time = self
            .shared
            .pausing
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.shared.state().paused == paused {
            return Ok(());
        }
        // The status goes first and outside the state lock: its observers run on this thread.
        self.shared.deps.status.set_paused(paused)?;
        {
            let mut state = self.shared.state();
            state.paused = paused;
            state.pause_epoch += 1;
        }
        self.shared.wake.notify_one();
        Ok(())
    }

    /// Persist a new daily time and recompute `next_run_at` at once. While a missed run is still
    /// waiting to start, the saved `next_run_at` stays so that a quit does not forget the run.
    pub fn reschedule(&self, time: ScheduledTime) -> Result<(), SchedulerError> {
        if self.shared.stop.is_cancelled() {
            return Err(SchedulerError::Stopped);
        }
        self.shared.deps.settings.set_scheduled_time(time)?;
        let owed = self.shared.state().pending == Some(RunTrigger::WakeCatchUp);
        if !owed {
            self.shared
                .persist_next_run_at(self.shared.next_scheduled()?)?;
        }
        self.shared.state().rescheduled = true;
        self.shared.wake.notify_one();
        Ok(())
    }

    /// Deliver everything ready now, waiting for startup recovery and for any active run or tick
    /// to finish first. An unavailable dest root is
    /// `SchedulerError::Runner(PipelineError::Delivery(DeliveryError::DestUnavailable))`.
    pub async fn deliver_now(&self) -> Result<DeliveryBatchOutcome, SchedulerError> {
        let shared = &self.shared;
        let permit = tokio::select! {
            biased;
            () = shared.stop.cancelled() => return Err(SchedulerError::Stopped),
            permit = async {
                shared.recovered.cancelled().await;
                Arc::clone(&shared.work).lock_owned().await
            } => permit,
        };
        let call = Call::begin(shared, permit, false).ok_or(SchedulerError::Stopped)?;
        let delivery = async {
            shared.prepare().await;
            shared.deps.runner.deliver_now(&call.cancel).await
        };
        match shared.unless_abandoned(delivery).await {
            Some(outcome) => Ok(outcome?),
            None => Err(SchedulerError::Stopped),
        }
    }

    /// Cancel any run, wait up to the grace period, mark leftovers `interrupted`, clean owned
    /// searches, and stop the loop. Idempotent.
    pub async fn shutdown(&self) -> Result<ShutdownOutcome, SchedulerError> {
        let shared = &self.shared;
        let _one_at_a_time = shared.shutting_down.lock().await;
        let run_was_active = {
            let mut state = shared.state();
            state.shutdown = true;
            state.pending = None;
            if let Some(active) = &state.active {
                active.cancel.cancel();
            }
            state.active.as_ref().is_some_and(|active| active.is_run)
        };
        shared.stop.cancel();
        tracing::info!(run_was_active, "shutdown: stopping the scheduler");

        let clock = &shared.deps.clock;
        let grace = shared.deps.intervals.shutdown_grace;
        let _idle = tokio::select! {
            biased;
            idle = shared.work.lock() => idle,
            () = clock.sleep(grace) => {
                tracing::warn!("shutdown: the call in progress did not stop in time, dropping it");
                shared.abandon.cancel();
                shared.work.lock().await
            }
        };
        // A failure to record the run must not skip the search sweep.
        let marked = shared.close_leftover_run(PipelineRunStatus::Interrupted);
        shared.clear_current_run();
        let searches_cleaned = tokio::select! {
            biased;
            swept = shared.deps.slskd.cleanup_owned_searches() => swept.unwrap_or_else(|error| {
                tracing::error!(cause = %error, "shutdown: could not delete owned searches");
                0
            }),
            () = clock.sleep(grace) => {
                tracing::error!(cause = "timed out", "shutdown: could not delete owned searches");
                0
            }
        };
        if run_was_active {
            let events = Arc::clone(&shared.deps.events);
            tokio::select! {
                biased;
                () = emit_activity_change(events) => {}
                () = clock.sleep(grace) => {}
            }
        }
        Ok(ShutdownOutcome {
            run_was_active,
            runs_marked_interrupted: marked?,
            searches_cleaned,
        })
    }
}
