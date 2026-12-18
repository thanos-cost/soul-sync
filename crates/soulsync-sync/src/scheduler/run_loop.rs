//! The loop that starts every run and poll tick.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tokio::sync::OwnedMutexGuard;
use tracing::instrument::WithSubscriber as _;

use crate::pipeline::{PipelineRunStatus, RunTrigger};

use super::shared::{emit_activity_change, Call, Shared, State};
use super::{schedule, PowerEvent, PowerEventError, SchedulerError, SchedulerExit};

/// Whether the loop may start runner calls.
enum Gate<'a> {
    Ready,
    /// The Mac is asleep or the owner paused the engine. Nothing starts.
    Held,
    /// Waiting for slskd to report logged in, check after check.
    Settling(Pin<Box<dyn Future<Output = ()> + Send + 'a>>),
}

pub(super) async fn run(shared: &Arc<Shared>) -> Result<SchedulerExit, SchedulerError> {
    let _closed = CloseOnExit(shared);
    let power = &shared.deps.power;
    let mut next_event = power.next_event();
    recover(shared).await?;
    if shared.stop.is_cancelled() {
        return Ok(SchedulerExit::Shutdown);
    }
    let mut next_scheduled = shared.next_scheduled()?;
    // What the loop knows of the two things that hold runs. The pause is read from `State`.
    let mut asleep = false;
    let mut gate = if missed_while_closed(shared)? {
        // The saved time stays as it is until the catch-up run starts, so a quit before then
        // leaves the run owed.
        tracing::info!("a scheduled run was missed, waiting for slskd to report logged in");
        shared
            .state()
            .pending
            .get_or_insert(RunTrigger::WakeCatchUp);
        Gate::Settling(Box::pin(wait_for_login(shared)))
    } else {
        shared.persist_next_run_at(next_scheduled)?;
        Gate::Ready
    };

    loop {
        if shared.stop.is_cancelled() {
            return Ok(SchedulerExit::Shutdown);
        }
        let now = shared.deps.clock.now_utc();
        // Under one lock, so a flip that lands between the two cannot be missed.
        let paused_change = {
            let mut state = shared.state();
            let change = take_pause_change(&mut state);
            if change.is_none() {
                state.gate_open = matches!(gate, Gate::Ready);
            }
            change
        };
        if let Some(paused) = paused_change {
            gate = on_pause_change(shared, paused, asleep);
        }
        let rescheduled = std::mem::take(&mut shared.state().rescheduled);
        if rescheduled || now >= next_scheduled {
            let reached = !rescheduled;
            // A settings read that fails must not end the loop, or spin it.
            next_scheduled = shared.next_scheduled().unwrap_or_else(|error| {
                tracing::error!(cause = %error, "could not read the daily time");
                later(now, Duration::from_secs(24 * 60 * 60))
            });
            if reached {
                scheduled_time_reached(shared, next_scheduled);
            }
        }
        if std::mem::take(&mut shared.state().activity_changed) {
            let events = Arc::clone(&shared.deps.events);
            tokio::spawn(emit_activity_change(events).with_current_subscriber());
        }

        // A poll tick falls due one interval after the last runner call ended.
        let (wants_work, tick_at) = {
            let state = shared.state();
            let tick_at = state
                .idle_since
                .map_or(now, |at| later(at, shared.deps.intervals.active_poll));
            let free = state.ready() && state.active.is_none();
            let wants_work = free && (state.pending.is_some() || now >= tick_at);
            (wants_work, (free && !wants_work).then_some(tick_at))
        };
        let deadline = tick_at.map_or(next_scheduled, |tick| tick.min(next_scheduled));

        tokio::select! {
            biased;
            () = shared.stop.cancelled() => {}
            // Ahead of everything that starts work: on wake the clock and a Sleep that was
            // never handled are ready at the same moment.
            event = &mut next_event => match event {
                Ok(event) => {
                    gate = on_power_event(shared, event, &mut asleep);
                    next_event = power.next_event();
                }
                Err(PowerEventError::Closed) => return Ok(SchedulerExit::PowerSourceClosed),
                Err(error) => {
                    tracing::warn!(cause = %error, "power event not received");
                    let clock = &shared.deps.clock;
                    let wait = shared.deps.intervals.wake_check_gap;
                    next_event = Box::pin(async move {
                        clock.sleep(wait).await;
                        power.next_event().await
                    });
                }
            },
            () = shared.wake.notified() => {}
            permit = Arc::clone(&shared.work).lock_owned(), if wants_work => start(shared, permit),
            () = settled(&mut gate) => {
                tracing::info!("slskd is logged in, resuming");
                shared.state().idle_since = None;
                gate = Gate::Ready;
            }
            () = shared.deps.clock.sleep_until(deadline) => {}
        }
    }
}

/// However the loop ends, the handles stop accepting work and the call in progress is cancelled.
struct CloseOnExit<'a>(&'a Shared);

impl Drop for CloseOnExit<'_> {
    fn drop(&mut self) {
        self.0.stop.cancel();
        if let Some(active) = &self.0.state().active {
            active.cancel.cancel();
        }
    }
}

/// Close what an earlier process left open, before anything else touches songs or the library.
async fn recover(shared: &Shared) -> Result<(), SchedulerError> {
    let _permit = shared.work.lock().await;
    if shared.stop.is_cancelled() {
        return Ok(());
    }
    shared.close_leftover_run(PipelineRunStatus::Failed)?;
    let reset = shared.deps.lifecycle.reset_stuck_searching_songs()?;
    if reset > 0 {
        tracing::info!(songs = reset, "reset songs left searching to new");
    }
    shared.unless_abandoned(shared.prepare()).await;
    shared.recovered.cancel();
    Ok(())
}

/// Whether a run is owed at launch: a scheduled time passed since the last run that started and
/// was not interrupted, because the app was closed or the Mac off at that time, or a run that
/// sleep cut short never ran again before the app quit.
///
/// The saved `next_run_at` is the earliest time a run is owed from: a scheduled time no run has
/// served, or the moment sleep cut a run short. Without one, the first scheduled time after the
/// last run stands in. With no history either, nothing was missed. A run cut short by quitting
/// saved the next scheduled time when it started, so it is not owed.
fn missed_while_closed(shared: &Shared) -> Result<bool, SchedulerError> {
    let deps = &shared.deps;
    let last_started = deps
        .lifecycle
        .store()
        .last_run_started_not_interrupted()?
        .and_then(|started| DateTime::parse_from_rfc3339(&started).ok())
        .map(|started| started.with_timezone(&Utc));
    let due = match (deps.settings.next_run_at()?, last_started) {
        (Some(saved), _) => saved,
        (None, Some(started)) => {
            schedule::next_occurrence(deps.time_zone, deps.settings.scheduled_time()?, started)
        }
        (None, None) => return Ok(false),
    };
    Ok(due <= deps.clock.now_utc() && last_started.is_none_or(|started| started < due))
}

/// Owe a run for the time that just passed, unless one is in progress.
fn scheduled_time_reached(shared: &Shared, next_scheduled: DateTime<Utc>) {
    let reported_live = shared.run_reported_live();
    let running = {
        let mut state = shared.state();
        let running = state.running(reported_live);
        if !running {
            let trigger = if state.ready() {
                RunTrigger::Scheduled
            } else {
                RunTrigger::WakeCatchUp
            };
            state.pending.get_or_insert(trigger);
        }
        running
    };
    if running {
        tracing::info!("scheduled time reached during a run, starting no second run");
        if let Err(error) = shared.persist_next_run_at(next_scheduled) {
            tracing::error!(cause = %error, "could not save the next run time");
        }
    }
}

/// The new pause state, once, when [`Scheduler::set_paused`](super::Scheduler::set_paused) has
/// flipped it since the loop last looked. Closes the gate, as sleep does.
fn take_pause_change(state: &mut State) -> Option<bool> {
    if state.pause_handled == state.pause_epoch {
        return None;
    }
    state.pause_handled = state.pause_epoch;
    state.close_gate();
    Some(state.paused)
}

/// Wait for slskd, the one way the gate opens again after a sleep or a pause.
fn settle(shared: &Shared) -> Gate<'_> {
    Gate::Settling(Box::pin(wait_for_login(shared)))
}

fn on_power_event<'a>(shared: &'a Shared, event: PowerEvent, asleep: &mut bool) -> Gate<'a> {
    shared.state().close_gate();
    match event {
        PowerEvent::Sleep => {
            *asleep = true;
            tracing::info!("sleep: pausing scheduled runs and transfer polling");
            Gate::Held
        }
        PowerEvent::Wake => {
            *asleep = false;
            if shared.state().paused {
                tracing::info!("wake: the engine is paused, runs stay held until resume");
                Gate::Held
            } else {
                tracing::info!("wake: waiting for slskd to report logged in");
                settle(shared)
            }
        }
    }
}

/// The owner paused or resumed the engine. Pause is sleep without the Mac, and resume is wake
/// without the Mac, unless the Mac is still asleep.
fn on_pause_change(shared: &Shared, paused: bool, asleep: bool) -> Gate<'_> {
    if paused {
        tracing::info!("pause: holding runs and transfer polling");
        Gate::Held
    } else if asleep {
        tracing::info!("resume: the Mac is asleep, runs stay held until wake");
        Gate::Held
    } else {
        tracing::info!("resume: waiting for slskd to report logged in");
        settle(shared)
    }
}

/// Return once slskd has reported logged in on the required number of checks in a row, one gap
/// apart. A connection that went stale during sleep fails a check and starts the count again.
async fn wait_for_login(shared: &Shared) {
    let intervals = shared.deps.intervals;
    let mut passes = 0;
    loop {
        match shared.deps.slskd.ensure_ready().await {
            Ok(_) => passes += 1,
            Err(error) => {
                passes = 0;
                tracing::debug!(cause = %error, "slskd is not logged in yet");
            }
        }
        if passes >= intervals.wake_checks_required.max(1) {
            return;
        }
        shared.deps.clock.sleep(intervals.wake_check_gap).await;
    }
}

async fn settled(gate: &mut Gate<'_>) {
    match gate {
        Gate::Settling(check) => check.await,
        Gate::Ready | Gate::Held => std::future::pending().await,
    }
}

/// Start the pending run, or else a poll tick, on its own task so the loop keeps listening.
fn start(shared: &Arc<Shared>, permit: OwnedMutexGuard<()>) {
    let trigger = shared.state().pending;
    if trigger.is_some() {
        // Before the call is active, so no moment shows an active run that is not live.
        shared.mark_run_live();
    }
    let Some(call) = Call::begin(shared, permit, trigger.is_some()) else {
        if trigger.is_some() {
            shared.clear_current_run();
        }
        return;
    };
    if trigger.is_some() {
        shared.state().pending = None;
    }
    tokio::spawn(
        async move {
            let shared = call.shared();
            shared
                .unless_abandoned(async {
                    match trigger {
                        Some(trigger) => run_once(&call, trigger).await,
                        None => poll_tick(&call).await,
                    }
                })
                .await;
        }
        .with_current_subscriber(),
    );
}

async fn run_once(call: &Call, trigger: RunTrigger) {
    let shared = call.shared();
    shared.prepare().await;
    if call.cancel.is_cancelled() {
        // Sleep or pause arrived before the run began, so it is still owed.
        shared.state().pending.get_or_insert(trigger);
        return;
    }
    // From here on the scheduled time this run serves is no longer owed.
    if let Err(error) = shared
        .next_scheduled()
        .and_then(|next| shared.persist_next_run_at(next))
    {
        tracing::error!(cause = %error, "could not save the next run time");
    }
    match shared.deps.runner.run_once(trigger, &call.cancel).await {
        // Sleep and pause hold the scheduler, so a run either cut short is owed again after wake
        // or resume. A shutdown cancels the same token and ends the loop, so it owes nothing.
        Ok(outcome)
            if outcome.status == PipelineRunStatus::Interrupted && !shared.stop.is_cancelled() =>
        {
            tracing::info!(
                trigger = ?trigger,
                "run interrupted by sleep or pause, it runs again after wake or resume"
            );
            shared.state().pending.get_or_insert(trigger);
            // Saved too, so a quit before the rerun starts leaves it owed at the next launch.
            if let Err(error) = shared.persist_next_run_at(shared.deps.clock.now_utc()) {
                tracing::error!(cause = %error, "could not save the owed run");
            }
        }
        Ok(_) => {}
        Err(error) => tracing::error!(cause = %error, "pipeline run failed"),
    }
}

async fn poll_tick(call: &Call) {
    let shared = call.shared();
    shared.prepare().await;
    if call.cancel.is_cancelled() {
        return;
    }
    if let Err(error) = shared.deps.runner.poll_and_deliver(&call.cancel).await {
        tracing::warn!(cause = %error, "poll tick failed");
    }
}

fn later(at: DateTime<Utc>, by: Duration) -> DateTime<Utc> {
    TimeDelta::from_std(by)
        .ok()
        .and_then(|delta| at.checked_add_signed(delta))
        .unwrap_or(DateTime::<Utc>::MAX_UTC)
}
