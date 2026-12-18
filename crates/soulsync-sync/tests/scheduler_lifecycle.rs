//! `Scheduler` and `ActivityService` driven on fakes: `FakePipelineRunner` (delays and refuses),
//! `FakeClock`, `FakePowerSource`, `InMemorySlskd` for the login checks, `FakeSyncEventObserver`,
//! and an in-memory `AppDb`.
//!
//! No test sleeps for real time. Every test runs on a current-thread runtime and nothing in the
//! seam leaves it, so [`Harness::settle`] lets the scheduler run until it waits again.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, FixedOffset, TimeZone, Utc};
use soulsync_core::app_db::AppDb;
use soulsync_core::core_migrations;
use soulsync_core::secrets::InMemorySecretStore;
use soulsync_core::settings::SettingsStore;
use soulsync_sync::slskd::{InMemorySlskd, SearchId, SlskdCall, SlskdError, UnavailableReason};
use soulsync_sync::songs::{
    NewSong, SearchMode, SongId, SongLifecycle, SongStatus, SongStore, SourceType,
};
use soulsync_sync::{
    sync_migrations, ActivityService, CancelToken, Clock, DeliveryBatchOutcome, DeliveryError,
    EngineRunStatus, EngineSettings, EngineStatus, EngineStatusError, EngineStatusObserver,
    EngineStatusStore, FakeClock, FakePipelineRunner, FakePowerSource, FakeSyncEventObserver,
    HeadlineLevel, IgnoringEngineStatusObserver, PipelineError, PipelineFuture, PipelineRunOutcome,
    PipelineRunStatus, PipelineRunner, PipelineStatus, PollAndDeliverOutcome, PowerEvent,
    PowerEventError, RunTrigger, RunnerCall, RunnerCallKind, ScheduleTimeZone, ScheduledTime,
    Scheduler, SchedulerDeps, SchedulerError, SchedulerExit, SchedulerIntervals, ShutdownOutcome,
    SlskdHelperState, StartupPreparation, SyncChange, SyncDomain, SyncEventError,
    SyncEventObserver, TriggerOutcome,
};
use tokio::task::JoinHandle;
use tracing::instrument::WithSubscriber as _;

// ---------------------------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------------------------

/// 2026-12-07 `hour:minute` UTC.
fn utc(day: u32, hour: u32, minute: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, day, hour, minute, 0)
        .single()
        .expect("timestamp")
}

fn at(raw: &str) -> ScheduledTime {
    ScheduledTime::parse(raw).expect("schedule time")
}

fn logged_out() -> SlskdError {
    SlskdError::Unavailable {
        reason: UnavailableReason::LoggedOut { server_state: None },
        detail: "logged out".to_string(),
    }
}

struct Harness {
    clock: Arc<FakeClock>,
    runner: Arc<FakePipelineRunner>,
    slskd: Arc<InMemorySlskd>,
    power: Arc<FakePowerSource>,
    events: Arc<FakeSyncEventObserver>,
    lifecycle: SongLifecycle,
    settings: EngineSettings,
    status: Arc<EngineStatusStore>,
}

impl Harness {
    /// A fresh app database, with the clock at 2026-12-07 12:00 UTC.
    fn new() -> Self {
        let db = Arc::new(
            AppDb::open_in_memory(&[core_migrations(), sync_migrations()]).expect("open app db"),
        );
        let clock = Arc::new(FakeClock::new(utc(7, 12, 0)));
        let dyn_clock: Arc<dyn Clock> = clock.clone();
        Self {
            runner: Arc::new(FakePipelineRunner::new(Arc::clone(&dyn_clock))),
            slskd: Arc::new(InMemorySlskd::with_clock(Arc::clone(&dyn_clock))),
            power: Arc::new(FakePowerSource::new(Arc::clone(&dyn_clock))),
            events: Arc::new(FakeSyncEventObserver::new(Arc::clone(&dyn_clock))),
            lifecycle: SongLifecycle::new(SongStore::new(Arc::clone(&db))),
            settings: EngineSettings::new(
                SettingsStore::new(db),
                Arc::new(InMemorySecretStore::new()),
            ),
            status: Arc::new(EngineStatusStore::new(
                EngineStatus::from_slskd(SlskdHelperState::Stopped),
                Arc::new(IgnoringEngineStatusObserver),
            )),
            clock,
        }
    }

    /// A scheduler on these fakes. The schedule is read two hours east of UTC, so a test that
    /// confuses local time with UTC fails.
    fn scheduler(&self) -> Scheduler {
        self.scheduler_with(self.runner.clone())
    }

    fn scheduler_with(&self, runner: Arc<dyn PipelineRunner>) -> Scheduler {
        Scheduler::new(SchedulerDeps {
            runner,
            slskd: self.slskd.clone(),
            power: self.power.clone(),
            clock: self.clock.clone(),
            settings: self.settings.clone(),
            status: self.status.clone(),
            lifecycle: self.lifecycle.clone(),
            events: self.events.clone(),
            time_zone: ScheduleTimeZone::Fixed(FixedOffset::east_opt(2 * 3600).expect("offset")),
            intervals: SchedulerIntervals::default(),
        })
    }

    fn activity(&self, scheduler: &Scheduler) -> ActivityService {
        ActivityService::new(
            scheduler.clone(),
            self.lifecycle.store().clone(),
            self.settings.clone(),
            self.status.clone(),
        )
    }

    /// A search slskd still stores for the engine.
    fn owned_search(&self, id: &str) {
        self.slskd
            .add_owned_search(SearchId::new(id).expect("search id"))
            .expect("owned search");
    }

    /// Spawn the loop and let it run until it waits.
    async fn start(
        &self,
        scheduler: &Scheduler,
    ) -> JoinHandle<Result<SchedulerExit, SchedulerError>> {
        let scheduler = scheduler.clone();
        let handle = tokio::spawn(async move { scheduler.run().await }.with_current_subscriber());
        self.settle().await;
        handle
    }

    /// Let every ready task run until all of them wait.
    async fn settle(&self) {
        for _ in 0..200 {
            tokio::task::yield_now().await;
        }
    }

    /// Move the clock and let the scheduler react.
    async fn advance(&self, duration: Duration) {
        self.clock.advance(duration);
        self.settle().await;
    }

    /// Send a power event and let the scheduler react.
    async fn push(&self, event: PowerEvent) {
        self.power.push(event);
        self.settle().await;
    }

    /// The runner calls other than the active poll ticks, in order.
    fn runs_and_deliveries(&self) -> Vec<RunnerCall> {
        self.runner
            .calls()
            .into_iter()
            .filter(|call| !matches!(call, RunnerCall::PollAndDeliver))
            .collect()
    }

    fn scheduled_runs(&self) -> usize {
        self.runner
            .calls()
            .iter()
            .filter(|call| matches!(call, RunnerCall::RunOnce(RunTrigger::Scheduled)))
            .count()
    }

    fn next_run_at(&self) -> Option<DateTime<Utc>> {
        self.settings.next_run_at().expect("read next_run_at")
    }

    fn ticks(&self) -> usize {
        self.runner
            .calls()
            .iter()
            .filter(|call| matches!(call, RunnerCall::PollAndDeliver))
            .count()
    }

    /// A finished run in the history.
    fn completed_run(&self, started: DateTime<Utc>) {
        let start = self
            .lifecycle
            .start_pipeline_run(started)
            .expect("start run");
        self.lifecycle
            .finish_pipeline_run(
                &PipelineRunOutcome {
                    run_id: start.run_id,
                    trigger: RunTrigger::Scheduled,
                    status: PipelineRunStatus::Completed,
                    counts: Default::default(),
                    headline: "done".to_string(),
                    level: HeadlineLevel::Info,
                    duration: Duration::from_secs(60),
                },
                started + chrono::TimeDelta::seconds(60),
            )
            .expect("finish run");
    }

    fn newest_run(&self) -> soulsync_sync::songs::PipelineRunRecord {
        self.lifecycle
            .store()
            .recent_pipeline_runs(1)
            .expect("read runs")
            .into_iter()
            .next()
            .expect("a pipeline run")
    }

    /// A song left `searching`, as a crash mid-search leaves it.
    fn searching_song(&self, id: &str) -> SongId {
        let sid = SongId::new(id).expect("song id");
        self.lifecycle
            .store()
            .add_songs(
                &[NewSong {
                    source_id: sid.clone(),
                    source_type: SourceType::Textfile,
                    search_mode: SearchMode::Track,
                    raw_title: "Radiohead - Creep".to_string(),
                    artist: "Radiohead".to_string(),
                    title: "Creep".to_string(),
                    version: None,
                    source_table_id: None,
                }],
                None,
            )
            .expect("add song");
        self.lifecycle.begin_search(&sid).expect("begin search");
        sid
    }

    fn song_status(&self, id: &SongId) -> SongStatus {
        self.lifecycle
            .store()
            .get_song(id)
            .expect("read song")
            .expect("song exists")
            .status
    }
}

// ---------------------------------------------------------------------------------------------
// Startup
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn startup_recovers_what_a_crash_left_before_the_first_poll_tick() {
    let h = Harness::new();
    h.lifecycle
        .start_pipeline_run(utc(7, 11, 0))
        .expect("crashed run");
    let song = h.searching_song("tf:stuck");

    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;

    assert_eq!(h.newest_run().status, PipelineRunStatus::Failed);
    assert_eq!(h.song_status(&song), SongStatus::New);
    assert_eq!(
        h.runner.calls(),
        vec![RunnerCall::PrepareAtStartup, RunnerCall::PollAndDeliver]
    );

    h.advance(Duration::from_secs(10)).await;
    h.advance(Duration::from_secs(10)).await;
    assert_eq!(h.ticks(), 3, "one tick every 10 seconds");
    assert_eq!(h.runs_and_deliveries(), vec![RunnerCall::PrepareAtStartup]);
}

// ---------------------------------------------------------------------------------------------
// Daily schedule
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn the_daily_time_is_read_locally_persisted_and_fires_once_each_day() {
    let h = Harness::new();
    // 15:00 two hours east of UTC is 13:00 UTC.
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");

    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    assert_eq!(h.next_run_at(), Some(utc(7, 13, 0)));
    assert_eq!(h.scheduled_runs(), 0, "no run before the scheduled time");

    h.advance(Duration::from_secs(3599)).await;
    assert_eq!(h.scheduled_runs(), 0);
    h.advance(Duration::from_secs(1)).await;
    assert_eq!(h.scheduled_runs(), 1);
    assert_eq!(h.next_run_at(), Some(utc(8, 13, 0)));

    h.advance(Duration::from_secs(24 * 3600)).await;
    assert_eq!(h.scheduled_runs(), 2);
    assert_eq!(h.next_run_at(), Some(utc(9, 13, 0)));
}

#[tokio::test(flavor = "current_thread")]
async fn reschedule_persists_the_new_time_at_once_and_the_old_time_never_fires() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;

    scheduler.reschedule(at("18:30")).expect("reschedule");
    assert_eq!(h.settings.scheduled_time().expect("time"), at("18:30"));
    assert_eq!(h.next_run_at(), Some(utc(7, 16, 30)));
    h.settle().await;

    h.advance(Duration::from_secs(3600)).await;
    assert_eq!(h.scheduled_runs(), 0, "13:00 UTC is no longer scheduled");
    h.advance(Duration::from_secs(3 * 3600 + 1800)).await;
    assert_eq!(h.scheduled_runs(), 1);
    assert_eq!(h.next_run_at(), Some(utc(8, 16, 30)));
}

// ---------------------------------------------------------------------------------------------
// One run at a time
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn a_second_trigger_during_a_run_starts_no_second_run() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    h.runner
        .set_delay(RunnerCallKind::RunOnce, Some(Duration::from_secs(2 * 3600)));
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;

    assert_eq!(
        scheduler.trigger_run(RunTrigger::Manual).expect("trigger"),
        TriggerOutcome::Started
    );
    assert_eq!(
        scheduler.trigger_run(RunTrigger::RunNow).expect("trigger"),
        TriggerOutcome::AlreadyRunning,
        "accepted and not yet picked up"
    );
    h.settle().await;
    assert_eq!(
        scheduler.trigger_run(RunTrigger::RunNow).expect("trigger"),
        TriggerOutcome::AlreadyRunning,
        "in progress"
    );
    let ticks = h.ticks();

    // The daily time arrives while the run is still going.
    h.advance(Duration::from_secs(3600)).await;
    assert_eq!(h.ticks(), ticks, "no poll tick overlaps a run");
    assert_eq!(h.next_run_at(), Some(utc(8, 13, 0)));

    h.advance(Duration::from_secs(3600)).await;
    h.advance(Duration::from_secs(10)).await;
    assert_eq!(
        h.runs_and_deliveries(),
        vec![
            RunnerCall::PrepareAtStartup,
            RunnerCall::RunOnce(RunTrigger::Manual)
        ]
    );
    assert!(h.ticks() > ticks, "ticks resume after the run");
    assert_eq!(h.runner.max_concurrent_calls(), 1);

    assert_eq!(
        scheduler.trigger_run(RunTrigger::Manual).expect("trigger"),
        TriggerOutcome::Started,
        "a finished run does not block the next one"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_refused_run_or_tick_leaves_the_scheduler_running() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    h.runner
        .refuse_next(RunnerCallKind::PollAndDeliver, "slskd down");
    h.runner.refuse_next(RunnerCallKind::RunOnce, "disk asleep");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;

    h.advance(Duration::from_secs(3600)).await;
    h.advance(Duration::from_secs(10)).await;
    h.advance(Duration::from_secs(24 * 3600)).await;
    h.advance(Duration::from_secs(10)).await;

    assert_eq!(h.scheduled_runs(), 2, "the day after the refused run fires");
    assert_eq!(h.ticks(), 3, "the refused tick, then one after each run");
}

// ---------------------------------------------------------------------------------------------
// Sleep and wake
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn sleep_cancels_the_run_and_stops_every_poll_tick() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    h.runner
        .set_delay(RunnerCallKind::RunOnce, Some(Duration::from_secs(600)));
    let scheduler = h.scheduler_with(RowRunner::new(&h));
    let _loop = h.start(&scheduler).await;
    scheduler.trigger_run(RunTrigger::Manual).expect("trigger");
    h.settle().await;

    h.push(PowerEvent::Sleep).await;
    assert_eq!(h.newest_run().status, PipelineRunStatus::Interrupted);

    let ticks = h.ticks();
    for _ in 0..6 {
        h.advance(Duration::from_secs(10)).await;
    }
    assert_eq!(h.ticks(), ticks, "no tick, so no stall counter advances");
    assert_eq!(
        scheduler.trigger_run(RunTrigger::Manual).expect("trigger"),
        TriggerOutcome::Deferred
    );
    h.settle().await;
    assert_eq!(
        h.runs_and_deliveries().len(),
        2,
        "nothing starts while asleep"
    );
}

/// Sleep pauses the scheduler. A run that
/// sleep cut short is owed again, and starts once the wake settles.
#[tokio::test(flavor = "current_thread")]
async fn a_scheduled_run_that_sleep_interrupts_runs_again_after_wake_settles() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    h.runner
        .set_delay(RunnerCallKind::RunOnce, Some(Duration::from_secs(600)));
    let scheduler = h.scheduler_with(RowRunner::new(&h));
    let _loop = h.start(&scheduler).await;
    h.advance(Duration::from_secs(3600)).await;
    let scheduled = RunnerCall::RunOnce(RunTrigger::Scheduled);
    assert_eq!(h.runs_and_deliveries().last(), Some(&scheduled));

    h.push(PowerEvent::Sleep).await;
    assert_eq!(h.newest_run().status, PipelineRunStatus::Interrupted);
    h.advance(Duration::from_secs(3 * 3600)).await;
    assert_eq!(h.scheduled_runs(), 1, "nothing starts while asleep");

    h.runner.set_delay(RunnerCallKind::RunOnce, None);
    h.push(PowerEvent::Wake).await;
    h.advance(Duration::from_secs(5)).await;
    assert_eq!(h.scheduled_runs(), 2, "the interrupted run starts again");
    assert_eq!(h.runs_and_deliveries().last(), Some(&scheduled));
    assert_eq!(h.newest_run().status, PipelineRunStatus::Completed);

    // It served the day's time once: the next run is tomorrow's.
    h.advance(Duration::from_secs(12 * 3600)).await;
    assert_eq!(h.scheduled_runs(), 2);
}

/// Start the 15:00 run, which takes 10 minutes, and let sleep cut it short.
async fn scheduled_run_cut_short_by_sleep(h: &Harness) -> Scheduler {
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    h.runner
        .set_delay(RunnerCallKind::RunOnce, Some(Duration::from_secs(600)));
    h.scheduler_with(RowRunner::new(h))
}

#[tokio::test(flavor = "current_thread")]
async fn a_second_sleep_during_the_rerun_owes_one_more_run_and_no_more() {
    let h = Harness::new();
    let scheduler = scheduled_run_cut_short_by_sleep(&h).await;
    let _loop = h.start(&scheduler).await;
    h.advance(Duration::from_secs(3600)).await;
    h.push(PowerEvent::Sleep).await;
    h.push(PowerEvent::Wake).await;
    h.advance(Duration::from_secs(5)).await;
    assert_eq!(h.scheduled_runs(), 2, "the rerun started");

    h.push(PowerEvent::Sleep).await;
    assert_eq!(h.newest_run().status, PipelineRunStatus::Interrupted);
    h.runner.set_delay(RunnerCallKind::RunOnce, None);
    h.push(PowerEvent::Wake).await;
    h.advance(Duration::from_secs(5)).await;

    assert_eq!(h.scheduled_runs(), 3, "one more rerun");
    assert_eq!(h.newest_run().status, PipelineRunStatus::Completed);
    h.advance(Duration::from_secs(12 * 3600)).await;
    assert_eq!(h.scheduled_runs(), 3, "and no more until tomorrow");
}

/// A run that sleep cut short is owed. The app quits while the Mac sleeps, so the rerun never
/// starts in that session: the next launch runs it once, after slskd reports logged in.
#[tokio::test(flavor = "current_thread")]
async fn a_rerun_owed_after_sleep_runs_once_at_the_next_launch_when_the_app_quit_while_asleep() {
    let h = Harness::new();
    let scheduler = scheduled_run_cut_short_by_sleep(&h).await;
    let _first = h.start(&scheduler).await;
    h.advance(Duration::from_secs(3600)).await;
    h.push(PowerEvent::Sleep).await;
    assert_eq!(h.newest_run().status, PipelineRunStatus::Interrupted);
    scheduler.shutdown().await.expect("quit while asleep");
    h.advance(Duration::from_secs(2 * 3600)).await;

    h.runner.set_delay(RunnerCallKind::RunOnce, None);
    let relaunched = h.scheduler_with(RowRunner::new(&h));
    let _second = h.start(&relaunched).await;
    h.advance(Duration::from_secs(5)).await;

    let catch_up = RunnerCall::RunOnce(RunTrigger::WakeCatchUp);
    let catch_ups = |h: &Harness| {
        h.runner
            .calls()
            .iter()
            .filter(|call| **call == catch_up)
            .count()
    };
    assert_eq!(catch_ups(&h), 1, "{:?}", h.runner.calls());
    assert_eq!(h.newest_run().status, PipelineRunStatus::Completed);
    assert_eq!(h.next_run_at(), Some(utc(8, 13, 0)));
    h.advance(Duration::from_secs(12 * 3600)).await;
    assert_eq!(catch_ups(&h), 1, "and no more");
}

/// A run cut short by quitting, not by sleep, is not owed: the next launch starts no run.
#[tokio::test(flavor = "current_thread")]
async fn a_run_cut_short_by_quitting_is_not_run_again_at_the_next_launch() {
    let h = Harness::new();
    let scheduler = scheduled_run_cut_short_by_sleep(&h).await;
    let _first = h.start(&scheduler).await;
    h.advance(Duration::from_secs(3600)).await;
    scheduler.shutdown().await.expect("quit during the run");
    assert_eq!(h.newest_run().status, PipelineRunStatus::Interrupted);
    h.advance(Duration::from_secs(2 * 3600)).await;

    let relaunched = h.scheduler_with(RowRunner::new(&h));
    let _second = h.start(&relaunched).await;
    h.advance(Duration::from_secs(600)).await;

    assert_eq!(h.scheduled_runs(), 1);
    assert!(!h
        .runner
        .calls()
        .contains(&RunnerCall::RunOnce(RunTrigger::WakeCatchUp)));
}

#[tokio::test(flavor = "current_thread")]
async fn a_rerun_that_fails_is_not_run_again() {
    let h = Harness::new();
    let scheduler = scheduled_run_cut_short_by_sleep(&h).await;
    let _loop = h.start(&scheduler).await;
    h.advance(Duration::from_secs(3600)).await;
    h.push(PowerEvent::Sleep).await;
    h.runner.set_delay(RunnerCallKind::RunOnce, None);
    h.runner.refuse_next(RunnerCallKind::RunOnce, "disk asleep");
    h.push(PowerEvent::Wake).await;
    h.advance(Duration::from_secs(5)).await;

    assert_eq!(h.scheduled_runs(), 2, "the rerun started");
    assert_eq!(h.newest_run().status, PipelineRunStatus::Failed);
    h.advance(Duration::from_secs(12 * 3600)).await;
    assert_eq!(h.scheduled_runs(), 2, "the failed rerun is not run again");
}

#[tokio::test(flavor = "current_thread")]
async fn a_sleep_before_the_run_has_begun_leaves_the_run_owed() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    h.runner
        .refuse_next(RunnerCallKind::PrepareAtStartup, "not mounted yet");
    h.runner
        .refuse_next(RunnerCallKind::PrepareAtStartup, "not mounted yet");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    // The run is still preparing when the Mac goes to sleep.
    h.runner.set_delay(
        RunnerCallKind::PrepareAtStartup,
        Some(Duration::from_secs(30)),
    );
    scheduler.trigger_run(RunTrigger::Manual).expect("trigger");
    h.settle().await;
    h.push(PowerEvent::Sleep).await;
    h.advance(Duration::from_secs(30)).await;
    let manual = RunnerCall::RunOnce(RunTrigger::Manual);
    assert!(!h.runner.calls().contains(&manual));

    h.runner.set_delay(RunnerCallKind::PrepareAtStartup, None);
    h.push(PowerEvent::Wake).await;
    h.advance(Duration::from_secs(5)).await;
    assert!(h.runner.calls().contains(&manual));
}

#[tokio::test(flavor = "current_thread")]
async fn a_sleep_and_wake_that_arrive_with_the_late_clock_still_wait_for_login() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;

    // The Mac froze before the loop saw the Sleep, so everything is ready at once on wake.
    h.power.push(PowerEvent::Sleep);
    h.power.push(PowerEvent::Wake);
    h.advance(Duration::from_secs(2 * 3600)).await;
    assert_eq!(h.runs_and_deliveries(), vec![RunnerCall::PrepareAtStartup]);

    h.advance(Duration::from_secs(5)).await;
    assert_eq!(
        h.runs_and_deliveries().last(),
        Some(&RunnerCall::RunOnce(RunTrigger::WakeCatchUp))
    );
}

#[tokio::test(flavor = "current_thread")]
async fn after_wake_nothing_starts_until_two_login_checks_in_a_row_pass() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    h.push(PowerEvent::Sleep).await;
    scheduler.trigger_run(RunTrigger::Manual).expect("trigger");
    let before = h.runner.calls();

    // First check passes, second fails, third passes: only one in a row so far.
    h.push(PowerEvent::Wake).await;
    assert_eq!(h.slskd.call_count(SlskdCall::EnsureReady), 1);
    h.slskd
        .refuse_next_call(SlskdCall::EnsureReady, logged_out());
    h.advance(Duration::from_secs(5)).await;
    assert_eq!(h.slskd.call_count(SlskdCall::EnsureReady), 2);
    h.advance(Duration::from_secs(5)).await;
    assert_eq!(h.slskd.call_count(SlskdCall::EnsureReady), 3);
    assert_eq!(h.runner.calls(), before, "the failed check reset the count");

    // Checks are five seconds apart, not back to back.
    h.advance(Duration::from_secs(4)).await;
    assert_eq!(h.slskd.call_count(SlskdCall::EnsureReady), 3);
    assert_eq!(h.runner.calls(), before);

    h.advance(Duration::from_secs(1)).await;
    assert_eq!(h.slskd.call_count(SlskdCall::EnsureReady), 4);
    assert_eq!(
        h.runs_and_deliveries().last(),
        Some(&RunnerCall::RunOnce(RunTrigger::Manual)),
        "the deferred run starts after the second pass"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_time_missed_during_sleep_runs_once_after_wake_settles() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    h.push(PowerEvent::Sleep).await;

    // Two scheduled times pass while asleep.
    h.advance(Duration::from_secs(2 * 24 * 3600)).await;
    assert_eq!(h.runs_and_deliveries(), vec![RunnerCall::PrepareAtStartup]);

    h.push(PowerEvent::Wake).await;
    assert_eq!(h.runs_and_deliveries(), vec![RunnerCall::PrepareAtStartup]);
    h.advance(Duration::from_secs(5)).await;
    h.advance(Duration::from_secs(10)).await;

    assert_eq!(
        h.runs_and_deliveries(),
        vec![
            RunnerCall::PrepareAtStartup,
            RunnerCall::RunOnce(RunTrigger::WakeCatchUp)
        ]
    );
    assert_eq!(h.next_run_at(), Some(utc(9, 13, 0)));
}

#[tokio::test(flavor = "current_thread")]
async fn a_wake_with_no_missed_time_starts_no_run() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    h.push(PowerEvent::Sleep).await;
    h.advance(Duration::from_secs(600)).await;
    let ticks = h.ticks();
    h.push(PowerEvent::Wake).await;
    h.advance(Duration::from_secs(5)).await;

    assert_eq!(h.runs_and_deliveries(), vec![RunnerCall::PrepareAtStartup]);
    assert_eq!(h.ticks(), ticks + 1, "polling resumes at once");
}

#[tokio::test(flavor = "current_thread")]
async fn slow_and_refused_power_events_still_reach_the_scheduler() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;

    // The source takes longer than a poll interval to hand the event over.
    h.power.set_delay(Some(Duration::from_secs(25)));
    h.power.push(PowerEvent::Sleep);
    h.settle().await;
    for _ in 0..3 {
        h.advance(Duration::from_secs(10)).await;
    }
    let ticks = h.ticks();
    h.advance(Duration::from_secs(60)).await;
    assert_eq!(h.ticks(), ticks, "the slow Sleep arrived");

    h.power.set_delay(None);
    h.power.refuse_next(PowerEventError::Refused {
        detail: "observer not ready".to_string(),
    });
    h.push(PowerEvent::Wake).await;
    h.advance(Duration::from_secs(5)).await;
    h.advance(Duration::from_secs(5)).await;
    assert!(h.ticks() > ticks, "the refused Wake was asked for again");
}

#[tokio::test(flavor = "current_thread")]
async fn a_closed_power_source_ends_the_loop() {
    let h = Harness::new();
    let scheduler = h.scheduler();
    let handle = h.start(&scheduler).await;
    h.power.close();
    h.settle().await;

    assert!(matches!(
        handle.await.expect("loop task"),
        Ok(SchedulerExit::PowerSourceClosed)
    ));
    assert!(matches!(
        scheduler.trigger_run(RunTrigger::Manual),
        Err(SchedulerError::Stopped)
    ));
}

// ---------------------------------------------------------------------------------------------
// Launch: one catch-up run, only for a scheduled time missed since the last run that started
// ---------------------------------------------------------------------------------------------

/// The clock reads 2026-12-07 12:00 UTC and the daily time is 13:00 UTC.
fn launch_harness() -> Harness {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    h
}

#[tokio::test(flavor = "current_thread")]
async fn missed_run_at_launch_starts_one_run_after_two_login_checks() {
    let h = launch_harness();
    // The Mac was off at 13:00 on the 6th.
    h.completed_run(utc(5, 13, 0));
    h.settings
        .set_next_run_at(Some(utc(6, 13, 0)))
        .expect("saved by the last launch");
    h.slskd
        .refuse_next_call(SlskdCall::EnsureReady, logged_out());

    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    h.advance(Duration::from_secs(5)).await;
    assert_eq!(h.slskd.call_count(SlskdCall::EnsureReady), 2);
    assert_eq!(
        h.runner.calls(),
        vec![RunnerCall::PrepareAtStartup],
        "no search before slskd has been logged in twice"
    );

    h.advance(Duration::from_secs(5)).await;
    h.advance(Duration::from_secs(10)).await;
    assert_eq!(
        h.runs_and_deliveries(),
        vec![
            RunnerCall::PrepareAtStartup,
            RunnerCall::RunOnce(RunTrigger::WakeCatchUp)
        ]
    );
    assert_eq!(h.next_run_at(), Some(utc(7, 13, 0)));
}

#[tokio::test(flavor = "current_thread")]
async fn no_missed_run_at_launch_starts_none() {
    let h = launch_harness();
    h.completed_run(utc(6, 13, 0));
    h.settings
        .set_next_run_at(Some(utc(7, 13, 0)))
        .expect("saved by the last launch");

    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    h.advance(Duration::from_secs(600)).await;

    assert_eq!(h.runs_and_deliveries(), vec![RunnerCall::PrepareAtStartup]);
    assert_eq!(h.slskd.call_count(SlskdCall::EnsureReady), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn launch_right_after_a_completed_run_starts_none() {
    let h = launch_harness();
    h.completed_run(utc(7, 11, 59));
    h.settings
        .set_next_run_at(Some(utc(7, 13, 0)))
        .expect("saved by the last launch");

    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    h.advance(Duration::from_secs(600)).await;

    assert_eq!(h.runs_and_deliveries(), vec![RunnerCall::PrepareAtStartup]);
}

#[tokio::test(flavor = "current_thread")]
async fn a_saved_time_that_a_later_run_already_covered_is_not_missed() {
    let h = launch_harness();
    // The app crashed in a run before it saved the next time.
    h.settings
        .set_next_run_at(Some(utc(6, 13, 0)))
        .expect("stale");
    h.lifecycle
        .start_pipeline_run(utc(6, 13, 0))
        .expect("crashed run");

    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    h.advance(Duration::from_secs(600)).await;

    assert_eq!(h.runs_and_deliveries(), vec![RunnerCall::PrepareAtStartup]);
    assert_eq!(h.next_run_at(), Some(utc(7, 13, 0)));
}

#[tokio::test(flavor = "current_thread")]
async fn run_history_alone_shows_a_missed_time_and_a_fresh_install_has_none() {
    let fresh = launch_harness();
    let scheduler = fresh.scheduler();
    let _loop = fresh.start(&scheduler).await;
    fresh.advance(Duration::from_secs(600)).await;
    assert_eq!(
        fresh.runs_and_deliveries(),
        vec![RunnerCall::PrepareAtStartup]
    );

    let h = launch_harness();
    h.completed_run(utc(5, 13, 0));
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    h.advance(Duration::from_secs(5)).await;
    assert_eq!(
        h.runs_and_deliveries().last(),
        Some(&RunnerCall::RunOnce(RunTrigger::WakeCatchUp))
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_missed_run_stays_owed_when_the_app_quits_before_slskd_logs_in() {
    let h = launch_harness();
    h.completed_run(utc(5, 13, 0));
    h.settings
        .set_next_run_at(Some(utc(6, 13, 0)))
        .expect("saved");
    h.slskd
        .refuse_every_call(SlskdCall::EnsureReady, Some(logged_out()));

    let scheduler = h.scheduler();
    let first = h.start(&scheduler).await;
    h.advance(Duration::from_secs(60)).await;
    first.abort();
    let _ = first.await;

    h.slskd.refuse_every_call(SlskdCall::EnsureReady, None);
    let scheduler = h.scheduler();
    let _second = h.start(&scheduler).await;
    h.advance(Duration::from_secs(5)).await;

    assert_eq!(
        h.runs_and_deliveries(),
        vec![
            RunnerCall::PrepareAtStartup,
            RunnerCall::PrepareAtStartup,
            RunnerCall::RunOnce(RunTrigger::WakeCatchUp)
        ]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn saving_the_schedule_does_not_forget_a_run_that_is_still_owed() {
    let h = launch_harness();
    h.completed_run(utc(5, 13, 0));
    h.settings
        .set_next_run_at(Some(utc(6, 13, 0)))
        .expect("saved");
    h.slskd
        .refuse_every_call(SlskdCall::EnsureReady, Some(logged_out()));
    let scheduler = h.scheduler();
    let first = h.start(&scheduler).await;

    scheduler.reschedule(at("18:30")).expect("reschedule");
    h.settle().await;
    first.abort();
    let _ = first.await;
    h.slskd.refuse_every_call(SlskdCall::EnsureReady, None);
    let scheduler = h.scheduler();
    let _second = h.start(&scheduler).await;
    h.advance(Duration::from_secs(5)).await;

    assert_eq!(
        h.runs_and_deliveries().last(),
        Some(&RunnerCall::RunOnce(RunTrigger::WakeCatchUp))
    );
    assert_eq!(h.next_run_at(), Some(utc(7, 16, 30)));
}

#[tokio::test(flavor = "current_thread")]
async fn reschedule_recomputes_when_the_caller_saved_the_time_first() {
    let h = launch_harness();
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;

    h.settings.set_scheduled_time(at("18:30")).expect("saved");
    scheduler.reschedule(at("18:30")).expect("reschedule");

    assert_eq!(h.next_run_at(), Some(utc(7, 16, 30)));
}

// ---------------------------------------------------------------------------------------------
// A runner that keeps `pipeline_runs`, as `Pipeline` does, and can break that contract
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Behaviour {
    /// Open a row, run the fake, close the row with its outcome.
    KeepsContract,
    /// Never look at the cancel token.
    IgnoresCancel,
    /// Panic with the row still open.
    Panics,
}

struct RowRunner {
    fake: Arc<FakePipelineRunner>,
    lifecycle: SongLifecycle,
    clock: Arc<FakeClock>,
    behaviour: Mutex<Behaviour>,
    dest_unavailable: AtomicBool,
}

impl RowRunner {
    fn new(h: &Harness) -> Arc<Self> {
        Arc::new(Self {
            fake: h.runner.clone(),
            lifecycle: h.lifecycle.clone(),
            clock: h.clock.clone(),
            behaviour: Mutex::new(Behaviour::KeepsContract),
            dest_unavailable: AtomicBool::new(false),
        })
    }

    fn behave(&self, behaviour: Behaviour) {
        *self.behaviour.lock().expect("behaviour") = behaviour;
    }
}

impl PipelineRunner for RowRunner {
    fn run_once<'a>(
        &'a self,
        trigger: RunTrigger,
        cancel: &'a CancelToken,
    ) -> PipelineFuture<'a, PipelineRunOutcome> {
        Box::pin(async move {
            let behaviour = *self.behaviour.lock().expect("behaviour");
            let row = self.lifecycle.start_pipeline_run(self.clock.now_utc())?;
            assert!(behaviour != Behaviour::Panics, "scripted panic");
            let deaf = CancelToken::new();
            let cancel = if behaviour == Behaviour::IgnoresCancel {
                &deaf
            } else {
                cancel
            };
            let mut outcome = self.fake.run_once(trigger, cancel).await?;
            outcome.run_id = row.run_id;
            self.lifecycle
                .finish_pipeline_run(&outcome, self.clock.now_utc())?;
            Ok(outcome)
        })
    }

    fn poll_and_deliver<'a>(
        &'a self,
        cancel: &'a CancelToken,
    ) -> PipelineFuture<'a, PollAndDeliverOutcome> {
        self.fake.poll_and_deliver(cancel)
    }

    fn deliver_now<'a>(
        &'a self,
        cancel: &'a CancelToken,
    ) -> PipelineFuture<'a, DeliveryBatchOutcome> {
        Box::pin(async move {
            self.fake.deliver_now(cancel).await?;
            if self.dest_unavailable.load(Ordering::SeqCst) {
                return Err(PipelineError::Delivery(DeliveryError::DestUnavailable {
                    detail: "sentinel missing".to_string(),
                }));
            }
            Ok(DeliveryBatchOutcome {
                items: Vec::new(),
                rescan_requested: true,
            })
        })
    }

    fn prepare_at_startup(&self) -> PipelineFuture<'_, StartupPreparation> {
        Box::pin(async move {
            let mut prepared = self.fake.prepare_at_startup().await?;
            prepared.dest_unavailable = self.dest_unavailable.load(Ordering::SeqCst);
            Ok(prepared)
        })
    }
}

// ---------------------------------------------------------------------------------------------
// A run that ends badly
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn a_run_that_fails_or_panics_leaves_no_row_running_and_no_live_stage() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let runner = RowRunner::new(&h);
    let scheduler = h.scheduler_with(runner.clone());
    let _loop = h.start(&scheduler).await;

    for behaviour in [Behaviour::KeepsContract, Behaviour::Panics] {
        runner.behave(behaviour);
        if behaviour == Behaviour::KeepsContract {
            h.runner.refuse_next(RunnerCallKind::RunOnce, "disk asleep");
        }
        h.status
            .set_current_run(Some(EngineRunStatus::new("Searching tracks...")))
            .expect("live stage");
        scheduler.trigger_run(RunTrigger::Manual).expect("trigger");
        h.settle().await;

        assert_eq!(h.newest_run().status, PipelineRunStatus::Failed);
        assert!(h.status.snapshot().expect("status").current_run().is_none());
    }

    runner.behave(Behaviour::KeepsContract);
    scheduler.trigger_run(RunTrigger::Manual).expect("trigger");
    h.settle().await;
    assert_eq!(h.newest_run().status, PipelineRunStatus::Completed);
}

/// Reports each run finished as `Pipeline` does: it closes the row, clears the live stage and
/// tells the Activity page. Then it holds its call open until the test releases it, as a slow
/// `sync:changed` does.
struct ReportingRunner {
    fake: Arc<FakePipelineRunner>,
    lifecycle: SongLifecycle,
    clock: Arc<FakeClock>,
    status: Arc<EngineStatusStore>,
    events: Arc<FakeSyncEventObserver>,
    release: tokio::sync::Semaphore,
}

impl PipelineRunner for ReportingRunner {
    fn run_once<'a>(
        &'a self,
        trigger: RunTrigger,
        cancel: &'a CancelToken,
    ) -> PipelineFuture<'a, PipelineRunOutcome> {
        Box::pin(async move {
            let row = self.lifecycle.start_pipeline_run(self.clock.now_utc())?;
            let mut outcome = self.fake.run_once(trigger, cancel).await?;
            outcome.run_id = row.run_id;
            self.lifecycle
                .finish_pipeline_run(&outcome, self.clock.now_utc())?;
            self.status
                .set_current_run(None)
                .expect("clear the live stage");
            self.events
                .sync_changed(SyncChange::new([SyncDomain::Activity, SyncDomain::Songs]))
                .await
                .expect("tell the Activity page");
            self.release
                .acquire()
                .await
                .expect("release semaphore")
                .forget();
            Ok(outcome)
        })
    }

    fn poll_and_deliver<'a>(
        &'a self,
        cancel: &'a CancelToken,
    ) -> PipelineFuture<'a, PollAndDeliverOutcome> {
        self.fake.poll_and_deliver(cancel)
    }

    fn deliver_now<'a>(
        &'a self,
        cancel: &'a CancelToken,
    ) -> PipelineFuture<'a, DeliveryBatchOutcome> {
        self.fake.deliver_now(cancel)
    }

    fn prepare_at_startup(&self) -> PipelineFuture<'_, StartupPreparation> {
        self.fake.prepare_at_startup()
    }
}

#[tokio::test(flavor = "current_thread")]
async fn run_now_is_accepted_once_the_run_reports_finished_and_starts_after_it_returns() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let runner = Arc::new(ReportingRunner {
        fake: h.runner.clone(),
        lifecycle: h.lifecycle.clone(),
        clock: h.clock.clone(),
        status: h.status.clone(),
        events: h.events.clone(),
        release: tokio::sync::Semaphore::new(0),
    });
    let scheduler = h.scheduler_with(runner.clone());
    let activity = h.activity(&scheduler);
    let _loop = h.start(&scheduler).await;

    assert_eq!(
        activity
            .trigger_pipeline(RunTrigger::Manual)
            .expect("trigger"),
        TriggerOutcome::Started
    );
    h.settle().await;
    // The run has reported finished and its call has not returned yet.
    assert_eq!(h.newest_run().status, PipelineRunStatus::Completed);
    let page = activity.get_activity().expect("activity");
    assert_eq!(page.pipeline_status, PipelineStatus::Idle);

    assert_eq!(
        activity
            .trigger_pipeline(RunTrigger::RunNow)
            .expect("trigger"),
        TriggerOutcome::Started,
        "the page shows the run finished, so Run Now is accepted"
    );
    assert_eq!(
        activity
            .trigger_pipeline(RunTrigger::Manual)
            .expect("trigger"),
        TriggerOutcome::AlreadyRunning,
        "one run is owed already"
    );
    assert_eq!(
        h.runs_and_deliveries(),
        vec![
            RunnerCall::PrepareAtStartup,
            RunnerCall::RunOnce(RunTrigger::Manual)
        ],
        "the owed run waits for the first call to return"
    );

    runner.release.add_permits(1);
    h.settle().await;
    assert_eq!(
        h.runs_and_deliveries(),
        vec![
            RunnerCall::PrepareAtStartup,
            RunnerCall::RunOnce(RunTrigger::Manual),
            RunnerCall::RunOnce(RunTrigger::RunNow)
        ]
    );
    assert_eq!(h.runner.max_concurrent_calls(), 1);
    runner.release.add_permits(1);
    h.settle().await;
}

// ---------------------------------------------------------------------------------------------
// Deliver Now
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn deliver_now_waits_for_the_run_in_progress_and_returns_what_was_delivered() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    h.runner
        .set_delay(RunnerCallKind::RunOnce, Some(Duration::from_secs(60)));
    let runner = RowRunner::new(&h);
    let scheduler = h.scheduler_with(runner.clone());
    let _loop = h.start(&scheduler).await;
    let activity = h.activity(&scheduler);
    scheduler.trigger_run(RunTrigger::Manual).expect("trigger");
    h.settle().await;

    let delivery = tokio::spawn({
        let activity = activity.clone();
        async move { activity.trigger_delivery().await }
    });
    h.settle().await;
    assert!(!delivery.is_finished());
    h.advance(Duration::from_secs(60)).await;

    let delivered = delivery.await.expect("task").expect("delivery");
    assert!(delivered.rescan_requested);
    assert_eq!(
        h.runs_and_deliveries(),
        vec![
            RunnerCall::PrepareAtStartup,
            RunnerCall::RunOnce(RunTrigger::Manual),
            RunnerCall::DeliverNow
        ]
    );
    assert_eq!(h.runner.max_concurrent_calls(), 1);

    runner.dest_unavailable.store(true, Ordering::SeqCst);
    assert!(matches!(
        activity.trigger_delivery().await,
        Err(SchedulerError::Runner(PipelineError::Delivery(
            DeliveryError::DestUnavailable { .. }
        )))
    ));
}

#[tokio::test(flavor = "current_thread")]
async fn deliver_now_waits_for_startup_recovery() {
    let h = Harness::new();
    h.runner.set_delay(
        RunnerCallKind::PrepareAtStartup,
        Some(Duration::from_secs(30)),
    );
    let scheduler = h.scheduler();
    // Asked before the loop has started.
    let delivery = tokio::spawn({
        let scheduler = scheduler.clone();
        async move { scheduler.deliver_now().await }
    });
    h.settle().await;
    let _loop = h.start(&scheduler).await;
    assert!(!delivery.is_finished());
    h.advance(Duration::from_secs(30)).await;

    delivery.await.expect("task").expect("delivery");
    assert_eq!(
        h.runs_and_deliveries(),
        vec![RunnerCall::PrepareAtStartup, RunnerCall::DeliverNow]
    );
    assert_eq!(h.runner.max_concurrent_calls(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn startup_preparation_is_retried_until_the_dest_root_is_there() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    h.runner
        .refuse_next(RunnerCallKind::PrepareAtStartup, "reconcile failed");
    let runner = RowRunner::new(&h);
    runner.dest_unavailable.store(true, Ordering::SeqCst);
    let scheduler = h.scheduler_with(runner.clone());
    let _loop = h.start(&scheduler).await;

    // The drive is still unplugged at the next tick, then it appears.
    h.advance(Duration::from_secs(10)).await;
    runner.dest_unavailable.store(false, Ordering::SeqCst);
    h.advance(Duration::from_secs(10)).await;
    h.advance(Duration::from_secs(10)).await;

    use RunnerCall::{PollAndDeliver as Tick, PrepareAtStartup as Prepare};
    assert_eq!(
        h.runner.calls(),
        vec![Prepare, Prepare, Tick, Prepare, Tick, Prepare, Tick, Tick],
        "prepared before each delivery until it succeeds, then never again"
    );
}

// ---------------------------------------------------------------------------------------------
// Shutdown
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn shutdown_interrupts_the_run_sweeps_searches_and_ends_the_loop() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    h.runner
        .set_delay(RunnerCallKind::RunOnce, Some(Duration::from_secs(600)));
    let runner = RowRunner::new(&h);
    let scheduler = h.scheduler_with(runner);
    let handle = h.start(&scheduler).await;
    scheduler.trigger_run(RunTrigger::Manual).expect("trigger");
    h.settle().await;
    h.owned_search("left over");

    let outcome = scheduler.shutdown().await.expect("shutdown");

    assert_eq!(
        outcome,
        ShutdownOutcome {
            run_was_active: true,
            // The runner closed its own row inside the grace period.
            runs_marked_interrupted: 0,
            searches_cleaned: 1,
        }
    );
    assert_eq!(h.newest_run().status, PipelineRunStatus::Interrupted);
    assert!(h.slskd.stored_search_ids().expect("stored").is_empty());
    assert!(matches!(
        handle.await.expect("loop task"),
        Ok(SchedulerExit::Shutdown)
    ));

    assert_eq!(
        scheduler.shutdown().await.expect("again"),
        ShutdownOutcome::default()
    );
    assert!(matches!(
        scheduler.trigger_run(RunTrigger::Manual),
        Err(SchedulerError::Stopped)
    ));
    assert!(matches!(
        scheduler.reschedule(at("10:00")),
        Err(SchedulerError::Stopped)
    ));
    assert!(matches!(
        scheduler.deliver_now().await,
        Err(SchedulerError::Stopped)
    ));
    let calls = h.runner.calls().len();
    h.advance(Duration::from_secs(48 * 3600)).await;
    assert_eq!(h.runner.calls().len(), calls, "nothing runs after shutdown");
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_gives_a_deaf_run_ten_seconds_then_marks_it_interrupted() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    h.runner
        .set_delay(RunnerCallKind::RunOnce, Some(Duration::from_secs(600)));
    let runner = RowRunner::new(&h);
    runner.behave(Behaviour::IgnoresCancel);
    let scheduler = h.scheduler_with(runner);
    let _loop = h.start(&scheduler).await;
    scheduler.trigger_run(RunTrigger::Manual).expect("trigger");
    h.settle().await;

    let shutdown = tokio::spawn({
        let scheduler = scheduler.clone();
        async move { scheduler.shutdown().await }
    });
    h.settle().await;
    h.advance(Duration::from_secs(9)).await;
    assert!(!shutdown.is_finished());
    assert_eq!(h.newest_run().status, PipelineRunStatus::Running);
    h.advance(Duration::from_secs(1)).await;

    let outcome = shutdown.await.expect("task").expect("shutdown");
    assert_eq!(outcome.runs_marked_interrupted, 1);
    assert_eq!(h.newest_run().status, PipelineRunStatus::Interrupted);
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_does_not_wait_forever_for_a_search_sweep_that_hangs_or_fails() {
    for refuse in [false, true] {
        let h = Harness::new();
        let scheduler = h.scheduler();
        let _loop = h.start(&scheduler).await;
        if refuse {
            h.slskd
                .refuse_next_call(SlskdCall::CleanupOwnedSearches, logged_out());
        } else {
            h.slskd.set_call_delay(
                SlskdCall::CleanupOwnedSearches,
                Some(Duration::from_secs(3600)),
            );
        }

        let shutdown = tokio::spawn({
            let scheduler = scheduler.clone();
            async move { scheduler.shutdown().await }
        });
        h.settle().await;
        h.advance(Duration::from_secs(10)).await;

        assert_eq!(
            shutdown.await.expect("task").expect("shutdown"),
            ShutdownOutcome::default()
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Events, the Activity page, and engine.log
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn slow_and_refused_sync_events_never_hold_up_runs_or_ticks() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    h.events.set_delay(Some(Duration::from_secs(24 * 3600)));
    h.events.refuse_next_change(SyncEventError::Refused {
        detail: "window closed".to_string(),
    });
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;

    scheduler.trigger_run(RunTrigger::Manual).expect("trigger");
    h.settle().await;
    h.advance(Duration::from_secs(10)).await;
    h.advance(Duration::from_secs(3590)).await;

    assert_eq!(
        h.runs_and_deliveries(),
        vec![
            RunnerCall::PrepareAtStartup,
            RunnerCall::RunOnce(RunTrigger::Manual),
            RunnerCall::RunOnce(RunTrigger::Scheduled)
        ]
    );
    assert!(h.ticks() >= 2);
}

#[tokio::test(flavor = "current_thread")]
async fn the_activity_page_is_told_when_a_run_or_the_next_time_changes() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    h.runner
        .set_delay(RunnerCallKind::RunOnce, Some(Duration::from_secs(60)));
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    let mut seen = h.events.change_calls();
    let mut told = |what: &str| {
        let now = h.events.change_calls();
        assert!(now > seen, "no sync:changed after {what}");
        seen = now;
    };

    scheduler.reschedule(at("18:00")).expect("reschedule");
    h.settle().await;
    told("a reschedule");
    scheduler.trigger_run(RunTrigger::Manual).expect("trigger");
    h.settle().await;
    told("a run request");
    h.advance(Duration::from_secs(60)).await;
    told("the end of a run");
    assert!(h
        .events
        .changes()
        .iter()
        .all(|change| *change == SyncChange::new([SyncDomain::Activity])));
}

#[tokio::test(flavor = "current_thread")]
async fn get_activity_reports_history_schedule_and_the_live_stage() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    h.completed_run(utc(5, 13, 0));
    h.completed_run(utc(6, 13, 0));
    h.settings
        .set_next_run_at(Some(utc(7, 13, 0)))
        .expect("next");
    let activity = h.activity(&h.scheduler());

    let idle = serde_json::to_value(activity.get_activity().expect("activity")).expect("json");
    let newest = serde_json::json!({
        "id": 2,
        "run_number": 2,
        "started_at": "2026-12-06T13:00:00Z",
        "finished_at": "2026-12-06T13:01:00Z",
        "duration_secs": 60.0,
        "new_songs": 0,
        "downloads_queued": 0,
        "delivered": 0,
        "status": "completed",
        "headline": "done",
        "headline_level": "info",
    });
    assert_eq!(idle["pipeline_status"], "idle");
    assert_eq!(idle["pipeline_stage"], "");
    assert_eq!(idle["next_run_at"], "2026-12-07T13:00:00Z");
    assert_eq!(idle["scheduled_time"], "15:00");
    assert_eq!(idle["runs"][0], newest);
    assert_eq!(idle["runs"][1]["run_number"], 1);
    assert_eq!(idle["last_run"], newest);

    h.status
        .set_current_run(Some(EngineRunStatus::new("Searching tracks...")))
        .expect("live stage");
    let running = activity.get_activity().expect("activity");
    assert_eq!(running.pipeline_status, PipelineStatus::Running);
    assert_eq!(running.pipeline_stage, "Searching tracks...");

    for hour in 0..30 {
        h.completed_run(utc(7, 0, hour));
    }
    let runs = activity.get_activity().expect("activity").runs;
    assert_eq!((runs.len(), runs[0].run_number), (30, 32));
}

#[tokio::test(flavor = "current_thread")]
async fn sleep_wake_run_now_and_shutdown_are_logged_for_engine_log() {
    let ((), lines) = soulsync_test_support::capture_tracing_async(async {
        let h = Harness::new();
        h.settings
            .set_scheduled_time(at("15:00"))
            .expect("schedule");
        let scheduler = h.scheduler();
        let _loop = h.start(&scheduler).await;
        h.push(PowerEvent::Sleep).await;
        h.push(PowerEvent::Wake).await;
        h.advance(Duration::from_secs(5)).await;
        h.activity(&scheduler)
            .trigger_pipeline(RunTrigger::RunNow)
            .expect("run-now");
        h.settle().await;
        scheduler.shutdown().await.expect("shutdown");
    })
    .await;

    for expected in [
        "message=sleep: pausing",
        "message=wake: waiting",
        "message=slskd is logged in",
        "message=run requested trigger=run-now",
        "message=shutdown: stopping",
    ] {
        assert!(
            lines
                .iter()
                .any(|line| line.starts_with("INFO soulsync_sync::scheduler")
                    && line.contains(expected)),
            "missing {expected:?} in {lines:#?}"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Pause and resume
// ---------------------------------------------------------------------------------------------

/// Every `EngineStatus::paused` value the status store announced, in order.
#[derive(Default)]
struct PausedChanges {
    announced: Mutex<Vec<bool>>,
}

impl EngineStatusObserver for PausedChanges {
    fn changed(&self, status: EngineStatus) {
        self.announced
            .lock()
            .expect("announced")
            .push(status.paused());
    }
}

impl PausedChanges {
    fn watch(h: &Harness) -> Arc<Self> {
        let changes = Arc::new(Self::default());
        h.status
            .add_observer(changes.clone())
            .expect("add status observer");
        changes
    }

    fn announced(&self) -> Vec<bool> {
        self.announced.lock().expect("announced").clone()
    }
}

impl Harness {
    fn paused(&self) -> bool {
        self.status.snapshot().expect("status").paused()
    }

    /// How many times `kind` of runner call has started.
    fn count(&self, call: &RunnerCall) -> usize {
        self.runner.calls().iter().filter(|c| *c == call).count()
    }

    /// Resume, then pass the two logged-in checks that must come before anything starts.
    async fn resume_and_settle(&self, scheduler: &Scheduler) {
        scheduler.set_paused(false).expect("resume");
        self.settle().await;
        self.advance(Duration::from_secs(5)).await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn pausing_during_a_run_cancels_it_and_the_run_ends_interrupted() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    // A slow run, so it is still going when the owner pauses.
    h.runner
        .set_delay(RunnerCallKind::RunOnce, Some(Duration::from_secs(600)));
    let scheduler = h.scheduler_with(RowRunner::new(&h));
    let _loop = h.start(&scheduler).await;
    scheduler.trigger_run(RunTrigger::Manual).expect("trigger");
    h.settle().await;
    assert_eq!(h.newest_run().status, PipelineRunStatus::Running);

    scheduler.set_paused(true).expect("pause");
    h.settle().await;

    assert_eq!(h.newest_run().status, PipelineRunStatus::Interrupted);
    assert!(h.paused());
    assert_eq!(
        h.activity(&scheduler)
            .get_activity()
            .expect("activity")
            .pipeline_status,
        PipelineStatus::Idle
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_run_cut_short_by_pause_runs_once_after_resume_with_its_own_trigger() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    h.runner
        .set_delay(RunnerCallKind::RunOnce, Some(Duration::from_secs(600)));
    let scheduler = h.scheduler_with(RowRunner::new(&h));
    let _loop = h.start(&scheduler).await;
    scheduler.trigger_run(RunTrigger::Manual).expect("trigger");
    h.settle().await;
    scheduler.set_paused(true).expect("pause");
    h.settle().await;
    h.advance(Duration::from_secs(3600)).await;
    let manual = RunnerCall::RunOnce(RunTrigger::Manual);
    assert_eq!(h.count(&manual), 1, "nothing starts while paused");

    h.runner.set_delay(RunnerCallKind::RunOnce, None);
    h.resume_and_settle(&scheduler).await;
    h.advance(Duration::from_secs(10)).await;

    assert_eq!(h.count(&manual), 2, "{:?}", h.runner.calls());
    assert_eq!(h.newest_run().status, PipelineRunStatus::Completed);
    h.advance(Duration::from_secs(10 * 3600)).await;
    assert_eq!(h.count(&manual), 2, "it is not run a third time");
}

#[tokio::test(flavor = "current_thread")]
async fn a_rerun_that_pause_owed_and_that_fails_is_not_run_again() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    h.runner
        .set_delay(RunnerCallKind::RunOnce, Some(Duration::from_secs(600)));
    let scheduler = h.scheduler_with(RowRunner::new(&h));
    let _loop = h.start(&scheduler).await;
    scheduler.trigger_run(RunTrigger::Manual).expect("trigger");
    h.settle().await;
    scheduler.set_paused(true).expect("pause");
    h.settle().await;

    h.runner.set_delay(RunnerCallKind::RunOnce, None);
    h.runner.refuse_next(RunnerCallKind::RunOnce, "disk asleep");
    h.resume_and_settle(&scheduler).await;
    h.advance(Duration::from_secs(10)).await;

    let manual = RunnerCall::RunOnce(RunTrigger::Manual);
    assert_eq!(h.count(&manual), 2, "the rerun started");
    assert_eq!(h.newest_run().status, PipelineRunStatus::Failed);
    h.advance(Duration::from_secs(10 * 3600)).await;
    assert_eq!(h.count(&manual), 2, "the failed rerun is not run again");
}

#[tokio::test(flavor = "current_thread")]
async fn a_scheduled_time_reached_while_paused_starts_nothing_and_resume_runs_one_catch_up() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    scheduler.set_paused(true).expect("pause");
    h.settle().await;

    // Two scheduled times pass during the pause.
    h.advance(Duration::from_secs(2 * 24 * 3600)).await;
    assert_eq!(h.runs_and_deliveries(), vec![RunnerCall::PrepareAtStartup]);

    scheduler.set_paused(false).expect("resume");
    h.settle().await;
    assert_eq!(
        h.runs_and_deliveries(),
        vec![RunnerCall::PrepareAtStartup],
        "one logged-in check is not enough"
    );
    h.advance(Duration::from_secs(5)).await;
    h.advance(Duration::from_secs(10)).await;

    assert_eq!(
        h.runs_and_deliveries(),
        vec![
            RunnerCall::PrepareAtStartup,
            RunnerCall::RunOnce(RunTrigger::WakeCatchUp)
        ]
    );
    assert_eq!(h.next_run_at(), Some(utc(9, 13, 0)));
    // Tomorrow's time is 13:00 UTC and still ahead.
    h.advance(Duration::from_secs(30 * 60)).await;
    assert_eq!(h.scheduled_runs(), 0);
    assert_eq!(h.count(&RunnerCall::RunOnce(RunTrigger::WakeCatchUp)), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn a_resume_with_no_time_missed_during_the_pause_starts_no_run() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    scheduler.set_paused(true).expect("pause");
    h.advance(Duration::from_secs(600)).await;
    h.resume_and_settle(&scheduler).await;
    h.advance(Duration::from_secs(10)).await;

    assert_eq!(h.runs_and_deliveries(), vec![RunnerCall::PrepareAtStartup]);
}

#[tokio::test(flavor = "current_thread")]
async fn trigger_run_while_paused_answers_paused_and_the_run_starts_after_resume() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    scheduler.set_paused(true).expect("pause");

    // The answer is Paused at once, before the loop has run again.
    assert_eq!(
        scheduler.trigger_run(RunTrigger::Manual).expect("trigger"),
        TriggerOutcome::Paused
    );
    h.settle().await;
    assert_eq!(
        scheduler.trigger_run(RunTrigger::RunNow).expect("trigger"),
        TriggerOutcome::Paused
    );
    h.advance(Duration::from_secs(3600)).await;
    assert_eq!(h.runs_and_deliveries(), vec![RunnerCall::PrepareAtStartup]);

    h.resume_and_settle(&scheduler).await;
    h.advance(Duration::from_secs(10)).await;
    assert_eq!(
        h.runs_and_deliveries(),
        vec![
            RunnerCall::PrepareAtStartup,
            RunnerCall::RunOnce(RunTrigger::Manual)
        ],
        "one run, for the first request"
    );
    assert_eq!(
        scheduler.trigger_run(RunTrigger::Manual).expect("trigger"),
        TriggerOutcome::Started,
        "the scheduler is running again"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn sleep_and_wake_while_paused_leave_the_engine_paused() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    scheduler.set_paused(true).expect("pause");
    h.settle().await;
    let checks = h.slskd.call_count(SlskdCall::EnsureReady);
    let ticks = h.ticks();

    h.push(PowerEvent::Sleep).await;
    h.push(PowerEvent::Wake).await;
    h.advance(Duration::from_secs(5)).await;
    h.advance(Duration::from_secs(5)).await;
    h.advance(Duration::from_secs(2 * 24 * 3600)).await;

    assert!(h.paused(), "a wake does not resume the engine");
    assert_eq!(
        h.slskd.call_count(SlskdCall::EnsureReady),
        checks,
        "no login check while paused"
    );
    assert_eq!(h.runs_and_deliveries(), vec![RunnerCall::PrepareAtStartup]);
    assert_eq!(h.ticks(), ticks, "no tick while paused");
    assert_eq!(
        scheduler.trigger_run(RunTrigger::Manual).expect("trigger"),
        TriggerOutcome::Paused
    );

    // The two scheduled times that passed owe one catch-up run, which a trigger does not replace.
    h.resume_and_settle(&scheduler).await;
    h.advance(Duration::from_secs(10)).await;
    assert!(!h.paused());
    assert_eq!(
        h.runs_and_deliveries(),
        vec![
            RunnerCall::PrepareAtStartup,
            RunnerCall::RunOnce(RunTrigger::WakeCatchUp)
        ]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_resume_while_the_mac_sleeps_waits_for_the_wake() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    scheduler.set_paused(true).expect("pause");
    h.settle().await;
    h.push(PowerEvent::Sleep).await;
    let checks = h.slskd.call_count(SlskdCall::EnsureReady);
    let ticks = h.ticks();

    scheduler.set_paused(false).expect("resume");
    h.settle().await;
    h.advance(Duration::from_secs(60)).await;
    assert!(!h.paused());
    assert_eq!(h.slskd.call_count(SlskdCall::EnsureReady), checks);
    assert_eq!(h.ticks(), ticks, "the Mac is still asleep");

    h.push(PowerEvent::Wake).await;
    h.advance(Duration::from_secs(5)).await;
    h.advance(Duration::from_secs(10)).await;
    assert!(h.ticks() > ticks, "polling resumes after the wake settles");
}

#[tokio::test(flavor = "current_thread")]
async fn a_wake_while_paused_and_a_sleep_while_paused_with_slow_or_refused_power_events() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    scheduler.set_paused(true).expect("pause");
    h.settle().await;
    let ticks = h.ticks();

    // The Sleep takes 25 s to arrive and the first Wake delivery is refused.
    h.power.set_delay(Some(Duration::from_secs(25)));
    h.power.push(PowerEvent::Sleep);
    h.settle().await;
    h.advance(Duration::from_secs(25)).await;
    h.power.set_delay(None);
    h.power.refuse_next(PowerEventError::Refused {
        detail: "observer not ready".to_string(),
    });
    h.push(PowerEvent::Wake).await;
    h.advance(Duration::from_secs(10)).await;
    h.advance(Duration::from_secs(10)).await;

    assert!(h.paused());
    assert_eq!(h.ticks(), ticks);
    assert_eq!(h.runs_and_deliveries(), vec![RunnerCall::PrepareAtStartup]);
}

#[tokio::test(flavor = "current_thread")]
async fn pausing_and_resuming_twice_change_nothing_and_log_once() {
    let ((), lines) = soulsync_test_support::capture_tracing_async(async {
        let h = Harness::new();
        h.settings
            .set_scheduled_time(at("15:00"))
            .expect("schedule");
        let changes = PausedChanges::watch(&h);
        let scheduler = h.scheduler();
        let _loop = h.start(&scheduler).await;

        scheduler.set_paused(true).expect("pause");
        scheduler.set_paused(true).expect("pause again");
        h.settle().await;
        scheduler.set_paused(true).expect("pause a third time");
        h.settle().await;
        assert!(h.paused());
        assert_eq!(changes.announced(), vec![true], "one change for the flip");
        let ticks = h.ticks();

        h.advance(Duration::from_secs(5)).await;
        scheduler.set_paused(false).expect("resume");
        scheduler.set_paused(false).expect("resume again");
        h.settle().await;
        let checks = h.slskd.call_count(SlskdCall::EnsureReady);
        scheduler.set_paused(false).expect("resume a third time");
        h.settle().await;
        assert_eq!(
            h.slskd.call_count(SlskdCall::EnsureReady),
            checks,
            "a second resume starts no second wait for slskd"
        );
        h.advance(Duration::from_secs(5)).await;
        assert!(!h.paused());
        assert_eq!(changes.announced(), vec![true, false]);
        assert!(h.ticks() > ticks);
    })
    .await;

    let count = |expected: &str| {
        lines
            .iter()
            .filter(|line| {
                line.starts_with("INFO soulsync_sync::scheduler") && line.contains(expected)
            })
            .count()
    };
    assert_eq!(count("message=pause: holding runs and transfer polling"), 1);
    assert_eq!(
        count("message=resume: waiting for slskd to report logged in"),
        1
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_pause_and_resume_with_no_pause_between_still_wait_for_slskd() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    let checks = h.slskd.call_count(SlskdCall::EnsureReady);

    // Both calls arrive before the loop runs again.
    scheduler.set_paused(true).expect("pause");
    scheduler.set_paused(false).expect("resume");
    assert_eq!(
        scheduler.trigger_run(RunTrigger::Manual).expect("trigger"),
        TriggerOutcome::Deferred,
        "not ready until slskd has been seen logged in"
    );
    h.settle().await;
    assert_eq!(h.slskd.call_count(SlskdCall::EnsureReady), checks + 1);
    assert_eq!(h.count(&RunnerCall::RunOnce(RunTrigger::Manual)), 0);
    h.advance(Duration::from_secs(5)).await;
    h.advance(Duration::from_secs(10)).await;
    assert_eq!(h.count(&RunnerCall::RunOnce(RunTrigger::Manual)), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn transfer_polling_stops_while_paused_and_restarts_after_resume() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    h.advance(Duration::from_secs(10)).await;
    assert!(h.ticks() >= 1, "ticks run before the pause");

    scheduler.set_paused(true).expect("pause");
    h.settle().await;
    let ticks = h.ticks();
    for _ in 0..12 {
        h.advance(Duration::from_secs(10)).await;
    }
    assert_eq!(h.ticks(), ticks, "no tick while paused");

    h.resume_and_settle(&scheduler).await;
    h.advance(Duration::from_secs(10)).await;
    assert!(h.ticks() > ticks, "polling restarts after resume");
}

#[tokio::test(flavor = "current_thread")]
async fn resume_waits_for_two_logged_in_checks_that_may_be_slow_or_refused() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    scheduler.set_paused(true).expect("pause");
    scheduler.trigger_run(RunTrigger::Manual).expect("trigger");
    h.settle().await;
    let before = h.runner.calls();
    let checks = h.slskd.call_count(SlskdCall::EnsureReady);
    let manual = RunnerCall::RunOnce(RunTrigger::Manual);

    // The first check is refused, then every check takes 2 s: the second passes and the third
    // is the second pass in a row.
    h.slskd
        .refuse_next_call(SlskdCall::EnsureReady, logged_out());
    scheduler.set_paused(false).expect("resume");
    h.settle().await;
    assert_eq!(h.slskd.call_count(SlskdCall::EnsureReady), checks + 1);
    h.slskd
        .set_call_delay(SlskdCall::EnsureReady, Some(Duration::from_secs(2)));
    h.advance(Duration::from_secs(5)).await;
    assert_eq!(h.slskd.call_count(SlskdCall::EnsureReady), checks + 2);
    h.advance(Duration::from_secs(2)).await;
    h.advance(Duration::from_secs(5)).await;
    assert_eq!(h.slskd.call_count(SlskdCall::EnsureReady), checks + 3);
    assert_eq!(h.runner.calls(), before, "one pass in a row so far");
    h.advance(Duration::from_secs(1)).await;
    assert!(
        !h.runner.calls().contains(&manual),
        "the second pass is still in flight"
    );
    h.advance(Duration::from_secs(1)).await;
    assert_eq!(h.runs_and_deliveries().last(), Some(&manual));
}

#[tokio::test(flavor = "current_thread")]
async fn a_pause_during_the_wait_for_slskd_holds_the_run_until_the_next_resume() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    h.push(PowerEvent::Sleep).await;
    scheduler.trigger_run(RunTrigger::Manual).expect("trigger");
    h.push(PowerEvent::Wake).await;
    assert_eq!(h.slskd.call_count(SlskdCall::EnsureReady), 1);

    scheduler.set_paused(true).expect("pause while settling");
    h.advance(Duration::from_secs(30)).await;
    assert_eq!(
        h.slskd.call_count(SlskdCall::EnsureReady),
        1,
        "the wait for slskd stopped"
    );
    assert_eq!(h.count(&RunnerCall::RunOnce(RunTrigger::Manual)), 0);

    h.resume_and_settle(&scheduler).await;
    h.advance(Duration::from_secs(10)).await;
    assert_eq!(h.count(&RunnerCall::RunOnce(RunTrigger::Manual)), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn engine_status_reports_paused_and_announces_one_change_per_flip() {
    let h = Harness::new();
    let changes = PausedChanges::watch(&h);
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    assert!(!h.paused());

    scheduler.set_paused(true).expect("pause");
    assert!(h.paused(), "visible as soon as the call returns");
    scheduler.set_paused(true).expect("pause again");
    h.push(PowerEvent::Sleep).await;
    h.push(PowerEvent::Wake).await;
    scheduler.set_paused(false).expect("resume");
    scheduler.set_paused(false).expect("resume again");
    h.settle().await;
    assert!(!h.paused());
    assert_eq!(changes.announced(), vec![true, false]);
}

#[tokio::test(flavor = "current_thread")]
async fn set_paused_before_the_loop_starts_holds_the_first_run_and_poll_tick() {
    let h = Harness::new();
    h.settings
        .set_scheduled_time(at("15:00"))
        .expect("schedule");
    let scheduler = h.scheduler();
    scheduler.set_paused(true).expect("pause before start");
    let _loop = h.start(&scheduler).await;
    h.advance(Duration::from_secs(600)).await;
    assert_eq!(h.runs_and_deliveries(), vec![RunnerCall::PrepareAtStartup]);
    assert_eq!(h.ticks(), 0);
    assert_eq!(
        scheduler.trigger_run(RunTrigger::Manual).expect("trigger"),
        TriggerOutcome::Paused
    );
    h.resume_and_settle(&scheduler).await;
    h.advance(Duration::from_secs(10)).await;
    assert_eq!(h.count(&RunnerCall::RunOnce(RunTrigger::Manual)), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn a_new_scheduler_starts_unpaused_even_when_the_status_still_says_paused() {
    let h = Harness::new();
    let first = h.scheduler();
    let _first = h.start(&first).await;
    first.set_paused(true).expect("pause");
    h.settle().await;
    first.shutdown().await.expect("shutdown");
    assert!(h.paused(), "shutdown alone does not reset the status");

    let second = h.scheduler();
    let _second = h.start(&second).await;
    h.advance(Duration::from_secs(10)).await;
    assert!(!h.paused(), "the new scheduler corrects the status");
    assert!(h.ticks() > 0, "and it polls");
    assert_eq!(
        second.trigger_run(RunTrigger::Manual).expect("trigger"),
        TriggerOutcome::Started
    );
}

#[tokio::test(flavor = "current_thread")]
async fn set_paused_after_shutdown_or_while_the_engine_is_off_changes_nothing() {
    let h = Harness::new();
    let scheduler = h.scheduler();
    let _loop = h.start(&scheduler).await;
    h.status.set_disabled().expect("engine off");
    assert!(matches!(
        scheduler.set_paused(true),
        Err(SchedulerError::Status(EngineStatusError::EngineDisabled))
    ));
    assert_eq!(
        scheduler.trigger_run(RunTrigger::Manual).expect("trigger"),
        TriggerOutcome::Started,
        "the refused pause left the scheduler running"
    );
    scheduler
        .set_paused(false)
        .expect("a resume while off is harmless");

    h.status
        .set_slskd_state(SlskdHelperState::Stopped)
        .expect("engine on");
    scheduler.shutdown().await.expect("shutdown");
    assert!(matches!(
        scheduler.set_paused(true),
        Err(SchedulerError::Stopped)
    ));
    assert!(!h.paused());
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_while_paused_ends_the_loop_and_deliver_now_still_works() {
    let h = Harness::new();
    let scheduler = h.scheduler_with(RowRunner::new(&h));
    let handle = h.start(&scheduler).await;
    scheduler.set_paused(true).expect("pause");
    h.settle().await;

    let delivered = scheduler.deliver_now().await.expect("deliver now");
    assert!(delivered.rescan_requested, "the owner's own delivery runs");
    scheduler.shutdown().await.expect("shutdown");
    assert_eq!(
        handle.await.expect("loop task").expect("exit"),
        SchedulerExit::Shutdown
    );
}
