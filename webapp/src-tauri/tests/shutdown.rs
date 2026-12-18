//! Integration tests for the unified idempotent quit path (`shutdown::QuitCoordinator`).

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use soulsync_core::app_db::{AppDb, AppDbError, Migration, MigrationSet, CORE_SCOPE};
use soulsync_core::app_paths::{AppPaths, DefaultAppDirs};
use soulsync_core::secrets::InMemorySecretStore;
use soulsync_core::settings::SettingsStore;
use soulsync_desktop_lib::engine_shell::{
    SlskdHelperSupervisor, SyncEngineControlError, SyncEngineController,
};
use soulsync_desktop_lib::shutdown::{
    AppQuitCoordinator, QuitCoordinator, QuitDatabase, QuitEngineRuntime, QuitInstanceGuard,
    QuitRunOutcome, QuitStepError, QuitSupervisor, QuitTrigger, SignalHandlerError, SigtermHandler,
};
use soulsync_desktop_lib::single_instance::{
    self, AcquireOutcome, InstanceCommand, ResponseStatus,
};
use soulsync_desktop_lib::slskd_supervisor::{
    ReapOutcome, SlskdSupervisor, SlskdSupervisorError, StopOutcome,
};
use soulsync_sync::runtime::{EngineRuntime, EngineRuntimeError, ShutdownRuntimeOutcome};
use soulsync_sync::settings::EngineSettings;
use soulsync_sync::status::{
    EngineStatus, EngineStatusObserver, EngineStatusStore, SlskdHelperState,
};

#[derive(Debug, Clone, PartialEq, Eq)]
enum StepEvent {
    SupervisorStop,
    RuntimeShutdown,
    DatabaseClose,
    GuardRelease,
    Exit(i32),
}

struct FakeQuitSupervisor {
    log: Arc<Mutex<Vec<StepEvent>>>,
    fail_with: Option<String>,
    outcome: StopOutcome,
    on_enter: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl FakeQuitSupervisor {
    fn ok(log: Arc<Mutex<Vec<StepEvent>>>) -> Arc<Self> {
        Arc::new(Self {
            log,
            fail_with: None,
            outcome: StopOutcome::StoppedCleanly,
            on_enter: None,
        })
    }

    fn failing(log: Arc<Mutex<Vec<StepEvent>>>, message: &str) -> Arc<Self> {
        Arc::new(Self {
            log,
            fail_with: Some(message.to_string()),
            outcome: StopOutcome::AlreadyStopped,
            on_enter: None,
        })
    }

    fn with_hook(
        log: Arc<Mutex<Vec<StepEvent>>>,
        hook: impl Fn() + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            log,
            fail_with: None,
            outcome: StopOutcome::StoppedCleanly,
            on_enter: Some(Arc::new(hook)),
        })
    }
}

impl QuitSupervisor for FakeQuitSupervisor {
    fn stop_for_quit(&self) -> Result<StopOutcome, QuitStepError> {
        self.log
            .lock()
            .expect("log lock")
            .push(StepEvent::SupervisorStop);
        if let Some(hook) = &self.on_enter {
            hook();
        }
        if let Some(msg) = &self.fail_with {
            return Err(QuitStepError::Failed(msg.clone()));
        }
        Ok(self.outcome)
    }
}

struct FakeQuitRuntime {
    log: Arc<Mutex<Vec<StepEvent>>>,
    fail_with: Option<String>,
    outcome: ShutdownRuntimeOutcome,
}

impl FakeQuitRuntime {
    fn ok(log: Arc<Mutex<Vec<StepEvent>>>) -> Arc<Self> {
        Arc::new(Self {
            log,
            fail_with: None,
            outcome: ShutdownRuntimeOutcome::ShutDown,
        })
    }

    fn failing(log: Arc<Mutex<Vec<StepEvent>>>, message: &str) -> Arc<Self> {
        Arc::new(Self {
            log,
            fail_with: Some(message.to_string()),
            outcome: ShutdownRuntimeOutcome::AlreadyShutDown,
        })
    }
}

impl QuitEngineRuntime for FakeQuitRuntime {
    fn shutdown_for_quit(&self) -> Result<ShutdownRuntimeOutcome, QuitStepError> {
        self.log
            .lock()
            .expect("log lock")
            .push(StepEvent::RuntimeShutdown);
        if let Some(msg) = &self.fail_with {
            return Err(QuitStepError::Failed(msg.clone()));
        }
        Ok(self.outcome)
    }
}

struct FakeQuitDatabase {
    log: Arc<Mutex<Vec<StepEvent>>>,
    fail_with: Option<String>,
}

impl FakeQuitDatabase {
    fn ok(log: Arc<Mutex<Vec<StepEvent>>>) -> Arc<Self> {
        Arc::new(Self {
            log,
            fail_with: None,
        })
    }

    fn failing(log: Arc<Mutex<Vec<StepEvent>>>, message: &str) -> Arc<Self> {
        Arc::new(Self {
            log,
            fail_with: Some(message.to_string()),
        })
    }
}

impl QuitDatabase for FakeQuitDatabase {
    fn close_for_quit(&self) -> Result<(), QuitStepError> {
        self.log
            .lock()
            .expect("log lock")
            .push(StepEvent::DatabaseClose);
        if let Some(msg) = &self.fail_with {
            return Err(QuitStepError::Failed(msg.clone()));
        }
        Ok(())
    }
}

struct FakeQuitGuard {
    log: Arc<Mutex<Vec<StepEvent>>>,
}

impl FakeQuitGuard {
    fn new(log: Arc<Mutex<Vec<StepEvent>>>) -> Arc<Self> {
        Arc::new(Self { log })
    }
}

impl QuitInstanceGuard for FakeQuitGuard {
    fn release_for_quit(&self) {
        self.log
            .lock()
            .expect("log lock")
            .push(StepEvent::GuardRelease);
    }
}

#[test]
fn quit_sequence_runs_in_exact_order_and_second_trigger_does_nothing() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let coordinator = QuitCoordinator::new(
        FakeQuitSupervisor::ok(Arc::clone(&log)),
        FakeQuitRuntime::ok(Arc::clone(&log)),
        FakeQuitDatabase::ok(Arc::clone(&log)),
        FakeQuitGuard::new(Arc::clone(&log)),
    );

    let exit_log = Arc::clone(&log);
    let first = coordinator.run_and_exit(QuitTrigger::Sigterm, 0, move |code| {
        exit_log
            .lock()
            .expect("log lock")
            .push(StepEvent::Exit(code));
    });
    match first {
        QuitRunOutcome::Executed(report) => {
            assert_eq!(report.trigger, QuitTrigger::Sigterm);
            assert_eq!(report.supervisor_outcome, Some(StopOutcome::StoppedCleanly));
            assert_eq!(report.supervisor_error, None);
            assert_eq!(
                report.runtime_outcome,
                Some(ShutdownRuntimeOutcome::ShutDown)
            );
            assert_eq!(report.runtime_error, None);
            assert!(report.database_closed);
            assert_eq!(report.database_error, None);
            assert!(report.instance_guard_released);
        }
        QuitRunOutcome::AlreadyHandled => panic!("first trigger must execute shutdown"),
    }

    // Second trigger from any entry point does nothing (neither steps nor exit repeat).
    let second_exit_calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&second_exit_calls);
    let second = coordinator.run_and_exit(QuitTrigger::Sigterm, 0, move |_| {
        counter.fetch_add(1, Ordering::SeqCst);
    });
    assert_eq!(second, QuitRunOutcome::AlreadyHandled);
    assert_eq!(second_exit_calls.load(Ordering::SeqCst), 0);

    let third = coordinator.run(QuitTrigger::NormalExit);
    assert_eq!(third, QuitRunOutcome::AlreadyHandled);

    let fourth = coordinator.run(QuitTrigger::ExitRequested);
    assert_eq!(fourth, QuitRunOutcome::AlreadyHandled);

    assert_eq!(
        *log.lock().expect("log lock"),
        vec![
            StepEvent::SupervisorStop,
            StepEvent::RuntimeShutdown,
            StepEvent::DatabaseClose,
            StepEvent::GuardRelease,
            StepEvent::Exit(0),
        ]
    );
}

#[test]
fn supervisor_runtime_and_database_failures_still_complete_remaining_steps_and_exit() {
    // Supervisor stop fails -> runtime still shuts down, database still closes, guard still releases, exit still runs.
    let log1 = Arc::new(Mutex::new(Vec::new()));
    let c1 = QuitCoordinator::new(
        FakeQuitSupervisor::failing(Arc::clone(&log1), "kill failed"),
        FakeQuitRuntime::ok(Arc::clone(&log1)),
        FakeQuitDatabase::ok(Arc::clone(&log1)),
        FakeQuitGuard::new(Arc::clone(&log1)),
    );
    let exit_log1 = Arc::clone(&log1);
    let outcome1 = c1.run_and_exit(QuitTrigger::Sigterm, 0, move |code| {
        exit_log1
            .lock()
            .expect("log lock")
            .push(StepEvent::Exit(code));
    });
    match outcome1 {
        QuitRunOutcome::Executed(report) => {
            assert_eq!(report.supervisor_outcome, None);
            assert!(report
                .supervisor_error
                .as_deref()
                .is_some_and(|e| e.contains("kill failed")));
            assert_eq!(
                report.runtime_outcome,
                Some(ShutdownRuntimeOutcome::ShutDown)
            );
            assert_eq!(report.runtime_error, None);
            assert!(report.database_closed);
            assert!(report.instance_guard_released);
        }
        QuitRunOutcome::AlreadyHandled => panic!("expected Executed"),
    }
    assert_eq!(
        *log1.lock().expect("log lock"),
        vec![
            StepEvent::SupervisorStop,
            StepEvent::RuntimeShutdown,
            StepEvent::DatabaseClose,
            StepEvent::GuardRelease,
            StepEvent::Exit(0),
        ]
    );

    // Runtime shutdown fails -> database still closes, guard still releases, exit still runs.
    let log_rt = Arc::new(Mutex::new(Vec::new()));
    let c_rt = QuitCoordinator::new(
        FakeQuitSupervisor::ok(Arc::clone(&log_rt)),
        FakeQuitRuntime::failing(Arc::clone(&log_rt), "runtime poisoned"),
        FakeQuitDatabase::ok(Arc::clone(&log_rt)),
        FakeQuitGuard::new(Arc::clone(&log_rt)),
    );
    let exit_log_rt = Arc::clone(&log_rt);
    let outcome_rt = c_rt.run_and_exit(QuitTrigger::Sigterm, 0, move |code| {
        exit_log_rt
            .lock()
            .expect("log lock")
            .push(StepEvent::Exit(code));
    });
    match outcome_rt {
        QuitRunOutcome::Executed(report) => {
            assert_eq!(report.supervisor_outcome, Some(StopOutcome::StoppedCleanly));
            assert_eq!(report.runtime_outcome, None);
            assert!(report
                .runtime_error
                .as_deref()
                .is_some_and(|e| e.contains("runtime poisoned")));
            assert!(report.database_closed);
            assert!(report.instance_guard_released);
        }
        QuitRunOutcome::AlreadyHandled => panic!("expected Executed"),
    }
    assert_eq!(
        *log_rt.lock().expect("log lock"),
        vec![
            StepEvent::SupervisorStop,
            StepEvent::RuntimeShutdown,
            StepEvent::DatabaseClose,
            StepEvent::GuardRelease,
            StepEvent::Exit(0),
        ]
    );

    // Database close fails -> guard still releases, exit still runs.
    let log2 = Arc::new(Mutex::new(Vec::new()));
    let c2 = QuitCoordinator::new(
        FakeQuitSupervisor::ok(Arc::clone(&log2)),
        FakeQuitRuntime::ok(Arc::clone(&log2)),
        FakeQuitDatabase::failing(Arc::clone(&log2), "checkpoint busy"),
        FakeQuitGuard::new(Arc::clone(&log2)),
    );
    let exit_log2 = Arc::clone(&log2);
    let outcome2 = c2.run_and_exit(QuitTrigger::NormalExit, 0, move |code| {
        exit_log2
            .lock()
            .expect("log lock")
            .push(StepEvent::Exit(code));
    });
    match outcome2 {
        QuitRunOutcome::Executed(report) => {
            assert_eq!(report.supervisor_outcome, Some(StopOutcome::StoppedCleanly));
            assert_eq!(
                report.runtime_outcome,
                Some(ShutdownRuntimeOutcome::ShutDown)
            );
            assert!(!report.database_closed);
            assert!(report
                .database_error
                .as_deref()
                .is_some_and(|e| e.contains("checkpoint busy")));
            assert!(report.instance_guard_released);
        }
        QuitRunOutcome::AlreadyHandled => panic!("expected Executed"),
    }
    assert_eq!(
        *log2.lock().expect("log lock"),
        vec![
            StepEvent::SupervisorStop,
            StepEvent::RuntimeShutdown,
            StepEvent::DatabaseClose,
            StepEvent::GuardRelease,
            StepEvent::Exit(0),
        ]
    );
}

#[test]
fn concurrent_sigterm_waits_for_in_progress_normal_quit_before_exiting() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);

    let coordinator = Arc::new(QuitCoordinator::new(
        FakeQuitSupervisor::with_hook(Arc::clone(&log), move || {
            entered_tx.send(()).expect("signal supervisor stop started");
            release_rx
                .lock()
                .expect("rx lock")
                .recv_timeout(Duration::from_secs(5))
                .expect("wait to finish supervisor stop");
        }),
        FakeQuitRuntime::ok(Arc::clone(&log)),
        FakeQuitDatabase::ok(Arc::clone(&log)),
        FakeQuitGuard::new(Arc::clone(&log)),
    ));

    let normal_coord = Arc::clone(&coordinator);
    let normal_thread = thread::spawn(move || normal_coord.run(QuitTrigger::NormalExit));

    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("normal quit entered supervisor stop");

    // SIGTERM arrives while NormalExit is still stopping slskd.
    let (sigterm_done_tx, sigterm_done_rx) = mpsc::channel();
    let sigterm_coord = Arc::clone(&coordinator);
    let sigterm_log = Arc::clone(&log);
    let sigterm_thread = thread::spawn(move || {
        let outcome = sigterm_coord.run_and_exit(QuitTrigger::Sigterm, 0, move |code| {
            sigterm_log
                .lock()
                .expect("log lock")
                .push(StepEvent::Exit(code));
        });
        sigterm_done_tx.send(outcome).expect("send sigterm outcome");
    });

    // SIGTERM must NOT exit before NormalExit finishes stopping slskd, shutting down EngineRuntime,
    // closing AppDb, and releasing guard.
    thread::sleep(Duration::from_millis(30));
    assert!(
        sigterm_done_rx.try_recv().is_err(),
        "SIGTERM path must wait for in-progress shutdown steps before calling exit"
    );

    release_tx
        .send(())
        .expect("allow supervisor stop to finish");

    let normal_outcome = normal_thread.join().expect("join normal thread");
    assert!(matches!(normal_outcome, QuitRunOutcome::Executed(_)));

    let sigterm_outcome = sigterm_done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("sigterm completed after normal quit");
    assert_eq!(sigterm_outcome, QuitRunOutcome::AlreadyHandled);
    sigterm_thread.join().expect("join sigterm thread");

    // Exit ran ONLY AFTER all four shutdown steps finished, and each step ran exactly once.
    assert_eq!(
        *log.lock().expect("log lock"),
        vec![
            StepEvent::SupervisorStop,
            StepEvent::RuntimeShutdown,
            StepEvent::DatabaseClose,
            StepEvent::GuardRelease,
            StepEvent::Exit(0),
        ]
    );
}

#[test]
fn reentrant_same_thread_trigger_returns_already_handled_without_deadlocking() {
    type FakeCoordinator = QuitCoordinator<
        Arc<FakeQuitSupervisor>,
        Arc<FakeQuitRuntime>,
        Arc<FakeQuitDatabase>,
        Arc<FakeQuitGuard>,
    >;

    let log = Arc::new(Mutex::new(Vec::new()));
    let coordinator_slot: Arc<Mutex<Option<Arc<FakeCoordinator>>>> = Arc::new(Mutex::new(None));
    let slot_for_hook = Arc::clone(&coordinator_slot);
    let reentrant_result: Arc<Mutex<Option<QuitRunOutcome>>> = Arc::new(Mutex::new(None));
    let result_for_hook = Arc::clone(&reentrant_result);

    let coordinator = Arc::new(QuitCoordinator::new(
        FakeQuitSupervisor::with_hook(Arc::clone(&log), move || {
            let coord = slot_for_hook
                .lock()
                .expect("slot lock")
                .clone()
                .expect("coordinator initialized");
            let nested = coord.run(QuitTrigger::NormalExit);
            *result_for_hook.lock().expect("result lock") = Some(nested);
        }),
        FakeQuitRuntime::ok(Arc::clone(&log)),
        FakeQuitDatabase::ok(Arc::clone(&log)),
        FakeQuitGuard::new(Arc::clone(&log)),
    ));
    *coordinator_slot.lock().expect("slot lock") = Some(Arc::clone(&coordinator));

    let outer = coordinator.run(QuitTrigger::ExitRequested);
    assert!(matches!(outer, QuitRunOutcome::Executed(_)));
    assert_eq!(
        *reentrant_result.lock().expect("result lock"),
        Some(QuitRunOutcome::AlreadyHandled)
    );
    assert_eq!(
        *log.lock().expect("log lock"),
        vec![
            StepEvent::SupervisorStop,
            StepEvent::RuntimeShutdown,
            StepEvent::DatabaseClose,
            StepEvent::GuardRelease,
        ]
    );
}

struct NoopObserver;

impl EngineStatusObserver for NoopObserver {
    fn changed(&self, _status: EngineStatus) {}
}

struct RecordingHelperSupervisor {
    running: AtomicBool,
    stop_calls: AtomicUsize,
}

impl RecordingHelperSupervisor {
    fn running() -> Arc<Self> {
        Arc::new(Self {
            running: AtomicBool::new(true),
            stop_calls: AtomicUsize::new(0),
        })
    }
}

impl SlskdHelperSupervisor for RecordingHelperSupervisor {
    fn reap_stale_helper(&self) -> Result<ReapOutcome, SlskdSupervisorError> {
        Ok(ReapOutcome::NoPidFile)
    }

    fn start(&self) -> Result<EngineStatus, SlskdSupervisorError> {
        self.running.store(true, Ordering::SeqCst);
        Ok(EngineStatus::from_slskd(SlskdHelperState::Starting))
    }

    fn stop(&self) -> Result<StopOutcome, SlskdSupervisorError> {
        self.stop_calls.fetch_add(1, Ordering::SeqCst);
        let was_running = self.running.swap(false, Ordering::SeqCst);
        Ok(if was_running {
            StopOutcome::StoppedCleanly
        } else {
            StopOutcome::AlreadyStopped
        })
    }

    fn restart(&self) -> Result<EngineStatus, SlskdSupervisorError> {
        self.start()
    }

    fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }
}

#[test]
fn quit_coordinator_with_real_controller_app_db_and_single_instance_guard() {
    const TEST_V1: MigrationSet<'static> = MigrationSet::new(
        CORE_SCOPE,
        &[Migration::sql(
            1,
            "CREATE TABLE quit_notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
        )],
    );

    let tmp = tempfile::tempdir().expect("tempdir");
    let data_dir = tmp.path().join("data");
    // Unix domain sockets on macOS have a 103-byte path limit; place the test socket folder under /tmp.
    let socket_tmp = tempfile::tempdir_in("/tmp").expect("socket tempdir in /tmp");
    let socket_dir = socket_tmp.path().to_path_buf();
    fs::create_dir_all(&data_dir).expect("create data dir");

    let db_path = data_dir.join("library.db");
    let app_db = Arc::new(AppDb::open(&db_path, &[TEST_V1]).expect("open file-backed AppDb"));
    let background_db = Arc::clone(&app_db);

    app_db
        .transaction(|tx| {
            tx.execute(
                "INSERT INTO quit_notes (id, body) VALUES (1, 'checkpointed-on-quit')",
                [],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("commit WAL write");

    let settings = SettingsStore::new(Arc::clone(&app_db));
    let secrets = Arc::new(InMemorySecretStore::new());
    let engine_settings = EngineSettings::new(settings, secrets);
    let status_store = Arc::new(EngineStatusStore::new_disabled(Arc::new(NoopObserver)));
    let fake_sup = RecordingHelperSupervisor::running();
    let engine_runtime = Arc::new(EngineRuntime::new().expect("build engine runtime"));
    let controller = Arc::new(SyncEngineController::new(
        engine_settings,
        status_store,
        Arc::clone(&fake_sup),
        Arc::clone(&engine_runtime),
    ));

    let guard = match single_instance::acquire_in(
        &socket_dir,
        &data_dir,
        InstanceCommand::Launch { args: Vec::new() },
        |_| ResponseStatus::Accepted,
    )
    .expect("acquire single-instance guard")
    {
        AcquireOutcome::Primary(guard) => Arc::new(guard),
        AcquireOutcome::AlreadyRunning(status) => {
            panic!("expected primary instance, got {status:?}")
        }
    };
    let socket_path = guard.socket_path().to_path_buf();
    assert!(socket_path.exists(), "socket must exist before quit");

    let coordinator = QuitCoordinator::new(
        Arc::clone(&controller),
        Arc::clone(&engine_runtime),
        Arc::clone(&app_db),
        Arc::clone(&guard),
    );

    let outcome = coordinator.run(QuitTrigger::NormalExit);
    match outcome {
        QuitRunOutcome::Executed(report) => {
            assert_eq!(report.supervisor_outcome, Some(StopOutcome::StoppedCleanly));
            assert_eq!(
                report.runtime_outcome,
                Some(ShutdownRuntimeOutcome::ShutDown)
            );
            assert!(report.database_closed);
            assert!(report.instance_guard_released);
        }
        QuitRunOutcome::AlreadyHandled => panic!("first run must execute"),
    }

    // Supervisor stopped once, engine runtime shut down, and controller refuses further launches.
    assert_eq!(fake_sup.stop_calls.load(Ordering::SeqCst), 1);
    assert!(!fake_sup.is_running());
    assert!(!engine_runtime.is_running());
    assert!(matches!(
        engine_runtime.spawn(async {}),
        Err(EngineRuntimeError::ShutDown)
    ));
    assert!(matches!(
        controller.set_built_in_engine(true),
        Err(SyncEngineControlError::ShuttingDown)
    ));

    // Socket removed.
    assert!(!socket_path.exists(), "socket must be removed after quit");

    // AppDb closed and WAL checkpointed into library.db even while background_db is still alive.
    let read_err = background_db
        .read(|conn| {
            let n: i64 = conn.query_row("SELECT COUNT(*) FROM quit_notes", [], |r| r.get(0))?;
            Ok::<_, AppDbError>(n)
        })
        .expect_err("read after quit must return Closed");
    assert!(matches!(read_err, AppDbError::Closed), "got {read_err:?}");

    let wal_path = PathBuf::from(format!("{}-wal", db_path.display()));
    let shm_path = PathBuf::from(format!("{}-shm", db_path.display()));
    assert!(!wal_path.exists() && !shm_path.exists());

    // Reopen library.db alone using a fresh read-only AppDb / sqlite check.
    let reopened = AppDb::open(&db_path, &[TEST_V1]).expect("reopen checkpointed db");
    let body: String = reopened
        .read(|conn| {
            let text =
                conn.query_row("SELECT body FROM quit_notes WHERE id = 1", [], |r| r.get(0))?;
            Ok::<_, AppDbError>(text)
        })
        .expect("read checkpointed row");
    assert_eq!(body, "checkpointed-on-quit");
    drop(background_db);
}

#[test]
fn sigterm_handler_installs_rejects_duplicate_and_drops_cleanly_without_triggering() {
    let triggered = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&triggered);
    let handler = SigtermHandler::install(move || {
        flag.store(true, Ordering::SeqCst);
    })
    .expect("install SIGTERM handler");

    let dup_err = SigtermHandler::install(|| {})
        .expect_err("installing a second SIGTERM handler while active must fail");
    assert!(matches!(dup_err, SignalHandlerError::AlreadyInstalled));

    drop(handler);
    assert!(
        !triggered.load(Ordering::SeqCst),
        "dropping SigtermHandler without receiving SIGTERM must not fire callback"
    );

    // Re-installing after drop succeeds cleanly.
    let reinstalled = SigtermHandler::install(|| {}).expect("reinstall after drop");
    drop(reinstalled);
}

#[test]
fn app_quit_coordinator_cancels_slskd_supervisor_signal_and_closes_db_and_socket() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data_dir = tmp.path().join("data");
    let socket_tmp = tempfile::tempdir_in("/tmp").expect("socket tempdir in /tmp");
    fs::create_dir_all(&data_dir).expect("create data dir");

    let app_paths = AppPaths::resolve(
        DefaultAppDirs {
            data_dir: data_dir.clone(),
            cache_dir: data_dir.join("caches"),
        },
        Some(data_dir.to_str().expect("utf8 data dir")),
    );

    let app_db = Arc::new(
        AppDb::open(
            &app_paths.app_db_path(),
            &[soulsync_core::core_migrations()],
        )
        .expect("open AppDb"),
    );
    let settings = SettingsStore::new(Arc::clone(&app_db));
    let secrets = Arc::new(InMemorySecretStore::new());
    let engine_settings = EngineSettings::new(settings.clone(), secrets);
    let status_store = Arc::new(EngineStatusStore::new_disabled(Arc::new(NoopObserver)));
    let supervisor = Arc::new(SlskdSupervisor::new(
        app_paths,
        settings,
        engine_settings.clone(),
        Arc::clone(&status_store),
    ));
    let cancel_signal = supervisor.cancellation_signal();
    assert!(
        !cancel_signal.is_cancelled(),
        "cancellation signal must start uncancelled"
    );

    let engine_runtime = Arc::new(EngineRuntime::new().expect("build engine runtime"));
    let controller = Arc::new(SyncEngineController::new(
        engine_settings,
        status_store,
        Arc::clone(&supervisor),
        Arc::clone(&engine_runtime),
    ));
    let guard = match single_instance::acquire_in(
        socket_tmp.path(),
        &data_dir,
        InstanceCommand::Launch { args: Vec::new() },
        |_| ResponseStatus::Accepted,
    )
    .expect("acquire guard")
    {
        AcquireOutcome::Primary(guard) => Arc::new(guard),
        AcquireOutcome::AlreadyRunning(status) => panic!("expected primary, got {status:?}"),
    };
    let socket_path = guard.socket_path().to_path_buf();

    let coordinator = AppQuitCoordinator::new(
        Arc::clone(&controller),
        Arc::clone(&engine_runtime),
        Arc::clone(&app_db),
        Arc::clone(&guard),
    );
    let outcome = coordinator.run(QuitTrigger::NormalExit);
    assert!(matches!(outcome, QuitRunOutcome::Executed(_)));
    assert!(
        cancel_signal.is_cancelled(),
        "quit path must cancel slskd supervisor shutdown signal"
    );
    assert!(!engine_runtime.is_running());
    assert!(supervisor.active_endpoint().is_none());
    assert!(!socket_path.exists());
    assert!(matches!(
        app_db.read(|conn| {
            let v: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
            Ok::<_, AppDbError>(v)
        }),
        Err(AppDbError::Closed)
    ));
}
