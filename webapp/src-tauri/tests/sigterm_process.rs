//! Process-level integration tests for `SigtermHandler` + `QuitCoordinator`.
//!
//! Uses `harness = false` so the spawned child process runs without `libtest` threads and
//! installs the exact same `SigtermHandler` and `QuitCoordinator` used by `soulsync_desktop_lib`.
//! Signals are sent only to child processes spawned by this test binary. Never starts real
//! `slskd`, never logs in to Soulseek, and never touches the owner's data folder.

use std::env;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use soulsync_core::app_db::{AppDb, AppDbError, Migration, MigrationSet};
use soulsync_core::app_paths::{AppPaths, DefaultAppDirs};
use soulsync_core::secrets::InMemorySecretStore;
use soulsync_core::settings::SettingsStore;
use soulsync_desktop_lib::engine_shell::SyncEngineController;
use soulsync_desktop_lib::shutdown::{
    AppQuitCoordinator, QuitCoordinator, QuitDatabase, QuitEngineRuntime, QuitInstanceGuard,
    QuitStepError, QuitSupervisor, QuitTrigger, SigtermHandler,
};
use soulsync_desktop_lib::single_instance::{
    self, AcquireOutcome, InstanceCommand, ResponseStatus,
};
use soulsync_desktop_lib::slskd_helper::{SlskdBinary, SlskdBinarySource, SlskdLocatorError};
use soulsync_desktop_lib::slskd_supervisor::{
    pid_file_path, LoopbackServerProbe, OtherSlskdDetector, OtherSlskdStatus, ProcessInspectResult,
    ProcessInspector, ProcessSignal, SlskdBinaryLocator, SlskdSupervisor, StopOutcome,
    SupervisorConfig, SupervisorPorts, SystemClock, SystemProcessInspector,
};
use soulsync_sync::runtime::{EngineRuntime, ShutdownRuntimeOutcome};
use soulsync_sync::settings::EngineSettings;
use soulsync_sync::status::{
    EngineStatus, EngineStatusObserver, EngineStatusStore, SlskdHelperState,
};

const CHILD_MODE_ENV: &str = "SOULSYNC_SIGTERM_TEST_MODE";
const READY_FILE_ENV: &str = "SOULSYNC_SIGTERM_READY_FILE";
const EVENTS_FILE_ENV: &str = "SOULSYNC_SIGTERM_EVENTS_FILE";
const DATA_DIR_ENV: &str = "SOULSYNC_SIGTERM_DATA_DIR";
const SOCKET_DIR_ENV: &str = "SOULSYNC_SIGTERM_SOCKET_DIR";
const HELPER_BIN_ENV: &str = "SOULSYNC_SIGTERM_HELPER_BIN";
const GRACE_MS_ENV: &str = "SOULSYNC_SIGTERM_GRACE_MS";

const FAKE_HELPER_SOURCE: &str = include_str!("support/fake_slskd_helper.rs");

const TEST_SCOPE: &str = "sigterm_test";
const TEST_MIGRATIONS: MigrationSet<'static> = MigrationSet::new(
    TEST_SCOPE,
    &[Migration::sql(
        1,
        "CREATE TABLE sigterm_notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
    )],
);

#[derive(Debug, Serialize, Deserialize)]
struct ReadyInfo {
    helper_pid: u32,
    grandchild_pid: u32,
    socket_path: PathBuf,
    db_path: PathBuf,
    pid_file_path: PathBuf,
}

fn main() {
    if let Ok(mode) = env::var(CHILD_MODE_ENV) {
        run_child_mode(&mode);
        return;
    }

    run_parent_suite();
}

// ============================================================================
// Parent test runner
// ============================================================================

fn run_parent_suite() {
    test_fakes_order_and_exit_0();
    println!("sigterm_process: fakes_order_and_exit_0 ... ok");

    test_real_supervisor_app_db_and_socket_clean_sigterm();
    println!("sigterm_process: real_supervisor_app_db_and_socket_clean_sigterm ... ok");

    test_stubborn_helper_sigkill_fallback_and_repeated_sigterm();
    println!("sigterm_process: stubborn_helper_sigkill_fallback_and_repeated_sigterm ... ok");
}

struct ChildProcessGuard {
    child: Option<Child>,
}

impl ChildProcessGuard {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    fn pid(&self) -> u32 {
        self.child.as_ref().expect("child present").id()
    }

    fn wait_for_exit(&mut self, timeout: Duration) -> std::process::ExitStatus {
        let child = self.child.as_mut().expect("child present");
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = child.try_wait().expect("try_wait child") {
                self.child = None;
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for spawned test child (pid {}) to exit",
                child.id()
            );
            thread::sleep(Duration::from_millis(15));
        }
    }
}

impl Drop for ChildProcessGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Ensures any spawned fake helper/grandchild is cleaned up if a parent assertion panics.
struct HelperCleanupGuard {
    expected_exe: PathBuf,
    pids: Vec<u32>,
}

impl HelperCleanupGuard {
    fn new(expected_exe: PathBuf, pids: Vec<u32>) -> Self {
        Self { expected_exe, pids }
    }
}

impl Drop for HelperCleanupGuard {
    fn drop(&mut self) {
        let inspector = SystemProcessInspector;
        let canonical_expected =
            fs::canonicalize(&self.expected_exe).unwrap_or_else(|_| self.expected_exe.clone());
        for &pid in &self.pids {
            if let ProcessInspectResult::Alive(identity) = inspector.inspect(pid) {
                let actual =
                    fs::canonicalize(&identity.executable_path).unwrap_or(identity.executable_path);
                if actual == canonical_expected {
                    let _ = inspector.signal_process_group_or_pid(pid, ProcessSignal::Kill);
                }
            }
        }
    }
}

fn send_sigterm(pid: u32) {
    let raw_pid = i32::try_from(pid).expect("pid fits i32");
    assert!(raw_pid > 0 && pid != std::process::id());
    // SAFETY: Sending SIGTERM strictly to a child process spawned by this test.
    let rc = unsafe { libc::kill(raw_pid, libc::SIGTERM) };
    assert_eq!(
        rc,
        0,
        "failed to send SIGTERM to child pid {pid}: {}",
        std::io::Error::last_os_error()
    );
}

fn wait_for_file(path: &Path, timeout: Duration) -> String {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(text) = fs::read_to_string(path) {
            if !text.trim().is_empty() {
                return text;
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for readiness file {}",
            path.display()
        );
        thread::sleep(Duration::from_millis(15));
    }
}

fn wait_until_process_dead(pid: u32, timeout: Duration) {
    let inspector = SystemProcessInspector;
    let deadline = Instant::now() + timeout;
    loop {
        if matches!(inspector.inspect(pid), ProcessInspectResult::NotFound) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "process {pid} was still alive after shutdown"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn fake_helper_binary_path() -> PathBuf {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        let mut hasher = Sha256::new();
        hasher.update(FAKE_HELPER_SOURCE.as_bytes());
        let hash = hex::encode(&hasher.finalize()[..8]);

        let current_exe = env::current_exe().expect("current test exe path");
        let deps_dir = current_exe.parent().expect("deps dir");
        let target_bin = deps_dir.join(format!("fake-slskd-helper-{hash}"));
        if target_bin.is_file() {
            return launched_once(target_bin);
        }

        let source_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/support/fake_slskd_helper.rs");
        let tmp_bin = deps_dir.join(format!(
            ".fake-slskd-helper-{hash}.{}.tmp",
            std::process::id()
        ));

        let rustc = find_rustc();
        let output = Command::new(&rustc)
            .args(["--edition=2021", "-O"])
            .arg(&source_path)
            .arg("-o")
            .arg(&tmp_bin)
            .output()
            .expect("invoke rustc to build fake-slskd-helper");
        assert!(
            output.status.success(),
            "failed to compile fake_slskd_helper with {}: {}",
            rustc.display(),
            String::from_utf8_lossy(&output.stderr)
        );
        let _ = fs::set_permissions(&tmp_bin, fs::Permissions::from_mode(0o755));
        match fs::rename(&tmp_bin, &target_bin) {
            Ok(()) => {}
            Err(_) if target_bin.is_file() => {
                let _ = fs::remove_file(&tmp_bin);
            }
            Err(err) => panic!("failed to move fake-slskd-helper into place: {err}"),
        }
        launched_once(target_bin)
    })
    .clone()
}

/// Launches the fake helper once, before any test times a wait on it. macOS checks a newly
/// written executable on its first launch, one binary at a time for the whole Mac. With other
/// fresh binaries launching, that check took longer than a test's 5 s status wait.
fn launched_once(helper: PathBuf) -> PathBuf {
    let status = Command::new(&helper)
        .args(["--sleep-only", "0"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .expect("launch fake-slskd-helper once");
    assert!(
        status.success(),
        "fake-slskd-helper --sleep-only 0 failed: {status}"
    );
    helper
}

fn find_rustc() -> PathBuf {
    if let Some(rustc) = env::var_os("RUSTC") {
        let p = PathBuf::from(rustc);
        if p.is_file() {
            return p;
        }
    }
    if let Some(cargo) = env::var_os("CARGO") {
        if let Some(bin_dir) = Path::new(&cargo).parent() {
            let sibling = bin_dir.join("rustc");
            if sibling.is_file() {
                return sibling;
            }
        }
    }
    if let Some(home) = env::var_os("HOME") {
        let cargo_bin = PathBuf::from(home).join(".cargo/bin/rustc");
        if cargo_bin.is_file() {
            return cargo_bin;
        }
    }
    PathBuf::from("rustc")
}

fn verify_wal_checkpointed_and_rows_readable(db_path: &Path) {
    let wal_path = PathBuf::from(format!("{}-wal", db_path.display()));
    let shm_path = PathBuf::from(format!("{}-shm", db_path.display()));

    let wal_size = fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
    assert_eq!(
        wal_size,
        0,
        "expected empty or removed WAL after SIGTERM quit, found {} bytes at {}",
        wal_size,
        wal_path.display()
    );
    assert!(
        !shm_path.exists(),
        "expected SHM sidecar {} to be removed after clean AppDb::close",
        shm_path.display()
    );

    // Delete any sidecar files defensively and open library.db alone read-only.
    for sidecar in [&wal_path, &shm_path] {
        match fs::remove_file(sidecar) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => panic!("failed to remove {}: {err}", sidecar.display()),
        }
    }

    let plain = Connection::open_with_flags(db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .expect("open library.db alone read-only");
    let rows: Vec<(i64, String)> = {
        let mut stmt = plain
            .prepare("SELECT id, body FROM sigterm_notes ORDER BY id")
            .expect("prepare select");
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .expect("query sigterm_notes")
            .collect::<Result<Vec<_>, _>>()
            .expect("collect sigterm_notes")
    };
    assert_eq!(
        rows,
        vec![
            (1, "committed-row-1".to_string()),
            (2, "committed-row-2".to_string()),
        ]
    );
}

fn test_fakes_order_and_exit_0() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let ready_file = tmp.path().join("ready.txt");
    let events_file = tmp.path().join("events.log");

    let exe = env::current_exe().expect("current exe");
    let child = Command::new(exe)
        .env(CHILD_MODE_ENV, "fakes")
        .env(READY_FILE_ENV, &ready_file)
        .env(EVENTS_FILE_ENV, &events_file)
        .stdin(Stdio::null())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn fakes child");
    let mut guard = ChildProcessGuard::new(child);

    let _ = wait_for_file(&ready_file, Duration::from_secs(10));
    send_sigterm(guard.pid());

    let status = guard.wait_for_exit(Duration::from_secs(10));
    assert_eq!(
        status.code(),
        Some(0),
        "fakes child should exit 0 after SIGTERM quit sequence, got {status:?}"
    );

    let events: Vec<String> = fs::read_to_string(&events_file)
        .expect("read events log")
        .lines()
        .map(str::to_string)
        .collect();
    assert_eq!(
        events,
        vec![
            "supervisor.stop".to_string(),
            "engine_runtime.shutdown".to_string(),
            "app_db.close".to_string(),
            "single_instance.release".to_string(),
        ]
    );
}

fn run_real_sigterm_scenario(sigterm_mode: &str, grace_ms: u64, send_repeated_sigterms: bool) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data_dir = tmp.path().join("data");
    let slskd_dir = data_dir.join("slskd");
    fs::create_dir_all(&slskd_dir).expect("create slskd dir");

    // macOS Unix socket paths are limited to 103 bytes; keep socket dir short under /tmp.
    let socket_tmp = tempfile::tempdir_in("/tmp").expect("socket tempdir in /tmp");
    let ready_file = tmp.path().join("ready.json");
    let helper_bin = fake_helper_binary_path();

    fs::write(
        slskd_dir.join("fake-behavior.txt"),
        format!("sigterm_mode={sigterm_mode}\nspawn_grandchild=true\nmax_lifetime_secs=20\n"),
    )
    .expect("write fake-behavior.txt");

    let exe = env::current_exe().expect("current exe");
    let child = Command::new(exe)
        .env(CHILD_MODE_ENV, "real")
        .env(READY_FILE_ENV, &ready_file)
        .env(DATA_DIR_ENV, &data_dir)
        .env(SOCKET_DIR_ENV, socket_tmp.path())
        .env(HELPER_BIN_ENV, &helper_bin)
        .env(GRACE_MS_ENV, grace_ms.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn real sigterm child");
    let mut child_guard = ChildProcessGuard::new(child);

    let ready_text = wait_for_file(&ready_file, Duration::from_secs(15));
    let info: ReadyInfo = serde_json::from_str(&ready_text).expect("parse ready.json");
    let _helper_cleanup =
        HelperCleanupGuard::new(helper_bin, vec![info.helper_pid, info.grandchild_pid]);

    // Pre-SIGTERM checks: helper + grandchild alive, pid file present, socket present, WAL non-empty.
    let inspector = SystemProcessInspector;
    assert!(
        matches!(
            inspector.inspect(info.helper_pid),
            ProcessInspectResult::Alive(_)
        ),
        "fake helper pid {} must be alive before SIGTERM",
        info.helper_pid
    );
    assert!(
        matches!(
            inspector.inspect(info.grandchild_pid),
            ProcessInspectResult::Alive(_)
        ),
        "fake helper grandchild pid {} must be alive before SIGTERM",
        info.grandchild_pid
    );
    assert!(
        info.pid_file_path.exists(),
        "slskd.pid must exist before SIGTERM"
    );
    assert!(
        info.socket_path.exists(),
        "single-instance socket must exist before SIGTERM"
    );
    let wal_path = PathBuf::from(format!("{}-wal", info.db_path.display()));
    assert!(
        wal_path.exists() && fs::metadata(&wal_path).expect("wal meta").len() > 0,
        "library.db-wal must be non-empty before SIGTERM"
    );

    let started_sigterm = Instant::now();
    send_sigterm(child_guard.pid());

    if send_repeated_sigterms {
        thread::sleep(Duration::from_millis(75));
        let _ = unsafe { libc::kill(child_guard.pid() as i32, libc::SIGTERM) };
        thread::sleep(Duration::from_millis(50));
        let _ = unsafe { libc::kill(child_guard.pid() as i32, libc::SIGTERM) };
    }

    let status = child_guard.wait_for_exit(Duration::from_secs(15));
    let elapsed = started_sigterm.elapsed();
    assert_eq!(
        status.code(),
        Some(0),
        "child must exit 0 after SIGTERM quit path, got {status:?}"
    );

    if send_repeated_sigterms {
        assert!(
            elapsed >= Duration::from_millis(grace_ms.saturating_sub(100)),
            "stubborn helper should wait through grace period ({grace_ms}ms) before SIGKILL fallback; elapsed={elapsed:?}"
        );
    }

    // Post-SIGTERM checks: helper and grandchild exited, pid file removed, socket removed, WAL checkpointed.
    wait_until_process_dead(info.helper_pid, Duration::from_secs(3));
    wait_until_process_dead(info.grandchild_pid, Duration::from_secs(3));
    assert!(
        !info.pid_file_path.exists(),
        "slskd.pid must be removed after SIGTERM quit"
    );
    assert!(
        !info.socket_path.exists(),
        "single-instance socket must be removed after SIGTERM quit"
    );
    verify_wal_checkpointed_and_rows_readable(&info.db_path);
}

fn test_real_supervisor_app_db_and_socket_clean_sigterm() {
    run_real_sigterm_scenario("exit_1", 3000, false);
}

fn test_stubborn_helper_sigkill_fallback_and_repeated_sigterm() {
    run_real_sigterm_scenario("ignore", 350, true);
}

// ============================================================================
// Child process harness
// ============================================================================

fn atomic_write_file(path: &Path, content: &str) {
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, content).expect("write temp file");
    fs::rename(&tmp, path).expect("rename ready file into place");
}

fn run_child_mode(mode: &str) {
    match mode {
        "fakes" => run_fakes_child(),
        "real" => run_real_child(),
        other => panic!("unknown child mode: {other}"),
    }
}

fn append_event(path: &Path, line: &str) {
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .expect("open events file");
    writeln!(file, "{line}").expect("write event line");
    file.flush().expect("flush event line");
    let _ = file.sync_data();
}

struct FileLogSupervisor(PathBuf);
impl QuitSupervisor for FileLogSupervisor {
    fn stop_for_quit(&self) -> Result<StopOutcome, QuitStepError> {
        append_event(&self.0, "supervisor.stop");
        Ok(StopOutcome::StoppedCleanly)
    }
}

struct FileLogRuntime(PathBuf);
impl QuitEngineRuntime for FileLogRuntime {
    fn shutdown_for_quit(&self) -> Result<ShutdownRuntimeOutcome, QuitStepError> {
        append_event(&self.0, "engine_runtime.shutdown");
        Ok(ShutdownRuntimeOutcome::ShutDown)
    }
}

struct FileLogDatabase(PathBuf);
impl QuitDatabase for FileLogDatabase {
    fn close_for_quit(&self) -> Result<(), QuitStepError> {
        append_event(&self.0, "app_db.close");
        Ok(())
    }
}

struct FileLogGuard(PathBuf);
impl QuitInstanceGuard for FileLogGuard {
    fn release_for_quit(&self) {
        append_event(&self.0, "single_instance.release");
    }
}

fn run_fakes_child() {
    let ready_file = PathBuf::from(env::var(READY_FILE_ENV).expect("READY_FILE"));
    let events_file = PathBuf::from(env::var(EVENTS_FILE_ENV).expect("EVENTS_FILE"));

    let coordinator = Arc::new(QuitCoordinator::new(
        FileLogSupervisor(events_file.clone()),
        FileLogRuntime(events_file.clone()),
        FileLogDatabase(events_file.clone()),
        FileLogGuard(events_file),
    ));

    let quit = Arc::clone(&coordinator);
    let _handler = SigtermHandler::install(move || {
        quit.run_and_exit(QuitTrigger::Sigterm, 0, |code| {
            std::process::exit(code);
        });
    })
    .expect("install SIGTERM handler in fakes child");

    atomic_write_file(&ready_file, "ready\n");

    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    std::process::exit(2);
}

struct ChildStatusObserver {
    state: Mutex<Option<EngineStatus>>,
    cvar: Condvar,
}

impl ChildStatusObserver {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(None),
            cvar: Condvar::new(),
        })
    }

    fn wait_for_logged_in(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        let mut guard = self.state.lock().expect("status lock");
        loop {
            if let Some(status) = guard.as_ref() {
                if matches!(status.slskd(), SlskdHelperState::LoggedIn { .. }) {
                    return;
                }
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "child timed out waiting for fake helper LoggedIn; last={:?}",
                *guard
            );
            let (next, _) = self.cvar.wait_timeout(guard, remaining).expect("cvar wait");
            guard = next;
        }
    }
}

impl EngineStatusObserver for ChildStatusObserver {
    fn changed(&self, status: EngineStatus) {
        let mut guard = self.state.lock().expect("status lock");
        *guard = Some(status);
        self.cvar.notify_all();
    }
}

struct NotRunningOtherSlskdDetector;
impl OtherSlskdDetector for NotRunningOtherSlskdDetector {
    fn detect(&self) -> OtherSlskdStatus {
        OtherSlskdStatus::NotRunning
    }
}

struct FixedBinaryLocator(PathBuf);
impl SlskdBinaryLocator for FixedBinaryLocator {
    fn locate(&self) -> Result<SlskdBinary, SlskdLocatorError> {
        Ok(SlskdBinary {
            path: self.0.clone(),
            source: SlskdBinarySource::EnvOverride,
        })
    }
}

fn run_real_child() {
    let ready_file = PathBuf::from(env::var(READY_FILE_ENV).expect("READY_FILE"));
    let data_dir = PathBuf::from(env::var(DATA_DIR_ENV).expect("DATA_DIR"));
    let socket_dir = PathBuf::from(env::var(SOCKET_DIR_ENV).expect("SOCKET_DIR"));
    let helper_bin = PathBuf::from(env::var(HELPER_BIN_ENV).expect("HELPER_BIN"));
    let grace_ms: u64 = env::var(GRACE_MS_ENV)
        .expect("GRACE_MS")
        .parse()
        .expect("parse GRACE_MS");

    let app_paths = AppPaths::resolve(
        DefaultAppDirs {
            data_dir: data_dir.clone(),
            cache_dir: data_dir.join("caches"),
        },
        Some(data_dir.to_str().expect("utf8 data_dir")),
    );

    let guard = match single_instance::acquire_in(
        &socket_dir,
        &app_paths.data_dir,
        InstanceCommand::Launch { args: Vec::new() },
        |_| ResponseStatus::Accepted,
    )
    .expect("acquire single-instance guard")
    {
        AcquireOutcome::Primary(guard) => Arc::new(guard),
        AcquireOutcome::AlreadyRunning(status) => {
            panic!("expected primary single-instance guard, got {status:?}")
        }
    };
    let socket_path = guard.socket_path().to_path_buf();

    let db_path = app_paths.app_db_path();
    let app_db = Arc::new(
        AppDb::open(
            &db_path,
            &[soulsync_core::core_migrations(), TEST_MIGRATIONS],
        )
        .expect("open file-backed AppDb"),
    );
    // Keep an extra Arc<AppDb> clone alive across SIGTERM to prove AppDb::close works with shared handles.
    let _background_holder = Arc::clone(&app_db);

    let settings = SettingsStore::new(Arc::clone(&app_db));
    let secrets = Arc::new(InMemorySecretStore::new());
    let engine_settings = EngineSettings::new(settings.clone(), secrets);
    engine_settings
        .set_soulseek_credentials("sigterm_test_user", "sigterm-test-pass")
        .expect("seed Soulseek credentials");
    engine_settings
        .set_built_in_engine(true)
        .expect("enable built-in engine");

    let observer = ChildStatusObserver::new();
    let status_store = Arc::new(EngineStatusStore::new_disabled(observer.clone()));
    let ports = SupervisorPorts {
        other_slskd_detector: Arc::new(NotRunningOtherSlskdDetector),
        binary_locator: Arc::new(FixedBinaryLocator(helper_bin)),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: Arc::new(SystemClock::new()),
    };
    let config = SupervisorConfig {
        startup_poll_interval: Duration::from_millis(25),
        health_poll_interval: Duration::from_millis(50),
        stop_grace_period: Duration::from_millis(grace_ms),
        ..SupervisorConfig::default()
    };
    let supervisor = Arc::new(SlskdSupervisor::with_ports(
        app_paths.clone(),
        settings,
        engine_settings.clone(),
        Arc::clone(&status_store),
        ports,
        config,
    ));
    let engine_runtime = Arc::new(EngineRuntime::new().expect("build engine runtime"));
    let controller = Arc::new(SyncEngineController::new(
        engine_settings,
        status_store,
        Arc::clone(&supervisor),
        Arc::clone(&engine_runtime),
    ));

    let coordinator = Arc::new(AppQuitCoordinator::new(
        Arc::clone(&controller),
        Arc::clone(&engine_runtime),
        Arc::clone(&app_db),
        Arc::clone(&guard),
    ));
    let sigterm_quit = Arc::clone(&coordinator);
    let _handler = SigtermHandler::install(move || {
        sigterm_quit.run_and_exit(QuitTrigger::Sigterm, 0, |code| {
            std::process::exit(code);
        });
    })
    .expect("install SIGTERM handler in real child");

    controller.startup().expect("controller startup");
    observer.wait_for_logged_in(Duration::from_secs(10));

    // Write rows in WAL mode and exercise reader so library.db-wal is non-empty before SIGTERM.
    app_db
        .transaction(|tx| {
            tx.execute(
                "INSERT INTO sigterm_notes (id, body) VALUES (1, 'committed-row-1')",
                [],
            )?;
            tx.execute(
                "INSERT INTO sigterm_notes (id, body) VALUES (2, 'committed-row-2')",
                [],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("commit WAL rows");
    let count: i64 = app_db
        .read(|conn| {
            let n = conn.query_row("SELECT COUNT(*) FROM sigterm_notes", [], |r| r.get(0))?;
            Ok::<_, AppDbError>(n)
        })
        .expect("read WAL rows via reader");
    assert_eq!(count, 2);

    let slskd_paths = soulsync_desktop_lib::slskd_helper::SlskdPaths::from_app_paths(&app_paths)
        .expect("slskd paths");
    let pid_file = pid_file_path(&slskd_paths);
    let pid_record = soulsync_desktop_lib::slskd_supervisor::read_pid_file(&pid_file)
        .expect("read slskd.pid")
        .expect("slskd.pid exists");
    let grandchild_pid_text = wait_for_file(
        &slskd_paths.app_dir().join("grandchild.pid"),
        Duration::from_secs(5),
    );
    let grandchild_pid: u32 = grandchild_pid_text
        .trim()
        .parse()
        .expect("parse grandchild pid");

    let ready = ReadyInfo {
        helper_pid: pid_record.pid,
        grandchild_pid,
        socket_path,
        db_path,
        pid_file_path: pid_file,
    };
    let json = serde_json::to_string(&ready).expect("serialize ready info");
    atomic_write_file(&ready_file, &json);

    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    std::process::exit(2);
}
