//! Integration tests for `SlskdSupervisor`.
//!
//! Spawns only the tiny compiled `fake-slskd-helper` binary against temp data folders and
//! injectable fake detectors and clocks. Never starts real `slskd` and never logs in to
//! Soulseek.

use std::collections::VecDeque;
use std::fs;
use std::io::{BufRead, BufReader};
use std::num::{NonZeroU32, NonZeroU64};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};
use soulsync_core::app_db::AppDb;
use soulsync_core::app_paths::{AppPaths, DefaultAppDirs, DestRootPath};
use soulsync_core::secrets::InMemorySecretStore;
use soulsync_core::settings::{SentinelUuid, SettingsStore};
use soulsync_desktop_lib::slskd_helper::{SlskdBinary, SlskdBinarySource, SlskdLocatorError};
use soulsync_desktop_lib::slskd_supervisor::{
    parse_pgrep_pids, pid_file_path, write_pid_file, LoopbackServerProbe, OtherSlskdDetector,
    OtherSlskdStatus, ProcessInspectResult, ProcessInspector, ProcessSignal, ReapOutcome,
    SleepInterrupt, SleepKind, SleepOutcome, SlskdBinaryLocator, SlskdPidRecord, SlskdSupervisor,
    StopOutcome, SupervisorClock, SupervisorConfig, SupervisorPorts, SystemClock,
    SystemProcessInspector,
};
use soulsync_sync::settings::EngineSettings;
use soulsync_sync::status::{
    EngineError, EngineStatus, EngineStatusObserver, EngineStatusStore, SlskdHelperState,
};

const FAKE_HELPER_SOURCE: &str = include_str!("support/fake_slskd_helper.rs");

fn fake_helper_binary_path() -> PathBuf {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        let mut hasher = Sha256::new();
        hasher.update(FAKE_HELPER_SOURCE.as_bytes());
        let hash = hex::encode(&hasher.finalize()[..8]);

        let current_exe = std::env::current_exe().expect("current test exe path");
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
    if let Some(rustc) = std::env::var_os("RUSTC") {
        let p = PathBuf::from(rustc);
        if p.is_file() {
            return p;
        }
    }
    if let Some(cargo) = std::env::var_os("CARGO") {
        if let Some(bin_dir) = Path::new(&cargo).parent() {
            let sibling = bin_dir.join("rustc");
            if sibling.is_file() {
                return sibling;
            }
        }
    }
    if let Some(home) = std::env::var_os("HOME") {
        let cargo_bin = PathBuf::from(home).join(".cargo/bin/rustc");
        if cargo_bin.is_file() {
            return cargo_bin;
        }
    }
    PathBuf::from("rustc")
}

struct RecordingStatusObserver {
    history: Mutex<Vec<EngineStatus>>,
    cvar: Condvar,
}

impl RecordingStatusObserver {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            history: Mutex::new(Vec::new()),
            cvar: Condvar::new(),
        })
    }

    fn snapshot_history(&self) -> Vec<EngineStatus> {
        self.history.lock().expect("history lock").clone()
    }

    fn clear(&self) {
        self.history.lock().expect("history lock").clear();
    }

    fn wait_for<F>(&self, timeout: Duration, mut pred: F) -> EngineStatus
    where
        F: FnMut(&EngineStatus) -> bool,
    {
        let deadline = Instant::now() + timeout;
        let mut guard = self.history.lock().expect("history lock");
        loop {
            if let Some(found) = guard.iter().rev().find(|s| pred(s)) {
                return found.clone();
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for status condition; observed history: {:#?}",
                *guard
            );
            let (next_guard, _) = self.cvar.wait_timeout(guard, remaining).expect("cvar wait");
            guard = next_guard;
        }
    }
}

impl EngineStatusObserver for RecordingStatusObserver {
    fn changed(&self, status: EngineStatus) {
        let mut guard = self.history.lock().expect("history lock");
        guard.push(status);
        self.cvar.notify_all();
    }
}

struct FakeOtherSlskdDetector {
    status: Mutex<OtherSlskdStatus>,
}

impl FakeOtherSlskdDetector {
    fn new(status: OtherSlskdStatus) -> Arc<Self> {
        Arc::new(Self {
            status: Mutex::new(status),
        })
    }

    fn set(&self, status: OtherSlskdStatus) {
        *self.status.lock().expect("other slskd lock") = status;
    }
}

impl OtherSlskdDetector for FakeOtherSlskdDetector {
    fn detect(&self) -> OtherSlskdStatus {
        self.status.lock().expect("other slskd lock").clone()
    }
}

struct FixedBinaryLocator {
    result: Mutex<Result<SlskdBinary, SlskdLocatorError>>,
}

impl FixedBinaryLocator {
    fn fake_helper() -> Arc<Self> {
        Arc::new(Self {
            result: Mutex::new(Ok(SlskdBinary {
                path: fake_helper_binary_path(),
                source: SlskdBinarySource::EnvOverride,
            })),
        })
    }

    fn set_error(&self, err: SlskdLocatorError) {
        *self.result.lock().expect("locator lock") = Err(err);
    }

    fn set_fake_helper(&self) {
        *self.result.lock().expect("locator lock") = Ok(SlskdBinary {
            path: fake_helper_binary_path(),
            source: SlskdBinarySource::EnvOverride,
        });
    }
}

impl SlskdBinaryLocator for FixedBinaryLocator {
    fn locate(&self) -> Result<SlskdBinary, SlskdLocatorError> {
        match &*self.result.lock().expect("locator lock") {
            Ok(bin) => Ok(bin.clone()),
            Err(SlskdLocatorError::OverrideNotFound { path }) => {
                Err(SlskdLocatorError::OverrideNotFound { path: path.clone() })
            }
            Err(SlskdLocatorError::NotAFile { source, path }) => Err(SlskdLocatorError::NotAFile {
                source: *source,
                path: path.clone(),
            }),
            Err(SlskdLocatorError::NotExecutable { source, path }) => {
                Err(SlskdLocatorError::NotExecutable {
                    source: *source,
                    path: path.clone(),
                })
            }
            Err(SlskdLocatorError::NotFound { searched }) => Err(SlskdLocatorError::NotFound {
                searched: searched.clone(),
            }),
            Err(SlskdLocatorError::Io { source, path, io }) => Err(SlskdLocatorError::Io {
                source: *source,
                path: path.clone(),
                io: std::io::Error::new(io.kind(), io.to_string()),
            }),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RecordedBackoff {
    attempt: NonZeroU32,
    delay: Duration,
}

struct GatedBackoffState {
    virtual_offset: Duration,
    pending_backoffs: VecDeque<RecordedBackoff>,
    all_backoffs: Vec<RecordedBackoff>,
    permits: usize,
    auto_advance_backoff: bool,
}

/// Deterministic clock that gates and records `SleepKind::Backoff` waits while delegating real OS
/// poll / stop-grace waits to `SleepInterrupt::wait_timeout`.
struct FakeBackoffClock {
    origin: Instant,
    state: Mutex<GatedBackoffState>,
    cvar: Condvar,
}

impl FakeBackoffClock {
    fn gated() -> Arc<Self> {
        Arc::new(Self {
            origin: Instant::now(),
            state: Mutex::new(GatedBackoffState {
                virtual_offset: Duration::ZERO,
                pending_backoffs: VecDeque::new(),
                all_backoffs: Vec::new(),
                permits: 0,
                auto_advance_backoff: false,
            }),
            cvar: Condvar::new(),
        })
    }

    fn auto_advance() -> Arc<Self> {
        Arc::new(Self {
            origin: Instant::now(),
            state: Mutex::new(GatedBackoffState {
                virtual_offset: Duration::ZERO,
                pending_backoffs: VecDeque::new(),
                all_backoffs: Vec::new(),
                permits: 0,
                auto_advance_backoff: true,
            }),
            cvar: Condvar::new(),
        })
    }

    fn wait_for_backoff(&self, timeout: Duration) -> RecordedBackoff {
        let deadline = Instant::now() + timeout;
        let mut guard = self.state.lock().expect("clock lock");
        loop {
            if let Some(entry) = guard.pending_backoffs.pop_front() {
                return entry;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for backoff sleep; recorded so far: {:?}",
                guard.all_backoffs
            );
            let (next_guard, _) = self.cvar.wait_timeout(guard, remaining).expect("cvar wait");
            guard = next_guard;
        }
    }

    fn release_one_backoff(&self) {
        let mut guard = self.state.lock().expect("clock lock");
        guard.permits += 1;
        self.cvar.notify_all();
    }

    fn recorded_backoffs(&self) -> Vec<RecordedBackoff> {
        self.state.lock().expect("clock lock").all_backoffs.clone()
    }
}

impl SupervisorClock for FakeBackoffClock {
    fn now(&self) -> Duration {
        let offset = self.state.lock().expect("clock lock").virtual_offset;
        self.origin.elapsed().saturating_add(offset)
    }

    fn unix_timestamp_secs(&self) -> NonZeroU64 {
        let base = 1_733_530_000u64;
        NonZeroU64::new(base.saturating_add(self.now().as_secs())).expect("non-zero fake unix ts")
    }

    fn sleep(
        &self,
        duration: Duration,
        kind: SleepKind,
        interrupt: &SleepInterrupt,
    ) -> SleepOutcome {
        match kind {
            SleepKind::Backoff { attempt } => {
                let mut guard = self.state.lock().expect("clock lock");
                if interrupt.is_interrupted() {
                    return SleepOutcome::Interrupted;
                }
                let entry = RecordedBackoff {
                    attempt,
                    delay: duration,
                };
                guard.all_backoffs.push(entry);
                if guard.auto_advance_backoff {
                    guard.virtual_offset = guard.virtual_offset.saturating_add(duration);
                    return SleepOutcome::Elapsed;
                }
                guard.pending_backoffs.push_back(entry);
                self.cvar.notify_all();

                while guard.permits == 0 {
                    if interrupt.is_interrupted() {
                        return SleepOutcome::Interrupted;
                    }
                    let (next_guard, _) = self
                        .cvar
                        .wait_timeout(guard, Duration::from_millis(10))
                        .expect("cvar wait");
                    guard = next_guard;
                }
                guard.permits -= 1;
                if interrupt.is_interrupted() {
                    return SleepOutcome::Interrupted;
                }
                guard.virtual_offset = guard.virtual_offset.saturating_add(duration);
                SleepOutcome::Elapsed
            }
            SleepKind::Poll | SleepKind::StopGrace | SleepKind::ReapGrace => {
                interrupt.wait_timeout(duration)
            }
        }
    }
}

fn fast_test_config() -> SupervisorConfig {
    SupervisorConfig {
        startup_poll_interval: Duration::from_millis(15),
        health_poll_interval: Duration::from_millis(35),
        startup_timeout: Duration::from_secs(5),
        stop_grace_period: Duration::from_millis(250),
        backoff_base: Duration::from_secs(1),
        backoff_max: Duration::from_secs(30),
        final_disconnect_confirm_polls: NonZeroU32::new(2).expect("non-zero"),
        max_consecutive_start_failures: Some(5),
    }
}

fn build_test_harness(
    data_dir: &Path,
    is_overridden: bool,
    with_credentials: bool,
) -> (
    AppPaths,
    SettingsStore,
    EngineSettings,
    Arc<EngineStatusStore>,
    Arc<RecordingStatusObserver>,
) {
    let app_paths = if is_overridden {
        AppPaths::resolve(
            DefaultAppDirs {
                data_dir: data_dir.join("default-unused"),
                cache_dir: data_dir.join("default-cache-unused"),
            },
            Some(data_dir.to_str().expect("utf8 path")),
        )
    } else {
        AppPaths::resolve(
            DefaultAppDirs {
                data_dir: data_dir.to_path_buf(),
                cache_dir: data_dir.join("caches"),
            },
            None,
        )
    };
    let db = Arc::new(
        AppDb::open_in_memory(&[soulsync_core::core_migrations()]).expect("in-memory AppDb"),
    );
    let settings = SettingsStore::new(db);
    let secrets = Arc::new(InMemorySecretStore::new());
    let engine_settings = EngineSettings::new(settings.clone(), secrets);
    if with_credentials {
        engine_settings
            .set_soulseek_credentials("fake_slsk_user", "super-secret-slsk-pass-9876")
            .expect("seed fake credentials");
    }
    let observer = RecordingStatusObserver::new();
    let status_store = Arc::new(EngineStatusStore::new_disabled(observer.clone()));
    (app_paths, settings, engine_settings, status_store, observer)
}

fn write_fake_behavior(data_dir: &Path, file_name: &str, contents: &str) {
    let slskd_dir = data_dir.join("slskd");
    fs::create_dir_all(&slskd_dir).expect("create slskd dir");
    fs::write(slskd_dir.join(file_name), contents).expect("write fake behavior");
}

fn read_launches(data_dir: &Path) -> Vec<serde_json::Value> {
    let path = data_dir.join("slskd").join("launches.jsonl");
    let Ok(raw) = fs::read_to_string(path) else {
        return Vec::new();
    };
    raw.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("valid launch json"))
        .collect()
}

struct ChildCleanupGuard {
    child: Option<Child>,
    _stdout: Option<BufReader<ChildStdout>>,
}

impl ChildCleanupGuard {
    fn new(child: Child) -> Self {
        Self {
            child: Some(child),
            _stdout: None,
        }
    }

    fn pid(&self) -> u32 {
        self.child.as_ref().expect("child present").id()
    }

    fn is_still_alive(&mut self) -> bool {
        self.child
            .as_mut()
            .expect("child present")
            .try_wait()
            .expect("try_wait")
            .is_none()
    }

    fn reap_wait(&mut self) {
        if let Some(child) = self.child.as_mut() {
            let _ = child.wait();
        }
    }
}

impl Drop for ChildCleanupGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn wait_for_fake_ready(stdout: ChildStdout, timeout: Duration) -> BufReader<ChildStdout> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let res = reader.read_line(&mut line).map(|_| (line, reader));
        let _ = tx.send(res);
    });
    match rx.recv_timeout(timeout) {
        Ok(Ok((line, reader))) => {
            assert_eq!(
                line.trim(),
                "READY",
                "fake helper did not emit READY line on stdout; got {line:?}"
            );
            reader
        }
        Ok(Err(err)) => panic!("failed reading READY line from fake helper stdout: {err}"),
        Err(err) => panic!("timed out waiting for fake helper READY line: {err}"),
    }
}

fn spawn_standalone_sleep_helper(sigterm_mode: &str, own_pgroup: bool) -> ChildCleanupGuard {
    let mut cmd = Command::new(fake_helper_binary_path());
    cmd.args(["--sleep-only", "30", sigterm_mode])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    if own_pgroup {
        unsafe {
            cmd.pre_exec(|| {
                if libc::setpgid(0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }
    let mut child = cmd.spawn().expect("spawn standalone sleep helper");
    let stdout = child.stdout.take().expect("piped fake helper stdout");
    let mut guard = ChildCleanupGuard::new(child);
    let reader = wait_for_fake_ready(stdout, Duration::from_secs(5));
    guard._stdout = Some(reader);
    guard
}

fn inspect_alive_identity(pid: u32) -> soulsync_desktop_lib::slskd_supervisor::ProcessIdentity {
    match SystemProcessInspector.inspect(pid) {
        ProcessInspectResult::Alive(identity) => identity,
        other => panic!("expected ready fake helper pid {pid} to be alive, got {other:?}"),
    }
}

#[test]
fn normal_start_writes_config_polls_to_logged_in_and_stops_cleanly_with_exit_1() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (app_paths, settings, engine_settings, status_store, observer) =
        build_test_harness(tmp.path(), true, true);

    let ports = SupervisorPorts {
        other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        binary_locator: FixedBinaryLocator::fake_helper(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: Arc::new(SystemClock::new()) as Arc<dyn SupervisorClock>,
    };

    let supervisor = SlskdSupervisor::with_ports(
        app_paths.clone(),
        settings,
        engine_settings,
        Arc::clone(&status_store),
        ports,
        fast_test_config(),
    );

    supervisor.start().expect("start succeeds");

    let logged_in = observer.wait_for(Duration::from_secs(5), |s| s.is_slskd_logged_in());
    let listen_port = logged_in.listen_port().expect("listen_port present");
    assert_ne!(
        listen_port.get(),
        50300,
        "override mode must never use port 50300"
    );

    // Calling start() again while already running is idempotent and spawns no second child.
    let again = supervisor.start().expect("second start is idempotent");
    assert!(again.is_slskd_logged_in());
    assert_eq!(read_launches(&app_paths.data_dir).len(), 1);

    let history = observer.snapshot_history();
    assert!(
        history
            .iter()
            .any(|s| matches!(s.slskd(), SlskdHelperState::Starting)),
        "expected Starting in status history: {history:#?}"
    );
    assert!(
        history
            .iter()
            .any(|s| matches!(s.slskd(), SlskdHelperState::Connecting)),
        "expected Connecting in status history: {history:#?}"
    );

    assert!(supervisor.is_running());
    let endpoint = supervisor.active_endpoint().expect("active endpoint");
    assert_eq!(endpoint.listen_port().non_zero(), listen_port);
    assert!(!endpoint.cancellation().is_cancelled());

    // Secrets must never leak in Debug or on disk in slskd.yml or slskd.pid.
    let api_key_raw = endpoint.api_key().expose().to_string();
    let sup_debug = format!("{supervisor:?}");
    let ep_debug = format!("{endpoint:?}");
    assert!(!sup_debug.contains("super-secret-slsk-pass-9876"));
    assert!(!sup_debug.contains(&api_key_raw));
    assert!(!ep_debug.contains(&api_key_raw));

    let slskd_dir = app_paths.data_dir.join("slskd");
    let yaml_path = slskd_dir.join("slskd.yml");
    let pid_path = slskd_dir.join("slskd.pid");
    let yaml_text = fs::read_to_string(&yaml_path).expect("read slskd.yml");
    assert_eq!(
        fs::metadata(&yaml_path)
            .expect("yaml meta")
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(
        fs::metadata(&pid_path)
            .expect("pid meta")
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert!(!yaml_text.contains("super-secret-slsk-pass-9876"));
    assert!(!yaml_text.contains("fake_slsk_user"));
    assert!(!yaml_text.contains(&api_key_raw));
    assert!(slskd_dir.join("downloads").is_dir());
    assert!(slskd_dir.join("incomplete").is_dir());

    let launches = read_launches(&app_paths.data_dir);
    assert_eq!(launches.len(), 1);
    let child_pid = launches[0]["pid"].as_u64().expect("pid") as u32;
    let child_pgid = launches[0]["pgid"].as_i64().expect("pgid");
    assert_eq!(
        child_pgid, child_pid as i64,
        "child must be leader of its own process group"
    );
    let env_keys: Vec<&str> = launches[0]["env_keys"]
        .as_array()
        .expect("env_keys")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert_eq!(
        env_keys,
        vec![
            "DOTNET_BUNDLE_EXTRACT_BASE_DIR",
            "DOTNET_GCConserveMemory",
            "DOTNET_gcConcurrent",
            "DOTNET_gcServer",
            "SLSKD_API_KEY",
            "SLSKD_APP_DIR",
            "SLSKD_HEADLESS",
            "SLSKD_PASSWORD",
            "SLSKD_SLSK_PASSWORD",
            "SLSKD_SLSK_USERNAME",
        ]
    );

    // Async cancellation future wakes up on stop (Phase 3 HTTP call cancellation seam).
    let async_signal = endpoint.cancellation();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio rt");
    let wake_handle = std::thread::spawn(move || {
        rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), async_signal.cancelled())
                .await
                .expect("cancellation future must resolve on stop");
        });
    });

    // Clean stop: fake helper exits with status 1 on SIGTERM (matching slskd 0.26.2).
    let stop_outcome = supervisor.stop().expect("stop succeeds");
    assert_eq!(stop_outcome, StopOutcome::StoppedCleanly);
    wake_handle
        .join()
        .expect("async cancellation waiter joined");
    assert!(endpoint.cancellation().is_cancelled());
    assert!(!supervisor.is_running());
    assert!(supervisor.active_endpoint().is_none());
    assert!(!pid_path.exists(), "pid file must be removed on stop");
    assert_eq!(
        status_store.snapshot().expect("snapshot").slskd(),
        &SlskdHelperState::Stopped
    );
    assert_eq!(
        SystemProcessInspector.inspect(child_pid),
        ProcessInspectResult::NotFound,
        "child process must be gone after stop"
    );

    // Repeated stop is idempotent.
    assert_eq!(
        supervisor.stop().expect("second stop"),
        StopOutcome::AlreadyStopped
    );
}

#[test]
fn chunked_http_response_without_username_and_default_mode_port_50300_reach_logged_in() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (app_paths, settings, engine_settings, status_store, observer) =
        build_test_harness(tmp.path(), false, true);

    write_fake_behavior(
        &app_paths.data_dir,
        "fake-behavior.txt",
        concat!(
            "chunked=true\n",
            "response={\"server\":{\"state\":\"None\",\"isConnected\":false,\"isConnecting\":false,\"isLoggedIn\":false,\"isLoggingIn\":false,\"isTransitioning\":false},\"connectionWatchdog\":{\"isEnabled\":false,\"isAttemptingConnection\":false,\"isAwaitingVpn\":false}}\n",
            "response={\"server\":{\"state\":\"Connected, LoggedIn\",\"isConnected\":true,\"isConnecting\":false,\"isLoggedIn\":true,\"isLoggingIn\":false,\"isTransitioning\":false},\"connectionWatchdog\":{\"isEnabled\":false,\"isAttemptingConnection\":false,\"isAwaitingVpn\":false}}\n",
        ),
    );

    let ports = SupervisorPorts {
        other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        binary_locator: FixedBinaryLocator::fake_helper(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: Arc::new(SystemClock::new()) as Arc<dyn SupervisorClock>,
    };

    let supervisor = SlskdSupervisor::with_ports(
        app_paths,
        settings,
        engine_settings,
        Arc::clone(&status_store),
        ports,
        fast_test_config(),
    );

    supervisor.start().expect("start default mode");
    let logged_in = observer.wait_for(Duration::from_secs(5), |s| s.is_slskd_logged_in());
    assert_eq!(
        logged_in.listen_port().map(|p| p.get()),
        Some(50300),
        "default mode must report listen port 50300"
    );
    assert_eq!(
        supervisor.stop().expect("stop"),
        StopOutcome::StoppedCleanly
    );
}

#[test]
fn stop_while_disabled_preserves_disabled_status() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (app_paths, settings, engine_settings, status_store, _observer) =
        build_test_harness(tmp.path(), true, false);

    let ports = SupervisorPorts {
        other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        binary_locator: FixedBinaryLocator::fake_helper(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: Arc::new(SystemClock::new()) as Arc<dyn SupervisorClock>,
    };

    let supervisor = SlskdSupervisor::with_ports(
        app_paths,
        settings,
        engine_settings,
        Arc::clone(&status_store),
        ports,
        fast_test_config(),
    );

    assert_eq!(
        supervisor.stop().expect("stop when disabled"),
        StopOutcome::AlreadyStopped
    );
    let snap = status_store.snapshot().expect("snapshot");
    assert!(!snap.built_in_engine());
    assert_eq!(snap.slskd(), &SlskdHelperState::Disabled);
}

#[test]
fn refuses_each_preflight_blocker_with_typed_reason_and_starts_once_cleared() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (app_paths, settings, engine_settings, status_store, observer) =
        build_test_harness(tmp.path(), true, false);

    let other_slskd = FakeOtherSlskdDetector::new(OtherSlskdStatus::Running {
        detail: Some("pid 4242".to_string()),
    });
    let locator = FixedBinaryLocator::fake_helper();

    let ports = SupervisorPorts {
        other_slskd_detector: other_slskd.clone(),
        binary_locator: locator.clone(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: Arc::new(SystemClock::new()) as Arc<dyn SupervisorClock>,
    };

    let supervisor = SlskdSupervisor::with_ports(
        app_paths.clone(),
        settings,
        engine_settings.clone(),
        Arc::clone(&status_store),
        ports,
        fast_test_config(),
    );

    // 1. Another slskd process running on the Mac.
    let status = supervisor.start().expect("start returns refused status");
    assert_eq!(
        status.slskd(),
        &SlskdHelperState::Refused {
            reason: EngineError::OtherSlskdRunning {
                detail: Some("pid 4242".to_string()),
            },
        }
    );
    assert!(!supervisor.is_running());
    assert!(supervisor.active_endpoint().is_none());
    assert!(read_launches(&app_paths.data_dir).is_empty());

    // 1b. Other slskd detector error fails closed too.
    other_slskd.set(OtherSlskdStatus::CheckFailed {
        detail: "pgrep exited with status 2".to_string(),
    });
    let status = supervisor
        .start()
        .expect("other slskd check failed refusal");
    assert!(
        matches!(
            status.slskd(),
            SlskdHelperState::Refused {
                reason: EngineError::OtherSlskdRunning { detail: Some(ref d) }
            } if d.contains("pgrep exited with status 2")
        ),
        "expected fail-closed OtherSlskdRunning refusal, got {status:?}"
    );

    // 2. Soulseek credentials missing.
    other_slskd.set(OtherSlskdStatus::NotRunning);
    let status = supervisor.start().expect("missing credentials refusal");
    assert_eq!(
        status.slskd(),
        &SlskdHelperState::Refused {
            reason: EngineError::MissingCredentials,
        }
    );
    assert!(!supervisor.is_running());

    // 3. Helper binary missing.
    engine_settings
        .set_soulseek_credentials("fake_user", "fake_pass_1234")
        .expect("save credentials");
    locator.set_error(SlskdLocatorError::NotFound { searched: vec![] });
    let status = supervisor.start().expect("binary missing refusal");
    assert!(
        matches!(
            status.slskd(),
            SlskdHelperState::Refused {
                reason: EngineError::HelperBinaryMissing { .. }
            }
        ),
        "expected HelperBinaryMissing refusal, got {status:?}"
    );
    assert!(!supervisor.is_running());
    assert!(read_launches(&app_paths.data_dir).is_empty());
    assert!(!app_paths.data_dir.join("slskd/slskd.yml").exists());

    // Clearing the final blocker and restarting brings the helper up cleanly.
    locator.set_fake_helper();
    supervisor
        .restart()
        .expect("restart after clearing blockers");
    let logged_in = observer.wait_for(Duration::from_secs(5), |s| s.is_slskd_logged_in());
    assert!(logged_in.is_slskd_logged_in());
    assert_eq!(
        supervisor.stop().expect("stop"),
        StopOutcome::StoppedCleanly
    );
}

#[test]
fn pgrep_parser_excludes_self_pid_and_non_numeric_lines() {
    assert_eq!(
        parse_pgrep_pids("101\n202\nnot-a-pid\n303\n", 202),
        vec![101, 303]
    );
}

#[test]
fn crash_by_sigkill_restarts_with_fake_clock_backoff_and_rewrites_slskd_yml() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data_dir = tmp.path().join("data");
    let dest_v1 = tmp.path().join("music-v1");
    let dest_v2 = tmp.path().join("music-v2");
    fs::create_dir_all(&dest_v1).expect("create dest_v1");
    fs::create_dir_all(&dest_v2).expect("create dest_v2");

    let (app_paths, settings, engine_settings, status_store, observer) =
        build_test_harness(&data_dir, true, true);
    let sentinel = SentinelUuid::parse("11111111-2222-4333-8444-555555555555").expect("uuid");
    settings
        .set_dest_root(
            &DestRootPath::from_path(dest_v1.clone()).expect("dest_v1"),
            &sentinel,
        )
        .expect("save dest_v1");

    let clock = FakeBackoffClock::gated();
    let ports = SupervisorPorts {
        other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        binary_locator: FixedBinaryLocator::fake_helper(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: clock.clone(),
    };

    let supervisor = SlskdSupervisor::with_ports(
        app_paths.clone(),
        settings.clone(),
        engine_settings,
        Arc::clone(&status_store),
        ports,
        fast_test_config(),
    );

    supervisor.start().expect("initial start");
    observer.wait_for(Duration::from_secs(5), |s| s.is_slskd_logged_in());

    let endpoint_1 = supervisor.active_endpoint().expect("endpoint 1");
    let launches_1 = read_launches(&app_paths.data_dir);
    assert_eq!(launches_1.len(), 1);
    let pid_1 = launches_1[0]["pid"].as_u64().expect("pid 1") as u32;
    let pw_1 = launches_1[0]["slskd_password"]
        .as_str()
        .expect("pw 1")
        .to_string();
    assert!(launches_1[0]["yaml"]
        .as_str()
        .expect("yaml 1")
        .contains("music-v1"));

    // Crash the fake helper with real SIGKILL (kill -9).
    observer.clear();
    SystemProcessInspector
        .signal_process_group_or_pid(pid_1, ProcessSignal::Kill)
        .expect("kill -9 fake helper");

    let backoff = clock.wait_for_backoff(Duration::from_secs(5));
    assert_eq!(backoff.attempt.get(), 1);
    assert_eq!(backoff.delay, Duration::from_secs(1));
    assert!(
        endpoint_1.cancellation().is_cancelled(),
        "crash must cancel the dead helper's cancellation signal"
    );
    assert!(supervisor.active_endpoint().is_none());
    assert!(!app_paths.data_dir.join("slskd/slskd.pid").exists());

    let restarting = status_store.snapshot().expect("restarting snapshot");
    assert!(
        matches!(
            restarting.slskd(),
            SlskdHelperState::Restarting {
                attempt,
                reason: Some(EngineError::SlskdUnavailable { ref detail }),
            } if attempt.get() == 1 && detail.contains("signal 9")
        ),
        "expected Restarting with signal 9 detail, got {restarting:?}"
    );
    // No respawn has happened while paused in backoff.
    assert_eq!(read_launches(&app_paths.data_dir).len(), 1);

    // Change library root before releasing backoff to prove slskd.yml is rewritten before restart.
    settings
        .set_dest_root(
            &DestRootPath::from_path(dest_v2.clone()).expect("dest_v2"),
            &sentinel,
        )
        .expect("save dest_v2");

    clock.release_one_backoff();
    observer.wait_for(Duration::from_secs(5), |s| s.is_slskd_logged_in());

    let launches_2 = read_launches(&app_paths.data_dir);
    assert_eq!(launches_2.len(), 2);
    let pid_2 = launches_2[1]["pid"].as_u64().expect("pid 2") as u32;
    let pw_2 = launches_2[1]["slskd_password"]
        .as_str()
        .expect("pw 2")
        .to_string();
    assert_ne!(pid_1, pid_2);
    assert_ne!(
        pw_1, pw_2,
        "each launch must receive a fresh SLSKD_PASSWORD"
    );
    let yaml_2 = launches_2[1]["yaml"].as_str().expect("yaml 2");
    assert!(
        yaml_2.contains("music-v2") && !yaml_2.contains("music-v1"),
        "slskd.yml must be rewritten with updated shares before restart: {yaml_2}"
    );
    assert_eq!(launches_2[1]["yaml_mode"].as_u64(), Some(0o600));

    assert_eq!(
        supervisor.stop().expect("stop"),
        StopOutcome::StoppedCleanly
    );
}

#[test]
fn crash_restart_reruns_other_slskd_check_and_refuses_when_one_started_during_backoff() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (app_paths, settings, engine_settings, status_store, observer) =
        build_test_harness(tmp.path(), true, true);

    let other_slskd = FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning);
    let clock = FakeBackoffClock::gated();
    let ports = SupervisorPorts {
        other_slskd_detector: other_slskd.clone(),
        binary_locator: FixedBinaryLocator::fake_helper(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: clock.clone(),
    };

    let supervisor = SlskdSupervisor::with_ports(
        app_paths.clone(),
        settings,
        engine_settings,
        Arc::clone(&status_store),
        ports,
        fast_test_config(),
    );

    supervisor.start().expect("start");
    observer.wait_for(Duration::from_secs(5), |s| s.is_slskd_logged_in());
    let pid_1 = read_launches(&app_paths.data_dir)[0]["pid"]
        .as_u64()
        .expect("pid 1") as u32;

    SystemProcessInspector
        .signal_process_group_or_pid(pid_1, ProcessSignal::Kill)
        .expect("kill -9");
    let _ = clock.wait_for_backoff(Duration::from_secs(5));

    // Another slskd starts while the helper is waiting to restart.
    other_slskd.set(OtherSlskdStatus::Running {
        detail: Some("pid 4242".to_string()),
    });
    clock.release_one_backoff();

    let refused = observer.wait_for(Duration::from_secs(5), |s| {
        matches!(
            s.slskd(),
            SlskdHelperState::Refused {
                reason: EngineError::OtherSlskdRunning { .. },
            }
        )
    });
    assert_eq!(
        refused.slskd(),
        &SlskdHelperState::Refused {
            reason: EngineError::OtherSlskdRunning {
                detail: Some("pid 4242".to_string()),
            },
        }
    );
    assert!(!supervisor.is_running());
    assert_eq!(
        read_launches(&app_paths.data_dir).len(),
        1,
        "must not respawn when another slskd started during backoff"
    );
}

#[test]
fn repeated_crashes_escalate_bounded_backoff_and_stop_interrupts_backoff_immediately() {
    // Part A: bounded exponential backoff escalation (1s, 2s, 4s, capped at 5s) -> terminal Failed.
    {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (app_paths, settings, engine_settings, status_store, observer) =
            build_test_harness(tmp.path(), true, true);
        write_fake_behavior(
            &app_paths.data_dir,
            "fake-behavior.txt",
            "exit_immediately=7\n",
        );

        let clock = FakeBackoffClock::auto_advance();
        let ports = SupervisorPorts {
            other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
            binary_locator: FixedBinaryLocator::fake_helper(),
            server_probe: Arc::new(LoopbackServerProbe::new()),
            process_inspector: Arc::new(SystemProcessInspector),
            clock: clock.clone(),
        };
        let mut cfg = fast_test_config();
        cfg.backoff_base = Duration::from_secs(1);
        cfg.backoff_max = Duration::from_secs(5);
        cfg.max_consecutive_start_failures = Some(5);

        let supervisor = SlskdSupervisor::with_ports(
            app_paths.clone(),
            settings,
            engine_settings,
            Arc::clone(&status_store),
            ports,
            cfg,
        );

        supervisor.start().expect("start");
        let failed = observer.wait_for(Duration::from_secs(5), |s| {
            matches!(s.slskd(), SlskdHelperState::Failed { .. })
        });
        assert!(
            matches!(
                failed.slskd(),
                SlskdHelperState::Failed {
                    reason: EngineError::SlskdUnavailable { ref detail }
                } if detail.contains("status 7")
            ),
            "expected Failed with status 7, got {failed:?}"
        );
        assert!(!supervisor.is_running());
        let delays: Vec<Duration> = clock.recorded_backoffs().iter().map(|b| b.delay).collect();
        assert_eq!(
            delays,
            vec![
                Duration::from_secs(1),
                Duration::from_secs(2),
                Duration::from_secs(4),
                Duration::from_secs(5),
            ]
        );
        assert_eq!(read_launches(&app_paths.data_dir).len(), 5);
    }

    // Part B: stop() wakes a long backoff sleep immediately.
    {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (app_paths, settings, engine_settings, status_store, _observer) =
            build_test_harness(tmp.path(), true, true);
        write_fake_behavior(
            &app_paths.data_dir,
            "fake-behavior.txt",
            "exit_immediately=9\n",
        );

        let clock = FakeBackoffClock::gated();
        let ports = SupervisorPorts {
            other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
            binary_locator: FixedBinaryLocator::fake_helper(),
            server_probe: Arc::new(LoopbackServerProbe::new()),
            process_inspector: Arc::new(SystemProcessInspector),
            clock: clock.clone(),
        };
        let mut cfg = fast_test_config();
        cfg.backoff_base = Duration::from_secs(30);
        cfg.backoff_max = Duration::from_secs(30);

        let supervisor = SlskdSupervisor::with_ports(
            app_paths,
            settings,
            engine_settings,
            Arc::clone(&status_store),
            ports,
            cfg,
        );

        supervisor.start().expect("start");
        let backoff = clock.wait_for_backoff(Duration::from_secs(5));
        assert_eq!(backoff.delay, Duration::from_secs(30));

        let stop_started = Instant::now();
        let outcome = supervisor.stop().expect("stop during backoff");
        assert_eq!(outcome, StopOutcome::StoppedCleanly);
        assert!(
            stop_started.elapsed() < Duration::from_secs(2),
            "stop() must interrupt backoff immediately"
        );
        assert_eq!(
            status_store.snapshot().expect("snapshot").slskd(),
            &SlskdHelperState::Stopped
        );
    }
}

#[test]
fn unexpected_exit_status_zero_counts_as_failed_start_not_clean_stop() {
    // Subcase A: exit 0 on first launch triggers Restarting with status-0 reason, then succeeds.
    {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (app_paths, settings, engine_settings, status_store, observer) =
            build_test_harness(tmp.path(), true, true);
        write_fake_behavior(
            &app_paths.data_dir,
            "fake-behavior-0.txt",
            "exit_immediately=0\n",
        );

        let clock = FakeBackoffClock::auto_advance();
        let ports = SupervisorPorts {
            other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
            binary_locator: FixedBinaryLocator::fake_helper(),
            server_probe: Arc::new(LoopbackServerProbe::new()),
            process_inspector: Arc::new(SystemProcessInspector),
            clock,
        };

        let supervisor = SlskdSupervisor::with_ports(
            app_paths.clone(),
            settings,
            engine_settings,
            Arc::clone(&status_store),
            ports,
            fast_test_config(),
        );

        supervisor.start().expect("start");
        observer.wait_for(Duration::from_secs(5), |s| s.is_slskd_logged_in());

        let history = observer.snapshot_history();
        assert!(
            history.iter().any(|s| matches!(
                s.slskd(),
                SlskdHelperState::Restarting {
                    attempt,
                    reason: Some(EngineError::SlskdUnavailable { ref detail }),
                } if attempt.get() == 1 && detail.contains("status 0")
            )),
            "exit status 0 without stop request must transition through Restarting with status 0: {history:#?}"
        );
        assert!(
            !history
                .iter()
                .any(|s| matches!(s.slskd(), SlskdHelperState::Stopped)),
            "unexpected exit 0 must never be misclassified as Stopped: {history:#?}"
        );
        assert_eq!(read_launches(&app_paths.data_dir).len(), 2);
        assert_eq!(
            supervisor.stop().expect("stop"),
            StopOutcome::StoppedCleanly
        );
    }

    // Subcase B: persistent exit 0 settles in Failed with status-0 reason.
    {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (app_paths, settings, engine_settings, status_store, observer) =
            build_test_harness(tmp.path(), true, true);
        write_fake_behavior(
            &app_paths.data_dir,
            "fake-behavior.txt",
            "exit_immediately=0\n",
        );

        let clock = FakeBackoffClock::auto_advance();
        let ports = SupervisorPorts {
            other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
            binary_locator: FixedBinaryLocator::fake_helper(),
            server_probe: Arc::new(LoopbackServerProbe::new()),
            process_inspector: Arc::new(SystemProcessInspector),
            clock,
        };
        let mut cfg = fast_test_config();
        cfg.max_consecutive_start_failures = Some(3);

        let supervisor = SlskdSupervisor::with_ports(
            app_paths,
            settings,
            engine_settings,
            Arc::clone(&status_store),
            ports,
            cfg,
        );

        supervisor.start().expect("start");
        let failed = observer.wait_for(Duration::from_secs(5), |s| {
            matches!(s.slskd(), SlskdHelperState::Failed { .. })
        });
        assert!(
            matches!(
                failed.slskd(),
                SlskdHelperState::Failed {
                    reason: EngineError::SlskdUnavailable { ref detail }
                } if detail.contains("status 0")
            ),
            "expected Failed mentioning status 0, got {failed:?}"
        );
        assert!(!supervisor.is_running());
    }
}

/// A start delay every launch shares (macOS checking a freshly installed binary, a busy Mac) is
/// not shortened by a respawn. With one fixed startup wait each attempt fails the same way and
/// the helper ends `Failed` although it would have answered.
#[test]
fn a_helper_that_starts_slower_than_the_startup_timeout_on_every_launch_still_logs_in() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (app_paths, settings, engine_settings, status_store, observer) =
        build_test_harness(tmp.path(), true, true);
    write_fake_behavior(
        &app_paths.data_dir,
        "fake-behavior.txt",
        "bind_delay_ms=1500\n",
    );

    let ports = SupervisorPorts {
        other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        binary_locator: FixedBinaryLocator::fake_helper(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: FakeBackoffClock::auto_advance(),
    };
    let mut cfg = fast_test_config();
    cfg.startup_timeout = Duration::from_secs(1);
    let supervisor = SlskdSupervisor::with_ports(
        app_paths.clone(),
        settings,
        engine_settings,
        Arc::clone(&status_store),
        ports,
        cfg,
    );

    supervisor.start().expect("start");
    let settled = observer.wait_for(Duration::from_secs(60), |s| {
        s.is_slskd_logged_in() || matches!(s.slskd(), SlskdHelperState::Failed { .. })
    });
    assert!(
        settled.is_slskd_logged_in(),
        "a slow but working helper must log in, got {settled:?}; history: {:#?}",
        observer.snapshot_history()
    );
    let history = observer.snapshot_history();
    assert!(
        history.iter().any(|s| matches!(
            s.slskd(),
            SlskdHelperState::Restarting {
                reason: Some(EngineError::SlskdUnavailable { ref detail }),
                ..
            } if detail.contains("did not respond within 1s")
        )),
        "the first launch must time out at the configured wait: {history:#?}"
    );
    assert!(read_launches(&app_paths.data_dir).len() >= 2);
    assert_eq!(
        supervisor.stop().expect("stop"),
        StopOutcome::StoppedCleanly
    );
}

/// The growing wait is bounded: a helper that never answers still ends `Failed` after the
/// configured number of starts, the waits doubling from the startup timeout up to four times it.
#[test]
fn a_helper_that_never_answers_still_ends_failed_after_bounded_waits() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (app_paths, settings, engine_settings, status_store, observer) =
        build_test_harness(tmp.path(), true, true);
    write_fake_behavior(
        &app_paths.data_dir,
        "fake-behavior.txt",
        "bind_http=false\n",
    );

    let ports = SupervisorPorts {
        other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        binary_locator: FixedBinaryLocator::fake_helper(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: FakeBackoffClock::auto_advance(),
    };
    let mut cfg = fast_test_config();
    cfg.startup_timeout = Duration::from_secs(1);
    cfg.max_consecutive_start_failures = Some(4);
    let supervisor = SlskdSupervisor::with_ports(
        app_paths.clone(),
        settings,
        engine_settings,
        Arc::clone(&status_store),
        ports,
        cfg,
    );

    supervisor.start().expect("start");
    let failed = observer.wait_for(Duration::from_secs(60), |s| {
        matches!(s.slskd(), SlskdHelperState::Failed { .. })
    });
    let waits: Vec<String> = observer
        .snapshot_history()
        .iter()
        .filter_map(|s| match s.slskd() {
            SlskdHelperState::Restarting {
                reason: Some(EngineError::SlskdUnavailable { detail }),
                ..
            } => Some(detail.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        waits.len(),
        3,
        "three restarts before the fourth start fails: {waits:#?}"
    );
    for (detail, secs) in waits.iter().zip([1, 2, 4]) {
        assert!(
            detail.contains(&format!("did not respond within {secs}s")),
            "{detail}"
        );
    }
    assert!(
        matches!(
            failed.slskd(),
            SlskdHelperState::Failed {
                reason: EngineError::SlskdUnavailable { ref detail }
            } if detail.contains("did not respond within 4s")
        ),
        "{failed:?}"
    );
    assert_eq!(read_launches(&app_paths.data_dir).len(), 4);
    assert!(!supervisor.is_running());
}

#[test]
fn rejected_login_server_kick_and_api_401_report_failed_once_without_restart_loop() {
    // Subcase A: rejected login during startup -> slskd stops its ConnectionWatchdog
    // (`isEnabled: false`, `isAttemptingConnection: false`) on `Disconnected`.
    {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (app_paths, settings, engine_settings, status_store, observer) =
            build_test_harness(tmp.path(), true, true);
        write_fake_behavior(
            &app_paths.data_dir,
            "fake-behavior.txt",
            concat!(
                "response={\"server\":{\"state\":\"Connecting\",\"isConnected\":false,\"isConnecting\":true,\"isLoggedIn\":false,\"isLoggingIn\":false,\"isTransitioning\":true},\"connectionWatchdog\":{\"isEnabled\":true,\"isAttemptingConnection\":true,\"isAwaitingVpn\":false}}\n",
                "response={\"server\":{\"address\":\"vps.slsknet.org\",\"ipEndPoint\":\"208.76.170.59:2271\",\"state\":\"Connected, LoggingIn\",\"isConnected\":true,\"isConnecting\":false,\"isLoggedIn\":false,\"isLoggingIn\":true,\"isTransitioning\":true},\"connectionWatchdog\":{\"isEnabled\":false,\"isAttemptingConnection\":true,\"isAwaitingVpn\":false}}\n",
                "response={\"server\":{\"state\":\"Disconnected\",\"isConnected\":false,\"isConnecting\":false,\"isLoggedIn\":false,\"isLoggingIn\":false,\"isTransitioning\":false},\"connectionWatchdog\":{\"isEnabled\":false,\"isAttemptingConnection\":false,\"isAwaitingVpn\":false}}\n",
            ),
        );

        let clock = FakeBackoffClock::auto_advance();
        let ports = SupervisorPorts {
            other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
            binary_locator: FixedBinaryLocator::fake_helper(),
            server_probe: Arc::new(LoopbackServerProbe::new()),
            process_inspector: Arc::new(SystemProcessInspector),
            clock: clock.clone(),
        };

        let supervisor = SlskdSupervisor::with_ports(
            app_paths.clone(),
            settings,
            engine_settings,
            Arc::clone(&status_store),
            ports,
            fast_test_config(),
        );

        supervisor.start().expect("start");
        let failed = observer.wait_for(Duration::from_secs(5), |s| {
            matches!(s.slskd(), SlskdHelperState::Failed { .. })
        });
        assert!(
            matches!(
                failed.slskd(),
                SlskdHelperState::Failed {
                    reason: EngineError::SlskdUnavailable { ref detail }
                } if detail.contains("login rejected")
            ),
            "expected Failed(SlskdUnavailable) on rejected login, got {failed:?}"
        );
        assert!(!supervisor.is_running());
        assert!(supervisor.active_endpoint().is_none());
        assert!(!app_paths.data_dir.join("slskd/slskd.pid").exists());

        // Reported once with zero backoff retries and zero respawns.
        let history = observer.snapshot_history();
        assert_eq!(
            history
                .iter()
                .filter(|s| matches!(s.slskd(), SlskdHelperState::Failed { .. }))
                .count(),
            1,
            "final rejected login must be reported once: {history:#?}"
        );
        assert!(clock.recorded_backoffs().is_empty());
        let launches = read_launches(&app_paths.data_dir);
        assert_eq!(launches.len(), 1);
        let pid = launches[0]["pid"].as_u64().expect("pid") as u32;
        assert_eq!(
            SystemProcessInspector.inspect(pid),
            ProcessInspectResult::NotFound
        );
    }

    // Subcase B: server kick after LoggedIn -> Disconnected with stopped ConnectionWatchdog.
    {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (app_paths, settings, engine_settings, status_store, observer) =
            build_test_harness(tmp.path(), true, true);
        write_fake_behavior(
            &app_paths.data_dir,
            "fake-behavior.txt",
            concat!(
                "response={\"server\":{\"address\":\"vps.slsknet.org\",\"ipEndPoint\":\"208.76.170.59:2271\",\"state\":\"Connected, LoggedIn\",\"isConnected\":true,\"isConnecting\":false,\"isLoggedIn\":true,\"isLoggingIn\":false,\"isTransitioning\":false},\"connectionWatchdog\":{\"isEnabled\":false,\"isAttemptingConnection\":false,\"isAwaitingVpn\":false}}\n",
                "response={\"server\":{\"state\":\"Disconnected\",\"isConnected\":false,\"isConnecting\":false,\"isLoggedIn\":false,\"isLoggingIn\":false,\"isTransitioning\":false},\"connectionWatchdog\":{\"isEnabled\":false,\"isAttemptingConnection\":false,\"isAwaitingVpn\":false}}\n",
            ),
        );

        let clock = FakeBackoffClock::auto_advance();
        let ports = SupervisorPorts {
            other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
            binary_locator: FixedBinaryLocator::fake_helper(),
            server_probe: Arc::new(LoopbackServerProbe::new()),
            process_inspector: Arc::new(SystemProcessInspector),
            clock: clock.clone(),
        };

        let supervisor = SlskdSupervisor::with_ports(
            app_paths.clone(),
            settings,
            engine_settings,
            Arc::clone(&status_store),
            ports,
            fast_test_config(),
        );

        supervisor.start().expect("start");
        observer.wait_for(Duration::from_secs(5), |s| s.is_slskd_logged_in());
        let failed = observer.wait_for(Duration::from_secs(5), |s| {
            matches!(s.slskd(), SlskdHelperState::Failed { .. })
        });
        assert!(matches!(
            failed.slskd(),
            SlskdHelperState::Failed {
                reason: EngineError::SlskdUnavailable { ref detail }
            } if detail.contains("stopped reconnecting")
        ));
        assert!(!supervisor.is_running());
        assert!(clock.recorded_backoffs().is_empty());
        assert_eq!(read_launches(&app_paths.data_dir).len(), 1);
        let history = observer.snapshot_history();
        assert_eq!(
            history
                .iter()
                .filter(|s| matches!(s.slskd(), SlskdHelperState::Failed { .. }))
                .count(),
            1,
            "final server kick must be reported once: {history:#?}"
        );
    }

    // Subcase C: HTTP 401 from /api/v0/application -> Failed without leaking API key.
    {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (app_paths, settings, engine_settings, status_store, observer) =
            build_test_harness(tmp.path(), true, true);
        write_fake_behavior(
            &app_paths.data_dir,
            "fake-behavior.txt",
            "http_status=401\n",
        );

        let ports = SupervisorPorts {
            other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
            binary_locator: FixedBinaryLocator::fake_helper(),
            server_probe: Arc::new(LoopbackServerProbe::new()),
            process_inspector: Arc::new(SystemProcessInspector),
            clock: Arc::new(SystemClock::new()),
        };

        let supervisor = SlskdSupervisor::with_ports(
            app_paths,
            settings,
            engine_settings.clone(),
            Arc::clone(&status_store),
            ports,
            fast_test_config(),
        );

        supervisor.start().expect("start");
        let failed = observer.wait_for(Duration::from_secs(5), |s| {
            matches!(s.slskd(), SlskdHelperState::Failed { .. })
        });
        let api_key = engine_settings
            .slskd_launch_credentials()
            .expect("creds")
            .api_key()
            .expose()
            .to_string();
        let failed_debug = format!("{failed:?}");
        assert!(!failed_debug.contains(&api_key));
        assert!(matches!(
            failed.slskd(),
            SlskdHelperState::Failed {
                reason: EngineError::SlskdUnavailable { ref detail }
            } if detail.contains("401")
        ));
    }
}

#[test]
fn sigkill_fallback_terminates_unresponsive_helper_and_process_group_after_grace_period() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (app_paths, settings, engine_settings, status_store, observer) =
        build_test_harness(tmp.path(), true, true);
    write_fake_behavior(
        &app_paths.data_dir,
        "fake-behavior.txt",
        "sigterm_mode=ignore\nspawn_grandchild=true\n",
    );

    let ports = SupervisorPorts {
        other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        binary_locator: FixedBinaryLocator::fake_helper(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: Arc::new(SystemClock::new()),
    };
    let mut cfg = fast_test_config();
    cfg.stop_grace_period = Duration::from_millis(150);

    let supervisor = SlskdSupervisor::with_ports(
        app_paths.clone(),
        settings,
        engine_settings,
        Arc::clone(&status_store),
        ports,
        cfg,
    );

    supervisor.start().expect("start");
    observer.wait_for(Duration::from_secs(5), |s| s.is_slskd_logged_in());

    let child_pid = read_launches(&app_paths.data_dir)[0]["pid"]
        .as_u64()
        .expect("child pid") as u32;
    // The fake helper waits for its grandchild's READY line (SIGTERM handler installed) and writes
    // grandchild.pid atomically before binding HTTP, so reaching LoggedIn guarantees readiness.
    let grandchild_pid_path = app_paths.data_dir.join("slskd/grandchild.pid");
    let grandchild_pid: u32 = fs::read_to_string(&grandchild_pid_path)
        .expect("grandchild.pid must exist before helper serves /api/v0/server")
        .trim()
        .parse()
        .expect("grandchild.pid must hold a valid pid");
    let _grandchild_identity = inspect_alive_identity(grandchild_pid);

    let stop_started = Instant::now();
    let outcome = supervisor.stop().expect("stop with SIGKILL fallback");
    assert_eq!(outcome, StopOutcome::KilledAfterGrace);
    assert!(
        stop_started.elapsed() >= Duration::from_millis(120),
        "must wait the configured grace period before SIGKILL"
    );
    assert_eq!(
        status_store.snapshot().expect("snapshot").slskd(),
        &SlskdHelperState::Stopped
    );
    assert!(!app_paths.data_dir.join("slskd/slskd.pid").exists());
    assert_eq!(
        SystemProcessInspector.inspect(child_pid),
        ProcessInspectResult::NotFound
    );

    // Wait briefly for kernel to finish reaping the grandchild killed via process-group SIGKILL.
    let gc_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < gc_deadline {
        if SystemProcessInspector.inspect(grandchild_pid) == ProcessInspectResult::NotFound {
            break;
        }
        std::thread::sleep(Duration::from_millis(15));
    }
    assert_eq!(
        SystemProcessInspector.inspect(grandchild_pid),
        ProcessInspectResult::NotFound,
        "process-group SIGKILL must also terminate grandchild pid {grandchild_pid}"
    );
}

#[test]
fn pid_file_reaping_kills_matching_leftovers_and_never_signals_recycled_pids() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (app_paths, settings, engine_settings, status_store, observer) =
        build_test_harness(tmp.path(), true, true);

    let slskd_paths =
        soulsync_desktop_lib::slskd_helper::SlskdPaths::from_app_paths(&app_paths).expect("paths");
    let pid_path = pid_file_path(&slskd_paths);

    let ports = SupervisorPorts {
        other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        binary_locator: FixedBinaryLocator::fake_helper(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: Arc::new(SystemClock::new()),
    };
    let mut cfg = fast_test_config();
    cfg.stop_grace_period = Duration::from_millis(150);

    let supervisor = SlskdSupervisor::with_ports(
        app_paths.clone(),
        settings.clone(),
        engine_settings.clone(),
        Arc::clone(&status_store),
        ports,
        cfg.clone(),
    );

    // A. No pid file -> NoPidFile.
    assert_eq!(
        supervisor.reap_stale_helper().expect("reap absent"),
        ReapOutcome::NoPidFile
    );

    // B. Corrupt pid file -> RemovedCorruptPidFile without signalling anything.
    fs::create_dir_all(pid_path.parent().expect("parent")).expect("create slskd dir");
    fs::write(&pid_path, "{corrupt json").expect("write corrupt pid file");
    assert_eq!(
        supervisor.reap_stale_helper().expect("reap corrupt"),
        ReapOutcome::RemovedCorruptPidFile
    );
    assert!(!pid_path.exists());

    // C. Dead pid -> RemovedStalePidFile.
    write_pid_file(
        &pid_path,
        &SlskdPidRecord::new(999_999, 1_700_000_000_000_000, fake_helper_binary_path()),
    )
    .expect("write dead pid");
    assert_eq!(
        supervisor.reap_stale_helper().expect("reap dead pid"),
        ReapOutcome::RemovedStalePidFile { pid: 999_999 }
    );
    assert!(!pid_path.exists());

    // D. Matching leftover process (exits on SIGTERM) -> Reaped(forced_kill: false).
    {
        let mut leftover = spawn_standalone_sleep_helper("exit_1", true);
        let identity = inspect_alive_identity(leftover.pid());
        write_pid_file(
            &pid_path,
            &SlskdPidRecord::new(
                identity.pid,
                identity.start_time_us,
                identity.executable_path,
            ),
        )
        .expect("write matching pid file");

        let outcome = supervisor.reap_stale_helper().expect("reap matching");
        assert_eq!(
            outcome,
            ReapOutcome::Reaped {
                pid: identity.pid,
                forced_kill: false,
            }
        );
        assert!(!pid_path.exists());
        leftover.reap_wait();
        assert!(!leftover.is_still_alive());
    }

    // E. Matching leftover process ignoring SIGTERM -> Reaped(forced_kill: true).
    {
        let mut stubborn = spawn_standalone_sleep_helper("ignore", true);
        let identity = inspect_alive_identity(stubborn.pid());
        write_pid_file(
            &pid_path,
            &SlskdPidRecord::new(
                identity.pid,
                identity.start_time_us,
                identity.executable_path,
            ),
        )
        .expect("write stubborn pid file");

        let outcome = supervisor.reap_stale_helper().expect("reap stubborn");
        assert_eq!(
            outcome,
            ReapOutcome::Reaped {
                pid: identity.pid,
                forced_kill: true,
            }
        );
        assert!(!pid_path.exists());
        stubborn.reap_wait();
        assert!(!stubborn.is_still_alive());
    }

    // F. Recycled PID safety: mismatched start_time_us must NEVER be killed!
    {
        let mut unrelated = spawn_standalone_sleep_helper("exit_1", true);
        let identity = inspect_alive_identity(unrelated.pid());
        write_pid_file(
            &pid_path,
            &SlskdPidRecord::new(
                identity.pid,
                identity.start_time_us + 1,
                identity.executable_path,
            ),
        )
        .expect("write mismatched start_time pid file");

        let outcome = supervisor
            .reap_stale_helper()
            .expect("reap mismatched time");
        assert_eq!(
            outcome,
            ReapOutcome::SkippedMismatchedProcess { pid: identity.pid }
        );
        assert!(!pid_path.exists());
        assert!(
            unrelated.is_still_alive(),
            "process with mismatched start_time must NOT be killed"
        );
    }

    // G. Recycled PID safety: mismatched executable_path must NEVER be killed!
    {
        let mut unrelated = spawn_standalone_sleep_helper("exit_1", true);
        let identity = inspect_alive_identity(unrelated.pid());
        write_pid_file(
            &pid_path,
            &SlskdPidRecord::new(
                identity.pid,
                identity.start_time_us,
                PathBuf::from("/usr/bin/unrelated-binary"),
            ),
        )
        .expect("write mismatched path pid file");

        let outcome = supervisor
            .reap_stale_helper()
            .expect("reap mismatched path");
        assert_eq!(
            outcome,
            ReapOutcome::SkippedMismatchedProcess { pid: identity.pid }
        );
        assert!(!pid_path.exists());
        assert!(
            unrelated.is_still_alive(),
            "process with mismatched executable_path must NOT be killed"
        );
    }

    // H. start() reaps a matching leftover BEFORE calling OtherSlskdDetector.
    {
        struct VerifyReapedBeforeDetect {
            leftover_pid: u32,
            detector_saw_dead: Arc<AtomicBool>,
        }
        impl OtherSlskdDetector for VerifyReapedBeforeDetect {
            fn detect(&self) -> OtherSlskdStatus {
                let is_dead = SystemProcessInspector.inspect(self.leftover_pid)
                    == ProcessInspectResult::NotFound;
                self.detector_saw_dead.store(is_dead, Ordering::SeqCst);
                if is_dead {
                    OtherSlskdStatus::NotRunning
                } else {
                    OtherSlskdStatus::Running {
                        detail: Some(format!("pid {}", self.leftover_pid)),
                    }
                }
            }
        }

        let mut leftover = spawn_standalone_sleep_helper("exit_1", true);
        let identity = inspect_alive_identity(leftover.pid());
        write_pid_file(
            &pid_path,
            &SlskdPidRecord::new(
                identity.pid,
                identity.start_time_us,
                identity.executable_path,
            ),
        )
        .expect("write leftover pid file");

        let saw_dead = Arc::new(AtomicBool::new(false));
        let start_ports = SupervisorPorts {
            other_slskd_detector: Arc::new(VerifyReapedBeforeDetect {
                leftover_pid: identity.pid,
                detector_saw_dead: Arc::clone(&saw_dead),
            }),
            binary_locator: FixedBinaryLocator::fake_helper(),
            server_probe: Arc::new(LoopbackServerProbe::new()),
            process_inspector: Arc::new(SystemProcessInspector),
            clock: Arc::new(SystemClock::new()),
        };

        let start_sup = SlskdSupervisor::with_ports(
            app_paths,
            settings,
            engine_settings,
            Arc::clone(&status_store),
            start_ports,
            cfg,
        );
        start_sup.start().expect("start reaps leftover then spawns");
        assert!(
            saw_dead.load(Ordering::SeqCst),
            "leftover helper must be reaped BEFORE OtherSlskdDetector runs"
        );
        observer.wait_for(Duration::from_secs(5), |s| s.is_slskd_logged_in());
        assert_eq!(start_sup.stop().expect("stop"), StopOutcome::StoppedCleanly);
        leftover.reap_wait();
    }
}

#[test]
fn restart_stops_old_helper_rewrites_config_and_rotates_cancellation_signal() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data_dir = tmp.path().join("data");
    let root_a = tmp.path().join("root-a");
    let root_b = tmp.path().join("root-b");
    fs::create_dir_all(&root_a).expect("root-a");
    fs::create_dir_all(&root_b).expect("root-b");

    let (app_paths, settings, engine_settings, status_store, observer) =
        build_test_harness(&data_dir, true, true);
    let sentinel = SentinelUuid::parse("11111111-2222-4333-8444-555555555555").expect("uuid");
    settings
        .set_dest_root(&DestRootPath::from_path(root_a).expect("root_a"), &sentinel)
        .expect("set root_a");

    let ports = SupervisorPorts {
        other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        binary_locator: FixedBinaryLocator::fake_helper(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: Arc::new(SystemClock::new()),
    };

    let supervisor = SlskdSupervisor::with_ports(
        app_paths.clone(),
        settings.clone(),
        engine_settings.clone(),
        Arc::clone(&status_store),
        ports,
        fast_test_config(),
    );

    supervisor.start().expect("start");
    observer.wait_for(Duration::from_secs(5), |s| s.is_slskd_logged_in());
    let ep1 = supervisor.active_endpoint().expect("ep1");
    let pid1 = read_launches(&app_paths.data_dir)[0]["pid"]
        .as_u64()
        .expect("pid1") as u32;

    settings
        .set_dest_root(&DestRootPath::from_path(root_b).expect("root_b"), &sentinel)
        .expect("set root_b");
    engine_settings
        .set_soulseek_credentials("updated_fake_user", "updated-secret-pass-4321")
        .expect("update credentials");

    observer.clear();
    supervisor.restart().expect("restart");
    observer.wait_for(Duration::from_secs(5), |s| s.is_slskd_logged_in());

    assert!(ep1.cancellation().is_cancelled());
    assert_eq!(
        SystemProcessInspector.inspect(pid1),
        ProcessInspectResult::NotFound
    );

    let ep2 = supervisor.active_endpoint().expect("ep2");
    assert!(!ep2.cancellation().is_cancelled());
    let launches = read_launches(&app_paths.data_dir);
    assert_eq!(launches.len(), 2);
    assert!(launches[1]["yaml"]
        .as_str()
        .expect("yaml 2")
        .contains("root-b"));
    assert!(!launches[1]["yaml"]
        .as_str()
        .expect("yaml 2")
        .contains("updated-secret-pass-4321"));

    assert_eq!(
        supervisor.stop().expect("stop"),
        StopOutcome::StoppedCleanly
    );
}

#[test]
fn network_drop_keeps_same_child_alive_and_recovers_to_logged_in() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (app_paths, settings, engine_settings, status_store, observer) =
        build_test_harness(tmp.path(), true, true);
    let logged_in_json = r#"{"server":{"address":"vps.slsknet.org","ipEndPoint":"208.76.170.59:2271","state":"Connected, LoggedIn","isConnected":true,"isConnecting":false,"isLoggedIn":true,"isLoggingIn":false,"isTransitioning":false},"connectionWatchdog":{"isEnabled":false,"isAttemptingConnection":false,"isAwaitingVpn":false}}"#;
    let race_window_json = r#"{"server":{"state":"Disconnected","isConnected":false,"isConnecting":false,"isLoggedIn":false,"isLoggingIn":false,"isTransitioning":false},"connectionWatchdog":{"isEnabled":false,"isAttemptingConnection":false,"isAwaitingVpn":false}}"#;
    let retrying_json = r#"{"server":{"state":"Disconnected","isConnected":false,"isConnecting":false,"isLoggedIn":false,"isLoggingIn":false,"isTransitioning":false},"connectionWatchdog":{"isEnabled":true,"isAttemptingConnection":true,"isAwaitingVpn":false,"nextAttemptAt":"2026-12-07T00:05:00Z"}}"#;
    let connecting_json = r#"{"server":{"state":"Connecting","isConnected":false,"isConnecting":true,"isLoggedIn":false,"isLoggingIn":false,"isTransitioning":true},"connectionWatchdog":{"isEnabled":true,"isAttemptingConnection":true,"isAwaitingVpn":false}}"#;

    let mut script = format!("response={logged_in_json}\n");
    // Simulate a single poll in the microsecond window before Client_Disconnected restarts the
    // watchdog, followed by many retrying polls across two reconnect cycles, then recovery.
    script.push_str(&format!("response={race_window_json}\n"));
    for _ in 0..8 {
        script.push_str(&format!("response={retrying_json}\n"));
    }
    script.push_str(&format!("response={connecting_json}\n"));
    for _ in 0..4 {
        script.push_str(&format!("response={retrying_json}\n"));
    }
    script.push_str(&format!("response={connecting_json}\n"));
    script.push_str(&format!("response={logged_in_json}\n"));
    write_fake_behavior(&app_paths.data_dir, "fake-behavior.txt", &script);

    let clock = FakeBackoffClock::auto_advance();
    let ports = SupervisorPorts {
        other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        binary_locator: FixedBinaryLocator::fake_helper(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: clock.clone(),
    };
    let supervisor = SlskdSupervisor::with_ports(
        app_paths.clone(),
        settings,
        engine_settings,
        Arc::clone(&status_store),
        ports,
        fast_test_config(),
    );

    supervisor.start().expect("start");
    observer.wait_for(Duration::from_secs(5), |s| s.is_slskd_logged_in());
    let launches_before = read_launches(&app_paths.data_dir);
    assert_eq!(launches_before.len(), 1);
    let pid_before = launches_before[0]["pid"].as_u64().expect("pid") as u32;
    observer.clear();

    let recovered = observer.wait_for(Duration::from_secs(5), |s| {
        s.is_slskd_logged_in() || matches!(s.slskd(), SlskdHelperState::Failed { .. })
    });
    assert!(
        recovered.is_slskd_logged_in(),
        "network drop must recover to LoggedIn without killing slskd; got {recovered:?}"
    );

    let history = observer.snapshot_history();
    let disconnected_timestamps: Vec<u64> = history
        .iter()
        .filter_map(|s| match s.slskd() {
            SlskdHelperState::Disconnected { since_unix_secs } => Some(since_unix_secs.get()),
            _ => None,
        })
        .collect();
    assert!(
        !disconnected_timestamps.is_empty(),
        "expected Disconnected state during network drop; history: {history:#?}"
    );
    assert!(
        disconnected_timestamps
            .iter()
            .all(|&ts| ts == disconnected_timestamps[0]),
        "since_unix_secs must stay anchored to disconnect start across reconnect attempts: {disconnected_timestamps:?}"
    );
    assert!(
        !history.iter().any(|s| matches!(
            s.slskd(),
            SlskdHelperState::Failed { .. } | SlskdHelperState::Restarting { .. }
        )),
        "network drop must never fail or restart slskd: {history:#?}"
    );
    assert!(clock.recorded_backoffs().is_empty());

    // Exact same child process survived the entire outage.
    let launches_after = read_launches(&app_paths.data_dir);
    assert_eq!(launches_after.len(), 1);
    assert_eq!(
        launches_after[0]["pid"].as_u64().expect("pid") as u32,
        pid_before
    );
    assert!(matches!(
        SystemProcessInspector.inspect(pid_before),
        ProcessInspectResult::Alive(_)
    ));

    assert_eq!(
        supervisor.stop().expect("stop"),
        StopOutcome::StoppedCleanly
    );
}

#[test]
fn failed_first_connect_at_startup_keeps_same_child_alive_until_logged_in() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (app_paths, settings, engine_settings, status_store, observer) =
        build_test_harness(tmp.path(), true, true);
    let share_scan_none = r#"{"server":{"state":"None","isConnected":false,"isConnecting":false,"isLoggedIn":false,"isLoggingIn":false,"isTransitioning":false},"connectionWatchdog":{"isEnabled":false,"isAttemptingConnection":false,"isAwaitingVpn":false}}"#;
    let dns_retry_none = r#"{"server":{"state":"None","isConnected":false,"isConnecting":false,"isLoggedIn":false,"isLoggingIn":false,"isTransitioning":false},"connectionWatchdog":{"isEnabled":true,"isAttemptingConnection":true,"isAwaitingVpn":false,"nextAttemptAt":"2026-12-07T00:05:00Z"}}"#;
    let connecting_json = r#"{"server":{"state":"Connecting","isConnected":false,"isConnecting":true,"isLoggedIn":false,"isLoggingIn":false,"isTransitioning":true},"connectionWatchdog":{"isEnabled":true,"isAttemptingConnection":true,"isAwaitingVpn":false}}"#;
    let retrying_json = r#"{"server":{"state":"Disconnected","isConnected":false,"isConnecting":false,"isLoggedIn":false,"isLoggingIn":false,"isTransitioning":false},"connectionWatchdog":{"isEnabled":true,"isAttemptingConnection":true,"isAwaitingVpn":false,"nextAttemptAt":"2026-12-07T00:05:00Z"}}"#;
    let logged_in_json = r#"{"server":{"address":"vps.slsknet.org","ipEndPoint":"208.76.170.59:2271","state":"Connected, LoggedIn","isConnected":true,"isConnecting":false,"isLoggedIn":true,"isLoggingIn":false,"isTransitioning":false},"connectionWatchdog":{"isEnabled":false,"isAttemptingConnection":false,"isAwaitingVpn":false}}"#;

    let mut script = String::new();
    for _ in 0..3 {
        script.push_str(&format!("response={share_scan_none}\n"));
    }
    for _ in 0..2 {
        script.push_str(&format!("response={dns_retry_none}\n"));
    }
    script.push_str(&format!("response={connecting_json}\n"));
    for _ in 0..8 {
        script.push_str(&format!("response={retrying_json}\n"));
    }
    script.push_str(&format!("response={connecting_json}\n"));
    script.push_str(&format!("response={logged_in_json}\n"));
    write_fake_behavior(&app_paths.data_dir, "fake-behavior.txt", &script);

    let clock = FakeBackoffClock::auto_advance();
    let ports = SupervisorPorts {
        other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        binary_locator: FixedBinaryLocator::fake_helper(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: clock.clone(),
    };
    let supervisor = SlskdSupervisor::with_ports(
        app_paths.clone(),
        settings,
        engine_settings,
        Arc::clone(&status_store),
        ports,
        fast_test_config(),
    );

    supervisor.start().expect("start");
    let final_status = observer.wait_for(Duration::from_secs(5), |s| {
        s.is_slskd_logged_in() || matches!(s.slskd(), SlskdHelperState::Failed { .. })
    });
    assert!(
        final_status.is_slskd_logged_in(),
        "failed first connect at startup must keep child running until LoggedIn; got {final_status:?}"
    );

    let history = observer.snapshot_history();
    assert!(
        history
            .iter()
            .any(|s| matches!(s.slskd(), SlskdHelperState::Disconnected { .. })),
        "expected Disconnected while retrying initial connect; history: {history:#?}"
    );
    assert!(
        !history.iter().any(|s| matches!(
            s.slskd(),
            SlskdHelperState::Failed { .. } | SlskdHelperState::Restarting { .. }
        )),
        "failed first connect must never fail or restart slskd: {history:#?}"
    );
    assert!(clock.recorded_backoffs().is_empty());
    assert_eq!(read_launches(&app_paths.data_dir).len(), 1);
    assert_eq!(
        supervisor.stop().expect("stop"),
        StopOutcome::StoppedCleanly
    );
}

#[test]
fn crash_while_disconnected_retrying_still_restarts_with_backoff() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (app_paths, settings, engine_settings, status_store, observer) =
        build_test_harness(tmp.path(), true, true);
    let retrying_json = r#"{"server":{"state":"Disconnected","isConnected":false,"isConnecting":false,"isLoggedIn":false,"isLoggingIn":false,"isTransitioning":false},"connectionWatchdog":{"isEnabled":true,"isAttemptingConnection":true,"isAwaitingVpn":false,"nextAttemptAt":"2026-12-07T00:05:00Z"}}"#;
    write_fake_behavior(
        &app_paths.data_dir,
        "fake-behavior-0.txt",
        &format!("response={retrying_json}\n"),
    );
    // Launch 1 uses default behavior (Connects and logs in).

    let clock = FakeBackoffClock::gated();
    let ports = SupervisorPorts {
        other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        binary_locator: FixedBinaryLocator::fake_helper(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: clock.clone(),
    };
    let supervisor = SlskdSupervisor::with_ports(
        app_paths.clone(),
        settings,
        engine_settings,
        Arc::clone(&status_store),
        ports,
        fast_test_config(),
    );

    supervisor.start().expect("start");
    observer.wait_for(Duration::from_secs(5), |s| {
        matches!(s.slskd(), SlskdHelperState::Disconnected { .. })
    });
    let pid_1 = read_launches(&app_paths.data_dir)[0]["pid"]
        .as_u64()
        .expect("pid 1") as u32;

    SystemProcessInspector
        .signal_process_group_or_pid(pid_1, ProcessSignal::Kill)
        .expect("kill -9 while disconnected");
    let backoff = clock.wait_for_backoff(Duration::from_secs(5));
    assert_eq!(backoff.attempt.get(), 1);
    assert_eq!(backoff.delay, Duration::from_secs(1));

    clock.release_one_backoff();
    observer.wait_for(Duration::from_secs(5), |s| s.is_slskd_logged_in());
    assert_eq!(read_launches(&app_paths.data_dir).len(), 2);
    assert_eq!(
        supervisor.stop().expect("stop"),
        StopOutcome::StoppedCleanly
    );
}

struct BlockingPidPathInspector {
    pid_path: PathBuf,
    recorded_pid: Mutex<Option<u32>>,
}

impl ProcessInspector for BlockingPidPathInspector {
    fn inspect(&self, pid: u32) -> ProcessInspectResult {
        if let Ok(mut slot) = self.recorded_pid.lock() {
            if slot.is_none() {
                *slot = Some(pid);
                // Block the pid file path with a directory right after spawn so `write_pid_file`
                // fails with EISDIR when atomically renaming its temp file onto `slskd.pid`.
                let _ = fs::create_dir_all(&self.pid_path);
            }
        }
        SystemProcessInspector.inspect(pid)
    }

    fn signal_process_group_or_pid(
        &self,
        pid: u32,
        signal: ProcessSignal,
    ) -> Result<(), soulsync_desktop_lib::slskd_supervisor::ProcessControlError> {
        SystemProcessInspector.signal_process_group_or_pid(pid, signal)
    }
}

struct FailingInspectProcessInspector {
    recorded_pid: Mutex<Option<u32>>,
}

impl ProcessInspector for FailingInspectProcessInspector {
    fn inspect(&self, pid: u32) -> ProcessInspectResult {
        if let Ok(mut slot) = self.recorded_pid.lock() {
            if slot.is_none() {
                *slot = Some(pid);
            }
        }
        ProcessInspectResult::PermissionDenied
    }

    fn signal_process_group_or_pid(
        &self,
        pid: u32,
        signal: ProcessSignal,
    ) -> Result<(), soulsync_desktop_lib::slskd_supervisor::ProcessControlError> {
        SystemProcessInspector.signal_process_group_or_pid(pid, signal)
    }
}

#[test]
fn unwritable_pid_file_stops_spawned_child_and_reports_failed_with_cause() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (app_paths, settings, engine_settings, status_store, _observer) =
        build_test_harness(tmp.path(), true, true);
    let slskd_paths = soulsync_desktop_lib::slskd_helper::SlskdPaths::from_app_paths(&app_paths)
        .expect("slskd paths");
    let pid_path = pid_file_path(&slskd_paths);

    let inspector = Arc::new(BlockingPidPathInspector {
        pid_path: pid_path.clone(),
        recorded_pid: Mutex::new(None),
    });
    let ports = SupervisorPorts {
        other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        binary_locator: FixedBinaryLocator::fake_helper(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: inspector.clone(),
        clock: FakeBackoffClock::auto_advance(),
    };
    let supervisor = SlskdSupervisor::with_ports(
        app_paths.clone(),
        settings,
        engine_settings,
        Arc::clone(&status_store),
        ports,
        fast_test_config(),
    );

    let status = supervisor.start().expect("start returns Failed status");
    assert!(
        matches!(
            status.slskd(),
            SlskdHelperState::Failed {
                reason: EngineError::SlskdUnavailable { ref detail }
            } if detail.contains("pid file")
        ),
        "expected Failed status naming pid file cause, got {status:?}"
    );
    assert!(!supervisor.is_running());
    assert!(supervisor.active_endpoint().is_none());

    let spawned_pid = inspector
        .recorded_pid
        .lock()
        .expect("lock recorded_pid")
        .expect("inspector must have observed the spawned child pid");
    assert_eq!(
        SystemProcessInspector.inspect(spawned_pid),
        ProcessInspectResult::NotFound,
        "newly spawned child pid {spawned_pid} must be stopped when pid file write fails"
    );
}

#[test]
fn uninspectable_spawned_child_for_pid_file_stops_child_and_reports_failed() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (app_paths, settings, engine_settings, status_store, _observer) =
        build_test_harness(tmp.path(), true, true);

    let inspector = Arc::new(FailingInspectProcessInspector {
        recorded_pid: Mutex::new(None),
    });
    let ports = SupervisorPorts {
        other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        binary_locator: FixedBinaryLocator::fake_helper(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: inspector.clone(),
        clock: FakeBackoffClock::auto_advance(),
    };
    let supervisor = SlskdSupervisor::with_ports(
        app_paths.clone(),
        settings,
        engine_settings,
        Arc::clone(&status_store),
        ports,
        fast_test_config(),
    );

    let status = supervisor.start().expect("start returns Failed status");
    assert!(
        matches!(
            status.slskd(),
            SlskdHelperState::Failed {
                reason: EngineError::SlskdUnavailable { ref detail }
            } if detail.contains("pid file") && detail.contains("permission denied")
        ),
        "expected Failed status naming pid file inspection failure, got {status:?}"
    );
    assert!(!supervisor.is_running());
    assert!(supervisor.active_endpoint().is_none());

    let spawned_pid = inspector
        .recorded_pid
        .lock()
        .expect("lock recorded_pid")
        .expect("inspector must have observed the spawned child pid");
    assert_eq!(
        SystemProcessInspector.inspect(spawned_pid),
        ProcessInspectResult::NotFound,
        "newly spawned child pid {spawned_pid} must be stopped when pid file inspection fails"
    );
}

fn yaml_downloads_line(launch: &serde_json::Value) -> String {
    launch["yaml"]
        .as_str()
        .expect("yaml")
        .lines()
        .find(|line| line.trim_start().starts_with("downloads:"))
        .expect("downloads line")
        .trim()
        .to_string()
}

#[test]
fn slskd_downloads_into_engine_download_dir_read_at_each_start_and_kept_across_restarts() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data_dir = tmp.path().join("data");
    let first_dir = tmp.path().join("downloads-one");
    let second_dir = tmp.path().join("downloads-two");
    let (app_paths, settings, engine_settings, status_store, observer) =
        build_test_harness(&data_dir, true, true);
    engine_settings
        .set_download_dir(Some(&first_dir))
        .expect("set first downloads folder");

    let ports = SupervisorPorts {
        other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        binary_locator: FixedBinaryLocator::fake_helper(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: Arc::new(SystemClock::new()),
    };
    let supervisor = SlskdSupervisor::with_ports(
        app_paths.clone(),
        settings,
        engine_settings.clone(),
        Arc::clone(&status_store),
        ports,
        fast_test_config(),
    );

    supervisor.start().expect("start");
    observer.wait_for(Duration::from_secs(5), |s| s.is_slskd_logged_in());
    let launches = read_launches(&app_paths.data_dir);
    assert_eq!(
        yaml_downloads_line(&launches[0]),
        format!("downloads: {}", first_dir.display())
    );
    assert!(
        first_dir.is_dir(),
        "the supervisor creates the downloads folder"
    );
    let yaml = launches[0]["yaml"].as_str().expect("yaml");
    assert!(
        yaml.contains(&format!(
            "incomplete: {}",
            data_dir.join("slskd/incomplete").display()
        )),
        "{yaml}"
    );

    // A changed setting waits for the next engine start: a restart for new credentials or
    // shares keeps the folder the running engine services read.
    engine_settings
        .set_download_dir(Some(&second_dir))
        .expect("set second downloads folder");
    observer.clear();
    supervisor.restart().expect("restart");
    observer.wait_for(Duration::from_secs(5), |s| s.is_slskd_logged_in());
    let launches = read_launches(&app_paths.data_dir);
    assert_eq!(launches.len(), 2);
    assert_eq!(
        yaml_downloads_line(&launches[1]),
        format!("downloads: {}", first_dir.display())
    );
    assert!(!second_dir.exists());

    // The next start, as the switch or an app launch does, reads the new folder.
    assert_eq!(
        supervisor.stop().expect("stop"),
        StopOutcome::StoppedCleanly
    );
    observer.clear();
    supervisor.start().expect("start again");
    observer.wait_for(Duration::from_secs(5), |s| s.is_slskd_logged_in());
    let launches = read_launches(&app_paths.data_dir);
    assert_eq!(launches.len(), 3);
    assert_eq!(
        yaml_downloads_line(&launches[2]),
        format!("downloads: {}", second_dir.display())
    );
    assert_eq!(
        supervisor.stop().expect("stop"),
        StopOutcome::StoppedCleanly
    );
}

#[test]
fn unwritable_engine_download_dir_reports_failed_and_spawns_nothing() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data_dir = tmp.path().join("data");
    let read_only = tmp.path().join("read-only");
    fs::create_dir_all(&read_only).expect("create read-only folder");
    fs::set_permissions(&read_only, fs::Permissions::from_mode(0o555)).expect("chmod 0555");
    let (app_paths, settings, engine_settings, status_store, _observer) =
        build_test_harness(&data_dir, true, true);
    engine_settings
        .set_download_dir(Some(&read_only.join("soulseek")))
        .expect("set downloads folder");

    let ports = SupervisorPorts {
        other_slskd_detector: FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        binary_locator: FixedBinaryLocator::fake_helper(),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: FakeBackoffClock::auto_advance(),
    };
    let supervisor = SlskdSupervisor::with_ports(
        app_paths.clone(),
        settings,
        engine_settings,
        Arc::clone(&status_store),
        ports,
        fast_test_config(),
    );

    let status = supervisor.start().expect("start returns a Failed status");
    fs::set_permissions(&read_only, fs::Permissions::from_mode(0o755)).expect("chmod back");
    assert!(
        matches!(
            status.slskd(),
            SlskdHelperState::Failed {
                reason: EngineError::SlskdUnavailable { ref detail }
            } if detail.contains(&read_only.join("soulseek").display().to_string())
        ),
        "expected Failed naming the downloads folder, got {status:?}"
    );
    assert!(!supervisor.is_running());
    assert!(
        read_launches(&app_paths.data_dir).is_empty(),
        "slskd must not start"
    );
}
