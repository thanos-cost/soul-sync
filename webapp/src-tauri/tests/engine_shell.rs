//! Integration tests for the Tauri desktop shell sync engine wiring.
//!
//! Exercises [`SyncEngineController`], [`TauriEngineStatusObserver`], [`SlskdSupervisor`],
//! file-backed [`AppDb`], and [`FileSecretStore`] together using only the tiny compiled
//! `fake-slskd-helper` binary and fake detectors. Never launches real `slskd` and never logs in
//! to Soulseek.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};
use soulsync_core::app_db::AppDb;
use soulsync_core::app_paths::{AppPaths, DefaultAppDirs};
use soulsync_core::secrets::{FileSecretStore, SecretStore};
use soulsync_core::settings::SettingsStore;
use soulsync_desktop_lib::engine_shell::SyncEngineController;
use soulsync_desktop_lib::events::{
    EngineStatusEmitError, EngineStatusEmitter, TauriEngineStatusObserver, EVENT_ENGINE_STATUS,
};
use soulsync_desktop_lib::slskd_helper::{
    SlskdBinary, SlskdBinarySource, SlskdLocatorError, SlskdPaths,
};
use soulsync_desktop_lib::slskd_supervisor::{
    pid_file_path, write_pid_file, LoopbackServerProbe, OtherSlskdDetector, OtherSlskdStatus,
    ProcessInspectResult, ProcessInspector, SlskdBinaryLocator, SlskdPidRecord, SlskdSupervisor,
    SupervisorConfig, SupervisorPorts, SystemClock, SystemProcessInspector,
};
use soulsync_sync::runtime::EngineRuntime;
use soulsync_sync::settings::{EngineSettings, EngineSettingsSnapshot};
use soulsync_sync::status::{EngineError, EngineStatus, EngineStatusStore, SlskdHelperState};

const FAKE_HELPER_SOURCE: &str = include_str!("support/fake_slskd_helper.rs");
/// How long a test waits for the fake helper's login. macOS delays the first run of a freshly
/// linked executable by several seconds (4.53 s measured, 7.1 s for yt-dlp), and the wait ends
/// as soon as the login arrives.
const LOGIN_WAIT: Duration = Duration::from_secs(60);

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

struct RecordingEventEmitter {
    events: Mutex<Vec<(String, EngineStatus)>>,
    cvar: Condvar,
}

impl RecordingEventEmitter {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(Vec::new()),
            cvar: Condvar::new(),
        })
    }

    fn events(&self) -> Vec<(String, EngineStatus)> {
        self.events.lock().expect("events lock").clone()
    }

    fn clear(&self) {
        self.events.lock().expect("events lock").clear();
    }

    fn wait_for<F>(&self, timeout: Duration, mut pred: F) -> EngineStatus
    where
        F: FnMut(&EngineStatus) -> bool,
    {
        let deadline = Instant::now() + timeout;
        let mut guard = self.events.lock().expect("events lock");
        loop {
            if let Some((event_name, status)) = guard.iter().rev().find(|(_, s)| pred(s)) {
                assert_eq!(event_name, EVENT_ENGINE_STATUS);
                return status.clone();
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for engine:status event; emitted so far: {:#?}",
                *guard
            );
            let (next_guard, _) = self.cvar.wait_timeout(guard, remaining).expect("cvar wait");
            guard = next_guard;
        }
    }
}

impl EngineStatusEmitter for RecordingEventEmitter {
    fn emit_engine_status(
        &self,
        event: &str,
        status: EngineStatus,
    ) -> Result<(), EngineStatusEmitError> {
        let mut guard = self.events.lock().expect("events lock");
        guard.push((event.to_string(), status));
        self.cvar.notify_all();
        Ok(())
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
        *self.status.lock().expect("other slskd status lock") = status;
    }
}

impl OtherSlskdDetector for FakeOtherSlskdDetector {
    fn detect(&self) -> OtherSlskdStatus {
        self.status.lock().expect("other slskd status lock").clone()
    }
}

struct FakeBinaryLocator;

impl SlskdBinaryLocator for FakeBinaryLocator {
    fn locate(&self) -> Result<SlskdBinary, SlskdLocatorError> {
        Ok(SlskdBinary {
            path: fake_helper_binary_path(),
            source: SlskdBinarySource::EnvOverride,
        })
    }
}

struct StandaloneChildGuard {
    child: Child,
}

impl StandaloneChildGuard {
    fn spawn_idle() -> Self {
        let mut cmd = Command::new(fake_helper_binary_path());
        cmd.env("FAKE_SLSKD_STANDALONE_SLEEP", "1")
            .env("FAKE_SLSKD_SIGTERM_MODE", "exit_1")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        unsafe {
            cmd.pre_exec(|| {
                if libc::setpgid(0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = cmd.spawn().expect("spawn standalone fake helper");
        Self { child }
    }

    fn pid(&self) -> u32 {
        self.child.id()
    }

    fn wait_reaped(&mut self) {
        let _ = self.child.wait();
    }
}

impl Drop for StandaloneChildGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn fast_test_config() -> SupervisorConfig {
    SupervisorConfig {
        startup_poll_interval: Duration::from_millis(25),
        health_poll_interval: Duration::from_millis(50),
        startup_timeout: Duration::from_secs(5),
        stop_grace_period: Duration::from_millis(500),
        backoff_base: Duration::from_millis(25),
        backoff_max: Duration::from_millis(100),
        ..SupervisorConfig::default()
    }
}

fn read_launches(data_dir: &Path) -> Vec<serde_json::Value> {
    let path = data_dir.join("slskd/launches.jsonl");
    let Ok(text) = fs::read_to_string(path) else {
        return Vec::new();
    };
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("parse launch json"))
        .collect()
}

struct WiredAppSession {
    emitter: Arc<RecordingEventEmitter>,
    controller: Arc<SyncEngineController>,
    runtime: Arc<EngineRuntime>,
}

fn build_wired_session(
    data_dir: &Path,
    other_slskd_detector: Arc<FakeOtherSlskdDetector>,
) -> WiredAppSession {
    let app_paths = AppPaths::resolve(
        DefaultAppDirs {
            data_dir: data_dir.join("unused-default-data"),
            cache_dir: data_dir.join("unused-default-cache"),
        },
        Some(&data_dir.to_string_lossy()),
    );
    fs::create_dir_all(&app_paths.data_dir).expect("create data_dir");

    let app_db = Arc::new(
        AppDb::open(
            &app_paths.app_db_path(),
            &[
                soulsync_core::core_migrations(),
                soulsync_sync::sync_migrations(),
            ],
        )
        .expect("open file-backed app db"),
    );
    let settings = SettingsStore::new(app_db);
    let secrets: Arc<dyn SecretStore> = Arc::new(FileSecretStore::new(app_paths.secrets_path()));
    let engine_settings = EngineSettings::new(settings.clone(), Arc::clone(&secrets));
    let emitter = RecordingEventEmitter::new();
    let observer = Arc::new(TauriEngineStatusObserver::with_emitter(Arc::clone(
        &emitter,
    )));
    let status_store = Arc::new(EngineStatusStore::new_disabled(observer));
    let ports = SupervisorPorts {
        other_slskd_detector,
        binary_locator: Arc::new(FakeBinaryLocator),
        server_probe: Arc::new(LoopbackServerProbe::new()),
        process_inspector: Arc::new(SystemProcessInspector),
        clock: Arc::new(SystemClock::new()),
    };
    let supervisor = Arc::new(SlskdSupervisor::with_ports(
        app_paths,
        settings,
        engine_settings.clone(),
        Arc::clone(&status_store),
        ports,
        fast_test_config(),
    ));
    let runtime = Arc::new(EngineRuntime::new().expect("build engine runtime"));
    let controller = Arc::new(SyncEngineController::new(
        engine_settings,
        status_store,
        supervisor,
        Arc::clone(&runtime),
    ));

    WiredAppSession {
        emitter,
        controller,
        runtime,
    }
}

#[test]
fn startup_reaps_stale_pid_while_disabled_and_persists_toggle_across_restart() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data_dir = tmp.path().join("data");

    // Seed a live leftover helper process matching slskd.pid before first launch.
    let mut leftover = StandaloneChildGuard::spawn_idle();
    let leftover_identity = loop {
        if let ProcessInspectResult::Alive(identity) =
            SystemProcessInspector.inspect(leftover.pid())
        {
            break identity;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let slskd_paths = SlskdPaths::new(&data_dir).expect("slskd paths");
    let pid_path = pid_file_path(&slskd_paths);
    write_pid_file(
        &pid_path,
        &SlskdPidRecord::new(
            leftover_identity.pid,
            leftover_identity.start_time_us,
            leftover_identity.executable_path,
        ),
    )
    .expect("write leftover pid file");

    // Launch 1: switch defaults to false, stale pid is reaped, nothing new starts.
    {
        let session = build_wired_session(
            &data_dir,
            FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        );

        assert_eq!(
            session
                .controller
                .engine_settings()
                .expect("default settings"),
            EngineSettingsSnapshot {
                built_in_engine: false
            }
        );
        let startup_status = session.controller.startup().expect("startup when disabled");
        assert_eq!(startup_status, EngineStatus::disabled());
        let reap_deadline = Instant::now() + Duration::from_secs(5);
        while pid_path.exists() {
            assert!(
                Instant::now() < reap_deadline,
                "stale pid file must be removed asynchronously on launch"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        leftover.wait_reaped();
        assert_eq!(
            SystemProcessInspector.inspect(leftover_identity.pid),
            ProcessInspectResult::NotFound
        );
        assert!(read_launches(&data_dir).is_empty());
        assert!(session.emitter.events().is_empty());

        // Turning built-in engine on without credentials refuses with MissingCredentials.
        let missing_creds = session
            .controller
            .set_built_in_engine(true)
            .expect("enable without credentials");
        assert_eq!(
            missing_creds,
            EngineStatus::from_slskd(SlskdHelperState::Refused {
                reason: EngineError::MissingCredentials,
            })
        );

        // Saving Soulseek credentials while enabled restarts supervisor and reaches LoggedIn.
        let secret_password = "file-backed-secret-password-7711";
        session.emitter.clear();
        let after_creds = session
            .controller
            .set_soulseek_credentials("owner_fake_user", secret_password)
            .expect("save credentials while enabled");
        assert!(after_creds.built_in_engine());
        let logged_in = session
            .emitter
            .wait_for(LOGIN_WAIT, |status| status.is_slskd_logged_in());
        assert!(logged_in.listen_port().is_some());
        assert_ne!(
            logged_in.listen_port().map(|p| p.get()),
            Some(50300),
            "override mode must avoid Soulseek listen port 50300"
        );

        let account = session
            .controller
            .soulseek_account_status()
            .expect("account status");
        let account_json = serde_json::to_string(&account).expect("serialize account status");
        assert!(account_json.contains("owner_fake_user"));
        assert!(!account_json.contains(secret_password));
        assert!(!account_json.contains("slskd_api_key"));
        assert_eq!(read_launches(&data_dir).len(), 1);
    }

    // Launch 2: built_in_engine=true persisted in AppDb, so startup launches automatically.
    {
        let session = build_wired_session(
            &data_dir,
            FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        );

        assert_eq!(
            session
                .controller
                .engine_settings()
                .expect("persisted enabled"),
            EngineSettingsSnapshot {
                built_in_engine: true
            }
        );
        let startup_status = session.controller.startup().expect("startup when enabled");
        assert_eq!(
            startup_status,
            EngineStatus::from_slskd(SlskdHelperState::Starting)
        );
        session
            .emitter
            .wait_for(LOGIN_WAIT, |status| status.is_slskd_logged_in());
        assert_eq!(read_launches(&data_dir).len(), 2);

        // Turning built-in engine off stops the helper and emits Disabled.
        let disabled = session
            .controller
            .set_built_in_engine(false)
            .expect("disable built-in engine");
        assert_eq!(disabled, EngineStatus::disabled());
        assert!(!session.controller.supervisor().is_running());
        assert_eq!(
            session
                .emitter
                .events()
                .last()
                .map(|(e, s)| (e.as_str(), s)),
            Some((EVENT_ENGINE_STATUS, &EngineStatus::disabled()))
        );
        let _ = session.runtime.shutdown_timeout(Duration::from_secs(2));
    }

    // Launch 3: built_in_engine=false persisted, so startup launches nothing.
    {
        let session = build_wired_session(
            &data_dir,
            FakeOtherSlskdDetector::new(OtherSlskdStatus::NotRunning),
        );

        assert_eq!(
            session
                .controller
                .engine_settings()
                .expect("persisted disabled"),
            EngineSettingsSnapshot {
                built_in_engine: false
            }
        );
        let startup_status = session.controller.startup().expect("startup when off");
        assert_eq!(startup_status, EngineStatus::disabled());
        let _ = session.runtime.shutdown_timeout(Duration::from_secs(2));
        assert_eq!(read_launches(&data_dir).len(), 2);
    }
}

#[test]
fn other_slskd_refusal_and_credential_update_restarts_live_fake_helper() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data_dir = tmp.path().join("data");

    let other_slskd = FakeOtherSlskdDetector::new(OtherSlskdStatus::Running {
        detail: Some("pid 4242".to_string()),
    });
    let session = build_wired_session(&data_dir, Arc::clone(&other_slskd));

    session
        .controller
        .set_soulseek_credentials("first_user", "first-secret-pass")
        .expect("save initial credentials while disabled");
    assert!(read_launches(&data_dir).is_empty());

    // Enabling while another slskd runs refuses with OtherSlskdRunning and spawns nothing.
    let refused = session
        .controller
        .set_built_in_engine(true)
        .expect("enable returns Refused status");
    assert_eq!(
        refused,
        EngineStatus::from_slskd(SlskdHelperState::Refused {
            reason: EngineError::OtherSlskdRunning {
                detail: Some("pid 4242".to_string()),
            },
        })
    );
    assert!(read_launches(&data_dir).is_empty());
    assert_eq!(
        session.emitter.events(),
        vec![(EVENT_ENGINE_STATUS.to_string(), refused)]
    );

    // The other slskd exits; re-enable -> spawns launch #1 and logs in.
    other_slskd.set(OtherSlskdStatus::NotRunning);
    session.emitter.clear();
    session
        .controller
        .set_built_in_engine(true)
        .expect("start once the other slskd stopped");
    session
        .emitter
        .wait_for(LOGIN_WAIT, |status| status.is_slskd_logged_in());
    let launches_1 = read_launches(&data_dir);
    assert_eq!(launches_1.len(), 1);
    let first_pid = launches_1[0]["pid"].as_u64().expect("first pid") as u32;

    // Updating Soulseek credentials while enabled restarts the helper cleanly (launch #2).
    session.emitter.clear();
    session
        .controller
        .set_soulseek_credentials("second_user", "second-secret-pass-5522")
        .expect("update credentials triggers restart");
    session
        .emitter
        .wait_for(LOGIN_WAIT, |status| status.is_slskd_logged_in());
    assert_eq!(
        SystemProcessInspector.inspect(first_pid),
        ProcessInspectResult::NotFound,
        "previous fake helper must exit cleanly on credential-change restart"
    );
    let launches_2 = read_launches(&data_dir);
    assert_eq!(launches_2.len(), 2);
    assert!(
        !launches_2[1]["yaml"]
            .as_str()
            .expect("yaml")
            .contains("second-secret-pass-5522"),
        "slskd.yml must contain zero secrets"
    );

    // Turning off stops the second helper cleanly.
    let disabled = session
        .controller
        .set_built_in_engine(false)
        .expect("disable built-in engine");
    assert_eq!(disabled, EngineStatus::disabled());
    let second_pid = launches_2[1]["pid"].as_u64().expect("second pid") as u32;
    assert_eq!(
        SystemProcessInspector.inspect(second_pid),
        ProcessInspectResult::NotFound
    );
}
