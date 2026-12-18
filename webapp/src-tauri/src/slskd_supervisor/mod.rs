//! Deep supervision module for the bundled `slskd` helper (`slskd 0.26.2`).
//!
//! Coordinates preflight mutual exclusion (stale pid-file reaping and other-`slskd` detection),
//! secret-free mode-0600 `slskd.yml` generation before every launch,
//! process-group spawning, typed `/api/v0/application` (`server` and `connectionWatchdog`) polling, bounded exponential-backoff restarts,
//! graceful `SIGTERM`-to-`SIGKILL` shutdown, and a cancellation signal for Phase 3 HTTP callers.

mod clock;
mod detectors;
mod lifecycle;
mod pid_file;
mod process;
mod server_probe;

use std::error::Error;
use std::fmt;
use std::io;
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::process::Child;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use soulsync_core::app_paths::AppPaths;
use soulsync_core::settings::SettingsStore;
use soulsync_sync::settings::{EngineSettings, EngineSettingsError, SlskdApiKey};
use soulsync_sync::status::{
    EngineError, EngineStatus, EngineStatusError, EngineStatusStore, SlskdHelperState,
};
use tokio::sync::watch;

use crate::slskd_helper::{
    write_slskd_config, SlskdPathError, SlskdPaths, SlskdPorts, SlskdSpawnEnv, SlskdWebPort,
    SoulseekListenPort,
};

pub use clock::{SleepInterrupt, SleepKind, SleepOutcome, SupervisorClock, SystemClock};
pub use detectors::{
    parse_pgrep_pids, DefaultSlskdBinaryLocator, OtherSlskdDetector, OtherSlskdStatus,
    SlskdBinaryLocator, SystemOtherSlskdDetector,
};
pub use pid_file::{
    pid_file_path, read_pid_file, remove_pid_file, write_pid_file, PidFileError, SlskdPidRecord,
    PID_FILE_VERSION, SLSKD_PID_FILENAME,
};
pub use process::{
    identity_matches_pid_record, ProcessControlError, ProcessIdentity, ProcessInspectResult,
    ProcessInspector, ProcessSignal, SystemProcessInspector,
};
pub use server_probe::{
    LoopbackServerProbe, ServerProbeError, SlskdApplicationState, SlskdConnectionWatchdogState,
    SlskdServerProbe, SlskdServerState,
};

use lifecycle::{transition, LifecycleDirective, LifecycleEvent, LifecycleState};
use process::spawn_in_process_group;

/// Production default grace period between `SIGTERM` and `SIGKILL` (10 seconds).
pub const DEFAULT_STOP_GRACE_PERIOD: Duration = Duration::from_secs(10);

const STOP_WAIT_POLL_INTERVAL: Duration = Duration::from_millis(15);
const POST_SIGKILL_WAIT_LIMIT: Duration = Duration::from_secs(2);
const PROCESS_POLL_SLICE: Duration = Duration::from_millis(250);

/// Timing and retry policy for [`SlskdSupervisor`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupervisorConfig {
    /// Poll interval while waiting for `/api/v0/application` to report `LoggedIn` or confirming a
    /// stopped connection watchdog.
    pub startup_poll_interval: Duration,
    /// Poll interval for `/api/v0/application` health checks while `LoggedIn` or waiting for
    /// slskd's connection watchdog to reconnect.
    pub health_poll_interval: Duration,
    /// Wait for `/api/v0/application` to start responding after the first spawn before treating
    /// the helper as hung. Each later attempt after a failed start waits twice as long as the one
    /// before, up to four times this value.
    pub startup_timeout: Duration,
    /// Grace period between `SIGTERM` and `SIGKILL` during stop and leftover reaping.
    pub stop_grace_period: Duration,
    /// Initial exponential backoff delay after the first unexpected exit.
    pub backoff_base: Duration,
    /// Maximum exponential backoff delay cap.
    pub backoff_max: Duration,
    /// Consecutive polls of `Disconnected` with `isTransitioning: false` AND a stopped
    /// `connectionWatchdog` (`isEnabled: false && isAttemptingConnection: false`) required before
    /// declaring slskd's final non-retrying disconnect. Guards the microsecond window between
    /// `Client_StateChanged(Disconnected)` and `Client_Disconnected -> ConnectionWatchdog.Start()`.
    pub final_disconnect_confirm_polls: NonZeroU32,
    /// Maximum consecutive startup failures without reaching `LoggedIn` before entering `Failed`.
    /// `None` keeps retrying indefinitely at `backoff_max`.
    pub max_consecutive_start_failures: Option<u32>,
}

impl Default for SupervisorConfig {
    fn default() -> Self {
        Self {
            startup_poll_interval: Duration::from_millis(250),
            health_poll_interval: Duration::from_secs(2),
            startup_timeout: Duration::from_secs(30),
            stop_grace_period: DEFAULT_STOP_GRACE_PERIOD,
            backoff_base: Duration::from_secs(1),
            backoff_max: Duration::from_secs(30),
            final_disconnect_confirm_polls: NonZeroU32::new(2).unwrap_or(NonZeroU32::MIN),
            max_consecutive_start_failures: Some(5),
        }
    }
}

/// Injectable external ports used by [`SlskdSupervisor`].
#[derive(Clone)]
pub struct SupervisorPorts {
    pub other_slskd_detector: Arc<dyn OtherSlskdDetector>,
    pub binary_locator: Arc<dyn SlskdBinaryLocator>,
    pub server_probe: Arc<dyn SlskdServerProbe>,
    pub process_inspector: Arc<dyn ProcessInspector>,
    pub clock: Arc<dyn SupervisorClock>,
}

impl SupervisorPorts {
    /// Assemble the production adapters for the desktop shell.
    pub fn production() -> Self {
        Self {
            other_slskd_detector: Arc::new(SystemOtherSlskdDetector),
            binary_locator: Arc::new(DefaultSlskdBinaryLocator),
            server_probe: Arc::new(LoopbackServerProbe::new()),
            process_inspector: Arc::new(SystemProcessInspector),
            clock: Arc::new(SystemClock::new()),
        }
    }
}

/// Cancellation signal fired as soon as the supervisor stops, restarts, or loses the active
/// `slskd` helper so Phase 3 in-flight HTTP calls abort cleanly.
#[derive(Clone)]
pub struct ShutdownSignal {
    cancelled: Arc<AtomicBool>,
    rx: watch::Receiver<bool>,
}

impl ShutdownSignal {
    /// Return `true` once shutdown has been triggered.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    /// Wait asynchronously until shutdown is triggered.
    pub async fn cancelled(&self) {
        if self.is_cancelled() {
            return;
        }
        let mut rx = self.rx.clone();
        let _ = rx.wait_for(|&is_done| is_done).await;
    }
}

impl fmt::Debug for ShutdownSignal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShutdownSignal")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

struct ShutdownTrigger {
    cancelled: Arc<AtomicBool>,
    tx: watch::Sender<bool>,
}

impl ShutdownTrigger {
    fn new() -> (Self, ShutdownSignal) {
        let cancelled = Arc::new(AtomicBool::new(false));
        let (tx, rx) = watch::channel(false);
        (
            Self {
                cancelled: Arc::clone(&cancelled),
                tx,
            },
            ShutdownSignal { cancelled, rx },
        )
    }

    fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
        let _ = self.tx.send(true);
    }

    fn signal(&self) -> ShutdownSignal {
        ShutdownSignal {
            cancelled: Arc::clone(&self.cancelled),
            rx: self.tx.subscribe(),
        }
    }
}

/// Active loopback connection handle for the currently supervised `slskd` helper instance.
///
/// Redacts `api_key` in [`fmt::Debug`] and intentionally omits `Display`, `Serialize`, and
/// `Deserialize`.
#[derive(Clone)]
pub struct ActiveSlskdEndpoint {
    base_url: String,
    web_port: SlskdWebPort,
    listen_port: SoulseekListenPort,
    api_key: SlskdApiKey,
    cancellation: ShutdownSignal,
}

impl ActiveSlskdEndpoint {
    /// Loopback HTTP base URL (`http://127.0.0.1:<web_port>`).
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Validated loopback HTTP port (`web.port`).
    pub const fn web_port(&self) -> SlskdWebPort {
        self.web_port
    }

    /// Validated Soulseek peer listen port (`soulseek.listen_port`).
    pub const fn listen_port(&self) -> SoulseekListenPort {
        self.listen_port
    }

    /// Generated `X-API-Key` handle (redacted in `Debug`).
    pub fn api_key(&self) -> &SlskdApiKey {
        &self.api_key
    }

    /// Cancellation signal triggered when this helper stops, restarts, or exits unexpectedly.
    pub fn cancellation(&self) -> ShutdownSignal {
        self.cancellation.clone()
    }
}

impl fmt::Debug for ActiveSlskdEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActiveSlskdEndpoint")
            .field("base_url", &self.base_url)
            .field("web_port", &self.web_port)
            .field("listen_port", &self.listen_port)
            .field("api_key", &self.api_key)
            .field("cancellation", &self.cancellation)
            .finish()
    }
}

/// Result of [`SlskdSupervisor::stop`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopOutcome {
    /// The helper exited within the grace period after `SIGTERM` (including slskd's exit status `1`).
    StoppedCleanly,
    /// The helper ignored `SIGTERM` past the grace period and was terminated with `SIGKILL`.
    KilledAfterGrace,
    /// No helper was running when `stop` was called.
    AlreadyStopped,
}

/// Result of [`SlskdSupervisor::reap_stale_helper`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReapOutcome {
    /// No `slskd.pid` file was present.
    NoPidFile,
    /// `slskd.pid` existed but was corrupt or invalid and was removed without signalling anything.
    RemovedCorruptPidFile,
    /// `slskd.pid` referenced a PID that was no longer running; the stale pid file was removed.
    RemovedStalePidFile { pid: u32 },
    /// `slskd.pid` referenced a live process whose start time, path, or owner did not match
    /// (recycled PID); no signal was sent and the stale pid file was removed.
    SkippedMismatchedProcess { pid: u32 },
    /// This supervisor currently owns a live helper; reaping was skipped to avoid self-reaping.
    SkippedActiveChild,
    /// A leftover process matching PID, start time, and executable path was stopped and cleaned up.
    Reaped { pid: u32, forced_kill: bool },
}

/// Typed errors returned by [`SlskdSupervisor`] operations.
///
/// Never emits any secret value in `Display` or `Debug`.
#[derive(Debug)]
pub enum SlskdSupervisorError {
    /// The resolved data folder path is invalid for slskd.
    InvalidDataFolder(SlskdPathError),
    /// Updating or reading [`EngineStatusStore`] failed.
    StatusStore(EngineStatusError),
    /// Reading or removing `slskd.pid` failed.
    PidFile(PidFileError),
    /// Inspecting a PID from `slskd.pid` failed unexpectedly; refused to signal blindly.
    ProcessInspect { pid: u32, detail: String },
    /// Signalling or terminating a verified leftover helper process failed.
    ProcessControl(ProcessControlError),
    /// A verified leftover helper process was still alive after `SIGKILL`.
    ReapIncomplete { pid: u32 },
    /// Spawning the background supervision thread failed.
    ThreadSpawn(io::Error),
    /// An internal supervisor mutex was poisoned by a panic on another thread.
    LockPoisoned,
}

impl From<SlskdPathError> for SlskdSupervisorError {
    fn from(source: SlskdPathError) -> Self {
        Self::InvalidDataFolder(source)
    }
}

impl From<EngineStatusError> for SlskdSupervisorError {
    fn from(source: EngineStatusError) -> Self {
        Self::StatusStore(source)
    }
}

impl From<PidFileError> for SlskdSupervisorError {
    fn from(source: PidFileError) -> Self {
        Self::PidFile(source)
    }
}

impl From<ProcessControlError> for SlskdSupervisorError {
    fn from(source: ProcessControlError) -> Self {
        Self::ProcessControl(source)
    }
}

impl fmt::Display for SlskdSupervisorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidDataFolder(source) => {
                write!(f, "invalid data folder for slskd supervisor: {source}")
            }
            Self::StatusStore(source) => write!(f, "engine status store error: {source}"),
            Self::PidFile(source) => write!(f, "{source}"),
            Self::ProcessInspect { pid, detail } => {
                write!(f, "failed to verify leftover process {pid}: {detail}")
            }
            Self::ProcessControl(source) => write!(f, "{source}"),
            Self::ReapIncomplete { pid } => {
                write!(
                    f,
                    "leftover slskd helper pid {pid} remained alive after SIGKILL"
                )
            }
            Self::ThreadSpawn(source) => {
                write!(f, "failed to spawn slskd supervisor thread: {source}")
            }
            Self::LockPoisoned => write!(f, "slskd supervisor internal lock poisoned"),
        }
    }
}

impl Error for SlskdSupervisorError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::InvalidDataFolder(source) => Some(source),
            Self::StatusStore(source) => Some(source),
            Self::PidFile(source) => Some(source),
            Self::ProcessControl(source) => Some(source),
            Self::ThreadSpawn(source) => Some(source),
            Self::ProcessInspect { .. } | Self::ReapIncomplete { .. } | Self::LockPoisoned => None,
        }
    }
}

struct ActiveWorker {
    interrupt: Arc<SleepInterrupt>,
    join: JoinHandle<StopOutcome>,
}

struct RuntimeShared {
    running: AtomicBool,
    endpoint: Mutex<Option<ActiveSlskdEndpoint>>,
    current_trigger: Mutex<ShutdownTrigger>,
}

impl RuntimeShared {
    fn new() -> Self {
        let (trigger, _signal) = ShutdownTrigger::new();
        Self {
            running: AtomicBool::new(false),
            endpoint: Mutex::new(None),
            current_trigger: Mutex::new(trigger),
        }
    }

    fn set_endpoint(&self, endpoint: Option<ActiveSlskdEndpoint>) {
        if let Ok(mut guard) = self.endpoint.lock() {
            *guard = endpoint;
        }
    }

    fn clear_and_cancel(&self) {
        self.set_endpoint(None);
        if let Ok(guard) = self.current_trigger.lock() {
            guard.cancel();
        }
    }

    fn rotate_trigger(&self) -> ShutdownSignal {
        let (trigger, signal) = ShutdownTrigger::new();
        if let Ok(mut guard) = self.current_trigger.lock() {
            guard.cancel();
            *guard = trigger;
        }
        signal
    }

    fn current_signal(&self) -> ShutdownSignal {
        match self.current_trigger.lock() {
            Ok(guard) => guard.signal(),
            Err(_) => {
                let (trigger, signal) = ShutdownTrigger::new();
                trigger.cancel();
                signal
            }
        }
    }
}

struct SupervisorContext {
    app_paths: AppPaths,
    settings: SettingsStore,
    engine_settings: EngineSettings,
    status_store: Arc<EngineStatusStore>,
    ports: SupervisorPorts,
    config: SupervisorConfig,
    shared: Arc<RuntimeShared>,
    downloads_dir: Mutex<DownloadsDirRead>,
}

/// The `engine.download_dir` setting as [`SlskdSupervisor::start`] last read it. Crash restarts
/// and [`SlskdSupervisor::restart`] reuse it, so slskd keeps downloading into the folder the
/// running engine services watch until the next engine start.
#[derive(Debug, Clone)]
enum DownloadsDirRead {
    NotRead,
    Read(Option<PathBuf>),
}

/// Deep supervisor owning the lifecycle of SoulSync's bundled `slskd` helper.
///
/// Serializes `start`, `stop`, `restart`, and `reap_stale_helper`, exposes lock-free
/// [`Self::is_running`], [`Self::active_endpoint`], and [`Self::cancellation_signal`], and stops
/// any active helper automatically on [`Drop`].
pub struct SlskdSupervisor {
    ctx: Arc<SupervisorContext>,
    worker: Mutex<Option<ActiveWorker>>,
}

impl fmt::Debug for SlskdSupervisor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SlskdSupervisor")
            .field("data_dir", &self.ctx.app_paths.data_dir)
            .field("is_overridden", &self.ctx.app_paths.is_overridden)
            .field("running", &self.is_running())
            .field("endpoint", &self.active_endpoint())
            .finish()
    }
}

impl SlskdSupervisor {
    /// Construct a production [`SlskdSupervisor`] with real OS, HTTP, and clock adapters.
    pub fn new(
        app_paths: AppPaths,
        settings: SettingsStore,
        engine_settings: EngineSettings,
        status_store: Arc<EngineStatusStore>,
    ) -> Self {
        Self::with_ports(
            app_paths,
            settings,
            engine_settings,
            status_store,
            SupervisorPorts::production(),
            SupervisorConfig::default(),
        )
    }

    /// Construct a [`SlskdSupervisor`] with injected ports and timing configuration for testing.
    pub fn with_ports(
        app_paths: AppPaths,
        settings: SettingsStore,
        engine_settings: EngineSettings,
        status_store: Arc<EngineStatusStore>,
        ports: SupervisorPorts,
        config: SupervisorConfig,
    ) -> Self {
        Self {
            ctx: Arc::new(SupervisorContext {
                app_paths,
                settings,
                engine_settings,
                status_store,
                ports,
                config,
                shared: Arc::new(RuntimeShared::new()),
                downloads_dir: Mutex::new(DownloadsDirRead::NotRead),
            }),
            worker: Mutex::new(None),
        }
    }

    /// Return `true` while the supervisor actively owns a starting, connecting, logged-in, or
    /// restarting helper loop.
    pub fn is_running(&self) -> bool {
        self.ctx.shared.running.load(Ordering::SeqCst)
    }

    /// Return the active loopback endpoint and API key handle for Phase 3 callers while a helper
    /// child is running, or `None` when stopped, refused, failed, or waiting in backoff.
    pub fn active_endpoint(&self) -> Option<ActiveSlskdEndpoint> {
        self.ctx.shared.endpoint.lock().ok().and_then(|g| g.clone())
    }

    /// Return a cancellation signal that fires when the current helper stops, restarts, or exits.
    pub fn cancellation_signal(&self) -> ShutdownSignal {
        self.ctx.shared.current_signal()
    }

    /// Reap any leftover `slskd` process recorded in `<data folder>/slskd/slskd.pid` whose PID,
    /// start time, and executable path all match, and clean up stale or corrupt pid files.
    ///
    /// Safe to call unconditionally during app startup even when the built-in engine is disabled.
    pub fn reap_stale_helper(&self) -> Result<ReapOutcome, SlskdSupervisorError> {
        let mut worker_guard = self
            .worker
            .lock()
            .map_err(|_| SlskdSupervisorError::LockPoisoned)?;
        reclaim_finished_worker(&mut worker_guard, &self.ctx.shared);
        if worker_guard.is_some() {
            return Ok(ReapOutcome::SkippedActiveChild);
        }
        reap_stale_pid_file(&self.ctx)
    }

    /// Start the supervised `slskd` helper. Idempotent when already running.
    ///
    /// Runs stale-pid reaping, the other-slskd check, credential loading, binary location,
    /// mode-0600 `slskd.yml` generation, and child spawning synchronously so immediate refusals
    /// are reflected in the returned [`EngineStatus`]. Ongoing `/api/v0/application` (`server` and
    /// `connectionWatchdog`) polling and crash restarts run on a dedicated background supervision
    /// thread.
    ///
    /// Reads the `engine.download_dir` setting for `directories.downloads` here, once per start.
    pub fn start(&self) -> Result<EngineStatus, SlskdSupervisorError> {
        self.launch(true)
    }

    fn launch(&self, read_downloads_dir: bool) -> Result<EngineStatus, SlskdSupervisorError> {
        let mut worker_guard = self
            .worker
            .lock()
            .map_err(|_| SlskdSupervisorError::LockPoisoned)?;
        reclaim_finished_worker(&mut worker_guard, &self.ctx.shared);
        if worker_guard.is_some() {
            return Ok(self.ctx.status_store.snapshot()?);
        }
        if let Err(reason) = self.ctx.load_downloads_dir(read_downloads_dir) {
            return Ok(self
                .ctx
                .status_store
                .set_slskd_state(SlskdHelperState::Failed { reason })?);
        }

        // Mark running before preflight/spawn so `is_running` covers the spawn window; reset
        // automatically on any non-running return.
        self.ctx.shared.running.store(true, Ordering::SeqCst);

        let spawned = match prepare_and_spawn(&self.ctx) {
            LaunchAttempt::Spawned(spawned) => spawned,
            LaunchAttempt::Refused(reason) => {
                self.ctx.shared.running.store(false, Ordering::SeqCst);
                self.ctx.shared.clear_and_cancel();
                return Ok(self
                    .ctx
                    .status_store
                    .set_slskd_state(SlskdHelperState::Refused { reason })?);
            }
            LaunchAttempt::Failed(reason) => {
                self.ctx.shared.running.store(false, Ordering::SeqCst);
                self.ctx.shared.clear_and_cancel();
                return Ok(self
                    .ctx
                    .status_store
                    .set_slskd_state(SlskdHelperState::Failed { reason })?);
            }
            LaunchAttempt::SupervisorError(err) => {
                self.ctx.shared.running.store(false, Ordering::SeqCst);
                self.ctx.shared.clear_and_cancel();
                return Err(err);
            }
        };

        let status = match self
            .ctx
            .status_store
            .set_slskd_state(SlskdHelperState::Starting)
        {
            Ok(status) => status,
            Err(err) => {
                self.ctx.shared.running.store(false, Ordering::SeqCst);
                self.ctx.shared.clear_and_cancel();
                let mut child = spawned.child;
                let _ = stop_child_gracefully(
                    &mut child,
                    &self.ctx.ports,
                    self.ctx.config.stop_grace_period,
                );
                let _ = remove_pid_file(&spawned.pid_path);
                return Err(err.into());
            }
        };

        let interrupt = Arc::new(SleepInterrupt::new());

        let initial_slot = Arc::new(Mutex::new(Some(spawned)));
        let worker_initial = Arc::clone(&initial_slot);
        let worker_ctx = Arc::clone(&self.ctx);
        let worker_interrupt = Arc::clone(&interrupt);
        let join = match thread::Builder::new()
            .name("soulsync-slskd-supervisor".to_string())
            .spawn(move || {
                let Some(initial) = worker_initial.lock().ok().and_then(|mut g| g.take()) else {
                    worker_ctx.shared.clear_and_cancel();
                    worker_ctx.shared.running.store(false, Ordering::SeqCst);
                    return StopOutcome::AlreadyStopped;
                };
                supervision_loop(worker_ctx, initial, worker_interrupt)
            }) {
            Ok(handle) => handle,
            Err(err) => {
                self.ctx.shared.running.store(false, Ordering::SeqCst);
                self.ctx.shared.clear_and_cancel();
                if let Some(mut unhanded) = initial_slot.lock().ok().and_then(|mut g| g.take()) {
                    let _ = stop_child_gracefully(
                        &mut unhanded.child,
                        &self.ctx.ports,
                        self.ctx.config.stop_grace_period,
                    );
                    let _ = remove_pid_file(&unhanded.pid_path);
                }
                let _ = self
                    .ctx
                    .status_store
                    .set_slskd_state(SlskdHelperState::Failed {
                        reason: EngineError::SlskdUnavailable {
                            detail: format!("failed to spawn supervisor thread: {err}"),
                        },
                    });
                return Err(SlskdSupervisorError::ThreadSpawn(err));
            }
        };

        *worker_guard = Some(ActiveWorker { interrupt, join });
        Ok(status)
    }

    /// Stop the supervised `slskd` helper cleanly and idempotently.
    ///
    /// Cancels the active shutdown signal immediately, sends `SIGTERM` to the helper's process
    /// group, waits up to `stop_grace_period` (counting exit status `1` after our `SIGTERM` as a
    /// clean stop), falls back to `SIGKILL` if needed, removes `slskd.pid`, and updates
    /// [`EngineStatusStore`] to `Stopped` (preserving `Disabled` if the engine is disabled).
    pub fn stop(&self) -> Result<StopOutcome, SlskdSupervisorError> {
        let mut worker_guard = self
            .worker
            .lock()
            .map_err(|_| SlskdSupervisorError::LockPoisoned)?;

        // Always cancel in-flight calls and clear the active endpoint before signalling the child.
        self.ctx.shared.clear_and_cancel();

        let outcome = if let Some(worker) = worker_guard.take() {
            worker.interrupt.interrupt();
            match worker.join.join() {
                Ok(outcome) => outcome,
                Err(_) => {
                    tracing::error!("slskd supervisor worker thread panicked during shutdown");
                    StopOutcome::StoppedCleanly
                }
            }
        } else {
            StopOutcome::AlreadyStopped
        };

        self.ctx.shared.running.store(false, Ordering::SeqCst);
        self.ctx.shared.clear_and_cancel();

        if let Ok(paths) = SlskdPaths::from_app_paths(&self.ctx.app_paths) {
            let _ = remove_pid_file(&pid_file_path(&paths));
        }

        // Preserve Disabled when stop() is called while the built-in engine is turned off (e.g.
        // during quit); otherwise settle in Stopped.
        let current = self.ctx.status_store.snapshot()?;
        if current.built_in_engine() {
            let _ = self
                .ctx
                .status_store
                .set_slskd_state(SlskdHelperState::Stopped)?;
        }

        Ok(outcome)
    }

    /// Stop any running helper and start fresh with current credentials and roots. The downloads
    /// folder stays the one the last [`Self::start`] read.
    pub fn restart(&self) -> Result<EngineStatus, SlskdSupervisorError> {
        self.stop()?;
        self.launch(false)
    }
}

impl Drop for SlskdSupervisor {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

fn reclaim_finished_worker(slot: &mut Option<ActiveWorker>, shared: &RuntimeShared) {
    if slot.is_some() && !shared.running.load(Ordering::SeqCst) {
        if let Some(worker) = slot.take() {
            let _ = worker.join.join();
        }
    }
}

struct SpawnedHelper {
    child: Child,
    ports: SlskdPorts,
    api_key: SlskdApiKey,
    pid_path: std::path::PathBuf,
    started_at: Duration,
}

enum LaunchAttempt {
    Spawned(SpawnedHelper),
    Refused(EngineError),
    Failed(EngineError),
    SupervisorError(SlskdSupervisorError),
}

impl SupervisorContext {
    /// Read `engine.download_dir` when `refresh` is set or nothing was read yet.
    fn load_downloads_dir(&self, refresh: bool) -> Result<(), EngineError> {
        let mut read = self
            .downloads_dir
            .lock()
            .map_err(|_| EngineError::SlskdUnavailable {
                detail: "slskd downloads folder lock poisoned".to_string(),
            })?;
        if refresh || matches!(*read, DownloadsDirRead::NotRead) {
            let dir = self.engine_settings.download_dir().map_err(|err| {
                EngineError::SlskdUnavailable {
                    detail: format!("failed to read the downloads folder setting: {err}"),
                }
            })?;
            *read = DownloadsDirRead::Read(dir);
        }
        Ok(())
    }

    /// The folder for `directories.downloads`. `None` is `<data folder>/slskd/downloads`.
    fn launch_downloads_dir(&self) -> Result<Option<PathBuf>, EngineError> {
        match &*self
            .downloads_dir
            .lock()
            .map_err(|_| EngineError::SlskdUnavailable {
                detail: "slskd downloads folder lock poisoned".to_string(),
            })? {
            DownloadsDirRead::Read(dir) => Ok(dir.clone()),
            DownloadsDirRead::NotRead => Err(EngineError::SlskdUnavailable {
                detail: "the downloads folder setting was not read before launch".to_string(),
            }),
        }
    }
}

fn prepare_and_spawn(ctx: &SupervisorContext) -> LaunchAttempt {
    let paths = match SlskdPaths::from_app_paths(&ctx.app_paths) {
        Ok(paths) => paths,
        Err(err) => {
            return LaunchAttempt::SupervisorError(SlskdSupervisorError::InvalidDataFolder(err))
        }
    };

    // 1. Reap any verified leftover process from a prior force-quit before checking for other slskd.
    if let Err(err) = reap_stale_pid_file(ctx) {
        return LaunchAttempt::Failed(EngineError::SlskdUnavailable {
            detail: err.to_string(),
        });
    }

    // 2. Refuse if any other native slskd process runs on this Mac (or check fails closed).
    match ctx.ports.other_slskd_detector.detect() {
        OtherSlskdStatus::NotRunning => {}
        OtherSlskdStatus::Running { detail } => {
            tracing::warn!("refusing to start slskd helper: another slskd process is running");
            return LaunchAttempt::Refused(EngineError::OtherSlskdRunning { detail });
        }
        OtherSlskdStatus::CheckFailed { detail } => {
            tracing::warn!("refusing to start slskd helper (fail closed): {detail}");
            return LaunchAttempt::Refused(EngineError::OtherSlskdRunning {
                detail: Some(format!(
                    "could not verify no other slskd process is running ({detail})"
                )),
            });
        }
    }

    // 3. Load Soulseek credentials and generated API key (never logging secret values).
    let credentials = match ctx.engine_settings.slskd_launch_credentials() {
        Ok(creds) => creds,
        Err(EngineSettingsError::MissingSoulseekCredentials) => {
            return LaunchAttempt::Refused(EngineError::MissingCredentials);
        }
        Err(err) => {
            return LaunchAttempt::Failed(EngineError::SlskdUnavailable {
                detail: format!("failed to load slskd credentials: {err}"),
            });
        }
    };

    // 4. Locate executable slskd helper binary.
    let binary = match ctx.ports.binary_locator.locate() {
        Ok(binary) => binary,
        Err(err) => {
            return LaunchAttempt::Refused(EngineError::HelperBinaryMissing {
                detail: err.to_string(),
            });
        }
    };

    // 5. Read library roots, allocate ports, write mode-0600 secret-free slskd.yml, and build env.
    let library_roots = match ctx.settings.library_roots() {
        Ok(roots) => roots,
        Err(err) => {
            return LaunchAttempt::Failed(EngineError::SlskdUnavailable {
                detail: format!("failed to load library roots: {err}"),
            });
        }
    };
    let ports = match SlskdPorts::choose(ctx.app_paths.is_overridden) {
        Ok(ports) => ports,
        Err(err) => {
            return LaunchAttempt::Failed(EngineError::SlskdUnavailable {
                detail: format!("failed to allocate slskd ports: {err}"),
            });
        }
    };
    let downloads_dir = match ctx.launch_downloads_dir() {
        Ok(dir) => dir,
        Err(reason) => return LaunchAttempt::Failed(reason),
    };
    if let Err(err) = write_slskd_config(
        &ctx.app_paths,
        &library_roots,
        downloads_dir.as_deref(),
        ports,
    ) {
        return LaunchAttempt::Failed(EngineError::SlskdUnavailable {
            detail: format!("failed to write slskd.yml: {err}"),
        });
    }
    let spawn_env = match SlskdSpawnEnv::build(&ctx.app_paths, &credentials) {
        Ok(env) => env,
        Err(err) => {
            return LaunchAttempt::Failed(EngineError::SlskdUnavailable {
                detail: format!("failed to build slskd spawn environment: {err}"),
            });
        }
    };

    // 6. Spawn in its own process group (`setpgid(0, 0)`) and record verified OS identity in pid file.
    let mut child = match spawn_in_process_group(&binary.path, &spawn_env) {
        Ok(child) => child,
        Err(err) => {
            return LaunchAttempt::Failed(EngineError::SlskdUnavailable {
                detail: format!(
                    "failed to spawn slskd helper at {}: {err}",
                    binary.path.display()
                ),
            });
        }
    };

    let pid = child.id();
    let pid_path = pid_file_path(&paths);
    match ctx.ports.process_inspector.inspect(pid) {
        ProcessInspectResult::Alive(identity) => {
            let record = SlskdPidRecord::new(
                identity.pid,
                identity.start_time_us,
                identity.executable_path,
            );
            if let Err(err) = write_pid_file(&pid_path, &record) {
                tracing::warn!(
                    "failed to write slskd pid file at {}: {err}; stopping newly spawned helper pid {pid}",
                    pid_path.display()
                );
                let _ = stop_child_gracefully(&mut child, &ctx.ports, ctx.config.stop_grace_period);
                let _ = remove_pid_file(&pid_path);
                return LaunchAttempt::Failed(EngineError::SlskdUnavailable {
                    detail: format!(
                        "failed to write slskd pid file at {}: {err}",
                        pid_path.display()
                    ),
                });
            }
        }
        ProcessInspectResult::NotFound => {
            // Child exited before inspection completed; supervision loop's first `try_wait` will
            // handle the unexpected exit cleanly without leaving a stale pid file.
        }
        ProcessInspectResult::PermissionDenied => {
            tracing::warn!(
                "could not inspect newly spawned slskd helper pid {pid} for pid file (permission denied); stopping helper"
            );
            let _ = stop_child_gracefully(&mut child, &ctx.ports, ctx.config.stop_grace_period);
            let _ = remove_pid_file(&pid_path);
            return LaunchAttempt::Failed(EngineError::SlskdUnavailable {
                detail: format!(
                    "could not inspect newly spawned slskd helper pid {pid} for pid file: permission denied"
                ),
            });
        }
        ProcessInspectResult::Error(detail) => {
            tracing::warn!(
                "could not inspect newly spawned slskd helper pid {pid} for pid file ({detail}); stopping helper"
            );
            let _ = stop_child_gracefully(&mut child, &ctx.ports, ctx.config.stop_grace_period);
            let _ = remove_pid_file(&pid_path);
            return LaunchAttempt::Failed(EngineError::SlskdUnavailable {
                detail: format!(
                    "could not inspect newly spawned slskd helper pid {pid} for pid file: {detail}"
                ),
            });
        }
    }

    let api_key = credentials.api_key().clone();
    let cancellation = ctx.shared.rotate_trigger();
    ctx.shared.set_endpoint(Some(ActiveSlskdEndpoint {
        base_url: ports.loopback_base_url(),
        web_port: ports.web_port(),
        listen_port: ports.listen_port(),
        api_key: api_key.clone(),
        cancellation,
    }));

    LaunchAttempt::Spawned(SpawnedHelper {
        child,
        ports,
        api_key,
        pid_path,
        started_at: ctx.ports.clock.now(),
    })
}

fn reap_stale_pid_file(ctx: &SupervisorContext) -> Result<ReapOutcome, SlskdSupervisorError> {
    let paths = SlskdPaths::from_app_paths(&ctx.app_paths)?;
    let pid_path = pid_file_path(&paths);

    let record = match read_pid_file(&pid_path) {
        Ok(Some(record)) => record,
        Ok(None) => return Ok(ReapOutcome::NoPidFile),
        Err(
            PidFileError::Format { .. }
            | PidFileError::UnsupportedVersion { .. }
            | PidFileError::InvalidRecord { .. },
        ) => {
            tracing::warn!(
                "removing corrupt slskd pid file at {} without signalling any process",
                pid_path.display()
            );
            remove_pid_file(&pid_path)?;
            return Ok(ReapOutcome::RemovedCorruptPidFile);
        }
        Err(err) => return Err(SlskdSupervisorError::PidFile(err)),
    };

    if record.pid == std::process::id() {
        remove_pid_file(&pid_path)?;
        return Ok(ReapOutcome::SkippedMismatchedProcess { pid: record.pid });
    }

    match ctx.ports.process_inspector.inspect(record.pid) {
        ProcessInspectResult::NotFound => {
            remove_pid_file(&pid_path)?;
            Ok(ReapOutcome::RemovedStalePidFile { pid: record.pid })
        }
        ProcessInspectResult::PermissionDenied => {
            remove_pid_file(&pid_path)?;
            Ok(ReapOutcome::SkippedMismatchedProcess { pid: record.pid })
        }
        ProcessInspectResult::Error(detail) => Err(SlskdSupervisorError::ProcessInspect {
            pid: record.pid,
            detail,
        }),
        ProcessInspectResult::Alive(live) => {
            if !identity_matches_pid_record(&live, &record) {
                tracing::info!(
                    "skipping pid {} in {}: live process identity does not match (recycled PID)",
                    record.pid,
                    pid_path.display()
                );
                remove_pid_file(&pid_path)?;
                return Ok(ReapOutcome::SkippedMismatchedProcess { pid: record.pid });
            }

            tracing::info!(
                "reaping leftover slskd helper pid {} recorded in {}",
                record.pid,
                pid_path.display()
            );
            let forced_kill =
                reap_verified_process(&record, &ctx.ports, ctx.config.stop_grace_period)?;
            remove_pid_file(&pid_path)?;
            Ok(ReapOutcome::Reaped {
                pid: record.pid,
                forced_kill,
            })
        }
    }
}

fn reap_verified_process(
    record: &SlskdPidRecord,
    ports: &SupervisorPorts,
    grace_period: Duration,
) -> Result<bool, SlskdSupervisorError> {
    ports
        .process_inspector
        .signal_process_group_or_pid(record.pid, ProcessSignal::Term)?;

    let no_interrupt = SleepInterrupt::new();
    let deadline = ports.clock.now().saturating_add(grace_period);
    loop {
        match ports.process_inspector.inspect(record.pid) {
            ProcessInspectResult::Alive(live) if identity_matches_pid_record(&live, record) => {
                if ports.clock.now() >= deadline {
                    break;
                }
                let remaining = deadline.saturating_sub(ports.clock.now());
                let step = remaining.min(STOP_WAIT_POLL_INTERVAL);
                let _ = ports.clock.sleep(step, SleepKind::ReapGrace, &no_interrupt);
            }
            // Exited or PID was recycled to a different process -> stop immediately; never SIGKILL.
            _ => return Ok(false),
        }
    }

    // Re-verify identity one final time right before SIGKILL.
    if let ProcessInspectResult::Alive(live) = ports.process_inspector.inspect(record.pid) {
        if identity_matches_pid_record(&live, record) {
            ports
                .process_inspector
                .signal_process_group_or_pid(record.pid, ProcessSignal::Kill)?;
            let kill_deadline = ports.clock.now().saturating_add(POST_SIGKILL_WAIT_LIMIT);
            loop {
                match ports.process_inspector.inspect(record.pid) {
                    ProcessInspectResult::Alive(now_live)
                        if identity_matches_pid_record(&now_live, record) =>
                    {
                        if ports.clock.now() >= kill_deadline {
                            return Err(SlskdSupervisorError::ReapIncomplete { pid: record.pid });
                        }
                        let _ = ports.clock.sleep(
                            STOP_WAIT_POLL_INTERVAL,
                            SleepKind::ReapGrace,
                            &no_interrupt,
                        );
                    }
                    _ => return Ok(true),
                }
            }
        }
    }

    Ok(false)
}

fn supervision_loop(
    ctx: Arc<SupervisorContext>,
    initial: SpawnedHelper,
    interrupt: Arc<SleepInterrupt>,
) -> StopOutcome {
    let mut active = Some(initial);
    let initial_started_at = active
        .as_ref()
        .map(|h| h.started_at)
        .unwrap_or_else(|| ctx.ports.clock.now());
    let mut state = LifecycleState::Starting {
        started_at: initial_started_at,
        consecutive_failures: 0,
    };
    let mut last_probe_at: Option<Duration> = None;
    let mut stop_outcome = StopOutcome::AlreadyStopped;
    let mut terminal_state_to_publish: Option<LifecycleState> = None;

    loop {
        // 1. Check asked-for stop first so an exit observed alongside stop is never misclassified.
        if interrupt.is_interrupted() {
            let (_next_state, directive) =
                transition(state, LifecycleEvent::StopRequested, &ctx.config);
            if directive == LifecycleDirective::StopChildCleanly {
                if let Some(mut helper) = active.take() {
                    ctx.shared.clear_and_cancel();
                    stop_outcome = stop_child_gracefully(
                        &mut helper.child,
                        &ctx.ports,
                        ctx.config.stop_grace_period,
                    );
                    let _ = remove_pid_file(&helper.pid_path);
                }
            }
            break;
        }

        // 2. Active child monitoring.
        if let Some(helper) = active.as_mut() {
            if let Some((exit_code, signal)) = poll_child_exit(&mut helper.child) {
                let pid_path = helper.pid_path.clone();
                active = None;
                ctx.shared.clear_and_cancel();
                let _ = remove_pid_file(&pid_path);

                let event = if interrupt.is_interrupted() {
                    stop_outcome = StopOutcome::StoppedCleanly;
                    LifecycleEvent::StopRequested
                } else {
                    LifecycleEvent::ChildExited { exit_code, signal }
                };
                let (next_state, directive) = transition(state, event, &ctx.config);
                state = next_state;

                if handle_post_exit_directive(
                    &ctx,
                    &mut state,
                    &mut active,
                    &mut last_probe_at,
                    directive,
                    &interrupt,
                    &mut stop_outcome,
                    &mut terminal_state_to_publish,
                ) {
                    break;
                }
                continue;
            }

            let probe_interval = match state {
                LifecycleState::LoggedIn { .. }
                | LifecycleState::Disconnected {
                    final_disconnected_polls: 0,
                    ..
                } => ctx.config.health_poll_interval,
                _ => ctx.config.startup_poll_interval,
            };
            let now = ctx.ports.clock.now();
            let should_probe = match last_probe_at {
                None => true,
                Some(prev) => now.saturating_sub(prev) >= probe_interval,
            };

            if should_probe {
                last_probe_at = Some(now);
                let web_port = helper.ports.web_port();
                let listen_port = helper.ports.listen_port().non_zero();
                let api_key = helper.api_key.clone();

                let probe_event = match ctx.ports.server_probe.probe(web_port, &api_key) {
                    Ok(app_state) => LifecycleEvent::ApplicationStateObserved {
                        app_state,
                        listen_port,
                        now: ctx.ports.clock.now(),
                        now_unix_secs: ctx.ports.clock.unix_timestamp_secs(),
                    },
                    Err(error) => LifecycleEvent::ServerProbeFailed {
                        error,
                        now: ctx.ports.clock.now(),
                    },
                };

                // Re-check if child died or stop was requested while HTTP probe ran.
                if interrupt.is_interrupted() {
                    continue;
                }
                if let Some((exit_code, signal)) = poll_child_exit(&mut helper.child) {
                    let pid_path = helper.pid_path.clone();
                    active = None;
                    ctx.shared.clear_and_cancel();
                    let _ = remove_pid_file(&pid_path);

                    let (next_state, directive) = transition(
                        state,
                        LifecycleEvent::ChildExited { exit_code, signal },
                        &ctx.config,
                    );
                    state = next_state;
                    if handle_post_exit_directive(
                        &ctx,
                        &mut state,
                        &mut active,
                        &mut last_probe_at,
                        directive,
                        &interrupt,
                        &mut stop_outcome,
                        &mut terminal_state_to_publish,
                    ) {
                        break;
                    }
                    continue;
                }

                let (next_state, directive) = transition(state, probe_event, &ctx.config);
                state = next_state;

                match directive {
                    LifecycleDirective::ContinuePolling => {
                        publish_state(&ctx.status_store, &state);
                    }
                    LifecycleDirective::StopChildAndFail { .. } => {
                        if let Some(mut dying) = active.take() {
                            ctx.shared.clear_and_cancel();
                            let _ = stop_child_gracefully(
                                &mut dying.child,
                                &ctx.ports,
                                ctx.config.stop_grace_period,
                            );
                            let _ = remove_pid_file(&dying.pid_path);
                        }
                        terminal_state_to_publish = Some(state);
                        break;
                    }
                    LifecycleDirective::StopChildAndWaitBackoff { attempt, delay } => {
                        if let Some(mut dying) = active.take() {
                            ctx.shared.clear_and_cancel();
                            let _ = stop_child_gracefully(
                                &mut dying.child,
                                &ctx.ports,
                                ctx.config.stop_grace_period,
                            );
                            let _ = remove_pid_file(&dying.pid_path);
                        }
                        publish_state(&ctx.status_store, &state);
                        if wait_backoff_and_respawn(
                            &ctx,
                            &mut state,
                            &mut active,
                            &mut last_probe_at,
                            attempt,
                            delay,
                            &interrupt,
                            &mut stop_outcome,
                            &mut terminal_state_to_publish,
                        ) {
                            break;
                        }
                        continue;
                    }
                    LifecycleDirective::StopChildCleanly => {
                        if let Some(mut dying) = active.take() {
                            ctx.shared.clear_and_cancel();
                            stop_outcome = stop_child_gracefully(
                                &mut dying.child,
                                &ctx.ports,
                                ctx.config.stop_grace_period,
                            );
                            let _ = remove_pid_file(&dying.pid_path);
                        }
                        break;
                    }
                    LifecycleDirective::TerminateLoop => {
                        if matches!(
                            state,
                            LifecycleState::Failed { .. } | LifecycleState::Refused { .. }
                        ) {
                            terminal_state_to_publish = Some(state);
                        }
                        break;
                    }
                    LifecycleDirective::WaitBackoff { .. } | LifecycleDirective::Respawn => {}
                }
            }

            let sleep_dur = match state {
                LifecycleState::LoggedIn { .. }
                | LifecycleState::Disconnected {
                    final_disconnected_polls: 0,
                    ..
                } => ctx.config.health_poll_interval.min(PROCESS_POLL_SLICE),
                _ => ctx.config.startup_poll_interval,
            };
            if ctx
                .ports
                .clock
                .sleep(sleep_dur, SleepKind::Poll, &interrupt)
                == SleepOutcome::Interrupted
            {
                continue;
            }
        } else {
            break;
        }
    }

    // Defensive cleanup: never exit the supervision thread with an active child or endpoint.
    if let Some(mut leftover) = active.take() {
        ctx.shared.clear_and_cancel();
        stop_outcome = stop_child_gracefully(
            &mut leftover.child,
            &ctx.ports,
            ctx.config.stop_grace_period,
        );
        let _ = remove_pid_file(&leftover.pid_path);
    }

    ctx.shared.clear_and_cancel();
    ctx.shared.running.store(false, Ordering::SeqCst);

    // Publish terminal Refused/Failed only AFTER cleanup completes and `running` is false so
    // observers and immediate `start()` retries see a completely settled state.
    if let Some(terminal_state) = terminal_state_to_publish {
        publish_state(&ctx.status_store, &terminal_state);
    }

    stop_outcome
}

#[allow(clippy::too_many_arguments)]
fn handle_post_exit_directive(
    ctx: &SupervisorContext,
    state: &mut LifecycleState,
    active: &mut Option<SpawnedHelper>,
    last_probe_at: &mut Option<Duration>,
    directive: LifecycleDirective,
    interrupt: &SleepInterrupt,
    stop_outcome: &mut StopOutcome,
    terminal_state_to_publish: &mut Option<LifecycleState>,
) -> bool {
    match directive {
        LifecycleDirective::WaitBackoff { attempt, delay } => {
            publish_state(&ctx.status_store, state);
            wait_backoff_and_respawn(
                ctx,
                state,
                active,
                last_probe_at,
                attempt,
                delay,
                interrupt,
                stop_outcome,
                terminal_state_to_publish,
            )
        }
        LifecycleDirective::TerminateLoop => {
            if matches!(
                state,
                LifecycleState::Failed { .. } | LifecycleState::Refused { .. }
            ) {
                *terminal_state_to_publish = Some(state.clone());
            }
            true
        }
        LifecycleDirective::StopChildCleanly => true,
        _ => true,
    }
}

#[allow(clippy::too_many_arguments)]
fn wait_backoff_and_respawn(
    ctx: &SupervisorContext,
    state: &mut LifecycleState,
    active: &mut Option<SpawnedHelper>,
    last_probe_at: &mut Option<Duration>,
    attempt: NonZeroU32,
    delay: Duration,
    interrupt: &SleepInterrupt,
    stop_outcome: &mut StopOutcome,
    terminal_state_to_publish: &mut Option<LifecycleState>,
) -> bool {
    if ctx
        .ports
        .clock
        .sleep(delay, SleepKind::Backoff { attempt }, interrupt)
        == SleepOutcome::Interrupted
        || interrupt.is_interrupted()
    {
        *stop_outcome = StopOutcome::StoppedCleanly;
        *state = LifecycleState::Stopped;
        return true;
    }

    let current_state = std::mem::replace(state, LifecycleState::Stopped);
    let (after_backoff, directive) =
        transition(current_state, LifecycleEvent::BackoffElapsed, &ctx.config);
    *state = after_backoff;

    if directive != LifecycleDirective::Respawn {
        return true;
    }

    // Re-check stop right before preflight/spawn.
    if interrupt.is_interrupted() {
        *stop_outcome = StopOutcome::StoppedCleanly;
        *state = LifecycleState::Stopped;
        return true;
    }

    match prepare_and_spawn(ctx) {
        LaunchAttempt::Spawned(spawned) => {
            let started_at = spawned.started_at;
            *active = Some(spawned);
            *last_probe_at = None;
            let prev = std::mem::replace(state, LifecycleState::Stopped);
            let (next_state, _) = transition(
                prev,
                LifecycleEvent::SpawnSucceeded { started_at },
                &ctx.config,
            );
            *state = next_state;
            publish_state(&ctx.status_store, state);
            false
        }
        LaunchAttempt::Refused(reason) => {
            ctx.shared.clear_and_cancel();
            let prev = std::mem::replace(state, LifecycleState::Stopped);
            let (next_state, _) = transition(
                prev,
                LifecycleEvent::PreflightRefused { reason },
                &ctx.config,
            );
            *terminal_state_to_publish = Some(next_state.clone());
            *state = next_state;
            true
        }
        LaunchAttempt::Failed(reason) => {
            ctx.shared.clear_and_cancel();
            let prev = std::mem::replace(state, LifecycleState::Stopped);
            let (next_state, _) = transition(
                prev,
                LifecycleEvent::PreflightFailed { reason },
                &ctx.config,
            );
            *terminal_state_to_publish = Some(next_state.clone());
            *state = next_state;
            true
        }
        LaunchAttempt::SupervisorError(err) => {
            ctx.shared.clear_and_cancel();
            let reason = EngineError::SlskdUnavailable {
                detail: err.to_string(),
            };
            let prev = std::mem::replace(state, LifecycleState::Stopped);
            let (next_state, _) = transition(
                prev,
                LifecycleEvent::PreflightFailed { reason },
                &ctx.config,
            );
            *terminal_state_to_publish = Some(next_state.clone());
            *state = next_state;
            true
        }
    }
}

fn publish_state(status_store: &EngineStatusStore, state: &LifecycleState) {
    if let Err(err) = status_store.set_slskd_state(state.helper_state()) {
        tracing::warn!("failed to publish engine status update: {err}");
    }
}

fn poll_child_exit(child: &mut Child) -> Option<(Option<i32>, Option<i32>)> {
    match child.try_wait() {
        Ok(Some(status)) => Some((status.code(), exit_signal(&status))),
        Ok(None) => None,
        Err(err) => {
            tracing::warn!("failed to poll slskd child exit status: {err}");
            Some((None, None))
        }
    }
}

#[cfg(unix)]
fn exit_signal(status: &std::process::ExitStatus) -> Option<i32> {
    use std::os::unix::process::ExitStatusExt;
    status.signal()
}

#[cfg(not(unix))]
fn exit_signal(_status: &std::process::ExitStatus) -> Option<i32> {
    None
}

fn stop_child_gracefully(
    child: &mut Child,
    ports: &SupervisorPorts,
    grace_period: Duration,
) -> StopOutcome {
    // If child already exited, reap its zombie cleanly without signalling.
    if let Ok(Some(_)) = child.try_wait() {
        return StopOutcome::StoppedCleanly;
    }

    let pid = child.id();
    let _ = ports
        .process_inspector
        .signal_process_group_or_pid(pid, ProcessSignal::Term);

    let no_interrupt = SleepInterrupt::new();
    let deadline = ports.clock.now().saturating_add(grace_period);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                // In slskd 0.26.2, SIGTERM triggers `Environment.Exit(1)`, so exit status 1
                // (as well as 0 or SIGTERM) after our own SIGTERM is a clean stop.
                tracing::debug!("slskd helper pid {pid} stopped cleanly after SIGTERM ({status})");
                return StopOutcome::StoppedCleanly;
            }
            Ok(None) => {
                if ports.clock.now() >= deadline {
                    break;
                }
                let remaining = deadline.saturating_sub(ports.clock.now());
                let step = remaining.min(STOP_WAIT_POLL_INTERVAL);
                let _ = ports.clock.sleep(step, SleepKind::StopGrace, &no_interrupt);
            }
            Err(_) => return StopOutcome::StoppedCleanly,
        }
    }

    tracing::warn!(
        "slskd helper pid {pid} did not exit within {}ms after SIGTERM; sending SIGKILL",
        grace_period.as_millis()
    );
    let _ = ports
        .process_inspector
        .signal_process_group_or_pid(pid, ProcessSignal::Kill);
    let _ = child.kill();
    let _ = child.wait();
    StopOutcome::KilledAfterGrace
}
