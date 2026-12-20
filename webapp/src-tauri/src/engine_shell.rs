//! Desktop shell coordination for the sync engine, built-in engine switch, Soulseek credentials,
//! the slskd helper supervisor lifecycle, and the yt-dlp helper upkeep task.
//!
//! Keeps the startup, toggle, and credential-change rules in a Tauri-free module behind
//! [`SlskdHelperSupervisor`] so tests verify every transition without opening a window or
//! launching real `slskd`.

use std::error::Error;
use std::fmt;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use chrono::Utc;

use soulsync_core::app_db::AppDb;
use soulsync_core::app_paths::AppPaths;
use soulsync_core::dest_sentinel::is_dest_available;
use soulsync_core::events::LibraryChange;
use soulsync_core::library::{LibraryRootKind, LibraryState, ResolvedFolderLocation};
use soulsync_core::settings::{LibraryRoots, SettingsError, SettingsStore};
use soulsync_sync::clock::Clock;
use soulsync_sync::delivery::{
    DeliveryDeps, DeliveryService, DestFolderRenameCheck, DestFolderRenameRefusal,
    DestFolderRenameRequest, LibraryRescanTrigger,
};
use soulsync_sync::events::{CoalescingSyncEventObserver, SyncEventObserver};
use soulsync_sync::logging::{is_engine_log_target, LogInitError, RotatingFileWriter};
use soulsync_sync::pacing;
use soulsync_sync::pipeline::{Pipeline, PipelineDeps, PipelinePacingConfig, RunTrigger};
use soulsync_sync::runtime::{EngineRuntime, EngineRuntimeError};
use soulsync_sync::scheduler::{
    ActivityService, ChannelPowerSource, PowerEvent, PowerEventSender, ScheduleTimeZone, Scheduler,
    SchedulerDeps, SchedulerError, SchedulerIntervals, TriggerOutcome,
};
use soulsync_sync::settings::{
    EngineSettings, EngineSettingsError, EngineSettingsSnapshot, SlskdApiKey, SoulseekAccountStatus,
};
use soulsync_sync::slskd::{
    BrowseFile, BrowseResponse, DownloadTransfer, EnqueueFileRequest, EnqueueOutcome, HttpSlskd,
    HttpSlskdConfig, PeerUsername, RemoteDirectory, SearchGate, SearchId, SearchOptions,
    SearchResponse, ServerState, Slskd, SlskdError, SlskdFuture, StartedSearch, TransferId,
    UnavailableReason,
};
use soulsync_sync::songs::{SongLifecycle, SongStore};
use soulsync_sync::sources::{SourceError, Sources};
use soulsync_sync::staging::{StagingError, StagingIndex, StagingRoot};
use soulsync_sync::status::{
    EngineError, EngineStatus, EngineStatusError, EngineStatusObserver, EngineStatusStore,
    SlskdHelperState,
};
use soulsync_sync::transfers::{DownloadsDeps, DownloadsService, TransfersDeps, TransfersService};
use soulsync_sync::yt_dlp::{YtDlpInstallOutcome, YtDlpManager};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::power::{PowerNotifications, PowerSubscription};
use crate::provider_clients::ProviderClients;
use crate::single_instance::RunNowOutcome;
use crate::slskd_helper::{
    render_slskd_config, SlskdPathError, SlskdPaths, SlskdPorts, SlskdWebPort, SoulseekListenPort,
};
use crate::slskd_supervisor::{
    ActiveSlskdEndpoint, ReapOutcome, ShutdownSignal, SlskdSupervisor, SlskdSupervisorError,
    StopOutcome,
};
use crate::window_lifecycle::LaunchOrigin;

/// Narrow supervisor seam exercised by [`SyncEngineController`].
///
/// Implemented by [`SlskdSupervisor`] in production and by fake supervisors in tests.
pub trait SlskdHelperSupervisor: Send + Sync {
    fn reap_stale_helper(&self) -> Result<ReapOutcome, SlskdSupervisorError>;
    fn start(&self) -> Result<EngineStatus, SlskdSupervisorError>;
    fn stop(&self) -> Result<StopOutcome, SlskdSupervisorError>;
    fn restart(&self) -> Result<EngineStatus, SlskdSupervisorError>;
    fn is_running(&self) -> bool;
    fn active_endpoint(&self) -> Option<ActiveSlskdEndpoint> {
        None
    }
}

impl SlskdHelperSupervisor for SlskdSupervisor {
    fn reap_stale_helper(&self) -> Result<ReapOutcome, SlskdSupervisorError> {
        SlskdSupervisor::reap_stale_helper(self)
    }

    fn start(&self) -> Result<EngineStatus, SlskdSupervisorError> {
        SlskdSupervisor::start(self)
    }

    fn stop(&self) -> Result<StopOutcome, SlskdSupervisorError> {
        SlskdSupervisor::stop(self)
    }

    fn restart(&self) -> Result<EngineStatus, SlskdSupervisorError> {
        SlskdSupervisor::restart(self)
    }

    fn is_running(&self) -> bool {
        SlskdSupervisor::is_running(self)
    }

    fn active_endpoint(&self) -> Option<ActiveSlskdEndpoint> {
        SlskdSupervisor::active_endpoint(self)
    }
}

impl<T: SlskdHelperSupervisor + ?Sized> SlskdHelperSupervisor for Arc<T> {
    fn reap_stale_helper(&self) -> Result<ReapOutcome, SlskdSupervisorError> {
        (**self).reap_stale_helper()
    }

    fn start(&self) -> Result<EngineStatus, SlskdSupervisorError> {
        (**self).start()
    }

    fn stop(&self) -> Result<StopOutcome, SlskdSupervisorError> {
        (**self).stop()
    }

    fn restart(&self) -> Result<EngineStatus, SlskdSupervisorError> {
        (**self).restart()
    }

    fn is_running(&self) -> bool {
        (**self).is_running()
    }

    fn active_endpoint(&self) -> Option<ActiveSlskdEndpoint> {
        (**self).active_endpoint()
    }
}

/// Typed errors returned by [`SyncEngineController`] operations.
///
/// Neither `Display` nor `Debug` ever emits a secret value.
#[derive(Debug)]
pub enum SyncEngineControlError {
    Settings(EngineSettingsError),
    Status(EngineStatusError),
    Supervisor(SlskdSupervisorError),
    Runtime(EngineRuntimeError),
    ShuttingDown,
    LockPoisoned,
    /// [`SyncEngineController::attach_engine`] was called twice.
    EngineAlreadyAttached,
    /// The built-in engine's services are not running (the switch is off or they failed to start).
    EngineNotRunning,
    /// Reading the library roots failed.
    LibrarySettings(SettingsError),
    /// The staging folder could not be opened.
    Staging(StagingError),
    /// The data folder or the `engine.download_dir` setting is not a path slskd accepts.
    DownloadsFolder(SlskdPathError),
    /// Creating a folder of the engine failed.
    Io {
        op: &'static str,
        path: PathBuf,
        source: io::Error,
    },
    /// The scheduler refused or failed.
    Scheduler(SchedulerError),
    /// Checking a source folder rename failed.
    Sources(SourceError),
    /// Activating `engine.log` failed.
    EngineLog(LogInitError),
}

impl From<EngineSettingsError> for SyncEngineControlError {
    fn from(source: EngineSettingsError) -> Self {
        Self::Settings(source)
    }
}

impl From<EngineStatusError> for SyncEngineControlError {
    fn from(source: EngineStatusError) -> Self {
        Self::Status(source)
    }
}

impl From<SlskdSupervisorError> for SyncEngineControlError {
    fn from(source: SlskdSupervisorError) -> Self {
        Self::Supervisor(source)
    }
}

impl From<EngineRuntimeError> for SyncEngineControlError {
    fn from(source: EngineRuntimeError) -> Self {
        Self::Runtime(source)
    }
}

impl From<SchedulerError> for SyncEngineControlError {
    fn from(source: SchedulerError) -> Self {
        Self::Scheduler(source)
    }
}

impl From<SourceError> for SyncEngineControlError {
    fn from(source: SourceError) -> Self {
        Self::Sources(source)
    }
}

impl From<SettingsError> for SyncEngineControlError {
    fn from(source: SettingsError) -> Self {
        Self::LibrarySettings(source)
    }
}

impl fmt::Display for SyncEngineControlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Settings(source) => write!(f, "{source}"),
            Self::Status(source) => write!(f, "{source}"),
            Self::Supervisor(source) => write!(f, "{source}"),
            Self::Runtime(source) => write!(f, "{source}"),
            Self::ShuttingDown => write!(f, "sync engine is shutting down"),
            Self::LockPoisoned => write!(f, "sync engine lifecycle lock poisoned"),
            Self::EngineAlreadyAttached => {
                write!(f, "the sync engine services are already attached")
            }
            Self::EngineNotRunning => write!(f, "The built-in sync engine is not running."),
            Self::LibrarySettings(source) => write!(f, "{source}"),
            Self::Staging(source) => write!(f, "{source}"),
            Self::DownloadsFolder(source) => write!(f, "invalid downloads folder: {source}"),
            Self::Io { op, path, source } => {
                write!(f, "{op} failed for {}: {source}", path.display())
            }
            Self::Scheduler(source) => write!(f, "{source}"),
            Self::Sources(source) => write!(f, "{source}"),
            Self::EngineLog(source) => write!(f, "{source}"),
        }
    }
}

impl Error for SyncEngineControlError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Settings(source) => Some(source),
            Self::Status(source) => Some(source),
            Self::Supervisor(source) => Some(source),
            Self::Runtime(source) => Some(source),
            Self::LibrarySettings(source) => Some(source),
            Self::Staging(source) => Some(source),
            Self::DownloadsFolder(source) => Some(source),
            Self::Io { source, .. } => Some(source),
            Self::Scheduler(source) => Some(source),
            Self::Sources(source) => Some(source),
            Self::EngineLog(source) => Some(source),
            Self::ShuttingDown
            | Self::LockPoisoned
            | Self::EngineAlreadyAttached
            | Self::EngineNotRunning => None,
        }
    }
}

/// How often the yt-dlp upkeep task runs [`YtDlpManager::check_weekly_update`] after its first
/// pass. The check reads `engine.yt_dlp_last_checked_at` and makes no network request until 7 days
/// have passed since the last completed check, so a wake-up every 6 hours costs one settings read.
/// A failed check leaves the timestamp unchanged and runs again at the next wake-up.
pub const YT_DLP_RECHECK_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);

/// How long disabling the engine or quitting waits for a cancelled yt-dlp upkeep task to drop its
/// future, which kills any running yt-dlp process group and removes partial downloads.
const YT_DLP_CANCEL_WAIT: Duration = Duration::from_secs(2);

/// The yt-dlp helper manager and the handle of its upkeep task on [`EngineRuntime`].
struct YtDlpUpkeep {
    manager: YtDlpManager,
    recheck_interval: Duration,
    task: Mutex<Option<JoinHandle<()>>>,
}

/// First pass: install yt-dlp when none is ready, otherwise run the weekly check. Later passes run
/// the weekly check, which also installs yt-dlp when no working version exists.
async fn run_yt_dlp_upkeep(manager: YtDlpManager, recheck_interval: Duration) {
    run_yt_dlp_first_pass(&manager).await;
    loop {
        tokio::time::sleep(recheck_interval).await;
        run_yt_dlp_weekly_check(&manager).await;
    }
}

async fn run_yt_dlp_first_pass(manager: &YtDlpManager) {
    match manager.ensure_ready().await {
        Ok(YtDlpInstallOutcome::AlreadyReady { .. }) => run_yt_dlp_weekly_check(manager).await,
        Ok(outcome) => tracing::info!(?outcome, "yt-dlp install finished"),
        Err(err) => tracing::warn!(
            error = %err,
            "yt-dlp install failed; YouTube sources cannot sync until a later check succeeds"
        ),
    }
}

async fn run_yt_dlp_weekly_check(manager: &YtDlpManager) {
    match manager.check_weekly_update(Utc::now()).await {
        Ok(YtDlpInstallOutcome::SkippedInterval { .. }) => {}
        Ok(outcome) => tracing::info!(?outcome, "yt-dlp weekly check finished"),
        Err(err) => tracing::warn!(error = %err, "yt-dlp weekly check failed"),
    }
}

/// Phase 3's refusal for engine work while the built-in engine is off.
fn built_in_engine_off() -> SlskdError {
    SlskdError::unavailable(
        UnavailableReason::HelperNotRunning,
        "The built-in sync engine is turned off.",
    )
}

fn wait_for_task_end(handle: &JoinHandle<()>, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while !handle.is_finished() {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    true
}

struct ControllerInner<S> {
    engine_settings: EngineSettings,
    status_store: Arc<EngineStatusStore>,
    supervisor: S,
    runtime: Arc<EngineRuntime>,
    yt_dlp: Option<YtDlpUpkeep>,
    provider_clients: Option<Arc<ProviderClients>>,
    lifecycle_lock: Mutex<()>,
    generation: AtomicU64,
    shutting_down: AtomicBool,
    /// What the Phase 5 services are built from, set once by [`SyncEngineController::attach_engine`].
    engine: OnceLock<EngineWiring>,
    /// The running Phase 5 services. `Some` only while the built-in engine is on.
    services: Mutex<Option<Arc<EngineServices>>>,
    /// The engine's slskd port over the supervised helper, built on first use.
    supervised_slskd: OnceLock<Arc<SupervisedSlskd<S>>>,
}

impl<S: SlskdHelperSupervisor> ControllerInner<S> {
    /// Spawn the yt-dlp upkeep task on [`EngineRuntime`] unless one is already running, the
    /// controller has no [`YtDlpManager`], or the app is quitting. Never blocks on the check.
    fn start_yt_dlp_upkeep(&self) {
        let Some(upkeep) = &self.yt_dlp else {
            return;
        };
        let mut task = match upkeep.task.lock() {
            Ok(guard) => guard,
            Err(_) => {
                tracing::warn!("yt-dlp upkeep task lock poisoned; skipping yt-dlp check");
                return;
            }
        };
        // Checked under the task lock: `stop_for_quit` sets the flag before it takes this lock,
        // so a task spawned here is always seen and aborted by the quit path.
        if self.shutting_down.load(Ordering::SeqCst) {
            return;
        }
        if task.as_ref().is_some_and(|handle| !handle.is_finished()) {
            return;
        }
        let manager = upkeep.manager.clone();
        match self
            .runtime
            .spawn(run_yt_dlp_upkeep(manager, upkeep.recheck_interval))
        {
            Ok(handle) => *task = Some(handle),
            Err(err) => tracing::warn!("failed to start yt-dlp upkeep task: {err}"),
        }
    }

    /// Abort the yt-dlp upkeep task and wait up to [`YT_DLP_CANCEL_WAIT`] for its future to drop,
    /// which kills a running yt-dlp process group and removes partial downloads.
    fn stop_yt_dlp_upkeep(&self) {
        let Some(upkeep) = &self.yt_dlp else {
            return;
        };
        let handle = match upkeep.task.lock() {
            Ok(mut guard) => guard.take(),
            Err(poison) => poison.into_inner().take(),
        };
        let Some(handle) = handle else {
            return;
        };
        handle.abort();
        if !wait_for_task_end(&handle, YT_DLP_CANCEL_WAIT) {
            tracing::warn!(
                "yt-dlp upkeep task did not stop within {}s; engine runtime shutdown drops it",
                YT_DLP_CANCEL_WAIT.as_secs()
            );
        }
    }

    #[cfg(test)]
    fn yt_dlp_upkeep_running(&self) -> bool {
        self.yt_dlp.as_ref().is_some_and(|upkeep| {
            upkeep
                .task
                .lock()
                .map(|task| task.as_ref().is_some_and(|handle| !handle.is_finished()))
                .unwrap_or(false)
        })
    }

    /// Build every provider client that is not built yet and publish the ones that failed as
    /// [`EngineError::ProviderClientUnavailable`]. Runs only when the built-in engine starts, so
    /// with the switch off no provider client is ever built.
    fn prepare_provider_clients(&self) {
        let Some(clients) = &self.provider_clients else {
            return;
        };
        let failures = clients.prepare();
        for failure in &failures {
            tracing::warn!("provider client unavailable: {failure}");
        }
        if let Err(err) = self.status_store.set_provider_client_unavailable(failures) {
            tracing::warn!("failed to record provider client status: {err}");
        }
    }

    fn record_supervisor_error(&self, err: SlskdSupervisorError) -> SyncEngineControlError {
        tracing::error!(cause = %err, "slskd helper failed to start");
        let _ = self.status_store.set_slskd_state(SlskdHelperState::Failed {
            reason: EngineError::SlskdUnavailable {
                detail: err.to_string(),
            },
        });
        err.into()
    }

    fn run_startup_background(&self, startup_gen: u64, start_helper: bool) {
        if start_helper
            && !self.shutting_down.load(Ordering::SeqCst)
            && self.generation.load(Ordering::SeqCst) == startup_gen
        {
            self.prepare_provider_clients();
        }

        // Step 1: reap any leftover slskd.pid for this data folder unless a newer lifecycle
        // transition or app quit has already superseded this startup.
        let reap_result = {
            let _guard = match self.lifecycle_lock.lock() {
                Ok(guard) => guard,
                Err(_) => {
                    tracing::warn!(
                        "sync engine lifecycle lock poisoned during background startup reap"
                    );
                    return;
                }
            };
            if self.shutting_down.load(Ordering::SeqCst)
                || self.generation.load(Ordering::SeqCst) != startup_gen
            {
                return;
            }
            self.supervisor.reap_stale_helper()
        };

        if !start_helper {
            if let Err(err) = reap_result {
                tracing::warn!(
                    "background stale slskd helper reap failed while built-in engine is disabled: {err}"
                );
            }
            return;
        }

        // Step 2: start the supervised helper unless disabled, superseded, or quitting while
        // reaping ran.
        let _guard = match self.lifecycle_lock.lock() {
            Ok(guard) => guard,
            Err(_) => {
                tracing::warn!("sync engine lifecycle lock poisoned before background slskd start");
                return;
            }
        };
        if self.shutting_down.load(Ordering::SeqCst)
            || self.generation.load(Ordering::SeqCst) != startup_gen
        {
            return;
        }

        if let Err(err) = reap_result {
            let _ = self.status_store.set_slskd_state(SlskdHelperState::Failed {
                reason: EngineError::SlskdUnavailable {
                    detail: err.to_string(),
                },
            });
            return;
        }

        if let Err(err) = self.supervisor.start() {
            if !self.shutting_down.load(Ordering::SeqCst)
                && self.generation.load(Ordering::SeqCst) == startup_gen
            {
                let _ = self.record_supervisor_error(err);
            }
        }
    }
}

/// Coordinates [`EngineSettings`], [`EngineStatusStore`], [`EngineRuntime`], and the slskd helper
/// supervisor.
pub struct SyncEngineController<S = Arc<SlskdSupervisor>> {
    inner: Arc<ControllerInner<S>>,
}

impl<S: SlskdHelperSupervisor> fmt::Debug for SyncEngineController<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncEngineController")
            .field("engine_settings", &self.inner.engine_settings)
            .field("status_store", &self.inner.status_store)
            .field("runtime", &self.inner.runtime)
            .field("supervisor_running", &self.inner.supervisor.is_running())
            .finish()
    }
}

impl<S: SlskdHelperSupervisor> SyncEngineController<S> {
    /// Build a controller without a yt-dlp helper manager, so enabling the engine starts no
    /// yt-dlp check.
    pub fn new(
        engine_settings: EngineSettings,
        status_store: Arc<EngineStatusStore>,
        supervisor: S,
        runtime: Arc<EngineRuntime>,
    ) -> Self {
        Self::build(
            engine_settings,
            status_store,
            supervisor,
            runtime,
            None,
            None,
        )
    }

    /// Build a controller that runs the yt-dlp upkeep task on [`EngineRuntime`] while the
    /// built-in engine is enabled: install on first launch, then the weekly check every
    /// [`YT_DLP_RECHECK_INTERVAL`]. Disabling the engine or quitting cancels the task.
    ///
    /// Each time the built-in engine starts, the controller builds the `provider_clients` that
    /// are not built yet and reports each one that fails in [`EngineStatus`].
    pub fn with_yt_dlp(
        engine_settings: EngineSettings,
        status_store: Arc<EngineStatusStore>,
        supervisor: S,
        runtime: Arc<EngineRuntime>,
        yt_dlp: YtDlpManager,
        provider_clients: Arc<ProviderClients>,
    ) -> Self {
        Self::with_yt_dlp_interval(
            engine_settings,
            status_store,
            supervisor,
            runtime,
            yt_dlp,
            YT_DLP_RECHECK_INTERVAL,
            Some(provider_clients),
        )
    }

    fn with_yt_dlp_interval(
        engine_settings: EngineSettings,
        status_store: Arc<EngineStatusStore>,
        supervisor: S,
        runtime: Arc<EngineRuntime>,
        yt_dlp: YtDlpManager,
        recheck_interval: Duration,
        provider_clients: Option<Arc<ProviderClients>>,
    ) -> Self {
        Self::build(
            engine_settings,
            status_store,
            supervisor,
            runtime,
            Some(YtDlpUpkeep {
                manager: yt_dlp,
                recheck_interval,
                task: Mutex::new(None),
            }),
            provider_clients,
        )
    }

    fn build(
        engine_settings: EngineSettings,
        status_store: Arc<EngineStatusStore>,
        supervisor: S,
        runtime: Arc<EngineRuntime>,
        yt_dlp: Option<YtDlpUpkeep>,
        provider_clients: Option<Arc<ProviderClients>>,
    ) -> Self {
        Self {
            inner: Arc::new(ControllerInner {
                engine_settings,
                status_store,
                supervisor,
                runtime,
                yt_dlp,
                provider_clients,
                lifecycle_lock: Mutex::new(()),
                generation: AtomicU64::new(0),
                shutting_down: AtomicBool::new(false),
                engine: OnceLock::new(),
                services: Mutex::new(None),
                supervised_slskd: OnceLock::new(),
            }),
        }
    }

    pub fn supervisor(&self) -> &S {
        &self.inner.supervisor
    }

    pub fn status_store(&self) -> &Arc<EngineStatusStore> {
        &self.inner.status_store
    }

    pub fn settings(&self) -> &EngineSettings {
        &self.inner.engine_settings
    }

    pub fn runtime(&self) -> &Arc<EngineRuntime> {
        &self.inner.runtime
    }

    /// The yt-dlp helper manager, when the controller was built with [`Self::with_yt_dlp`].
    pub fn yt_dlp_manager(&self) -> Option<&YtDlpManager> {
        self.inner.yt_dlp.as_ref().map(|upkeep| &upkeep.manager)
    }

    #[cfg(test)]
    fn lifecycle_generation(&self) -> u64 {
        self.inner.generation.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    fn is_shutting_down(&self) -> bool {
        self.inner.shutting_down.load(Ordering::SeqCst)
    }

    /// Start background engine supervision without blocking the desktop app's setup path.
    ///
    /// Reads persisted settings immediately, publishes `Starting` (when enabled) or `Disabled`
    /// (when off), and dispatches stale-pid reaping and helper startup onto [`EngineRuntime`].
    /// When enabled, also spawns the yt-dlp upkeep task, which never delays this call.
    pub fn startup(&self) -> Result<EngineStatus, SyncEngineControlError>
    where
        S: 'static,
    {
        let _guard = self
            .inner
            .lifecycle_lock
            .lock()
            .map_err(|_| SyncEngineControlError::LockPoisoned)?;
        if self.inner.shutting_down.load(Ordering::SeqCst) {
            return Err(SyncEngineControlError::ShuttingDown);
        }

        let settings = self.inner.engine_settings.load()?;
        let startup_gen = self.inner.generation.fetch_add(1, Ordering::SeqCst) + 1;

        let status = if settings.built_in_engine {
            self.inner
                .status_store
                .set_slskd_state(SlskdHelperState::Starting)?
        } else {
            self.inner.status_store.set_disabled()?
        };

        let inner = Arc::clone(&self.inner);
        let start_helper = settings.built_in_engine;
        if start_helper {
            // Before anything of the engine logs, so its first lines reach engine.log.
            self.inner.activate_engine_log();
        }
        if let Err(err) = self
            .inner
            .runtime
            .spawn_blocking(move || inner.run_startup_background(startup_gen, start_helper))
        {
            if start_helper && !self.inner.shutting_down.load(Ordering::SeqCst) {
                let _ = self
                    .inner
                    .status_store
                    .set_slskd_state(SlskdHelperState::Failed {
                        reason: EngineError::SlskdUnavailable {
                            detail: err.to_string(),
                        },
                    });
            }
            return Err(err.into());
        }

        if start_helper {
            self.inner.start_engine_services();
            self.inner.start_yt_dlp_upkeep();
        }

        Ok(status)
    }

    pub fn engine_status(&self) -> Result<EngineStatus, SyncEngineControlError> {
        Ok(self.inner.status_store.snapshot()?)
    }

    pub fn engine_settings(&self) -> Result<EngineSettingsSnapshot, SyncEngineControlError> {
        Ok(self.inner.engine_settings.load()?)
    }

    pub fn set_built_in_engine(&self, enabled: bool) -> Result<EngineStatus, SyncEngineControlError>
    where
        S: 'static,
    {
        // Bump generation before acquiring `lifecycle_lock` so an in-flight background startup
        // finishing `reap_stale_helper` cancels before calling `supervisor.start`.
        self.inner.generation.fetch_add(1, Ordering::SeqCst);
        let _guard = self
            .inner
            .lifecycle_lock
            .lock()
            .map_err(|_| SyncEngineControlError::LockPoisoned)?;
        if self.inner.shutting_down.load(Ordering::SeqCst) {
            return Err(SyncEngineControlError::ShuttingDown);
        }
        // Bump again under the lock to supersede any `startup()` that acquired the lock first.
        self.inner.generation.fetch_add(1, Ordering::SeqCst);

        self.inner.engine_settings.set_built_in_engine(enabled)?;
        if enabled {
            self.inner.activate_engine_log();
            let started = self
                .inner
                .supervisor
                .start()
                .map_err(|err| self.inner.record_supervisor_error(err));
            // A Soulseek helper failure leaves YouTube sources usable, so the services, the
            // provider clients and the yt-dlp check start either way.
            self.inner.start_engine_services();
            self.inner.prepare_provider_clients();
            self.inner.start_yt_dlp_upkeep();
            started
        } else {
            // The scheduler closes its run and sweeps owned searches while slskd still runs.
            let was_running = self.inner.stop_engine_services();
            self.inner.stop_yt_dlp_upkeep();
            let _ = self.inner.supervisor.stop()?;
            let status = self.inner.status_store.set_disabled()?;
            if was_running {
                tracing::info!("built-in engine stopped");
            }
            self.inner.deactivate_engine_log();
            Ok(status)
        }
    }

    pub fn soulseek_account_status(&self) -> Result<SoulseekAccountStatus, SyncEngineControlError> {
        Ok(self.inner.engine_settings.soulseek_account_status()?)
    }

    pub fn set_soulseek_credentials(
        &self,
        username: &str,
        password: &str,
    ) -> Result<EngineStatus, SyncEngineControlError> {
        let _guard = self
            .inner
            .lifecycle_lock
            .lock()
            .map_err(|_| SyncEngineControlError::LockPoisoned)?;
        if self.inner.shutting_down.load(Ordering::SeqCst) {
            return Err(SyncEngineControlError::ShuttingDown);
        }

        let _ = self
            .inner
            .engine_settings
            .set_soulseek_credentials(username, password)?;
        let settings = self.inner.engine_settings.load()?;
        if settings.built_in_engine {
            self.inner.generation.fetch_add(1, Ordering::SeqCst);
            self.inner
                .supervisor
                .restart()
                .map_err(|err| self.inner.record_supervisor_error(err))
        } else {
            Ok(self.inner.status_store.snapshot()?)
        }
    }

    /// Cancel the yt-dlp upkeep task, stop the supervised `slskd` helper during app quit, and
    /// reject any subsequent start or restart attempts from concurrent IPC commands.
    ///
    /// The Phase 5 services stop first: `Scheduler::shutdown` closes the run in progress as
    /// `interrupted` and sweeps owned slskd searches while the helper still runs, and pending
    /// sync events are sent. Then the helper stops and `engine.log` is flushed. The quit
    /// coordinator shuts the engine runtime down and closes `AppDb` only after this returns.
    pub fn stop_for_quit(&self) -> Result<StopOutcome, SyncEngineControlError>
    where
        S: 'static,
    {
        // Signal shutdown before acquiring `lifecycle_lock` so an in-flight background startup
        // cancels before calling `supervisor.start`.
        self.inner.shutting_down.store(true, Ordering::SeqCst);
        self.inner.generation.fetch_add(1, Ordering::SeqCst);
        // Cancel yt-dlp before waiting on `lifecycle_lock`: a running download or smoke check
        // never delays quit, and its process group is killed when the task's future drops.
        self.inner.stop_yt_dlp_upkeep();
        let _guard = match self.inner.lifecycle_lock.lock() {
            Ok(guard) => guard,
            Err(poison) => poison.into_inner(),
        };
        self.inner.generation.fetch_add(1, Ordering::SeqCst);
        self.inner.stop_engine_services();
        let stopped = self.inner.supervisor.stop();
        self.inner.flush_engine_log();
        Ok(stopped?)
    }

    /// Return the refusal every engine command gives while the built-in engine is off: the
    /// [`SlskdError::Unavailable`] that [`Self::slskd_client`] returns in that state. A command
    /// that would start network traffic, a listener, a browser or a child process calls this
    /// first and does nothing else when it fails.
    pub fn require_built_in_engine(&self) -> Result<(), SlskdError> {
        let status = self
            .inner
            .status_store
            .snapshot()
            .map_err(|_| SlskdError::LockPoisoned)?;
        if status.built_in_engine() {
            Ok(())
        } else {
            Err(built_in_engine_off())
        }
    }

    /// Build a live [`HttpSlskd`] client wired to the supervised helper's active loopback
    /// endpoint and cancellation signal, or return [`SlskdError::Unavailable`] immediately when
    /// the built-in engine is off, shutting down, or the helper is not logged in with an active
    /// endpoint.
    ///
    /// Bridges the supervisor's [`ShutdownSignal`] into [`HttpSlskd`]'s `tokio::sync::watch`
    /// channel through a small task on [`EngineRuntime`] that exits as soon as either shutdown
    /// fires or the returned [`HttpSlskd`] is dropped. Never exposes [`SlskdApiKey`] in logs or
    /// errors.
    pub fn slskd_client(&self) -> Result<HttpSlskd, SlskdError> {
        let endpoint = self.inner.resolve_slskd_endpoint()?;
        build_supervised_slskd_client(
            &self.inner.runtime,
            endpoint.base_url(),
            endpoint.api_key().clone(),
            endpoint.cancellation(),
        )
    }
}

impl<S: SlskdHelperSupervisor> ControllerInner<S> {
    /// The supervised helper's loopback endpoint, or the typed refusal for the current state:
    /// switched off, shutting down, or not logged in.
    fn resolve_slskd_endpoint(&self) -> Result<ActiveSlskdEndpoint, SlskdError> {
        if self.shutting_down.load(Ordering::SeqCst) {
            return Err(SlskdError::unavailable(
                UnavailableReason::HelperNotRunning,
                "The sync engine is shutting down.",
            ));
        }

        let status = self
            .status_store
            .snapshot()
            .map_err(|_| SlskdError::LockPoisoned)?;
        match status.slskd() {
            SlskdHelperState::Disabled => Err(built_in_engine_off()),
            SlskdHelperState::Stopped => Err(SlskdError::unavailable(
                UnavailableReason::HelperNotRunning,
                "The slskd helper is stopped.",
            )),
            SlskdHelperState::Starting => Err(SlskdError::unavailable(
                UnavailableReason::LoggedOut {
                    server_state: Some("Starting".to_string()),
                },
                "The slskd helper is still starting.",
            )),
            SlskdHelperState::Connecting => Err(SlskdError::unavailable(
                UnavailableReason::LoggedOut {
                    server_state: Some("Connecting".to_string()),
                },
                "The slskd helper is connecting to Soulseek.",
            )),
            SlskdHelperState::Disconnected { .. } => Err(SlskdError::unavailable(
                UnavailableReason::LoggedOut {
                    server_state: Some("Disconnected".to_string()),
                },
                "The slskd helper is disconnected from Soulseek.",
            )),
            SlskdHelperState::Restarting { reason, .. } => {
                let detail = reason
                    .as_ref()
                    .map(EngineError::message)
                    .unwrap_or_else(|| "The slskd helper is restarting.".to_string());
                Err(SlskdError::unavailable(
                    UnavailableReason::HelperNotRunning,
                    detail,
                ))
            }
            SlskdHelperState::Refused { reason } | SlskdHelperState::Failed { reason } => Err(
                SlskdError::unavailable(UnavailableReason::HelperNotRunning, reason.message()),
            ),
            SlskdHelperState::LoggedIn { .. } => {
                self.supervisor.active_endpoint().ok_or_else(|| {
                    SlskdError::unavailable(
                        UnavailableReason::HelperNotRunning,
                        "No active slskd helper endpoint is available.",
                    )
                })
            }
        }
    }
}

fn build_supervised_slskd_client(
    runtime: &EngineRuntime,
    base_url: &str,
    api_key: SlskdApiKey,
    cancellation: ShutdownSignal,
) -> Result<HttpSlskd, SlskdError> {
    if cancellation.is_cancelled() {
        return Err(SlskdError::unavailable(
            UnavailableReason::HelperNotRunning,
            "The slskd helper is stopping.",
        ));
    }

    let (cancel_tx, cancel_rx) = watch::channel(false);
    runtime
        .spawn(async move {
            tokio::select! {
                () = cancellation.cancelled() => {
                    let _ = cancel_tx.send(true);
                }
                () = cancel_tx.closed() => {}
            }
        })
        .map_err(|_| {
            SlskdError::unavailable(
                UnavailableReason::HelperNotRunning,
                "The sync engine runtime has shut down.",
            )
        })?;

    HttpSlskd::new(HttpSlskdConfig::new(base_url, api_key, cancel_rx))
}

// ---------------------------------------------------------------------------------------------
// Phase 5: the pipeline, transfers, delivery and scheduler services of the built-in engine.
//
// The services exist only while the built-in engine is on. `startup` with the switch on and
// `set_built_in_engine(true)` build them on `EngineRuntime`; `set_built_in_engine(false)` and
// `stop_for_quit` shut the scheduler down (closing the run in progress and sweeping owned slskd
// searches) before the slskd helper stops. With the switch off nothing below runs: no service,
// no scheduler task, no power observer, and `engine.log` stays inactive, so no file is written.
// ---------------------------------------------------------------------------------------------

/// How long quitting or switching the engine off waits for `Scheduler::shutdown`, which waits up
/// to `SHUTDOWN_GRACE` three times (the run, the search sweep, and one event).
const SCHEDULER_SHUTDOWN_WAIT: Duration = Duration::from_secs(35);

/// How long quitting waits for the coalescing event observer to send what is pending.
const EVENT_FLUSH_WAIT: Duration = Duration::from_secs(2);

/// How long stopping waits for the scheduler task to end after its shutdown returned.
const SCHEDULER_TASK_WAIT: Duration = Duration::from_secs(2);

/// Ports used only to render `slskd.yml` for comparing share lists; they are never bound.
const SHARE_RENDER_WEB_PORT: u16 = 50_401;
const SHARE_RENDER_LISTEN_PORT: u16 = 50_402;

/// Where the engine's slskd port comes from.
pub enum EngineSlskd {
    /// The supervised slskd helper, reached through its current loopback endpoint.
    Supervised,
    /// A given port, for tests that run the real wiring on `InMemorySlskd`.
    Given(Arc<dyn Slskd>),
}

/// Everything the Phase 5 services are built from each time the built-in engine starts.
pub struct EngineWiring {
    pub app_paths: AppPaths,
    pub db: Arc<AppDb>,
    pub settings: SettingsStore,
    pub song_store: SongStore,
    pub lifecycle: SongLifecycle,
    pub sources: Sources,
    pub clock: Arc<dyn Clock>,
    pub slskd: EngineSlskd,
    /// The engine's one search gate, shared with `ManualSearchService::with_search_gate`.
    pub search_gate: SearchGate,
    /// The observer that reaches the webview; the services wrap it in a
    /// `CoalescingSyncEventObserver`.
    pub events: Arc<dyn SyncEventObserver>,
    pub rescan: Arc<dyn LibraryRescanTrigger>,
    pub power: Arc<dyn PowerNotifications>,
    /// `engine.log`, activated when the engine starts and deactivated when it is switched off.
    pub engine_log: Option<EngineLogSink>,
    pub readiness: Arc<EngineReadiness>,
    pub time_zone: ScheduleTimeZone,
    pub intervals: SchedulerIntervals,
    /// The pacing of each pipeline run, the login wait before its first search included.
    pub pipeline_pacing: PipelinePacingConfig,
    /// Whether macOS opened this app at login. The engine's start line repeats it, so `engine.log`
    /// shows the owner whether a login launch found the login item flag.
    pub(crate) launch_origin: LaunchOrigin,
}

/// The running services, built by [`ControllerInner::start_engine_services`].
struct EngineServices {
    scheduler: Scheduler,
    activity: ActivityService,
    downloads: DownloadsService,
    delivery: DeliveryService,
    events: Arc<CoalescingSyncEventObserver>,
    power: PowerEventSender,
    power_subscription: Mutex<Option<PowerSubscription>>,
    scheduler_task: Mutex<Option<JoinHandle<()>>>,
}

/// The services the Phase 5 IPC commands call, cloned out of the running engine.
#[derive(Clone)]
pub struct RunningEngine {
    pub scheduler: Scheduler,
    pub activity: ActivityService,
    pub downloads: DownloadsService,
}

/// Why [`SyncEngineController::check_folder_rename`] refused a top-level dest folder rename.
/// `Display` gives the words the folder tree shows.
#[derive(Debug)]
pub enum FolderRenameRefused {
    /// The sync engine refused `new_name`.
    Refused {
        new_name: String,
        refusal: DestFolderRenameRefusal,
    },
    /// The source folders could not be read, so the rename is not allowed.
    CheckFailed(SourceError),
}

impl fmt::Display for FolderRenameRefused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused { new_name, refusal } => {
                f.write_str(&rename_refusal_message(new_name, refusal))
            }
            Self::CheckFailed(source) => write!(f, "Could not check the source folders: {source}"),
        }
    }
}

impl Error for FolderRenameRefused {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::CheckFailed(source) => Some(source),
            Self::Refused { .. } => None,
        }
    }
}

/// `slskd.yml`'s share list as the supervisor would render it, compared before and after a
/// library root change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedShares(Result<Vec<String>, String>);

/// Run `future` on `runtime` and wait up to `timeout` for its output from any thread. `None` when
/// the runtime is gone or the wait ran out.
fn wait_on_runtime<F>(runtime: &EngineRuntime, future: F, timeout: Duration) -> Option<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (tx, rx) = std::sync::mpsc::channel();
    runtime
        .spawn(async move {
            let _ = tx.send(future.await);
        })
        .ok()?;
    rx.recv_timeout(timeout).ok()
}

fn ensure_dir(path: &Path) -> Result<(), SyncEngineControlError> {
    std::fs::create_dir_all(path).map_err(|source| SyncEngineControlError::Io {
        op: "create folder",
        path: path.to_path_buf(),
        source,
    })
}

/// `Ok(())` when the configured dest root holds the recorded dest sentinel.
fn check_dest(roots: &LibraryRoots) -> Result<(), String> {
    let Some(dest) = roots.dest.as_ref() else {
        return Err("no dest root is set".to_string());
    };
    let Some(uuid) = dest.sentinel_uuid.as_ref() else {
        return Err("no dest sentinel UUID is recorded".to_string());
    };
    if is_dest_available(&dest.path, uuid) {
        Ok(())
    } else {
        Err("dest root or its sentinel is missing or names another volume".to_string())
    }
}

fn render_shares(app_paths: &AppPaths, roots: &LibraryRoots) -> RenderedShares {
    let ports = SlskdWebPort::new(SHARE_RENDER_WEB_PORT)
        .and_then(|web| {
            SoulseekListenPort::new(SHARE_RENDER_LISTEN_PORT)
                .and_then(|listen| SlskdPorts::new(web, listen))
        })
        .map_err(|err| err.to_string());
    let rendered = ports
        .and_then(|ports| {
            render_slskd_config(app_paths, roots, None, ports).map_err(|err| err.to_string())
        })
        .map(|yaml| {
            yaml.lines()
                .skip_while(|line| *line != "shares:")
                .skip(1)
                .take_while(|line| !line.trim().is_empty())
                .map(str::to_string)
                .collect()
        });
    RenderedShares(rendered)
}

fn trigger_to_run_now(outcome: TriggerOutcome) -> RunNowOutcome {
    match outcome {
        TriggerOutcome::Started => RunNowOutcome::Started,
        TriggerOutcome::AlreadyRunning => RunNowOutcome::AlreadyRunning,
        TriggerOutcome::Deferred => RunNowOutcome::Deferred,
        TriggerOutcome::Paused => RunNowOutcome::Paused,
    }
}

fn rename_refusal_message(new_name: &str, refusal: &DestFolderRenameRefusal) -> String {
    match refusal {
        DestFolderRenameRefusal::Reserved { name } => format!(
            "\"{name}\" is reserved for the sync engine. Choose another folder name."
        ),
        DestFolderRenameRefusal::CollidesWithSource {
            source_name,
            soft_deleted: false,
        } => format!(
            "The source \"{source_name}\" already uses the folder name \"{new_name}\". Choose another folder name."
        ),
        DestFolderRenameRefusal::CollidesWithSource {
            source_name,
            soft_deleted: true,
        } => format!(
            "The deleted source \"{source_name}\" still owns the folder name \"{new_name}\". Choose another folder name."
        ),
        DestFolderRenameRefusal::Invalid { reason } => {
            format!("\"{new_name}\" is not a valid source folder name: {reason}")
        }
    }
}

impl<S: SlskdHelperSupervisor + 'static> ControllerInner<S> {
    fn wiring(&self) -> Option<&EngineWiring> {
        self.engine.get()
    }

    fn running_services(&self) -> Option<Arc<EngineServices>> {
        match self.services.lock() {
            Ok(guard) => guard.clone(),
            Err(poison) => poison.into_inner().clone(),
        }
    }

    fn switch_is_on(&self) -> bool {
        self.engine_settings
            .load()
            .map(|settings| settings.built_in_engine)
            .unwrap_or(false)
    }

    fn supervised_slskd(self: &Arc<Self>) -> Arc<SupervisedSlskd<S>> {
        Arc::clone(self.supervised_slskd.get_or_init(|| {
            Arc::new(SupervisedSlskd {
                inner: Arc::downgrade(self),
                cached: Mutex::new(None),
            })
        }))
    }

    fn engine_slskd(self: &Arc<Self>, wiring: &EngineWiring) -> Arc<dyn Slskd> {
        match &wiring.slskd {
            EngineSlskd::Supervised => self.supervised_slskd(),
            EngineSlskd::Given(slskd) => Arc::clone(slskd),
        }
    }

    fn activate_engine_log(&self) {
        if let Some(sink) = self.wiring().and_then(|wiring| wiring.engine_log.as_ref()) {
            if let Err(err) = sink.set_active(true) {
                // Reported on stdout only: the engine starts without engine.log.
                tracing::warn!(target: "soulsync_desktop_lib", "engine.log could not be opened: {err}");
            }
        }
    }

    fn deactivate_engine_log(&self) {
        if let Some(sink) = self.wiring().and_then(|wiring| wiring.engine_log.as_ref()) {
            sink.flush();
            if let Err(err) = sink.set_active(false) {
                tracing::warn!(target: "soulsync_desktop_lib", "engine.log could not be closed: {err}");
            }
        }
    }

    fn flush_engine_log(&self) {
        if let Some(sink) = self.wiring().and_then(|wiring| wiring.engine_log.as_ref()) {
            sink.flush();
        }
    }

    /// Build the services, spawn `Scheduler::run`, subscribe to sleep and wake, and log the dest
    /// readiness line. Does nothing when no wiring is attached or the services already run.
    fn start_engine_services(self: &Arc<Self>) {
        let Some(wiring) = self.wiring() else {
            return;
        };
        let mut guard = match self.services.lock() {
            Ok(guard) => guard,
            Err(poison) => poison.into_inner(),
        };
        if guard.is_some() || self.shutting_down.load(Ordering::SeqCst) {
            return;
        }
        tracing::info!("built-in engine starting");
        // `login_item::this_launch_origin` logged this before engine.log took lines: repeat it so
        // the owner can read the result of a login launch in engine.log.
        tracing::info!(
            "{}",
            crate::login_item::launch_origin_line(wiring.launch_origin)
        );
        self.report_dest_readiness(wiring);
        match self.build_engine_services(wiring) {
            Ok(services) => {
                tracing::info!("sync engine services started");
                *guard = Some(Arc::new(services));
            }
            Err(err) => {
                tracing::error!(cause = %err, "sync engine services failed to start");
            }
        }
    }

    fn report_dest_readiness(&self, wiring: &EngineWiring) {
        let check = || {
            wiring
                .settings
                .library_roots()
                .map_err(|err| err.to_string())
                .and_then(|roots| check_dest(&roots))
        };
        let checked = match self.status_store.record_dest_check(check, Clone::clone) {
            Ok(checked) => checked,
            Err(err) => {
                tracing::warn!(cause = %err, "could not record dest availability");
                check()
            }
        };
        wiring.readiness.engine_started(&checked);
    }

    fn build_engine_services(
        self: &Arc<Self>,
        wiring: &EngineWiring,
    ) -> Result<EngineServices, SyncEngineControlError> {
        // The same folders `slskd.yml` names, read from the setting at the same engine start.
        let download_dir = self.engine_settings.download_dir()?;
        let slskd_paths = SlskdPaths::from_app_paths(&wiring.app_paths)
            .and_then(|paths| paths.with_downloads_dir(download_dir.as_deref()))
            .map_err(SyncEngineControlError::DownloadsFolder)?;
        ensure_dir(slskd_paths.downloads_dir())?;
        ensure_dir(slskd_paths.incomplete_dir())?;
        let downloads_root = StagingRoot::open(slskd_paths.downloads_dir())
            .map_err(SyncEngineControlError::Staging)?;
        let incomplete_root = StagingRoot::open(slskd_paths.incomplete_dir())
            .map_err(SyncEngineControlError::Staging)?;
        let staging_index = StagingIndex::new(downloads_root, Some(incomplete_root));

        let clock = Arc::clone(&wiring.clock);
        let coalescing = Arc::new(CoalescingSyncEventObserver::new(
            Arc::clone(&wiring.events),
            Arc::clone(&clock),
            pacing::SYNC_EVENT_COALESCE_WINDOW,
        ));
        let events: Arc<dyn SyncEventObserver> = coalescing.clone();
        let slskd = self.engine_slskd(wiring);

        let transfers = TransfersService::new(TransfersDeps {
            slskd: Arc::clone(&slskd),
            lifecycle: wiring.lifecycle.clone(),
            staging: staging_index.clone(),
            clock: Arc::clone(&clock),
            events: Arc::clone(&events),
            poll_interval: pacing::ACTIVE_POLL_INTERVAL,
            search_gate: wiring.search_gate.clone(),
        });
        let delivery = DeliveryService::new(DeliveryDeps {
            db: Arc::clone(&wiring.db),
            lifecycle: wiring.lifecycle.clone(),
            sources: wiring.sources.clone(),
            settings: wiring.settings.clone(),
            status: Arc::clone(&self.status_store),
            staging: staging_index.clone(),
            rescan: Arc::clone(&wiring.rescan),
            events: Arc::clone(&events),
            clock: Arc::clone(&clock),
        });
        let downloads = DownloadsService::new(DownloadsDeps {
            slskd: Arc::clone(&slskd),
            lifecycle: wiring.lifecycle.clone(),
            staging: staging_index,
            events: Arc::clone(&events),
        });
        let pipeline = Pipeline::new(PipelineDeps {
            slskd: Arc::clone(&slskd),
            sources: wiring.sources.clone(),
            lifecycle: wiring.lifecycle.clone(),
            transfers,
            delivery: delivery.clone(),
            status: Arc::clone(&self.status_store),
            events: Arc::clone(&events),
            clock: Arc::clone(&clock),
            pacing: wiring.pipeline_pacing,
            search_gate: wiring.search_gate.clone(),
        });
        let (power_source, power_sender) = ChannelPowerSource::new();
        let scheduler = Scheduler::new(SchedulerDeps {
            runner: Arc::new(pipeline),
            slskd,
            power: Arc::new(power_source),
            clock,
            settings: self.engine_settings.clone(),
            status: Arc::clone(&self.status_store),
            lifecycle: wiring.lifecycle.clone(),
            events,
            time_zone: wiring.time_zone,
            intervals: wiring.intervals,
        });
        let activity = ActivityService::new(
            scheduler.clone(),
            wiring.song_store.clone(),
            self.engine_settings.clone(),
            Arc::clone(&self.status_store),
        );

        let loop_scheduler = scheduler.clone();
        let scheduler_task = self.runtime.spawn(async move {
            match loop_scheduler.run().await {
                Ok(exit) => tracing::info!(exit = ?exit, "scheduler stopped"),
                Err(err) => tracing::error!(cause = %err, "scheduler stopped with an error"),
            }
        })?;

        let power_subscription = match wiring.power.subscribe(power_sender.clone()) {
            Ok(subscription) => Some(subscription),
            Err(err) => {
                tracing::warn!(cause = %err, "sleep and wake notifications unavailable");
                None
            }
        };

        Ok(EngineServices {
            scheduler,
            activity,
            downloads,
            delivery,
            events: coalescing,
            power: power_sender,
            power_subscription: Mutex::new(power_subscription),
            scheduler_task: Mutex::new(Some(scheduler_task)),
        })
    }

    /// Shut the scheduler down (it closes the run in progress as `interrupted` and sweeps owned
    /// slskd searches), send pending events, and drop the power observers. Runs before the slskd
    /// helper stops. Does nothing when the services are not running.
    fn stop_engine_services(&self) -> bool {
        let services = match self.services.lock() {
            Ok(mut guard) => guard.take(),
            Err(poison) => poison.into_inner().take(),
        };
        let Some(services) = services else {
            return false;
        };
        let scheduler = services.scheduler.clone();
        match wait_on_runtime(
            &self.runtime,
            async move { scheduler.shutdown().await },
            SCHEDULER_SHUTDOWN_WAIT,
        ) {
            Some(Ok(outcome)) => tracing::info!(
                run_was_active = outcome.run_was_active,
                runs_marked_interrupted = outcome.runs_marked_interrupted,
                searches_cleaned = outcome.searches_cleaned,
                "scheduler shut down"
            ),
            Some(Err(err)) => tracing::warn!(cause = %err, "scheduler shutdown failed"),
            None => tracing::warn!(
                "scheduler shutdown did not finish within {}s",
                SCHEDULER_SHUTDOWN_WAIT.as_secs()
            ),
        }
        let events = Arc::clone(&services.events);
        match wait_on_runtime(
            &self.runtime,
            async move { events.flush().await },
            EVENT_FLUSH_WAIT,
        ) {
            Some(Ok(())) => {}
            Some(Err(err)) => tracing::warn!(cause = %err, "sync events not flushed"),
            None => tracing::warn!("sync event flush did not finish in time"),
        }
        let subscription = match services.power_subscription.lock() {
            Ok(mut guard) => guard.take(),
            Err(poison) => poison.into_inner().take(),
        };
        drop(subscription);
        let task = match services.scheduler_task.lock() {
            Ok(mut guard) => guard.take(),
            Err(poison) => poison.into_inner().take(),
        };
        if let Some(task) = task {
            if !wait_for_task_end(&task, SCHEDULER_TASK_WAIT) {
                task.abort();
            }
        }
        tracing::info!("sync engine services stopped");
        true
    }
}

impl<S: SlskdHelperSupervisor + 'static> SyncEngineController<S> {
    /// Attach what the Phase 5 services are built from. Call once, before [`Self::startup`].
    pub fn attach_engine(&self, wiring: EngineWiring) -> Result<(), SyncEngineControlError> {
        self.inner
            .engine
            .set(wiring)
            .map_err(|_| SyncEngineControlError::EngineAlreadyAttached)
    }

    /// The running services for the Phase 5 IPC commands, or
    /// [`SyncEngineControlError::EngineNotRunning`].
    pub fn running_engine(&self) -> Result<RunningEngine, SyncEngineControlError> {
        let services = self
            .inner
            .running_services()
            .ok_or(SyncEngineControlError::EngineNotRunning)?;
        Ok(RunningEngine {
            scheduler: services.scheduler.clone(),
            activity: services.activity.clone(),
            downloads: services.downloads.clone(),
        })
    }

    /// `true` while the Phase 5 services run.
    pub fn engine_services_running(&self) -> bool {
        self.inner.running_services().is_some()
    }

    /// `soulsync run-now`: ask the scheduler for a run with [`RunTrigger::RunNow`].
    pub fn run_now(&self) -> Result<RunNowOutcome, SyncEngineControlError> {
        if !self.inner.switch_is_on() {
            return Ok(RunNowOutcome::EngineOff);
        }
        let engine = self.running_engine()?;
        Ok(trigger_to_run_now(
            engine.activity.trigger_pipeline(RunTrigger::RunNow)?,
        ))
    }

    /// Pause or resume the running engine, as a sleep and a wake do (the tray menu's Pause and
    /// Resume). Returns the engine status after the change. While the built-in engine is off, or
    /// its services are still starting or failed to start, nothing changes and the answer is
    /// [`SyncEngineControlError::EngineNotRunning`]. Switching the engine off and on again starts
    /// it unpaused.
    pub fn set_paused(&self, paused: bool) -> Result<EngineStatus, SyncEngineControlError> {
        let services = self
            .inner
            .running_services()
            .ok_or(SyncEngineControlError::EngineNotRunning)?;
        services.scheduler.set_paused(paused)?;
        Ok(self.inner.status_store.snapshot()?)
    }

    /// Hand a sleep or wake to the scheduler through the same [`PowerEventSender`] the macOS
    /// observers use. Used by the debug `simulate_power_event` command and the `dev_drive` ops.
    pub fn handle_power_event(&self, event: PowerEvent) -> Result<(), SyncEngineControlError> {
        let services = self
            .inner
            .running_services()
            .ok_or(SyncEngineControlError::EngineNotRunning)?;
        crate::power::forward_power_event(&services.power, event, "simulated");
        Ok(())
    }

    /// Follow a top-level dest folder rename into its source. Called by the library observer
    /// after the rename committed. Does nothing unless the change has folder renames, the
    /// built-in engine is on, and its services run. Never panics; every error is logged.
    pub fn forward_library_change(&self, change: &LibraryChange) {
        if change.folder_renames.is_empty() {
            return;
        }
        let Some(services) = self.inner.running_services() else {
            return;
        };
        if !self.inner.switch_is_on() {
            return;
        }
        match services.delivery.handle_library_change(change) {
            Ok(applied) if !applied.updated_sources.is_empty() => tracing::info!(
                sources = ?applied.updated_sources,
                "source folders follow a dest folder rename"
            ),
            Ok(_) => {}
            Err(err) => tracing::error!(cause = %err, "source folder rename not recorded"),
        }
    }

    /// Check a folder rename before it runs. Only while the built-in engine is on, and only for a
    /// folder directly under the dest root: refuse `Unsorted`, `YYYY-MM`, invalid names, and a
    /// name another source's folder uses (soft-deleted sources included). Every other rename,
    /// and every rename while the switch is off, passes untouched.
    pub fn check_folder_rename(
        &self,
        location: &ResolvedFolderLocation,
        new_name: &str,
    ) -> Result<(), FolderRenameRefused> {
        if !self.inner.switch_is_on()
            || location.root_kind != LibraryRootKind::Dest
            || !location.is_top_level_dest_folder
        {
            return Ok(());
        }
        let Some(wiring) = self.inner.wiring() else {
            return Ok(());
        };
        let request = DestFolderRenameRequest {
            old_name: location.rel_path.clone(),
            new_name: new_name.to_string(),
        };
        match wiring.sources.validate_dest_folder_rename(&request) {
            Ok(DestFolderRenameCheck::Allowed) => Ok(()),
            Ok(DestFolderRenameCheck::Refused(refusal)) => Err(FolderRenameRefused::Refused {
                new_name: new_name.to_string(),
                refusal,
            }),
            Err(err) => Err(FolderRenameRefused::CheckFailed(err)),
        }
    }

    /// `true` when a folder rename may need [`Self::check_folder_rename`]: the switch is on.
    pub fn guards_folder_renames(&self) -> bool {
        self.inner.switch_is_on() && self.inner.wiring().is_some()
    }

    /// The share list before a library root change, or `None` while the switch is off, so the
    /// change then does nothing more.
    pub fn shares_before_root_change(&self) -> Option<RenderedShares> {
        if !self.inner.switch_is_on() {
            return None;
        }
        let wiring = self.inner.wiring()?;
        let roots = wiring.settings.library_roots().ok()?;
        Some(render_shares(&wiring.app_paths, &roots))
    }

    /// After a library root change while the engine is on: refresh the dest availability in
    /// `EngineStatus`, and restart the slskd helper when it runs and its rendered share list
    /// changed, so `slskd.yml` shares the new roots at once.
    pub fn library_roots_changed(
        &self,
        before: RenderedShares,
    ) -> Result<bool, SyncEngineControlError> {
        let Some(wiring) = self.inner.wiring() else {
            return Ok(false);
        };
        let roots = wiring.settings.library_roots()?;
        // The outcome lives in EngineStatus; a missing dest root does not stop the share check.
        let _dest = self
            .inner
            .status_store
            .record_dest_check(|| check_dest(&roots), Clone::clone)?;
        let after = render_shares(&wiring.app_paths, &roots);
        if after == before {
            return Ok(false);
        }
        let _guard = self
            .inner
            .lifecycle_lock
            .lock()
            .map_err(|_| SyncEngineControlError::LockPoisoned)?;
        if self.inner.shutting_down.load(Ordering::SeqCst)
            || !self.inner.switch_is_on()
            || !self.inner.supervisor.is_running()
        {
            return Ok(false);
        }
        tracing::info!("library roots changed the slskd share list; restarting the slskd helper");
        self.inner.generation.fetch_add(1, Ordering::SeqCst);
        self.inner
            .supervisor
            .restart()
            .map_err(|err| self.inner.record_supervisor_error(err))?;
        Ok(true)
    }

    /// The engine's slskd port for a manual search command, after the same checks
    /// [`Self::slskd_client`] makes: the switch is on and the helper is logged in.
    pub fn manual_search_slskd(&self) -> Result<Arc<dyn Slskd>, SlskdError> {
        self.require_built_in_engine()?;
        if let Some(EngineSlskd::Given(slskd)) = self.inner.wiring().map(|wiring| &wiring.slskd) {
            return Ok(Arc::clone(slskd));
        }
        let supervised = self.inner.supervised_slskd();
        supervised.current()?;
        Ok(supervised)
    }
}

/// The engine's [`Slskd`] over the supervised helper. Each call resolves the helper's current
/// endpoint, so a restart with a new port or API key is followed, and fails with the typed
/// refusal while the helper is not logged in. One [`HttpSlskd`] is kept per endpoint so its
/// owned-search registry survives between calls for `cleanup_owned_searches`.
struct SupervisedSlskd<S> {
    inner: Weak<ControllerInner<S>>,
    cached: Mutex<Option<CachedSlskdClient>>,
}

struct CachedSlskdClient {
    base_url: String,
    cancellation: ShutdownSignal,
    client: Arc<HttpSlskd>,
}

impl<S: SlskdHelperSupervisor> SupervisedSlskd<S> {
    fn current(&self) -> Result<Arc<HttpSlskd>, SlskdError> {
        let inner = self.inner.upgrade().ok_or_else(|| {
            SlskdError::unavailable(
                UnavailableReason::HelperNotRunning,
                "The sync engine has shut down.",
            )
        })?;
        let endpoint = inner.resolve_slskd_endpoint()?;
        let mut cached = self.cached.lock().map_err(|_| SlskdError::LockPoisoned)?;
        if let Some(entry) = cached.as_ref() {
            if entry.base_url == endpoint.base_url() && !entry.cancellation.is_cancelled() {
                return Ok(Arc::clone(&entry.client));
            }
        }
        let client = Arc::new(build_supervised_slskd_client(
            &inner.runtime,
            endpoint.base_url(),
            endpoint.api_key().clone(),
            endpoint.cancellation(),
        )?);
        *cached = Some(CachedSlskdClient {
            base_url: endpoint.base_url().to_string(),
            cancellation: endpoint.cancellation(),
            client: Arc::clone(&client),
        });
        Ok(client)
    }

    fn cached_client(&self) -> Option<Arc<HttpSlskd>> {
        self.cached
            .lock()
            .ok()
            .and_then(|cached| cached.as_ref().map(|entry| Arc::clone(&entry.client)))
    }
}

impl<S: SlskdHelperSupervisor + 'static> Slskd for SupervisedSlskd<S> {
    fn server_state(&self) -> SlskdFuture<'_, ServerState> {
        Box::pin(async move { self.current()?.server_state().await })
    }

    fn ensure_ready(&self) -> SlskdFuture<'_, ServerState> {
        Box::pin(async move { self.current()?.ensure_ready().await })
    }

    fn start_search<'a>(
        &'a self,
        query: &'a str,
        options: SearchOptions,
    ) -> SlskdFuture<'a, StartedSearch> {
        Box::pin(async move { self.current()?.start_search(query, options).await })
    }

    fn finish_search<'a>(
        &'a self,
        started: StartedSearch,
        options: SearchOptions,
    ) -> SlskdFuture<'a, Vec<SearchResponse>> {
        Box::pin(async move { self.current()?.finish_search(started, options).await })
    }

    fn search<'a>(
        &'a self,
        query: &'a str,
        options: SearchOptions,
    ) -> SlskdFuture<'a, Vec<SearchResponse>> {
        Box::pin(async move { self.current()?.search(query, options).await })
    }

    fn delete_search<'a>(&'a self, search_id: &'a SearchId) -> SlskdFuture<'a, ()> {
        Box::pin(async move { self.current()?.delete_search(search_id).await })
    }

    /// Sweeps the searches of the client in use, even while the helper is not logged in, since
    /// that client holds the owned-search registry.
    fn cleanup_owned_searches(&self) -> SlskdFuture<'_, usize> {
        Box::pin(async move {
            match self.cached_client() {
                Some(client) => client.cleanup_owned_searches().await,
                None => Ok(0),
            }
        })
    }

    fn browse<'a>(
        &'a self,
        username: &'a PeerUsername,
        timeout: Duration,
    ) -> SlskdFuture<'a, BrowseResponse> {
        Box::pin(async move { self.current()?.browse(username, timeout).await })
    }

    fn browse_directory<'a>(
        &'a self,
        username: &'a PeerUsername,
        directory: &'a RemoteDirectory,
        timeout: Duration,
    ) -> SlskdFuture<'a, Vec<BrowseFile>> {
        Box::pin(async move {
            self.current()?
                .browse_directory(username, directory, timeout)
                .await
        })
    }

    fn enqueue<'a>(
        &'a self,
        username: &'a PeerUsername,
        files: &'a [EnqueueFileRequest],
    ) -> SlskdFuture<'a, EnqueueOutcome> {
        Box::pin(async move { self.current()?.enqueue(username, files).await })
    }

    fn get_downloads(&self, include_removed: bool) -> SlskdFuture<'_, Vec<DownloadTransfer>> {
        Box::pin(async move { self.current()?.get_downloads(include_removed).await })
    }

    fn count_active_downloads(&self) -> SlskdFuture<'_, usize> {
        Box::pin(async move { self.current()?.count_active_downloads().await })
    }

    fn remove_download<'a>(
        &'a self,
        username: &'a PeerUsername,
        transfer_id: &'a TransferId,
        remove: bool,
    ) -> SlskdFuture<'a, ()> {
        Box::pin(async move {
            self.current()?
                .remove_download(username, transfer_id, remove)
                .await
        })
    }
}

// ---------------------------------------------------------------------------------------------
// engine.log
// ---------------------------------------------------------------------------------------------

/// The `engine.log` writer slot. Tracing is set up before the data folder is known, so the layer
/// writes through this sink, which drops every line until [`Self::attach`] gives it the
/// [`RotatingFileWriter`] for `<data folder>/logs/engine.log`, and the writer itself drops lines
/// until the engine activates it.
#[derive(Clone, Default)]
pub struct EngineLogSink {
    writer: Arc<OnceLock<RotatingFileWriter>>,
}

impl EngineLogSink {
    pub fn new() -> Self {
        Self::default()
    }

    /// Route lines to `writer`. A second call keeps the first writer.
    pub fn attach(&self, writer: RotatingFileWriter) -> bool {
        self.writer.set(writer).is_ok()
    }

    fn set_active(&self, active: bool) -> Result<(), SyncEngineControlError> {
        match self.writer.get() {
            Some(writer) => writer
                .set_active(active)
                .map_err(SyncEngineControlError::EngineLog),
            None => Ok(()),
        }
    }

    fn flush(&self) {
        if let Some(writer) = self.writer.get() {
            let mut writer = writer.clone();
            if let Err(err) = io::Write::flush(&mut writer) {
                tracing::warn!(target: "soulsync_desktop_lib", "engine.log flush failed: {err}");
            }
        }
    }
}

/// One line's writer handed out by [`EngineLogSink`].
pub enum EngineLogWriter {
    File(RotatingFileWriter),
    Dropped,
}

impl io::Write for EngineLogWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::File(writer) => writer.write(buf),
            Self::Dropped => Ok(buf.len()),
        }
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        match self {
            Self::File(writer) => writer.write_all(buf),
            Self::Dropped => Ok(()),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::File(writer) => writer.flush(),
            Self::Dropped => Ok(()),
        }
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for EngineLogSink {
    type Writer = EngineLogWriter;

    fn make_writer(&'a self) -> Self::Writer {
        match self.writer.get() {
            Some(writer) => EngineLogWriter::File(writer.clone()),
            None => EngineLogWriter::Dropped,
        }
    }
}

/// Message prefix of the delivery and scheduler lines that repeat on every retry while the dest
/// root is missing.
const DEST_UNAVAILABLE_PREFIX: &str = "dest root unavailable";

/// Message prefix of the scheduler line that repeats on every active tick (10 s) while slskd is
/// not logged in.
const POLL_TICK_FAILED_PREFIX: &str = "poll tick failed";

/// Keeps `engine.log` to one line per outage for the two engine lines that repeat on every retry:
/// - "dest root unavailable": while the dest drive is missing, the scheduler retries startup
///   preparation before every tick and each retry logs the same delivery error. The first passes;
///   the rest are dropped until the dest root is seen available again.
/// - "poll tick failed": while slskd is not logged in (refused, stopped, or reconnecting), every
///   active tick fails the same way. The first passes; the rest are dropped until slskd is seen
///   logged in again.
///
/// Both open again when the built-in engine starts. Standard output keeps every line.
#[derive(Clone, Default)]
pub struct OutageLogGate {
    dest_suppressing: Arc<AtomicBool>,
    tick_suppressing: Arc<AtomicBool>,
}

impl OutageLogGate {
    pub fn new() -> Self {
        Self::default()
    }

    /// `true` when an engine line with `target` and `message` goes to `engine.log`.
    fn admit(&self, target: &str, message: &str) -> bool {
        if !target.starts_with("soulsync_sync") {
            return true;
        }
        let flag = if message.starts_with(DEST_UNAVAILABLE_PREFIX) {
            &self.dest_suppressing
        } else if message.starts_with(POLL_TICK_FAILED_PREFIX) {
            &self.tick_suppressing
        } else {
            return true;
        };
        !flag.swap(true, Ordering::SeqCst)
    }

    fn dest_available(&self) {
        self.dest_suppressing.store(false, Ordering::SeqCst);
    }

    fn slskd_logged_in(&self) {
        self.tick_suppressing.store(false, Ordering::SeqCst);
    }

    fn engine_started(&self) {
        self.dest_available();
        self.slskd_logged_in();
    }
}

/// `true` for every event `engine.log` keeps by target and level: the engine targets at INFO and
/// above.
pub fn engine_log_accepts(metadata: &tracing::Metadata<'_>) -> bool {
    is_engine_log_target(metadata.target()) && *metadata.level() <= tracing::Level::INFO
}

/// The per-layer filter of the `engine.log` layer: [`engine_log_accepts`] plus the
/// [`OutageLogGate`].
pub struct EngineLogFilter {
    gate: OutageLogGate,
}

impl EngineLogFilter {
    pub fn new(gate: OutageLogGate) -> Self {
        Self { gate }
    }
}

struct MessageField(String);

impl tracing::field::Visit for MessageField {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.0 = value.to_string();
        }
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::layer::Filter<S> for EngineLogFilter {
    fn enabled(
        &self,
        metadata: &tracing::Metadata<'_>,
        _cx: &tracing_subscriber::layer::Context<'_, S>,
    ) -> bool {
        engine_log_accepts(metadata)
    }

    fn event_enabled(
        &self,
        event: &tracing::Event<'_>,
        _cx: &tracing_subscriber::layer::Context<'_, S>,
    ) -> bool {
        let mut message = MessageField(String::new());
        event.record(&mut message);
        self.gate.admit(event.metadata().target(), &message.0)
    }
}

/// The readiness lines Phase 6 reads in `engine.log`: `slskd logged in`, `dest root available` or
/// `dest root unavailable`, at engine start and on every change. (`yt-dlp ready` comes from the
/// yt-dlp helper under `soulsync_sync::yt_dlp`.)
pub struct EngineReadiness {
    gate: OutageLogGate,
    state: Mutex<ReadinessState>,
}

#[derive(Default)]
struct ReadinessState {
    dest_available: Option<bool>,
    slskd_logged_in: bool,
}

impl EngineReadiness {
    pub fn new(gate: OutageLogGate) -> Self {
        Self {
            gate,
            state: Mutex::new(ReadinessState::default()),
        }
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, ReadinessState> {
        match self.state.lock() {
            Ok(guard) => guard,
            Err(poison) => poison.into_inner(),
        }
    }

    /// Log the dest readiness line at engine start.
    fn engine_started(&self, dest: &Result<(), String>) {
        self.gate.engine_started();
        self.lock_state().dest_available = Some(dest.is_ok());
        match dest {
            Ok(()) => tracing::info!("dest root available"),
            Err(cause) => tracing::warn!(cause = %cause, "dest root unavailable"),
        }
    }

    /// Follow one engine status change.
    fn observe(&self, status: &EngineStatus) {
        let mut state = self.lock_state();
        if !status.built_in_engine() {
            *state = ReadinessState::default();
            return;
        }
        let logged_in = matches!(status.slskd(), SlskdHelperState::LoggedIn { .. });
        if logged_in && !state.slskd_logged_in {
            self.gate.slskd_logged_in();
            if let SlskdHelperState::LoggedIn { listen_port } = status.slskd() {
                tracing::info!(listen_port = listen_port.get(), "slskd logged in");
            }
        }
        state.slskd_logged_in = logged_in;

        let dest_error = status.errors().iter().find_map(|err| match err {
            EngineError::DestUnavailable { detail } => Some(detail.clone()),
            _ => None,
        });
        let available = dest_error.is_none();
        if let Some(previous) = state.dest_available {
            if previous != available {
                if available {
                    self.gate.dest_available();
                    tracing::info!("dest root available");
                } else {
                    let cause = dest_error.flatten().unwrap_or_default();
                    tracing::warn!(cause = %cause, "dest root unavailable");
                }
                state.dest_available = Some(available);
            }
        }
    }
}

/// [`EngineStatusObserver`] that logs the readiness lines and forwards every change to `inner`.
pub struct ReadinessStatusObserver {
    readiness: Arc<EngineReadiness>,
    inner: Arc<dyn EngineStatusObserver>,
}

impl ReadinessStatusObserver {
    pub fn new(readiness: Arc<EngineReadiness>, inner: Arc<dyn EngineStatusObserver>) -> Self {
        Self { readiness, inner }
    }
}

impl EngineStatusObserver for ReadinessStatusObserver {
    fn changed(&self, status: EngineStatus) {
        self.readiness.observe(&status);
        self.inner.changed(status);
    }
}

// ---------------------------------------------------------------------------------------------
// Dest rescans after delivery
// ---------------------------------------------------------------------------------------------

/// What a dest rescan runs. In the app it is `LibraryState::rescan(Some("dest"))`, which queues
/// analysis and fill-empty writes for the new files.
pub trait DestRescan: Send + Sync {
    fn rescan_dest(&self) -> Result<(), DestRescanError>;
}

/// Why [`DestRescan::rescan_dest`] failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DestRescanError {
    /// `LibraryState::rescan` refused or failed the walk. It reports its cause only as text.
    Library { detail: String },
}

impl fmt::Display for DestRescanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Library { detail } => write!(f, "dest rescan failed: {detail}"),
        }
    }
}

impl Error for DestRescanError {}

impl DestRescan for LibraryState {
    fn rescan_dest(&self) -> Result<(), DestRescanError> {
        self.rescan(Some("dest"))
            .map(|_| ())
            .map_err(|detail| DestRescanError::Library { detail })
    }
}

#[derive(Default)]
struct RescanQueue {
    running: bool,
    pending: bool,
}

/// [`LibraryRescanTrigger`] that runs dest rescans on a thread of its own, one at a time.
/// Requests that arrive while a rescan runs merge into one more rescan after it, so a burst of
/// deliveries costs at most two walks and no delivery waits for a walk.
#[derive(Clone, Default)]
pub struct CoalescingRescanTrigger {
    target: Arc<OnceLock<Weak<dyn DestRescan>>>,
    queue: Arc<Mutex<RescanQueue>>,
}

/// Clears `running` when the rescan thread panics, so later requests start a new thread.
struct RescanRunGuard(Arc<Mutex<RescanQueue>>);

impl Drop for RescanRunGuard {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let mut queue = match self.0.lock() {
                Ok(guard) => guard,
                Err(poison) => poison.into_inner(),
            };
            queue.running = false;
            queue.pending = false;
        }
    }
}

impl CoalescingRescanTrigger {
    pub fn new() -> Self {
        Self::default()
    }

    /// Rescan `target` from now on. The trigger keeps a weak reference, so it never keeps the
    /// library alive. A second call keeps the first target.
    pub fn set_target(&self, target: &Arc<dyn DestRescan>) -> bool {
        self.target.set(Arc::downgrade(target)).is_ok()
    }

    fn lock_queue(&self) -> std::sync::MutexGuard<'_, RescanQueue> {
        match self.queue.lock() {
            Ok(guard) => guard,
            Err(poison) => poison.into_inner(),
        }
    }

    fn request(&self) -> Result<(), soulsync_sync::delivery::RescanError> {
        use soulsync_sync::delivery::RescanError;
        let target =
            self.target
                .get()
                .and_then(Weak::upgrade)
                .ok_or_else(|| RescanError::Unavailable {
                    detail: "the library is not loaded".to_string(),
                })?;
        {
            let mut queue = self.lock_queue();
            if queue.running {
                queue.pending = true;
                return Ok(());
            }
            queue.running = true;
        }
        let queue = Arc::clone(&self.queue);
        let spawned = std::thread::Builder::new()
            .name("soulsync-dest-rescan".to_string())
            .spawn(move || {
                let guard = RescanRunGuard(Arc::clone(&queue));
                loop {
                    if let Err(err) = target.rescan_dest() {
                        tracing::warn!(cause = %err, "dest rescan after delivery failed");
                    }
                    let mut state = match queue.lock() {
                        Ok(state) => state,
                        Err(poison) => poison.into_inner(),
                    };
                    if state.pending {
                        state.pending = false;
                        continue;
                    }
                    // Cleared under the same lock that saw no pending request, so a request
                    // arriving now starts a new thread instead of being lost.
                    state.running = false;
                    break;
                }
                drop(guard);
            });
        if let Err(err) = spawned {
            self.lock_queue().running = false;
            return Err(RescanError::Refused {
                detail: format!("could not start the rescan thread: {err}"),
            });
        }
        Ok(())
    }
}

impl LibraryRescanTrigger for CoalescingRescanTrigger {
    fn request_dest_rescan(&self) -> soulsync_sync::delivery::RescanFuture<'_> {
        Box::pin(async move { self.request() })
    }
}

/// The shell's real Phase 5 wiring over test adapters: `InMemorySlskd` on a `FakeClock`, a temp
/// data folder, a temp dest root with a real dest sentinel, a file-backed `AppDb`, and a fake
/// slskd supervisor that reports logged in. Shared by the `engine_shell` and `commands` tests.
#[cfg(test)]
pub(crate) mod test_engine {
    use super::*;

    use std::num::{NonZeroU16, NonZeroUsize};

    use chrono::DateTime;
    use soulsync_core::app_paths::{DefaultAppDirs, DestRootPath};
    use soulsync_core::dest_sentinel::{adopt_or_create, SentinelOutcome};
    use soulsync_core::secrets::InMemorySecretStore;
    use soulsync_sync::clock::FakeClock;
    use soulsync_sync::delivery::FakeRescanTrigger;
    use soulsync_sync::events::FakeSyncEventObserver;
    use soulsync_sync::runtime::EngineRuntimeConfig;
    use soulsync_sync::slskd::{InMemorySlskd, RemotePath, SearchFile};
    use soulsync_sync::songs::SearchMode;
    use soulsync_sync::sources::{CreateSourceInput, SourceConfig, SourceRecord};
    use soulsync_sync::status::IgnoringEngineStatusObserver;
    use tempfile::TempDir;

    use crate::slskd_supervisor::{ReapOutcome, SlskdSupervisorError, StopOutcome};

    pub(crate) const PEER: &str = "peer one";
    pub(crate) const SIZE: u64 = 1_200_000;

    /// Supervisor fake: `start` reports logged in, and every call is written to the journal.
    /// `stop` also records how many `pipeline_runs` rows were still `running`, so a test can see
    /// that the scheduler had closed its run before slskd stopped.
    pub(crate) struct TestSupervisor {
        status: Arc<EngineStatusStore>,
        store: SongStore,
        running: AtomicBool,
        journal: Arc<Mutex<Vec<String>>>,
    }

    impl TestSupervisor {
        fn record(&self, entry: String) {
            self.journal.lock().expect("journal").push(entry);
        }
    }

    impl SlskdHelperSupervisor for TestSupervisor {
        fn reap_stale_helper(&self) -> Result<ReapOutcome, SlskdSupervisorError> {
            Ok(ReapOutcome::NoPidFile)
        }

        fn start(&self) -> Result<EngineStatus, SlskdSupervisorError> {
            self.record("slskd start".to_string());
            self.running.store(true, Ordering::SeqCst);
            let port = NonZeroU16::new(50_300).expect("port");
            Ok(self
                .status
                .set_slskd_state(SlskdHelperState::LoggedIn { listen_port: port })?)
        }

        fn stop(&self) -> Result<StopOutcome, SlskdSupervisorError> {
            let open_runs = usize::from(
                self.store
                    .get_running_pipeline_run()
                    .expect("running run")
                    .is_some(),
            );
            self.record(format!("slskd stop open_runs={open_runs}"));
            let was_running = self.running.swap(false, Ordering::SeqCst);
            if self.status.snapshot()?.built_in_engine() {
                let _ = self.status.set_slskd_state(SlskdHelperState::Stopped)?;
            }
            Ok(if was_running {
                StopOutcome::StoppedCleanly
            } else {
                StopOutcome::AlreadyStopped
            })
        }

        fn restart(&self) -> Result<EngineStatus, SlskdSupervisorError> {
            self.record("slskd restart".to_string());
            self.running.store(true, Ordering::SeqCst);
            let port = NonZeroU16::new(50_300).expect("port");
            Ok(self
                .status
                .set_slskd_state(SlskdHelperState::LoggedIn { listen_port: port })?)
        }

        fn is_running(&self) -> bool {
            self.running.load(Ordering::SeqCst)
        }
    }

    /// Power notifications fake: records each subscription and when it is dropped.
    #[derive(Default)]
    pub(crate) struct RecordingPower {
        pub(crate) senders: Mutex<Vec<PowerEventSender>>,
        pub(crate) dropped: Arc<std::sync::atomic::AtomicUsize>,
    }

    struct DropCounter(Arc<std::sync::atomic::AtomicUsize>);

    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl RecordingPower {
        pub(crate) fn subscriptions(&self) -> usize {
            self.senders.lock().expect("senders").len()
        }

        pub(crate) fn drops(&self) -> usize {
            self.dropped.load(Ordering::SeqCst)
        }
    }

    impl PowerNotifications for RecordingPower {
        fn subscribe(
            &self,
            sender: PowerEventSender,
        ) -> Result<PowerSubscription, crate::power::PowerObserverError> {
            self.senders.lock().expect("senders").push(sender);
            Ok(PowerSubscription::new(Box::new(DropCounter(Arc::clone(
                &self.dropped,
            )))))
        }
    }

    pub(crate) struct TestEngine {
        pub(crate) _tmp: TempDir,
        pub(crate) data_dir: PathBuf,
        pub(crate) dest: PathBuf,
        pub(crate) share: PathBuf,
        pub(crate) db: Arc<AppDb>,
        pub(crate) settings: SettingsStore,
        pub(crate) engine_settings: EngineSettings,
        pub(crate) store: SongStore,
        pub(crate) lifecycle: SongLifecycle,
        pub(crate) sources: Sources,
        pub(crate) clock: Arc<FakeClock>,
        pub(crate) slskd: Arc<InMemorySlskd>,
        pub(crate) events: Arc<FakeSyncEventObserver>,
        pub(crate) rescan: Arc<FakeRescanTrigger>,
        pub(crate) power: Arc<RecordingPower>,
        pub(crate) status: Arc<EngineStatusStore>,
        pub(crate) runtime: Arc<EngineRuntime>,
        pub(crate) controller: Arc<SyncEngineController<Arc<TestSupervisor>>>,
        pub(crate) journal: Arc<Mutex<Vec<String>>>,
        pub(crate) search_gate: SearchGate,
        local: tokio::runtime::Runtime,
    }

    impl TestEngine {
        pub(crate) fn new() -> Self {
            Self::launched_as(LaunchOrigin::Ordinary)
        }

        /// A test engine whose app launch macOS started as `origin`.
        pub(crate) fn launched_as(origin: LaunchOrigin) -> Self {
            let tmp = tempfile::tempdir().expect("tempdir");
            let root = std::fs::canonicalize(tmp.path()).expect("canonical tempdir");
            let data_dir = root.join("data");
            let dest = root.join("vol").join("MUSIC").join("SoulseekSync");
            let share = root.join("share");
            for dir in [&data_dir, &dest, &share] {
                std::fs::create_dir_all(dir).expect("create folder");
            }
            let db = Arc::new(
                AppDb::open(
                    &data_dir.join("app.db"),
                    &[
                        soulsync_core::core_migrations(),
                        soulsync_sync::sync_migrations(),
                    ],
                )
                .expect("open app db"),
            );
            let settings = SettingsStore::new(Arc::clone(&db));
            let dest_path = DestRootPath::from_path(dest.clone()).expect("dest root path");
            let sentinel = match adopt_or_create(&dest_path).expect("sentinel") {
                SentinelOutcome::Created(sentinel) | SentinelOutcome::Adopted(sentinel) => sentinel,
            };
            settings
                .set_dest_root(&dest_path, &sentinel.volume_uuid)
                .expect("dest root setting");
            let engine_settings =
                EngineSettings::new(settings.clone(), Arc::new(InMemorySecretStore::new()));
            let store = SongStore::new(Arc::clone(&db));
            let lifecycle = SongLifecycle::new(store.clone());
            let sources = Sources::new(Arc::clone(&db), store.clone(), lifecycle.clone());

            let start = DateTime::parse_from_rfc3339("2026-12-08T09:00:00Z")
                .expect("start")
                .with_timezone(&Utc);
            let clock = Arc::new(FakeClock::new(start));
            let dyn_clock: Arc<dyn Clock> = clock.clone();
            let slskd = Arc::new(InMemorySlskd::with_clock(Arc::clone(&dyn_clock)));
            let events = Arc::new(FakeSyncEventObserver::new(Arc::clone(&dyn_clock)));
            let rescan = Arc::new(FakeRescanTrigger::new(Arc::clone(&dyn_clock)));
            let power = Arc::new(RecordingPower::default());
            let journal = Arc::new(Mutex::new(Vec::new()));

            let readiness = Arc::new(EngineReadiness::new(OutageLogGate::new()));
            let status = Arc::new(EngineStatusStore::new_disabled(Arc::new(
                ReadinessStatusObserver::new(
                    Arc::clone(&readiness),
                    Arc::new(IgnoringEngineStatusObserver),
                ),
            )));
            let supervisor = Arc::new(TestSupervisor {
                status: Arc::clone(&status),
                store: store.clone(),
                running: AtomicBool::new(false),
                journal: Arc::clone(&journal),
            });
            let runtime = Arc::new(
                EngineRuntime::with_config(EngineRuntimeConfig {
                    worker_threads: NonZeroUsize::new(2),
                    ..EngineRuntimeConfig::default()
                })
                .expect("engine runtime"),
            );
            let controller = Arc::new(SyncEngineController::new(
                engine_settings.clone(),
                Arc::clone(&status),
                Arc::clone(&supervisor),
                Arc::clone(&runtime),
            ));
            let app_paths = AppPaths::resolve(
                DefaultAppDirs {
                    data_dir: data_dir.clone(),
                    cache_dir: root.join("cache"),
                },
                None,
            );
            let engine_log = EngineLogSink::new();
            engine_log.attach(
                RotatingFileWriter::open(&app_paths.engine_log_path()).expect("engine log path"),
            );
            let search_gate = SearchGate::new(Arc::clone(&dyn_clock));
            controller
                .attach_engine(EngineWiring {
                    app_paths,
                    db: Arc::clone(&db),
                    settings: settings.clone(),
                    song_store: store.clone(),
                    lifecycle: lifecycle.clone(),
                    sources: sources.clone(),
                    clock: dyn_clock,
                    slskd: EngineSlskd::Given(slskd.clone()),
                    search_gate: search_gate.clone(),
                    events: events.clone(),
                    rescan: rescan.clone(),
                    power: power.clone(),
                    engine_log: Some(engine_log),
                    readiness,
                    time_zone: ScheduleTimeZone::Fixed(
                        chrono::FixedOffset::east_opt(0).expect("utc offset"),
                    ),
                    intervals: SchedulerIntervals::default(),
                    // The test clock moves only when a test moves it, so a run's login checks
                    // take no gap here. `tests/pipeline_run.rs` covers the 5 s gap.
                    pipeline_pacing: PipelinePacingConfig {
                        login_check_gap: Duration::ZERO,
                        ..PipelinePacingConfig::default()
                    },
                    launch_origin: origin,
                })
                .expect("attach engine");
            let local = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("local runtime");
            Self {
                _tmp: tmp,
                data_dir,
                dest,
                share,
                db,
                settings,
                engine_settings,
                store,
                lifecycle,
                sources,
                clock,
                slskd,
                events,
                rescan,
                power,
                status,
                runtime,
                controller,
                journal,
                search_gate,
                local,
            }
        }

        pub(crate) fn block_on<F: Future>(&self, future: F) -> F::Output {
            self.local.block_on(future)
        }

        pub(crate) fn journal(&self) -> Vec<String> {
            self.journal.lock().expect("journal").clone()
        }

        pub(crate) fn text_source(&self, name: &str, lines: &[&str]) -> SourceRecord {
            self.block_on(self.sources.create_source_async(CreateSourceInput {
                name: name.to_string(),
                config: SourceConfig::Textfile {
                    mode: SearchMode::Track,
                },
                songs_text: Some(lines.join("\n")),
            }))
            .expect("create text source")
        }

        /// Turn the switch on and start the engine the way the app does at launch.
        pub(crate) fn start_switched_on(&self) {
            self.engine_settings
                .set_built_in_engine(true)
                .expect("switch on");
            self.controller.startup().expect("startup");
            wait_for(
                || {
                    matches!(
                        self.status.snapshot().expect("status").slskd(),
                        SlskdHelperState::LoggedIn { .. }
                    ) && self.controller.engine_services_running()
                },
                "slskd logged in and services running",
            );
        }

        pub(crate) fn engine_log_path(&self) -> PathBuf {
            self.data_dir.join("logs").join("engine.log")
        }

        pub(crate) fn offer_track(&self, artist: &str, title: &str, album: &str) {
            self.slskd
                .set_default_search_responses(vec![track_response(artist, title, album)])
                .expect("search responses");
        }

        /// Finish every active transfer and write its file where slskd 0.26.2 saves it:
        /// `<downloads>/<parent folder>/<name>`.
        pub(crate) fn finish_transfers(&self) -> Vec<PathBuf> {
            self.finish_transfers_into(&self.data_dir.join("slskd").join("downloads"))
        }

        /// [`Self::finish_transfers`] with slskd's `directories.downloads` set to `downloads`.
        pub(crate) fn finish_transfers_into(&self, downloads: &Path) -> Vec<PathBuf> {
            let mut staged = Vec::new();
            for transfer in self.slskd.active_transfers().expect("active transfers") {
                self.slskd
                    .drive_transfer(
                        &transfer.id,
                        soulsync_sync::slskd::TransferStep::State(
                            soulsync_sync::transfers::TransferState::Completed(
                                soulsync_sync::transfers::TransferEnd::Succeeded,
                            ),
                        ),
                    )
                    .expect("finish transfer");
                let mut parts = transfer.filename.as_str().rsplit('\\');
                let name = parts.next().expect("file name").to_string();
                let folder = parts.next().expect("parent folder").to_string();
                let path = downloads.join(folder).join(name);
                std::fs::create_dir_all(path.parent().expect("parent")).expect("staging folder");
                let size = usize::try_from(transfer.size).expect("size");
                let mut bytes = vec![7u8; size];
                bytes[0] = b'A';
                std::fs::write(&path, bytes).expect("staged file");
                staged.push(path);
            }
            staged
        }

        /// Wait until `count` runs have reported finished, as the Activity page sees it:
        /// `pipeline_runs` holds `count` finished rows and `get_activity` shows the pipeline
        /// idle. Return the rows, newest first.
        pub(crate) fn wait_for_finished_runs(
            &self,
            count: usize,
        ) -> Vec<soulsync_sync::songs::PipelineRunRecord> {
            let activity = self.controller.running_engine().expect("engine").activity;
            let mut runs = Vec::new();
            wait_for(
                || {
                    runs = self.store.recent_pipeline_runs(10).expect("runs");
                    let idle = activity.get_activity().expect("activity").pipeline_status
                        == soulsync_sync::scheduler::PipelineStatus::Idle;
                    idle && runs.iter().filter(|run| run.finished_at.is_some()).count() >= count
                },
                "runs reported finished",
            );
            runs
        }
    }

    pub(crate) fn track_remote(artist: &str, title: &str, album: &str) -> String {
        format!(r"@@share\Music\{artist}\{album}\{artist} - {title}.mp3")
    }

    pub(crate) fn track_response(artist: &str, title: &str, album: &str) -> SearchResponse {
        SearchResponse {
            username: PeerUsername::new(PEER).expect("username"),
            token: 1,
            has_free_upload_slot: true,
            upload_speed: 1_000_000,
            queue_length: 0,
            files: vec![SearchFile {
                filename: RemotePath::new(track_remote(artist, title, album)).expect("remote"),
                size: SIZE,
                extension: "mp3".to_string(),
                bit_rate: Some(320),
                bit_depth: None,
                sample_rate: None,
                length: Some(240),
                is_variable_bit_rate: Some(false),
                code: 1,
            }],
            locked_file_count: 0,
        }
    }

    /// Wait for a condition the engine reaches on its own runtime threads. Bounded, so a
    /// regression fails instead of hanging.
    pub(crate) fn wait_for<F: FnMut() -> bool>(mut condition: F, what: &str) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !condition() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::num::NonZeroUsize;
    use std::sync::{mpsc, Condvar};
    use std::time::{Duration, Instant};

    use soulsync_core::app_db::AppDb;
    use soulsync_core::secrets::InMemorySecretStore;
    use soulsync_core::settings::SettingsStore;
    use soulsync_sync::runtime::{EngineRuntime, EngineRuntimeConfig};
    use soulsync_sync::status::{EngineError, EngineStatusObserver, SlskdHelperState};

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum SupervisorCall {
        Reap,
        Start,
        Stop,
        Restart,
    }

    struct CallGate {
        entered: Mutex<Option<mpsc::Sender<()>>>,
        release: Mutex<mpsc::Receiver<()>>,
    }

    struct CallGateControl {
        entered_rx: mpsc::Receiver<()>,
        release_tx: Option<mpsc::Sender<()>>,
    }

    impl CallGateControl {
        fn wait_entered(&self, timeout: Duration) {
            self.entered_rx
                .recv_timeout(timeout)
                .expect("expected background supervisor call to reach gate");
        }

        fn release(&mut self) {
            if let Some(tx) = self.release_tx.take() {
                let _ = tx.send(());
            }
        }
    }

    impl Drop for CallGateControl {
        fn drop(&mut self) {
            self.release();
        }
    }

    fn call_gate() -> (Arc<CallGate>, CallGateControl) {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        (
            Arc::new(CallGate {
                entered: Mutex::new(Some(entered_tx)),
                release: Mutex::new(release_rx),
            }),
            CallGateControl {
                entered_rx,
                release_tx: Some(release_tx),
            },
        )
    }

    impl CallGate {
        fn pause(&self) {
            if let Some(tx) = self.entered.lock().expect("entered lock").take() {
                let _ = tx.send(());
            }
            let _ = self
                .release
                .lock()
                .expect("release lock")
                .recv_timeout(Duration::from_secs(10));
        }
    }

    struct RecordingObserver {
        statuses: Mutex<Vec<EngineStatus>>,
        cvar: Condvar,
    }

    impl RecordingObserver {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                statuses: Mutex::new(Vec::new()),
                cvar: Condvar::new(),
            })
        }

        fn snapshot(&self) -> Vec<EngineStatus> {
            self.statuses.lock().expect("statuses lock").clone()
        }

        fn wait_for<F>(&self, timeout: Duration, mut pred: F) -> EngineStatus
        where
            F: FnMut(&EngineStatus) -> bool,
        {
            let deadline = Instant::now() + timeout;
            let mut guard = self.statuses.lock().expect("statuses lock");
            loop {
                if let Some(found) = guard.iter().rev().find(|s| pred(s)) {
                    return found.clone();
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                assert!(
                    !remaining.is_zero(),
                    "timed out waiting for EngineStatus update; observed={:#?}",
                    *guard
                );
                let (next, _) = self.cvar.wait_timeout(guard, remaining).expect("cvar wait");
                guard = next;
            }
        }
    }

    impl EngineStatusObserver for RecordingObserver {
        fn changed(&self, status: EngineStatus) {
            let mut guard = self.statuses.lock().expect("statuses lock");
            guard.push(status);
            self.cvar.notify_all();
        }
    }

    struct FakeSupervisor {
        status_store: Arc<EngineStatusStore>,
        calls: Mutex<Vec<SupervisorCall>>,
        calls_cvar: Condvar,
        running: AtomicBool,
        start_state: Mutex<SlskdHelperState>,
        start_error: Mutex<Option<String>>,
        reap_error: Mutex<Option<String>>,
        reap_gate: Mutex<Option<Arc<CallGate>>>,
        start_gate: Mutex<Option<Arc<CallGate>>>,
    }

    impl FakeSupervisor {
        fn new(status_store: Arc<EngineStatusStore>) -> Arc<Self> {
            Arc::new(Self {
                status_store,
                calls: Mutex::new(Vec::new()),
                calls_cvar: Condvar::new(),
                running: AtomicBool::new(false),
                start_state: Mutex::new(SlskdHelperState::Starting),
                start_error: Mutex::new(None),
                reap_error: Mutex::new(None),
                reap_gate: Mutex::new(None),
                start_gate: Mutex::new(None),
            })
        }

        fn set_start_state(&self, state: SlskdHelperState) {
            *self.start_state.lock().expect("start_state lock") = state;
        }

        fn set_start_error(&self, detail: Option<&str>) {
            *self.start_error.lock().expect("start_error lock") = detail.map(str::to_string);
        }

        fn set_reap_error(&self, detail: Option<&str>) {
            *self.reap_error.lock().expect("reap_error lock") = detail.map(str::to_string);
        }

        fn block_next_reap(&self) -> CallGateControl {
            let (gate, control) = call_gate();
            *self.reap_gate.lock().expect("reap_gate lock") = Some(gate);
            control
        }

        fn block_next_start(&self) -> CallGateControl {
            let (gate, control) = call_gate();
            *self.start_gate.lock().expect("start_gate lock") = Some(gate);
            control
        }

        fn record_call(&self, call: SupervisorCall) {
            let mut guard = self.calls.lock().expect("calls lock");
            guard.push(call);
            self.calls_cvar.notify_all();
        }

        fn calls(&self) -> Vec<SupervisorCall> {
            self.calls.lock().expect("calls lock").clone()
        }

        fn wait_for_calls<F>(&self, timeout: Duration, mut pred: F)
        where
            F: FnMut(&[SupervisorCall]) -> bool,
        {
            let deadline = Instant::now() + timeout;
            let mut guard = self.calls.lock().expect("calls lock");
            loop {
                if pred(&guard) {
                    return;
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                assert!(
                    !remaining.is_zero(),
                    "timed out waiting for supervisor calls; observed={:?}",
                    *guard
                );
                let (next, _) = self
                    .calls_cvar
                    .wait_timeout(guard, remaining)
                    .expect("cvar wait");
                guard = next;
            }
        }
    }

    impl SlskdHelperSupervisor for FakeSupervisor {
        fn reap_stale_helper(&self) -> Result<ReapOutcome, SlskdSupervisorError> {
            if let Some(gate) = self.reap_gate.lock().expect("reap_gate lock").take() {
                gate.pause();
            }
            self.record_call(SupervisorCall::Reap);
            if let Some(detail) = self.reap_error.lock().expect("reap_error lock").clone() {
                return Err(SlskdSupervisorError::ProcessInspect { pid: 4242, detail });
            }
            Ok(ReapOutcome::NoPidFile)
        }

        fn start(&self) -> Result<EngineStatus, SlskdSupervisorError> {
            if let Some(gate) = self.start_gate.lock().expect("start_gate lock").take() {
                gate.pause();
            }
            self.record_call(SupervisorCall::Start);
            if let Some(detail) = self.start_error.lock().expect("start_error lock").clone() {
                self.running.store(false, Ordering::SeqCst);
                return Err(SlskdSupervisorError::ThreadSpawn(std::io::Error::other(
                    detail,
                )));
            }
            let next_state = self.start_state.lock().expect("start_state lock").clone();
            let becomes_running = matches!(
                next_state,
                SlskdHelperState::Starting
                    | SlskdHelperState::Connecting
                    | SlskdHelperState::Disconnected { .. }
                    | SlskdHelperState::LoggedIn { .. }
                    | SlskdHelperState::Restarting { .. }
            );
            self.running.store(becomes_running, Ordering::SeqCst);
            Ok(self.status_store.set_slskd_state(next_state)?)
        }

        fn stop(&self) -> Result<StopOutcome, SlskdSupervisorError> {
            self.record_call(SupervisorCall::Stop);
            let was_running = self.running.swap(false, Ordering::SeqCst);
            if self.status_store.snapshot()?.built_in_engine() {
                let _ = self
                    .status_store
                    .set_slskd_state(SlskdHelperState::Stopped)?;
            }
            Ok(if was_running {
                StopOutcome::StoppedCleanly
            } else {
                StopOutcome::AlreadyStopped
            })
        }

        fn restart(&self) -> Result<EngineStatus, SlskdSupervisorError> {
            self.record_call(SupervisorCall::Restart);
            let _ = self.running.swap(false, Ordering::SeqCst);
            let next_state = self.start_state.lock().expect("start_state lock").clone();
            let becomes_running = matches!(
                next_state,
                SlskdHelperState::Starting
                    | SlskdHelperState::Connecting
                    | SlskdHelperState::Disconnected { .. }
                    | SlskdHelperState::LoggedIn { .. }
                    | SlskdHelperState::Restarting { .. }
            );
            self.running.store(becomes_running, Ordering::SeqCst);
            Ok(self.status_store.set_slskd_state(next_state)?)
        }

        fn is_running(&self) -> bool {
            self.running.load(Ordering::SeqCst)
        }
    }

    struct TestFixture {
        engine_settings: EngineSettings,
        status_store: Arc<EngineStatusStore>,
        observer: Arc<RecordingObserver>,
        supervisor: Arc<FakeSupervisor>,
        runtime: Arc<EngineRuntime>,
        controller: Arc<SyncEngineController<Arc<FakeSupervisor>>>,
    }

    fn test_runtime() -> Arc<EngineRuntime> {
        Arc::new(
            EngineRuntime::with_config(EngineRuntimeConfig {
                worker_threads: NonZeroUsize::new(2),
                ..EngineRuntimeConfig::default()
            })
            .expect("build test engine runtime"),
        )
    }

    fn fixture() -> TestFixture {
        let db = Arc::new(
            AppDb::open_in_memory(&[soulsync_core::core_migrations()])
                .expect("open in-memory app db"),
        );
        let settings_store = SettingsStore::new(db);
        let secret_store = Arc::new(InMemorySecretStore::new());
        let engine_settings = EngineSettings::new(settings_store, secret_store);
        let observer = RecordingObserver::new();
        let status_store = Arc::new(EngineStatusStore::new_disabled(observer.clone()));
        let supervisor = FakeSupervisor::new(Arc::clone(&status_store));
        let runtime = test_runtime();
        let controller = Arc::new(SyncEngineController::new(
            engine_settings.clone(),
            Arc::clone(&status_store),
            Arc::clone(&supervisor),
            Arc::clone(&runtime),
        ));
        TestFixture {
            engine_settings,
            status_store,
            observer,
            supervisor,
            runtime,
            controller,
        }
    }

    fn wait_until<F: FnMut() -> bool>(timeout: Duration, mut pred: F, what: &str) {
        let deadline = Instant::now() + timeout;
        while !pred() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    #[test]
    fn startup_with_switch_off_returns_immediately_reaps_asynchronously_and_starts_nothing() {
        let f = fixture();
        let mut reap_gate = f.supervisor.block_next_reap();

        let ctrl = Arc::clone(&f.controller);
        let (tx, rx) = mpsc::channel();
        let handle = std::thread::spawn(move || {
            let _ = tx.send(ctrl.startup());
        });

        let status = rx
            .recv_timeout(Duration::from_secs(1))
            .expect("startup with switch off must not block on stale-pid reaping")
            .expect("startup succeeds");
        handle.join().expect("startup caller thread joined");

        assert_eq!(status, EngineStatus::disabled());
        assert!(!f.supervisor.is_running());

        reap_gate.wait_entered(Duration::from_secs(5));
        reap_gate.release();

        f.supervisor
            .wait_for_calls(Duration::from_secs(5), |calls| {
                calls == [SupervisorCall::Reap]
            });
        let _ = f.runtime.shutdown_timeout(Duration::from_secs(2));

        assert_eq!(f.supervisor.calls(), vec![SupervisorCall::Reap]);
        assert!(!f.supervisor.is_running());
        assert!(f.observer.snapshot().is_empty());
    }

    #[test]
    fn startup_with_switch_on_returns_starting_immediately_and_transitions_asynchronously() {
        let f = fixture();
        f.engine_settings
            .set_built_in_engine(true)
            .expect("enable built-in engine before launch");
        let port = std::num::NonZeroU16::new(50341).expect("non-zero port");
        f.supervisor
            .set_start_state(SlskdHelperState::LoggedIn { listen_port: port });
        let mut start_gate = f.supervisor.block_next_start();

        let ctrl = Arc::clone(&f.controller);
        let (tx, rx) = mpsc::channel();
        let handle = std::thread::spawn(move || {
            let _ = tx.send(ctrl.startup());
        });

        let startup_status = rx
            .recv_timeout(Duration::from_secs(1))
            .expect("startup with switch on must return before supervisor.start() finishes")
            .expect("startup succeeds");
        handle.join().expect("startup caller thread joined");

        let starting = EngineStatus::from_slskd(SlskdHelperState::Starting);
        assert_eq!(startup_status, starting);
        assert_eq!(f.status_store.snapshot().expect("snapshot"), starting);

        // Background task reached supervisor.start() on EngineRuntime while still blocked at gate.
        start_gate.wait_entered(Duration::from_secs(5));
        assert_eq!(f.observer.snapshot(), vec![starting.clone()]);

        // Unblock supervisor.start() and verify asynchronous transition to LoggedIn.
        start_gate.release();
        let logged_in = EngineStatus::from_slskd(SlskdHelperState::LoggedIn { listen_port: port });
        let observed = f
            .observer
            .wait_for(Duration::from_secs(5), |status| status == &logged_in);
        assert_eq!(observed, logged_in);
        let _ = f.runtime.shutdown_timeout(Duration::from_secs(2));

        assert_eq!(f.status_store.snapshot().expect("snapshot"), logged_in);
        assert_eq!(f.observer.snapshot(), vec![starting, logged_in]);
        assert_eq!(
            f.supervisor.calls(),
            vec![SupervisorCall::Reap, SupervisorCall::Start]
        );
    }

    #[test]
    fn startup_with_switch_on_reaps_and_reports_refusal_asynchronously() {
        let f = fixture();
        f.engine_settings
            .set_built_in_engine(true)
            .expect("enable built-in engine before launch");
        f.supervisor.set_start_state(SlskdHelperState::Refused {
            reason: EngineError::MissingCredentials,
        });

        let starting = EngineStatus::from_slskd(SlskdHelperState::Starting);
        let status = f.controller.startup().expect("startup when enabled");
        assert_eq!(status, starting);

        let refused = EngineStatus::from_slskd(SlskdHelperState::Refused {
            reason: EngineError::MissingCredentials,
        });
        let final_status = f
            .observer
            .wait_for(Duration::from_secs(5), |s| s == &refused);
        let _ = f.runtime.shutdown_timeout(Duration::from_secs(2));

        assert_eq!(final_status, refused);
        assert_eq!(
            f.supervisor.calls(),
            vec![SupervisorCall::Reap, SupervisorCall::Start]
        );
        assert_eq!(f.status_store.snapshot().expect("snapshot"), refused);
        assert_eq!(f.observer.snapshot(), vec![starting, refused]);
    }

    #[test]
    fn startup_reap_failure_reports_failed_when_enabled_and_stays_disabled_when_off() {
        let disabled = fixture();
        disabled
            .supervisor
            .set_reap_error(Some("proc_pidinfo failed"));
        let status = disabled
            .controller
            .startup()
            .expect("disabled startup returns Disabled immediately");
        assert_eq!(status, EngineStatus::disabled());
        disabled
            .supervisor
            .wait_for_calls(Duration::from_secs(5), |calls| {
                calls == [SupervisorCall::Reap]
            });
        let _ = disabled.runtime.shutdown_timeout(Duration::from_secs(2));
        assert_eq!(disabled.supervisor.calls(), vec![SupervisorCall::Reap]);
        assert_eq!(
            disabled.status_store.snapshot().expect("snapshot"),
            EngineStatus::disabled()
        );

        let enabled = fixture();
        enabled
            .engine_settings
            .set_built_in_engine(true)
            .expect("enable built-in engine");
        enabled
            .supervisor
            .set_reap_error(Some("proc_pidinfo failed"));
        let initial = enabled
            .controller
            .startup()
            .expect("enabled startup returns Starting immediately");
        assert_eq!(
            initial,
            EngineStatus::from_slskd(SlskdHelperState::Starting)
        );

        let failed = enabled.observer.wait_for(Duration::from_secs(5), |s| {
            matches!(s.slskd(), SlskdHelperState::Failed { .. })
        });
        let _ = enabled.runtime.shutdown_timeout(Duration::from_secs(2));
        assert_eq!(enabled.supervisor.calls(), vec![SupervisorCall::Reap]);
        assert!(matches!(
            failed.slskd(),
            SlskdHelperState::Failed {
                reason: EngineError::SlskdUnavailable { detail }
            } if detail.contains("proc_pidinfo failed")
        ));
    }

    #[test]
    fn set_built_in_engine_false_during_startup_reap_cancels_pending_start() {
        let f = fixture();
        f.engine_settings
            .set_built_in_engine(true)
            .expect("enable built-in engine");
        let port = std::num::NonZeroU16::new(50342).expect("non-zero port");
        f.supervisor
            .set_start_state(SlskdHelperState::LoggedIn { listen_port: port });
        let mut reap_gate = f.supervisor.block_next_reap();

        let status = f.controller.startup().expect("startup");
        assert_eq!(status, EngineStatus::from_slskd(SlskdHelperState::Starting));
        reap_gate.wait_entered(Duration::from_secs(5));

        let before_gen = f.controller.lifecycle_generation();
        let ctrl = Arc::clone(&f.controller);
        let disable_thread = std::thread::spawn(move || ctrl.set_built_in_engine(false));

        wait_until(
            Duration::from_secs(5),
            || f.controller.lifecycle_generation() > before_gen,
            "set_built_in_engine(false) to register cancellation",
        );

        reap_gate.release();

        let disabled = disable_thread
            .join()
            .expect("disable thread joined")
            .expect("set_built_in_engine(false) succeeds");
        let _ = f.runtime.shutdown_timeout(Duration::from_secs(2));

        assert_eq!(disabled, EngineStatus::disabled());
        assert_eq!(
            f.controller.engine_status().expect("final status"),
            EngineStatus::disabled()
        );
        assert!(
            !f.controller
                .engine_settings()
                .expect("final settings")
                .built_in_engine
        );
        assert!(!f.supervisor.is_running());
        assert_eq!(
            f.supervisor.calls(),
            vec![SupervisorCall::Reap, SupervisorCall::Stop],
            "supervisor.start() must be skipped once disable arrived during reap"
        );
    }

    #[test]
    fn set_built_in_engine_false_during_startup_start_stops_helper_and_ends_disabled() {
        let f = fixture();
        f.engine_settings
            .set_built_in_engine(true)
            .expect("enable built-in engine");
        let port = std::num::NonZeroU16::new(50343).expect("non-zero port");
        f.supervisor
            .set_start_state(SlskdHelperState::LoggedIn { listen_port: port });
        let mut start_gate = f.supervisor.block_next_start();

        let status = f.controller.startup().expect("startup");
        assert_eq!(status, EngineStatus::from_slskd(SlskdHelperState::Starting));
        start_gate.wait_entered(Duration::from_secs(5));

        let before_gen = f.controller.lifecycle_generation();
        let ctrl = Arc::clone(&f.controller);
        let disable_thread = std::thread::spawn(move || ctrl.set_built_in_engine(false));

        wait_until(
            Duration::from_secs(5),
            || f.controller.lifecycle_generation() > before_gen,
            "set_built_in_engine(false) to wait on lifecycle lock",
        );

        start_gate.release();

        let disabled = disable_thread
            .join()
            .expect("disable thread joined")
            .expect("set_built_in_engine(false) succeeds");
        let _ = f.runtime.shutdown_timeout(Duration::from_secs(2));

        assert_eq!(disabled, EngineStatus::disabled());
        assert_eq!(
            f.controller.engine_status().expect("final status"),
            EngineStatus::disabled()
        );
        assert!(
            !f.controller
                .engine_settings()
                .expect("final settings")
                .built_in_engine
        );
        assert!(!f.supervisor.is_running());
        assert_eq!(
            f.supervisor.calls(),
            vec![
                SupervisorCall::Reap,
                SupervisorCall::Start,
                SupervisorCall::Stop
            ]
        );
    }

    #[test]
    fn stop_for_quit_during_startup_reap_cancels_start_and_blocks_future_launches() {
        let f = fixture();
        f.engine_settings
            .set_built_in_engine(true)
            .expect("enable built-in engine");
        let port = std::num::NonZeroU16::new(50344).expect("non-zero port");
        f.supervisor
            .set_start_state(SlskdHelperState::LoggedIn { listen_port: port });
        let mut reap_gate = f.supervisor.block_next_reap();

        let status = f.controller.startup().expect("startup");
        assert_eq!(status, EngineStatus::from_slskd(SlskdHelperState::Starting));
        reap_gate.wait_entered(Duration::from_secs(5));

        let ctrl = Arc::clone(&f.controller);
        let quit_thread = std::thread::spawn(move || ctrl.stop_for_quit());

        wait_until(
            Duration::from_secs(5),
            || f.controller.is_shutting_down(),
            "stop_for_quit to set shutting_down",
        );

        reap_gate.release();

        let outcome = quit_thread
            .join()
            .expect("quit thread joined")
            .expect("stop_for_quit succeeds");
        let _ = f.runtime.shutdown_timeout(Duration::from_secs(2));

        assert_eq!(outcome, StopOutcome::AlreadyStopped);
        assert!(!f.supervisor.is_running());
        assert_eq!(
            f.supervisor.calls(),
            vec![SupervisorCall::Reap, SupervisorCall::Stop],
            "supervisor.start() must never run after stop_for_quit during reap"
        );
        assert!(matches!(
            f.controller.set_built_in_engine(true),
            Err(SyncEngineControlError::ShuttingDown)
        ));
    }

    #[test]
    fn stop_for_quit_during_startup_start_stops_spawned_helper_cleanly() {
        let f = fixture();
        f.engine_settings
            .set_built_in_engine(true)
            .expect("enable built-in engine");
        let port = std::num::NonZeroU16::new(50346).expect("non-zero port");
        f.supervisor
            .set_start_state(SlskdHelperState::LoggedIn { listen_port: port });
        let mut start_gate = f.supervisor.block_next_start();

        let status = f.controller.startup().expect("startup");
        assert_eq!(status, EngineStatus::from_slskd(SlskdHelperState::Starting));
        start_gate.wait_entered(Duration::from_secs(5));

        let ctrl = Arc::clone(&f.controller);
        let quit_thread = std::thread::spawn(move || ctrl.stop_for_quit());

        wait_until(
            Duration::from_secs(5),
            || f.controller.is_shutting_down(),
            "stop_for_quit to set shutting_down",
        );

        start_gate.release();

        let outcome = quit_thread
            .join()
            .expect("quit thread joined")
            .expect("stop_for_quit succeeds");
        let _ = f.runtime.shutdown_timeout(Duration::from_secs(2));

        assert_eq!(outcome, StopOutcome::StoppedCleanly);
        assert!(!f.supervisor.is_running());
        assert_eq!(
            f.supervisor.calls(),
            vec![
                SupervisorCall::Reap,
                SupervisorCall::Start,
                SupervisorCall::Stop
            ]
        );
        assert!(matches!(
            f.controller.startup(),
            Err(SyncEngineControlError::ShuttingDown)
        ));
    }

    #[test]
    fn toggle_built_in_engine_persists_setting_starts_stops_and_is_idempotent() {
        let f = fixture();
        assert_eq!(
            f.controller.engine_settings().expect("default settings"),
            EngineSettingsSnapshot {
                built_in_engine: false
            }
        );

        let started = f
            .controller
            .set_built_in_engine(true)
            .expect("enable built-in engine");
        assert_eq!(
            started,
            EngineStatus::from_slskd(SlskdHelperState::Starting)
        );
        assert!(
            f.controller
                .engine_settings()
                .expect("enabled")
                .built_in_engine
        );
        assert!(f.supervisor.is_running());
        assert_eq!(f.supervisor.calls(), vec![SupervisorCall::Start]);

        let stopped = f
            .controller
            .set_built_in_engine(false)
            .expect("disable built-in engine");
        assert_eq!(stopped, EngineStatus::disabled());
        assert!(
            !f.controller
                .engine_settings()
                .expect("disabled")
                .built_in_engine
        );
        assert!(!f.supervisor.is_running());
        assert_eq!(
            f.supervisor.calls(),
            vec![SupervisorCall::Start, SupervisorCall::Stop]
        );
        assert_eq!(
            f.observer.snapshot().last(),
            Some(&EngineStatus::disabled())
        );

        let event_count = f.observer.snapshot().len();
        let stopped_again = f
            .controller
            .set_built_in_engine(false)
            .expect("disable again idempotently");
        assert_eq!(stopped_again, EngineStatus::disabled());
        assert_eq!(
            f.observer.snapshot().len(),
            event_count,
            "disabling while already disabled must not emit duplicate events"
        );
    }

    #[test]
    fn toggle_on_surfaces_supervisor_refusal_in_engine_status_and_observer() {
        let f = fixture();
        f.supervisor.set_start_state(SlskdHelperState::Refused {
            reason: EngineError::OtherSlskdRunning { detail: None },
        });

        let status = f
            .controller
            .set_built_in_engine(true)
            .expect("toggle on returns refused status");
        assert_eq!(
            status,
            EngineStatus::from_slskd(SlskdHelperState::Refused {
                reason: EngineError::OtherSlskdRunning { detail: None },
            })
        );
        assert!(
            f.controller
                .engine_settings()
                .expect("settings")
                .built_in_engine
        );
        assert_eq!(f.observer.snapshot(), vec![status.clone()]);
        assert_eq!(f.controller.engine_status().expect("status"), status);

        let disabled = f
            .controller
            .set_built_in_engine(false)
            .expect("toggle off clears refused status");
        assert_eq!(disabled, EngineStatus::disabled());
    }

    #[test]
    fn saving_soulseek_credentials_restarts_only_when_built_in_engine_is_enabled() {
        let f = fixture();

        // While disabled: saves credentials without starting or restarting supervisor.
        let status_off = f
            .controller
            .set_soulseek_credentials("  dj_vinyl  ", "  hunter2-secret  ")
            .expect("save credentials while disabled");
        assert_eq!(status_off, EngineStatus::disabled());
        assert!(f.supervisor.calls().is_empty());
        assert_eq!(
            f.controller
                .soulseek_account_status()
                .expect("account status"),
            SoulseekAccountStatus {
                username: Some("dj_vinyl".to_string()),
                password_configured: true,
            }
        );

        // Turn built-in engine on (starts once), then update credentials -> restarts supervisor.
        let started = f
            .controller
            .set_built_in_engine(true)
            .expect("enable built-in engine");
        assert_eq!(
            started,
            EngineStatus::from_slskd(SlskdHelperState::Starting)
        );

        let port = std::num::NonZeroU16::new(50345).expect("non-zero port");
        f.supervisor
            .set_start_state(SlskdHelperState::LoggedIn { listen_port: port });
        let after_update = f
            .controller
            .set_soulseek_credentials("dj_updated", "new-secret-pass")
            .expect("update credentials while enabled");
        assert_eq!(
            after_update,
            EngineStatus::from_slskd(SlskdHelperState::LoggedIn { listen_port: port })
        );
        assert_eq!(
            f.supervisor.calls(),
            vec![SupervisorCall::Start, SupervisorCall::Restart]
        );
        assert_eq!(
            f.controller
                .soulseek_account_status()
                .expect("updated account status"),
            SoulseekAccountStatus {
                username: Some("dj_updated".to_string()),
                password_configured: true,
            }
        );
    }

    #[test]
    fn invalid_soulseek_credentials_fail_without_restarting_or_leaking_secrets() {
        let f = fixture();
        f.controller
            .set_soulseek_credentials("existing_user", "existing-pass-999")
            .expect("seed valid credentials");
        f.controller
            .set_built_in_engine(true)
            .expect("enable built-in engine");

        let bad_user_err = f
            .controller
            .set_soulseek_credentials("   ", "super-secret-unused-pw")
            .expect_err("blank username must fail");
        assert!(matches!(
            bad_user_err,
            SyncEngineControlError::Settings(EngineSettingsError::InvalidSoulseekUsername(_))
        ));
        assert!(!bad_user_err.to_string().contains("super-secret-unused-pw"));
        assert!(!format!("{bad_user_err:?}").contains("super-secret-unused-pw"));

        let bad_pass_err = f
            .controller
            .set_soulseek_credentials("another_user", "\t \n")
            .expect_err("blank password must fail");
        assert!(matches!(
            bad_pass_err,
            SyncEngineControlError::Settings(EngineSettingsError::InvalidSoulseekPassword(_))
        ));

        // Supervisor was never restarted and stored credentials remain unchanged.
        assert_eq!(f.supervisor.calls(), vec![SupervisorCall::Start]);
        assert_eq!(
            f.controller
                .soulseek_account_status()
                .expect("account status unchanged"),
            SoulseekAccountStatus {
                username: Some("existing_user".to_string()),
                password_configured: true,
            }
        );
    }

    #[test]
    fn supervisor_error_on_enable_records_failed_status_instead_of_staying_disabled() {
        let f = fixture();
        f.supervisor
            .set_start_error(Some("worker spawn unavailable"));

        let err = f
            .controller
            .set_built_in_engine(true)
            .expect_err("supervisor error must propagate");
        assert!(matches!(err, SyncEngineControlError::Supervisor(_)));
        assert!(
            f.controller
                .engine_settings()
                .expect("settings")
                .built_in_engine
        );

        let status = f.controller.engine_status().expect("status");
        assert!(status.built_in_engine());
        assert!(matches!(
            status.slskd(),
            SlskdHelperState::Failed {
                reason: EngineError::SlskdUnavailable { detail }
            } if detail.contains("worker spawn unavailable")
        ));
    }

    #[test]
    fn concurrent_toggle_and_credential_updates_preserve_settings_status_invariant() {
        let f = fixture();
        let mut handles = Vec::new();
        for idx in 0..8 {
            let controller = Arc::clone(&f.controller);
            handles.push(std::thread::spawn(move || {
                for step in 0..10 {
                    let enabled = (idx + step) % 2 == 0;
                    controller
                        .set_built_in_engine(enabled)
                        .expect("toggle succeeds");
                    controller
                        .set_soulseek_credentials(&format!("user_{idx}_{step}"), "valid-pass")
                        .expect("save credentials succeeds");
                }
            }));
        }
        for handle in handles {
            handle.join().expect("worker joined");
        }

        let settings = f.controller.engine_settings().expect("final settings");
        let status = f.controller.engine_status().expect("final status");
        assert_eq!(settings.built_in_engine, status.built_in_engine());
        assert_eq!(settings.built_in_engine, f.supervisor.is_running());
    }

    #[test]
    fn stop_for_quit_stops_supervisor_and_blocks_subsequent_launches() {
        let f = fixture();
        f.controller
            .set_built_in_engine(true)
            .expect("enable built-in engine");
        assert!(f.supervisor.is_running());

        let outcome = f.controller.stop_for_quit().expect("first stop_for_quit");
        assert_eq!(outcome, StopOutcome::StoppedCleanly);
        assert!(!f.supervisor.is_running());

        let second = f
            .controller
            .stop_for_quit()
            .expect("second stop_for_quit is idempotent");
        assert_eq!(second, StopOutcome::AlreadyStopped);

        assert!(matches!(
            f.controller.startup(),
            Err(SyncEngineControlError::ShuttingDown)
        ));
        assert!(matches!(
            f.controller.set_built_in_engine(true),
            Err(SyncEngineControlError::ShuttingDown)
        ));
        assert!(matches!(
            f.controller
                .set_soulseek_credentials("late_user", "late-pass"),
            Err(SyncEngineControlError::ShuttingDown)
        ));
        assert!(
            !f.supervisor.is_running(),
            "supervisor must never restart after stop_for_quit"
        );
        assert_eq!(
            f.supervisor.calls(),
            vec![
                SupervisorCall::Start,
                SupervisorCall::Stop,
                SupervisorCall::Stop
            ]
        );
    }

    #[test]
    fn slskd_client_returns_unavailable_when_disabled_stopped_refused_or_not_logged_in() {
        use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};

        let f = fixture();

        // Disabled -> Unavailable(HelperNotRunning).
        let err = f
            .controller
            .slskd_client()
            .expect_err("disabled engine must return Unavailable");
        assert!(matches!(
            err,
            SlskdError::Unavailable {
                reason: UnavailableReason::HelperNotRunning,
                ..
            }
        ));

        // Refused (another slskd running) -> Unavailable with plain refusal message.
        f.supervisor.set_start_state(SlskdHelperState::Refused {
            reason: EngineError::OtherSlskdRunning { detail: None },
        });
        f.controller
            .set_built_in_engine(true)
            .expect("enable built-in engine");
        let err = f
            .controller
            .slskd_client()
            .expect_err("refused helper must return Unavailable");
        assert!(matches!(
            err,
            SlskdError::Unavailable {
                reason: UnavailableReason::HelperNotRunning,
                ref detail,
            } if detail.contains("Another slskd process is already running")
        ));

        // Starting, Connecting, Disconnected -> Unavailable(LoggedOut).
        for (state, expected_label) in [
            (SlskdHelperState::Starting, "Starting"),
            (SlskdHelperState::Connecting, "Connecting"),
            (
                SlskdHelperState::Disconnected {
                    since_unix_secs: NonZeroU64::new(1_733_530_000).expect("ts"),
                },
                "Disconnected",
            ),
        ] {
            f.status_store.set_slskd_state(state).expect("set state");
            let err = f
                .controller
                .slskd_client()
                .expect_err("non-logged-in helper must return Unavailable");
            assert!(matches!(
                err,
                SlskdError::Unavailable {
                    reason: UnavailableReason::LoggedOut {
                        server_state: Some(ref label),
                    },
                    ..
                } if label == expected_label
            ));
        }

        // Stopped, Failed, Restarting -> Unavailable(HelperNotRunning).
        for state in [
            SlskdHelperState::Stopped,
            SlskdHelperState::Failed {
                reason: EngineError::SlskdUnavailable {
                    detail: "crashed".to_string(),
                },
            },
            SlskdHelperState::Restarting {
                attempt: NonZeroU32::new(1).expect("attempt"),
                reason: None,
            },
        ] {
            f.status_store.set_slskd_state(state).expect("set state");
            let err = f
                .controller
                .slskd_client()
                .expect_err("stopped/failed/restarting helper must return Unavailable");
            assert!(matches!(
                err,
                SlskdError::Unavailable {
                    reason: UnavailableReason::HelperNotRunning,
                    ..
                }
            ));
        }

        // LoggedIn without an active endpoint -> Unavailable(HelperNotRunning).
        f.status_store
            .set_slskd_state(SlskdHelperState::LoggedIn {
                listen_port: NonZeroU16::new(50311).expect("port"),
            })
            .expect("set logged in");
        let err = f
            .controller
            .slskd_client()
            .expect_err("missing active_endpoint must return Unavailable");
        assert!(matches!(
            err,
            SlskdError::Unavailable {
                reason: UnavailableReason::HelperNotRunning,
                ..
            }
        ));

        // Shutting down -> Unavailable(HelperNotRunning).
        f.controller.stop_for_quit().expect("stop_for_quit");
        let err = f
            .controller
            .slskd_client()
            .expect_err("shutting down controller must return Unavailable");
        assert!(matches!(
            err,
            SlskdError::Unavailable {
                reason: UnavailableReason::HelperNotRunning,
                ..
            }
        ));
    }

    #[test]
    fn slskd_client_bridges_supervisor_shutdown_signal_and_never_leaks_api_key() {
        use soulsync_core::app_paths::{AppPaths, DefaultAppDirs};
        use soulsync_sync::slskd::{SearchOptions, Slskd};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::sync::oneshot;

        let tmp = tempfile::tempdir().expect("tempdir");
        let app_paths = AppPaths::resolve(
            DefaultAppDirs {
                data_dir: tmp.path().join("data"),
                cache_dir: tmp.path().join("caches"),
            },
            None,
        );
        let db = Arc::new(
            AppDb::open_in_memory(&[soulsync_core::core_migrations()])
                .expect("open in-memory app db"),
        );
        let settings = SettingsStore::new(db);
        let secrets = Arc::new(InMemorySecretStore::new());
        let engine_settings = EngineSettings::new(settings.clone(), secrets);
        let status_store = Arc::new(EngineStatusStore::new_disabled(Arc::new(
            soulsync_sync::status::IgnoringEngineStatusObserver,
        )));
        let supervisor = SlskdSupervisor::new(app_paths, settings, engine_settings, status_store);
        let runtime = test_runtime();
        let handle = runtime.handle().expect("active handle");

        let secret_key = "super-secret-slskd-api-key-0123456789abcdef";
        let api_key = SlskdApiKey::new(secret_key).expect("valid api key");

        let (addr, started_rx, captured_header_rx, server_handle) = handle.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind loopback");
            let addr = listener.local_addr().expect("local addr");
            let (started_tx, started_rx) = oneshot::channel::<()>();
            let (header_tx, header_rx) = oneshot::channel::<String>();
            let started_slot = Arc::new(Mutex::new(Some(started_tx)));
            let header_slot = Arc::new(Mutex::new(Some(header_tx)));

            let server_handle = tokio::spawn(async move {
                loop {
                    let Ok((mut socket, _)) = listener.accept().await else {
                        break;
                    };
                    let started_slot = Arc::clone(&started_slot);
                    let header_slot = Arc::clone(&header_slot);
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 4096];
                        let n = socket.read(&mut buf).await.unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                        if req.starts_with("GET /api/v0/server ") {
                            if let Some(tx) = header_slot.lock().expect("header lock").take() {
                                let _ = tx.send(req);
                            }
                            let body = r#"{"address":"vps.slsknet.org","ipEndPoint":"208.76.170.59:2271","state":"Connected, LoggedIn","isConnected":true,"isConnecting":false,"isLoggedIn":true,"isLoggingIn":false,"isTransitioning":false}"#;
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            );
                            let _ = socket.write_all(resp.as_bytes()).await;
                        } else if req.starts_with("POST /api/v0/searches ") {
                            let body = r#"{"id":"b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301","searchText":"Burial","token":1,"startedAt":"2026-12-07T01:00:00Z","state":"InProgress","isComplete":false,"fileCount":0,"lockedFileCount":0,"responseCount":0,"responses":[]}"#;
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            );
                            let _ = socket.write_all(resp.as_bytes()).await;
                            if let Some(tx) = started_slot.lock().expect("started lock").take() {
                                let _ = tx.send(());
                            }
                        } else if req.starts_with("PUT /api/v0/searches/") {
                            let _ = socket
                                .write_all(
                                    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                                )
                                .await;
                        } else if req.starts_with("DELETE /api/v0/searches/") {
                            let _ = socket
                                .write_all(
                                    b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                                )
                                .await;
                        }
                    });
                }
            });
            (addr, started_rx, header_rx, server_handle)
        });

        let signal = supervisor.cancellation_signal();
        let client = build_supervised_slskd_client(
            &runtime,
            &format!("http://{addr}"),
            api_key.clone(),
            signal,
        )
        .expect("build bridged HttpSlskd");

        // Debug representation must never expose SlskdApiKey.
        let debug_repr = format!("{client:?}");
        assert!(
            !debug_repr.contains(secret_key),
            "HttpSlskd Debug leaked API key"
        );

        let search_task = runtime
            .spawn(async move {
                client
                    .search("Burial", SearchOptions::manual_search())
                    .await
            })
            .expect("spawn search");

        handle.block_on(async {
            let raw_req = tokio::time::timeout(Duration::from_secs(5), captured_header_rx)
                .await
                .expect("received /api/v0/server")
                .expect("header channel open");
            assert!(
                raw_req
                    .to_ascii_lowercase()
                    .contains(&format!("x-api-key: {secret_key}")),
                "expected X-API-Key header on loopback request"
            );

            tokio::time::timeout(Duration::from_secs(5), started_rx)
                .await
                .expect("POST /api/v0/searches reached mock server")
                .expect("started channel open");
        });

        // Calling supervisor.stop() fires ShutdownSignal; the bridge task on EngineRuntime flips
        // watch::Sender<bool> so the in-flight HttpSlskd search aborts with SlskdError::Cancelled.
        supervisor.stop().expect("stop supervisor");

        let outcome = handle
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(5), search_task)
                    .await
                    .expect("search must abort promptly after supervisor.stop()")
                    .expect("search task joined")
            })
            .expect_err("cancelled search must return Err");
        assert_eq!(outcome, SlskdError::Cancelled);
        assert!(
            !outcome.to_string().contains(secret_key),
            "error Display must never leak API key"
        );

        // Already-cancelled signal fails immediately without building a client.
        let already_cancelled = build_supervised_slskd_client(
            &runtime,
            &format!("http://{addr}"),
            api_key,
            supervisor.cancellation_signal(),
        )
        .expect_err("already-cancelled signal must return Unavailable");
        assert!(already_cancelled.is_unavailable());
        assert!(!already_cancelled.to_string().contains(secret_key));

        server_handle.abort();
        drop(handle);
        runtime
            .shutdown_timeout(Duration::from_secs(2))
            .expect("shutdown runtime cleanly with no leaked bridge task");
    }

    #[test]
    fn slskd_client_delegates_active_endpoint_through_real_slskd_supervisor() {
        use std::os::unix::fs::PermissionsExt;

        use soulsync_core::app_paths::{AppPaths, DefaultAppDirs};

        use crate::slskd_helper::{
            SlskdBinary, SlskdBinarySource, SlskdLocatorError, SlskdWebPort,
        };
        use crate::slskd_supervisor::{
            OtherSlskdDetector, OtherSlskdStatus, ServerProbeError, SlskdApplicationState,
            SlskdBinaryLocator, SlskdConnectionWatchdogState, SlskdServerProbe, SlskdServerState,
            SupervisorConfig, SupervisorPorts, SystemClock, SystemProcessInspector,
        };

        struct NoOtherSlskd;
        impl OtherSlskdDetector for NoOtherSlskd {
            fn detect(&self) -> OtherSlskdStatus {
                OtherSlskdStatus::NotRunning
            }
        }
        struct StaticBinaryLocator(std::path::PathBuf);
        impl SlskdBinaryLocator for StaticBinaryLocator {
            fn locate(&self) -> Result<SlskdBinary, SlskdLocatorError> {
                Ok(SlskdBinary {
                    path: self.0.clone(),
                    source: SlskdBinarySource::EnvOverride,
                })
            }
        }
        struct AlwaysLoggedInProbe;
        impl SlskdServerProbe for AlwaysLoggedInProbe {
            fn probe(
                &self,
                _web_port: SlskdWebPort,
                _api_key: &SlskdApiKey,
            ) -> Result<SlskdApplicationState, ServerProbeError> {
                Ok(SlskdApplicationState {
                    server: SlskdServerState {
                        address: Some("vps.slsknet.org".to_string()),
                        ip_end_point: Some("208.76.170.59:2271".to_string()),
                        state: "Connected, LoggedIn".to_string(),
                        is_connected: true,
                        is_connecting: false,
                        is_logged_in: true,
                        is_logging_in: false,
                        is_transitioning: false,
                    },
                    connection_watchdog: SlskdConnectionWatchdogState {
                        is_enabled: false,
                        is_attempting_connection: false,
                        is_awaiting_vpn: false,
                        next_attempt_at: None,
                    },
                })
            }
        }

        let tmp = tempfile::tempdir().expect("tempdir");
        let script_path = tmp.path().join("fake-slskd-sleep.sh");
        std::fs::write(&script_path, "#!/bin/sh\nexec sleep 60\n").expect("write helper script");
        std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755))
            .expect("chmod helper script");

        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        let app_paths = AppPaths::resolve(
            DefaultAppDirs {
                data_dir: data_dir.clone(),
                cache_dir: tmp.path().join("caches"),
            },
            Some(data_dir.to_str().expect("utf8 data dir")),
        );
        let db = Arc::new(
            AppDb::open_in_memory(&[soulsync_core::core_migrations()])
                .expect("open in-memory app db"),
        );
        let settings = SettingsStore::new(db);
        let secrets = Arc::new(InMemorySecretStore::new());
        let engine_settings = EngineSettings::new(settings.clone(), secrets);
        engine_settings
            .set_soulseek_credentials("test_slsk_user", "test-slsk-pass")
            .expect("seed credentials");
        let observer = RecordingObserver::new();
        let status_store = Arc::new(EngineStatusStore::new_disabled(observer.clone()));
        let supervisor = Arc::new(SlskdSupervisor::with_ports(
            app_paths,
            settings,
            engine_settings.clone(),
            Arc::clone(&status_store),
            SupervisorPorts {
                other_slskd_detector: Arc::new(NoOtherSlskd),
                binary_locator: Arc::new(StaticBinaryLocator(script_path)),
                server_probe: Arc::new(AlwaysLoggedInProbe),
                process_inspector: Arc::new(SystemProcessInspector),
                clock: Arc::new(SystemClock::new()),
            },
            SupervisorConfig {
                startup_poll_interval: Duration::from_millis(15),
                health_poll_interval: Duration::from_millis(50),
                stop_grace_period: Duration::from_secs(2),
                ..SupervisorConfig::default()
            },
        ));
        let runtime = test_runtime();
        let controller = Arc::new(SyncEngineController::new(
            engine_settings,
            status_store,
            Arc::clone(&supervisor),
            Arc::clone(&runtime),
        ));

        controller
            .set_built_in_engine(true)
            .expect("start real SlskdSupervisor");
        observer.wait_for(Duration::from_secs(5), EngineStatus::is_slskd_logged_in);

        let endpoint = controller
            .supervisor()
            .active_endpoint()
            .expect("real supervisor exposes active_endpoint");
        let client = controller
            .slskd_client()
            .expect("slskd_client succeeds when real supervisor is logged in");
        assert_eq!(client.base_url(), endpoint.base_url());
        assert!(
            !format!("{client:?}").contains(endpoint.api_key().expose()),
            "Debug of live client must never expose API key"
        );
        drop(client);

        controller.stop_for_quit().expect("stop_for_quit");
        assert!(controller.supervisor().active_endpoint().is_none());
        assert!(controller
            .slskd_client()
            .expect_err("stopped controller must return Unavailable")
            .is_unavailable());
        runtime
            .shutdown_timeout(Duration::from_secs(2))
            .expect("shutdown runtime");
    }

    // ---- yt-dlp upkeep task ----

    use std::path::Path;

    use soulsync_sync::yt_dlp::{
        FakeYtDlpReleaseSource, FakeYtDlpSmokeCheck, YtDlpPaths, YtDlpRelease, YtDlpReleaseAsset,
        YtDlpReleaseFuture, YtDlpReleaseSource, YtDlpUpdateError, YT_DLP_CHECKSUMS_ASSET_NAME,
        YT_DLP_EXECUTABLE_NAME, YT_DLP_ZIP_ASSET_NAME,
    };

    const READY_TAG: &str = "2026.12.06";

    /// Release source whose `fetch_latest_release` never finishes. It reports when a call starts
    /// and when the call's future is dropped, which is when a real download or child process
    /// would be stopped.
    struct HangingReleaseSource {
        calls: Mutex<usize>,
        entered: Mutex<Option<mpsc::Sender<()>>>,
        dropped: Arc<AtomicBool>,
    }

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    impl HangingReleaseSource {
        fn new() -> (Arc<Self>, mpsc::Receiver<()>) {
            let (tx, rx) = mpsc::channel();
            (
                Arc::new(Self {
                    calls: Mutex::new(0),
                    entered: Mutex::new(Some(tx)),
                    dropped: Arc::new(AtomicBool::new(false)),
                }),
                rx,
            )
        }

        fn calls(&self) -> usize {
            *self.calls.lock().expect("calls lock")
        }
    }

    impl YtDlpReleaseSource for HangingReleaseSource {
        fn fetch_latest_release(&self) -> YtDlpReleaseFuture<'_, YtDlpRelease> {
            *self.calls.lock().expect("calls lock") += 1;
            let entered = self.entered.lock().expect("entered lock").take();
            let guard = DropFlag(Arc::clone(&self.dropped));
            Box::pin(async move {
                let _guard = guard;
                if let Some(tx) = entered {
                    let _ = tx.send(());
                }
                std::future::pending::<Result<YtDlpRelease, YtDlpUpdateError>>().await
            })
        }

        fn download_text<'a>(&'a self, _url: &'a str) -> YtDlpReleaseFuture<'a, String> {
            Box::pin(std::future::pending())
        }

        fn download_to_file<'a>(
            &'a self,
            _url: &'a str,
            _dest_path: &'a Path,
        ) -> YtDlpReleaseFuture<'a, u64> {
            Box::pin(std::future::pending())
        }
    }

    fn yt_dlp_manager(
        f: &TestFixture,
        data_dir: &Path,
        release_source: Arc<dyn YtDlpReleaseSource>,
    ) -> YtDlpManager {
        YtDlpManager::with_smoke_check(
            YtDlpPaths::from_data_dir(data_dir),
            f.engine_settings.clone(),
            Arc::clone(&f.status_store),
            release_source,
            Arc::new(FakeYtDlpSmokeCheck::new()),
        )
    }

    fn controller_with_yt_dlp(
        f: &TestFixture,
        manager: YtDlpManager,
        recheck_interval: Duration,
    ) -> Arc<SyncEngineController<Arc<FakeSupervisor>>> {
        Arc::new(SyncEngineController::with_yt_dlp_interval(
            f.engine_settings.clone(),
            Arc::clone(&f.status_store),
            Arc::clone(&f.supervisor),
            Arc::clone(&f.runtime),
            manager,
            recheck_interval,
            None,
        ))
    }

    /// Lay out `<data_dir>/yt-dlp/versions/<tag>/yt-dlp_macos` with an `active` link, as a
    /// finished install leaves it.
    fn write_ready_yt_dlp(data_dir: &Path, tag: &str) {
        use std::os::unix::fs::PermissionsExt;
        let paths = YtDlpPaths::from_data_dir(data_dir);
        let version_dir = paths.version_dir(tag).expect("version dir");
        std::fs::create_dir_all(&version_dir).expect("create version dir");
        let executable = paths.version_executable(tag).expect("executable path");
        std::fs::write(&executable, b"#!/bin/sh\necho test\n").expect("write executable");
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o755))
            .expect("chmod executable");
        std::os::unix::fs::symlink(
            paths.relative_version_target(tag).expect("relative target"),
            paths.active_link(),
        )
        .expect("link active");
    }

    /// Serve `tag` from `source` as GitHub does: a `yt-dlp_macos.zip` holding an executable and a
    /// `SHA2-256SUMS` line for it, so the updater installs it the way a real install runs.
    fn publish_ready_release(source: &FakeYtDlpReleaseSource, tag: &str) {
        use sha2::{Digest, Sha256};
        use std::io::Write as _;
        let mut zip_bytes = Vec::new();
        {
            let mut writer = zip::ZipWriter::new(std::io::Cursor::new(&mut zip_bytes));
            let options = zip::write::SimpleFileOptions::default().unix_permissions(0o100755);
            writer
                .start_file(YT_DLP_EXECUTABLE_NAME, options)
                .expect("start executable entry");
            writer
                .write_all(b"#!/bin/sh\necho test\n")
                .expect("write executable entry");
            writer.finish().expect("finish zip");
        }
        let digest: String = Sha256::digest(&zip_bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let sums_url = format!("https://fake.invalid/{tag}/{YT_DLP_CHECKSUMS_ASSET_NAME}");
        let zip_url = format!("https://fake.invalid/{tag}/{YT_DLP_ZIP_ASSET_NAME}");
        let asset = |name: &str, url: &str| YtDlpReleaseAsset {
            name: name.to_string(),
            download_url: url.to_string(),
            size: 0,
            digest: None,
        };
        source
            .set_text_asset(&sums_url, format!("{digest}  {YT_DLP_ZIP_ASSET_NAME}\n"))
            .expect("set sums");
        source.set_file_asset(&zip_url, zip_bytes).expect("set zip");
        source
            .set_latest_release(Some(YtDlpRelease {
                tag_name: tag.to_string(),
                published_at: None,
                assets: vec![
                    asset(YT_DLP_CHECKSUMS_ASSET_NAME, &sums_url),
                    asset(YT_DLP_ZIP_ASSET_NAME, &zip_url),
                ],
            }))
            .expect("set release");
    }

    fn has_yt_dlp_missing(status: &EngineStatus) -> bool {
        status
            .errors()
            .iter()
            .any(|err| matches!(err, EngineError::YtDlpMissing { .. }))
    }

    #[test]
    fn switch_off_startup_and_disable_never_start_a_yt_dlp_check() {
        let f = fixture();
        let data = tempfile::tempdir().expect("temp data dir");
        let (source, _entered) = HangingReleaseSource::new();
        let controller = controller_with_yt_dlp(
            &f,
            yt_dlp_manager(&f, data.path(), source.clone()),
            Duration::from_millis(10),
        );

        controller.startup().expect("startup with switch off");
        controller
            .set_built_in_engine(false)
            .expect("disable while already off");
        std::thread::sleep(Duration::from_millis(100));

        assert_eq!(source.calls(), 0, "switch off must make no yt-dlp request");
        assert!(!controller.inner.yt_dlp_upkeep_running());
        assert!(
            !data.path().join("yt-dlp").exists(),
            "nothing is written under yt-dlp/"
        );
        controller.stop_for_quit().expect("quit");
        let _ = f.runtime.shutdown_timeout(Duration::from_secs(2));
    }

    #[test]
    fn startup_with_switch_on_returns_before_the_yt_dlp_check_and_quit_drops_it() {
        let f = fixture();
        f.engine_settings
            .set_built_in_engine(true)
            .expect("enable before launch");
        let data = tempfile::tempdir().expect("temp data dir");
        let (source, entered) = HangingReleaseSource::new();
        let controller = controller_with_yt_dlp(
            &f,
            yt_dlp_manager(&f, data.path(), source.clone()),
            YT_DLP_RECHECK_INTERVAL,
        );

        let started_at = Instant::now();
        controller.startup().expect("startup with switch on");
        assert!(
            started_at.elapsed() < Duration::from_secs(1),
            "startup must not wait on the yt-dlp check"
        );
        entered
            .recv_timeout(Duration::from_secs(5))
            .expect("the yt-dlp check runs on EngineRuntime after startup returned");
        assert!(controller.inner.yt_dlp_upkeep_running());

        let quit_at = Instant::now();
        controller.stop_for_quit().expect("quit");
        assert!(
            quit_at.elapsed() < YT_DLP_CANCEL_WAIT,
            "quit must not wait for a hanging yt-dlp check"
        );
        assert!(
            source.dropped.load(Ordering::SeqCst),
            "quit drops the in-flight check before it returns"
        );
        assert!(!controller.inner.yt_dlp_upkeep_running());

        // A start after quit spawns nothing.
        controller.inner.start_yt_dlp_upkeep();
        assert!(!controller.inner.yt_dlp_upkeep_running());
        assert_eq!(source.calls(), 1);
        let _ = f.runtime.shutdown_timeout(Duration::from_secs(2));
    }

    #[test]
    fn toggling_the_switch_starts_one_check_and_disabling_cancels_it() {
        let f = fixture();
        let data = tempfile::tempdir().expect("temp data dir");
        let (source, entered) = HangingReleaseSource::new();
        let controller = controller_with_yt_dlp(
            &f,
            yt_dlp_manager(&f, data.path(), source.clone()),
            YT_DLP_RECHECK_INTERVAL,
        );
        controller.startup().expect("startup with switch off");

        controller.set_built_in_engine(true).expect("enable");
        entered
            .recv_timeout(Duration::from_secs(5))
            .expect("enabling starts the yt-dlp check");
        controller.set_built_in_engine(true).expect("enable again");
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(source.calls(), 1, "a second enable keeps the running check");

        controller.set_built_in_engine(false).expect("disable");
        assert!(
            source.dropped.load(Ordering::SeqCst),
            "disabling drops the in-flight check before it returns"
        );
        assert!(!controller.inner.yt_dlp_upkeep_running());
        assert_eq!(
            f.status_store.snapshot().expect("snapshot"),
            EngineStatus::disabled()
        );

        controller.stop_for_quit().expect("quit");
        let _ = f.runtime.shutdown_timeout(Duration::from_secs(2));
    }

    #[test]
    fn supervisor_failure_on_enable_still_starts_the_yt_dlp_check() {
        let f = fixture();
        f.supervisor.set_start_error(Some("spawn failed"));
        let data = tempfile::tempdir().expect("temp data dir");
        let (source, entered) = HangingReleaseSource::new();
        let controller = controller_with_yt_dlp(
            &f,
            yt_dlp_manager(&f, data.path(), source),
            YT_DLP_RECHECK_INTERVAL,
        );

        let err = controller
            .set_built_in_engine(true)
            .expect_err("supervisor failure is returned");
        assert!(matches!(err, SyncEngineControlError::Supervisor(_)));
        entered
            .recv_timeout(Duration::from_secs(5))
            .expect("the yt-dlp check starts although slskd failed");

        controller.stop_for_quit().expect("quit");
        let _ = f.runtime.shutdown_timeout(Duration::from_secs(2));
    }

    #[test]
    fn failed_install_sets_yt_dlp_missing_once_and_a_later_check_clears_it() {
        let f = fixture();
        f.engine_settings
            .set_built_in_engine(true)
            .expect("enable before launch");
        let data = tempfile::tempdir().expect("temp data dir");
        let source = Arc::new(FakeYtDlpReleaseSource::new());
        source
            .set_error(Some(YtDlpUpdateError::Transport("offline".to_string())))
            .expect("set error");
        let controller = controller_with_yt_dlp(
            &f,
            yt_dlp_manager(&f, data.path(), source.clone()),
            Duration::from_millis(20),
        );

        controller.startup().expect("startup");
        f.observer
            .wait_for(Duration::from_secs(5), has_yt_dlp_missing);
        // Let several failing checks run: the status changes only once.
        wait_until(
            Duration::from_secs(5),
            || source.fetch_count().expect("fetch count") >= 4,
            "repeated failing yt-dlp checks",
        );
        let missing_transitions = f
            .observer
            .snapshot()
            .windows(2)
            .filter(|pair| !has_yt_dlp_missing(&pair[0]) && has_yt_dlp_missing(&pair[1]))
            .count();
        assert_eq!(missing_transitions, 1, "YtDlpMissing is set once");
        assert_eq!(
            f.engine_settings
                .yt_dlp_last_checked_at()
                .expect("read last check"),
            None,
            "a failed check leaves the timestamp unchanged so the next wake-up retries"
        );

        // GitHub answers again: the next check installs a working version and clears the error.
        // The updater writes it under its own lock, so no concurrent check can prune it.
        publish_ready_release(&source, READY_TAG);
        source.set_error(None).expect("clear error");
        wait_until(
            Duration::from_secs(5),
            || !has_yt_dlp_missing(&f.status_store.snapshot().expect("snapshot")),
            "a successful check clears YtDlpMissing",
        );
        assert!(
            controller
                .yt_dlp_manager()
                .expect("yt-dlp manager")
                .status()
                .expect("yt-dlp status")
                .ready,
            "the check installed a working version"
        );
        assert!(f
            .status_store
            .snapshot()
            .expect("snapshot")
            .built_in_engine());
        wait_until(
            Duration::from_secs(5),
            || {
                f.engine_settings
                    .yt_dlp_last_checked_at()
                    .expect("read last check")
                    .is_some()
            },
            "a completed check records its time",
        );
        let fetches_after_success = source.fetch_count().expect("fetch count");
        std::thread::sleep(Duration::from_millis(150));
        assert_eq!(
            source.fetch_count().expect("fetch count"),
            fetches_after_success,
            "within 7 days of a completed check, later wake-ups make no request"
        );

        controller.stop_for_quit().expect("quit");
        let _ = f.runtime.shutdown_timeout(Duration::from_secs(2));
    }

    #[test]
    fn first_pass_logs_yt_dlp_ready_with_version_and_data_folder() {
        let f = fixture();
        f.status_store
            .set_slskd_state(SlskdHelperState::Starting)
            .expect("enabled status");
        let data = tempfile::tempdir().expect("temp data dir");
        write_ready_yt_dlp(data.path(), READY_TAG);
        let source = Arc::new(FakeYtDlpReleaseSource::new());
        let manager = yt_dlp_manager(&f, data.path(), source.clone());
        f.engine_settings
            .set_yt_dlp_last_checked_at(Utc::now())
            .expect("recent check");

        let test_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        let ((), lines) = test_rt.block_on(soulsync_test_support::capture_tracing_async(
            run_yt_dlp_first_pass(&manager),
        ));

        let ready = lines
            .iter()
            .find(|line| line.contains("yt-dlp ready"))
            .unwrap_or_else(|| panic!("expected a yt-dlp ready line, got {lines:#?}"));
        assert!(ready.starts_with("INFO"), "{ready}");
        assert!(ready.contains(READY_TAG), "{ready}");
        assert!(
            ready.contains(&data.path().join("yt-dlp").display().to_string()),
            "{ready}"
        );
        assert_eq!(
            source.fetch_count().expect("fetch count"),
            0,
            "a recent weekly check makes no request"
        );
        let _ = f.runtime.shutdown_timeout(Duration::from_secs(2));
    }

    // ---- Provider clients: switch off builds nothing, a failed build never stops the engine ----

    use std::sync::atomic::AtomicUsize;

    use soulsync_sync::discogs::{DiscogsClient, DiscogsError};
    use soulsync_sync::songs::{SearchMode, SongLifecycle, SongStore};
    use soulsync_sync::sources::{
        CreateSourceInput, DiscogsListType, OEmbedClient, ProbeError, ProbeSourceInput,
        SourceConfig,
    };
    use soulsync_sync::spotify::{SpotifyAuth, SpotifyClient, SpotifyError, SpotifyTokenEndpoint};
    use soulsync_sync::title_parser::{AnthropicClient, TitleParserError};

    use crate::provider_clients::{
        build_provider_services, ProviderClientFactory, ProviderServiceDeps, ProviderServices,
    };

    const BUILD_FAILURE: &str = "test: no TLS backend";

    /// Factory whose every client fails to build. It counts calls and builds nothing real, so no
    /// test that uses it can contact a provider.
    #[derive(Default)]
    struct FailingProviderClientFactory {
        calls: AtomicUsize,
    }

    impl FailingProviderClientFactory {
        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }

        fn count(&self) {
            self.calls.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl ProviderClientFactory for FailingProviderClientFactory {
        fn anthropic(&self) -> Result<Arc<dyn AnthropicClient>, TitleParserError> {
            self.count();
            Err(TitleParserError::HttpClientBuild(BUILD_FAILURE.to_string()))
        }

        fn discogs(&self) -> Result<Arc<dyn DiscogsClient>, DiscogsError> {
            self.count();
            Err(DiscogsError::HttpClientBuild(BUILD_FAILURE.to_string()))
        }

        fn spotify_token_endpoint(&self) -> Result<Arc<dyn SpotifyTokenEndpoint>, SpotifyError> {
            self.count();
            Err(SpotifyError::HttpClientBuild(BUILD_FAILURE.to_string()))
        }

        fn spotify_api(
            &self,
            _auth: Arc<SpotifyAuth>,
        ) -> Result<Arc<dyn SpotifyClient>, SpotifyError> {
            self.count();
            Err(SpotifyError::HttpClientBuild(BUILD_FAILURE.to_string()))
        }

        fn oembed(&self) -> Result<Arc<dyn OEmbedClient>, ProbeError> {
            self.count();
            Err(ProbeError::HttpClientBuild(BUILD_FAILURE.to_string()))
        }

        fn yt_dlp_releases(&self) -> Result<Arc<dyn YtDlpReleaseSource>, YtDlpUpdateError> {
            self.count();
            Err(YtDlpUpdateError::HttpClientBuild(BUILD_FAILURE.to_string()))
        }
    }

    fn failing_provider_services(
        f: &TestFixture,
        data_dir: &Path,
    ) -> (Arc<FailingProviderClientFactory>, ProviderServices) {
        let songs_db = Arc::new(
            AppDb::open_in_memory(&[
                soulsync_core::core_migrations(),
                soulsync_sync::sync_migrations(),
            ])
            .expect("open in-memory app db with core + sync"),
        );
        let song_store = SongStore::new(Arc::clone(&songs_db));
        let factory = Arc::new(FailingProviderClientFactory::default());
        let services = build_provider_services(
            factory.clone(),
            ProviderServiceDeps {
                app_db: songs_db,
                engine_settings: f.engine_settings.clone(),
                engine_status: Arc::clone(&f.status_store),
                song_lifecycle: SongLifecycle::new(song_store.clone()),
                song_store,
                yt_dlp_paths: YtDlpPaths::from_data_dir(data_dir),
            },
        );
        (factory, services)
    }

    fn controller_with_provider_services(
        f: &TestFixture,
        services: &ProviderServices,
    ) -> Arc<SyncEngineController<Arc<FakeSupervisor>>> {
        Arc::new(SyncEngineController::with_yt_dlp_interval(
            f.engine_settings.clone(),
            Arc::clone(&f.status_store),
            Arc::clone(&f.supervisor),
            Arc::clone(&f.runtime),
            services.yt_dlp_manager.clone(),
            Duration::from_millis(10),
            Some(Arc::clone(&services.clients)),
        ))
    }

    fn provider_client_errors(status: &EngineStatus) -> Vec<String> {
        status
            .errors()
            .iter()
            .filter_map(|err| match err {
                EngineError::ProviderClientUnavailable { detail } => Some(detail.clone()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn switch_off_launch_with_a_failing_provider_client_factory_starts_as_before_and_builds_nothing(
    ) {
        let f = fixture();
        let data = tempfile::tempdir().expect("temp data dir");
        // Wiring every Phase 4 service at launch builds no client.
        let (factory, services) = failing_provider_services(&f, data.path());
        assert_eq!(
            factory.calls(),
            0,
            "launch wiring must build no provider client"
        );

        let controller = controller_with_provider_services(&f, &services);
        let status = controller.startup().expect("startup with switch off");
        assert_eq!(status, EngineStatus::disabled());
        wait_until(
            Duration::from_secs(2),
            || f.supervisor.calls().contains(&SupervisorCall::Reap),
            "background reap",
        );
        controller
            .set_built_in_engine(false)
            .expect("disable while already off");
        std::thread::sleep(Duration::from_millis(100));

        assert_eq!(
            factory.calls(),
            0,
            "switch off must build no provider client"
        );
        assert_eq!(
            controller.engine_status().expect("status"),
            EngineStatus::disabled()
        );
        assert!(!controller.inner.yt_dlp_upkeep_running());
        assert!(
            !data.path().join("yt-dlp").exists(),
            "switch off must create no yt-dlp folder"
        );
        let _ = f.runtime.shutdown_timeout(Duration::from_secs(2));
    }

    #[test]
    fn switch_on_start_with_a_failing_provider_client_factory_keeps_the_engine_up_with_typed_errors(
    ) {
        let f = fixture();
        let data = tempfile::tempdir().expect("temp data dir");
        let (factory, services) = failing_provider_services(&f, data.path());
        let controller = controller_with_provider_services(&f, &services);
        f.engine_settings
            .set_built_in_engine(true)
            .expect("switch on");
        f.engine_settings
            .set_discogs_token(Some("discogs-test-token-5c2e"))
            .expect("store discogs token");

        controller.startup().expect("startup with switch on");
        wait_until(
            Duration::from_secs(2),
            || provider_client_errors(&controller.engine_status().expect("status")).len() == 6,
            "six provider client errors in engine status",
        );
        wait_until(
            Duration::from_secs(2),
            || f.supervisor.calls().contains(&SupervisorCall::Start),
            "slskd helper start",
        );
        let status = controller.engine_status().expect("status");
        assert!(status.built_in_engine(), "the engine stays on");
        assert!(
            !matches!(status.slskd(), SlskdHelperState::Failed { .. }),
            "a provider client failure leaves the slskd helper alone: {:?}",
            status.slskd()
        );
        let details = provider_client_errors(&status);
        for provider in ["Anthropic", "Discogs", "Spotify", "probe", "yt-dlp"] {
            assert!(
                details.iter().any(|detail| detail.contains(provider)),
                "{provider} missing from {details:?}"
            );
        }
        assert!(details.iter().all(|detail| detail.contains(BUILD_FAILURE)));
        assert_eq!(factory.calls(), 6, "each client is built once");

        let rt = tokio::runtime::Runtime::new().expect("test tokio runtime");
        // Sources of other types still work: a text file source saves and syncs.
        let textfile = rt
            .block_on(services.sources.create_source_async(CreateSourceInput {
                name: "Text list".to_string(),
                config: SourceConfig::Textfile {
                    mode: SearchMode::Track,
                },
                songs_text: Some("Burial - Archangel\n".to_string()),
            }))
            .expect("text file source works while provider clients are down");
        let metrics = textfile.metrics.expect("metrics");
        assert_eq!(metrics.total, 1);

        // The provider that needs a failed client returns its typed error in plain words.
        let discogs = rt
            .block_on(services.sources.create_source_async(CreateSourceInput {
                name: "Crates".to_string(),
                config: SourceConfig::Discogs {
                    username: "digger".to_string(),
                    list_type: DiscogsListType::Collection,
                },
                songs_text: None,
            }))
            .expect("a remote source saves without a request");
        let sync_err = rt
            .block_on(services.sources.sync_source_async(discogs.id))
            .expect_err("Discogs sync needs its client");
        assert_eq!(
            sync_err.to_string(),
            format!("failed to build Discogs HTTP client: {BUILD_FAILURE}")
        );
        let probe_err = rt
            .block_on(services.source_probe.probe(&ProbeSourceInput::Youtube {
                playlist_url: "https://www.youtube.com/playlist?list=PLtest".to_string(),
            }))
            .expect_err("the probe needs the oEmbed client");
        assert!(matches!(probe_err, ProbeError::HttpClientBuild(_)));
        assert_eq!(factory.calls(), 6, "a failed build is not retried on use");

        // Turning the switch off clears the errors; turning it on reports them again.
        controller.set_built_in_engine(false).expect("switch off");
        assert!(provider_client_errors(&controller.engine_status().expect("status")).is_empty());
        let restarted = controller.set_built_in_engine(true).expect("switch on");
        let _ = restarted;
        assert_eq!(
            provider_client_errors(&controller.engine_status().expect("status")).len(),
            6
        );
        controller.set_built_in_engine(false).expect("switch off");
        drop(rt);
        let _ = f.runtime.shutdown_timeout(Duration::from_secs(2));
    }
}

#[cfg(test)]
mod engine_services_tests {
    use super::test_engine::{track_remote, wait_for, TestEngine};
    use super::*;

    use soulsync_core::events::FolderRename;
    use soulsync_sync::pipeline::PipelineRunStatus;
    use soulsync_sync::slskd::SlskdCall;

    use crate::shutdown::{
        QuitCoordinator, QuitDatabase, QuitEngineRuntime, QuitInstanceGuard, QuitStepError,
        QuitTrigger,
    };

    const BOC: (&str, &str, &str) = (
        "Boards of Canada",
        "Roygbiv",
        "Music Has the Right to Children",
    );

    fn folder_rename_change(old: &str, new: &str) -> LibraryChange {
        let mut change = LibraryChange::rescan();
        change.folder_renames = vec![FolderRename {
            root_key: "dest".to_string(),
            old_rel_path: old.to_string(),
            new_rel_path: new.to_string(),
        }];
        change
    }

    fn top_level_dest_folder(engine: &TestEngine, name: &str) -> ResolvedFolderLocation {
        ResolvedFolderLocation {
            root_kind: LibraryRootKind::Dest,
            root_key: "dest".to_string(),
            rel_path: name.to_string(),
            is_top_level_dest_folder: true,
            abs_path: engine.dest.join(name),
        }
    }

    #[test]
    fn run_now_runs_full_pipeline_runs_through_the_real_wiring_from_search_to_delivery() {
        let engine = TestEngine::new();
        let crate_a = engine.text_source("Crate A", &[&format!("{} - {}", BOC.0, BOC.1)]);
        engine.offer_track(BOC.0, BOC.1, BOC.2);
        engine.start_switched_on();
        assert!(
            engine.engine_log_path().exists(),
            "engine.log appears when the engine starts"
        );
        assert_eq!(engine.power.subscriptions(), 1);

        // First run-now: the source syncs, the song is searched through the shared gate and
        // queued on slskd.
        let first = engine.controller.run_now().expect("run-now");
        assert!(first.is_accepted(), "{first:?}");
        let runs = engine.wait_for_finished_runs(1);
        let run = &runs[0];
        assert_eq!(run.status, PipelineRunStatus::Completed, "{run:?}");
        assert_eq!(run.counts.downloads_queued, 1, "{run:?}");
        let enqueues = engine.slskd.recorded_enqueues().expect("enqueues");
        assert_eq!(enqueues.len(), 1);
        assert_eq!(
            enqueues[0].files[0].filename.as_str(),
            track_remote(BOC.0, BOC.1, BOC.2)
        );

        // slskd finishes the file; the second run-now delivers it into the source folder.
        let staged = engine.finish_transfers();
        assert_eq!(staged.len(), 1);
        let second = engine.controller.run_now().expect("second run-now");
        assert!(second.is_accepted(), "{second:?}");
        let delivered = engine
            .dest
            .join(crate_a.folder_name.as_str())
            .join(format!("{} - {}.mp3", BOC.0, BOC.1));
        wait_for(
            || delivered.exists(),
            "the delivered file in the source folder",
        );
        let runs = engine.wait_for_finished_runs(2);
        assert!(
            runs.iter()
                .all(|run| run.status == PipelineRunStatus::Completed),
            "{runs:?}"
        );
        assert_eq!(
            runs.iter().map(|run| run.counts.delivered).sum::<u64>(),
            1,
            "{runs:?}"
        );
        assert!(!staged[0].exists(), "delivery removed the staged file");
        assert!(
            engine.rescan.requests() > 0,
            "delivery asked for a dest rescan"
        );

        // Switching off stops the services and sends what the coalescing observer held.
        engine
            .controller
            .set_built_in_engine(false)
            .expect("switch off");
        assert!(!engine.controller.engine_services_running());
        assert_eq!(engine.power.drops(), 1, "the power observers are removed");
        let changes = engine.events.changes();
        assert!(
            changes.iter().any(|change| change
                .domains
                .contains(&soulsync_sync::events::SyncDomain::Activity)),
            "{changes:?}"
        );
        assert!(engine
            .journal()
            .contains(&"slskd stop open_runs=0".to_string()));
    }

    /// slskd 0.26.2 keeps a finished file in `incomplete/` when `Files.MoveFile` throws
    /// (`DownloadService.cs:1486-1491`, `1567-1574`), and the row stays `"Completed, Succeeded"`
    /// with `exception` set.
    #[test]
    fn a_download_whose_slskd_move_failed_is_delivered_from_the_incomplete_folder() {
        let engine = TestEngine::new();
        let crate_a = engine.text_source("Crate A", &[&format!("{} - {}", BOC.0, BOC.1)]);
        engine.offer_track(BOC.0, BOC.1, BOC.2);
        engine.start_switched_on();
        let first = engine.controller.run_now().expect("run-now");
        assert!(first.is_accepted(), "{first:?}");
        engine.wait_for_finished_runs(1);

        let transfer = engine
            .slskd
            .active_transfers()
            .expect("active transfers")
            .remove(0);
        engine
            .slskd
            .drive_transfer(
                &transfer.id,
                soulsync_sync::slskd::TransferStep::Fail {
                    end: soulsync_sync::transfers::TransferEnd::Succeeded,
                    exception: "Failed to move file: No space left on device".to_string(),
                },
            )
            .expect("move failed");
        let incomplete = engine
            .data_dir
            .join("slskd")
            .join("incomplete")
            .join(super::test_engine::PEER)
            .join("Music")
            .join(BOC.0)
            .join(BOC.2)
            .join(format!("{} - {}.mp3", BOC.0, BOC.1));
        std::fs::create_dir_all(incomplete.parent().expect("parent")).expect("incomplete folder");
        let mut bytes = vec![7u8; usize::try_from(transfer.size).expect("size")];
        bytes[0] = b'A';
        std::fs::write(&incomplete, &bytes).expect("complete file in incomplete/");

        let second = engine.controller.run_now().expect("second run-now");
        assert!(second.is_accepted(), "{second:?}");
        engine.wait_for_finished_runs(2);
        let delivered = engine
            .dest
            .join(crate_a.folder_name.as_str())
            .join(format!("{} - {}.mp3", BOC.0, BOC.1));
        assert!(
            std::fs::read(&delivered).is_ok_and(|read| read == bytes),
            "the file slskd left in incomplete/ reaches the source folder"
        );
        let stuck = engine
            .store
            .get_songs_by_status(soulsync_sync::songs::SongStatus::Downloaded)
            .expect("downloaded songs");
        assert!(stuck.is_empty(), "no song is left downloaded: {stuck:?}");
        assert!(
            !incomplete.exists(),
            "delivery removed the file from incomplete/"
        );
        let log = std::fs::read_to_string(engine.engine_log_path()).expect("engine.log");
        assert!(!log.contains("delivery failed"), "{log}");
    }

    #[test]
    fn the_engine_takes_finished_downloads_from_engine_download_dir() {
        let engine = TestEngine::new();
        let downloads = engine
            .data_dir
            .parent()
            .expect("root")
            .join("Owner Downloads");
        engine
            .engine_settings
            .set_download_dir(Some(&downloads))
            .expect("set downloads folder");
        let crate_a = engine.text_source("Crate A", &[&format!("{} - {}", BOC.0, BOC.1)]);
        engine.offer_track(BOC.0, BOC.1, BOC.2);
        engine.start_switched_on();
        assert!(
            downloads.is_dir(),
            "the engine creates a missing downloads folder"
        );
        assert!(
            !engine.data_dir.join("slskd").join("downloads").exists(),
            "no default downloads folder when the setting names another"
        );

        let first = engine.controller.run_now().expect("run-now");
        assert!(first.is_accepted(), "{first:?}");
        engine.wait_for_finished_runs(1);
        let staged = engine.finish_transfers_into(&downloads);
        assert_eq!(staged.len(), 1);
        let second = engine.controller.run_now().expect("second run-now");
        assert!(second.is_accepted(), "{second:?}");
        let delivered = engine
            .dest
            .join(crate_a.folder_name.as_str())
            .join(format!("{} - {}.mp3", BOC.0, BOC.1));
        wait_for(
            || delivered.exists(),
            "the file from the downloads folder delivered",
        );
        engine.wait_for_finished_runs(2);
        assert!(!staged[0].exists(), "delivery removed the staged file");
    }

    #[test]
    fn an_unwritable_engine_download_dir_leaves_the_services_stopped_without_a_panic() {
        use std::os::unix::fs::PermissionsExt;

        let engine = TestEngine::new();
        let read_only = engine.data_dir.parent().expect("root").join("read-only");
        std::fs::create_dir_all(&read_only).expect("create read-only folder");
        std::fs::set_permissions(&read_only, std::fs::Permissions::from_mode(0o555))
            .expect("chmod 0555");
        engine
            .engine_settings
            .set_download_dir(Some(&read_only.join("soulseek")))
            .expect("set downloads folder");

        let result = engine.controller.set_built_in_engine(true);
        std::fs::set_permissions(&read_only, std::fs::Permissions::from_mode(0o755))
            .expect("chmod back");
        assert!(result.is_ok(), "{result:?}");
        assert!(!engine.controller.engine_services_running());
        assert!(matches!(
            engine.controller.running_engine(),
            Err(SyncEngineControlError::EngineNotRunning)
        ));
    }

    #[test]
    fn the_engine_start_says_in_engine_log_whether_macos_opened_the_app_at_login() {
        for (origin, expected) in [
            (
                LaunchOrigin::LoginItem,
                "message=login launch: login item flag found",
            ),
            (
                LaunchOrigin::Ordinary,
                "message=login launch: no login item flag, an ordinary launch",
            ),
        ] {
            let engine = TestEngine::launched_as(origin);
            let (started, lines) = soulsync_test_support::capture_tracing(|| {
                engine.controller.set_built_in_engine(true)
            });
            started.expect("switch on");
            assert!(
                lines.iter().any(|line| line.starts_with("INFO")
                    && line.contains("soulsync_desktop_lib::engine_shell")
                    && line.contains(expected)),
                "{lines:#?}"
            );
        }
        assert!(is_engine_log_target("soulsync_desktop_lib::engine_shell"));
    }

    #[test]
    fn with_the_switch_off_nothing_new_runs_no_service_no_engine_log_no_power_observer() {
        let engine = TestEngine::new();
        let source = engine.text_source("Crate A", &["Burial - Archangel"]);

        let status = engine.controller.startup().expect("startup");
        assert!(!status.built_in_engine());
        // Give the background reap a moment, then check nothing of the engine started.
        wait_for(
            || engine.runtime.is_running(),
            "the engine runtime to be up",
        );
        assert!(!engine.controller.engine_services_running());
        assert!(matches!(
            engine.controller.running_engine(),
            Err(SyncEngineControlError::EngineNotRunning)
        ));
        assert!(
            !engine.data_dir.join("logs").exists(),
            "no logs folder and no engine.log while the switch is off"
        );
        assert!(
            !engine.data_dir.join("slskd").exists(),
            "no staging folders while the switch is off"
        );
        assert_eq!(engine.power.subscriptions(), 0, "no power observer");
        assert_eq!(
            engine.controller.run_now().expect("run-now"),
            RunNowOutcome::EngineOff
        );
        assert!(matches!(
            engine.controller.handle_power_event(PowerEvent::Sleep),
            Err(SyncEngineControlError::EngineNotRunning)
        ));
        assert!(engine
            .store
            .recent_pipeline_runs(10)
            .expect("runs")
            .is_empty());
        assert!(engine.journal().is_empty(), "slskd never started");

        // The library observer forward and the rename guard stay inert.
        engine
            .controller
            .forward_library_change(&folder_rename_change("Crate A", "Unsorted"));
        let after = engine
            .sources
            .list_sources()
            .expect("sources")
            .into_iter()
            .find(|record| record.id == source.id)
            .expect("source");
        assert_eq!(after.folder_name.as_str(), "Crate A");
        assert!(!engine.controller.guards_folder_renames());
        for name in ["Unsorted", "2026-01", "Crate A"] {
            assert!(
                engine
                    .controller
                    .check_folder_rename(&top_level_dest_folder(&engine, "Loose"), name)
                    .is_ok(),
                "{name}"
            );
        }
        assert_eq!(
            engine.controller.shares_before_root_change(),
            None,
            "a root change does nothing more while the switch is off"
        );
        assert!(engine
            .status
            .snapshot()
            .expect("status")
            .errors()
            .is_empty());
    }

    struct JournalRuntime(Arc<Mutex<Vec<String>>>);

    impl QuitEngineRuntime for JournalRuntime {
        fn shutdown_for_quit(
            &self,
        ) -> Result<soulsync_sync::runtime::ShutdownRuntimeOutcome, QuitStepError> {
            self.0
                .lock()
                .expect("journal")
                .push("runtime shutdown".to_string());
            Ok(soulsync_sync::runtime::ShutdownRuntimeOutcome::ShutDown)
        }
    }

    struct JournalDatabase(Arc<Mutex<Vec<String>>>);

    impl QuitDatabase for JournalDatabase {
        fn close_for_quit(&self) -> Result<(), QuitStepError> {
            self.0
                .lock()
                .expect("journal")
                .push("database close".to_string());
            Ok(())
        }
    }

    struct JournalGuard(Arc<Mutex<Vec<String>>>);

    impl QuitInstanceGuard for JournalGuard {
        fn release_for_quit(&self) {
            self.0
                .lock()
                .expect("journal")
                .push("socket release".to_string());
        }
    }

    #[test]
    fn quit_shuts_the_scheduler_down_before_slskd_the_engine_runtime_and_the_database() {
        let engine = TestEngine::new();
        engine.text_source("Crate A", &[&format!("{} - {}", BOC.0, BOC.1)]);
        engine.offer_track(BOC.0, BOC.1, BOC.2);
        // The search waits on the frozen fake clock, so the run is still in progress at quit.
        engine
            .slskd
            .set_call_delay(SlskdCall::StartSearch, Some(Duration::from_secs(3600)));
        engine.start_switched_on();
        assert!(engine.controller.run_now().expect("run-now").is_accepted());
        wait_for(
            || engine.slskd.call_count(SlskdCall::StartSearch) > 0,
            "the run to reach its search",
        );
        assert!(engine
            .store
            .get_running_pipeline_run()
            .expect("run")
            .is_some());

        let coordinator = QuitCoordinator::new(
            Arc::clone(&engine.controller),
            JournalRuntime(Arc::clone(&engine.journal)),
            JournalDatabase(Arc::clone(&engine.journal)),
            JournalGuard(Arc::clone(&engine.journal)),
        );
        coordinator.run(QuitTrigger::NormalExit);

        let journal = engine.journal();
        let after_start: Vec<&str> = journal
            .iter()
            .map(String::as_str)
            .skip_while(|entry| *entry == "slskd start")
            .collect();
        assert_eq!(
            after_start,
            vec![
                "slskd stop open_runs=0",
                "runtime shutdown",
                "database close",
                "socket release"
            ],
            "the scheduler closed its run before slskd stopped: {journal:?}"
        );
        let runs = engine.store.recent_pipeline_runs(10).expect("runs");
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].status, PipelineRunStatus::Interrupted);
        assert!(
            engine
                .slskd
                .stored_search_ids()
                .expect("searches")
                .is_empty(),
            "the owned search was stopped and deleted"
        );
        assert!(!engine.controller.engine_services_running());
        assert_eq!(engine.power.drops(), 1);
    }

    #[test]
    fn simulated_sleep_cancels_the_run_and_wake_resumes_after_two_login_checks() {
        let engine = TestEngine::new();
        engine.text_source("Crate A", &[&format!("{} - {}", BOC.0, BOC.1)]);
        engine.offer_track(BOC.0, BOC.1, BOC.2);
        engine
            .slskd
            .set_call_delay(SlskdCall::StartSearch, Some(Duration::from_secs(3600)));
        engine.start_switched_on();
        assert!(engine.controller.run_now().expect("run-now").is_accepted());
        wait_for(
            || engine.slskd.call_count(SlskdCall::StartSearch) > 0,
            "the run to reach its search",
        );

        engine
            .controller
            .handle_power_event(PowerEvent::Sleep)
            .expect("sleep");
        let runs = engine.wait_for_finished_runs(1);
        assert_eq!(runs[0].status, PipelineRunStatus::Interrupted);
        // Asleep: a request waits for wake.
        assert_eq!(
            engine.controller.run_now().expect("run-now"),
            RunNowOutcome::Deferred
        );

        // The macOS observer path: the subscription's sender reaches the same scheduler.
        engine.slskd.set_call_delay(SlskdCall::StartSearch, None);
        let sender = engine.power.senders.lock().expect("senders")[0].clone();
        crate::power::forward_power_event(&sender, PowerEvent::Wake, "test");
        // The deferred run starts after two logged-in checks a wake-check gap apart, which
        // the scheduler waits for on the fake clock.
        let mut steps = 0;
        wait_for(
            || {
                let finished = engine
                    .store
                    .recent_pipeline_runs(10)
                    .expect("runs")
                    .iter()
                    .filter(|run| run.finished_at.is_some())
                    .count();
                if finished < 2 && steps < 200 {
                    steps += 1;
                    engine.clock.advance(pacing::WAKE_CHECK_GAP);
                }
                finished >= 2
            },
            "the deferred run after the wake settled",
        );
        let runs = engine.wait_for_finished_runs(2);
        assert_eq!(runs[0].status, PipelineRunStatus::Completed, "{runs:?}");
        engine
            .controller
            .set_built_in_engine(false)
            .expect("switch off");
    }

    /// Move the engine's fake clock until `done`, one wake-check gap at a time.
    fn advance_until(engine: &TestEngine, what: &str, mut done: impl FnMut() -> bool) {
        let mut steps = 0;
        wait_for(
            || {
                if !done() && steps < 200 {
                    steps += 1;
                    engine.clock.advance(pacing::WAKE_CHECK_GAP);
                }
                done()
            },
            what,
        );
    }

    #[test]
    fn pause_cancels_the_run_and_resume_runs_it_again_after_two_login_checks() {
        let engine = TestEngine::new();
        engine.text_source("Crate A", &[&format!("{} - {}", BOC.0, BOC.1)]);
        engine.offer_track(BOC.0, BOC.1, BOC.2);
        engine
            .slskd
            .set_call_delay(SlskdCall::StartSearch, Some(Duration::from_secs(3600)));
        engine.start_switched_on();
        assert!(!engine.controller.engine_status().expect("status").paused());
        assert!(engine.controller.run_now().expect("run-now").is_accepted());
        wait_for(
            || engine.slskd.call_count(SlskdCall::StartSearch) > 0,
            "the run to reach its search",
        );

        let paused = engine.controller.set_paused(true).expect("pause");
        assert!(paused.paused(), "the answer carries the new status");
        assert!(engine.controller.engine_status().expect("status").paused());
        let runs = engine.wait_for_finished_runs(1);
        assert_eq!(runs[0].status, PipelineRunStatus::Interrupted);
        assert_eq!(
            engine.controller.run_now().expect("run-now"),
            RunNowOutcome::Paused,
            "a request waits for the resume"
        );
        assert!(engine.controller.set_paused(true).expect("again").paused());

        engine.slskd.set_call_delay(SlskdCall::StartSearch, None);
        let resumed = engine.controller.set_paused(false).expect("resume");
        assert!(!resumed.paused());
        advance_until(&engine, "the owed run after the resume settled", || {
            engine
                .store
                .recent_pipeline_runs(10)
                .expect("runs")
                .iter()
                .filter(|run| run.finished_at.is_some())
                .count()
                >= 2
        });
        let runs = engine.wait_for_finished_runs(2);
        assert_eq!(runs[0].status, PipelineRunStatus::Completed, "{runs:?}");
        assert!(!engine.controller.engine_status().expect("status").paused());
        engine
            .controller
            .set_built_in_engine(false)
            .expect("switch off");
    }

    #[test]
    fn set_paused_is_refused_while_the_built_in_engine_is_off_or_its_services_are_not_running() {
        let engine = TestEngine::new();
        assert!(!engine.controller.engine_services_running());
        for paused in [true, false] {
            assert!(matches!(
                engine.controller.set_paused(paused),
                Err(SyncEngineControlError::EngineNotRunning)
            ));
        }
        assert_eq!(
            engine.controller.engine_status().expect("status"),
            EngineStatus::disabled()
        );

        // The switch is on, but the services did not start.
        use std::os::unix::fs::PermissionsExt;
        let read_only = engine.data_dir.parent().expect("root").join("read-only");
        std::fs::create_dir_all(&read_only).expect("create read-only folder");
        std::fs::set_permissions(&read_only, std::fs::Permissions::from_mode(0o555))
            .expect("chmod 0555");
        engine
            .engine_settings
            .set_download_dir(Some(&read_only.join("soulseek")))
            .expect("set downloads folder");
        let switched = engine.controller.set_built_in_engine(true);
        std::fs::set_permissions(&read_only, std::fs::Permissions::from_mode(0o755))
            .expect("chmod back");
        assert!(switched.is_ok(), "{switched:?}");
        assert!(!engine.controller.engine_services_running());
        assert!(matches!(
            engine.controller.set_paused(true),
            Err(SyncEngineControlError::EngineNotRunning)
        ));
        assert!(!engine.controller.engine_status().expect("status").paused());
    }

    #[test]
    fn switching_the_engine_off_and_on_again_starts_it_unpaused() {
        let engine = TestEngine::new();
        engine.text_source("Crate A", &[&format!("{} - {}", BOC.0, BOC.1)]);
        engine.offer_track(BOC.0, BOC.1, BOC.2);
        engine.start_switched_on();
        assert!(engine.controller.set_paused(true).expect("pause").paused());

        let off = engine
            .controller
            .set_built_in_engine(false)
            .expect("switch off");
        assert_eq!(off, EngineStatus::disabled());
        assert!(matches!(
            engine.controller.set_paused(true),
            Err(SyncEngineControlError::EngineNotRunning)
        ));
        assert!(!engine.controller.engine_status().expect("status").paused());

        engine
            .controller
            .set_built_in_engine(true)
            .expect("switch on");
        assert!(!engine.controller.engine_status().expect("status").paused());
        assert!(engine.controller.run_now().expect("run-now").is_accepted());
        let runs = engine.wait_for_finished_runs(1);
        assert_eq!(runs[0].status, PipelineRunStatus::Completed, "{runs:?}");
        engine
            .controller
            .set_built_in_engine(false)
            .expect("switch off");
    }

    #[test]
    fn folder_renames_reach_delivery_only_while_the_engine_runs() {
        let engine = TestEngine::new();
        let source = engine.text_source("Crate A", &["Burial - Archangel"]);
        engine.start_switched_on();

        engine
            .controller
            .forward_library_change(&folder_rename_change("Crate A", "Crate B"));
        let folder = |engine: &TestEngine| {
            engine
                .sources
                .list_sources()
                .expect("sources")
                .into_iter()
                .find(|record| record.id == source.id)
                .expect("source")
                .folder_name
                .as_str()
                .to_string()
        };
        assert_eq!(folder(&engine), "Crate B");

        engine
            .controller
            .set_built_in_engine(false)
            .expect("switch off");
        engine
            .controller
            .forward_library_change(&folder_rename_change("Crate B", "Crate C"));
        assert_eq!(folder(&engine), "Crate B", "inert with the switch off");
    }

    #[test]
    fn a_folder_rename_delivery_refuses_is_logged_and_never_panics_out_of_the_observer() {
        let engine = TestEngine::new();
        let source = engine.text_source("Crate A", &["Burial - Archangel"]);
        engine.start_switched_on();

        // A rename the guard would have refused reaches the forward directly: delivery
        // refuses it, the forward logs the error and returns.
        let ((), lines) = soulsync_test_support::capture_tracing(|| {
            engine
                .controller
                .forward_library_change(&folder_rename_change("Crate A", "Unsorted"));
        });
        assert!(
            lines.iter().any(|line| line.starts_with("ERROR")
                && line.contains("source folder rename not recorded")),
            "{lines:#?}"
        );
        let after = engine
            .sources
            .list_sources()
            .expect("sources")
            .into_iter()
            .find(|record| record.id == source.id)
            .expect("source");
        assert_eq!(after.folder_name.as_str(), "Crate A");
        engine
            .controller
            .set_built_in_engine(false)
            .expect("switch off");
    }

    #[test]
    fn the_rename_guard_refuses_reserved_and_colliding_top_level_dest_names_only() {
        let engine = TestEngine::new();
        engine.text_source("Crate A", &["Burial - Archangel"]);
        let old = engine.text_source("Old Crate", &["Four Tet - Baby"]);
        engine.sources.delete_source(old.id).expect("soft delete");
        engine.start_switched_on();
        assert!(engine.controller.guards_folder_renames());

        let loose = top_level_dest_folder(&engine, "Loose");
        for (name, needle) in [
            ("Unsorted", "reserved"),
            ("2026-01", "reserved"),
            ("crate a", "Crate A"),
            ("Old Crate", "deleted source"),
        ] {
            let refused = engine
                .controller
                .check_folder_rename(&loose, name)
                .expect_err(name);
            assert!(refused.to_string().contains(needle), "{name}: {refused}");
        }
        assert!(engine
            .controller
            .check_folder_rename(&loose, "Fresh")
            .is_ok());
        // A case-only rename of a source's own folder is allowed.
        assert!(engine
            .controller
            .check_folder_rename(&top_level_dest_folder(&engine, "Crate A"), "CRATE A")
            .is_ok());
        // Subfolders and share folders are never checked.
        let mut sub = top_level_dest_folder(&engine, "Crate A/Sub");
        sub.is_top_level_dest_folder = false;
        assert!(engine
            .controller
            .check_folder_rename(&sub, "Unsorted")
            .is_ok());
        let share = ResolvedFolderLocation {
            root_kind: LibraryRootKind::Share,
            root_key: "share".to_string(),
            rel_path: "Shared".to_string(),
            is_top_level_dest_folder: false,
            abs_path: engine.share.join("Shared"),
        };
        assert!(engine
            .controller
            .check_folder_rename(&share, "Unsorted")
            .is_ok());
    }

    #[test]
    fn a_root_change_restarts_slskd_only_when_the_rendered_shares_change() {
        let engine = TestEngine::new();
        engine.start_switched_on();
        let restarts = |engine: &TestEngine| {
            engine
                .journal()
                .iter()
                .filter(|entry| *entry == "slskd restart")
                .count()
        };

        // Nothing changed: no restart.
        let before = engine
            .controller
            .shares_before_root_change()
            .expect("switch on");
        assert!(!engine
            .controller
            .library_roots_changed(before)
            .expect("same"));
        assert_eq!(restarts(&engine), 0);

        // A share root outside the dest root adds a share: one restart.
        let before = engine
            .controller
            .shares_before_root_change()
            .expect("switch on");
        let share = soulsync_core::app_paths::ShareRootPath::from_path(engine.share.clone())
            .expect("share root");
        engine
            .settings
            .set_share_root(Some(&share))
            .expect("set share");
        assert!(engine
            .controller
            .library_roots_changed(before)
            .expect("changed"));
        assert_eq!(restarts(&engine), 1);

        // Setting the same share root again: no restart.
        let before = engine
            .controller
            .shares_before_root_change()
            .expect("switch on");
        engine
            .settings
            .set_share_root(Some(&share))
            .expect("set share");
        assert!(!engine
            .controller
            .library_roots_changed(before)
            .expect("same"));
        assert_eq!(restarts(&engine), 1);

        // A dest root whose sentinel is gone is reported in EngineStatus.
        std::fs::remove_file(engine.dest.join(".soulsync-dest")).expect("remove sentinel");
        let before = engine
            .controller
            .shares_before_root_change()
            .expect("switch on");
        engine
            .controller
            .library_roots_changed(before)
            .expect("dest check");
        assert!(engine
            .status
            .snapshot()
            .expect("status")
            .errors()
            .iter()
            .any(|err| matches!(err, EngineError::DestUnavailable { .. })));
        engine
            .controller
            .set_built_in_engine(false)
            .expect("switch off");
    }

    struct BlockingRescan {
        calls: std::sync::atomic::AtomicUsize,
        release: Mutex<std::sync::mpsc::Receiver<()>>,
        entered: Mutex<std::sync::mpsc::Sender<()>>,
    }

    impl DestRescan for BlockingRescan {
        fn rescan_dest(&self) -> Result<(), DestRescanError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let _ = self.entered.lock().expect("entered").send(());
            let _ = self
                .release
                .lock()
                .expect("release")
                .recv_timeout(Duration::from_secs(10));
            Ok(())
        }
    }

    #[test]
    fn the_rescan_trigger_returns_at_once_and_merges_requests_during_a_rescan_into_one() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let trigger = CoalescingRescanTrigger::new();
        assert!(matches!(
            runtime.block_on(trigger.request_dest_rescan()),
            Err(soulsync_sync::delivery::RescanError::Unavailable { .. })
        ));

        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let rescan = Arc::new(BlockingRescan {
            calls: std::sync::atomic::AtomicUsize::new(0),
            release: Mutex::new(release_rx),
            entered: Mutex::new(entered_tx),
        });
        let target: Arc<dyn DestRescan> = rescan.clone();
        assert!(trigger.set_target(&target));

        // The first request starts a rescan and returns while it runs.
        runtime
            .block_on(trigger.request_dest_rescan())
            .expect("first request");
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("first rescan started");
        // Five more while it runs merge into one.
        for _ in 0..5 {
            runtime
                .block_on(trigger.request_dest_rescan())
                .expect("queued request");
        }
        release_tx.send(()).expect("release first");
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the merged rescan started");
        release_tx.send(()).expect("release second");
        wait_for(
            || !trigger.lock_queue().running,
            "the rescan thread to finish",
        );
        assert_eq!(rescan.calls.load(Ordering::SeqCst), 2);

        // After it finished, a new request starts a new rescan.
        release_tx.send(()).expect("pre-release third");
        runtime
            .block_on(trigger.request_dest_rescan())
            .expect("later request");
        wait_for(
            || rescan.calls.load(Ordering::SeqCst) == 3 && !trigger.lock_queue().running,
            "the third rescan",
        );
    }

    #[test]
    fn readiness_lines_go_to_engine_log_targets_once_per_change_and_hold_no_secret() {
        let gate = OutageLogGate::new();
        let readiness = EngineReadiness::new(gate.clone());
        let port = std::num::NonZeroU16::new(50_300).expect("port");
        let logged_in = EngineStatus::from_slskd(SlskdHelperState::LoggedIn { listen_port: port });
        let ((), lines) = soulsync_test_support::capture_tracing(|| {
            readiness.engine_started(&Ok(()));
            readiness.observe(&EngineStatus::from_slskd(SlskdHelperState::Starting));
            readiness.observe(&logged_in);
            readiness.observe(&logged_in);
        });
        let engine_lines: Vec<&String> = lines
            .iter()
            .filter(|line| line.contains("soulsync_desktop_lib::engine_shell"))
            .collect();
        assert!(
            engine_lines.iter().any(
                |line| line.starts_with("INFO") && line.contains("message=dest root available")
            ),
            "{lines:#?}"
        );
        assert_eq!(
            engine_lines
                .iter()
                .filter(|line| line.contains("message=slskd logged in"))
                .count(),
            1,
            "{lines:#?}"
        );
        assert!(is_engine_log_target("soulsync_desktop_lib::engine_shell"));
        assert!(!lines.is_empty());
        for line in &lines {
            assert!(!line.to_lowercase().contains("password"), "{line}");
            assert!(!line.contains("api_key"), "{line}");
        }

        // While the dest drive is missing, engine.log keeps the first repeated delivery line
        // and drops the rest until the dest root is seen available again.
        assert!(gate.admit(
            "soulsync_sync::delivery",
            "dest root unavailable, delivery refused"
        ));
        assert!(!gate.admit(
            "soulsync_sync::delivery",
            "dest root unavailable, delivery refused"
        ));
        assert!(!gate.admit(
            "soulsync_sync::scheduler",
            "dest root unavailable, startup preparation will be retried"
        ));
        assert!(gate.admit("soulsync_sync::pipeline", "pipeline run started"));
        assert!(gate.admit(
            "soulsync_desktop_lib::engine_shell",
            "dest root unavailable"
        ));
        let unavailable = {
            let store = EngineStatusStore::new_disabled(Arc::new(
                soulsync_sync::status::IgnoringEngineStatusObserver,
            ));
            store
                .set_slskd_state(SlskdHelperState::LoggedIn { listen_port: port })
                .expect("on");
            let missing = || Err::<(), String>("dest root or its sentinel is missing".to_string());
            store
                .record_dest_check(missing, Clone::clone)
                .expect("record")
                .expect_err("sentinel missing");
            store.snapshot().expect("unavailable")
        };
        let ((), lines) = soulsync_test_support::capture_tracing(|| {
            readiness.observe(&unavailable);
            readiness.observe(&unavailable);
            readiness.observe(&logged_in);
        });
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.starts_with("WARN")
                    && line.contains("message=dest root unavailable"))
                .count(),
            1,
            "{lines:#?}"
        );
        assert!(
            lines
                .iter()
                .any(|line| line.contains("message=dest root available")),
            "{lines:#?}"
        );
        assert!(
            gate.admit(
                "soulsync_sync::delivery",
                "dest root unavailable, delivery refused"
            ),
            "the gate opens again after the dest root came back"
        );

        // While slskd is not logged in, every tick fails the same way: one line until slskd is
        // seen logged in again.
        let tick =
            "poll tick failed cause=pipeline transfer poll failed: slskd helper is not running";
        let refused = EngineStatus::from_slskd(SlskdHelperState::Refused {
            reason: EngineError::OtherSlskdRunning { detail: None },
        });
        let ((), _) = soulsync_test_support::capture_tracing(|| readiness.observe(&refused));
        assert!(gate.admit("soulsync_sync::scheduler::run_loop", tick));
        assert!(!gate.admit("soulsync_sync::scheduler::run_loop", tick));
        assert!(!gate.admit("soulsync_sync::scheduler::run_loop", tick));
        let ((), _) = soulsync_test_support::capture_tracing(|| readiness.observe(&logged_in));
        assert!(
            gate.admit("soulsync_sync::scheduler::run_loop", tick),
            "the gate opens again once slskd logged in"
        );
    }

    #[test]
    fn engine_log_keeps_engine_targets_at_info_and_above_only() {
        use tracing::callsite::Identifier;
        use tracing::field::FieldSet;
        use tracing::metadata::Kind;
        use tracing::{Level, Metadata};

        struct Callsite;
        impl tracing::callsite::Callsite for Callsite {
            fn set_interest(&self, _: tracing::subscriber::Interest) {}
            fn metadata(&self) -> &Metadata<'_> {
                unreachable!("not registered")
            }
        }
        static CALLSITE: Callsite = Callsite;
        let meta = |target: &'static str, level: Level| {
            Metadata::new(
                "event",
                target,
                level,
                None,
                None,
                None,
                FieldSet::new(&["message"], Identifier(&CALLSITE)),
                Kind::EVENT,
            )
        };
        assert!(engine_log_accepts(&meta(
            "soulsync_sync::pipeline",
            Level::INFO
        )));
        assert!(engine_log_accepts(&meta(
            "soulsync_sync::delivery",
            Level::ERROR
        )));
        assert!(engine_log_accepts(&meta(
            "soulsync_desktop_lib::engine_shell",
            Level::WARN
        )));
        assert!(engine_log_accepts(&meta(
            "soulsync_desktop_lib::power",
            Level::INFO
        )));
        assert!(engine_log_accepts(&meta(
            "soulsync_desktop_lib::shutdown",
            Level::INFO
        )));
        assert!(!engine_log_accepts(&meta(
            "soulsync_sync::pipeline",
            Level::DEBUG
        )));
        assert!(!engine_log_accepts(&meta(
            "soulsync_desktop_lib",
            Level::INFO
        )));
        assert!(!engine_log_accepts(&meta(
            "soulsync_desktop_lib::commands",
            Level::ERROR
        )));
        assert!(!engine_log_accepts(&meta(
            "soulsync_core::library",
            Level::INFO
        )));
        assert!(!engine_log_accepts(&meta("soulsync_syncer", Level::INFO)));
    }
}
