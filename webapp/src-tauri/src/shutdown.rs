//! Unified idempotent application quit sequence and macOS `SIGTERM` handling.
//!
//! Normal quit (`RunEvent::Exit`), the last step of an unprevented `RunEvent::ExitRequested`,
//! and `SIGTERM` all enter [`QuitCoordinator`], which executes the exact same ordered sequence
//! once across all callers and threads:
//!
//! 1. Stop the sync engine: shut the Phase 5 `Scheduler` down first (it closes the pipeline run
//!    in progress as `interrupted` and sweeps owned slskd searches), send pending sync events,
//!    then stop the supervised `slskd` helper (cancelling in-flight slskd calls, sending
//!    `SIGTERM` to its process group, and falling back to `SIGKILL` after the 10-second grace
//!    period), and flush `engine.log`.
//! 2. Shut down the sync engine's dedicated [`EngineRuntime`] within
//!    [`DEFAULT_ENGINE_RUNTIME_SHUTDOWN_TIMEOUT`].
//! 3. Close `AppDb` (closing the read-only connection first, running
//!    `PRAGMA wal_checkpoint(TRUNCATE)`, and closing the writer connection).
//! 4. Release and remove the per-data-folder single-instance Unix socket.
//! 5. Exit the process cleanly once the steps above have finished.

use std::error::Error;
use std::fmt;
use std::io;
#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
#[cfg(unix)]
use std::sync::atomic::AtomicI32;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle, ThreadId};
use std::time::Duration;

use soulsync_core::app_db::{AppDb, AppDbError};
use soulsync_sync::runtime::{EngineRuntime, EngineRuntimeError, ShutdownRuntimeOutcome};

use crate::engine_shell::{SlskdHelperSupervisor, SyncEngineControlError, SyncEngineController};
use crate::single_instance::SingleInstanceGuard;
use crate::slskd_supervisor::{SlskdSupervisor, SlskdSupervisorError, StopOutcome};

/// Default grace period for shutting down [`EngineRuntime`] during application quit.
pub const DEFAULT_ENGINE_RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// Entry point that initiated the unified shutdown sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuitTrigger {
    /// Tauri `RunEvent::Exit` (normal quit such as Cmd+Q or menu Quit).
    NormalExit,
    /// Last step of Tauri `RunEvent::ExitRequested` when exit is not prevented.
    ExitRequested,
    /// POSIX `SIGTERM` received by the process.
    Sigterm,
}

impl fmt::Display for QuitTrigger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NormalExit => f.write_str("normal exit"),
            Self::ExitRequested => f.write_str("exit requested"),
            Self::Sigterm => f.write_str("SIGTERM"),
        }
    }
}

/// Typed error returned by one step of [`QuitCoordinator`].
#[derive(Debug)]
pub enum QuitStepError {
    Supervisor(SlskdSupervisorError),
    EngineControl(SyncEngineControlError),
    EngineRuntime(EngineRuntimeError),
    Database(AppDbError),
    Failed(String),
}

impl fmt::Display for QuitStepError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Supervisor(source) => write!(f, "{source}"),
            Self::EngineControl(source) => write!(f, "{source}"),
            Self::EngineRuntime(source) => write!(f, "{source}"),
            Self::Database(source) => write!(f, "{source}"),
            Self::Failed(reason) => write!(f, "{reason}"),
        }
    }
}

impl Error for QuitStepError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Supervisor(source) => Some(source),
            Self::EngineControl(source) => Some(source),
            Self::EngineRuntime(source) => Some(source),
            Self::Database(source) => Some(source),
            Self::Failed(_) => None,
        }
    }
}

/// Narrow seam for stopping the supervised `slskd` helper during quit.
pub trait QuitSupervisor: Send + Sync {
    fn stop_for_quit(&self) -> Result<StopOutcome, QuitStepError>;
}

impl QuitSupervisor for SlskdSupervisor {
    fn stop_for_quit(&self) -> Result<StopOutcome, QuitStepError> {
        self.stop().map_err(QuitStepError::Supervisor)
    }
}

impl<S: SlskdHelperSupervisor + 'static> QuitSupervisor for SyncEngineController<S> {
    fn stop_for_quit(&self) -> Result<StopOutcome, QuitStepError> {
        SyncEngineController::stop_for_quit(self).map_err(QuitStepError::EngineControl)
    }
}

impl<T: QuitSupervisor + ?Sized> QuitSupervisor for Arc<T> {
    fn stop_for_quit(&self) -> Result<StopOutcome, QuitStepError> {
        (**self).stop_for_quit()
    }
}

/// Narrow seam for shutting down the sync engine's dedicated tokio runtime during quit.
pub trait QuitEngineRuntime: Send + Sync {
    fn shutdown_for_quit(&self) -> Result<ShutdownRuntimeOutcome, QuitStepError>;
}

impl QuitEngineRuntime for EngineRuntime {
    fn shutdown_for_quit(&self) -> Result<ShutdownRuntimeOutcome, QuitStepError> {
        self.shutdown_timeout(DEFAULT_ENGINE_RUNTIME_SHUTDOWN_TIMEOUT)
            .map_err(QuitStepError::EngineRuntime)
    }
}

impl<T: QuitEngineRuntime + ?Sized> QuitEngineRuntime for Arc<T> {
    fn shutdown_for_quit(&self) -> Result<ShutdownRuntimeOutcome, QuitStepError> {
        (**self).shutdown_for_quit()
    }
}

/// Narrow seam for closing the app database and checkpointing its WAL during quit.
pub trait QuitDatabase: Send + Sync {
    fn close_for_quit(&self) -> Result<(), QuitStepError>;
}

impl QuitDatabase for AppDb {
    fn close_for_quit(&self) -> Result<(), QuitStepError> {
        self.close().map_err(QuitStepError::Database)
    }
}

impl<T: QuitDatabase + ?Sized> QuitDatabase for Arc<T> {
    fn close_for_quit(&self) -> Result<(), QuitStepError> {
        (**self).close_for_quit()
    }
}

/// Narrow seam for releasing the per-data-folder single-instance socket guard during quit.
pub trait QuitInstanceGuard: Send + Sync {
    fn release_for_quit(&self);
}

impl QuitInstanceGuard for SingleInstanceGuard {
    fn release_for_quit(&self) {
        self.release();
    }
}

impl<T: QuitInstanceGuard + ?Sized> QuitInstanceGuard for Arc<T> {
    fn release_for_quit(&self) {
        (**self).release_for_quit();
    }
}

/// Summary of the single execution of the unified quit sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuitReport {
    pub trigger: QuitTrigger,
    pub supervisor_outcome: Option<StopOutcome>,
    pub supervisor_error: Option<String>,
    pub runtime_outcome: Option<ShutdownRuntimeOutcome>,
    pub runtime_error: Option<String>,
    pub database_closed: bool,
    pub database_error: Option<String>,
    pub instance_guard_released: bool,
}

/// Outcome of triggering [`QuitCoordinator::run`] or [`QuitCoordinator::run_and_exit`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuitRunOutcome {
    /// This caller ran the shutdown sequence.
    Executed(QuitReport),
    /// Another trigger already ran (or is re-entrantly running on this thread) the sequence.
    AlreadyHandled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QuitState {
    Idle,
    InProgress { owner: ThreadId },
    Finished,
}

struct FinishGuard<'a> {
    state: &'a Mutex<QuitState>,
    finished: &'a Condvar,
}

impl Drop for FinishGuard<'_> {
    fn drop(&mut self) {
        let mut guard = match self.state.lock() {
            Ok(guard) => guard,
            Err(poison) => poison.into_inner(),
        };
        *guard = QuitState::Finished;
        self.finished.notify_all();
    }
}

/// Production quit coordinator wired into `webapp/src-tauri/src/lib.rs`.
pub type AppQuitCoordinator = QuitCoordinator<
    Arc<SyncEngineController>,
    Arc<EngineRuntime>,
    Arc<AppDb>,
    Arc<SingleInstanceGuard>,
>;

/// Executes the ordered quit sequence once across normal quit, exit requests, and `SIGTERM`.
pub struct QuitCoordinator<S, R, D, G> {
    supervisor: S,
    runtime: R,
    database: D,
    instance_guard: G,
    state: Mutex<QuitState>,
    finished: Condvar,
    exit_invoked: AtomicBool,
}

impl<S, R, D, G> QuitCoordinator<S, R, D, G>
where
    S: QuitSupervisor,
    R: QuitEngineRuntime,
    D: QuitDatabase,
    G: QuitInstanceGuard,
{
    pub fn new(supervisor: S, runtime: R, database: D, instance_guard: G) -> Self {
        Self {
            supervisor,
            runtime,
            database,
            instance_guard,
            state: Mutex::new(QuitState::Idle),
            finished: Condvar::new(),
            exit_invoked: AtomicBool::new(false),
        }
    }

    /// Run Steps 1 through 4 at most once across all triggers and threads.
    ///
    /// If another thread is currently executing shutdown, this call waits until all four steps
    /// complete before returning [`QuitRunOutcome::AlreadyHandled`], so no caller can exit the
    /// process while `slskd` shutdown, `EngineRuntime` shutdown, or `AppDb` WAL checkpointing is
    /// still in progress.
    pub fn run(&self, trigger: QuitTrigger) -> QuitRunOutcome {
        let mut guard = match self.state.lock() {
            Ok(guard) => guard,
            Err(poison) => poison.into_inner(),
        };
        let current_thread = thread::current().id();
        loop {
            match *guard {
                QuitState::Idle => {
                    *guard = QuitState::InProgress {
                        owner: current_thread,
                    };
                    break;
                }
                QuitState::InProgress { owner } if owner == current_thread => {
                    return QuitRunOutcome::AlreadyHandled;
                }
                QuitState::InProgress { .. } => {
                    guard = match self.finished.wait(guard) {
                        Ok(guard) => guard,
                        Err(poison) => poison.into_inner(),
                    };
                }
                QuitState::Finished => {
                    return QuitRunOutcome::AlreadyHandled;
                }
            }
        }
        drop(guard);

        let _finish_guard = FinishGuard {
            state: &self.state,
            finished: &self.finished,
        };

        tracing::info!("running shutdown sequence (trigger={trigger})");

        // Step 1: stop the slskd helper supervisor (cancels in-flight calls, sends SIGTERM,
        // falls back to SIGKILL after grace period). Errors never skip Steps 2 through 4.
        let (supervisor_outcome, supervisor_error) = match self.supervisor.stop_for_quit() {
            Ok(outcome) => {
                tracing::info!("shutdown step 1: slskd supervisor stopped ({outcome:?})");
                (Some(outcome), None)
            }
            Err(err) => {
                tracing::warn!("shutdown step 1: failed to stop slskd supervisor: {err}");
                (None, Some(err.to_string()))
            }
        };

        // Step 2: shut down the sync engine's utility-QoS runtime before closing AppDb so no
        // engine task holds an AppDb lock during WAL checkpointing. Errors never skip Steps 3-4.
        let (runtime_outcome, runtime_error) = match self.runtime.shutdown_for_quit() {
            Ok(outcome) => {
                tracing::info!("shutdown step 2: sync engine runtime shut down ({outcome:?})");
                (Some(outcome), None)
            }
            Err(err) => {
                tracing::warn!("shutdown step 2: failed to shut down sync engine runtime: {err}");
                (None, Some(err.to_string()))
            }
        };

        // Step 3: close AppDb so SQLite closes the reader, runs PRAGMA wal_checkpoint(TRUNCATE),
        // and closes the writer. Errors never skip Step 4.
        let (database_closed, database_error) = match self.database.close_for_quit() {
            Ok(()) => {
                tracing::info!("shutdown step 3: app database closed and WAL checkpointed");
                (true, None)
            }
            Err(err) => {
                tracing::warn!("shutdown step 3: failed to close app database cleanly: {err}");
                (false, Some(err.to_string()))
            }
        };

        // Step 4: release the single-instance guard and remove its Unix socket file cleanly.
        self.instance_guard.release_for_quit();
        tracing::info!("shutdown step 4: single-instance socket released");

        QuitRunOutcome::Executed(QuitReport {
            trigger,
            supervisor_outcome,
            supervisor_error,
            runtime_outcome,
            runtime_error,
            database_closed,
            database_error,
            instance_guard_released: true,
        })
    }

    /// Run Steps 1 through 4 (or wait for an in-progress run to finish) and then invoke
    /// `exit_fn(exit_code)` at most once.
    pub fn run_and_exit<F>(
        &self,
        trigger: QuitTrigger,
        exit_code: i32,
        exit_fn: F,
    ) -> QuitRunOutcome
    where
        F: FnOnce(i32),
    {
        let outcome = self.run(trigger);
        if self
            .exit_invoked
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            exit_fn(exit_code);
        }
        outcome
    }
}

/// Typed errors returned when installing [`SigtermHandler`].
#[derive(Debug)]
pub enum SignalHandlerError {
    /// Another [`SigtermHandler`] is already active in this process.
    AlreadyInstalled,
    /// Creating the self-pipe for async-signal-safe wakeup failed.
    CreatePipe(io::Error),
    /// Configuring `FD_CLOEXEC` or `O_NONBLOCK` on a signal pipe descriptor failed.
    ConfigurePipe(io::Error),
    /// Registering the POSIX `SIGTERM` signal action failed.
    RegisterSigaction(io::Error),
    /// Spawning the dedicated `SIGTERM` watcher thread failed.
    SpawnWatcher(io::Error),
    /// `SIGTERM` handling is unsupported on this platform.
    Unsupported,
}

impl fmt::Display for SignalHandlerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyInstalled => f.write_str("a SIGTERM handler is already installed"),
            Self::CreatePipe(source) => write!(f, "failed to create SIGTERM wake pipe: {source}"),
            Self::ConfigurePipe(source) => {
                write!(f, "failed to configure SIGTERM wake pipe: {source}")
            }
            Self::RegisterSigaction(source) => {
                write!(f, "failed to register SIGTERM signal handler: {source}")
            }
            Self::SpawnWatcher(source) => {
                write!(f, "failed to spawn SIGTERM watcher thread: {source}")
            }
            Self::Unsupported => f.write_str("SIGTERM signal handling is unsupported on this OS"),
        }
    }
}

impl Error for SignalHandlerError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::CreatePipe(source)
            | Self::ConfigurePipe(source)
            | Self::RegisterSigaction(source)
            | Self::SpawnWatcher(source) => Some(source),
            Self::AlreadyInstalled | Self::Unsupported => None,
        }
    }
}

#[cfg(unix)]
static SIGTERM_PIPE_WRITE_FD: AtomicI32 = AtomicI32::new(-1);

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "dragonfly"
))]
unsafe fn errno_ptr() -> *mut libc::c_int {
    libc::__error()
}

#[cfg(target_os = "linux")]
unsafe fn errno_ptr() -> *mut libc::c_int {
    libc::__errno_location()
}

#[cfg(unix)]
extern "C" fn handle_sigterm(_sig: libc::c_int) {
    // SAFETY: `errno_ptr()` and `libc::write` are POSIX async-signal-safe, perform no
    // allocations, and take no locks. The descriptor is configured `O_NONBLOCK` so a storm of
    // repeated `SIGTERM` signals never blocks the signal handler.
    unsafe {
        let err_ptr = errno_ptr();
        let saved_errno = *err_ptr;
        let fd = SIGTERM_PIPE_WRITE_FD.load(Ordering::Acquire);
        if fd >= 0 {
            let byte: u8 = b'T';
            let _ = libc::write(fd, (&byte as *const u8).cast::<libc::c_void>(), 1);
        }
        *err_ptr = saved_errno;
    }
}

#[cfg(unix)]
fn configure_cloexec_nonblocking(fd: libc::c_int) -> Result<(), SignalHandlerError> {
    // SAFETY: `fd` is a valid open pipe descriptor owned by the caller.
    let fd_flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if fd_flags < 0 {
        return Err(SignalHandlerError::ConfigurePipe(io::Error::last_os_error()));
    }
    if unsafe { libc::fcntl(fd, libc::F_SETFD, fd_flags | libc::FD_CLOEXEC) } < 0 {
        return Err(SignalHandlerError::ConfigurePipe(io::Error::last_os_error()));
    }

    let fl_flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if fl_flags < 0 {
        return Err(SignalHandlerError::ConfigurePipe(io::Error::last_os_error()));
    }
    if unsafe { libc::fcntl(fd, libc::F_SETFL, fl_flags | libc::O_NONBLOCK) } < 0 {
        return Err(SignalHandlerError::ConfigurePipe(io::Error::last_os_error()));
    }
    Ok(())
}

#[cfg(unix)]
fn create_cloexec_nonblocking_pipe() -> Result<(OwnedFd, OwnedFd), SignalHandlerError> {
    let mut fds = [-1 as libc::c_int; 2];
    // SAFETY: `fds` points to two writable `c_int` slots for `pipe(2)`.
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return Err(SignalHandlerError::CreatePipe(io::Error::last_os_error()));
    }
    // SAFETY: `pipe(2)` succeeded and returned two newly opened file descriptors.
    let read_fd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let write_fd = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    configure_cloexec_nonblocking(read_fd.as_raw_fd())?;
    configure_cloexec_nonblocking(write_fd.as_raw_fd())?;
    Ok((read_fd, write_fd))
}

#[cfg(unix)]
fn run_sigterm_watcher<F>(sig_read: OwnedFd, stop_read: OwnedFd, on_sigterm: F)
where
    F: FnOnce() + Send + 'static,
{
    // Guarantee at least this thread can receive process-directed `SIGTERM` even if a parent
    // process or third-party thread masked it.
    // SAFETY: `sigemptyset`, `sigaddset`, and `pthread_sigmask` operate on an initialized stack
    // `sigset_t`.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGTERM);
        libc::pthread_sigmask(libc::SIG_UNBLOCK, &set, std::ptr::null_mut());
    }

    let mut poll_fds = [
        libc::pollfd {
            fd: sig_read.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: stop_read.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
    ];

    loop {
        poll_fds[0].revents = 0;
        poll_fds[1].revents = 0;

        // SAFETY: Both descriptors remain owned and open for the duration of `poll(2)`.
        let rc = unsafe { libc::poll(poll_fds.as_mut_ptr(), poll_fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            tracing::warn!("SIGTERM watcher poll failed: {err}");
            return;
        }

        if (poll_fds[0].revents & libc::POLLIN) != 0 {
            let mut buf = [0u8; 32];
            loop {
                // SAFETY: `sig_read` is a valid non-blocking pipe read descriptor.
                let n = unsafe {
                    libc::read(
                        sig_read.as_raw_fd(),
                        buf.as_mut_ptr().cast::<libc::c_void>(),
                        buf.len(),
                    )
                };
                if n <= 0 {
                    break;
                }
            }
            on_sigterm();
            return;
        }

        if poll_fds[1].revents != 0
            || (poll_fds[0].revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0
        {
            return;
        }
    }
}

/// Active process-wide `SIGTERM` signal handler using an async-signal-safe self-pipe and a
/// dedicated watcher thread that hands off to the normal quit path.
///
/// The signal handler stays installed without `SA_RESETHAND`, so repeated `SIGTERM` signals
/// while shutdown is running cannot kill the process before `slskd` stops and `AppDb` checkpoints.
#[cfg(unix)]
pub struct SigtermHandler {
    previous_action: libc::sigaction,
    _sig_write: OwnedFd,
    stop_write: Option<OwnedFd>,
    watcher: Option<JoinHandle<()>>,
}

#[cfg(unix)]
impl fmt::Debug for SigtermHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SigtermHandler")
            .field("active", &self.watcher.is_some())
            .finish()
    }
}

#[cfg(unix)]
impl SigtermHandler {
    /// Install the `SIGTERM` signal handler and spawn its watcher thread.
    ///
    /// When `SIGTERM` arrives, the signal handler writes a single byte to the non-blocking
    /// self-pipe and returns immediately; the watcher thread wakes outside signal context and
    /// invokes `on_sigterm` once.
    pub fn install<F>(on_sigterm: F) -> Result<Self, SignalHandlerError>
    where
        F: FnOnce() + Send + 'static,
    {
        let (sig_read, sig_write) = create_cloexec_nonblocking_pipe()?;
        let (stop_read, stop_write) = create_cloexec_nonblocking_pipe()?;
        let raw_sig_write = sig_write.as_raw_fd();

        if SIGTERM_PIPE_WRITE_FD
            .compare_exchange(-1, raw_sig_write, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err(SignalHandlerError::AlreadyInstalled);
        }

        // SAFETY: `action` and `previous_action` are valid `libc::sigaction` values.
        // `handle_sigterm` performs only async-signal-safe operations, and `SA_RESTART` keeps
        // unrelated blocking syscalls from failing with `EINTR`.
        let mut previous_action: libc::sigaction = unsafe { std::mem::zeroed() };
        let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
        action.sa_sigaction = handle_sigterm as *const () as libc::sighandler_t;
        action.sa_flags = libc::SA_RESTART;
        unsafe {
            libc::sigemptyset(&mut action.sa_mask);
        }
        if unsafe { libc::sigaction(libc::SIGTERM, &action, &mut previous_action) } != 0 {
            let err = io::Error::last_os_error();
            SIGTERM_PIPE_WRITE_FD.store(-1, Ordering::SeqCst);
            return Err(SignalHandlerError::RegisterSigaction(err));
        }

        let watcher = match thread::Builder::new()
            .name("soulsync-sigterm".to_string())
            .spawn(move || run_sigterm_watcher(sig_read, stop_read, on_sigterm))
        {
            Ok(handle) => handle,
            Err(err) => {
                // SAFETY: Restores the previous `SIGTERM` disposition saved above.
                unsafe {
                    let _ = libc::sigaction(libc::SIGTERM, &previous_action, std::ptr::null_mut());
                }
                SIGTERM_PIPE_WRITE_FD.store(-1, Ordering::SeqCst);
                return Err(SignalHandlerError::SpawnWatcher(err));
            }
        };

        Ok(Self {
            previous_action,
            _sig_write: sig_write,
            stop_write: Some(stop_write),
            watcher: Some(watcher),
        })
    }
}

#[cfg(unix)]
impl Drop for SigtermHandler {
    fn drop(&mut self) {
        // Restore previous SIGTERM disposition first, then detach the signal pipe write fd and
        // close the stop pipe write end (`POLLHUP`) so the watcher exits cleanly without writing
        // to a potentially closed pipe.
        // SAFETY: `previous_action` was populated by `sigaction` during `install`.
        unsafe {
            let _ = libc::sigaction(libc::SIGTERM, &self.previous_action, std::ptr::null_mut());
        }
        SIGTERM_PIPE_WRITE_FD.store(-1, Ordering::SeqCst);
        drop(self.stop_write.take());

        if let Some(handle) = self.watcher.take() {
            if handle.thread().id() != thread::current().id() {
                let _ = handle.join();
            }
        }
    }
}

#[cfg(not(unix))]
#[derive(Debug)]
pub struct SigtermHandler;

#[cfg(not(unix))]
impl SigtermHandler {
    pub fn install<F>(_on_sigterm: F) -> Result<Self, SignalHandlerError>
    where
        F: FnOnce() + Send + 'static,
    {
        Err(SignalHandlerError::Unsupported)
    }
}
