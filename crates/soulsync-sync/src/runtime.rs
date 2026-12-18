//! Dedicated tokio runtime for the sync engine with macOS utility quality-of-service worker threads.
//!
//! # Architecture and design choice
//!
//! Two ownership shapes were compared:
//!
//! 1. Move a bare `tokio::runtime::Runtime` into `shutdown_timeout(self, timeout)` by value.
//!    Because `EngineRuntime` is shared across `AppState`, `SyncEngineController`, and
//!    `AppQuitCoordinator` via `Arc<EngineRuntime>`, a by-value shutdown forces callers to track a
//!    separate wrapper mutex or drop order everywhere.
//! 2. Encapsulate `RwLock<Option<tokio::runtime::Runtime>>` inside `EngineRuntime` so shared
//!    `Arc<EngineRuntime>` handles spawn concurrently under a shared read lock while
//!    `shutdown_timeout(&self, timeout)` takes the write lock, extracts the runtime, releases the
//!    lock before waiting, and returns [`ShutdownRuntimeOutcome::AlreadyShutDown`] on repeat calls.
//!
//! This module uses shape 2, with a lightweight shutdown-phase condvar separate from the runtime
//! `RwLock` so concurrent `shutdown_timeout` callers wait for shutdown to finish without blocking
//! in-flight tasks that query `is_running()` or attempt to spawn.
//!
//! # Thread priority and invariants
//!
//! - Separate from Tauri's async runtime so sync searches, source ingestion, and helper startup
//!   never starve the audio player, UI commands, or embedded audio server.
//! - On macOS (`#[cfg(target_os = "macos")]`), worker and blocking pool threads call
//!   `libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_UTILITY, 0)` inside
//!   `on_thread_start`. Utility QoS prioritizes UI and audio playback without throttling disk or
//!   network I/O the way background QoS would.

use std::error::Error;
use std::fmt;
use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::sync::{Condvar, Mutex, RwLock};
use std::thread::{self, ThreadId};
use std::time::Duration;

use tokio::runtime::{Builder, Handle, Runtime};
use tokio::task::JoinHandle;

/// Default worker thread name assigned to the sync engine runtime.
pub const DEFAULT_ENGINE_THREAD_NAME: &str = "soulsync-engine-worker";

/// Configuration for building an [`EngineRuntime`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineRuntimeConfig {
    /// Optional explicit worker thread count; `None` lets tokio pick its default.
    pub worker_threads: Option<NonZeroUsize>,
    /// Name prefix assigned to each worker thread.
    pub thread_name: String,
}

impl Default for EngineRuntimeConfig {
    fn default() -> Self {
        Self {
            worker_threads: None,
            thread_name: DEFAULT_ENGINE_THREAD_NAME.to_string(),
        }
    }
}

/// Outcome of calling [`EngineRuntime::shutdown_timeout`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShutdownRuntimeOutcome {
    /// The runtime was active and has now been shut down.
    ShutDown,
    /// Shutdown had already completed on an earlier call.
    AlreadyShutDown,
}

/// Typed errors returned by [`EngineRuntime`].
#[derive(Debug)]
pub enum EngineRuntimeError {
    /// Building the underlying multi-thread tokio runtime failed.
    Build(io::Error),
    /// The runtime has already been shut down and no longer accepts tasks.
    ShutDown,
    /// The internal runtime lock was poisoned by a panic on another thread.
    LockPoisoned,
}

impl fmt::Display for EngineRuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Build(source) => write!(f, "failed to build sync engine runtime: {source}"),
            Self::ShutDown => write!(f, "sync engine runtime has shut down"),
            Self::LockPoisoned => write!(f, "sync engine runtime lock poisoned"),
        }
    }
}

impl Error for EngineRuntimeError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Build(source) => Some(source),
            Self::ShutDown | Self::LockPoisoned => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ShutdownPhase {
    Active,
    InProgress { owner: ThreadId },
    Completed,
}

struct ShutdownCompletionGuard<'a> {
    phase: &'a Mutex<ShutdownPhase>,
    completed: &'a Condvar,
}

impl Drop for ShutdownCompletionGuard<'_> {
    fn drop(&mut self) {
        let mut guard = match self.phase.lock() {
            Ok(guard) => guard,
            Err(poison) => poison.into_inner(),
        };
        *guard = ShutdownPhase::Completed;
        self.completed.notify_all();
    }
}

#[cfg(target_os = "macos")]
fn apply_utility_qos_to_current_thread() {
    // SAFETY: `pthread_set_qos_class_self_np` adjusts only the calling thread's QoS class using
    // plain value arguments. Use `QOS_CLASS_UTILITY` (never `QOS_CLASS_BACKGROUND`) so macOS
    // prioritizes UI and audio playback without throttling disk or network I/O.
    let rc =
        unsafe { libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_UTILITY, 0) };
    if rc != 0 {
        tracing::warn!(
            errno = rc,
            "failed to set QOS_CLASS_UTILITY on sync engine runtime thread"
        );
    }
}

/// Dedicated multi-thread tokio runtime for the sync engine.
///
/// Shared across engine services and desktop shell coordinators through `Arc<EngineRuntime>`.
pub struct EngineRuntime {
    runtime: RwLock<Option<Runtime>>,
    shutdown_phase: Mutex<ShutdownPhase>,
    shutdown_completed: Condvar,
}

impl fmt::Debug for EngineRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EngineRuntime")
            .field("running", &self.is_running())
            .finish()
    }
}

impl EngineRuntime {
    /// Build a sync engine runtime with [`EngineRuntimeConfig::default`].
    pub fn new() -> Result<Self, EngineRuntimeError> {
        Self::with_config(EngineRuntimeConfig::default())
    }

    /// Build a sync engine runtime with explicit worker settings.
    pub fn with_config(config: EngineRuntimeConfig) -> Result<Self, EngineRuntimeError> {
        let mut builder = Builder::new_multi_thread();
        builder.enable_all();

        if let Some(worker_threads) = config.worker_threads {
            builder.worker_threads(worker_threads.get());
        }

        let thread_name = if config.thread_name.trim().is_empty() {
            DEFAULT_ENGINE_THREAD_NAME.to_string()
        } else {
            config.thread_name
        };
        builder.thread_name(thread_name);

        #[cfg(target_os = "macos")]
        builder.on_thread_start(apply_utility_qos_to_current_thread);

        let runtime = builder.build().map_err(EngineRuntimeError::Build)?;
        Ok(Self {
            runtime: RwLock::new(Some(runtime)),
            shutdown_phase: Mutex::new(ShutdownPhase::Active),
            shutdown_completed: Condvar::new(),
        })
    }

    /// Return `true` while the underlying runtime has not been shut down.
    pub fn is_running(&self) -> bool {
        self.runtime
            .read()
            .ok()
            .is_some_and(|guard| guard.is_some())
    }

    /// Return a cloneable [`tokio::runtime::Handle`] while the runtime is active.
    pub fn handle(&self) -> Result<Handle, EngineRuntimeError> {
        let guard = self
            .runtime
            .read()
            .map_err(|_| EngineRuntimeError::LockPoisoned)?;
        let runtime = guard.as_ref().ok_or(EngineRuntimeError::ShutDown)?;
        Ok(runtime.handle().clone())
    }

    /// Spawn an async task onto the engine runtime's utility-class worker pool.
    pub fn spawn<F>(&self, future: F) -> Result<JoinHandle<F::Output>, EngineRuntimeError>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let guard = self
            .runtime
            .read()
            .map_err(|_| EngineRuntimeError::LockPoisoned)?;
        let runtime = guard.as_ref().ok_or(EngineRuntimeError::ShutDown)?;
        Ok(runtime.spawn(future))
    }

    /// Spawn a blocking task onto the engine runtime's blocking pool.
    pub fn spawn_blocking<F, R>(&self, func: F) -> Result<JoinHandle<R>, EngineRuntimeError>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let guard = self
            .runtime
            .read()
            .map_err(|_| EngineRuntimeError::LockPoisoned)?;
        let runtime = guard.as_ref().ok_or(EngineRuntimeError::ShutDown)?;
        Ok(runtime.spawn_blocking(func))
    }

    /// Shut down the runtime idempotently, waiting up to `timeout` for in-flight tasks.
    pub fn shutdown_timeout(
        &self,
        timeout: Duration,
    ) -> Result<ShutdownRuntimeOutcome, EngineRuntimeError> {
        let current_thread = thread::current().id();
        {
            let mut phase = match self.shutdown_phase.lock() {
                Ok(guard) => guard,
                Err(poison) => poison.into_inner(),
            };
            loop {
                match *phase {
                    ShutdownPhase::Active => {
                        *phase = ShutdownPhase::InProgress {
                            owner: current_thread,
                        };
                        break;
                    }
                    ShutdownPhase::InProgress { owner } if owner == current_thread => {
                        return Ok(ShutdownRuntimeOutcome::AlreadyShutDown);
                    }
                    ShutdownPhase::InProgress { .. } => {
                        phase = match self.shutdown_completed.wait(phase) {
                            Ok(guard) => guard,
                            Err(poison) => poison.into_inner(),
                        };
                    }
                    ShutdownPhase::Completed => {
                        return Ok(ShutdownRuntimeOutcome::AlreadyShutDown);
                    }
                }
            }
        }

        let _completion_guard = ShutdownCompletionGuard {
            phase: &self.shutdown_phase,
            completed: &self.shutdown_completed,
        };

        let runtime = {
            let mut guard = self
                .runtime
                .write()
                .map_err(|_| EngineRuntimeError::LockPoisoned)?;
            guard.take()
        };

        match runtime {
            Some(runtime) => {
                runtime.shutdown_timeout(timeout);
                Ok(ShutdownRuntimeOutcome::ShutDown)
            }
            None => Ok(ShutdownRuntimeOutcome::AlreadyShutDown),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashMap;
    use std::sync::{mpsc, Arc, Condvar, Mutex};
    use std::thread::ThreadId;
    use std::time::Instant;

    #[test]
    fn runtime_starts_runs_async_and_blocking_tasks_and_shuts_down_idempotently() {
        let runtime = EngineRuntime::new().expect("build default EngineRuntime");
        assert!(runtime.is_running());

        let caller_tid = std::thread::current().id();
        let handle = runtime.handle().expect("active handle");

        let (async_tid, async_name, async_value) = handle.block_on(async {
            runtime
                .spawn(async {
                    let current = std::thread::current();
                    (
                        current.id(),
                        current.name().unwrap_or_default().to_string(),
                        41 + 1,
                    )
                })
                .expect("spawn async task")
                .await
                .expect("join async task")
        });
        assert_eq!(async_value, 42);
        assert_ne!(async_tid, caller_tid);
        assert_eq!(async_name, DEFAULT_ENGINE_THREAD_NAME);

        let (blocking_tid, blocking_name, blocking_value) = handle.block_on(async {
            runtime
                .spawn_blocking(|| {
                    let current = std::thread::current();
                    (
                        current.id(),
                        current.name().unwrap_or_default().to_string(),
                        "ok",
                    )
                })
                .expect("spawn blocking task")
                .await
                .expect("join blocking task")
        });
        assert_eq!(blocking_value, "ok");
        assert_ne!(blocking_tid, caller_tid);
        assert_eq!(blocking_name, DEFAULT_ENGINE_THREAD_NAME);

        drop(handle);

        let first = runtime
            .shutdown_timeout(Duration::from_secs(2))
            .expect("first shutdown");
        assert_eq!(first, ShutdownRuntimeOutcome::ShutDown);
        assert!(!runtime.is_running());

        let second = runtime
            .shutdown_timeout(Duration::from_secs(2))
            .expect("second shutdown is harmless");
        assert_eq!(second, ShutdownRuntimeOutcome::AlreadyShutDown);
        assert!(!runtime.is_running());

        assert!(matches!(
            runtime.handle(),
            Err(EngineRuntimeError::ShutDown)
        ));
        assert!(matches!(
            runtime.spawn(async { 1 }),
            Err(EngineRuntimeError::ShutDown)
        ));
        assert!(matches!(
            runtime.spawn_blocking(|| 1),
            Err(EngineRuntimeError::ShutDown)
        ));
    }

    #[test]
    fn runtime_runs_on_threads_separate_from_external_tokio_runtime() {
        let external = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("external-tauri-like-worker")
            .enable_all()
            .build()
            .expect("build external runtime");

        let engine = EngineRuntime::with_config(EngineRuntimeConfig {
            worker_threads: NonZeroUsize::new(2),
            thread_name: DEFAULT_ENGINE_THREAD_NAME.to_string(),
        })
        .expect("build engine runtime");

        let (ext_tid, ext_name, eng_tid, eng_name) = external.block_on(async {
            let ext_current = std::thread::current();
            let ext_tid = ext_current.id();
            let ext_name = ext_current.name().unwrap_or_default().to_string();

            let (eng_tid, eng_name) = engine
                .spawn(async {
                    let cur = std::thread::current();
                    (cur.id(), cur.name().unwrap_or_default().to_string())
                })
                .expect("spawn onto engine runtime")
                .await
                .expect("join engine task");

            (ext_tid, ext_name, eng_tid, eng_name)
        });

        assert_ne!(ext_tid, eng_tid);
        assert_ne!(ext_name, eng_name);
        assert_eq!(eng_name, DEFAULT_ENGINE_THREAD_NAME);

        assert_eq!(
            engine
                .shutdown_timeout(Duration::from_secs(2))
                .expect("shutdown engine runtime"),
            ShutdownRuntimeOutcome::ShutDown
        );
        external.shutdown_timeout(Duration::from_secs(2));
    }

    #[test]
    fn runtime_shutdown_cancels_in_flight_async_task_and_bounds_blocking_wait() {
        struct DropNotifier(Option<mpsc::Sender<()>>);
        impl Drop for DropNotifier {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }

        let runtime = EngineRuntime::with_config(EngineRuntimeConfig {
            worker_threads: NonZeroUsize::new(2),
            thread_name: DEFAULT_ENGINE_THREAD_NAME.to_string(),
        })
        .expect("build engine runtime");

        let (async_started_tx, async_started_rx) = mpsc::channel();
        let (async_dropped_tx, async_dropped_rx) = mpsc::channel();
        let async_handle = runtime
            .spawn(async move {
                let _drop_guard = DropNotifier(Some(async_dropped_tx));
                let _ = async_started_tx.send(());
                std::future::pending::<()>().await;
            })
            .expect("spawn long-running async task");

        async_started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("async task started");

        let (blocking_started_tx, blocking_started_rx) = mpsc::channel();
        let (blocking_release_tx, blocking_release_rx) = mpsc::channel();
        let (blocking_done_tx, blocking_done_rx) = mpsc::channel();
        let _blocking_handle = runtime
            .spawn_blocking(move || {
                let _ = blocking_started_tx.send(());
                let _ = blocking_release_rx.recv_timeout(Duration::from_secs(10));
                let _ = blocking_done_tx.send(());
            })
            .expect("spawn blocking task");

        blocking_started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("blocking task started");

        let grace = Duration::from_millis(120);
        let started_shutdown = Instant::now();
        let outcome = runtime
            .shutdown_timeout(grace)
            .expect("shutdown within grace period");
        let elapsed = started_shutdown.elapsed();

        assert_eq!(outcome, ShutdownRuntimeOutcome::ShutDown);
        assert!(!runtime.is_running());

        // Async task was cancelled and dropped during shutdown. Tokio drops a cancelled task's
        // future before it marks the task complete, so the drop signal can arrive while
        // `is_finished()` is still false: join the handle instead.
        async_dropped_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("in-flight async task dropped on shutdown");
        let joined = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("build join runtime")
            .block_on(async { tokio::time::timeout(Duration::from_secs(2), async_handle).await })
            .expect("cancelled async task completes");
        assert!(
            joined.is_err_and(|err| err.is_cancelled()),
            "in-flight async task ended by cancellation"
        );

        // Blocking task did not stall shutdown indefinitely past the grace period.
        assert!(
            elapsed < Duration::from_secs(2),
            "shutdown_timeout waited too long past grace period {grace:?}: elapsed={elapsed:?}"
        );

        // Release the blocking task cleanly so no background test thread lingers.
        let _ = blocking_release_tx.send(());
        blocking_done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("blocking task exited cleanly");
    }

    #[test]
    fn concurrent_shutdown_calls_are_idempotent_and_wait_for_completion() {
        let runtime = Arc::new(
            EngineRuntime::with_config(EngineRuntimeConfig {
                worker_threads: NonZeroUsize::new(2),
                thread_name: DEFAULT_ENGINE_THREAD_NAME.to_string(),
            })
            .expect("build engine runtime"),
        );

        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (spawn_after_shutdown_tx, spawn_after_shutdown_rx) = mpsc::channel();
        let rt_inside = Arc::clone(&runtime);
        let _blocking = runtime
            .spawn_blocking(move || {
                let _ = started_tx.send(());
                let _ = release_rx.recv_timeout(Duration::from_secs(5));
                // Calling spawn/is_running from an in-flight task while shutdown_timeout is waiting
                // must never deadlock and must observe the shut-down state.
                let still_running = rt_inside.is_running();
                let spawn_result = rt_inside.spawn(async {});
                let _ = spawn_after_shutdown_tx.send((still_running, spawn_result.is_err()));
            })
            .expect("spawn blocking task");
        started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("blocking task running");

        let (done_tx, done_rx) = mpsc::channel();
        let rt1 = Arc::clone(&runtime);
        let done1 = done_tx.clone();
        let t1 = std::thread::spawn(move || {
            let res = rt1.shutdown_timeout(Duration::from_secs(5));
            let _ = done1.send(1usize);
            res
        });

        let rt2 = Arc::clone(&runtime);
        let done2 = done_tx;
        let t2 = std::thread::spawn(move || {
            let res = rt2.shutdown_timeout(Duration::from_secs(5));
            let _ = done2.send(2usize);
            res
        });

        // Wait until shutdown_timeout has extracted the runtime (making is_running() false) so
        // both callers are genuinely contending while the blocking task holds shutdown open.
        let deadline = Instant::now() + Duration::from_secs(5);
        while runtime.is_running() {
            assert!(
                Instant::now() < deadline,
                "shutdown never extracted runtime"
            );
            std::thread::sleep(Duration::from_millis(2));
        }
        std::thread::sleep(Duration::from_millis(20));
        assert!(
            done_rx.try_recv().is_err(),
            "neither shutdown caller may return before the runtime finishes shutting down"
        );

        let _ = release_tx.send(());

        let r1 = t1.join().expect("join t1").expect("shutdown t1");
        let r2 = t2.join().expect("join t2").expect("shutdown t2");

        assert!(
            (r1 == ShutdownRuntimeOutcome::ShutDown
                && r2 == ShutdownRuntimeOutcome::AlreadyShutDown)
                || (r1 == ShutdownRuntimeOutcome::AlreadyShutDown
                    && r2 == ShutdownRuntimeOutcome::ShutDown),
            "expected one ShutDown and one AlreadyShutDown, got ({r1:?}, {r2:?})"
        );
        assert!(!runtime.is_running());

        let (still_running, spawn_failed) = spawn_after_shutdown_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("blocking task observed shutdown state");
        assert!(!still_running);
        assert!(spawn_failed);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_every_worker_and_blocking_thread_reports_utility_qos_class() {
        fn current_thread_qos() -> (libc::qos_class_t, libc::c_int) {
            let mut qos = libc::qos_class_t::QOS_CLASS_UNSPECIFIED;
            let mut rel_priority: libc::c_int = -1;
            // SAFETY: `pthread_self()` returns the calling thread handle and both out-pointers
            // reference valid initialized stack locals.
            let rc = unsafe {
                libc::pthread_get_qos_class_np(libc::pthread_self(), &mut qos, &mut rel_priority)
            };
            assert_eq!(rc, 0, "pthread_get_qos_class_np failed with rc={rc}");
            (qos, rel_priority)
        }

        struct WorkerQosInfo {
            name: String,
            qos: libc::qos_class_t,
            rel_priority: libc::c_int,
        }

        let worker_count = 4usize;
        let runtime = EngineRuntime::with_config(EngineRuntimeConfig {
            worker_threads: NonZeroUsize::new(worker_count),
            thread_name: DEFAULT_ENGINE_THREAD_NAME.to_string(),
        })
        .expect("build 4-worker engine runtime");

        let observed: Arc<(Mutex<HashMap<ThreadId, WorkerQosInfo>>, Condvar)> =
            Arc::new((Mutex::new(HashMap::new()), Condvar::new()));

        let deadline = Instant::now() + Duration::from_secs(10);
        let mut handles = Vec::new();
        while Instant::now() < deadline {
            {
                let guard = observed.0.lock().expect("observed lock");
                if guard.len() >= worker_count {
                    break;
                }
            }
            for _ in 0..worker_count {
                let state = Arc::clone(&observed);
                handles.push(
                    runtime
                        .spawn(async move {
                            let tid = std::thread::current().id();
                            let name = std::thread::current()
                                .name()
                                .unwrap_or_default()
                                .to_string();
                            let (qos, rel_priority) = current_thread_qos();

                            let (lock, cv) = &*state;
                            let mut guard = lock.lock().expect("observed lock");
                            if guard.contains_key(&tid) {
                                return;
                            }
                            guard.insert(
                                tid,
                                WorkerQosInfo {
                                    name,
                                    qos,
                                    rel_priority,
                                },
                            );
                            if guard.len() >= worker_count {
                                cv.notify_all();
                                return;
                            }
                            // Briefly hold this newly observed worker so Tokio schedules sibling
                            // tasks on the remaining idle worker threads.
                            let _ = cv.wait_timeout(guard, Duration::from_millis(50));
                        })
                        .expect("spawn qos probe"),
                );
            }
            let (lock, cv) = &*observed;
            let guard = lock.lock().expect("observed lock");
            if guard.len() >= worker_count {
                break;
            }
            let _ = cv.wait_timeout(guard, Duration::from_millis(25));
        }

        let handle = runtime.handle().expect("active handle");
        handle.block_on(async {
            for task in handles {
                task.await.expect("join qos probe");
            }
        });

        let snapshot = observed.0.lock().expect("observed lock");
        assert_eq!(
            snapshot.len(),
            worker_count,
            "expected to inspect all {worker_count} distinct worker threads, observed {}",
            snapshot.len()
        );
        for (tid, info) in snapshot.iter() {
            assert_eq!(
                info.name, DEFAULT_ENGINE_THREAD_NAME,
                "unexpected thread name on worker {tid:?}"
            );
            assert!(
                matches!(info.qos, libc::qos_class_t::QOS_CLASS_UTILITY),
                "worker {tid:?} must run at QOS_CLASS_UTILITY (never QOS_CLASS_BACKGROUND), got {:?}",
                info.qos
            );
            assert_eq!(
                info.rel_priority, 0,
                "worker {tid:?} expected relative priority 0"
            );
        }
        drop(snapshot);

        // Also verify blocking pool threads receive the same utility QoS hook.
        let (blocking_name, blocking_qos, blocking_prio) = handle.block_on(async {
            runtime
                .spawn_blocking(|| {
                    let name = std::thread::current()
                        .name()
                        .unwrap_or_default()
                        .to_string();
                    let (qos, rel_priority) = current_thread_qos();
                    (name, qos, rel_priority)
                })
                .expect("spawn blocking qos probe")
                .await
                .expect("join blocking qos probe")
        });
        assert_eq!(blocking_name, DEFAULT_ENGINE_THREAD_NAME);
        assert!(
            matches!(blocking_qos, libc::qos_class_t::QOS_CLASS_UTILITY),
            "blocking pool thread must run at QOS_CLASS_UTILITY, got {blocking_qos:?}"
        );
        assert_eq!(blocking_prio, 0);

        drop(handle);
        assert_eq!(
            runtime
                .shutdown_timeout(Duration::from_secs(2))
                .expect("shutdown runtime"),
            ShutdownRuntimeOutcome::ShutDown
        );
    }
}
