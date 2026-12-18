//! Injectable clock and interruptible sleep port for `SlskdSupervisor`.
//!
//! Keeps polling, backoff, and stop-grace waits immediately interruptible on `stop()` and
//! deterministic under a fake clock in tests.

use std::num::{NonZeroU32, NonZeroU64};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Why the supervisor is sleeping, so fake clocks in tests can inspect or gate specific waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SleepKind {
    /// Interval between `/api/v0/application` (`server` and `connectionWatchdog`) or child-exit polls.
    Poll,
    /// Exponential backoff delay before restarting after an unexpected exit.
    Backoff { attempt: NonZeroU32 },
    /// Short poll wait while waiting for a child to exit after `SIGTERM`.
    StopGrace,
    /// Short poll wait while waiting for a leftover process to exit during reaping.
    ReapGrace,
}

/// Outcome of an interruptible sleep on [`SupervisorClock`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SleepOutcome {
    Elapsed,
    Interrupted,
}

/// Shared wakeup signal that interrupts any active [`SupervisorClock::sleep`] call immediately.
#[derive(Debug, Default)]
pub struct SleepInterrupt {
    triggered: Mutex<bool>,
    cvar: Condvar,
}

impl SleepInterrupt {
    pub fn new() -> Self {
        Self::default()
    }

    /// Mark this interrupt as triggered and wake all waiting threads immediately.
    pub fn interrupt(&self) {
        if let Ok(mut guard) = self.triggered.lock() {
            *guard = true;
            self.cvar.notify_all();
        }
    }

    /// Return `true` once [`Self::interrupt`] has been called.
    pub fn is_interrupted(&self) -> bool {
        self.triggered.lock().map(|g| *g).unwrap_or(true)
    }

    /// Block until either `duration` elapses or [`Self::interrupt`] is called.
    pub fn wait_timeout(&self, duration: Duration) -> SleepOutcome {
        let Ok(mut guard) = self.triggered.lock() else {
            return SleepOutcome::Interrupted;
        };
        if *guard {
            return SleepOutcome::Interrupted;
        }
        if duration.is_zero() {
            return SleepOutcome::Elapsed;
        }
        let deadline = Instant::now() + duration;
        loop {
            if *guard {
                return SleepOutcome::Interrupted;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return SleepOutcome::Elapsed;
            }
            match self.cvar.wait_timeout(guard, remaining) {
                Ok((next_guard, wait_result)) => {
                    guard = next_guard;
                    if *guard {
                        return SleepOutcome::Interrupted;
                    }
                    if wait_result.timed_out() {
                        return SleepOutcome::Elapsed;
                    }
                }
                Err(_) => return SleepOutcome::Interrupted,
            }
        }
    }
}

/// Monotonic clock and interruptible sleep seam used by [`crate::slskd_supervisor::SlskdSupervisor`].
pub trait SupervisorClock: Send + Sync {
    /// Monotonic duration elapsed since this clock's arbitrary origin.
    fn now(&self) -> Duration;

    /// Wall-clock Unix timestamp in seconds, used to record when a disconnect began in
    /// `EngineStatus`. Clamped to at least 1 so timestamps are always non-zero.
    fn unix_timestamp_secs(&self) -> NonZeroU64 {
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(1);
        NonZeroU64::new(secs).unwrap_or(NonZeroU64::MIN)
    }

    /// Sleep for `duration`, waking early with [`SleepOutcome::Interrupted`] if `interrupt` fires.
    fn sleep(
        &self,
        duration: Duration,
        kind: SleepKind,
        interrupt: &SleepInterrupt,
    ) -> SleepOutcome;
}

/// Production monotonic clock backed by [`Instant`] and [`SleepInterrupt::wait_timeout`].
#[derive(Debug)]
pub struct SystemClock {
    origin: Instant,
}

impl SystemClock {
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl SupervisorClock for SystemClock {
    fn now(&self) -> Duration {
        self.origin.elapsed()
    }

    fn sleep(
        &self,
        duration: Duration,
        _kind: SleepKind,
        interrupt: &SleepInterrupt,
    ) -> SleepOutcome {
        interrupt.wait_timeout(duration)
    }
}
