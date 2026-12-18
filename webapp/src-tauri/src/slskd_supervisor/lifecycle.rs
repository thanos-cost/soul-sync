//! Explicit lifecycle state machine for `SlskdSupervisor`.
//!
//! Keeps refusals, failed starts (including slskd 0.26.2's exit status `0`), unexpected crashes,
//! healthy reconnect waits (`Disconnected` while `connectionWatchdog` retries), slskd's final
//! stopped-watchdog disconnects (`Disconnected` with `connectionWatchdog` disabled and not
//! attempting connection), and asked-for stops (including slskd 0.26.2's exit status `1` on
//! `SIGTERM`) structurally distinct (`principle-model-the-domain`).

use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};
use std::time::Duration;

use soulsync_sync::status::{EngineError, SlskdHelperState};

use super::server_probe::{ServerProbeError, SlskdApplicationState};
use super::SupervisorConfig;

const MAX_HEALTH_PROBE_FAILURES: u32 = 5;

/// Explicit internal lifecycle state of the supervised slskd helper.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LifecycleState {
    Stopped,
    Starting {
        started_at: Duration,
        consecutive_failures: u32,
    },
    Connecting {
        last_probe_ok_at: Duration,
        consecutive_failures: u32,
        ever_logged_in: bool,
        disconnected_since_unix_secs: Option<NonZeroU64>,
    },
    Disconnected {
        last_probe_ok_at: Duration,
        since_unix_secs: NonZeroU64,
        consecutive_failures: u32,
        ever_logged_in: bool,
        final_disconnected_polls: u32,
    },
    LoggedIn {
        listen_port: NonZeroU16,
        probe_failures: u32,
    },
    WaitingBackoff {
        attempt: NonZeroU32,
        delay: Duration,
        reason: EngineError,
        consecutive_failures: u32,
    },
    Refused {
        reason: EngineError,
    },
    Failed {
        reason: EngineError,
    },
    Stopping,
}

impl LifecycleState {
    /// Project this lifecycle state to the public [`SlskdHelperState`] stored in `EngineStatus`.
    pub(crate) fn helper_state(&self) -> SlskdHelperState {
        match self {
            Self::Stopped | Self::Stopping => SlskdHelperState::Stopped,
            Self::Starting { .. } => SlskdHelperState::Starting,
            Self::Connecting { .. } => SlskdHelperState::Connecting,
            Self::Disconnected {
                since_unix_secs, ..
            } => SlskdHelperState::Disconnected {
                since_unix_secs: *since_unix_secs,
            },
            Self::LoggedIn { listen_port, .. } => SlskdHelperState::LoggedIn {
                listen_port: *listen_port,
            },
            Self::WaitingBackoff {
                attempt, reason, ..
            } => SlskdHelperState::Restarting {
                attempt: *attempt,
                reason: Some(reason.clone()),
            },
            Self::Refused { reason } => SlskdHelperState::Refused {
                reason: reason.clone(),
            },
            Self::Failed { reason } => SlskdHelperState::Failed {
                reason: reason.clone(),
            },
        }
    }

    pub(crate) fn consecutive_failures(&self) -> u32 {
        match self {
            Self::Starting {
                consecutive_failures,
                ..
            }
            | Self::Connecting {
                consecutive_failures,
                ..
            }
            | Self::Disconnected {
                consecutive_failures,
                ..
            }
            | Self::WaitingBackoff {
                consecutive_failures,
                ..
            } => *consecutive_failures,
            Self::Stopped
            | Self::LoggedIn { .. }
            | Self::Refused { .. }
            | Self::Failed { .. }
            | Self::Stopping => 0,
        }
    }
}

/// Domain events fed into the [`LifecycleState`] transition function.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LifecycleEvent {
    /// A newly spawned child is running and ready to be polled.
    SpawnSucceeded { started_at: Duration },
    /// Preflight refused to launch or relaunch the helper.
    PreflightRefused { reason: EngineError },
    /// Preflight failed to prepare config, environment, or spawn the child.
    PreflightFailed { reason: EngineError },
    /// `GET /api/v0/application` returned a parsed [`SlskdApplicationState`].
    ApplicationStateObserved {
        app_state: SlskdApplicationState,
        listen_port: NonZeroU16,
        now: Duration,
        now_unix_secs: NonZeroU64,
    },
    /// `GET /api/v0/application` failed with a typed [`ServerProbeError`].
    ServerProbeFailed {
        error: ServerProbeError,
        now: Duration,
    },
    /// The child process exited on its own (`try_wait` returned `Some(status)`).
    ChildExited {
        exit_code: Option<i32>,
        signal: Option<i32>,
    },
    /// The backoff sleep elapsed and the supervisor should run preflight and respawn.
    BackoffElapsed,
    /// The caller asked the supervisor to stop.
    StopRequested,
}

/// Side-effect directive emitted by one pure [`transition`] step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LifecycleDirective {
    /// Keep polling the active child.
    ContinuePolling,
    /// Sleep for `delay` (interruptibly), then emit [`LifecycleEvent::BackoffElapsed`].
    WaitBackoff {
        attempt: NonZeroU32,
        delay: Duration,
    },
    /// Re-run preflight, rewrite `slskd.yml`, and spawn a new child.
    Respawn,
    /// Stop the running child cleanly (no error override), remove pid file, and end the loop.
    StopChildCleanly,
    /// Stop the running child cleanly, then terminate the loop in `Failed { reason }`.
    StopChildAndFail { reason: EngineError },
    /// Stop the hung child cleanly, then sleep `delay` before respawning.
    StopChildAndWaitBackoff {
        attempt: NonZeroU32,
        delay: Duration,
    },
    /// No active child remains; end the supervision loop.
    TerminateLoop,
}

/// Compute bounded exponential backoff: `min(base * 2^(attempt - 1), max)`.
pub(crate) fn compute_backoff_delay(
    attempt: NonZeroU32,
    base: Duration,
    max: Duration,
) -> Duration {
    let shift = attempt.get().saturating_sub(1).min(30);
    let factor = 1u32 << shift;
    let scaled = base.saturating_mul(factor);
    scaled.min(max)
}

/// How long a launch after `failed_starts` consecutive failed starts waits for slskd's API:
/// `startup_timeout`, doubled for each failed start up to four times its value.
///
/// A start delay that every launch shares, such as macOS checking a freshly installed binary on
/// a busy Mac, comes back with the respawn. With one fixed wait every attempt fails the same way
/// and a working helper ends `Failed`.
pub(crate) fn startup_wait(startup_timeout: Duration, failed_starts: u32) -> Duration {
    startup_timeout.saturating_mul(1 << failed_starts.min(2))
}

/// Describe an unexpected helper exit (including exit status `0`, which slskd 0.26.2 uses for
/// config validation failures, folder failures, and singleton mutex collisions).
pub(crate) fn unexpected_exit_error(
    exit_code: Option<i32>,
    signal: Option<i32>,
    was_logged_in: bool,
) -> EngineError {
    let detail = match (exit_code, signal, was_logged_in) {
        (Some(0), _, false) => {
            "slskd helper exited unexpectedly with status 0 before becoming ready (failed start)"
                .to_string()
        }
        (Some(0), _, true) => "slskd helper exited unexpectedly with status 0".to_string(),
        (Some(code), _, false) => {
            format!("slskd helper exited unexpectedly with status {code} before becoming ready")
        }
        (Some(code), _, true) => format!("slskd helper exited unexpectedly with status {code}"),
        (None, Some(sig), _) => format!("slskd helper terminated unexpectedly by signal {sig}"),
        (None, None, _) => "slskd helper exited unexpectedly".to_string(),
    };
    EngineError::SlskdUnavailable { detail }
}

/// Pure transition function for [`LifecycleState`].
pub(crate) fn transition(
    state: LifecycleState,
    event: LifecycleEvent,
    config: &SupervisorConfig,
) -> (LifecycleState, LifecycleDirective) {
    match event {
        LifecycleEvent::StopRequested => match state {
            LifecycleState::Starting { .. }
            | LifecycleState::Connecting { .. }
            | LifecycleState::Disconnected { .. }
            | LifecycleState::LoggedIn { .. } => (
                LifecycleState::Stopping,
                LifecycleDirective::StopChildCleanly,
            ),
            LifecycleState::Stopped
            | LifecycleState::WaitingBackoff { .. }
            | LifecycleState::Refused { .. }
            | LifecycleState::Failed { .. }
            | LifecycleState::Stopping => {
                (LifecycleState::Stopped, LifecycleDirective::TerminateLoop)
            }
        },

        LifecycleEvent::PreflightRefused { reason } => (
            LifecycleState::Refused { reason },
            LifecycleDirective::TerminateLoop,
        ),

        LifecycleEvent::PreflightFailed { reason } => (
            LifecycleState::Failed { reason },
            LifecycleDirective::TerminateLoop,
        ),

        LifecycleEvent::SpawnSucceeded { started_at } => {
            let consecutive_failures = state.consecutive_failures();
            (
                LifecycleState::Starting {
                    started_at,
                    consecutive_failures,
                },
                LifecycleDirective::ContinuePolling,
            )
        }

        LifecycleEvent::BackoffElapsed => match state {
            LifecycleState::WaitingBackoff { .. } => (state, LifecycleDirective::Respawn),
            other => (other, LifecycleDirective::ContinuePolling),
        },

        LifecycleEvent::ChildExited { exit_code, signal } => match state {
            LifecycleState::Stopping => {
                (LifecycleState::Stopped, LifecycleDirective::TerminateLoop)
            }
            LifecycleState::Starting {
                consecutive_failures,
                ..
            } => {
                let reason = unexpected_exit_error(exit_code, signal, false);
                schedule_restart_or_fail(consecutive_failures, reason, config, false)
            }
            LifecycleState::Connecting {
                consecutive_failures,
                ever_logged_in,
                ..
            }
            | LifecycleState::Disconnected {
                consecutive_failures,
                ever_logged_in,
                ..
            } => {
                let prev_failures = if ever_logged_in {
                    0
                } else {
                    consecutive_failures
                };
                let reason = unexpected_exit_error(exit_code, signal, ever_logged_in);
                schedule_restart_or_fail(prev_failures, reason, config, false)
            }
            LifecycleState::LoggedIn { .. } => {
                let reason = unexpected_exit_error(exit_code, signal, true);
                schedule_restart_or_fail(0, reason, config, false)
            }
            other => (other, LifecycleDirective::TerminateLoop),
        },

        LifecycleEvent::ApplicationStateObserved {
            app_state,
            listen_port,
            now,
            now_unix_secs,
        } => handle_application_state(state, &app_state, listen_port, now, now_unix_secs, config),

        LifecycleEvent::ServerProbeFailed { error, now } => {
            handle_probe_failure(state, error, now, config)
        }
    }
}

fn handle_application_state(
    state: LifecycleState,
    app_state: &SlskdApplicationState,
    listen_port: NonZeroU16,
    now: Duration,
    now_unix_secs: NonZeroU64,
    config: &SupervisorConfig,
) -> (LifecycleState, LifecycleDirective) {
    let (consecutive_failures, ever_logged_in, existing_disconnected_since, prev_final_polls) =
        match state {
            LifecycleState::Starting {
                consecutive_failures,
                ..
            } => (consecutive_failures, false, None, 0),
            LifecycleState::Connecting {
                consecutive_failures,
                ever_logged_in,
                disconnected_since_unix_secs,
                ..
            } => (
                consecutive_failures,
                ever_logged_in,
                disconnected_since_unix_secs,
                0,
            ),
            LifecycleState::Disconnected {
                since_unix_secs,
                consecutive_failures,
                ever_logged_in,
                final_disconnected_polls,
                ..
            } => (
                consecutive_failures,
                ever_logged_in,
                Some(since_unix_secs),
                final_disconnected_polls,
            ),
            LifecycleState::LoggedIn { .. } => (0, true, None, 0),
            other => return (other, LifecycleDirective::ContinuePolling),
        };

    if app_state.is_ready() {
        return (
            LifecycleState::LoggedIn {
                listen_port,
                probe_failures: 0,
            },
            LifecycleDirective::ContinuePolling,
        );
    }

    if app_state.is_disconnected_final() {
        let next_final_polls = prev_final_polls.saturating_add(1);
        if next_final_polls >= config.final_disconnect_confirm_polls.get() {
            let detail = if ever_logged_in {
                "slskd disconnected from Soulseek and stopped reconnecting (another client may have logged in with the same account, or credentials were rejected)"
            } else {
                "slskd stopped trying to log in to Soulseek (login rejected; check Soulseek username and password)"
            };
            let reason = EngineError::SlskdUnavailable {
                detail: detail.to_string(),
            };
            return (
                LifecycleState::Failed {
                    reason: reason.clone(),
                },
                LifecycleDirective::StopChildAndFail { reason },
            );
        }
        return (
            LifecycleState::Disconnected {
                last_probe_ok_at: now,
                since_unix_secs: existing_disconnected_since.unwrap_or(now_unix_secs),
                consecutive_failures,
                ever_logged_in,
                final_disconnected_polls: next_final_polls,
            },
            LifecycleDirective::ContinuePolling,
        );
    }

    if app_state.is_disconnected_retrying() {
        return (
            LifecycleState::Disconnected {
                last_probe_ok_at: now,
                since_unix_secs: existing_disconnected_since.unwrap_or(now_unix_secs),
                consecutive_failures,
                ever_logged_in,
                final_disconnected_polls: 0,
            },
            LifecycleDirective::ContinuePolling,
        );
    }

    // Actively connecting, logging in, disconnecting, or initializing shares (`None`).
    (
        LifecycleState::Connecting {
            last_probe_ok_at: now,
            consecutive_failures,
            ever_logged_in,
            disconnected_since_unix_secs: existing_disconnected_since,
        },
        LifecycleDirective::ContinuePolling,
    )
}

fn handle_probe_failure(
    state: LifecycleState,
    error: ServerProbeError,
    now: Duration,
    config: &SupervisorConfig,
) -> (LifecycleState, LifecycleDirective) {
    match error {
        ServerProbeError::Unauthorized | ServerProbeError::Forbidden => {
            let reason = EngineError::SlskdUnavailable {
                detail: error.to_string(),
            };
            return (
                LifecycleState::Failed {
                    reason: reason.clone(),
                },
                LifecycleDirective::StopChildAndFail { reason },
            );
        }
        ServerProbeError::Unreachable(_)
        | ServerProbeError::UnexpectedStatus(_)
        | ServerProbeError::InvalidResponse(_) => {}
    }

    match state {
        LifecycleState::Starting {
            started_at,
            consecutive_failures,
        } => {
            let wait = startup_wait(config.startup_timeout, consecutive_failures);
            if now.saturating_sub(started_at) >= wait {
                let reason = EngineError::SlskdUnavailable {
                    detail: format!(
                        "slskd loopback API did not respond within {}s ({error})",
                        wait.as_secs()
                    ),
                };
                schedule_restart_or_fail(consecutive_failures, reason, config, true)
            } else {
                (state, LifecycleDirective::ContinuePolling)
            }
        }

        LifecycleState::Connecting {
            last_probe_ok_at,
            consecutive_failures,
            ever_logged_in,
            ..
        } => {
            if now.saturating_sub(last_probe_ok_at) >= config.startup_timeout {
                let prev_failures = if ever_logged_in {
                    0
                } else {
                    consecutive_failures
                };
                let reason = EngineError::SlskdUnavailable {
                    detail: format!("slskd API probe failed while connecting ({error})"),
                };
                schedule_restart_or_fail(prev_failures, reason, config, true)
            } else {
                (state, LifecycleDirective::ContinuePolling)
            }
        }

        LifecycleState::Disconnected {
            last_probe_ok_at,
            consecutive_failures,
            ever_logged_in,
            ..
        } => {
            if now.saturating_sub(last_probe_ok_at) >= config.startup_timeout {
                let prev_failures = if ever_logged_in {
                    0
                } else {
                    consecutive_failures
                };
                let reason = EngineError::SlskdUnavailable {
                    detail: format!("slskd API probe failed while disconnected ({error})"),
                };
                schedule_restart_or_fail(prev_failures, reason, config, true)
            } else {
                (state, LifecycleDirective::ContinuePolling)
            }
        }

        LifecycleState::LoggedIn {
            listen_port,
            probe_failures,
        } => {
            let next_failures = probe_failures.saturating_add(1);
            if next_failures >= MAX_HEALTH_PROBE_FAILURES {
                let reason = EngineError::SlskdUnavailable {
                    detail: format!(
                        "slskd loopback API failed {next_failures} consecutive health checks ({error})"
                    ),
                };
                schedule_restart_or_fail(0, reason, config, true)
            } else {
                (
                    LifecycleState::LoggedIn {
                        listen_port,
                        probe_failures: next_failures,
                    },
                    LifecycleDirective::ContinuePolling,
                )
            }
        }

        other => (other, LifecycleDirective::ContinuePolling),
    }
}

fn schedule_restart_or_fail(
    previous_failures: u32,
    reason: EngineError,
    config: &SupervisorConfig,
    child_still_running: bool,
) -> (LifecycleState, LifecycleDirective) {
    let next_failures = previous_failures.saturating_add(1);
    if let Some(limit) = config.max_consecutive_start_failures {
        if next_failures >= limit {
            let directive = if child_still_running {
                LifecycleDirective::StopChildAndFail {
                    reason: reason.clone(),
                }
            } else {
                LifecycleDirective::TerminateLoop
            };
            return (LifecycleState::Failed { reason }, directive);
        }
    }

    let attempt = NonZeroU32::new(next_failures).unwrap_or(NonZeroU32::MIN);
    let delay = compute_backoff_delay(attempt, config.backoff_base, config.backoff_max);
    let directive = if child_still_running {
        LifecycleDirective::StopChildAndWaitBackoff { attempt, delay }
    } else {
        LifecycleDirective::WaitBackoff { attempt, delay }
    };

    (
        LifecycleState::WaitingBackoff {
            attempt,
            delay,
            reason,
            consecutive_failures: next_failures,
        },
        directive,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::slskd_supervisor::server_probe::{SlskdConnectionWatchdogState, SlskdServerState};

    fn port() -> NonZeroU16 {
        NonZeroU16::new(50301).expect("port")
    }

    fn ts(secs: u64) -> NonZeroU64 {
        NonZeroU64::new(secs).expect("unix secs")
    }

    fn make_app_state(
        server: SlskdServerState,
        watchdog_enabled: bool,
        watchdog_attempting: bool,
    ) -> SlskdApplicationState {
        SlskdApplicationState {
            server,
            connection_watchdog: SlskdConnectionWatchdogState {
                is_enabled: watchdog_enabled,
                is_attempting_connection: watchdog_attempting,
                is_awaiting_vpn: false,
                next_attempt_at: None,
            },
        }
    }

    fn base_server(state: &str) -> SlskdServerState {
        SlskdServerState {
            address: None,
            ip_end_point: None,
            state: state.to_string(),
            is_connected: false,
            is_connecting: false,
            is_logged_in: false,
            is_logging_in: false,
            is_transitioning: false,
        }
    }

    fn logged_in_payload() -> SlskdApplicationState {
        let mut server = base_server("Connected, LoggedIn");
        server.is_connected = true;
        server.is_logged_in = true;
        make_app_state(server, false, false)
    }

    fn disconnected_retrying_payload() -> SlskdApplicationState {
        make_app_state(base_server("Disconnected"), true, true)
    }

    fn disconnected_final_payload() -> SlskdApplicationState {
        make_app_state(base_server("Disconnected"), false, false)
    }

    fn connecting_payload() -> SlskdApplicationState {
        let mut server = base_server("Connecting");
        server.is_connecting = true;
        server.is_transitioning = true;
        make_app_state(server, true, true)
    }

    fn none_idle_payload() -> SlskdApplicationState {
        make_app_state(base_server("None"), false, false)
    }

    #[test]
    fn retrying_network_drop_never_stops_child_and_preserves_since_across_reconnect_attempts() {
        let cfg = SupervisorConfig::default();
        let mut state = LifecycleState::LoggedIn {
            listen_port: port(),
            probe_failures: 0,
        };

        // 100 polls of Disconnected while watchdog retries (e.g. long Wi-Fi drop or sleep).
        for i in 0..100u64 {
            let (next, directive) = transition(
                state,
                LifecycleEvent::ApplicationStateObserved {
                    app_state: disconnected_retrying_payload(),
                    listen_port: port(),
                    now: Duration::from_secs(i * 2),
                    now_unix_secs: ts(1_700_000_100 + i * 2),
                },
                &cfg,
            );
            assert_eq!(directive, LifecycleDirective::ContinuePolling);
            assert_eq!(
                next.helper_state(),
                SlskdHelperState::Disconnected {
                    since_unix_secs: ts(1_700_000_100),
                }
            );
            state = next;
        }

        // Watchdog wakes to attempt connection, fails back into Disconnected: original `since` sticks.
        let (state, dir) = transition(
            state,
            LifecycleEvent::ApplicationStateObserved {
                app_state: connecting_payload(),
                listen_port: port(),
                now: Duration::from_secs(202),
                now_unix_secs: ts(1_700_000_302),
            },
            &cfg,
        );
        assert_eq!(dir, LifecycleDirective::ContinuePolling);
        assert_eq!(state.helper_state(), SlskdHelperState::Connecting);

        let (state, dir) = transition(
            state,
            LifecycleEvent::ApplicationStateObserved {
                app_state: disconnected_retrying_payload(),
                listen_port: port(),
                now: Duration::from_secs(204),
                now_unix_secs: ts(1_700_000_304),
            },
            &cfg,
        );
        assert_eq!(dir, LifecycleDirective::ContinuePolling);
        assert_eq!(
            state.helper_state(),
            SlskdHelperState::Disconnected {
                since_unix_secs: ts(1_700_000_100),
            }
        );

        // Recovery to LoggedIn clears disconnected state.
        let (state, dir) = transition(
            state,
            LifecycleEvent::ApplicationStateObserved {
                app_state: logged_in_payload(),
                listen_port: port(),
                now: Duration::from_secs(206),
                now_unix_secs: ts(1_700_000_306),
            },
            &cfg,
        );
        assert_eq!(dir, LifecycleDirective::ContinuePolling);
        assert_eq!(
            state.helper_state(),
            SlskdHelperState::LoggedIn {
                listen_port: port()
            }
        );
    }

    #[test]
    fn single_poll_change_state_race_before_watchdog_starts_does_not_stop_child() {
        let cfg = SupervisorConfig::default();
        let state = LifecycleState::LoggedIn {
            listen_port: port(),
            probe_failures: 0,
        };

        // Poll 1 lands in the microsecond window between Client_StateChanged(Disconnected) and
        // Client_Disconnected calling ConnectionWatchdog.Start().
        let (state, dir1) = transition(
            state,
            LifecycleEvent::ApplicationStateObserved {
                app_state: disconnected_final_payload(),
                listen_port: port(),
                now: Duration::from_secs(10),
                now_unix_secs: ts(1_700_000_010),
            },
            &cfg,
        );
        assert_eq!(dir1, LifecycleDirective::ContinuePolling);
        assert_eq!(
            state.helper_state(),
            SlskdHelperState::Disconnected {
                since_unix_secs: ts(1_700_000_010),
            }
        );

        // Poll 2 sees watchdog active -> resets final counter and keeps running.
        let (state, dir2) = transition(
            state,
            LifecycleEvent::ApplicationStateObserved {
                app_state: disconnected_retrying_payload(),
                listen_port: port(),
                now: Duration::from_secs(11),
                now_unix_secs: ts(1_700_000_011),
            },
            &cfg,
        );
        assert_eq!(dir2, LifecycleDirective::ContinuePolling);
        assert_eq!(
            state.helper_state(),
            SlskdHelperState::Disconnected {
                since_unix_secs: ts(1_700_000_010),
            }
        );
    }

    #[test]
    fn startup_share_scan_none_state_never_triggers_final_disconnect() {
        let cfg = SupervisorConfig::default();
        let mut state = LifecycleState::Starting {
            started_at: Duration::ZERO,
            consecutive_failures: 0,
        };

        for i in 0..50u64 {
            let (next, dir) = transition(
                state,
                LifecycleEvent::ApplicationStateObserved {
                    app_state: none_idle_payload(),
                    listen_port: port(),
                    now: Duration::from_millis(i * 250),
                    now_unix_secs: ts(1_700_000_000 + i),
                },
                &cfg,
            );
            assert_eq!(dir, LifecycleDirective::ContinuePolling);
            assert_eq!(next.helper_state(), SlskdHelperState::Connecting);
            state = next;
        }
    }

    #[test]
    fn confirmed_stopped_watchdog_fails_once_and_stop_during_disconnected_stops_child() {
        let cfg = SupervisorConfig::default();

        // Pre-login stopped watchdog -> login rejected detail.
        let start = LifecycleState::Starting {
            started_at: Duration::ZERO,
            consecutive_failures: 0,
        };
        let (s1, d1) = transition(
            start,
            LifecycleEvent::ApplicationStateObserved {
                app_state: disconnected_final_payload(),
                listen_port: port(),
                now: Duration::from_secs(1),
                now_unix_secs: ts(1_700_000_001),
            },
            &cfg,
        );
        assert_eq!(d1, LifecycleDirective::ContinuePolling);
        let (s2, d2) = transition(
            s1,
            LifecycleEvent::ApplicationStateObserved {
                app_state: disconnected_final_payload(),
                listen_port: port(),
                now: Duration::from_secs(2),
                now_unix_secs: ts(1_700_000_002),
            },
            &cfg,
        );
        assert!(matches!(d2, LifecycleDirective::StopChildAndFail { .. }));
        assert!(matches!(
            s2.helper_state(),
            SlskdHelperState::Failed {
                reason: EngineError::SlskdUnavailable { ref detail }
            } if detail.contains("login rejected")
        ));

        // StopRequested during Disconnected emits StopChildCleanly.
        let disc = LifecycleState::Disconnected {
            last_probe_ok_at: Duration::from_secs(5),
            since_unix_secs: ts(1_700_000_005),
            consecutive_failures: 0,
            ever_logged_in: true,
            final_disconnected_polls: 0,
        };
        let (stopping, stop_dir) = transition(disc, LifecycleEvent::StopRequested, &cfg);
        assert_eq!(stopping, LifecycleState::Stopping);
        assert_eq!(stop_dir, LifecycleDirective::StopChildCleanly);
    }
}
