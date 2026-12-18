//! Injectable detectors for other native `slskd` processes and the `slskd` helper binary
//! locator.

use std::io::Read as _;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use crate::slskd_helper::{locate_slskd_binary, SlskdBinary, SlskdLocatorError};

const DETECTOR_COMMAND_TIMEOUT: Duration = Duration::from_secs(5);
const DETECTOR_POLL_STEP: Duration = Duration::from_millis(15);

/// Result of checking whether another native `slskd` process runs on this Mac.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OtherSlskdStatus {
    NotRunning,
    Running { detail: Option<String> },
    CheckFailed { detail: String },
}

/// Port for detecting any other native `slskd` process on this Mac after stale-pid reaping.
pub trait OtherSlskdDetector: Send + Sync {
    fn detect(&self) -> OtherSlskdStatus;
}

/// Parse PID lines printed by `pgrep -x slskd`, excluding `self_pid`.
pub fn parse_pgrep_pids(stdout: &str, self_pid: u32) -> Vec<u32> {
    stdout
        .lines()
        .filter_map(|line| line.trim().parse::<u32>().ok())
        .filter(|&pid| pid > 0 && pid != self_pid)
        .collect()
}

/// Production detector running `/usr/bin/pgrep -x slskd` read-only.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemOtherSlskdDetector;

impl OtherSlskdDetector for SystemOtherSlskdDetector {
    fn detect(&self) -> OtherSlskdStatus {
        let mut cmd = Command::new("/usr/bin/pgrep");
        cmd.args(["-x", "slskd"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        match run_command_bounded(cmd, DETECTOR_COMMAND_TIMEOUT) {
            BoundedCommandResult::Exited {
                code: Some(0),
                stdout,
                ..
            } => {
                let pids = parse_pgrep_pids(&stdout, std::process::id());
                if pids.is_empty() {
                    OtherSlskdStatus::NotRunning
                } else {
                    let rendered: Vec<String> = pids.iter().map(u32::to_string).collect();
                    let label = if pids.len() == 1 { "pid" } else { "pids" };
                    OtherSlskdStatus::Running {
                        detail: Some(format!("{label} {}", rendered.join(", "))),
                    }
                }
            }
            BoundedCommandResult::Exited { code: Some(1), .. } => OtherSlskdStatus::NotRunning,
            BoundedCommandResult::Exited {
                code,
                stdout,
                stderr,
            } => OtherSlskdStatus::CheckFailed {
                detail: summarize_command_error("pgrep -x slskd", code, &stderr, &stdout),
            },
            BoundedCommandResult::TimedOut => OtherSlskdStatus::CheckFailed {
                detail: "pgrep -x slskd timed out".to_string(),
            },
            BoundedCommandResult::SpawnError(err) => OtherSlskdStatus::CheckFailed {
                detail: format!("failed to run pgrep -x slskd: {err}"),
            },
        }
    }
}

/// Port for locating the executable `slskd` helper binary.
pub trait SlskdBinaryLocator: Send + Sync {
    fn locate(&self) -> Result<SlskdBinary, SlskdLocatorError>;
}

/// Production binary locator delegating to [`crate::slskd_helper::locate_slskd_binary`].
#[derive(Debug, Default, Clone, Copy)]
pub struct DefaultSlskdBinaryLocator;

impl SlskdBinaryLocator for DefaultSlskdBinaryLocator {
    fn locate(&self) -> Result<SlskdBinary, SlskdLocatorError> {
        locate_slskd_binary()
    }
}

enum BoundedCommandResult {
    Exited {
        code: Option<i32>,
        stdout: String,
        stderr: String,
    },
    TimedOut,
    SpawnError(std::io::Error),
}

fn run_command_bounded(mut cmd: Command, timeout: Duration) -> BoundedCommandResult {
    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(err) => return BoundedCommandResult::SpawnError(err),
    };

    // Drain stdout and stderr on tiny reader threads so a verbose child never blocks on a full pipe.
    let stdout_handle = child.stdout.take().map(|mut pipe| {
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = pipe.read_to_end(&mut buf);
            String::from_utf8_lossy(&buf).into_owned()
        })
    });
    let stderr_handle = child.stderr.take().map(|mut pipe| {
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = pipe.read_to_end(&mut buf);
            String::from_utf8_lossy(&buf).into_owned()
        })
    });

    let deadline = Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Some(status),
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    break None;
                }
                std::thread::sleep(DETECTOR_POLL_STEP);
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
        }
    };

    let stdout = stdout_handle
        .and_then(|h| h.join().ok())
        .unwrap_or_default();
    let stderr = stderr_handle
        .and_then(|h| h.join().ok())
        .unwrap_or_default();

    match status {
        Some(exit) => BoundedCommandResult::Exited {
            code: exit.code(),
            stdout,
            stderr,
        },
        None => BoundedCommandResult::TimedOut,
    }
}

fn summarize_command_error(
    cmd_name: &str,
    code: Option<i32>,
    stderr: &str,
    stdout: &str,
) -> String {
    let body = if !stderr.trim().is_empty() {
        stderr.trim()
    } else {
        stdout.trim()
    };
    let first_line = body.lines().next().unwrap_or("").trim();
    match (code, first_line.is_empty()) {
        (Some(c), false) => format!("{cmd_name} exited with status {c}: {first_line}"),
        (Some(c), true) => format!("{cmd_name} exited with status {c}"),
        (None, false) => format!("{cmd_name} terminated by signal: {first_line}"),
        (None, true) => format!("{cmd_name} terminated by signal"),
    }
}
