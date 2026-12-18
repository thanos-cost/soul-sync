//! OS process identity inspection, process-group spawning, and safe process signalling.
//!
//! On macOS, inspects live process start time via `sysctl(CTL_KERN, KERN_PROC, KERN_PROC_PID)`
//! (treating `SZOMB` zombies as exited) and executable path via `proc_pidpath`, re-verifying
//! `start_time_us` around `proc_pidpath` so PID reuse cannot yield a torn identity.

use std::error::Error;
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use crate::slskd_helper::SlskdSpawnEnv;

use super::pid_file::SlskdPidRecord;

/// POSIX signal sent to the supervised helper or a verified leftover helper.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessSignal {
    Term,
    Kill,
}

impl fmt::Display for ProcessSignal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Term => f.write_str("SIGTERM"),
            Self::Kill => f.write_str("SIGKILL"),
        }
    }
}

/// Live OS identity of a process used to verify `slskd.pid` before reaping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessIdentity {
    pub pid: u32,
    /// Process creation time in microseconds since the Unix epoch.
    pub start_time_us: i64,
    /// Resolved executable path reported by the OS.
    pub executable_path: PathBuf,
}

/// Outcome of inspecting a PID against the operating system.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessInspectResult {
    /// Process is live (non-zombie) and its identity was read cleanly.
    Alive(ProcessIdentity),
    /// No live process exists with this PID (including zombies).
    NotFound,
    /// Process exists but belongs to another user or cannot be inspected due to permissions.
    PermissionDenied,
    /// OS query failed unexpectedly; callers must fail safe and never signal the PID.
    Error(String),
}

/// Typed errors returned when signalling a process or its process group.
#[derive(Debug)]
pub enum ProcessControlError {
    /// Refused to signal PID `0`, an out-of-range PID, or our own process.
    RefusedPid { pid: u32, reason: &'static str },
    /// The underlying `kill(2)` call failed.
    SignalFailed {
        pid: u32,
        signal: ProcessSignal,
        source: io::Error,
    },
}

impl fmt::Display for ProcessControlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RefusedPid { pid, reason } => {
                write!(f, "refused to signal pid {pid}: {reason}")
            }
            Self::SignalFailed {
                pid,
                signal,
                source,
            } => write!(f, "failed to send {signal} to pid {pid}: {source}"),
        }
    }
}

impl Error for ProcessControlError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::SignalFailed { source, .. } => Some(source),
            Self::RefusedPid { .. } => None,
        }
    }
}

/// Port for inspecting OS process identity and delivering signals to verified helper processes.
pub trait ProcessInspector: Send + Sync {
    /// Inspect `pid` and return its live start time and executable path.
    fn inspect(&self, pid: u32) -> ProcessInspectResult;

    /// Send `signal` to `pid`'s process group when `pid` is its own process-group leader
    /// (`getpgid(pid) == pid`), or to `pid` alone otherwise. Treating `ESRCH` as `Ok(())`.
    fn signal_process_group_or_pid(
        &self,
        pid: u32,
        signal: ProcessSignal,
    ) -> Result<(), ProcessControlError>;
}

/// Return `true` only when `live` matches `record` on all three fields: PID, start time, and
/// executable path (allowing canonical path equivalence such as `/var` vs `/private/var`).
pub fn identity_matches_pid_record(live: &ProcessIdentity, record: &SlskdPidRecord) -> bool {
    live.pid == record.pid
        && live.start_time_us == record.start_time_us
        && executable_paths_match(&live.executable_path, &record.executable_path)
}

fn executable_paths_match(a: &Path, b: &Path) -> bool {
    if a == b {
        return true;
    }
    match (fs::canonicalize(a), fs::canonicalize(b)) {
        (Ok(ca), Ok(cb)) => ca == cb,
        _ => false,
    }
}

/// Spawn `binary_path` in its own POSIX process group (`setpgid(0, 0)`) with `spawn_env` applied
/// after `env_clear()` and null stdio.
pub(crate) fn spawn_in_process_group(
    binary_path: &Path,
    spawn_env: &SlskdSpawnEnv,
) -> io::Result<Child> {
    let mut cmd = Command::new(binary_path);
    spawn_env.apply_to_command(&mut cmd);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;

        // SAFETY: `libc::setpgid(0, 0)` is POSIX async-signal-safe and allocates nothing.
        // Calling it in `pre_exec` guarantees the child is leader of its own process group
        // (`pgid == pid`) before `exec` runs.
        unsafe {
            cmd.pre_exec(|| {
                if libc::setpgid(0, 0) != 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }

    cmd.spawn()
}

/// Production OS process inspector and signaller.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemProcessInspector;

impl ProcessInspector for SystemProcessInspector {
    fn inspect(&self, pid: u32) -> ProcessInspectResult {
        let Ok(raw_pid) = i32::try_from(pid) else {
            return ProcessInspectResult::NotFound;
        };
        if raw_pid <= 0 {
            return ProcessInspectResult::NotFound;
        }
        inspect_os_process(raw_pid, pid)
    }

    fn signal_process_group_or_pid(
        &self,
        pid: u32,
        signal: ProcessSignal,
    ) -> Result<(), ProcessControlError> {
        if pid == 0 {
            return Err(ProcessControlError::RefusedPid {
                pid,
                reason: "pid 0 is never a valid helper target",
            });
        }
        if pid == std::process::id() {
            return Err(ProcessControlError::RefusedPid {
                pid,
                reason: "refused to signal the supervisor process itself",
            });
        }
        let raw_pid = i32::try_from(pid).map_err(|_| ProcessControlError::RefusedPid {
            pid,
            reason: "pid exceeds i32::MAX",
        })?;

        #[cfg(unix)]
        {
            let sig = match signal {
                ProcessSignal::Term => libc::SIGTERM,
                ProcessSignal::Kill => libc::SIGKILL,
            };

            // SAFETY: `getpgid` and `kill` are standard POSIX syscalls operating on `raw_pid > 0`.
            // Only signal `-raw_pid` when `raw_pid` is the leader of its own process group so we
            // never signal an unrelated process group.
            let pgid = unsafe { libc::getpgid(raw_pid) };
            let target = if pgid == raw_pid { -raw_pid } else { raw_pid };
            let rc = unsafe { libc::kill(target, sig) };
            if rc == 0 {
                return Ok(());
            }
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::ESRCH) {
                return Ok(());
            }
            Err(ProcessControlError::SignalFailed {
                pid,
                signal,
                source: err,
            })
        }

        #[cfg(not(unix))]
        {
            Err(ProcessControlError::SignalFailed {
                pid,
                signal,
                source: io::Error::new(io::ErrorKind::Unsupported, "unix signals unsupported"),
            })
        }
    }
}

#[cfg(target_os = "macos")]
fn inspect_os_process(raw_pid: i32, pid: u32) -> ProcessInspectResult {
    const MAX_CONSISTENCY_ATTEMPTS: usize = 2;

    for _ in 0..MAX_CONSISTENCY_ATTEMPTS {
        let start_before = match query_macos_start_time_us(raw_pid) {
            StartTimeQuery::Alive(us) => us,
            StartTimeQuery::NotFound => return ProcessInspectResult::NotFound,
            StartTimeQuery::PermissionDenied => return ProcessInspectResult::PermissionDenied,
            StartTimeQuery::Error(msg) => return ProcessInspectResult::Error(msg),
        };

        let exe_path = match query_macos_executable_path(raw_pid) {
            ExePathQuery::Found(path) => path,
            ExePathQuery::NotFound => return ProcessInspectResult::NotFound,
            ExePathQuery::PermissionDenied => return ProcessInspectResult::PermissionDenied,
            ExePathQuery::Error(msg) => return ProcessInspectResult::Error(msg),
        };

        match query_macos_start_time_us(raw_pid) {
            StartTimeQuery::Alive(start_after) if start_after == start_before => {
                return ProcessInspectResult::Alive(ProcessIdentity {
                    pid,
                    start_time_us: start_before,
                    executable_path: exe_path,
                });
            }
            StartTimeQuery::Alive(_) => continue,
            StartTimeQuery::NotFound => return ProcessInspectResult::NotFound,
            StartTimeQuery::PermissionDenied => return ProcessInspectResult::PermissionDenied,
            StartTimeQuery::Error(msg) => return ProcessInspectResult::Error(msg),
        }
    }

    ProcessInspectResult::Error(
        "process identity changed concurrently during inspection".to_string(),
    )
}

#[cfg(target_os = "macos")]
enum StartTimeQuery {
    Alive(i64),
    NotFound,
    PermissionDenied,
    Error(String),
}

#[cfg(target_os = "macos")]
fn query_macos_start_time_us(raw_pid: i32) -> StartTimeQuery {
    use std::mem::{size_of, MaybeUninit};

    // macOS `<sys/proc.h>`: `SZOMB = 5` (process has exited and awaits parent wait).
    const MACOS_SZOMB: u32 = 5;

    let mut info = MaybeUninit::<libc::proc_bsdinfo>::zeroed();
    let buf_size = size_of::<libc::proc_bsdinfo>() as libc::c_int;

    // SAFETY: `info` points to `buf_size` writable bytes matching `PROC_PIDTBSDINFO`.
    let ret = unsafe {
        libc::proc_pidinfo(
            raw_pid,
            libc::PROC_PIDTBSDINFO,
            0,
            info.as_mut_ptr().cast::<libc::c_void>(),
            buf_size,
        )
    };

    if ret <= 0 {
        let err = io::Error::last_os_error();
        return match err.raw_os_error() {
            Some(libc::ESRCH) | None => StartTimeQuery::NotFound,
            Some(0) => StartTimeQuery::NotFound,
            Some(libc::EPERM | libc::EACCES) => StartTimeQuery::PermissionDenied,
            _ => StartTimeQuery::Error(format!("proc_pidinfo(PROC_PIDTBSDINFO) failed: {err}")),
        };
    }

    if (ret as usize) < size_of::<libc::proc_bsdinfo>() {
        return StartTimeQuery::NotFound;
    }

    // SAFETY: `proc_pidinfo` succeeded and filled a complete `proc_bsdinfo` structure.
    let bsd = unsafe { info.assume_init() };
    if bsd.pbi_status == MACOS_SZOMB {
        return StartTimeQuery::NotFound;
    }

    let sec_i64 = i64::try_from(bsd.pbi_start_tvsec).unwrap_or(i64::MAX);
    let usec_i64 = i64::try_from(bsd.pbi_start_tvusec).unwrap_or(0);
    let start_us = sec_i64.saturating_mul(1_000_000).saturating_add(usec_i64);
    StartTimeQuery::Alive(start_us)
}

#[cfg(target_os = "macos")]
enum ExePathQuery {
    Found(PathBuf),
    NotFound,
    PermissionDenied,
    Error(String),
}

#[cfg(target_os = "macos")]
fn query_macos_executable_path(raw_pid: i32) -> ExePathQuery {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    // macOS `<sys/proc_info.h>`: `PROC_PIDPATHINFO_MAXSIZE = 4 * MAXPATHLEN = 4096`.
    const PROC_PIDPATHINFO_MAXSIZE: usize = 4096;

    extern "C" {
        fn proc_pidpath(
            pid: libc::c_int,
            buffer: *mut libc::c_void,
            buffersize: u32,
        ) -> libc::c_int;
    }

    let mut buf = vec![0u8; PROC_PIDPATHINFO_MAXSIZE];
    // SAFETY: `buf` is a live writable buffer of `PROC_PIDPATHINFO_MAXSIZE` bytes.
    let ret = unsafe {
        proc_pidpath(
            raw_pid,
            buf.as_mut_ptr().cast::<libc::c_void>(),
            buf.len() as u32,
        )
    };

    if ret <= 0 {
        let err = io::Error::last_os_error();
        return match err.raw_os_error() {
            Some(libc::ESRCH) => ExePathQuery::NotFound,
            Some(libc::EPERM | libc::EACCES) => ExePathQuery::PermissionDenied,
            _ => ExePathQuery::Error(format!("proc_pidpath failed: {err}")),
        };
    }

    let len = (ret as usize).min(buf.len());
    buf.truncate(len);
    if buf.is_empty() {
        return ExePathQuery::NotFound;
    }
    ExePathQuery::Found(PathBuf::from(OsString::from_vec(buf)))
}

#[cfg(not(target_os = "macos"))]
fn inspect_os_process(_raw_pid: i32, _pid: u32) -> ProcessInspectResult {
    ProcessInspectResult::Error("OS process inspection is only implemented on macOS".to_string())
}
