//! The rotating `<data folder>/logs/engine.log` writer and the routing of log lines to it.
//!
//! # Which lines go where
//!
//! - `engine.log` receives every event whose tracing target is in [`ENGINE_LOG_TARGETS`]: slskd
//!   login and helper state changes, `yt-dlp ready`, dest availability, sleep and wake, `run-now`
//!   requests, each pipeline run's start, counts, and end, transfer, delivery, and upgrade
//!   actions, and every engine error with its cause. No line carries a secret.
//! - Standard output and error, captured as `app.log` in verify runs, keep every line, the engine
//!   targets included.
//!
//! The shell attaches a second `tracing_subscriber::fmt` layer in the shell that writes through a
//! [`RotatingFileWriter`] and keeps only events for which [`is_engine_log_target`] is `true`.
//! This crate does not depend on `tracing-subscriber`.
//!
//! # Inert while the built-in engine is off
//!
//! [`RotatingFileWriter::open`] only validates the path. The writer drops every line and touches
//! no file until the shell calls [`RotatingFileWriter::set_active`] with `true` when the engine
//! starts, so an app with the "Built-in engine" switch off never creates `logs/` or `engine.log`.
//!
//! # Rotation and recovery
//!
//! A line goes into a new `engine.log` when appending it would take the file past the limit, so a
//! file is over the limit only when one line alone is. Rotation happens between lines and renames
//! `engine.log` to `engine.log.1`, shifting older files up to the first free number, or over the
//! oldest when every number is taken. A crash between two renames leaves a free number, which the
//! next rotation fills without dropping another file. A line torn by a crash or a full disk is
//! closed with a newline before the next one.
//!
//! # Contract lines
//!
//! After cutover an agent that cannot drive the app's window decides from `engine.log` whether the
//! engine works. `Pipeline` and `Scheduler` write a run's lines only through the functions at the
//! end of this module, so their text lives in one place. All use the `soulsync_sync::pipeline`
//! target. Each line is `<time> <LEVEL> soulsync_sync::pipeline: <text>`, where `<text>` is:
//!
//! | Level | Text |
//! |---|---|
//! | INFO | `pipeline run started run_id=<id> trigger=<scheduled\|manual\|run-now\|wake-catch-up>` |
//! | INFO | `pipeline run counts run_id=<id> new_songs=<n> downloads_queued=<n> delivered=<n>` |
//! | ERROR | `pipeline run error run_id=<id> context=<word> cause=<one line>` |
//! | INFO | `pipeline run finished run_id=<id> status=completed headline_level=<info\|warning\|error>` |
//! | WARN | `pipeline run finished run_id=<id> status=interrupted headline_level=<...>` |
//! | ERROR | `pipeline run finished run_id=<id> status=failed headline_level=<...>` |
//!
//! Every other engine error is also written at ERROR with its cause in a last `cause=` field.
//!
//! # One writer per logs folder
//!
//! An active writer holds an exclusive `flock` on the logs folder, so a second writer, in this
//! process or another, fails to activate with [`LogInitError::AlreadyOpen`]. Clones share one
//! writer. The kernel releases the lock when the process ends.

use std::error::Error;
use std::fmt;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Write as _};
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::pipeline::{HeadlineLevel, PipelineRunStatus, RunTrigger};
use crate::status::EngineRunCounts;

/// Size at which `engine.log` rotates: 10 MiB.
pub const ENGINE_LOG_MAX_BYTES: u64 = 10 * 1024 * 1024;

/// Rotated files kept beside `engine.log`: `engine.log.1` to `engine.log.3`.
pub const ENGINE_LOG_BACKUPS: usize = 3;

/// Tracing targets routed to `engine.log`. A target matches when it equals an entry or starts
/// with an entry followed by `::`.
pub const ENGINE_LOG_TARGETS: &[&str] = &[
    "soulsync_sync",
    "soulsync_desktop_lib::engine_shell",
    "soulsync_desktop_lib::slskd_supervisor",
    "soulsync_desktop_lib::power",
    "soulsync_desktop_lib::shutdown",
];

/// `true` when a tracing event with `target` belongs in `engine.log`.
pub fn is_engine_log_target(target: &str) -> bool {
    ENGINE_LOG_TARGETS.iter().any(|prefix| {
        target == *prefix
            || target
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with("::"))
    })
}

/// Typed errors of [`RotatingFileWriter`] setup and activation.
#[derive(Debug)]
pub enum LogInitError {
    /// The log path is relative, has no parent folder, or names something other than a regular
    /// file.
    InvalidPath { path: PathBuf, reason: &'static str },
    /// Creating the logs folder or opening the log file failed.
    Io {
        op: &'static str,
        path: PathBuf,
        source: io::Error,
    },
    /// Another writer is active in the logs folder.
    AlreadyOpen { path: PathBuf },
}

impl fmt::Display for LogInitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPath { path, reason } => {
                write!(f, "invalid engine log path {}: {reason}", path.display())
            }
            Self::Io { op, path, source } => {
                write!(f, "{op} failed for {}: {source}", path.display())
            }
            Self::AlreadyOpen { path } => {
                write!(f, "another writer holds the engine log {}", path.display())
            }
        }
    }
}

impl Error for LogInitError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            Self::InvalidPath { .. } | Self::AlreadyOpen { .. } => None,
        }
    }
}

/// Thread-safe, cloneable `std::io::Write` over `engine.log` that rotates at a size limit.
///
/// Clones share one file. Pass each line in one `write_all` call, as `tracing_subscriber::fmt`
/// does, so concurrent lines cannot interleave. While inactive, `write` drops the bytes and
/// reports success. While active, a failed write surfaces as `io::Error`, never as a panic.
#[derive(Debug, Clone)]
pub struct RotatingFileWriter {
    inner: Arc<Mutex<RotatingFileState>>,
}

#[derive(Debug)]
struct RotatingFileState {
    path: PathBuf,
    max_bytes: u64,
    backups: usize,
    active: bool,
    /// `None` while inactive, and after reopening a removed file failed.
    open: Option<OpenLog>,
}

#[derive(Debug)]
struct OpenLog {
    file: File,
    _folder_lock: FolderLock,
    size: u64,
    /// `false` while a caller is part way through a line.
    at_line_start: bool,
    /// The file ends in a partial line that no caller will finish.
    torn: bool,
    rotation_failure_noted: bool,
}

/// The exclusive `flock` on the logs folder, released when this value drops.
#[derive(Debug)]
struct FolderLock(File);

impl Drop for FolderLock {
    // Closing the descriptor is not enough: a process being spawned holds a duplicate until it
    // execs, and the lock would outlive the writer until then. Unlocking releases every copy.
    fn drop(&mut self) {
        // Nothing to do on failure, and closing the descriptor follows.
        let _ = self.0.unlock();
    }
}

impl RotatingFileWriter {
    /// Prepare a writer for `path` (normally `AppPaths::engine_log_path()`) with the default
    /// limits. Validates the path only; nothing is created until [`Self::set_active`].
    pub fn open(path: &Path) -> Result<Self, LogInitError> {
        Self::open_with_limits(path, ENGINE_LOG_MAX_BYTES, ENGINE_LOG_BACKUPS)
    }

    /// As [`Self::open`] with a custom rotation size and backup count, for fast tests.
    pub fn open_with_limits(
        path: &Path,
        max_bytes: u64,
        backups: usize,
    ) -> Result<Self, LogInitError> {
        if !path.is_absolute() {
            return Err(LogInitError::InvalidPath {
                path: path.to_path_buf(),
                reason: "path must be absolute",
            });
        }
        if path.parent().is_none() || path.file_name().is_none() {
            return Err(LogInitError::InvalidPath {
                path: path.to_path_buf(),
                reason: "path must name a file inside a folder",
            });
        }
        Ok(Self {
            inner: Arc::new(Mutex::new(RotatingFileState {
                path: path.to_path_buf(),
                max_bytes,
                backups,
                active: false,
                open: None,
            })),
        })
    }

    /// Start (`true`: create the logs folder and open the file for appending) or stop (`false`:
    /// close the file and drop later lines) writing. Repeating a call changes nothing. A failed
    /// activation leaves the writer inactive.
    pub fn set_active(&self, active: bool) -> Result<(), LogInitError> {
        let mut state = self.lock();
        if !active {
            state.active = false;
            state.open = None;
        } else if !state.active {
            state.open = Some(OpenLog::open(&state.path)?);
            state.active = true;
        }
        Ok(())
    }

    // A panic while holding the lock leaves at worst a torn line, so logging carries on.
    fn lock(&self) -> MutexGuard<'_, RotatingFileState> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl io::Write for RotatingFileWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut state = self.lock();
        if state.active && !buf.is_empty() {
            state.append(buf)?;
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        match self.lock().open.as_mut() {
            Some(log) => log.file.flush(),
            None => Ok(()),
        }
    }
}

impl RotatingFileState {
    fn append(&mut self, buf: &[u8]) -> io::Result<()> {
        // Someone may have removed or replaced the file since it was opened.
        if !self.open.as_ref().is_some_and(|log| log.is_at(&self.path)) {
            self.open = None;
        }
        let log = match &mut self.open {
            Some(log) => log,
            empty => empty.insert(OpenLog::open(&self.path).map_err(io::Error::other)?),
        };

        if log.torn {
            log.write(b"\n")?;
        }
        let past_limit = log.size.saturating_add(buf.len() as u64) > self.max_bytes;
        if log.at_line_start && log.size > 0 && past_limit {
            match log.rotate(&self.path, self.backups) {
                Ok(()) => log.rotation_failure_noted = false,
                // The line still goes into the current file. A tracing event here would come
                // back into this writer, so the cause is written directly, once.
                Err(cause) if !log.rotation_failure_noted => {
                    let note = format!(
                        "WARN soulsync_sync::logging: engine log rotation failed cause={cause}\n"
                    );
                    log.write(note.as_bytes())?;
                    log.rotation_failure_noted = true;
                }
                Err(_) => {}
            }
        }
        log.write(buf)
    }
}

impl OpenLog {
    fn open(path: &Path) -> Result<Self, LogInitError> {
        let folder = path.parent().ok_or_else(|| LogInitError::InvalidPath {
            path: path.to_path_buf(),
            reason: "path must name a file inside a folder",
        })?;
        let io_error = |op, source| LogInitError::Io {
            op,
            path: folder.to_path_buf(),
            source,
        };
        fs::create_dir_all(folder).map_err(|e| io_error("create the logs folder", e))?;
        let handle = File::open(folder).map_err(|e| io_error("open the logs folder", e))?;
        handle.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => LogInitError::AlreadyOpen {
                path: path.to_path_buf(),
            },
            TryLockError::Error(e) => io_error("lock the logs folder", e),
        })?;
        let folder_lock = FolderLock(handle);
        let (file, size) = open_log_file(path)?;
        let torn = ends_mid_line(&file, size);
        Ok(Self {
            file,
            _folder_lock: folder_lock,
            size,
            at_line_start: true,
            torn,
            rotation_failure_noted: false,
        })
    }

    fn is_at(&self, path: &Path) -> bool {
        match (self.file.metadata(), fs::symlink_metadata(path)) {
            (Ok(held), Ok(named)) => (held.dev(), held.ino()) == (named.dev(), named.ino()),
            _ => false,
        }
    }

    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        if let Err(error) = self.file.write_all(bytes) {
            // Part of the bytes may be on disk, so read back where the file ends.
            self.size = self.file.metadata().map_or(self.size, |m| m.len());
            self.torn = ends_mid_line(&self.file, self.size);
            self.at_line_start = true;
            return Err(error);
        }
        self.size += bytes.len() as u64;
        self.at_line_start = bytes.ends_with(b"\n");
        self.torn = false;
        Ok(())
    }

    /// Move the current file to `.1` and start a new one. On failure the current file stays
    /// `engine.log`. Only the paths `<name>` and `<name>.1` to `<name>.<backups>` are touched,
    /// and only when they are regular files or absent.
    fn rotate(&mut self, path: &Path, backups: usize) -> io::Result<()> {
        if backups == 0 {
            fs::remove_file(path)?;
        } else {
            // Shift up to the first free number, or over the oldest when none is free.
            let mut top = 1;
            while is_occupied(&backup_path(path, top))? && top < backups {
                top += 1;
            }
            for number in (1..top).rev() {
                fs::rename(backup_path(path, number), backup_path(path, number + 1))?;
            }
            fs::rename(path, backup_path(path, 1))?;
        }
        match open_log_file(path) {
            Ok((file, size)) => {
                self.file = file;
                self.size = size;
                Ok(())
            }
            Err(error) => {
                if backups > 0 {
                    fs::rename(backup_path(path, 1), path)?;
                }
                Err(io::Error::other(error))
            }
        }
    }
}

fn backup_path(path: &Path, number: usize) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(format!(".{number}"));
    PathBuf::from(name)
}

/// `Ok(false)` when nothing is at `path`, `Ok(true)` for a regular file, an error for anything
/// else, so rotation never renames over a folder or a link it did not make.
fn is_occupied(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(found) if found.is_file() => Ok(true),
        Ok(_) => Err(io::Error::other(format!(
            "{} is not a regular file",
            path.display()
        ))),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn open_log_file(path: &Path) -> Result<(File, u64), LogInitError> {
    if fs::symlink_metadata(path).is_ok_and(|found| !found.is_file()) {
        return Err(LogInitError::InvalidPath {
            path: path.to_path_buf(),
            reason: "the log path is not a regular file",
        });
    }
    let io_error = |source| LogInitError::Io {
        op: "open the engine log",
        path: path.to_path_buf(),
        source,
    };
    let file = OpenOptions::new()
        .read(true)
        .append(true)
        .create(true)
        // Never follow a link, and never block on a pipe.
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(io_error)?;
    let size = file.metadata().map_err(io_error)?.len();
    Ok((file, size))
}

fn ends_mid_line(file: &File, size: u64) -> bool {
    let mut last = [0u8];
    size > 0 && file.read_exact_at(&mut last, size - 1).is_ok() && last[0] != b'\n'
}

/// The contract line that opens a run.
#[allow(dead_code)]
pub(crate) fn run_started(run_id: i64, trigger: RunTrigger) {
    let trigger = match trigger {
        RunTrigger::Scheduled => "scheduled",
        RunTrigger::Manual => "manual",
        RunTrigger::RunNow => "run-now",
        RunTrigger::WakeCatchUp => "wake-catch-up",
    };
    tracing::info!(
        target: "soulsync_sync::pipeline",
        run_id,
        trigger = %trigger,
        "pipeline run started"
    );
}

/// The contract line with a run's final counts. Write it before [`run_finished`].
#[allow(dead_code)]
pub(crate) fn run_counts(run_id: i64, counts: EngineRunCounts) {
    tracing::info!(
        target: "soulsync_sync::pipeline",
        run_id,
        new_songs = counts.new_songs,
        downloads_queued = counts.downloads_queued,
        delivered = counts.delivered,
        "pipeline run counts"
    );
}

/// One error inside a run, whether or not the run goes on. `context` is one word naming what
/// failed, such as `sync-source`. `cause` must hold no secret.
#[allow(dead_code)]
pub(crate) fn run_error(run_id: i64, context: &'static str, cause: &dyn fmt::Display) {
    // A cause can quote text from outside the app, which must not forge another log line.
    let cause = cause.to_string().replace(char::is_control, " ");
    tracing::error!(
        target: "soulsync_sync::pipeline",
        run_id,
        context = %context,
        cause = %cause,
        "pipeline run error"
    );
}

/// The contract line that closes a run. Every started run gets exactly one, including a run
/// `Scheduler` marks `interrupted` itself at shutdown.
#[allow(dead_code)]
pub(crate) fn run_finished(run_id: i64, status: PipelineRunStatus, headline: HeadlineLevel) {
    macro_rules! finished {
        ($level:ident) => {
            tracing::$level!(
                target: "soulsync_sync::pipeline",
                run_id,
                status = %status.as_str(),
                headline_level = %headline.as_str(),
                "pipeline run finished"
            )
        };
    }
    match status {
        PipelineRunStatus::Completed => finished!(info),
        PipelineRunStatus::Running | PipelineRunStatus::Interrupted => finished!(warn),
        PipelineRunStatus::Failed => finished!(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn engine_targets_match_whole_path_segments_only() {
        for target in [
            "soulsync_sync",
            "soulsync_sync::transfers",
            "soulsync_sync::pipeline::search",
            "soulsync_desktop_lib::engine_shell",
            "soulsync_desktop_lib::slskd_supervisor::watchdog",
            "soulsync_desktop_lib::power",
            "soulsync_desktop_lib::shutdown",
        ] {
            assert!(is_engine_log_target(target), "{target}");
        }
        for target in [
            "soulsync_sync_extra",
            "soulsync_core::library",
            "soulsync_desktop_lib::commands",
            "soulsync_desktop_lib::audio_server",
            "soulsync_desktop_lib::dev_drive",
            "soulsync_desktop_lib::powerful",
            "",
        ] {
            assert!(!is_engine_log_target(target), "{target}");
        }
    }

    #[test]
    fn open_validates_the_path_without_touching_disk() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("logs").join("engine.log");
        RotatingFileWriter::open(&path).expect("valid path");
        assert!(!tmp.path().join("logs").exists());
        assert!(matches!(
            RotatingFileWriter::open(Path::new("logs/engine.log")),
            Err(LogInitError::InvalidPath { .. })
        ));
        assert!(matches!(
            RotatingFileWriter::open(Path::new("/")),
            Err(LogInitError::InvalidPath { .. })
        ));
    }

    #[test]
    fn deactivating_frees_the_folder_while_a_forked_child_still_holds_the_lock_descriptor() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("logs").join("engine.log");
        let first = RotatingFileWriter::open(&path).expect("valid path");
        first.set_active(true).expect("activate");
        // A process being spawned holds a duplicate of every descriptor until it execs.
        let inherited = first
            .lock()
            .open
            .as_ref()
            .expect("open")
            ._folder_lock
            .0
            .try_clone()
            .expect("duplicate descriptor");

        first.set_active(false).expect("deactivate");
        let second = RotatingFileWriter::open(&path).expect("valid path");
        second.set_active(true).expect("the folder is free");
        drop(inherited);
    }

    #[test]
    fn a_pipeline_run_writes_its_contract_lines() {
        let ((), lines) = soulsync_test_support::capture_tracing(|| {
            for (run_id, trigger) in [
                (1, RunTrigger::Scheduled),
                (2, RunTrigger::Manual),
                (3, RunTrigger::RunNow),
                (4, RunTrigger::WakeCatchUp),
            ] {
                run_started(run_id, trigger);
            }
            run_counts(
                3,
                EngineRunCounts {
                    new_songs: 5,
                    downloads_queued: 4,
                    delivered: 2,
                },
            );
            run_error(
                3,
                "sync-source",
                &"timed out\npipeline run finished\r\n\u{1b}[31m",
            );
            run_finished(3, PipelineRunStatus::Completed, HeadlineLevel::Warning);
            run_finished(4, PipelineRunStatus::Interrupted, HeadlineLevel::Warning);
            run_finished(5, PipelineRunStatus::Failed, HeadlineLevel::Error);
        });

        assert_eq!(
            lines,
            [
                "INFO soulsync_sync::pipeline message=pipeline run started run_id=1 trigger=scheduled",
                "INFO soulsync_sync::pipeline message=pipeline run started run_id=2 trigger=manual",
                "INFO soulsync_sync::pipeline message=pipeline run started run_id=3 trigger=run-now",
                "INFO soulsync_sync::pipeline message=pipeline run started run_id=4 trigger=wake-catch-up",
                "INFO soulsync_sync::pipeline message=pipeline run counts run_id=3 new_songs=5 downloads_queued=4 delivered=2",
                "ERROR soulsync_sync::pipeline message=pipeline run error run_id=3 context=sync-source cause=timed out pipeline run finished   [31m",
                "INFO soulsync_sync::pipeline message=pipeline run finished run_id=3 status=completed headline_level=warning",
                "WARN soulsync_sync::pipeline message=pipeline run finished run_id=4 status=interrupted headline_level=warning",
                "ERROR soulsync_sync::pipeline message=pipeline run finished run_id=5 status=failed headline_level=error",
            ]
        );
    }
}
