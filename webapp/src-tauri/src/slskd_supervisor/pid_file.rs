//! Atomic mode-0600 pid file (`<data folder>/slskd/slskd.pid`) recording pid, process start time,
//! and executable path so leftover helper reaping never signals a recycled PID.

use std::error::Error;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use soulsync_core::file_ops;

use crate::slskd_helper::SlskdPaths;

/// Filename for the slskd helper pid file under `<data folder>/slskd/`.
pub const SLSKD_PID_FILENAME: &str = "slskd.pid";

/// Current schema version of `slskd.pid`.
pub const PID_FILE_VERSION: u32 = 1;

const PID_FILE_MODE: u32 = 0o600;
const TEMP_FILE_ATTEMPTS: usize = 16;

/// Persisted identity of the supervised slskd helper process.
///
/// Reaping requires all three of `pid`, `start_time_us`, and `executable_path` to match the live
/// OS process so a recycled PID is never signalled. Contains no secrets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlskdPidRecord {
    pub version: u32,
    pub pid: u32,
    pub start_time_us: i64,
    pub executable_path: PathBuf,
}

impl SlskdPidRecord {
    pub fn new(pid: u32, start_time_us: i64, executable_path: PathBuf) -> Self {
        Self {
            version: PID_FILE_VERSION,
            pid,
            start_time_us,
            executable_path,
        }
    }
}

/// Typed errors returned when reading, writing, or removing `slskd.pid`.
#[derive(Debug)]
pub enum PidFileError {
    /// Filesystem I/O failure.
    Io { path: PathBuf, source: io::Error },
    /// JSON parsing or serialization failure.
    Format { path: PathBuf, detail: String },
    /// The pid file carried an unsupported schema version.
    UnsupportedVersion { path: PathBuf, version: u32 },
    /// The pid file failed semantic validation (for example, `pid == 0` or empty path).
    InvalidRecord { path: PathBuf, reason: &'static str },
}

impl fmt::Display for PidFileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io { path, source } => {
                write!(
                    f,
                    "slskd pid file I/O error at {}: {source}",
                    path.display()
                )
            }
            Self::Format { path, detail } => {
                write!(f, "invalid slskd pid file at {}: {detail}", path.display())
            }
            Self::UnsupportedVersion { path, version } => write!(
                f,
                "unsupported slskd pid file version {version} at {}",
                path.display()
            ),
            Self::InvalidRecord { path, reason } => {
                write!(
                    f,
                    "invalid slskd pid record at {}: {reason}",
                    path.display()
                )
            }
        }
    }
}

impl Error for PidFileError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            Self::Format { .. } | Self::UnsupportedVersion { .. } | Self::InvalidRecord { .. } => {
                None
            }
        }
    }
}

/// Resolve `<data folder>/slskd/slskd.pid` from validated [`SlskdPaths`].
pub fn pid_file_path(paths: &SlskdPaths) -> PathBuf {
    paths.app_dir().join(SLSKD_PID_FILENAME)
}

struct TempFileGuard {
    path: Option<PathBuf>,
}

impl TempFileGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = fs::remove_file(path);
        }
    }
}

#[cfg(unix)]
fn open_new_mode_0600(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(PID_FILE_MODE)
        .open(path)?;
    if let Err(err) = file.set_permissions(fs::Permissions::from_mode(PID_FILE_MODE)) {
        drop(file);
        let _ = fs::remove_file(path);
        return Err(err);
    }
    Ok(file)
}

#[cfg(not(unix))]
fn open_new_mode_0600(path: &Path) -> io::Result<File> {
    OpenOptions::new().write(true).create_new(true).open(path)
}

/// Atomically write `record` to `path` with mode `0600`, `full_fsync`, and `fsync_dir`.
pub fn write_pid_file(path: &Path, record: &SlskdPidRecord) -> Result<(), PidFileError> {
    validate_record(path, record)?;

    let parent = path.parent().ok_or_else(|| PidFileError::InvalidRecord {
        path: path.to_path_buf(),
        reason: "pid file path has no parent folder",
    })?;
    fs::create_dir_all(parent).map_err(|source| PidFileError::Io {
        path: parent.to_path_buf(),
        source,
    })?;

    let payload = serde_json::to_string(record).map_err(|err| PidFileError::Format {
        path: path.to_path_buf(),
        detail: err.to_string(),
    })?;

    let (tmp_path, mut tmp_file) = create_temp_pid_file(parent, path)?;
    let mut guard = TempFileGuard::new(tmp_path.clone());

    tmp_file
        .write_all(payload.as_bytes())
        .and_then(|()| tmp_file.write_all(b"\n"))
        .and_then(|()| tmp_file.flush())
        .and_then(|()| file_ops::full_fsync(&tmp_file))
        .map_err(|source| PidFileError::Io {
            path: tmp_path.clone(),
            source,
        })?;
    drop(tmp_file);

    fs::rename(&tmp_path, path).map_err(|source| PidFileError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    guard.disarm();

    file_ops::fsync_dir(parent).map_err(|source| PidFileError::Io {
        path: parent.to_path_buf(),
        source,
    })?;

    Ok(())
}

/// Read and validate `slskd.pid`. Returns `Ok(None)` when the file does not exist.
pub fn read_pid_file(path: &Path) -> Result<Option<SlskdPidRecord>, PidFileError> {
    let raw = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(PidFileError::Io {
                path: path.to_path_buf(),
                source,
            });
        }
    };

    let record: SlskdPidRecord =
        serde_json::from_str(raw.trim()).map_err(|err| PidFileError::Format {
            path: path.to_path_buf(),
            detail: err.to_string(),
        })?;
    validate_record(path, &record)?;
    Ok(Some(record))
}

/// Remove `slskd.pid` idempotently (succeeds when already absent).
pub fn remove_pid_file(path: &Path) -> Result<(), PidFileError> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(PidFileError::Io {
            path: path.to_path_buf(),
            source,
        }),
    }
}

fn validate_record(path: &Path, record: &SlskdPidRecord) -> Result<(), PidFileError> {
    if record.version != PID_FILE_VERSION {
        return Err(PidFileError::UnsupportedVersion {
            path: path.to_path_buf(),
            version: record.version,
        });
    }
    if record.pid == 0 {
        return Err(PidFileError::InvalidRecord {
            path: path.to_path_buf(),
            reason: "pid must be non-zero",
        });
    }
    if record.executable_path.as_os_str().is_empty() {
        return Err(PidFileError::InvalidRecord {
            path: path.to_path_buf(),
            reason: "executable_path must not be empty",
        });
    }
    Ok(())
}

fn create_temp_pid_file(
    parent: &Path,
    target_path: &Path,
) -> Result<(PathBuf, File), PidFileError> {
    for _ in 0..TEMP_FILE_ATTEMPTS {
        let candidate = parent.join(format!(".slskd.pid.tmp.{:016x}", rand::random::<u64>()));
        match open_new_mode_0600(&candidate) {
            Ok(file) => return Ok((candidate, file)),
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(source) => {
                return Err(PidFileError::Io {
                    path: candidate,
                    source,
                });
            }
        }
    }

    Err(PidFileError::Io {
        path: target_path.to_path_buf(),
        source: io::Error::new(
            io::ErrorKind::AlreadyExists,
            "could not allocate a unique temporary file for slskd.pid",
        ),
    })
}
