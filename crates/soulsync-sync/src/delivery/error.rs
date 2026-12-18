use std::error::Error;
use std::fmt;
use std::io;
use std::path::PathBuf;

use soulsync_core::app_db::AppDbError;
use soulsync_core::file_ops::FsError;
use soulsync_core::library_db::LibraryDbError;
use soulsync_core::settings::SettingsError;

use crate::songs::SongError;
use crate::sources::SourceError;
use crate::staging::StagingError;
use crate::status::EngineStatusError;

/// Typed errors of [`super::DeliveryService`].
#[derive(Debug)]
pub enum DeliveryError {
    /// No dest root is configured.
    DestNotConfigured,
    /// The dest sentinel is missing, corrupt, or names another volume. Nothing was written.
    DestUnavailable { detail: String },
    /// A path that delivery would write or delete is outside the dest root.
    OutsideDestRoot { path: PathBuf },
    /// `renamex_np(RENAME_EXCL)` found the target name taken; the existing file was left as it
    /// was.
    NameTaken { path: PathBuf },
    /// The copied file's byte size differs from the source's.
    SizeMismatch {
        path: PathBuf,
        expected: u64,
        actual: u64,
    },
    /// A file system call failed.
    Io {
        op: &'static str,
        path: PathBuf,
        source: io::Error,
    },
    /// A `soulsync_core::file_ops` call failed.
    FileOps { op: &'static str, source: FsError },
    /// Reading or writing the app database failed outside `SongLifecycle`.
    Db(AppDbError),
    /// Reading or writing the library's `files` or custom tag rows failed.
    Library(LibraryDbError),
    /// A placed file is not the committed file its delivery record names, so nothing was
    /// deleted.
    NotCommitted { path: PathBuf },
    /// The blocking task that ran the batch's file work stopped without a result.
    BlockingTask { detail: String },
    /// Reading library roots from the settings store failed.
    Settings(SettingsError),
    /// A song or membership read or commit failed.
    Song(SongError),
    /// A source read or folder update failed.
    Source(SourceError),
    /// A staging file lookup or removal failed.
    Staging(StagingError),
    /// Updating `EngineStatus` failed.
    Status(EngineStatusError),
}

impl From<AppDbError> for DeliveryError {
    fn from(source: AppDbError) -> Self {
        Self::Db(source)
    }
}

impl From<SettingsError> for DeliveryError {
    fn from(source: SettingsError) -> Self {
        Self::Settings(source)
    }
}

impl From<SongError> for DeliveryError {
    fn from(source: SongError) -> Self {
        Self::Song(source)
    }
}

impl From<SourceError> for DeliveryError {
    fn from(source: SourceError) -> Self {
        Self::Source(source)
    }
}

impl From<StagingError> for DeliveryError {
    fn from(source: StagingError) -> Self {
        Self::Staging(source)
    }
}

impl From<EngineStatusError> for DeliveryError {
    fn from(source: EngineStatusError) -> Self {
        Self::Status(source)
    }
}

impl fmt::Display for DeliveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DestNotConfigured => write!(f, "no dest root is configured"),
            Self::DestUnavailable { detail } => write!(f, "dest root unavailable: {detail}"),
            Self::OutsideDestRoot { path } => {
                write!(f, "{} is outside the dest root", path.display())
            }
            Self::NameTaken { path } => write!(f, "{} already exists", path.display()),
            Self::SizeMismatch {
                path,
                expected,
                actual,
            } => write!(
                f,
                "{} has {actual} bytes after copy, expected {expected}",
                path.display()
            ),
            Self::Io { op, path, source } => {
                write!(f, "{op} failed for {}: {source}", path.display())
            }
            Self::FileOps { op, source } => write!(f, "{op} failed: {source}"),
            Self::Db(source) => write!(f, "app database error: {source}"),
            Self::Library(source) => write!(f, "library database error: {source}"),
            Self::NotCommitted { path } => {
                write!(f, "{} is not the committed delivered file", path.display())
            }
            Self::BlockingTask { detail } => write!(f, "delivery task stopped: {detail}"),
            Self::Settings(source) => write!(f, "settings error: {source}"),
            Self::Song(source) => write!(f, "song update failed: {source}"),
            Self::Source(source) => write!(f, "source update failed: {source}"),
            Self::Staging(source) => write!(f, "staging folder error: {source}"),
            Self::Status(source) => write!(f, "engine status error: {source}"),
        }
    }
}

impl Error for DeliveryError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            Self::Db(source) => Some(source),
            Self::Library(source) => Some(source),
            Self::Settings(source) => Some(source),
            Self::Song(source) => Some(source),
            Self::Source(source) => Some(source),
            Self::Staging(source) => Some(source),
            Self::Status(source) => Some(source),
            Self::DestNotConfigured
            | Self::DestUnavailable { .. }
            | Self::OutsideDestRoot { .. }
            | Self::NameTaken { .. }
            | Self::SizeMismatch { .. }
            | Self::FileOps { .. }
            | Self::NotCommitted { .. }
            | Self::BlockingTask { .. } => None,
        }
    }
}
