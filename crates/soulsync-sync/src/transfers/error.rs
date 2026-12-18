use std::error::Error;
use std::fmt;

use crate::slskd::SlskdError;
use crate::songs::SongError;
use crate::staging::StagingError;

/// Typed errors of [`super::TransfersService`], [`super::DownloadsService`], and
/// [`super::StagingIndex`].
#[derive(Debug)]
pub enum TransferError {
    /// slskd refused or failed a call. An outage is an error, never an empty transfer list.
    Slskd(SlskdError),
    /// A song or membership read or transition failed.
    Song(SongError),
    /// A staging folder lookup or removal failed.
    Staging(StagingError),
    /// A blocking file system task panicked or was cancelled.
    TaskFailed(String),
}

impl From<SlskdError> for TransferError {
    fn from(source: SlskdError) -> Self {
        Self::Slskd(source)
    }
}

impl From<SongError> for TransferError {
    fn from(source: SongError) -> Self {
        Self::Song(source)
    }
}

impl From<StagingError> for TransferError {
    fn from(source: StagingError) -> Self {
        Self::Staging(source)
    }
}

impl fmt::Display for TransferError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Slskd(source) => write!(f, "slskd transfer call failed: {source}"),
            Self::Song(source) => write!(f, "song update failed: {source}"),
            Self::Staging(source) => write!(f, "staging folder error: {source}"),
            Self::TaskFailed(detail) => write!(f, "staging task failed: {detail}"),
        }
    }
}

impl Error for TransferError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Slskd(source) => Some(source),
            Self::Song(source) => Some(source),
            Self::Staging(source) => Some(source),
            Self::TaskFailed(_) => None,
        }
    }
}
