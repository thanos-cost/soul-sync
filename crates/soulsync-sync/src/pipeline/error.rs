use std::error::Error;
use std::fmt;

use crate::delivery::DeliveryError;
use crate::slskd::SlskdError;
use crate::songs::SongError;
use crate::sources::SourceError;
use crate::status::EngineStatusError;
use crate::transfers::TransferError;

/// Typed errors of [`super::Pipeline`] and [`super::PipelineRunner`].
///
/// A cancelled run is not an error: it returns a `PipelineRunOutcome` with status `interrupted`.
/// A failure of one source is not an error either: the run logs it and goes on.
#[derive(Debug)]
pub enum PipelineError {
    /// Opening, updating, or finishing the `pipeline_runs` row, or a song transition, failed.
    Song(SongError),
    /// Listing sources failed before any source synced.
    Source(SourceError),
    /// slskd failed in a way that stops the whole run (the circuit breaker stops one loop only).
    Slskd(SlskdError),
    /// The transfer poll failed.
    Transfer(TransferError),
    /// Delivery failed for a reason other than an unavailable dest root.
    Delivery(DeliveryError),
    /// Updating `EngineStatus` failed.
    Status(EngineStatusError),
    /// A test refusal from `FakePipelineRunner`.
    Refused { detail: String },
}

impl From<SongError> for PipelineError {
    fn from(source: SongError) -> Self {
        Self::Song(source)
    }
}

impl From<SourceError> for PipelineError {
    fn from(source: SourceError) -> Self {
        Self::Source(source)
    }
}

impl From<SlskdError> for PipelineError {
    fn from(source: SlskdError) -> Self {
        Self::Slskd(source)
    }
}

impl From<TransferError> for PipelineError {
    fn from(source: TransferError) -> Self {
        Self::Transfer(source)
    }
}

impl From<DeliveryError> for PipelineError {
    fn from(source: DeliveryError) -> Self {
        Self::Delivery(source)
    }
}

impl From<EngineStatusError> for PipelineError {
    fn from(source: EngineStatusError) -> Self {
        Self::Status(source)
    }
}

impl fmt::Display for PipelineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Song(source) => write!(f, "pipeline song update failed: {source}"),
            Self::Source(source) => write!(f, "pipeline source listing failed: {source}"),
            Self::Slskd(source) => write!(f, "pipeline slskd call failed: {source}"),
            Self::Transfer(source) => write!(f, "pipeline transfer poll failed: {source}"),
            Self::Delivery(source) => write!(f, "pipeline delivery failed: {source}"),
            Self::Status(source) => write!(f, "pipeline status update failed: {source}"),
            Self::Refused { detail } => write!(f, "pipeline runner refused: {detail}"),
        }
    }
}

impl Error for PipelineError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Song(source) => Some(source),
            Self::Source(source) => Some(source),
            Self::Slskd(source) => Some(source),
            Self::Transfer(source) => Some(source),
            Self::Delivery(source) => Some(source),
            Self::Status(source) => Some(source),
            Self::Refused { .. } => None,
        }
    }
}
