use std::error::Error;
use std::fmt;

use crate::pipeline::PipelineError;
use crate::settings::EngineSettingsError;
use crate::slskd::SlskdError;
use crate::songs::SongError;
use crate::status::EngineStatusError;

use super::PowerEventError;

/// Typed errors of [`super::Scheduler`] and [`super::ActivityService`].
#[derive(Debug)]
pub enum SchedulerError {
    /// A `PipelineRunner` call failed.
    Runner(PipelineError),
    /// Reading or updating `pipeline_runs` or songs failed.
    Song(SongError),
    /// Reading or writing the schedule settings failed.
    Settings(EngineSettingsError),
    /// Updating `EngineStatus` failed.
    Status(EngineStatusError),
    /// An slskd readiness check failed in a way the scheduler cannot retry.
    Slskd(SlskdError),
    /// The power event source failed.
    Power(PowerEventError),
    /// The scheduler has shut down and accepts no more requests.
    Stopped,
    /// [`super::Scheduler::run`] was called a second time.
    AlreadyStarted,
}

impl From<PipelineError> for SchedulerError {
    fn from(source: PipelineError) -> Self {
        Self::Runner(source)
    }
}

impl From<SongError> for SchedulerError {
    fn from(source: SongError) -> Self {
        Self::Song(source)
    }
}

impl From<EngineSettingsError> for SchedulerError {
    fn from(source: EngineSettingsError) -> Self {
        Self::Settings(source)
    }
}

impl From<EngineStatusError> for SchedulerError {
    fn from(source: EngineStatusError) -> Self {
        Self::Status(source)
    }
}

impl From<SlskdError> for SchedulerError {
    fn from(source: SlskdError) -> Self {
        Self::Slskd(source)
    }
}

impl From<PowerEventError> for SchedulerError {
    fn from(source: PowerEventError) -> Self {
        Self::Power(source)
    }
}

impl fmt::Display for SchedulerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Runner(source) => write!(f, "pipeline runner failed: {source}"),
            Self::Song(source) => write!(f, "scheduler song update failed: {source}"),
            Self::Settings(source) => write!(f, "scheduler settings error: {source}"),
            Self::Status(source) => write!(f, "scheduler status update failed: {source}"),
            Self::Slskd(source) => write!(f, "scheduler slskd check failed: {source}"),
            Self::Power(source) => write!(f, "scheduler power events failed: {source}"),
            Self::Stopped => write!(f, "scheduler has stopped"),
            Self::AlreadyStarted => write!(f, "scheduler loop already started"),
        }
    }
}

impl Error for SchedulerError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Runner(source) => Some(source),
            Self::Song(source) => Some(source),
            Self::Settings(source) => Some(source),
            Self::Status(source) => Some(source),
            Self::Slskd(source) => Some(source),
            Self::Power(source) => Some(source),
            Self::Stopped | Self::AlreadyStarted => None,
        }
    }
}
