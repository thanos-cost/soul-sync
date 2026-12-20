//! Pipeline run vocabulary shared by `Pipeline`, `Scheduler`, `ActivityService`, and the
//! `pipeline_runs` persistence in `songs`.

use std::time::Duration;

use crate::delivery::{DeliveryBatchOutcome, ReconcileOutcome};
use crate::status::EngineRunCounts;
use crate::transfers::PollCycleOutcome;

/// What started a pipeline run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunTrigger {
    /// The daily schedule fired.
    Scheduled,
    /// Run Pipeline Now on the Activity page.
    Manual,
    /// `soulsync run-now` over the single-instance socket.
    RunNow,
    /// A scheduled time passed while the Mac slept, and wake settled.
    WakeCatchUp,
}

/// One stage of a run. [`PipelineStage::display_text`] is the text the Activity page shows as
/// `pipeline_stage`, worded as the legacy setup's `pipeline_stage` setting was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PipelineStage {
    Starting,
    SyncingSources,
    WaitingForLogin,
    ResettingRetries,
    SearchingUpgrades,
    SearchingTracks,
    SearchingAlbums,
    CheckingDownloads,
    Delivering,
    CleaningUp,
}

impl PipelineStage {
    pub const fn display_text(self) -> &'static str {
        match self {
            Self::Starting => "Starting pipeline...",
            Self::SyncingSources => "Syncing sources...",
            Self::WaitingForLogin => "Waiting for slskd to log in...",
            Self::ResettingRetries => "Retrying not_found songs...",
            Self::SearchingUpgrades => "Searching upgrades...",
            Self::SearchingTracks => "Searching tracks...",
            Self::SearchingAlbums => "Searching albums...",
            Self::CheckingDownloads => "Checking downloads...",
            Self::Delivering => "Delivering files...",
            Self::CleaningUp => "Cleaning up...",
        }
    }
}

/// `pipeline_runs.status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PipelineRunStatus {
    Running,
    Completed,
    Failed,
    Interrupted,
}

impl PipelineRunStatus {
    /// The value stored in `pipeline_runs.status`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Interrupted => "interrupted",
        }
    }

    /// Parse a stored `pipeline_runs.status`. `None` for any other text.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "running" => Some(Self::Running),
            "completed" => Some(Self::Completed),
            "failed" => Some(Self::Failed),
            "interrupted" => Some(Self::Interrupted),
            _ => None,
        }
    }
}

/// `pipeline_runs.headline_level`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HeadlineLevel {
    Info,
    Warning,
    Error,
}

impl HeadlineLevel {
    /// The value stored in `pipeline_runs.headline_level`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Warning => "warning",
            Self::Error => "error",
        }
    }

    /// Parse a stored `pipeline_runs.headline_level`. `None` for any other text.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "info" => Some(Self::Info),
            "warning" => Some(Self::Warning),
            "error" => Some(Self::Error),
            _ => None,
        }
    }
}

/// The finished state of one run, as written to `pipeline_runs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineRunOutcome {
    pub run_id: i64,
    pub trigger: RunTrigger,
    pub status: PipelineRunStatus,
    pub counts: EngineRunCounts,
    pub headline: String,
    pub level: HeadlineLevel,
    pub duration: Duration,
}

/// What one active poll tick did: a transfer poll, then a delivery batch when anything was ready.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PollAndDeliverOutcome {
    pub poll: PollCycleOutcome,
    /// `None` when nothing was ready to deliver or the dest root was unavailable.
    pub delivery: Option<DeliveryBatchOutcome>,
    /// `true` when delivery was skipped because the dest sentinel did not match.
    pub dest_unavailable: bool,
}

/// What `PipelineRunner::prepare_at_startup` did before the first run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StartupPreparation {
    /// `.soulsync.tmp.*` files removed from the dest root.
    pub temp_files_swept: usize,
    pub reconcile: ReconcileOutcome,
    /// `true` when the sweep and reconcile were skipped because the dest sentinel did not match.
    pub dest_unavailable: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_status_and_level_text_round_trips() {
        for status in [
            PipelineRunStatus::Running,
            PipelineRunStatus::Completed,
            PipelineRunStatus::Failed,
            PipelineRunStatus::Interrupted,
        ] {
            assert_eq!(PipelineRunStatus::parse(status.as_str()), Some(status));
        }
        assert_eq!(PipelineRunStatus::parse("RUNNING"), None);
        for level in [
            HeadlineLevel::Info,
            HeadlineLevel::Warning,
            HeadlineLevel::Error,
        ] {
            assert_eq!(HeadlineLevel::parse(level.as_str()), Some(level));
        }
        assert_eq!(HeadlineLevel::parse("debug"), None);
    }
}
