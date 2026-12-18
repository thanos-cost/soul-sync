//! The Activity page on the built-in engine.

use std::sync::Arc;

use chrono::SecondsFormat;
use serde::{Deserialize, Serialize};

use crate::delivery::DeliveryBatchOutcome;
use crate::pipeline::RunTrigger;
use crate::settings::EngineSettings;
use crate::songs::{PipelineRunRecord, SongStore};
use crate::status::EngineStatusStore;

use super::{Scheduler, SchedulerError, TriggerOutcome};

/// `pipeline_status` on the Activity page.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PipelineStatus {
    Running,
    Idle,
}

/// One `pipeline_runs` row as the Activity page shows it (`PipelineRun` in
/// `webapp/src/types/sync.ts`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PipelineRunSummary {
    pub id: i64,
    pub run_number: i64,
    pub started_at: String,
    pub finished_at: Option<String>,
    pub duration_secs: Option<f64>,
    pub new_songs: i64,
    pub downloads_queued: i64,
    pub delivered: i64,
    pub status: String,
    pub headline: Option<String>,
    pub headline_level: Option<String>,
}

/// Payload of `get_activity`, matching `dashboard/routes/api_activity.py:49-53` and
/// `ActivityResponse` in `webapp/src/types/sync.ts:232-239`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ActivitySnapshot {
    /// The 30 most recent runs, newest first.
    pub runs: Vec<PipelineRunSummary>,
    /// RFC 3339 UTC time of the next scheduled run.
    pub next_run_at: Option<String>,
    /// Local daily schedule time, `"HH:MM"`.
    pub scheduled_time: String,
    pub pipeline_status: PipelineStatus,
    /// The current run's stage text, or `""` when idle.
    pub pipeline_stage: String,
    pub last_run: Option<PipelineRunSummary>,
}

fn summary(run: PipelineRunRecord) -> PipelineRunSummary {
    // The counts are non-negative database integers read into `u64`.
    let count = |value: u64| i64::try_from(value).unwrap_or(i64::MAX);
    PipelineRunSummary {
        id: run.id,
        run_number: run.run_number,
        started_at: run.started_at,
        finished_at: run.finished_at,
        duration_secs: run.duration_secs,
        new_songs: count(run.counts.new_songs),
        downloads_queued: count(run.counts.downloads_queued),
        delivered: count(run.counts.delivered),
        status: run.status.as_str().to_string(),
        headline: run.headline,
        headline_level: Some(run.headline_level.as_str().to_string()),
    }
}

/// How many runs the Activity page lists.
const RECENT_RUNS: u32 = 30;

/// Activity page operations. The shell exposes them as the `get_activity`,
/// `trigger_pipeline`, and `trigger_delivery` commands.
#[derive(Clone)]
pub struct ActivityService {
    scheduler: Scheduler,
    songs: SongStore,
    settings: EngineSettings,
    status: Arc<EngineStatusStore>,
}

impl ActivityService {
    pub fn new(
        scheduler: Scheduler,
        songs: SongStore,
        settings: EngineSettings,
        status: Arc<EngineStatusStore>,
    ) -> Self {
        Self {
            scheduler,
            songs,
            settings,
            status,
        }
    }

    /// Recent runs from `pipeline_runs`, the schedule from `EngineSettings`, and the live stage
    /// from `EngineStatus::current_run`.
    pub fn get_activity(&self) -> Result<ActivitySnapshot, SchedulerError> {
        let runs: Vec<PipelineRunSummary> = self
            .songs
            .recent_pipeline_runs(RECENT_RUNS)?
            .into_iter()
            .map(summary)
            .collect();
        let status = self.status.snapshot()?;
        let current = status.current_run();
        Ok(ActivitySnapshot {
            last_run: runs.first().cloned(),
            runs,
            next_run_at: self
                .settings
                .next_run_at()?
                .map(|at| at.to_rfc3339_opts(SecondsFormat::Secs, true)),
            scheduled_time: self.settings.scheduled_time()?.to_string(),
            pipeline_status: if current.is_some() {
                PipelineStatus::Running
            } else {
                PipelineStatus::Idle
            },
            pipeline_stage: current.map(|run| run.stage.clone()).unwrap_or_default(),
        })
    }

    /// Ask the scheduler for a run now (Run Pipeline Now with [`RunTrigger::Manual`], or
    /// `soulsync run-now` with [`RunTrigger::RunNow`]). Logs the request to `engine.log`.
    pub fn trigger_pipeline(&self, trigger: RunTrigger) -> Result<TriggerOutcome, SchedulerError> {
        let outcome = self.scheduler.trigger_run(trigger)?;
        let requested = match trigger {
            RunTrigger::Scheduled => "scheduled",
            RunTrigger::Manual => "manual",
            RunTrigger::RunNow => "run-now",
            RunTrigger::WakeCatchUp => "wake-catch-up",
        };
        tracing::info!(trigger = %requested, outcome = ?outcome, "run requested");
        Ok(outcome)
    }

    /// Deliver everything ready now (Deliver Now), through the scheduler so it never overlaps a
    /// run.
    pub async fn trigger_delivery(&self) -> Result<DeliveryBatchOutcome, SchedulerError> {
        self.scheduler.deliver_now().await
    }
}
