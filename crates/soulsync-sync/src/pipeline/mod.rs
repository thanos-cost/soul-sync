//! `Pipeline`: one full run across every enabled source, ported stage by stage from
//! `automator/main.py` and `automator/scheduler.py`.
//!
//! # Architecture and design choice
//!
//! Two shapes were compared.
//!
//! 1. `Scheduler` calls `Sources`, `SearchGate`, `Transfers`, and `Delivery` itself, stage by
//!    stage. `Scheduler` would then own both when and what, its tests would need every real
//!    service, and the stage order would live in two places (scheduled runs and Deliver Now).
//! 2. `Pipeline` owns the stage order and implements the [`PipelineRunner`] port; `Scheduler`
//!    owns only timing, sleep and wake, and one-run-at-a-time. `Scheduler` tests use
//!    [`FakePipelineRunner`].
//!
//! This module uses shape 2.
//!
//! # Stage order of one run
//!
//! Open the `pipeline_runs` row; sync each enabled source with `Sources::sync_source_async`
//! (one failing source is logged and skipped); the login wait, until slskd reports logged in on
//! two checks in a row one gap apart, for at most 3 minutes; reset retryable tracks and albums
//! past the 7-day cooldown; upgrade search loop; pending track loop; pending album loop with a
//! transfer poll every tenth album; transfer poll; delivery; removal of finished transfers from
//! slskd and deletion of abandoned staged files (`crate::staging`, at most 20 per run, never a file no
//! staged binding names); `Slskd::cleanup_owned_searches`; finish the row. Every search goes through the shared
//! `SearchGate` with the numbers in [`PipelinePacingConfig`].
//!
//! # Rules every implementation keeps
//!
//! - No `AppDb` lock across a provider call, an slskd call, a file copy, or a child process
//!   (`CODING_STANDARDS.md` rule 3): read, release, call, then write in one short transaction.
//! - Check the run's [`CancelToken`] between stages and between searches. On cancel, restore any
//!   `searching` song (`restore_after_outage` or `defer_search_to_new`), call
//!   `Slskd::cleanup_owned_searches`, finish the row as `interrupted`, and return the outcome.
//! - Update `EngineStatusStore::set_current_run` with [`PipelineStage::display_text`] and counts at
//!   each stage, clear it at the end, and log start, counts, end, and every error cause to the
//!   `soulsync_sync::pipeline` target (routed to `engine.log`).
//! - An unavailable dest root skips delivery, keeps staging files, and ends the run with a
//!   warning headline, not an error.
//! - When a search, browse or enqueue fails and a fresh check finds slskd logged out, the run
//!   waits the login wait again and tries that song once more. That failure counts neither as a
//!   song failure nor toward the circuit breaker.
//! - When slskd has not logged in at the end of a login wait, the run skips the rest of its
//!   searches and the transfer poll, still delivers and cleans up, and ends `completed` with a
//!   warning headline, not an error. A wait before the first search also skips the retry reset.
//! - From the first failed check of a login wait, the Activity page shows
//!   [`PipelineStage::WaitingForLogin`].

mod config;
mod error;
mod run;
mod runner;
mod search;
mod types;

use std::sync::Arc;

pub use config::PipelinePacingConfig;
pub use error::PipelineError;
pub use runner::{FakePipelineRunner, PipelineFuture, PipelineRunner, RunnerCall, RunnerCallKind};
pub use types::{
    HeadlineLevel, PipelineRunOutcome, PipelineRunStatus, PipelineStage, PollAndDeliverOutcome,
    RunTrigger, StartupPreparation,
};

use crate::cancel::CancelToken;
use crate::clock::Clock;
use crate::delivery::{DeliveryBatchOutcome, DeliveryError, DeliveryService};
use crate::events::SyncEventObserver;
use crate::slskd::{SearchGate, Slskd};
use crate::songs::SongLifecycle;
use crate::sources::Sources;
use crate::status::EngineStatusStore;
use crate::transfers::TransfersService;

/// Everything [`Pipeline`] depends on.
#[derive(Clone)]
pub struct PipelineDeps {
    pub slskd: Arc<dyn Slskd>,
    pub sources: Sources,
    pub lifecycle: SongLifecycle,
    pub transfers: TransfersService,
    pub delivery: DeliveryService,
    pub status: Arc<EngineStatusStore>,
    pub events: Arc<dyn SyncEventObserver>,
    pub clock: Arc<dyn Clock>,
    pub pacing: PipelinePacingConfig,
    /// The engine's one shared search gate. Every search of a run goes through it.
    pub search_gate: SearchGate,
}

/// Deep module owning the stage order of a pipeline run.
#[derive(Clone)]
pub struct Pipeline {
    deps: Arc<PipelineDeps>,
}

impl Pipeline {
    pub fn new(deps: PipelineDeps) -> Self {
        Self {
            deps: Arc::new(deps),
        }
    }

    /// Run every stage once. See the module documentation for the order and the rules.
    ///
    /// Returns an error only when the `pipeline_runs` row cannot be opened or closed. A stage that
    /// fails is logged with its cause, sets the headline level to `error`, and the run goes on.
    /// A cancelled run returns status `interrupted`.
    pub async fn run_once(
        &self,
        trigger: RunTrigger,
        cancel: &CancelToken,
    ) -> Result<PipelineRunOutcome, PipelineError> {
        run::run_once(&self.deps, trigger, cancel).await
    }

    async fn poll_and_deliver_inner(
        &self,
        cancel: &CancelToken,
    ) -> Result<PollAndDeliverOutcome, PipelineError> {
        poll_and_deliver_step(&self.deps, cancel, true).await
    }

    async fn prepare_at_startup_inner(&self) -> Result<StartupPreparation, PipelineError> {
        let temp_files_swept = match self.deps.delivery.sweep_temp_files().await {
            Ok(count) => count,
            Err(err) if is_dest_missing(&err) => {
                return Ok(StartupPreparation {
                    dest_unavailable: true,
                    ..StartupPreparation::default()
                })
            }
            Err(err) => return Err(err.into()),
        };
        let delivery = self.deps.delivery.clone();
        let reconcile = tokio::task::spawn_blocking(move || delivery.reconcile_source_folders())
            .await
            .map_err(|err| DeliveryError::BlockingTask {
                detail: err.to_string(),
            })?;
        match reconcile {
            Ok(reconcile) => Ok(StartupPreparation {
                temp_files_swept,
                reconcile,
                dest_unavailable: false,
            }),
            Err(err) if is_dest_missing(&err) => Ok(StartupPreparation {
                temp_files_swept,
                dest_unavailable: true,
                ..StartupPreparation::default()
            }),
            Err(err) => Err(err.into()),
        }
    }
}

/// `true` for the two delivery refusals that mean "no usable dest root": nothing was written and
/// staging files stay where they are.
fn is_dest_missing(err: &DeliveryError) -> bool {
    matches!(
        err,
        DeliveryError::DestUnavailable { .. } | DeliveryError::DestNotConfigured
    )
}

pub(super) async fn poll_and_deliver_step(
    deps: &PipelineDeps,
    cancel: &CancelToken,
    remove_finished: bool,
) -> Result<PollAndDeliverOutcome, PipelineError> {
    let poll = deps.transfers.poll_before_removing(cancel).await?;
    let mut outcome = PollAndDeliverOutcome {
        poll,
        ..PollAndDeliverOutcome::default()
    };
    let moved = outcome.poll.tracks_downloaded
        + outcome.poll.upgrades_downloaded
        + outcome.poll.albums_downloaded;
    if moved > 0 && !outcome.poll.cancelled && !cancel.is_cancelled() {
        match deps.delivery.deliver_ready(cancel).await {
            Ok(batch) => outcome.delivery = Some(batch),
            Err(err) if is_dest_missing(&err) => outcome.dest_unavailable = true,
            Err(err) => return Err(err.into()),
        }
    }
    if remove_finished && !cancel.is_cancelled() {
        outcome.poll.transfers_removed += deps.transfers.remove_finished_transfers().await;
    }
    Ok(outcome)
}

impl PipelineRunner for Pipeline {
    fn run_once<'a>(
        &'a self,
        trigger: RunTrigger,
        cancel: &'a CancelToken,
    ) -> PipelineFuture<'a, PipelineRunOutcome> {
        Box::pin(Pipeline::run_once(self, trigger, cancel))
    }

    fn poll_and_deliver<'a>(
        &'a self,
        cancel: &'a CancelToken,
    ) -> PipelineFuture<'a, PollAndDeliverOutcome> {
        Box::pin(self.poll_and_deliver_inner(cancel))
    }

    fn deliver_now<'a>(
        &'a self,
        cancel: &'a CancelToken,
    ) -> PipelineFuture<'a, DeliveryBatchOutcome> {
        Box::pin(async move { Ok(self.deps.delivery.deliver_ready(cancel).await?) })
    }

    fn prepare_at_startup(&self) -> PipelineFuture<'_, StartupPreparation> {
        Box::pin(self.prepare_at_startup_inner())
    }
}
