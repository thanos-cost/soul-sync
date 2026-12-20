//! One pipeline run: the stage order, the `pipeline_runs` row, `EngineStatus.current_run`, the
//! `engine.log` contract lines, and the headline. The search loops live in `search.rs`; every
//! other rule lives in the module a stage calls.

use std::fmt;
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};

use crate::cancel::CancelToken;
use crate::delivery::{DeliveryBatchOutcome, DeliveryError, DeliveryOutcome};
use crate::events::{SyncChange, SyncDomain};
use crate::logging;
use crate::slskd::{self, LoginChecks};
use crate::status::{EngineRunCounts, EngineRunStatus};

use super::search::{LoopReport, Searcher};
use super::{
    HeadlineLevel, PipelineDeps, PipelineError, PipelineRunOutcome, PipelineRunStatus,
    PipelineStage, RunTrigger,
};

const LOG_TARGET: &str = "soulsync_sync::pipeline";

/// Whether a stage let the run go on or saw its `CancelToken` fire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Flow {
    Continue,
    Interrupted,
}

pub(super) async fn run_once(
    deps: &PipelineDeps,
    trigger: RunTrigger,
    cancel: &CancelToken,
) -> Result<PipelineRunOutcome, PipelineError> {
    let started = deps.clock.now_utc();
    let start = deps.lifecycle.start_pipeline_run(started)?;
    logging::run_started(start.run_id, trigger);
    let mut run = Run {
        deps,
        cancel,
        trigger,
        run_id: start.run_id,
        started,
        started_text: start.started_at,
        summary: RunSummary::default(),
    };
    run.set_stage(PipelineStage::Starting);
    run.emit(SyncChange::new([SyncDomain::Activity])).await;
    let flow = run.stages().await;
    run.finish(flow).await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Login {
    LoggedIn,
    LimitReached,
    Interrupted,
}

/// What a run learned on its way, for the counts and the headline.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct RunSummary {
    pub counts: EngineRunCounts,
    pub errors: bool,
    pub song_failures: u64,
    /// Enabled sources that returned no songs and hold no memberships.
    pub zero_song_sources: Vec<String>,
    /// Tracks and albums not found, deferred at the queue cap, or queued.
    pub searched: u64,
    /// Set when delivery was skipped because the dest root is unusable.
    pub dest_warning: Option<&'static str>,
    pub searches_skipped: bool,
}

struct Run<'a> {
    deps: &'a PipelineDeps,
    cancel: &'a CancelToken,
    trigger: RunTrigger,
    run_id: i64,
    started: DateTime<Utc>,
    started_text: String,
    summary: RunSummary,
}

impl Run<'_> {
    async fn stages(&mut self) -> Flow {
        if self.stop_requested() || self.sync_sources().await == Flow::Interrupted {
            return Flow::Interrupted;
        }
        if self.stop_requested() {
            return Flow::Interrupted;
        }
        match wait_for_login(self.deps, self.cancel, self.run_id).await {
            Login::LoggedIn => {
                if self.search_and_poll().await == Flow::Interrupted {
                    return Flow::Interrupted;
                }
            }
            Login::LimitReached => self.summary.searches_skipped = true,
            Login::Interrupted => return Flow::Interrupted,
        }

        if self.stop_requested() {
            return Flow::Interrupted;
        }
        self.set_stage(PipelineStage::Delivering);
        match self.deps.delivery.deliver_ready(self.cancel).await {
            Ok(batch) => self.summary.counts.delivered += delivered_count(&batch),
            Err(DeliveryError::DestUnavailable { .. }) => {
                self.summary.dest_warning = Some(DEST_UNAVAILABLE_HEADLINE);
            }
            Err(DeliveryError::DestNotConfigured) => {
                self.summary.dest_warning = Some(DEST_NOT_CONFIGURED_HEADLINE);
            }
            Err(err) => self.error("delivery", &err),
        }

        if self.stop_requested() {
            return Flow::Interrupted;
        }
        self.set_stage(PipelineStage::CleaningUp);
        // After the delivery: a `DELETE` slskd answers late holds back no file.
        self.deps.transfers.remove_finished_transfers().await;
        // Only abandoned staged files go: the staging delete rule (`crate::staging`) keeps every
        // file no binding names.
        self.deps.transfers.clean_abandoned_staging().await;
        Flow::Continue
    }

    async fn search_and_poll(&mut self) -> Flow {
        self.reset_retries();

        let mut searcher = Searcher::new(self.deps, self.cancel, self.run_id);
        let stages = [
            PipelineStage::SearchingUpgrades,
            PipelineStage::SearchingTracks,
            PipelineStage::SearchingAlbums,
        ];
        for stage in stages {
            if self.stop_requested() {
                return Flow::Interrupted;
            }
            self.set_stage(stage);
            let report = match stage {
                PipelineStage::SearchingUpgrades => searcher.upgrade_loop().await,
                PipelineStage::SearchingTracks => searcher.track_loop().await,
                _ => searcher.album_loop().await,
            };
            if self.absorb(report) == Flow::Interrupted {
                return Flow::Interrupted;
            }
            if self.summary.searches_skipped {
                return Flow::Continue;
            }
        }

        if self.stop_requested() {
            return Flow::Interrupted;
        }
        self.set_stage(PipelineStage::CheckingDownloads);
        match self.deps.transfers.poll_before_removing(self.cancel).await {
            Ok(poll) if poll.cancelled => return Flow::Interrupted,
            Ok(_) => {}
            Err(err) => self.error("transfer-poll", &err),
        }
        Flow::Continue
    }

    async fn sync_sources(&mut self) -> Flow {
        self.set_stage(PipelineStage::SyncingSources);
        let sources = match self.deps.sources.list_sources() {
            Ok(sources) => sources,
            Err(err) => {
                self.error("list-sources", &err);
                return Flow::Continue;
            }
        };
        let enabled: Vec<_> = sources
            .into_iter()
            .filter(|source| source.enabled)
            .collect();
        tracing::info!(
            target: LOG_TARGET,
            run_id = self.run_id,
            sources = enabled.len(),
            "source sync started"
        );
        let mut flow = Flow::Continue;
        for source in enabled {
            if self.cancel.is_cancelled() {
                flow = Flow::Interrupted;
                break;
            }
            // No `AppDb` lock is held here: `sync_source_async` reads, calls the provider, then
            // writes in its own short transactions (rule 3).
            let result = tokio::select! {
                result = self.deps.sources.sync_source_async(source.id) => result,
                () = self.cancel.cancelled() => {
                    flow = Flow::Interrupted;
                    break;
                }
            };
            match result {
                Ok(synced) => {
                    self.summary.counts.new_songs += to_u64(synced.added);
                    if synced.fetched == 0 && synced.total_memberships == 0 {
                        tracing::warn!(
                            target: LOG_TARGET,
                            run_id = self.run_id,
                            source_id = source.id.get(),
                            source = %source.name,
                            "source returned 0 songs; check its configuration"
                        );
                        self.summary.zero_song_sources.push(source.name.clone());
                    } else {
                        tracing::info!(
                            target: LOG_TARGET,
                            run_id = self.run_id,
                            source_id = source.id.get(),
                            fetched = synced.fetched,
                            added = synced.added,
                            "source synced"
                        );
                    }
                }
                Err(err) => self.error(
                    "sync-source",
                    &format!("source {} ({}): {err}", source.id.get(), source.name),
                ),
            }
        }
        self.set_stage(PipelineStage::SyncingSources);
        self.emit(SyncChange::new([SyncDomain::Sources, SyncDomain::Songs]))
            .await;
        flow
    }

    fn reset_retries(&mut self) {
        self.set_stage(PipelineStage::ResettingRetries);
        let days = self.deps.pacing.retry_cooldown_days;
        match self.deps.lifecycle.reset_retryable_tracks(days) {
            Ok(counts) => tracing::info!(
                target: LOG_TARGET,
                run_id = self.run_id,
                total = counts.total(),
                not_found = counts.not_found,
                no_match = counts.no_match,
                stalled = counts.stalled,
                cooldown_days = days,
                "retryable tracks reset"
            ),
            Err(err) => self.error("reset-retries", &err),
        }
        match self.deps.lifecycle.reset_retryable_albums(days) {
            Ok(albums) => tracing::info!(
                target: LOG_TARGET,
                run_id = self.run_id,
                albums,
                cooldown_days = days,
                "retryable albums reset"
            ),
            Err(err) => self.error("reset-retries", &err),
        }
    }

    /// Fold one search loop's report into the summary.
    fn absorb(&mut self, report: LoopReport) -> Flow {
        self.summary.counts.downloads_queued += report.queued;
        self.summary.counts.delivered += report.delivered;
        self.summary.searched += report.searched;
        self.summary.errors |= report.errors;
        self.summary.searches_skipped |= report.searches_skipped;
        self.summary.song_failures += report.song_failures;
        if report.interrupted {
            Flow::Interrupted
        } else {
            Flow::Continue
        }
    }

    async fn finish(mut self, flow: Flow) -> Result<PipelineRunOutcome, PipelineError> {
        self.sweep_owned_searches().await;
        let (status, headline, level) = match flow {
            Flow::Interrupted => (
                PipelineRunStatus::Interrupted,
                INTERRUPTED_HEADLINE.to_string(),
                HeadlineLevel::Warning,
            ),
            Flow::Continue => {
                let (headline, level) = headline(&self.summary);
                (PipelineRunStatus::Completed, headline, level)
            }
        };
        let finished = self.deps.clock.now_utc();
        let outcome = PipelineRunOutcome {
            run_id: self.run_id,
            trigger: self.trigger,
            status,
            counts: self.summary.counts,
            headline,
            level,
            duration: (finished - self.started).to_std().unwrap_or(Duration::ZERO),
        };
        let recorded = self.deps.lifecycle.finish_pipeline_run(&outcome, finished);
        if let Err(err) = &recorded {
            self.error("finish-run", err);
        }
        logging::run_counts(self.run_id, outcome.counts);
        logging::run_finished(self.run_id, outcome.status, outcome.level);
        tracing::info!(
            target: LOG_TARGET,
            run_id = self.run_id,
            headline = %outcome.headline,
            "pipeline run headline"
        );
        if let Err(err) = self.deps.status.set_current_run(None) {
            tracing::warn!(
                target: LOG_TARGET,
                run_id = self.run_id,
                cause = %err,
                "clearing the current run failed"
            );
        }
        self.emit(SyncChange::new([SyncDomain::Activity, SyncDomain::Songs]))
            .await;
        recorded?;
        Ok(outcome)
    }

    async fn sweep_owned_searches(&self) {
        match self.deps.slskd.cleanup_owned_searches().await {
            Ok(deleted) => tracing::info!(
                target: LOG_TARGET,
                run_id = self.run_id,
                deleted,
                "owned searches cleaned up"
            ),
            Err(err) => tracing::warn!(
                target: LOG_TARGET,
                run_id = self.run_id,
                cause = %err,
                "owned search cleanup failed"
            ),
        }
    }

    fn stop_requested(&self) -> bool {
        self.cancel.is_cancelled()
    }

    fn error(&mut self, context: &'static str, cause: &dyn fmt::Display) {
        self.summary.errors = true;
        logging::run_error(self.run_id, context, cause);
    }

    fn set_stage(&self, stage: PipelineStage) {
        let current = EngineRunStatus::new(stage.display_text())
            .with_run(self.run_id, self.started_text.clone())
            .with_counts(self.summary.counts);
        show_run(self.deps, self.run_id, current);
    }

    async fn emit(&self, change: SyncChange) {
        if let Err(err) = self.deps.events.sync_changed(change).await {
            tracing::warn!(
                target: LOG_TARGET,
                run_id = self.run_id,
                cause = %err,
                "sync event not delivered"
            );
        }
    }
}

pub(super) async fn wait_for_login(
    deps: &PipelineDeps,
    cancel: &CancelToken,
    run_id: i64,
) -> Login {
    let pacing = deps.pacing;
    let checks = LoginChecks {
        required: pacing.login_checks_required,
        gap: pacing.login_check_gap,
    };
    let mut waited = false;
    let login = {
        let logged_in = slskd::wait_for_login(&*deps.slskd, &*deps.clock, checks, |cause| {
            if !waited {
                waited = true;
                tracing::info!(
                    target: LOG_TARGET,
                    run_id,
                    cause = %cause,
                    "run waits for slskd to log in before searching"
                );
                if let Some(mut waiting) = shown_run(deps) {
                    waiting.stage = PipelineStage::WaitingForLogin.display_text().to_string();
                    show_run(deps, run_id, waiting);
                }
            }
        });
        tokio::select! {
            biased;
            () = cancel.cancelled() => Login::Interrupted,
            () = logged_in => Login::LoggedIn,
            () = deps.clock.sleep(pacing.login_wait_limit) => Login::LimitReached,
        }
    };
    match login {
        Login::LoggedIn if waited => {
            tracing::info!(target: LOG_TARGET, run_id, "slskd logged in, run searches");
        }
        Login::LimitReached => tracing::warn!(
            target: LOG_TARGET,
            run_id,
            limit_secs = pacing.login_wait_limit.as_secs(),
            "slskd did not log in within the login wait limit, run skips its searches"
        ),
        _ => {}
    }
    login
}

pub(super) fn shown_run(deps: &PipelineDeps) -> Option<EngineRunStatus> {
    deps.status.snapshot().ok()?.current_run().cloned()
}

pub(super) fn show_run(deps: &PipelineDeps, run_id: i64, run: EngineRunStatus) {
    if let Err(err) = deps.status.set_current_run(Some(run)) {
        tracing::warn!(
            target: LOG_TARGET,
            run_id,
            cause = %err,
            "updating the current run stage failed"
        );
    }
}

const INTERRUPTED_HEADLINE: &str = "Run interrupted before it finished";
const SEARCHES_SKIPPED_HEADLINE: &str = "slskd not logged in to Soulseek, searches skipped";
const DEST_UNAVAILABLE_HEADLINE: &str =
    "Dest root unavailable, delivery skipped and files kept in staging";
const DEST_NOT_CONFIGURED_HEADLINE: &str =
    "No dest root set, delivery skipped and files kept in staging";

/// The run's headline and level, in the legacy setup's order of precedence
/// (`automator/main.py` `run_pipeline`). The legacy setup's `success` level is `info` here.
pub(super) fn headline(summary: &RunSummary) -> (String, HeadlineLevel) {
    if summary.errors {
        return (
            "Pipeline error, check logs for details".to_string(),
            HeadlineLevel::Error,
        );
    }
    let failures = summary.song_failures;
    let failed = || format!("{failures} song{} failed, check logs", plural(failures));
    match (outcome_headline(summary), failures) {
        (Some(outcome), 0) => outcome,
        (Some((outcome, _)), _) => (format!("{outcome}. {}", failed()), HeadlineLevel::Warning),
        (None, 0) => (
            "All clear, no new songs or downloads".to_string(),
            HeadlineLevel::Info,
        ),
        (None, _) => (failed(), HeadlineLevel::Warning),
    }
}

fn outcome_headline(summary: &RunSummary) -> Option<(String, HeadlineLevel)> {
    let queued = summary.counts.downloads_queued;
    let new_songs = summary.counts.new_songs;
    if summary.searches_skipped {
        return Some((
            SEARCHES_SKIPPED_HEADLINE.to_string(),
            HeadlineLevel::Warning,
        ));
    }
    if let Some(warning) = summary.dest_warning {
        return Some((warning.to_string(), HeadlineLevel::Warning));
    }
    if !summary.zero_song_sources.is_empty() {
        let names = summary
            .zero_song_sources
            .iter()
            .take(3)
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join(", ");
        return Some((
            format!("{names} returned 0 songs, check configuration"),
            HeadlineLevel::Warning,
        ));
    }
    if summary.searched > 0 && queued == 0 {
        return Some((
            format!(
                "Searched {} song{}, none found on Soulseek",
                summary.searched,
                plural(summary.searched)
            ),
            HeadlineLevel::Warning,
        ));
    }
    if queued > 0 {
        return Some((
            format!("Queued {queued} new download{}", plural(queued)),
            HeadlineLevel::Info,
        ));
    }
    if new_songs > 0 {
        return Some((
            format!("Parsed {new_songs} new song{}", plural(new_songs)),
            HeadlineLevel::Info,
        ));
    }
    None
}

fn plural(count: u64) -> &'static str {
    if count == 1 {
        ""
    } else {
        "s"
    }
}

/// Memberships that received a file this batch: placed, adopted, fanned out, or upgraded.
pub(super) fn delivered_count(batch: &DeliveryBatchOutcome) -> u64 {
    let delivered = batch
        .items
        .iter()
        .filter(|item| {
            matches!(
                item.outcome,
                DeliveryOutcome::Placed { .. }
                    | DeliveryOutcome::Adopted { .. }
                    | DeliveryOutcome::FannedOut { .. }
                    | DeliveryOutcome::Upgraded { .. }
                    | DeliveryOutcome::UpgradedBesideOld { .. }
            )
        })
        .count();
    to_u64(delivered)
}

pub(super) fn to_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

/// RFC 3339 UTC text of a clock reading, as `songs` stores timestamps.
pub(super) fn clock_text(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Secs, true)
}
