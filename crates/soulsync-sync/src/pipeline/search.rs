//! The three paced search loops of a run, ported from `automator/main.py`
//! (`run_retry_searches` part 2, `run_download_loop`, `run_album_download_loop`).
//!
//! Every search goes through the shared `SearchGate`, which owns rows 1, 2 and 7 to 10 of the
//! pacing contract. These loops add only rows 3 to 6 and 11 to 13 (the delays after a miss or an
//! album, the query count, the circuit breaker, the queue cap, and the album limits), each from
//! [`super::PipelinePacingConfig`]. Song state changes go through `SongLifecycle` in short calls;
//! no `AppDb` lock is held across a search, a browse or an enqueue (rule 3).

use std::collections::VecDeque;
use std::fmt;
use std::num::NonZeroU64;
use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::cancel::CancelToken;
use crate::logging;
use crate::search_strategy::{
    build_query_rounds, run_album_search, select_best, AlbumSearchOptions, SearchStrategyError,
    SelectedCandidate, LOSSLESS_EXTENSIONS, MAX_SIZE_BYTES, MIN_SIZE_BYTES,
};
use crate::slskd::{
    enqueue_track_file, EnqueueFileRequest, PeerUsername, SearchOptions, SlskdError,
};
use crate::songs::{
    NewAlbumFile, PreSearchSnapshot, QueueTrackSelection, SongError, SongId, SongRecord,
};

use super::run::{
    clock_text, delivered_count, show_run, shown_run, to_u64, wait_for_login, Flow, Login,
};
use super::{poll_and_deliver_step, PipelineDeps, PipelineError};

const LOG_TARGET: &str = "soulsync_sync::pipeline";

/// What one search loop did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct LoopReport {
    /// Tracks or albums enqueued (upgrades are not counted as downloads).
    pub queued: u64,
    /// Memberships delivered during periodic mid-run polls inside the search loop.
    pub delivered: u64,
    /// Tracks or albums not found, deferred at the queue cap, or queued.
    pub searched: u64,
    pub errors: bool,
    pub song_failures: u64,
    /// `true` when the run's `CancelToken` stopped the loop.
    pub interrupted: bool,
    pub searches_skipped: bool,
}

/// How the query rounds for one track ended.
enum RoundsOutcome {
    Found(SelectedCandidate),
    NotFound { any_responses: bool },
    Interrupted,
    Failed(SlskdError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailureKind {
    Song,
    LoginLost,
    Interrupted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AfterFailure {
    Count,
    Retry,
    Stop,
}

/// How one slskd call raced against the run's `CancelToken`.
enum Call<T> {
    Done(Result<T, SlskdError>),
    Interrupted,
}

pub(super) struct Searcher<'a> {
    deps: &'a PipelineDeps,
    cancel: &'a CancelToken,
    run_id: i64,
    last_poll_at: DateTime<Utc>,
}

impl<'a> Searcher<'a> {
    pub(super) fn new(deps: &'a PipelineDeps, cancel: &'a CancelToken, run_id: i64) -> Self {
        Self {
            deps,
            cancel,
            run_id,
            last_poll_at: deps.clock.now_utc(),
        }
    }

    /// MP3 to FLAC upgrade search (`run_retry_searches` part 2). It stops at the queue cap and
    /// leaves the song's status alone unless it queues an upgrade.
    pub(super) async fn upgrade_loop(&mut self) -> LoopReport {
        const CONTEXT: &str = "upgrade-search";
        let mut report = LoopReport::default();
        let songs = match self
            .deps
            .lifecycle
            .store()
            .get_upgradeable_mp3s(self.deps.pacing.upgrade_check_cooldown_days)
        {
            Ok(songs) => songs,
            Err(err) => {
                self.error(&mut report, CONTEXT, &err);
                return report;
            }
        };
        if songs.is_empty() {
            tracing::info!(target: LOG_TARGET, run_id = self.run_id, "no MP3 to check for an upgrade");
            return report;
        }
        let Some(mut slots) = self.queue_slots(&mut report, CONTEXT).await else {
            return report;
        };
        if slots == 0 {
            tracing::info!(
                target: LOG_TARGET,
                run_id = self.run_id,
                "upgrade search skipped: queue cap reached"
            );
            return report;
        }

        let mut breaker = Breaker::new(self.deps.pacing.circuit_breaker_consecutive_errors);
        let mut songs = VecDeque::from(songs);
        let mut retry_next = false;
        while let Some(song) = songs.pop_front() {
            let retried = std::mem::take(&mut retry_next);
            if self.cancel.is_cancelled() {
                report.interrupted = true;
                break;
            }
            if self.maybe_poll_and_deliver(&mut report).await == Flow::Interrupted {
                break;
            }
            if slots == 0 {
                tracing::info!(
                    target: LOG_TARGET,
                    run_id = self.run_id,
                    "upgrade search stopped: queue cap reached"
                );
                break;
            }
            match self.still_upgradeable(&song) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(err) => {
                    self.error(&mut report, CONTEXT, &err);
                    break;
                }
            }
            let failure = match self.search_rounds(&song, is_lossless).await {
                RoundsOutcome::Interrupted => {
                    report.interrupted = true;
                    break;
                }
                RoundsOutcome::Failed(err) => err,
                RoundsOutcome::NotFound { .. } => {
                    breaker.success();
                    let now = clock_text(self.deps.clock.now_utc());
                    if let Err(err) = self
                        .deps
                        .lifecycle
                        .store()
                        .mark_upgrade_checked(&song.source_id, Some(&now))
                    {
                        self.error(&mut report, CONTEXT, &err);
                        break;
                    }
                    continue;
                }
                RoundsOutcome::Found(best) => {
                    breaker.success();
                    match self.enqueue_file(&best).await {
                        Call::Interrupted => {
                            report.interrupted = true;
                            break;
                        }
                        Call::Done(Err(err)) => err,
                        Call::Done(Ok(queued)) => {
                            if let Err(err) =
                                self.deps.lifecycle.queue_upgrade(&song.source_id, &queued)
                            {
                                self.error(&mut report, CONTEXT, &err);
                                break;
                            }
                            tracing::info!(
                                target: LOG_TARGET,
                                run_id = self.run_id,
                                song_id = %song.source_id,
                                peer = %best.username,
                                format = %best.format,
                                "upgrade queued"
                            );
                            slots -= 1;
                            continue;
                        }
                    }
                }
            };
            let kind = self.classify_failure(&mut report, retried).await;
            match self.after_failure(&mut report, kind, &song, &failure).await {
                AfterFailure::Count => {}
                AfterFailure::Retry => {
                    songs.push_front(song);
                    retry_next = true;
                    continue;
                }
                AfterFailure::Stop => break,
            }
            self.slskd_error(&mut report, CONTEXT, &song, &failure);
            if breaker.failure() {
                self.breaker_tripped(&mut report, CONTEXT);
                break;
            }
        }
        report
    }

    /// Pending track search (`run_download_loop`). After the queue cap it keeps searching and
    /// puts matched songs back to `new`.
    pub(super) async fn track_loop(&mut self) -> LoopReport {
        const CONTEXT: &str = "track-search";
        let mut report = LoopReport::default();
        let songs = match self.deps.lifecycle.store().get_pending_tracks() {
            Ok(songs) => songs,
            Err(err) => {
                self.error(&mut report, CONTEXT, &err);
                return report;
            }
        };
        if songs.is_empty() {
            tracing::info!(target: LOG_TARGET, run_id = self.run_id, "no pending track to search");
            return report;
        }
        let Some(mut slots) = self.queue_slots(&mut report, CONTEXT).await else {
            return report;
        };

        let mut breaker = Breaker::new(self.deps.pacing.circuit_breaker_consecutive_errors);
        let mut cap_deferred = 0u64;
        let mut songs = VecDeque::from(songs);
        let mut retry_next = false;
        while let Some(song) = songs.pop_front() {
            let retried = std::mem::take(&mut retry_next);
            if self.cancel.is_cancelled() {
                report.interrupted = true;
                break;
            }
            if self.maybe_poll_and_deliver(&mut report).await == Flow::Interrupted {
                break;
            }
            let Some(snapshot) = self.begin_search(&song) else {
                continue;
            };
            let failure = match self.search_rounds(&song, |_| true).await {
                RoundsOutcome::Interrupted => {
                    self.restore(&mut report, CONTEXT, &song.source_id, &snapshot);
                    report.interrupted = true;
                    break;
                }
                RoundsOutcome::Failed(err) => err,
                RoundsOutcome::NotFound { any_responses } => {
                    breaker.success();
                    report.searched += 1;
                    let marked = if any_responses {
                        self.deps.lifecycle.mark_no_match(&song.source_id)
                    } else {
                        self.deps.lifecycle.mark_not_found(&song.source_id)
                    };
                    if let Err(err) = marked {
                        self.error(&mut report, CONTEXT, &err);
                        break;
                    }
                    continue;
                }
                RoundsOutcome::Found(best) => {
                    breaker.success();
                    if slots == 0 {
                        report.searched += 1;
                        cap_deferred += 1;
                        if let Err(err) = self.deps.lifecycle.defer_search_to_new(&song.source_id) {
                            self.error(&mut report, CONTEXT, &err);
                            break;
                        }
                        continue;
                    }
                    match self.enqueue_file(&best).await {
                        Call::Interrupted => {
                            self.restore(&mut report, CONTEXT, &song.source_id, &snapshot);
                            report.interrupted = true;
                            break;
                        }
                        Call::Done(Err(err)) => err,
                        Call::Done(Ok(queued)) => {
                            if let Err(err) = self
                                .deps
                                .lifecycle
                                .mark_queued_from_search(&song.source_id, &queued)
                            {
                                self.error(&mut report, CONTEXT, &err);
                                break;
                            }
                            tracing::info!(
                                target: LOG_TARGET,
                                run_id = self.run_id,
                                song_id = %song.source_id,
                                peer = %best.username,
                                format = %best.format,
                                "track queued"
                            );
                            report.searched += 1;
                            report.queued += 1;
                            slots -= 1;
                            continue;
                        }
                    }
                }
            };
            let kind = self.classify_failure(&mut report, retried).await;
            let failed = SongFailure {
                context: CONTEXT,
                song: &song,
                snapshot: &snapshot,
                err: &failure,
                kind,
            };
            match self.song_failure(&mut report, &mut breaker, failed).await {
                AfterFailure::Count => {}
                AfterFailure::Retry => {
                    songs.push_front(song);
                    retry_next = true;
                }
                AfterFailure::Stop => break,
            }
        }
        if cap_deferred > 0 {
            tracing::info!(
                target: LOG_TARGET,
                run_id = self.run_id,
                cap_deferred,
                "matched tracks put back to new: queue cap reached"
            );
        }
        report
    }

    /// Pending album search (`run_album_download_loop`): `not_found` after the attempt limit,
    /// failed peers excluded, and a transfer poll after every tenth album unless that album
    /// found nothing.
    pub(super) async fn album_loop(&mut self) -> LoopReport {
        const CONTEXT: &str = "album-search";
        let mut report = LoopReport::default();
        let albums = match self.deps.lifecycle.store().get_pending_albums() {
            Ok(albums) => albums,
            Err(err) => {
                self.error(&mut report, CONTEXT, &err);
                return report;
            }
        };
        if albums.is_empty() {
            tracing::info!(target: LOG_TARGET, run_id = self.run_id, "no pending album to search");
            return report;
        }

        let pacing = self.deps.pacing;
        let mut breaker = Breaker::new(pacing.circuit_breaker_consecutive_errors);
        let mut queue: VecDeque<_> = albums.iter().enumerate().collect();
        let mut retry_next = false;
        while let Some((index, album)) = queue.pop_front() {
            let retried = std::mem::take(&mut retry_next);
            if self.cancel.is_cancelled() {
                report.interrupted = true;
                break;
            }
            if self.maybe_poll_and_deliver(&mut report).await == Flow::Interrupted {
                break;
            }
            let (artist, name) = split_album_artist_title(&album.artist, &album.title);
            let Some(snapshot) = self.begin_search(album) else {
                continue;
            };
            let excluded_peers = match self
                .deps
                .lifecycle
                .store()
                .get_failed_peers(&album.source_id)
            {
                Ok(peers) => peers,
                Err(err) => {
                    self.restore(&mut report, CONTEXT, &album.source_id, &snapshot);
                    self.error(&mut report, CONTEXT, &err);
                    break;
                }
            };
            let options = AlbumSearchOptions {
                excluded_peers,
                expected_tracks: expected_tracks(album.tracklist_json.as_deref()),
            };
            let searched = tokio::select! {
                result = run_album_search(
                    &self.deps.search_gate,
                    self.deps.slskd.as_ref(),
                    &artist,
                    &name,
                    &options,
                ) => result,
                () = self.cancel.cancelled() => {
                    self.restore(&mut report, CONTEXT, &album.source_id, &snapshot);
                    report.interrupted = true;
                    break;
                }
            };
            let failure = match searched {
                Ok(None) => {
                    breaker.success();
                    report.searched += 1;
                    let attempts = snapshot.search_attempts + 1;
                    let marked = if attempts >= i64::from(pacing.album_max_attempts) {
                        tracing::warn!(
                            target: LOG_TARGET,
                            run_id = self.run_id,
                            song_id = %album.source_id,
                            attempts,
                            "album not found after the attempt limit"
                        );
                        self.deps.lifecycle.mark_not_found(&album.source_id)
                    } else {
                        tracing::info!(
                            target: LOG_TARGET,
                            run_id = self.run_id,
                            song_id = %album.source_id,
                            attempts,
                            limit = pacing.album_max_attempts,
                            "album not found, below the attempt limit"
                        );
                        self.deps.lifecycle.defer_search_to_new(&album.source_id)
                    };
                    if let Err(err) = marked {
                        self.error(&mut report, CONTEXT, &err);
                        break;
                    }
                    if self.pause(pacing.album_not_found_delay).await {
                        report.interrupted = true;
                        break;
                    }
                    // The legacy setup's `continue`: no mid-loop poll after an album that found
                    // nothing.
                    continue;
                }
                Ok(Some(folder)) => {
                    let files: Vec<NewAlbumFile> = folder
                        .files
                        .iter()
                        .filter_map(|file| {
                            NonZeroU64::new(file.size).map(|size| NewAlbumFile {
                                filename: file.filename.clone(),
                                size,
                                extension: file.extension.clone(),
                            })
                        })
                        .collect();
                    match self.enqueue_folder(&folder.username, &files).await {
                        Call::Interrupted => {
                            self.restore(&mut report, CONTEXT, &album.source_id, &snapshot);
                            report.interrupted = true;
                            break;
                        }
                        Call::Done(Ok(())) => {
                            breaker.success();
                            match self.deps.lifecycle.mark_downloading_album_from_search(
                                &album.source_id,
                                &folder.username,
                                &files,
                            ) {
                                Ok(inserted) => {
                                    tracing::info!(
                                        target: LOG_TARGET,
                                        run_id = self.run_id,
                                        song_id = %album.source_id,
                                        peer = %folder.username,
                                        files = inserted,
                                        "album queued"
                                    );
                                    report.searched += 1;
                                    report.queued += 1;
                                    None
                                }
                                Err(err) => {
                                    self.error(&mut report, CONTEXT, &err);
                                    break;
                                }
                            }
                        }
                        Call::Done(Err(err))
                            if err.is_unavailable() || matches!(err, SlskdError::Cancelled) =>
                        {
                            Some((err, self.classify_failure(&mut report, retried).await))
                        }
                        Call::Done(Err(err)) => {
                            match self.classify_failure(&mut report, retried).await {
                                FailureKind::Song => {
                                    // The legacy setup resets the album for a later attempt
                                    // when the enqueue fails while slskd is up
                                    // (`enqueue_album_folder` False).
                                    tracing::warn!(
                                        target: LOG_TARGET,
                                        run_id = self.run_id,
                                        song_id = %album.source_id,
                                        peer = %folder.username,
                                        cause = %err,
                                        "album enqueue failed; album goes back to new"
                                    );
                                    report.song_failures += 1;
                                    if let Err(err) =
                                        self.deps.lifecycle.defer_search_to_new(&album.source_id)
                                    {
                                        self.error(&mut report, CONTEXT, &err);
                                        break;
                                    }
                                    None
                                }
                                kind => Some((err, kind)),
                            }
                        }
                    }
                }
                Err(SearchStrategyError::Slskd(err)) => {
                    Some((err, self.classify_failure(&mut report, retried).await))
                }
            };
            if let Some((err, kind)) = failure {
                let failed = SongFailure {
                    context: CONTEXT,
                    song: album,
                    snapshot: &snapshot,
                    err: &err,
                    kind,
                };
                match self.song_failure(&mut report, &mut breaker, failed).await {
                    AfterFailure::Count => {}
                    AfterFailure::Retry => {
                        queue.push_front((index, album));
                        retry_next = true;
                        continue;
                    }
                    AfterFailure::Stop => break,
                }
            }

            if self.cancel.is_cancelled() {
                report.interrupted = true;
                break;
            }
            if pacing.album_mid_loop_poll_every > 0
                && (index + 1) % pacing.album_mid_loop_poll_every == 0
            {
                // The removes wait for the run's delivery, as in the run's own poll stage.
                self.last_poll_at = self.deps.clock.now_utc();
                match self.deps.transfers.poll_before_removing(self.cancel).await {
                    Ok(poll) => tracing::info!(
                        target: LOG_TARGET,
                        run_id = self.run_id,
                        after_albums = index + 1,
                        albums_downloaded = poll.albums_downloaded,
                        "mid-loop transfer poll finished"
                    ),
                    Err(err) => tracing::warn!(
                        target: LOG_TARGET,
                        run_id = self.run_id,
                        cause = %err,
                        "mid-loop transfer poll failed; album search goes on"
                    ),
                }
            }
            if self.pause(pacing.album_enqueued_delay).await {
                report.interrupted = true;
                break;
            }
        }
        report
    }

    /// Periodically poll transfers and deliver ready files during long search loops once
    /// `mid_run_poll_interval` has elapsed and at least one download is queued or active.
    async fn maybe_poll_and_deliver(&mut self, report: &mut LoopReport) -> Flow {
        let interval = self.deps.pacing.mid_run_poll_interval;
        if interval.is_zero() {
            return Flow::Continue;
        }
        let now = self.deps.clock.now_utc();
        let elapsed = (now - self.last_poll_at).to_std().unwrap_or(Duration::ZERO);
        if elapsed < interval {
            return Flow::Continue;
        }
        let active = match self.deps.lifecycle.store().count_active_queue() {
            Ok(active) => active,
            Err(err) => {
                self.error(report, "transfer-poll", &err);
                self.last_poll_at = now;
                return Flow::Continue;
            }
        };
        self.last_poll_at = now;
        if active == 0 {
            return Flow::Continue;
        }
        let outcome = match poll_and_deliver_step(self.deps, self.cancel, false).await {
            Ok(outcome) => outcome,
            Err(PipelineError::Transfer(err)) => {
                self.error(report, "transfer-poll", &err);
                return Flow::Continue;
            }
            Err(PipelineError::Delivery(err)) => {
                self.error(report, "delivery", &err);
                return Flow::Continue;
            }
            Err(err) => {
                self.error(report, "transfer-poll", &err);
                return Flow::Continue;
            }
        };
        if outcome.poll.cancelled || self.cancel.is_cancelled() {
            report.interrupted = true;
            return Flow::Interrupted;
        }
        tracing::info!(
            target: LOG_TARGET,
            run_id = self.run_id,
            tracks_downloaded = outcome.poll.tracks_downloaded,
            upgrades_downloaded = outcome.poll.upgrades_downloaded,
            albums_downloaded = outcome.poll.albums_downloaded,
            "mid-run transfer poll finished"
        );
        if let Some(batch) = outcome.delivery {
            report.delivered += delivered_count(&batch);
        }
        if outcome.dest_unavailable {
            tracing::warn!(
                target: LOG_TARGET,
                run_id = self.run_id,
                "mid-run delivery skipped; dest root unavailable"
            );
        }
        Flow::Continue
    }

    async fn song_failure(
        &self,
        report: &mut LoopReport,
        breaker: &mut Breaker,
        failed: SongFailure<'_>,
    ) -> AfterFailure {
        self.restore(
            report,
            failed.context,
            &failed.song.source_id,
            failed.snapshot,
        );
        let after = self
            .after_failure(report, failed.kind, failed.song, failed.err)
            .await;
        if after == AfterFailure::Count {
            self.slskd_error(report, failed.context, failed.song, failed.err);
        }
        if after == AfterFailure::Count && breaker.failure() {
            self.breaker_tripped(report, failed.context);
            return AfterFailure::Stop;
        }
        after
    }

    async fn classify_failure(&self, report: &mut LoopReport, retried: bool) -> FailureKind {
        if retried {
            return FailureKind::Song;
        }
        let checked = tokio::select! {
            biased;
            () = self.cancel.cancelled() => {
                report.interrupted = true;
                return FailureKind::Interrupted;
            }
            result = self.deps.slskd.ensure_ready() => result,
        };
        if checked.is_ok() {
            FailureKind::Song
        } else {
            FailureKind::LoginLost
        }
    }

    async fn after_failure(
        &self,
        report: &mut LoopReport,
        kind: FailureKind,
        song: &SongRecord,
        err: &SlskdError,
    ) -> AfterFailure {
        match kind {
            FailureKind::Song => return AfterFailure::Count,
            FailureKind::Interrupted => return AfterFailure::Stop,
            FailureKind::LoginLost => {}
        }
        tracing::info!(
            target: LOG_TARGET,
            run_id = self.run_id,
            song_id = %song.source_id,
            cause = %err,
            "slskd lost its login during a song's search or enqueue; run waits for the login and does not count the failure"
        );
        let shown = shown_run(self.deps);
        match wait_for_login(self.deps, self.cancel, self.run_id).await {
            Login::LoggedIn => {
                if let Some(shown) = shown {
                    show_run(self.deps, self.run_id, shown);
                }
                AfterFailure::Retry
            }
            Login::LimitReached => {
                report.searches_skipped = true;
                AfterFailure::Stop
            }
            Login::Interrupted => {
                report.interrupted = true;
                AfterFailure::Stop
            }
        }
    }

    /// Run the query rounds for one song until `accept` takes a match. Waits
    /// `no_match_delay` after every query that found no accepted match.
    async fn search_rounds(
        &self,
        song: &SongRecord,
        accept: impl Fn(&SelectedCandidate) -> bool,
    ) -> RoundsOutcome {
        let pacing = self.deps.pacing;
        let options = SearchOptions {
            timeout: pacing.track_search_timeout,
            ..SearchOptions::track_search()
        };
        let mut any_responses = false;
        let mut sent = 0usize;
        for round in build_query_rounds(&song.artist, &song.title) {
            for query in &round.queries {
                if sent >= pacing.max_queries_per_track {
                    return RoundsOutcome::NotFound { any_responses };
                }
                if self.cancel.is_cancelled() {
                    return RoundsOutcome::Interrupted;
                }
                sent += 1;
                let responses = tokio::select! {
                    result = self.deps.search_gate.search(
                        self.deps.slskd.as_ref(),
                        query,
                        options,
                    ) => result,
                    () = self.cancel.cancelled() => return RoundsOutcome::Interrupted,
                };
                let responses = match responses {
                    Ok(responses) => responses,
                    Err(err) => return RoundsOutcome::Failed(err),
                };
                any_responses |= !responses.is_empty();
                if let Some(best) = select_best(
                    &responses,
                    &song.artist,
                    &round.match_title,
                    MIN_SIZE_BYTES,
                    MAX_SIZE_BYTES,
                ) {
                    if accept(&best) {
                        return RoundsOutcome::Found(best);
                    }
                }
                if self.pause(pacing.no_match_delay).await {
                    return RoundsOutcome::Interrupted;
                }
            }
        }
        RoundsOutcome::NotFound { any_responses }
    }

    /// Free queue slots under the cap, from slskd's count of active transfers, counted once per
    /// loop as the legacy setup does. `None` when the count failed (logged) or the run stopped.
    async fn queue_slots(&self, report: &mut LoopReport, context: &'static str) -> Option<u64> {
        let counted = tokio::select! {
            result = self.deps.slskd.count_active_downloads() => result,
            () = self.cancel.cancelled() => {
                report.interrupted = true;
                return None;
            }
        };
        match counted {
            Ok(active) => {
                let slots = to_u64(self.deps.pacing.queue_cap.saturating_sub(active));
                tracing::info!(
                    target: LOG_TARGET,
                    run_id = self.run_id,
                    context = %context,
                    active,
                    slots,
                    "queue cap slots counted"
                );
                Some(slots)
            }
            Err(err) => {
                self.error(
                    report,
                    context,
                    &format!("counting active transfers: {err}"),
                );
                None
            }
        }
    }

    /// Enqueue `best` and return what the song records: the selection with the size of the
    /// transfer it waits on (`crate::slskd::enqueue_track_file`).
    async fn enqueue_file(&self, best: &SelectedCandidate) -> Call<QueueTrackSelection> {
        let Some(size) = NonZeroU64::new(best.size) else {
            return Call::Done(Err(SlskdError::InvalidRequest(
                "selected file has no size".to_string(),
            )));
        };
        let enqueue = enqueue_track_file(
            self.deps.slskd.as_ref(),
            &best.username,
            &best.filename,
            size,
        );
        tokio::select! {
            result = enqueue => {
                Call::Done(result.map(|size| selection(best, size)))
            }
            () = self.cancel.cancelled() => Call::Interrupted,
        }
    }

    async fn enqueue_folder(&self, username: &PeerUsername, files: &[NewAlbumFile]) -> Call<()> {
        if files.is_empty() {
            return Call::Done(Err(SlskdError::InvalidRequest(
                "album folder has no audio file with a size".to_string(),
            )));
        }
        let requests: Vec<EnqueueFileRequest> = files
            .iter()
            .map(|file| EnqueueFileRequest {
                filename: file.filename.clone(),
                size: file.size,
            })
            .collect();
        tokio::select! {
            result = self.deps.slskd.enqueue(username, &requests) => {
                Call::Done(result.map(|_| ()))
            }
            () = self.cancel.cancelled() => Call::Interrupted,
        }
    }

    /// `New -> Searching`. A song another caller moved since the loop read it is skipped.
    fn begin_search(&self, song: &SongRecord) -> Option<PreSearchSnapshot> {
        match self.deps.lifecycle.begin_search(&song.source_id) {
            Ok(snapshot) => Some(snapshot),
            Err(err) => {
                tracing::warn!(
                    target: LOG_TARGET,
                    run_id = self.run_id,
                    song_id = %song.source_id,
                    cause = %err,
                    "song skipped: its search could not start"
                );
                None
            }
        }
    }

    fn still_upgradeable(&self, song: &SongRecord) -> Result<bool, SongError> {
        let upgradeable = self
            .deps
            .lifecycle
            .store()
            .get_upgradeable_mp3s(self.deps.pacing.upgrade_check_cooldown_days)?
            .iter()
            .any(|candidate| candidate.source_id == song.source_id);
        if !upgradeable {
            tracing::warn!(
                target: LOG_TARGET,
                run_id = self.run_id,
                song_id = %song.source_id,
                "song skipped: it is no longer an upgrade candidate"
            );
        }
        Ok(upgradeable)
    }

    /// `Searching -> New` with the attempt count and last search date from before the search.
    fn restore(
        &self,
        report: &mut LoopReport,
        context: &'static str,
        song_id: &SongId,
        snapshot: &PreSearchSnapshot,
    ) {
        if let Err(err) = self.deps.lifecycle.restore_after_outage(song_id, snapshot) {
            self.error(report, context, &RestoreFailed { song_id, err });
        }
    }

    /// Sleep `delay` on the run's clock. Returns `true` when the run's `CancelToken` fired.
    async fn pause(&self, delay: Duration) -> bool {
        if delay.is_zero() {
            return self.cancel.is_cancelled();
        }
        tokio::select! {
            () = self.deps.clock.sleep(delay) => false,
            () = self.cancel.cancelled() => true,
        }
    }

    fn slskd_error(
        &self,
        report: &mut LoopReport,
        context: &'static str,
        song: &SongRecord,
        err: &SlskdError,
    ) {
        report.song_failures += 1;
        logging::run_error(
            self.run_id,
            context,
            &format!("song {}: {err}", song.source_id.as_str()),
        );
    }

    fn breaker_tripped(&self, report: &mut LoopReport, context: &'static str) {
        self.error(
            report,
            context,
            &format!(
                "loop stopped after {} consecutive slskd errors",
                self.deps.pacing.circuit_breaker_consecutive_errors
            ),
        );
    }

    fn error(&self, report: &mut LoopReport, context: &'static str, cause: &dyn fmt::Display) {
        report.errors = true;
        logging::run_error(self.run_id, context, cause);
    }
}

struct SongFailure<'a> {
    context: &'static str,
    song: &'a SongRecord,
    snapshot: &'a PreSearchSnapshot,
    err: &'a SlskdError,
    kind: FailureKind,
}

struct RestoreFailed<'a> {
    song_id: &'a SongId,
    err: SongError,
}

impl fmt::Display for RestoreFailed<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "restoring song {} after its search failed: {}",
            self.song_id.as_str(),
            self.err
        )
    }
}

/// Consecutive slskd errors of one loop (pacing row 11).
struct Breaker {
    limit: u32,
    consecutive: u32,
}

impl Breaker {
    fn new(limit: u32) -> Self {
        Self {
            limit,
            consecutive: 0,
        }
    }

    fn success(&mut self) {
        self.consecutive = 0;
    }

    /// Count one error. Returns `true` when the loop must stop.
    fn failure(&mut self) -> bool {
        self.consecutive += 1;
        self.consecutive >= self.limit
    }
}

fn is_lossless(candidate: &SelectedCandidate) -> bool {
    let extension = format!(".{}", candidate.format.to_ascii_lowercase());
    LOSSLESS_EXTENSIONS.contains(&extension.as_str())
}

fn selection(best: &SelectedCandidate, size: NonZeroU64) -> QueueTrackSelection {
    QueueTrackSelection {
        username: best.username.clone(),
        filename: best.filename.clone(),
        size,
        format: Some(best.format.clone()),
        bitrate: best.bitrate,
    }
}

/// `automator/main.py` `_split_album_artist_title`: drop a repeated `"Artist - "` prefix from the
/// title, or split `"Artist - Album"` when the artist is empty.
fn split_album_artist_title(artist: &str, title: &str) -> (String, String) {
    let artist = artist.trim();
    let title = title.trim();
    if !artist.is_empty() {
        let prefix = format!("{artist} - ");
        if let Some(head) = title.get(..prefix.len()) {
            if head.to_lowercase() == prefix.to_lowercase() {
                return (artist.to_string(), title[prefix.len()..].trim().to_string());
            }
        }
        return (artist.to_string(), title.to_string());
    }
    match title.split_once(" - ") {
        Some((left, right)) => (left.trim().to_string(), right.trim().to_string()),
        None => (String::new(), title.to_string()),
    }
}

/// `automator/main.py` `_parse_expected_tracks`: the length of a non-empty stored tracklist.
fn expected_tracks(tracklist_json: Option<&str>) -> Option<usize> {
    let raw = tracklist_json?;
    let entries: Vec<serde::de::IgnoredAny> = serde_json::from_str(raw).ok()?;
    (!entries.is_empty()).then_some(entries.len())
}
