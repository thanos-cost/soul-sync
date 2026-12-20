//! One transfer poll cycle, ported from `automator/poller.py::run_poll_cycle` and the helpers it
//! calls. Every slskd rule follows the behaviour of slskd 0.26.2.

use std::collections::{HashMap, HashSet};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};

use crate::cancel::CancelToken;
use crate::events::{DownloadsProgressSnapshot, SyncChange, SyncDomain};
use crate::pacing;
use crate::search_strategy::{get_basename, SelectedCandidate};
use crate::slskd::{
    enqueue_track_file, in_progress_download, is_terminal_state, DownloadTransfer,
    EnqueueFileRequest, PeerUsername, RemotePath, SlskdError, TransferId, UnavailableReason,
};
use crate::songs::{
    AlbumFileId, AlbumFileRecord, AlbumFileRetry, AlbumFileStatus, QueueTrackSelection, SearchMode,
    SongError, SongId, SongRecord, SongStatus, SongStore, SourceHold, StagedBinding,
    StagedBindingRecord, StagedBindingWrite, StallProgressUpdate,
};
use crate::staging::{
    BoundFiles, DeleteOutcome, FinishedTransfer, Located, StagedDelete, StagedFile, StagingIndex,
};

use super::alternatives::{is_lossless_format, search_alternative, AlternativeSearch};
use super::state::{classify, TransferEnd, TransferState, TransferVerdict, VerdictInput};
use super::view::downloads_view;
use super::{PollCycleOutcome, TransferError, TransfersDeps};

type TransferKey = (PeerUsername, RemotePath);

/// What the service remembers between cycles. Losing it (an app restart) costs at most one extra
/// cycle: a confirmation is asked again and a cancelled row is removed as untracked.
#[derive(Debug, Default)]
pub(super) struct PollMemory {
    /// Observations waiting for the next cycle to confirm them.
    pending_confirmations: HashSet<Confirmation>,
    /// Transfers SoulSync cancelled. slskd usually lists an active download as
    /// `"Completed, Cancelled"` after the first `DELETE ...?remove=true`, so the next cycle
    /// sends a second one.
    own_cancels: HashMap<TransferId, PeerUsername>,
    /// Finished rows whose outcome is recorded, waiting for [`send_finished_removes`]. A
    /// `DELETE` can wait for slskd's HTTP timeout, so it never runs before the delivery of the
    /// files the same cycle finished.
    finished_removes: HashMap<TransferId, PeerUsername>,
    /// A remove failed and `engine.log` has said so; the next success clears it.
    remove_outage_logged: bool,
    /// Transfers whose finished file the last cycle could not prove, already logged.
    unprovable_logged: HashSet<TransferKey>,
    /// Songs whose queue time the last cycle could not parse, already logged.
    unparsed_queue_logged: HashSet<SongId>,
}

impl PollMemory {
    pub(super) fn record_own_cancel(&mut self, id: TransferId, username: PeerUsername) {
        self.own_cancels.insert(id, username);
    }
}

/// An observation that acts only when the next cycle sees it again.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Confirmation {
    /// `"Completed, Errored"` or `"Completed, TimedOut"` with `attempts < 3`: maybe slskd's
    /// retry flash (decision matrix, "confirm on next poll").
    RetryFlash(TransferId),
    /// An `"Application shut down"` row still listed while logged in: maybe slskd's first-login
    /// re-enqueue has not reached it yet ("What happens at the first login after startup").
    RestartOrphan(TransferId),
    /// A track song whose transfer slskd does not list: maybe its enqueue raced this cycle's
    /// snapshot.
    Missing(SongId, TransferKey),
}

/// Run one cycle. The slskd calls come first, before any `AppDb` access
/// (`CODING_STANDARDS.md` rule 3).
pub(super) async fn run_cycle(
    deps: &TransfersDeps,
    memory: &Mutex<PollMemory>,
    cancel: &CancelToken,
) -> Result<PollCycleOutcome, TransferError> {
    if cancel.is_cancelled() {
        return Ok(PollCycleOutcome {
            cancelled: true,
            ..PollCycleOutcome::default()
        });
    }
    // The architect's map: "Check `Slskd::server_state` each tick and advance stall counters
    // only when logged in." An unreachable slskd counts as logged out.
    let logged_in = match deps.slskd.server_state().await {
        Ok(state) => state.is_connected && state.is_logged_in,
        Err(err) => {
            tracing::debug!(cause = %err, "slskd server state unavailable");
            false
        }
    };
    // One `GET /api/v0/transfers/downloads?includeRemoved=false` per cycle: a local SQLite query
    // in slskd with no Soulseek traffic.
    let snapshot = deps.slskd.get_downloads(false).await?;

    let (previous_pending, own_cancels, unprovable_logged, unparsed_queue_logged) = {
        let guard = memory.lock().unwrap_or_else(PoisonError::into_inner);
        (
            guard.pending_confirmations.clone(),
            guard.own_cancels.clone(),
            guard.unprovable_logged.clone(),
            guard.unparsed_queue_logged.clone(),
        )
    };
    // Which staged files are already some transfer's. Without them no file is provably any
    // transfer's, so nothing completes this cycle.
    let bound = match deps.lifecycle.store().staged_bindings() {
        Ok(bindings) => Some(BoundFiles::new(bindings)),
        Err(err) => {
            tracing::error!(cause = %err, "transfer poll could not read the staged bindings, no download completes this cycle");
            None
        }
    };
    let mut cycle = Cycle {
        deps,
        cancel,
        logged_in,
        now: deps.clock.now_utc(),
        index: index_snapshot(&snapshot),
        own_cancels,
        previous_pending,
        seen: HashSet::new(),
        claimed: HashSet::new(),
        removed: HashSet::new(),
        finished_removes: HashMap::new(),
        new_cancels: Vec::new(),
        bound,
        unprovable_logged,
        unprovable_now: HashSet::new(),
        unparsed_queue_logged,
        unparsed_queue_now: HashSet::new(),
        outcome: PollCycleOutcome {
            stall_counters_advanced: logged_in,
            ..PollCycleOutcome::default()
        },
        songs_changed: false,
    };

    cycle.poll_tracks().await;
    cycle.poll_albums().await;
    cycle.recover_missing_local_paths();
    cycle.remove_finished_transfers(&snapshot).await;

    let cancelled = cancel.is_cancelled();
    cycle.outcome.cancelled = cancelled;
    {
        let mut guard = memory.lock().unwrap_or_else(PoisonError::into_inner);
        if cancelled {
            guard
                .pending_confirmations
                .extend(cycle.seen.iter().cloned());
        } else {
            guard.pending_confirmations = std::mem::take(&mut cycle.seen);
        }
        guard.own_cancels = std::mem::take(&mut cycle.own_cancels);
        for (id, username) in cycle.new_cancels.drain(..) {
            guard.record_own_cancel(id, username);
        }
        guard
            .finished_removes
            .extend(cycle.finished_removes.drain());
        guard.unprovable_logged = std::mem::take(&mut cycle.unprovable_now);
        guard.unparsed_queue_logged = std::mem::take(&mut cycle.unparsed_queue_now);
    }

    let outcome = cycle.outcome;
    let songs_changed = cycle.songs_changed;
    let removed = std::mem::take(&mut cycle.removed);
    emit_events(deps, &snapshot, &removed, songs_changed).await;
    Ok(outcome)
}

/// Remove the finished rows the cycles left on slskd. Returns how many slskd removed. A failed
/// remove stays listed, so the next cycle leaves it here again. `engine.log` gets one WARN line
/// per outage, and one INFO line when removes work again.
pub(super) async fn send_finished_removes(deps: &TransfersDeps, memory: &Mutex<PollMemory>) -> u32 {
    let pending: Vec<(TransferId, PeerUsername)> = {
        let mut guard = memory.lock().unwrap_or_else(PoisonError::into_inner);
        guard.finished_removes.drain().collect()
    };
    let mut removed: u32 = 0;
    let mut failure = None;
    for (id, username) in pending {
        match deps.slskd.remove_download(&username, &id, true).await {
            Ok(()) => removed = removed.saturating_add(1),
            Err(err) => {
                failure.get_or_insert(err);
            }
        }
    }
    let mut guard = memory.lock().unwrap_or_else(PoisonError::into_inner);
    match failure {
        Some(err) if !guard.remove_outage_logged => {
            guard.remove_outage_logged = true;
            tracing::warn!(cause = %err, "slskd did not remove a finished transfer; the next poll tries again");
        }
        Some(err) => {
            tracing::debug!(cause = %err, "removing a finished transfer failed again");
        }
        None if removed > 0 && guard.remove_outage_logged => {
            guard.remove_outage_logged = false;
            tracing::info!("slskd removes finished transfers again");
        }
        None => {}
    }
    removed
}

struct Cycle<'a> {
    deps: &'a TransfersDeps,
    cancel: &'a CancelToken,
    logged_in: bool,
    now: DateTime<Utc>,
    index: HashMap<TransferKey, DownloadTransfer>,
    own_cancels: HashMap<TransferId, PeerUsername>,
    previous_pending: HashSet<Confirmation>,
    seen: HashSet<Confirmation>,
    /// Rows an active song or album file is still waiting on; cleanup leaves them listed.
    claimed: HashSet<TransferId>,
    /// Rows this cycle removed from slskd, or left for [`send_finished_removes`].
    removed: HashSet<TransferId>,
    /// Finished rows to remove once the cycle's completions are delivered.
    finished_removes: HashMap<TransferId, PeerUsername>,
    /// Active rows this cycle cancelled, which need a second remove next cycle.
    new_cancels: Vec<(TransferId, PeerUsername)>,
    /// Staged files bound to a transfer, `None` when they could not be read.
    bound: Option<BoundFiles>,
    /// Transfers whose unprovable file the previous cycle logged.
    unprovable_logged: HashSet<TransferKey>,
    /// Transfers whose finished file this cycle could not prove.
    unprovable_now: HashSet<TransferKey>,
    /// Songs whose queue time the previous cycle could not parse and logged.
    unparsed_queue_logged: HashSet<SongId>,
    /// Songs whose queue time this cycle could not parse.
    unparsed_queue_now: HashSet<SongId>,
    outcome: PollCycleOutcome,
    songs_changed: bool,
}

enum AlbumFileRetried {
    Enqueued,
    Refused,
    LeftDue,
    AlbumChanged,
}

fn is_peer_refusal(err: &SlskdError) -> bool {
    matches!(
        err,
        SlskdError::Unavailable {
            reason: UnavailableReason::HttpStatus(_),
            ..
        } | SlskdError::Rejected { .. }
    )
}

/// What one track song needs this cycle.
enum TrackAction {
    Nothing,
    /// The transfer's finished file, of the recorded size, is in the staging folder.
    Complete(StagedFile, NonZeroU64, Option<TransferId>),
    /// Record byte progress and active time.
    Progress {
        bytes: u64,
    },
    /// slskd ended the transfer, or it stalled, or it vanished: cancel it, record the peer, and
    /// look for another.
    Fail {
        reason: String,
    },
    /// An `"Application shut down"` row slskd will never retry: enqueue the same file again.
    Reenqueue(Box<DownloadTransfer>),
}

/// What one album file needs this cycle.
enum AlbumFileAction {
    Waiting,
    Downloaded(StagedFile, NonZeroU64, Option<TransferId>),
    Failed(String),
    Reenqueue(Box<DownloadTransfer>),
}

impl Cycle<'_> {
    // ---------------------------------------------------------------------------------------
    // Tracks and upgrades
    // ---------------------------------------------------------------------------------------

    async fn poll_tracks(&mut self) {
        let songs = match self.deps.lifecycle.store().get_active_download_songs() {
            Ok(songs) => songs,
            Err(err) => {
                tracing::error!(cause = %err, "transfer poll could not read active songs");
                return;
            }
        };
        for song in songs {
            if self.cancel.is_cancelled() {
                return;
            }
            if song.search_mode != SearchMode::Track {
                continue;
            }
            if !matches!(song.status, SongStatus::Queued | SongStatus::UpgradeQueued) {
                continue;
            }
            let (Some(username), Some(filename)) =
                (song.slsk_username.clone(), song.selected_filename.clone())
            else {
                continue;
            };
            let key = (username.clone(), filename.clone());
            let hold = self.deps.lifecycle.store().source_hold(&song.source_id);
            let polled = match hold.map_err(TransferError::from) {
                Ok(SourceHold::Active) => self.poll_track(&song, username, filename).await,
                Ok(SourceHold::Disabled) => {
                    self.keep_rows_listed([key]);
                    Ok(())
                }
                Ok(SourceHold::Deleted) => self.poll_track_without_source(&song, key).await,
                Err(err) => Err(err),
            };
            if let Err(err) = polled {
                tracing::error!(
                    song_id = %song.source_id,
                    cause = %err,
                    "transfer poll failed for a song"
                );
            }
        }
    }

    async fn poll_track(
        &mut self,
        song: &SongRecord,
        username: PeerUsername,
        filename: RemotePath,
    ) -> Result<(), TransferError> {
        let key = (username.clone(), filename.clone());
        let action = match self.index.get(&key).cloned() {
            None => self.track_without_row(song, &key)?,
            Some(row) => self.track_with_row(song, &row)?,
        };
        match action {
            TrackAction::Nothing => {}
            TrackAction::Complete(file, size, row_id) => {
                self.complete_track(song, &key, &file, size)?;
                if let Some(id) = row_id {
                    self.remove_transfer(&username, &id);
                }
            }
            TrackAction::Progress { bytes } => {
                if self.accrue_active_time(song, bytes, pacing::TRACK_STALL_ACTIVE)? {
                    let reason = format!(
                        "no byte progress for {} s of active time",
                        pacing::TRACK_STALL_ACTIVE.as_secs()
                    );
                    self.fail_track(song, &key, &reason).await?;
                }
            }
            TrackAction::Fail { reason } => self.fail_track(song, &key, &reason).await?,
            TrackAction::Reenqueue(row) => {
                if !self.reenqueue(&row).await {
                    let reason = "slskd did not resume it after its restart".to_string();
                    self.fail_track(song, &key, &reason).await?;
                }
            }
        }
        Ok(())
    }

    /// A song whose every source is deleted gets no alternative peer and no download. A transfer
    /// slskd finished completes as usual, so its file is kept for delivery once a source holds
    /// the song again. A transfer slskd reports finished whose file is not found yet is waited
    /// for, up to the stall limit. Any other transfer is cancelled and its partial file removed.
    async fn poll_track_without_source(
        &mut self,
        song: &SongRecord,
        key: TransferKey,
    ) -> Result<(), TransferError> {
        let action = match self.index.get(&key).cloned() {
            None => self.track_without_row(song, &key)?,
            Some(row) => self.track_with_row(song, &row)?,
        };
        let finished_in_slskd = self.finished_in_slskd(&key);
        match action {
            TrackAction::Complete(file, size, row_id) => {
                self.complete_track(song, &key, &file, size)?;
                if let Some(id) = row_id {
                    self.remove_transfer(&key.0, &id);
                }
            }
            TrackAction::Progress { bytes } if finished_in_slskd => {
                if self.accrue_active_time(song, bytes, pacing::TRACK_STALL_ACTIVE)? {
                    self.release_partial_without_source(song, &[], &[key])
                        .await?;
                }
            }
            _ => {
                self.release_partial_without_source(song, &[], &[key])
                    .await?
            }
        }
        Ok(())
    }

    /// No row for the song's `(username, filename)`: the file may already be in staging (it
    /// finished across a restart, `recover_queued_with_files`), or the transfer is gone. Only a
    /// file of the size recorded at enqueue can be the song's; a song with no recorded size
    /// takes no file, and the stall limit runs.
    fn track_without_row(
        &mut self,
        song: &SongRecord,
        key: &TransferKey,
    ) -> Result<TrackAction, TransferError> {
        if let Some(size) = song.selected_size.and_then(NonZeroU64::new) {
            if let Some(file) = self.locate(
                &song.source_id,
                key,
                size,
                None,
                false,
                song.date_queued.as_deref(),
            )? {
                return Ok(TrackAction::Complete(file, size, None));
            }
        }
        if !self.logged_in {
            return Ok(TrackAction::Nothing);
        }
        if self.confirm(Confirmation::Missing(song.source_id.clone(), key.clone())) {
            Ok(TrackAction::Fail {
                reason: "slskd no longer lists the transfer".to_string(),
            })
        } else {
            Ok(TrackAction::Nothing)
        }
    }

    fn track_with_row(
        &mut self,
        song: &SongRecord,
        row: &DownloadTransfer,
    ) -> Result<TrackAction, TransferError> {
        let state = TransferState::parse(&row.state);
        let key = (row.username.clone(), row.filename.clone());
        // The size recorded at enqueue; a song from before the column existed has the row's.
        let size = song
            .selected_size
            .and_then(NonZeroU64::new)
            .or_else(|| NonZeroU64::new(row.size));
        let mut located = None;
        if state == TransferState::Completed(TransferEnd::Succeeded) && row.exception.is_none() {
            if let Some(size) = size {
                located = self.locate(
                    &song.source_id,
                    &key,
                    size,
                    Some(row),
                    false,
                    song.date_queued.as_deref(),
                )?;
            }
        }
        let verdict = self.verdict(row, &state, song.stall_check_bytes, located.is_some());
        self.claimed.insert(row.id.clone());
        Ok(match verdict {
            TransferVerdict::SucceededWithFile => match (located, size) {
                (Some(file), Some(size)) => TrackAction::Complete(file, size, Some(row.id.clone())),
                _ => TrackAction::Nothing,
            },
            TransferVerdict::SucceededMoveFailed => {
                let found = match size {
                    Some(size) => self
                        .locate(
                            &song.source_id,
                            &key,
                            size,
                            Some(row),
                            true,
                            song.date_queued.as_deref(),
                        )?
                        .map(|file| (file, size)),
                    None => None,
                };
                match found {
                    Some((file, size)) => TrackAction::Complete(file, size, Some(row.id.clone())),
                    // Do not wait forever: the stall counter runs while the file is missing.
                    None => TrackAction::Progress {
                        bytes: row.bytes_transferred,
                    },
                }
            }
            // "Do not mark a download missing or failed on the first poll after Completed,
            // Succeeded": wait, with the stall counter running so a file that never appears
            // still ends in an alternative peer.
            TransferVerdict::SucceededAwaitingFile
            | TransferVerdict::Progressing
            | TransferVerdict::NoProgress => TrackAction::Progress {
                bytes: row.bytes_transferred,
            },
            TransferVerdict::UnknownState(raw) => {
                tracing::warn!(
                    song_id = %song.source_id,
                    state = %raw,
                    "slskd reported a transfer state SoulSync does not know"
                );
                TrackAction::Progress {
                    bytes: row.bytes_transferred,
                }
            }
            // SoulSync cancelled this transfer in an earlier cycle and the song still points at
            // it, so the alternative-peer search did not finish: run it again.
            TransferVerdict::CancelledBySoulSync if self.logged_in => TrackAction::Fail {
                reason: "SoulSync cancelled the transfer".to_string(),
            },
            TransferVerdict::CancelledBySoulSync => TrackAction::Nothing,
            // Wait for slskd's own re-enqueue at its first login.
            TransferVerdict::RestartArtifact => TrackAction::Nothing,
            TransferVerdict::TerminalFailure(_) if self.logged_in => TrackAction::Fail {
                reason: ended_as(row),
            },
            TransferVerdict::TerminalFailure(_) => TrackAction::Nothing,
            TransferVerdict::PossibleRetryFlash(_) => {
                if self.logged_in && self.confirm(Confirmation::RetryFlash(row.id.clone())) {
                    TrackAction::Fail {
                        reason: ended_as(row),
                    }
                } else {
                    TrackAction::Nothing
                }
            }
            TransferVerdict::RestartOrphan => {
                if self.confirm(Confirmation::RestartOrphan(row.id.clone())) {
                    TrackAction::Reenqueue(Box::new(row.clone()))
                } else {
                    TrackAction::Nothing
                }
            }
        })
    }

    /// Record the track's download complete and bind `file` to its transfer `key` of `size`,
    /// in one transaction.
    fn complete_track(
        &mut self,
        song: &SongRecord,
        key: &TransferKey,
        file: &StagedFile,
        size: NonZeroU64,
    ) -> Result<(), TransferError> {
        let binding = binding(key, file, size);
        let path = binding.local_path.clone();
        let replaces = self.replaced_binding(file, key);
        let write = StagedBindingWrite {
            binding: &binding,
            replaces: replaces.as_ref(),
        };
        let lifecycle = &self.deps.lifecycle;
        if song.status == SongStatus::UpgradeQueued {
            lifecycle.mark_upgraded_bound(&song.source_id, write)?;
            self.outcome.upgrades_downloaded += 1;
            tracing::info!(song_id = %song.source_id, local_path = %path, "upgrade download complete");
        } else {
            lifecycle.mark_downloaded_bound(&song.source_id, write)?;
            self.outcome.tracks_downloaded += 1;
            tracing::info!(song_id = %song.source_id, local_path = %path, "download complete");
        }
        let now = self.deps.clock.now_utc();
        if let Some(bound) = self.bound.as_mut() {
            bound.bind(&binding, now);
        }
        self.songs_changed = true;
        Ok(())
    }

    /// Locate the finished file of the transfer `key`, of the recorded `size`, queued at
    /// `queued_at` (`date_queued`), through `StagingIndex::locate_finished` (or
    /// `locate_after_move_error` when slskd reported a move error). A file the staging folder
    /// cannot prove is this transfer's is logged once and not taken.
    fn locate(
        &mut self,
        song_id: &SongId,
        key: &TransferKey,
        size: NonZeroU64,
        row: Option<&DownloadTransfer>,
        after_move_error: bool,
        queued_at: Option<&str>,
    ) -> Result<Option<StagedFile>, TransferError> {
        let queued_at = self.queue_time(song_id, queued_at);
        let located = {
            let Some(bound) = self.bound.as_ref() else {
                return Ok(None);
            };
            let transfer = FinishedTransfer {
                username: &key.0,
                filename: &key.1,
                size,
                row,
                queued_at,
            };
            let staging = &self.deps.staging;
            if after_move_error {
                staging.locate_after_move_error(&transfer, self.index.values(), bound)?
            } else {
                staging.locate_finished(&transfer, self.index.values(), bound)?
            }
        };
        match located {
            Located::Found(file) => Ok(Some(file)),
            Located::NotFound => Ok(None),
            Located::Unprovable => {
                if !self.unprovable_logged.contains(key) {
                    tracing::warn!(
                        song_id = %song_id,
                        peer = %key.0,
                        "cannot tell which finished file is this transfer's, none is taken and the stall limit decides"
                    );
                }
                self.unprovable_now.insert(key.clone());
                Ok(None)
            }
        }
    }

    /// The song's queue time (`date_queued`), on the engine's clock. A value that does not parse
    /// rules no file out by age, and `engine.log` says so once while it lasts.
    fn queue_time(&mut self, song_id: &SongId, raw: Option<&str>) -> Option<DateTime<Utc>> {
        let raw = raw?;
        match DateTime::parse_from_rfc3339(raw) {
            Ok(at) => Some(at.with_timezone(&Utc)),
            Err(err) => {
                if !self.unparsed_queue_logged.contains(song_id) {
                    tracing::warn!(
                        song_id = %song_id,
                        date_queued = %raw,
                        cause = %err,
                        "queue time does not parse, no staged file is ruled out by its age"
                    );
                }
                self.unparsed_queue_now.insert(song_id.clone());
                None
            }
        }
    }

    /// Cancel the transfer, record the peer as failed, and queue an alternative peer up to
    /// [`pacing::MAX_ALTERNATIVE_SOURCES`] (`automator/poller.py:600-616`). A failed upgrade is
    /// restored so the delivered MP3 stays the delivered file.
    async fn fail_track(
        &mut self,
        song: &SongRecord,
        key: &TransferKey,
        reason: &str,
    ) -> Result<(), TransferError> {
        tracing::warn!(
            song_id = %song.source_id,
            status = %song.status,
            peer = %key.0,
            reason = %reason,
            "download failed or stalled"
        );
        if let Some(row) = self.index.get(key).cloned() {
            if !self.cancel_transfer(&row).await {
                // The old transfer may still be running; try again next cycle rather than
                // download the song twice.
                return Ok(());
            }
        }
        let deps = self.deps;
        let lifecycle = &deps.lifecycle;
        lifecycle.store().add_failed_peer(&song.source_id, &key.0)?;
        let is_upgrade = song.status == SongStatus::UpgradeQueued;

        if song.alt_source_count >= i64::from(pacing::MAX_ALTERNATIVE_SOURCES) {
            if is_upgrade {
                self.restore_upgrade(song)?;
            } else {
                lifecycle.mark_stalled_waiting(&song.source_id)?;
                self.outcome.stalled += 1;
                tracing::warn!(
                    song_id = %song.source_id,
                    "alternative peer cap reached, waiting for the retry cooldown"
                );
            }
            self.songs_changed = true;
            return Ok(());
        }

        let mut excluded = lifecycle.store().get_failed_peers(&song.source_id)?;
        excluded.insert(key.0.clone());
        let require_lossless = is_upgrade
            || song
                .selected_format
                .as_deref()
                .is_some_and(is_lossless_format);
        let search = search_alternative(
            deps,
            self.cancel,
            &song.artist,
            &song.title,
            &excluded,
            require_lossless,
        )
        .await;
        match search {
            AlternativeSearch::Found(found) => self.queue_alternative(song, found).await?,
            AlternativeSearch::NotFound => {
                if is_upgrade {
                    self.restore_upgrade(song)?;
                } else {
                    lifecycle.mark_stalled(&song.source_id)?;
                    self.outcome.stalled += 1;
                    tracing::warn!(song_id = %song.source_id, "no alternative peer found");
                }
                self.songs_changed = true;
            }
            AlternativeSearch::Interrupted => {
                tracing::info!(song_id = %song.source_id, "alternative peer search interrupted");
            }
            AlternativeSearch::Failed(err) => {
                tracing::warn!(
                    song_id = %song.source_id,
                    cause = %err,
                    "alternative peer search failed, retrying next cycle"
                );
            }
        }
        Ok(())
    }

    async fn queue_alternative(
        &mut self,
        song: &SongRecord,
        found: SelectedCandidate,
    ) -> Result<(), TransferError> {
        let Some(size) = NonZeroU64::new(found.size) else {
            return Ok(());
        };
        let queued = match enqueue_track_file(
            self.deps.slskd.as_ref(),
            &found.username,
            &found.filename,
            size,
        )
        .await
        {
            Ok(queued) => queued,
            Err(err) => {
                tracing::warn!(
                    song_id = %song.source_id,
                    cause = %err,
                    "enqueue of an alternative peer failed, retrying next cycle"
                );
                return Ok(());
            }
        };
        self.deps.lifecycle.queue_alternative_peer(
            &song.source_id,
            &QueueTrackSelection {
                username: found.username.clone(),
                filename: found.filename,
                size: queued,
                format: Some(found.format),
                bitrate: found.bitrate,
            },
        )?;
        self.outcome.alternatives_queued += 1;
        self.songs_changed = true;
        tracing::info!(
            song_id = %song.source_id,
            peer = %found.username,
            alternative = song.alt_source_count + 1,
            "alternative peer queued"
        );
        Ok(())
    }

    /// `automator/poller.py::_restore_failed_upgrade_status`: back to `delivered` when the MP3 was
    /// delivered, to `downloaded` when the staged MP3 is still there, else `stalled` or
    /// `stalled_waiting`. No file is touched.
    fn restore_upgrade(&mut self, song: &SongRecord) -> Result<(), TransferError> {
        let target = if song.date_delivered.is_some() {
            SongStatus::Delivered
        } else if song
            .local_path
            .as_deref()
            .is_some_and(|path| Path::new(path).is_file())
        {
            SongStatus::Downloaded
        } else if song.alt_source_count >= i64::from(pacing::MAX_ALTERNATIVE_SOURCES) {
            SongStatus::StalledWaiting
        } else {
            SongStatus::Stalled
        };
        self.deps
            .lifecycle
            .restore_failed_upgrade(&song.source_id, target)?;
        self.outcome.upgrades_restored += 1;
        if matches!(target, SongStatus::Stalled | SongStatus::StalledWaiting) {
            self.outcome.stalled += 1;
        }
        self.songs_changed = true;
        tracing::warn!(song_id = %song.source_id, restored = %target, "upgrade failed, kept the MP3");
        Ok(())
    }

    // ---------------------------------------------------------------------------------------
    // Albums
    // ---------------------------------------------------------------------------------------

    async fn poll_albums(&mut self) {
        let albums = match self.deps.lifecycle.store().get_downloading_albums() {
            Ok(albums) => albums,
            Err(err) => {
                tracing::error!(cause = %err, "transfer poll could not read downloading albums");
                return;
            }
        };
        for album in albums {
            if self.cancel.is_cancelled() {
                return;
            }
            if let Err(err) = self.poll_album(&album).await {
                tracing::error!(
                    song_id = %album.source_id,
                    cause = %err,
                    "transfer poll failed for an album"
                );
            }
        }
    }

    /// `automator/poller.py::poll_album_downloads` and `check_stalled_albums` for one album.
    async fn poll_album(&mut self, album: &SongRecord) -> Result<(), TransferError> {
        let files = self.album_files(album)?;
        match self.deps.lifecycle.store().source_hold(&album.source_id)? {
            SourceHold::Active => {}
            SourceHold::Disabled => {
                self.keep_rows_listed(
                    files
                        .iter()
                        .map(|file| (file.slsk_username.clone(), file.filename.clone())),
                );
                return Ok(());
            }
            SourceHold::Deleted => return self.poll_album_without_source(album, &files).await,
        }
        if files.is_empty() {
            return Ok(());
        }
        let mut statuses: Vec<AlbumFileStatus> = Vec::with_capacity(files.len());
        let mut local_paths: Vec<Option<String>> = Vec::with_capacity(files.len());
        let mut queued_bytes = 0u64;
        let mut rows_changed = false;
        let mut needs_retry_scheduled_line: Vec<AlbumFileId> = Vec::new();
        let mut due: Vec<&AlbumFileRecord> = Vec::new();
        for file in &files {
            let mut status = file.status;
            let mut local_path = file.local_path.clone();
            if status == AlbumFileStatus::Queued {
                let key = (file.slsk_username.clone(), file.filename.clone());
                if let Some(row) = self.index.get(&key) {
                    queued_bytes = queued_bytes.saturating_add(row.bytes_transferred);
                }
                match self.album_file_action(file, &key)? {
                    AlbumFileAction::Waiting => {}
                    AlbumFileAction::Downloaded(staged, size, row_id) => {
                        let path = self.complete_album_file(file, &key, &staged, size)?;
                        status = AlbumFileStatus::Downloaded;
                        local_path = Some(path);
                        if let Some(id) = row_id {
                            self.remove_transfer(&file.slsk_username, &id);
                        }
                    }
                    AlbumFileAction::Failed(reason) => {
                        self.deps.lifecycle.mark_album_file_failed(file.id)?;
                        status = AlbumFileStatus::Failed;
                        rows_changed = true;
                        needs_retry_scheduled_line.push(file.id);
                        tracing::warn!(
                            song_id = %album.source_id,
                            peer = %file.slsk_username,
                            file = %get_basename(file.filename.as_str()),
                            reason = %reason,
                            "album file failed"
                        );
                    }
                    AlbumFileAction::Reenqueue(row) => {
                        if !self.reenqueue(&row).await {
                            self.deps.lifecycle.mark_album_file_failed(file.id)?;
                            status = AlbumFileStatus::Failed;
                            rows_changed = true;
                            needs_retry_scheduled_line.push(file.id);
                        }
                    }
                }
            } else if self.logged_in
                && matches!(
                    file.retry(),
                    Some(AlbumFileRetry::Scheduled { not_before, .. }) if not_before <= self.now
                )
            {
                due.push(file);
            }
            statuses.push(status);
            local_paths.push(local_path);
        }

        if statuses
            .iter()
            .all(|status| *status == AlbumFileStatus::Downloaded)
        {
            return self.complete_album(album, &local_paths);
        }
        let used_up = |rows: &[AlbumFileRecord]| {
            rows.iter()
                .any(|file| file.retry() == Some(AlbumFileRetry::UsedUp))
        };
        let mut reread = if rows_changed {
            Some(self.album_files(album)?)
        } else {
            None
        };
        if !due.is_empty() && !used_up(reread.as_deref().unwrap_or(&files)) {
            for file in due {
                match self.retry_album_file(album, file).await? {
                    AlbumFileRetried::Enqueued => {}
                    AlbumFileRetried::Refused => {
                        needs_retry_scheduled_line.push(file.id);
                        let rows = self.album_files(album)?;
                        if used_up(&rows) {
                            rows_changed = true;
                            break;
                        }
                    }
                    AlbumFileRetried::LeftDue => continue,
                    AlbumFileRetried::AlbumChanged => return Ok(()),
                }
                rows_changed = true;
            }
            if rows_changed {
                reread = Some(self.album_files(album)?);
            }
        }
        let files_now = reread.as_deref().unwrap_or(&files);
        if self.logged_in && used_up(files_now) {
            let reason = format!(
                "an album file failed after {} retries",
                pacing::ALBUM_FILE_RETRIES
            );
            return self.reset_album(album, &files, &reason).await;
        }
        for file in files_now
            .iter()
            .filter(|file| needs_retry_scheduled_line.contains(&file.id))
        {
            if let Some(AlbumFileRetry::Scheduled { number, not_before }) = file.retry() {
                tracing::info!(
                    song_id = %album.source_id,
                    peer = %file.slsk_username,
                    file = %get_basename(file.filename.as_str()),
                    retry = number,
                    of = pacing::ALBUM_FILE_RETRIES,
                    not_before = %not_before.to_rfc3339_opts(SecondsFormat::Secs, true),
                    "album file retry scheduled"
                );
            }
        }
        if self.accrue_active_time(album, queued_bytes, pacing::ALBUM_STALL_ACTIVE)? {
            let reason = format!(
                "no byte progress for {} s of active time",
                pacing::ALBUM_STALL_ACTIVE.as_secs()
            );
            return self.reset_album(album, &files, &reason).await;
        }
        Ok(())
    }

    /// An album whose every source is deleted gets no alternative peer and no download. Files
    /// slskd finished are recorded as usual, and once every file is recorded the album completes
    /// and waits in staging for a source. A file slskd reports finished whose file is not found
    /// yet is waited for, up to the stall limit. With no finished file, the album is released
    /// like a track. With some finished files, its unfinished transfers are cancelled and their
    /// partial files removed, while the album stays `downloading` with every `album_files` row:
    /// the finished files stay referenced, and the album completes only once every file is
    /// downloaded, so it is never delivered with a file missing.
    fn album_files(&self, album: &SongRecord) -> Result<Vec<AlbumFileRecord>, TransferError> {
        Ok(self
            .deps
            .lifecycle
            .store()
            .get_album_files(&album.source_id)?)
    }

    async fn poll_album_without_source(
        &mut self,
        album: &SongRecord,
        files: &[AlbumFileRecord],
    ) -> Result<(), TransferError> {
        let mut local_paths: Vec<Option<String>> = Vec::with_capacity(files.len());
        let mut finished = 0usize;
        let mut unfinished: Vec<TransferKey> = Vec::new();
        let mut awaiting: Vec<TransferKey> = Vec::new();
        let mut awaiting_bytes = 0u64;
        for file in files {
            let key = (file.slsk_username.clone(), file.filename.clone());
            let mut local_path = file.local_path.clone();
            match file.status {
                AlbumFileStatus::Downloaded => finished += 1,
                AlbumFileStatus::Failed => unfinished.push(key),
                AlbumFileStatus::Queued => match self.album_file_action(file, &key)? {
                    AlbumFileAction::Downloaded(staged, size, row_id) => {
                        let path = self.complete_album_file(file, &key, &staged, size)?;
                        local_path = Some(path);
                        finished += 1;
                        if let Some(id) = row_id {
                            self.remove_transfer(&file.slsk_username, &id);
                        }
                    }
                    _ if self.finished_in_slskd(&key) => {
                        if let Some(row) = self.index.get(&key) {
                            awaiting_bytes = awaiting_bytes.saturating_add(row.bytes_transferred);
                        }
                        awaiting.push(key);
                    }
                    _ => unfinished.push(key),
                },
            }
            local_paths.push(local_path);
        }
        if finished == files.len() {
            return self.complete_album(album, &local_paths);
        }
        if !awaiting.is_empty() {
            if !self.accrue_active_time(album, awaiting_bytes, pacing::ALBUM_STALL_ACTIVE)? {
                return Ok(());
            }
            unfinished.append(&mut awaiting);
        }
        if finished == 0 {
            return self
                .release_partial_without_source(album, files, &unfinished)
                .await;
        }
        let Some(cancelled) = self.cancel_unfinished(&unfinished).await else {
            return Ok(());
        };
        let deleted = self.delete_partials(album, files, &unfinished)?;
        if cancelled + deleted > 0 {
            self.songs_changed = true;
            tracing::info!(
                song_id = %album.source_id,
                finished,
                stopped = unfinished.len(),
                "album download stopped, finished album files kept: every source of the album is deleted"
            );
        }
        Ok(())
    }

    /// Record an album file's download complete and bind `staged` to its transfer, in one
    /// transaction. Returns the recorded staging path.
    fn complete_album_file(
        &mut self,
        file: &AlbumFileRecord,
        key: &TransferKey,
        staged: &StagedFile,
        size: NonZeroU64,
    ) -> Result<String, TransferError> {
        let binding = binding(key, staged, size);
        let replaces = self.replaced_binding(staged, key);
        self.deps.lifecycle.mark_album_file_downloaded_bound(
            file.id,
            StagedBindingWrite {
                binding: &binding,
                replaces: replaces.as_ref(),
            },
        )?;
        let now = self.deps.clock.now_utc();
        if let Some(bound) = self.bound.as_mut() {
            bound.bind(&binding, now);
        }
        Ok(binding.local_path)
    }

    /// The stale binding of another transfer at `file`'s path, which binding `file` to the
    /// transfer `key` replaces.
    fn replaced_binding(
        &self,
        file: &StagedFile,
        key: &TransferKey,
    ) -> Option<StagedBindingRecord> {
        self.bound
            .as_ref()
            .and_then(|bound| bound.replaced_by(file.path(), &key.0, &key.1))
            .cloned()
    }

    fn album_file_action(
        &mut self,
        file: &AlbumFileRecord,
        key: &TransferKey,
    ) -> Result<AlbumFileAction, TransferError> {
        // `album_files.size` is the size recorded at enqueue.
        let Some(size) = NonZeroU64::new(file.size) else {
            return Ok(AlbumFileAction::Waiting);
        };
        let Some(row) = self.index.get(key).cloned() else {
            // Finished across a restart while slskd lost the row.
            return Ok(
                match self.locate(
                    &file.source_id,
                    key,
                    size,
                    None,
                    false,
                    Some(&file.date_queued),
                )? {
                    Some(staged) => AlbumFileAction::Downloaded(staged, size, None),
                    None => AlbumFileAction::Waiting,
                },
            );
        };
        self.claimed.insert(row.id.clone());
        let state = TransferState::parse(&row.state);
        let mut located = None;
        if state == TransferState::Completed(TransferEnd::Succeeded) && row.exception.is_none() {
            located = self.locate(
                &file.source_id,
                key,
                size,
                Some(&row),
                false,
                Some(&file.date_queued),
            )?;
        }
        let verdict = self.verdict(&row, &state, None, located.is_some());
        Ok(match verdict {
            TransferVerdict::SucceededWithFile => match located {
                Some(staged) => AlbumFileAction::Downloaded(staged, size, Some(row.id.clone())),
                None => AlbumFileAction::Waiting,
            },
            TransferVerdict::SucceededMoveFailed => {
                match self.locate(
                    &file.source_id,
                    key,
                    size,
                    Some(&row),
                    true,
                    Some(&file.date_queued),
                )? {
                    Some(staged) => AlbumFileAction::Downloaded(staged, size, Some(row.id.clone())),
                    None => AlbumFileAction::Waiting,
                }
            }
            TransferVerdict::TerminalFailure(_) if self.logged_in => {
                AlbumFileAction::Failed(ended_as(&row))
            }
            TransferVerdict::PossibleRetryFlash(_)
                if self.logged_in && self.confirm(Confirmation::RetryFlash(row.id.clone())) =>
            {
                AlbumFileAction::Failed(ended_as(&row))
            }
            TransferVerdict::RestartOrphan
                if self.confirm(Confirmation::RestartOrphan(row.id.clone())) =>
            {
                AlbumFileAction::Reenqueue(Box::new(row.clone()))
            }
            TransferVerdict::UnknownState(raw) => {
                tracing::warn!(
                    state = %raw,
                    "slskd reported a transfer state SoulSync does not know"
                );
                AlbumFileAction::Waiting
            }
            _ => AlbumFileAction::Waiting,
        })
    }

    /// Every file downloaded: the album's staging folder is the common folder of its files. It
    /// must sit strictly inside the staging folder and never be the staging folder itself
    /// (`automator/poller.py:776-797`), because delivery later deletes it.
    ///
    /// A file slskd could not move stays in `incomplete/` (`DownloadService.cs:1486-1491`,
    /// `1567-1574`), so the folder is the common folder of the files in `downloads/`, and the
    /// other files must sit in `incomplete/`. Delivery reads those from their recorded paths.
    /// When every file stayed in `incomplete/`, the folder is their common folder there.
    fn complete_album(
        &mut self,
        album: &SongRecord,
        local_paths: &[Option<String>],
    ) -> Result<(), TransferError> {
        let downloads = self.deps.staging.downloads().path();
        let incomplete = self.deps.staging.incomplete().map(|root| root.path());
        let in_root = |path: &Option<String>, root: &Path| {
            path.as_deref()
                .is_some_and(|path| Path::new(path).starts_with(root))
        };
        let (moved, stayed): (Vec<Option<String>>, Vec<Option<String>>) = local_paths
            .iter()
            .cloned()
            .partition(|path| in_root(path, downloads));
        let all_stayed_in_incomplete = stayed.is_empty()
            || incomplete.is_some_and(|root| stayed.iter().all(|path| in_root(path, root)));
        let (root, folder) = match incomplete {
            Some(root) if moved.is_empty() => (root, common_parent(&stayed)),
            _ => (downloads, common_parent(&moved)),
        };
        let safe = all_stayed_in_incomplete
            && folder
                .as_deref()
                .is_some_and(|folder| folder != root && folder.starts_with(root));
        let Some(folder) = folder.clone().filter(|_| safe) else {
            tracing::error!(
                song_id = %album.source_id,
                staging_folder = ?folder,
                cause = "the album's files are not in one folder strictly inside the staging folder",
                "refused to mark the album ready for delivery"
            );
            return Ok(());
        };
        let path = path_text(&folder);
        self.deps
            .lifecycle
            .mark_downloaded(&album.source_id, Some(&path))?;
        self.outcome.albums_downloaded += 1;
        self.songs_changed = true;
        tracing::info!(song_id = %album.source_id, staging_folder = %path, "album download complete");
        Ok(())
    }

    /// Cancel the album's unfinished transfers, record the peer, and send the album back to
    /// `new` for a search that skips that peer (`automator/state.py::reset_album_files`).
    async fn reset_album(
        &mut self,
        album: &SongRecord,
        files: &[AlbumFileRecord],
        reason: &str,
    ) -> Result<(), TransferError> {
        tracing::warn!(song_id = %album.source_id, reason = %reason, "album failed or stalled");
        for file in files {
            let key = (file.slsk_username.clone(), file.filename.clone());
            if let Some(row) = self.index.get(&key).cloned() {
                if !self.cancel_transfer(&row).await {
                    return Ok(());
                }
            }
        }
        if let Some(peer) = album.slsk_username.as_ref() {
            self.deps
                .lifecycle
                .store()
                .add_failed_peer(&album.source_id, peer)?;
        }
        self.deps
            .lifecycle
            .reset_album_for_retry(&album.source_id, true)?;
        self.songs_changed = true;
        Ok(())
    }

    // ---------------------------------------------------------------------------------------
    // Shared steps
    // ---------------------------------------------------------------------------------------

    /// A song whose every source is deleted gets no alternative peer and no download, as the
    /// pipeline searches only songs with an active source (`automator/state.py`,
    /// `ACTIVE_SOURCE_EXISTS_SQL`). `unfinished` names the transfers with no finished file
    /// found: cancel them, send the song back to `new` (an upgrade back to its MP3), and ask the
    /// staging delete rule to delete their partial files, which it does only for a transfer this
    /// poll's slskd row lists as not completed.
    async fn release_partial_without_source(
        &mut self,
        song: &SongRecord,
        files: &[AlbumFileRecord],
        unfinished: &[TransferKey],
    ) -> Result<(), TransferError> {
        if self.cancel_unfinished(unfinished).await.is_none() {
            return Ok(());
        }
        if song.status == SongStatus::UpgradeQueued {
            self.restore_upgrade(song)?;
        } else if !self
            .deps
            .lifecycle
            .release_unfinished_without_source(&song.source_id)?
        {
            return Ok(());
        }
        self.songs_changed = true;
        self.delete_partials(song, files, unfinished)?;
        tracing::info!(
            song_id = %song.source_id,
            "download stopped: every source of the song is deleted"
        );
        Ok(())
    }

    /// Cancel the listed transfers of `unfinished`. Returns how many were still running or
    /// queued, or `None` when slskd refused one, so the caller changes nothing else this cycle.
    async fn cancel_unfinished(&mut self, unfinished: &[TransferKey]) -> Option<usize> {
        let mut cancelled = 0usize;
        for key in unfinished {
            if let Some(row) = self.index.get(key).cloned() {
                self.claimed.insert(row.id.clone());
                if !self.cancel_transfer(&row).await {
                    return None;
                }
                if !is_terminal_state(&row.state) {
                    cancelled += 1;
                }
            }
        }
        Some(cancelled)
    }

    /// Ask the staging delete rule to delete the partial file slskd keeps in `incomplete/` for
    /// each transfer of `unfinished`. This poll's slskd row is the evidence: a transfer slskd no
    /// longer lists, or lists as `"Completed, Succeeded"`, keeps its file, and so does a row
    /// that is not the transfer the engine recorded for the song or for one of its album
    /// `files`. Returns how many files were deleted.
    fn delete_partials(
        &self,
        song: &SongRecord,
        files: &[AlbumFileRecord],
        unfinished: &[TransferKey],
    ) -> Result<usize, TransferError> {
        let mut rows = Vec::with_capacity(unfinished.len());
        for key in unfinished {
            match self.index.get(key) {
                Some(row) => rows.push(row),
                None => tracing::debug!(
                    song_id = %song.source_id,
                    peer = %key.0,
                    "kept an incomplete/ file: slskd lists no transfer for it"
                ),
            }
        }
        delete_partials(
            &self.deps.staging,
            self.deps.lifecycle.store(),
            song,
            &recorded_sizes(song, files),
            rows,
        )
    }

    /// A song whose sources are only disabled is left alone, and its transfers stay listed in
    /// slskd: a finished row is slskd's record that the transfer completed, and removing it
    /// would leave a complete file in `incomplete/` with no record.
    fn keep_rows_listed(&mut self, keys: impl IntoIterator<Item = TransferKey>) {
        for key in keys {
            if let Some(row) = self.index.get(&key) {
                self.claimed.insert(row.id.clone());
            }
        }
    }

    /// `true` when slskd lists the transfer of `key` as `"Completed, Succeeded"`.
    fn finished_in_slskd(&self, key: &TransferKey) -> bool {
        self.index.get(key).is_some_and(|row| {
            TransferState::parse(&row.state) == TransferState::Completed(TransferEnd::Succeeded)
        })
    }

    fn verdict(
        &self,
        row: &DownloadTransfer,
        state: &TransferState,
        previous_bytes: Option<u64>,
        file_present: bool,
    ) -> TransferVerdict {
        classify(VerdictInput {
            state,
            attempts: row.attempts,
            exception: row.exception.as_deref(),
            bytes_transferred: row.bytes_transferred,
            cancelled_by_soulsync: self.own_cancels.contains_key(&row.id),
            logged_in: self.logged_in,
            previous_bytes,
            file_present,
        })
    }

    /// `true` when the previous cycle saw the same observation; otherwise remember it.
    fn confirm(&mut self, observation: Confirmation) -> bool {
        if self.previous_pending.contains(&observation) {
            true
        } else {
            self.seen.insert(observation);
            false
        }
    }

    /// Advance the song's stall counter. Returns `true` once its active time reaches
    /// `threshold`.
    ///
    /// The counter moves only while slskd is logged in. New byte progress resets it. Otherwise
    /// it adds the time since the previous tick, clamped to `poll_interval` and never negative,
    /// so a closed app, a sleeping Mac, or an slskd outage adds at most one tick.
    fn accrue_active_time(
        &mut self,
        song: &SongRecord,
        bytes_now: u64,
        threshold: Duration,
    ) -> Result<bool, TransferError> {
        if !self.logged_in {
            return Ok(false);
        }
        let now_text = self.now.to_rfc3339();
        if song.stall_check_bytes != Some(bytes_now) {
            self.deps.lifecycle.store().record_stall_progress(
                &song.source_id,
                &StallProgressUpdate {
                    stall_check_bytes: Some(bytes_now),
                    stall_check_time: Some(now_text),
                    stall_active_secs: 0,
                },
            )?;
            return Ok(false);
        }
        let added = song
            .stall_check_time
            .as_deref()
            .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
            .map(|previous| self.now.signed_duration_since(previous.with_timezone(&Utc)))
            .and_then(|delta| delta.to_std().ok())
            .map_or(Duration::ZERO, |delta| delta.min(self.deps.poll_interval));
        let total = song
            .stall_active_secs
            .max(0)
            .saturating_add(i64::try_from(added.as_secs()).unwrap_or(i64::MAX));
        self.deps.lifecycle.store().record_stall_progress(
            &song.source_id,
            &StallProgressUpdate {
                stall_check_bytes: Some(bytes_now),
                stall_check_time: Some(now_text),
                stall_active_secs: total,
            },
        )?;
        let threshold_secs = i64::try_from(threshold.as_secs()).unwrap_or(i64::MAX);
        Ok(total >= threshold_secs)
    }

    /// Enqueue the same file again from the same peer. slskd resumes the partial file, since the
    /// `incomplete/` path depends only on the peer and the remote path ("The new transfer
    /// resumes the partial file"). Returns `false` when slskd refused it.
    async fn reenqueue(&mut self, row: &DownloadTransfer) -> bool {
        let Some(size) = NonZeroU64::new(row.size) else {
            return false;
        };
        match self.enqueue_again(&row.username, &row.filename, size).await {
            Ok(_) => {
                tracing::info!(peer = %row.username, "re-enqueued a download slskd lost at its restart");
                self.claimed.insert(row.id.clone());
                true
            }
            Err(err) => {
                tracing::warn!(
                    peer = %row.username,
                    cause = %err,
                    "could not re-enqueue a download slskd lost at its restart"
                );
                false
            }
        }
    }

    async fn enqueue_again(
        &self,
        peer: &PeerUsername,
        filename: &RemotePath,
        size: NonZeroU64,
    ) -> Result<Vec<DownloadTransfer>, SlskdError> {
        let request = [EnqueueFileRequest {
            filename: filename.clone(),
            size,
        }];
        let outcome = self.deps.slskd.enqueue(peer, &request).await?;
        Ok(outcome.enqueued)
    }

    async fn retry_album_file(
        &mut self,
        album: &SongRecord,
        file: &AlbumFileRecord,
    ) -> Result<AlbumFileRetried, TransferError> {
        let Some(size) = NonZeroU64::new(file.size) else {
            return Ok(AlbumFileRetried::LeftDue);
        };
        let file_name = get_basename(file.filename.as_str());
        let cause = match self
            .enqueue_again(&file.slsk_username, &file.filename, size)
            .await
        {
            Ok(enqueued) if enqueued.iter().any(|row| row.filename == file.filename) => {
                return self.record_album_file_retry(album, file, enqueued).await;
            }
            Ok(_) => {
                match in_progress_download(
                    self.deps.slskd.as_ref(),
                    &file.slsk_username,
                    &file.filename,
                )
                .await
                {
                    Ok(Some(_)) => {
                        return self.record_album_file_retry(album, file, Vec::new()).await;
                    }
                    Ok(None) => "slskd listed the file as failed in its enqueue answer".to_string(),
                    Err(err) => {
                        tracing::debug!(
                            song_id = %album.source_id,
                            file = %file_name,
                            cause = %err,
                            "album file retry not enqueued: slskd did not say whether the file is in progress"
                        );
                        return Ok(AlbumFileRetried::LeftDue);
                    }
                }
            }
            Err(cause) if !is_peer_refusal(&cause) => {
                tracing::debug!(
                    song_id = %album.source_id,
                    file = %file_name,
                    cause = %cause,
                    "album file retry not enqueued: the request did not reach the peer"
                );
                return Ok(AlbumFileRetried::LeftDue);
            }
            Err(cause) => cause.to_string(),
        };
        // slskd answers HTTP 500 both for a lost login and for a peer it cannot reach,
        // so one more server state read tells them apart.
        let logged_in = match self.deps.slskd.server_state().await {
            Ok(state) => state.is_connected && state.is_logged_in,
            Err(err) => {
                tracing::debug!(cause = %err, "slskd server state unavailable");
                false
            }
        };
        if !logged_in {
            tracing::debug!(
                song_id = %album.source_id,
                file = %file_name,
                cause = %cause,
                "album file retry not enqueued: slskd is not logged in"
            );
            return Ok(AlbumFileRetried::LeftDue);
        }
        let retry = match self.deps.lifecycle.refuse_album_file_retry(file.id) {
            Ok(retry) => retry,
            Err(SongError::AlbumFileNotFound(_) | SongError::WrongSongStatus { .. }) => {
                return Ok(AlbumFileRetried::AlbumChanged)
            }
            Err(err) => return Err(err.into()),
        };
        self.songs_changed = true;
        tracing::warn!(
            song_id = %album.source_id,
            peer = %file.slsk_username,
            file = %file_name,
            retry,
            of = pacing::ALBUM_FILE_RETRIES,
            cause = %cause,
            "album file retry refused"
        );
        Ok(AlbumFileRetried::Refused)
    }

    async fn record_album_file_retry(
        &mut self,
        album: &SongRecord,
        file: &AlbumFileRecord,
        enqueued: Vec<DownloadTransfer>,
    ) -> Result<AlbumFileRetried, TransferError> {
        let file_name = get_basename(file.filename.as_str());
        match self.deps.lifecycle.retry_album_file(file.id) {
            Ok(retry) => {
                self.songs_changed = true;
                let joined = enqueued.is_empty();
                for row in enqueued {
                    self.claimed.insert(row.id.clone());
                    self.index
                        .insert((row.username.clone(), row.filename.clone()), row);
                }
                tracing::info!(
                    song_id = %album.source_id,
                    peer = %file.slsk_username,
                    file = %file_name,
                    retry,
                    of = pacing::ALBUM_FILE_RETRIES,
                    joined,
                    "album file retry enqueued"
                );
                Ok(AlbumFileRetried::Enqueued)
            }
            Err(SongError::AlbumFileNotFound(_) | SongError::WrongSongStatus { .. }) => {
                for row in &enqueued {
                    self.claimed.insert(row.id.clone());
                    self.cancel_transfer(row).await;
                }
                tracing::debug!(
                    song_id = %album.source_id,
                    file = %file_name,
                    "album file retry cancelled: the album no longer downloads the file"
                );
                Ok(AlbumFileRetried::AlbumChanged)
            }
            Err(err) => Err(err.into()),
        }
    }

    /// Cancel and remove `row` on slskd. An active row is remembered so the next cycle removes
    /// its `"Completed, Cancelled"` leftover. Returns `false` when slskd refused.
    async fn cancel_transfer(&mut self, row: &DownloadTransfer) -> bool {
        if self.removed.contains(&row.id) {
            return true;
        }
        let terminal = is_terminal_state(&row.state);
        match self
            .deps
            .slskd
            .remove_download(&row.username, &row.id, true)
            .await
        {
            Ok(()) => {
                self.removed.insert(row.id.clone());
                self.outcome.transfers_removed += 1;
                if !terminal {
                    self.new_cancels
                        .push((row.id.clone(), row.username.clone()));
                }
                true
            }
            Err(err) => {
                tracing::warn!(peer = %row.username, cause = %err, "slskd refused to cancel a transfer");
                false
            }
        }
    }

    /// Leave a finished row whose outcome is recorded for [`send_finished_removes`]. The
    /// Downloads view drops it from this cycle's snapshot already.
    fn remove_transfer(&mut self, username: &PeerUsername, id: &TransferId) {
        if self.removed.insert(id.clone()) {
            self.finished_removes.insert(id.clone(), username.clone());
        }
    }

    /// Send the second remove for a row SoulSync cancelled. A failure is left for the next
    /// cycle.
    async fn remove_own_cancel(&mut self, username: &PeerUsername, id: &TransferId) {
        if self.removed.contains(id) {
            return;
        }
        match self.deps.slskd.remove_download(username, id, true).await {
            Ok(()) => {
                self.removed.insert(id.clone());
                self.outcome.transfers_removed += 1;
            }
            Err(err) => {
                tracing::debug!(peer = %username, cause = %err, "removing a cancelled transfer failed");
            }
        }
    }

    /// `automator/poller.py::recover_missing_local_paths`: a `downloaded` or `upgraded` track with
    /// no `local_path` gets the staging path of its file.
    fn recover_missing_local_paths(&mut self) {
        if self.cancel.is_cancelled() {
            return;
        }
        let store = self.deps.lifecycle.store();
        let mut songs = Vec::new();
        for status in [SongStatus::Downloaded, SongStatus::Upgraded] {
            match store.get_songs_by_status(status) {
                Ok(found) => songs.extend(found),
                Err(err) => {
                    tracing::error!(cause = %err, "local path recovery could not read songs");
                    return;
                }
            }
        }
        for song in songs {
            if song.search_mode != SearchMode::Track || song.local_path.is_some() {
                continue;
            }
            if let Err(err) = self.recover_local_path(&song) {
                tracing::error!(song_id = %song.source_id, cause = %err, "local path recovery failed");
            }
        }
    }

    fn recover_local_path(&mut self, song: &SongRecord) -> Result<(), TransferError> {
        let (Some(username), Some(filename), Some(size)) = (
            &song.slsk_username,
            &song.selected_filename,
            song.selected_size.and_then(NonZeroU64::new),
        ) else {
            return Ok(());
        };
        let key = (username.clone(), filename.clone());
        let row = self.index.get(&key).cloned();
        let Some(file) = self.locate(
            &song.source_id,
            &key,
            size,
            row.as_ref(),
            false,
            song.date_queued.as_deref(),
        )?
        else {
            return Ok(());
        };
        let path = path_text(file.path());
        self.deps
            .lifecycle
            .store()
            .set_local_path(&song.source_id, Some(&path))?;
        self.outcome.local_paths_recovered += 1;
        self.songs_changed = true;
        tracing::info!(song_id = %song.source_id, local_path = %path, "recovered a local path");
        Ok(())
    }

    /// Remove finished rows nobody waits on: the second remove of SoulSync's own cancels,
    /// succeeded rows whose outcome is recorded, and terminal rows no song tracks
    /// (`automator/poller.py::cancel_untracked_downloads`). Removal never deletes a file.
    async fn remove_finished_transfers(&mut self, snapshot: &[DownloadTransfer]) {
        if self.cancel.is_cancelled() {
            return;
        }
        let tracked: HashSet<String> = match self.deps.lifecycle.store().get_active_local_paths() {
            Ok(references) => references.remote_filenames.into_iter().collect(),
            Err(err) => {
                tracing::error!(cause = %err, "transfer cleanup could not read tracked files");
                return;
            }
        };
        let listed: HashSet<&TransferId> = snapshot.iter().map(|row| &row.id).collect();
        self.own_cancels.retain(|id, _| listed.contains(id));
        for row in snapshot {
            if self.cancel.is_cancelled() {
                return;
            }
            if row.removed || self.removed.contains(&row.id) || !is_terminal_state(&row.state) {
                continue;
            }
            let own_cancel = self.own_cancels.contains_key(&row.id);
            let succeeded = TransferState::parse(&row.state)
                == TransferState::Completed(TransferEnd::Succeeded);
            let claimed = self.claimed.contains(&row.id);
            let untracked = !tracked.contains(row.filename.as_str());
            if own_cancel {
                self.remove_own_cancel(&row.username, &row.id).await;
                if self.removed.contains(&row.id) {
                    self.own_cancels.remove(&row.id);
                }
            } else if !claimed && (succeeded || untracked) {
                self.remove_transfer(&row.username, &row.id);
            }
        }
    }
}

/// How slskd ended a transfer, for log lines.
fn ended_as(row: &DownloadTransfer) -> String {
    format!(
        "slskd ended the transfer as \"{}\" on attempt {}",
        row.state, row.attempts
    )
}

/// Index the snapshot by `(username, filename)`. slskd lists at most one non-removed row per
/// pair after an enqueue (each re-enqueued file gets a new id); if two appear,
/// the unfinished one wins.
fn index_snapshot(snapshot: &[DownloadTransfer]) -> HashMap<TransferKey, DownloadTransfer> {
    let mut index: HashMap<TransferKey, DownloadTransfer> = HashMap::new();
    for row in snapshot.iter().filter(|row| !row.removed) {
        let key = (row.username.clone(), row.filename.clone());
        let replace = index
            .get(&key)
            .is_none_or(|existing| is_terminal_state(&existing.state));
        if replace {
            index.insert(key, row.clone());
        }
    }
    index
}

/// The deepest folder that holds every recorded file, or `None` when a file has no path.
fn common_parent(local_paths: &[Option<String>]) -> Option<PathBuf> {
    let mut common: Option<PathBuf> = None;
    for path in local_paths {
        let parent = Path::new(path.as_deref()?).parent()?.to_path_buf();
        common = Some(match common {
            None => parent,
            Some(current) => current
                .components()
                .zip(parent.components())
                .take_while(|(a, b)| a == b)
                .map(|(a, _)| a)
                .collect(),
        });
    }
    common
}

fn path_text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

/// The size the engine recorded for each transfer of `song`: its track transfer
/// (`songs.selected_size`) and each album file (`album_files.size`).
pub(super) fn recorded_sizes(
    song: &SongRecord,
    files: &[AlbumFileRecord],
) -> HashMap<TransferKey, NonZeroU64> {
    let mut recorded = HashMap::new();
    if let (Some(username), Some(filename), Some(size)) = (
        &song.slsk_username,
        &song.selected_filename,
        song.selected_size.and_then(NonZeroU64::new),
    ) {
        recorded.insert((username.clone(), filename.clone()), size);
    }
    for file in files {
        if let Some(size) = NonZeroU64::new(file.size) {
            recorded.insert((file.slsk_username.clone(), file.filename.clone()), size);
        }
    }
    recorded
}

/// Ask the staging delete rule to delete the partial file slskd keeps in `incomplete/` for each
/// of `rows`, the transfers of `song` as slskd listed them. `recorded` holds the size the engine
/// recorded for each of the song's transfers. Returns how many files were deleted. The poller
/// and the Downloads page Remove both call it.
pub(super) fn delete_partials<'a>(
    staging: &StagingIndex,
    store: &SongStore,
    song: &SongRecord,
    recorded: &HashMap<TransferKey, NonZeroU64>,
    rows: impl IntoIterator<Item = &'a DownloadTransfer>,
) -> Result<usize, TransferError> {
    let mut deleted = 0usize;
    for row in rows {
        let key = (row.username.clone(), row.filename.clone());
        let outcome = staging.delete(StagedDelete::Unfinished {
            transfer: row,
            recorded_size: recorded.get(&key).copied(),
            song: &song.source_id,
            store,
        })?;
        match outcome {
            DeleteOutcome::Deleted => deleted += 1,
            DeleteOutcome::Absent => {}
            DeleteOutcome::Kept(because) => tracing::debug!(
                song_id = %song.source_id,
                peer = %row.username,
                ?because,
                "kept an incomplete/ file"
            ),
        }
    }
    Ok(deleted)
}

/// The binding of `file` to the transfer `key` of `size`.
fn binding(key: &TransferKey, file: &StagedFile, size: NonZeroU64) -> StagedBinding {
    StagedBinding {
        local_path: path_text(file.path()),
        peer: key.0.clone(),
        remote_path: key.1.clone(),
        size,
    }
}

/// Emit `sync:changed` when a song changed and the `downloads:progress` snapshot of this tick.
/// A refused or slow observer is logged and never undoes or aborts the cycle's work.
async fn emit_events(
    deps: &TransfersDeps,
    snapshot: &[DownloadTransfer],
    removed: &HashSet<TransferId>,
    songs_changed: bool,
) {
    if songs_changed {
        let change = SyncChange::new([SyncDomain::Downloads, SyncDomain::Songs]);
        if let Err(err) = deps.events.sync_changed(change).await {
            tracing::warn!(cause = %err, "transfer poll could not emit sync:changed");
        }
    }
    let listed: Vec<DownloadTransfer> = snapshot
        .iter()
        .filter(|row| !removed.contains(&row.id))
        .cloned()
        .collect();
    let view = match downloads_view(deps.lifecycle.store(), Some(&listed)) {
        Ok(view) => view,
        Err(err) => {
            tracing::error!(cause = %err, "transfer poll could not build the downloads snapshot");
            return;
        }
    };
    let progress = DownloadsProgressSnapshot {
        downloads: view.downloads,
        counts: view.counts,
    };
    if let Err(err) = deps.events.downloads_progress(progress).await {
        tracing::warn!(cause = %err, "transfer poll could not emit downloads:progress");
    }
}
