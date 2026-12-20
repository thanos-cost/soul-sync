//! Checked song and membership state machine enforced by Rust module privacy.
//!
//! Every transition in [`SongLifecycle`] checks [`ALLOWED_SONG_TRANSITIONS`],
//! [`ALLOWED_MEMBERSHIP_TRANSITIONS`], or [`ALLOWED_ALBUM_FILE_TRANSITIONS`] plus the operation's
//! own allowed source states inside the same [`soulsync_core::app_db::AppDb::transaction`] that
//! writes the row via `SongStore`'s module-private helpers. A transition from a wrong state
//! returns a typed error and changes nothing.
//!
//! Delivery commits take the placed file, never a file ID: the commit registers the file with
//! `LibraryDb::register_file_in_tx` and writes the delivery record with the file ID that
//! registration returned, in the same transaction as the status change.

use std::fmt;
use std::sync::Arc;

use chrono::{DateTime, SecondsFormat, Utc};

use crate::clock::{Clock, SystemClock};
use crate::pipeline::PipelineRunOutcome;
use crate::slskd::PeerUsername;

use super::store::SongStore;
#[cfg(test)]
use super::types::DeliveryCommitTarget;
use super::types::{
    AlbumDeliveryCommit, AlbumDeliveryCommitted, AlbumFileId, AlbumFileStatus, AlbumPlacement,
    CommittedPlacement, ManualEnqueueFile, ManualEnqueueFolder, MembershipStatus, NewAlbumFile,
    PipelineRunStart, PreSearchSnapshot, QueueTrackSelection, RetryResetCounts, SongError, SongId,
    SongStatus, SourcePk, StagedBindingWrite, TrackDeliveryCommit, TrackDeliveryCommitted,
    TrackPlacement,
};

/// Exhaustive table of allowed `(from, to)` transitions for `songs.status`.
///
/// Every transition in the automated pipeline, transfer poller, delivery engine, upgrade loop,
/// manual search enqueue, retry, and removal flows is listed explicitly here.
pub const ALLOWED_SONG_TRANSITIONS: &[(SongStatus, SongStatus)] = &[
    // From New
    (SongStatus::New, SongStatus::Searching),
    (SongStatus::New, SongStatus::Queued),
    (SongStatus::New, SongStatus::Downloading),
    (SongStatus::New, SongStatus::Removed),
    // From Searching
    (SongStatus::Searching, SongStatus::New),
    (SongStatus::Searching, SongStatus::Queued),
    (SongStatus::Searching, SongStatus::Downloading),
    (SongStatus::Searching, SongStatus::NotFound),
    (SongStatus::Searching, SongStatus::NoMatch),
    (SongStatus::Searching, SongStatus::Removed),
    // From Queued
    (SongStatus::Queued, SongStatus::Queued),
    (SongStatus::Queued, SongStatus::Downloading),
    (SongStatus::Queued, SongStatus::Downloaded),
    (SongStatus::Queued, SongStatus::Stalled),
    (SongStatus::Queued, SongStatus::StalledWaiting),
    (SongStatus::Queued, SongStatus::New),
    (SongStatus::Queued, SongStatus::Removed),
    // From Downloading (album folder download)
    (SongStatus::Downloading, SongStatus::Queued),
    (SongStatus::Downloading, SongStatus::Downloading),
    (SongStatus::Downloading, SongStatus::Downloaded),
    (SongStatus::Downloading, SongStatus::New),
    (SongStatus::Downloading, SongStatus::Removed),
    // From Downloaded
    (SongStatus::Downloaded, SongStatus::Delivered),
    (SongStatus::Downloaded, SongStatus::UpgradeQueued),
    (SongStatus::Downloaded, SongStatus::New),
    (SongStatus::Downloaded, SongStatus::Queued),
    (SongStatus::Downloaded, SongStatus::Downloading),
    (SongStatus::Downloaded, SongStatus::Removed),
    // From Delivered
    (SongStatus::Delivered, SongStatus::UpgradeQueued),
    (SongStatus::Delivered, SongStatus::New),
    (SongStatus::Delivered, SongStatus::Queued),
    (SongStatus::Delivered, SongStatus::Downloading),
    (SongStatus::Delivered, SongStatus::Removed),
    // From NotFound
    (SongStatus::NotFound, SongStatus::New),
    (SongStatus::NotFound, SongStatus::Queued),
    (SongStatus::NotFound, SongStatus::Downloading),
    (SongStatus::NotFound, SongStatus::Removed),
    // From NoMatch
    (SongStatus::NoMatch, SongStatus::New),
    (SongStatus::NoMatch, SongStatus::Queued),
    (SongStatus::NoMatch, SongStatus::Downloading),
    (SongStatus::NoMatch, SongStatus::Removed),
    // From Stalled
    (SongStatus::Stalled, SongStatus::New),
    (SongStatus::Stalled, SongStatus::Queued),
    (SongStatus::Stalled, SongStatus::Downloading),
    (SongStatus::Stalled, SongStatus::Removed),
    // From StalledWaiting
    (SongStatus::StalledWaiting, SongStatus::New),
    (SongStatus::StalledWaiting, SongStatus::Queued),
    (SongStatus::StalledWaiting, SongStatus::Downloading),
    (SongStatus::StalledWaiting, SongStatus::Removed),
    // From UpgradeQueued
    (SongStatus::UpgradeQueued, SongStatus::UpgradeQueued),
    (SongStatus::UpgradeQueued, SongStatus::Upgraded),
    (SongStatus::UpgradeQueued, SongStatus::Delivered),
    (SongStatus::UpgradeQueued, SongStatus::Downloaded),
    (SongStatus::UpgradeQueued, SongStatus::Stalled),
    (SongStatus::UpgradeQueued, SongStatus::StalledWaiting),
    (SongStatus::UpgradeQueued, SongStatus::New),
    (SongStatus::UpgradeQueued, SongStatus::Removed),
    // From Upgraded
    (SongStatus::Upgraded, SongStatus::Delivered),
    (SongStatus::Upgraded, SongStatus::New),
    (SongStatus::Upgraded, SongStatus::Removed),
    // From Removed
    (SongStatus::Removed, SongStatus::New),
    (SongStatus::Removed, SongStatus::Queued),
    (SongStatus::Removed, SongStatus::Downloading),
];

/// Exhaustive table of allowed `(from, to)` transitions for `source_songs.status`.
pub const ALLOWED_MEMBERSHIP_TRANSITIONS: &[(MembershipStatus, MembershipStatus)] = &[
    // From Pending
    (MembershipStatus::Pending, MembershipStatus::Delivered),
    (MembershipStatus::Pending, MembershipStatus::Missing),
    (MembershipStatus::Pending, MembershipStatus::Failed),
    // From Delivered
    (MembershipStatus::Delivered, MembershipStatus::Delivered),
    (MembershipStatus::Delivered, MembershipStatus::Missing),
    (MembershipStatus::Delivered, MembershipStatus::Pending),
    (MembershipStatus::Delivered, MembershipStatus::Failed),
    // From Missing
    (MembershipStatus::Missing, MembershipStatus::Missing),
    (MembershipStatus::Missing, MembershipStatus::Delivered),
    (MembershipStatus::Missing, MembershipStatus::Pending),
    (MembershipStatus::Missing, MembershipStatus::Failed),
    // From Failed
    (MembershipStatus::Failed, MembershipStatus::Pending),
];

/// Exhaustive table of allowed `(from, to)` transitions for `album_files.status`.
///
/// Rows enter `Queued` on insert and through an album file retry, which only
/// [`SongLifecycle::retry_album_file`] performs. A self-transition is a retry of the same call
/// after a crash between the commit and the caller's next step, or a refused album file retry.
pub const ALLOWED_ALBUM_FILE_TRANSITIONS: &[(AlbumFileStatus, AlbumFileStatus)] = &[
    (AlbumFileStatus::Queued, AlbumFileStatus::Downloaded),
    (AlbumFileStatus::Queued, AlbumFileStatus::Failed),
    (AlbumFileStatus::Downloaded, AlbumFileStatus::Downloaded),
    (AlbumFileStatus::Failed, AlbumFileStatus::Failed),
    (AlbumFileStatus::Failed, AlbumFileStatus::Queued),
];

/// Return `true` when transitioning `songs.status` from `from` to `to` is allowed.
pub fn is_allowed_song_transition(from: SongStatus, to: SongStatus) -> bool {
    ALLOWED_SONG_TRANSITIONS.contains(&(from, to))
}

/// Return `true` when transitioning `source_songs.status` from `from` to `to` is allowed.
pub fn is_allowed_membership_transition(from: MembershipStatus, to: MembershipStatus) -> bool {
    ALLOWED_MEMBERSHIP_TRANSITIONS.contains(&(from, to))
}

/// Return `true` when transitioning `album_files.status` from `from` to `to` is allowed.
pub fn is_allowed_album_file_transition(from: AlbumFileStatus, to: AlbumFileStatus) -> bool {
    ALLOWED_ALBUM_FILE_TRANSITIONS.contains(&(from, to))
}

/// Checked state machine owning every song and membership status transition.
///
/// Holds a [`SongStore`] clone and invokes its module-private status mutators. No other module
/// outside `songs` can mutate `songs.status` or `source_songs.status`.
///
/// The transitions that queue or complete a song, or bind or release a staged file, stamp it
/// with `clock`'s time.
#[derive(Clone)]
pub struct SongLifecycle {
    store: SongStore,
    clock: Arc<dyn Clock>,
}

impl fmt::Debug for SongLifecycle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SongLifecycle")
            .field("store", &self.store)
            .finish_non_exhaustive()
    }
}

impl SongLifecycle {
    /// A lifecycle on the [`SystemClock`]. The engine passes its own clock with
    /// [`Self::with_clock`].
    pub fn new(store: SongStore) -> Self {
        Self::with_clock(store, Arc::new(SystemClock))
    }

    /// A lifecycle whose queue, download, binding and release times come from `clock`.
    pub fn with_clock(store: SongStore, clock: Arc<dyn Clock>) -> Self {
        Self { store, clock }
    }

    /// Now on the lifecycle's clock, to the second: the time a transition stamps on a song's
    /// queue and download times and on a staged binding and its release.
    fn now(&self) -> String {
        self.clock
            .now_utc()
            .to_rfc3339_opts(SecondsFormat::Secs, true)
    }

    /// Borrow the underlying [`SongStore`] for read queries.
    pub fn store(&self) -> &SongStore {
        &self.store
    }

    /// Transition `New -> Searching`, incrementing `search_attempts` and setting `last_search_date`.
    /// Returns [`PreSearchSnapshot`] so an outage can restore state without burning an attempt.
    pub fn begin_search(&self, song_id: &SongId) -> Result<PreSearchSnapshot, SongError> {
        self.store.transition_begin_search(song_id)
    }

    /// Transition `Searching -> New`, restoring prior `search_attempts` and `last_search_date`
    /// after an outage or shutdown interrupt.
    pub fn restore_after_outage(
        &self,
        song_id: &SongId,
        snapshot: &PreSearchSnapshot,
    ) -> Result<(), SongError> {
        self.store
            .transition_restore_after_outage(song_id, snapshot)
    }

    /// Transition `Searching -> New` while keeping incremented `search_attempts` (for example when
    /// the queue cap defers enqueue or an album search still has attempts left).
    pub fn defer_search_to_new(&self, song_id: &SongId) -> Result<(), SongError> {
        self.store.transition_simple_status(
            song_id,
            SongStatus::New,
            Some(&[SongStatus::Searching]),
        )
    }

    /// Transition `Searching -> Queued` and record the selected Soulseek peer, file, and format.
    pub fn mark_queued_from_search(
        &self,
        song_id: &SongId,
        selection: &QueueTrackSelection,
    ) -> Result<(), SongError> {
        self.store
            .transition_queue_from_search(song_id, selection, &self.now())
    }

    /// Transition `Searching -> Downloading` for an album search and insert its `album_files` rows
    /// in one transaction.
    pub fn mark_downloading_album_from_search(
        &self,
        song_id: &SongId,
        username: &PeerUsername,
        files: &[NewAlbumFile],
    ) -> Result<usize, SongError> {
        self.store
            .transition_downloading_album_from_search(song_id, username, files, &self.now())
    }

    /// Transition `Searching -> NotFound`.
    pub fn mark_not_found(&self, song_id: &SongId) -> Result<(), SongError> {
        self.store.transition_simple_status(
            song_id,
            SongStatus::NotFound,
            Some(&[SongStatus::Searching]),
        )
    }

    /// Transition `Searching -> NoMatch`.
    pub fn mark_no_match(&self, song_id: &SongId) -> Result<(), SongError> {
        self.store.transition_simple_status(
            song_id,
            SongStatus::NoMatch,
            Some(&[SongStatus::Searching]),
        )
    }

    /// Transition an eligible song to `Queued` from manual search single-file enqueue.
    ///
    /// Preserves `search_mode`, updates selection metadata, clears stale `local_path` and stall
    /// counters, keeps existing delivery records (per file-ID adoption rules), and appends an
    /// `album_files` row when `search_mode == SearchMode::Album`.
    pub fn enqueue_manual_file(
        &self,
        song_id: &SongId,
        input: &ManualEnqueueFile,
    ) -> Result<(), SongError> {
        self.store
            .transition_manual_enqueue_file(song_id, input, &self.now())
    }

    /// Transition an eligible song to `Downloading` from manual search peer-folder enqueue.
    ///
    /// Sets `search_mode = Album`, replaces stale `album_files` with `input.files` atomically,
    /// clears stale `local_path` and stall counters, and keeps existing delivery records.
    pub fn enqueue_manual_folder(
        &self,
        song_id: &SongId,
        input: &ManualEnqueueFolder,
    ) -> Result<usize, SongError> {
        self.store
            .transition_manual_enqueue_folder(song_id, input, &self.now())
    }

    /// Transition `Queued | Downloading -> Downloaded` and record `date_downloaded` and `local_path`.
    pub fn mark_downloaded(
        &self,
        song_id: &SongId,
        local_path: Option<&str>,
    ) -> Result<(), SongError> {
        self.store.transition_download_complete(
            song_id,
            SongStatus::Downloaded,
            local_path,
            None,
            &self.now(),
        )
    }

    /// Transition `Queued | Downloading -> Downloaded` for a track whose finished file the
    /// transfer poll found, and bind that file to the song's transfer in the same transaction
    /// ([`StagedBinding`](super::StagedBinding)). A file bound to another transfer is refused
    /// with [`SongError::StagedFileBound`] and nothing changes, unless `binding` replaces that
    /// stale binding ([`StagedBindingWrite`]).
    pub(crate) fn mark_downloaded_bound(
        &self,
        song_id: &SongId,
        binding: StagedBindingWrite<'_>,
    ) -> Result<(), SongError> {
        self.store.transition_download_complete(
            song_id,
            SongStatus::Downloaded,
            None,
            Some(binding),
            &self.now(),
        )
    }

    /// Transition `UpgradeQueued -> Upgraded` and record `date_downloaded` and `local_path`.
    pub fn mark_upgraded(
        &self,
        song_id: &SongId,
        local_path: Option<&str>,
    ) -> Result<(), SongError> {
        self.store.transition_download_complete(
            song_id,
            SongStatus::Upgraded,
            local_path,
            None,
            &self.now(),
        )
    }

    /// Transition `UpgradeQueued -> Upgraded` and bind the finished file to the song's transfer,
    /// as [`Self::mark_downloaded_bound`] does.
    pub(crate) fn mark_upgraded_bound(
        &self,
        song_id: &SongId,
        binding: StagedBindingWrite<'_>,
    ) -> Result<(), SongError> {
        self.store.transition_download_complete(
            song_id,
            SongStatus::Upgraded,
            None,
            Some(binding),
            &self.now(),
        )
    }

    /// Forget the binding of a staged file the staging delete rule deleted or found gone.
    pub(crate) fn unbind_staged_file(&self, local_path: &std::path::Path) -> Result<(), SongError> {
        self.store.unbind_staged_file(&local_path.to_string_lossy())
    }

    /// Transition `Downloaded | Delivered -> UpgradeQueued` when the MP3 upgrade loop queues a
    /// lossless replacement.
    pub fn queue_upgrade(
        &self,
        song_id: &SongId,
        selection: &QueueTrackSelection,
    ) -> Result<(), SongError> {
        self.store
            .transition_queue_upgrade(song_id, selection, &self.now())
    }

    /// Re-queue a stalled `Queued` or `UpgradeQueued` song from an alternative peer, incrementing
    /// `alt_source_count` and clearing stall counters.
    pub fn queue_alternative_peer(
        &self,
        song_id: &SongId,
        selection: &QueueTrackSelection,
    ) -> Result<(), SongError> {
        self.store
            .transition_queue_alternative_peer(song_id, selection, &self.now())
    }

    /// Transition `Queued | UpgradeQueued -> Stalled`.
    pub fn mark_stalled(&self, song_id: &SongId) -> Result<(), SongError> {
        self.store.transition_simple_status(
            song_id,
            SongStatus::Stalled,
            Some(&[SongStatus::Queued, SongStatus::UpgradeQueued]),
        )
    }

    /// Transition `Queued | UpgradeQueued -> StalledWaiting`.
    pub fn mark_stalled_waiting(&self, song_id: &SongId) -> Result<(), SongError> {
        self.store.transition_simple_status(
            song_id,
            SongStatus::StalledWaiting,
            Some(&[SongStatus::Queued, SongStatus::UpgradeQueued]),
        )
    }

    /// Restore a failed or stalled `UpgradeQueued` song to `Delivered`, `Downloaded`, `Stalled`,
    /// or `StalledWaiting`, keeping the existing MP3 intact when restoring `Delivered`/`Downloaded`.
    pub fn restore_failed_upgrade(
        &self,
        song_id: &SongId,
        target: SongStatus,
    ) -> Result<(), SongError> {
        self.store
            .transition_restore_failed_upgrade(song_id, target)
    }

    /// Test-only seed helper: transition `Downloaded | Upgraded -> Delivered` and write the given
    /// delivery records. Production code uses [`Self::commit_track_delivery`], which registers
    /// the file in the same transaction.
    #[cfg(test)]
    pub(crate) fn mark_delivered(
        &self,
        song_id: &SongId,
        mirror_path: &str,
        targets: &[DeliveryCommitTarget],
    ) -> Result<(), SongError> {
        self.store
            .transition_mark_delivered(song_id, mirror_path, targets)
    }

    /// Transition `Upgraded -> Delivered` when the staged FLAC vanished before delivery while the
    /// previously delivered MP3 remains valid. Releases the staged bindings the song held and
    /// nobody else holds.
    pub fn restore_upgrade_missing_staging(&self, song_id: &SongId) -> Result<(), SongError> {
        self.store
            .transition_restore_upgrade_missing_staging(song_id, &self.now())
    }

    /// Transition `Downloaded | Upgraded -> New` when the staged file vanished before delivery.
    pub fn reset_missing_staging(&self, song_id: &SongId) -> Result<(), SongError> {
        self.store
            .transition_reset_missing_staging(song_id, &self.now())
    }

    /// Transition `Queued | Downloading -> New` for a song whose every source is deleted and
    /// whose download did not finish, after its transfers were cancelled. A finished download
    /// (`Downloaded`, `Upgraded`) is refused with [`SongError::InvalidTransition`], so its staged
    /// files stay recorded. Returns `false` and changes nothing when a source that is not deleted
    /// holds the song, enabled or disabled.
    pub(crate) fn release_unfinished_without_source(
        &self,
        song_id: &SongId,
    ) -> Result<bool, SongError> {
        self.store
            .transition_release_unfinished_without_source(song_id, &self.now())
    }

    /// Reset an album back to `New` (deleting `album_files` and clearing stall counters, or
    /// resetting `search_attempts` and `failed_peers_json` when retrying from `NotFound`).
    pub fn reset_album_for_retry(
        &self,
        song_id: &SongId,
        increment_alt_source: bool,
    ) -> Result<(), SongError> {
        self.store
            .transition_reset_album_for_retry(song_id, increment_alt_source, &self.now())
    }

    /// Reset a song to `New` for user-triggered Retry and reset active memberships to `Pending`.
    ///
    /// Preserves existing delivery records (`delivered_path`, `delivered_file_id`,
    /// `delivered_size`) so the next delivery can adopt the existing file on disk per ADR-0005.
    pub fn retry_song(&self, song_id: &SongId) -> Result<(), SongError> {
        self.store.transition_retry_song(song_id, &self.now())
    }

    /// Batch-reset retryable track songs (`NotFound`, `NoMatch`, `Stalled`, `StalledWaiting`) past
    /// `cooldown_days` back to `New`.
    pub fn reset_retryable_tracks(
        &self,
        cooldown_days: u32,
    ) -> Result<RetryResetCounts, SongError> {
        self.store.transition_reset_retryable_tracks(cooldown_days)
    }

    /// Batch-reset `NotFound` albums past `cooldown_days` back to `New` with fresh attempt budgets.
    pub fn reset_retryable_albums(&self, cooldown_days: u32) -> Result<usize, SongError> {
        self.store.transition_reset_retryable_albums(cooldown_days)
    }

    /// Transition an eligible song to `Removed`, optionally marking active memberships `Failed`.
    pub fn mark_removed(
        &self,
        song_id: &SongId,
        mark_active_memberships_failed: bool,
    ) -> Result<(), SongError> {
        self.store
            .transition_mark_removed(song_id, mark_active_memberships_failed, &self.now())
    }

    /// Test-only: transition one `source_songs` membership status, validated against
    /// [`ALLOWED_MEMBERSHIP_TRANSITIONS`]. Production code uses the named transitions.
    #[cfg(test)]
    pub(crate) fn set_membership_status(
        &self,
        song_id: &SongId,
        source_pk: SourcePk,
        next: MembershipStatus,
        delivered_target: Option<&DeliveryCommitTarget>,
    ) -> Result<(), SongError> {
        self.store
            .transition_membership_status(song_id, source_pk, next, delivered_target)
    }
    /// Insert the `album_files` rows of an album song that is `Downloading` and has none.
    /// Returns the rows inserted; a retry with the same files returns 0 and changes nothing.
    pub fn set_album_files(
        &self,
        song_id: &SongId,
        username: &PeerUsername,
        files: &[NewAlbumFile],
    ) -> Result<usize, SongError> {
        self.store
            .transition_set_album_files(song_id, username, files, &self.now())
    }

    /// Replace the `album_files` rows of a `Downloading` album song with another peer folder.
    /// A retry with the same files keeps the rows and their progress and returns 0.
    pub fn replace_album_files(
        &self,
        song_id: &SongId,
        username: &PeerUsername,
        files: &[NewAlbumFile],
    ) -> Result<usize, SongError> {
        self.store
            .transition_replace_album_files(song_id, username, files, &self.now())
    }

    /// Album file finished downloading: `Queued -> Downloaded`, recording `local_path`.
    /// Repeating it keeps the first `date_downloaded` and fills `local_path` only when given.
    pub fn mark_album_file_downloaded(
        &self,
        album_file_id: AlbumFileId,
        local_path: Option<&str>,
    ) -> Result<(), SongError> {
        self.store.transition_album_file_status(
            album_file_id,
            AlbumFileStatus::Downloaded,
            local_path,
            None,
            &self.now(),
        )
    }

    /// Album file finished downloading: `Queued -> Downloaded`, and bind the finished file to
    /// the album file's transfer in the same transaction, as [`Self::mark_downloaded_bound`]
    /// does.
    pub(crate) fn mark_album_file_downloaded_bound(
        &self,
        album_file_id: AlbumFileId,
        binding: StagedBindingWrite<'_>,
    ) -> Result<(), SongError> {
        self.store.transition_album_file_status(
            album_file_id,
            AlbumFileStatus::Downloaded,
            None,
            Some(binding),
            &self.now(),
        )
    }

    /// Album file transfer ended without the file: `Queued -> Failed`, recording the failure
    /// time. Repeating it is a no-op that keeps the first failure time.
    pub fn mark_album_file_failed(&self, album_file_id: AlbumFileId) -> Result<(), SongError> {
        self.store.transition_album_file_status(
            album_file_id,
            AlbumFileStatus::Failed,
            None,
            None,
            &self.now(),
        )
    }

    /// Album file retry enqueued: `Failed -> Queued`. Adds 1 to the file's retry count, clears
    /// its failure time and sets its queue time to now, so a finished file at the transfer's
    /// location is checked against the new transfer. Returns the new retry count.
    ///
    /// Refuses a file that is not `failed` with [`SongError::InvalidAlbumFileTransition`], a file
    /// that used every retry with [`SongError::AlbumFileRetriesUsedUp`], and a file whose album is
    /// no longer `downloading` with [`SongError::WrongSongStatus`]. Each refusal changes nothing.
    pub fn retry_album_file(&self, album_file_id: AlbumFileId) -> Result<u32, SongError> {
        self.store
            .transition_retry_album_file(album_file_id, &self.now())
    }

    /// Album file retry refused by the peer: the file stays `failed`, its retry count goes up by
    /// 1 and its failure time becomes now, so the wait before the next retry starts again.
    /// Returns the new retry count.
    ///
    /// Refuses a file that is not `failed` with [`SongError::InvalidAlbumFileTransition`], a file
    /// that used every retry with [`SongError::AlbumFileRetriesUsedUp`], and a file whose album is
    /// no longer `downloading` with [`SongError::WrongSongStatus`]. Each refusal changes nothing.
    pub fn refuse_album_file_retry(&self, album_file_id: AlbumFileId) -> Result<u32, SongError> {
        self.store
            .transition_refuse_album_file_retry(album_file_id, &self.now())
    }

    /// Commit a first track delivery (`Downloaded -> Delivered`) or an upgrade
    /// (`Upgraded -> Delivered`) in one transaction: register each placed file, copy the
    /// replaced file's custom tags onto it (upgrades with a replaced file ID, in both upgrade
    /// placements), write each membership's delivery record with the registered file ID and
    /// size, and set the song's delivered path.
    ///
    /// Returns the committed file IDs, so the caller deletes the staging file, and for an upgrade
    /// the replaced file only when `replaced_file_records_left == Some(0)`, after this returns.
    /// Any error rolls back the registration, the custom tag copy, and every record. Repeating a
    /// call that already committed returns `already_committed: true` and writes nothing.
    pub fn commit_track_delivery(
        &self,
        commit: &TrackDeliveryCommit,
    ) -> Result<TrackDeliveryCommitted, SongError> {
        self.store
            .transition_commit_track_delivery(commit, &self.now())
    }

    /// Commit a track fan-out for a `Delivered` song in one transaction: register each copied
    /// file and move its `Pending` or `Missing` membership to `Delivered` with that file ID.
    /// A placement that is already committed with the same file is skipped.
    pub fn commit_track_fanout(
        &self,
        song_id: &SongId,
        placements: &[TrackPlacement],
    ) -> Result<Vec<CommittedPlacement>, SongError> {
        self.store
            .transition_commit_track_fanout(song_id, placements)
    }

    /// Commit a first album delivery (`Downloaded -> Delivered`) in one transaction: register
    /// every audio file, replace each membership's `delivered_album_files` rows, and set its
    /// status. Repeating a call that already committed writes nothing.
    pub fn commit_album_delivery(
        &self,
        commit: &AlbumDeliveryCommit,
    ) -> Result<AlbumDeliveryCommitted, SongError> {
        self.store
            .transition_commit_album_delivery(commit, &self.now())
    }

    /// Commit an album fan-out for a `Delivered` album song in one transaction: register each
    /// copied album's audio files and move its `Pending` or `Missing` membership to `Delivered`.
    pub fn commit_album_fanout(
        &self,
        song_id: &SongId,
        placements: &[AlbumPlacement],
    ) -> Result<AlbumDeliveryCommitted, SongError> {
        self.store
            .transition_commit_album_fanout(song_id, placements)
    }

    /// Mark one membership `Missing` (fan-out found its file vanished, split, or in a refused
    /// folder) from `Pending` or `Delivered`. Keeps its delivery record. Repeating it is a no-op.
    pub fn mark_membership_missing(
        &self,
        song_id: &SongId,
        source_pk: SourcePk,
    ) -> Result<(), SongError> {
        self.store
            .transition_mark_membership_missing(song_id, source_pk)
    }

    /// Startup recovery: move every `Searching` song back to `New`, since no search survives an
    /// app restart. Returns how many songs moved.
    pub fn reset_stuck_searching_songs(&self) -> Result<usize, SongError> {
        self.store.transition_reset_stuck_searching_songs()
    }

    /// Open a `pipeline_runs` row as `running` with the next run number. `started_at` comes from
    /// the caller's `Clock`. Refuses with [`SongError::PipelineRunAlreadyRunning`] while another
    /// row is `running`.
    pub fn start_pipeline_run(
        &self,
        started_at: DateTime<Utc>,
    ) -> Result<PipelineRunStart, SongError> {
        self.store.transition_start_pipeline_run(started_at)
    }

    /// Close the run's `running` row with its status, counts, headline, level, and duration.
    /// Repeating it with the same status writes nothing; closing a row another caller already
    /// closed with a different status returns [`SongError::InvalidPipelineRunTransition`].
    pub fn finish_pipeline_run(
        &self,
        outcome: &PipelineRunOutcome,
        finished_at: DateTime<Utc>,
    ) -> Result<(), SongError> {
        self.store
            .transition_finish_pipeline_run(outcome, finished_at)
    }

    /// Close a `running` row as `interrupted` (clean quit after the shutdown grace period).
    /// Repeating it writes nothing.
    pub fn mark_run_interrupted(&self, run_id: i64, at: DateTime<Utc>) -> Result<(), SongError> {
        self.store.transition_mark_run_interrupted(run_id, at)
    }

    /// Startup recovery: close every row still `running` as `failed`, with a headline that says
    /// the app quit or crashed during it. Returns how many rows it closed.
    pub fn mark_stale_running_runs_failed(&self, at: DateTime<Utc>) -> Result<usize, SongError> {
        self.store.transition_mark_stale_running_runs_failed(at)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::num::NonZeroU64;
    use std::sync::Arc;

    use rusqlite::params;
    use soulsync_core::app_db::{AppDb, AppDbError};
    use soulsync_core::core_migrations;
    use soulsync_core::track_id::{compute_folder_id, compute_track_id};

    use crate::migrations::sync_migrations;
    use crate::slskd::RemotePath;
    use crate::songs::types::{
        DeliveredAlbumFileRecord, LibraryFileId, NewSong, SearchMode, SongRecord, SortDirection,
        SourceMetrics, SourceSongStatusFilter, SourceSongsQuery, SourceSongsSort, SourceType,
        StallProgressUpdate,
    };

    use super::*;

    fn open_test_db() -> Arc<AppDb> {
        Arc::new(
            AppDb::open_in_memory(&[core_migrations(), sync_migrations()])
                .expect("open in-memory db"),
        )
    }

    fn seed_source(
        db: &AppDb,
        id: i64,
        name: &str,
        folder_name: &str,
        enabled: bool,
        deleted_at: Option<&str>,
    ) -> SourcePk {
        let folder_key = folder_name.to_ascii_lowercase();
        db.transaction(|tx| {
            tx.execute(
                "INSERT INTO sources (id, type, name, folder_name, folder_key, config_json, enabled, date_added, deleted_at)
                 VALUES (?1, 'textfile', ?2, ?3, ?4, '{\"mode\":\"track\"}', ?5, '2026-12-07T00:00:00Z', ?6)",
                params![id, name, folder_name, folder_key, i64::from(enabled), deleted_at],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("seed source");
        SourcePk::new(id).expect("valid source pk")
    }

    fn seed_file(db: &AppDb, file_id: i64, abs_path: &str, size_bytes: i64) -> LibraryFileId {
        db.transaction(|tx| {
            tx.execute(
                "INSERT INTO files (file_id, abs_path, inode, size_bytes, mtime_ns, last_seen_at)
                 VALUES (?1, ?2, ?1, ?3, 1, '2026-12-07T00:00:00Z')",
                params![file_id, abs_path, size_bytes],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("seed file");
        LibraryFileId::new(file_id).expect("valid library file id")
    }

    fn sample_selection(peer: &str, file: &str, fmt: &str) -> QueueTrackSelection {
        QueueTrackSelection {
            username: PeerUsername::new(peer).expect("peer"),
            filename: RemotePath::new(file).expect("path"),
            size: std::num::NonZeroU64::new(1_000).expect("size"),
            format: Some(fmt.to_string()),
            bitrate: Some(320),
        }
    }

    fn sample_album_files() -> Vec<NewAlbumFile> {
        vec![NewAlbumFile {
            filename: RemotePath::new("@@peer\\Album\\01.flac").expect("path"),
            size: NonZeroU64::new(10_000_000).expect("nz"),
            extension: "flac".to_string(),
        }]
    }

    fn sample_manual_file() -> ManualEnqueueFile {
        ManualEnqueueFile {
            username: PeerUsername::new("manual_peer").expect("peer"),
            filename: RemotePath::new("@@manual_peer\\Music\\track.flac").expect("path"),
            size: NonZeroU64::new(20_000_000).expect("nz"),
            format: Some("flac".to_string()),
        }
    }

    fn sample_manual_folder() -> ManualEnqueueFolder {
        ManualEnqueueFolder {
            username: PeerUsername::new("folder_peer").expect("peer"),
            files: sample_album_files(),
        }
    }

    fn sample_delivery_target(src: SourcePk, fid: LibraryFileId) -> DeliveryCommitTarget {
        DeliveryCommitTarget {
            source_pk: src,
            delivered_path: "List/Artist - Title.flac".to_string(),
            delivered_file_id: Some(fid),
            delivered_size: Some(20_000_000),
        }
    }

    /// Create a song via `SongStore::add_songs` and drive it exclusively through `SongLifecycle`
    /// into `target` status.
    fn seed_song_in_status(
        store: &SongStore,
        lifecycle: &SongLifecycle,
        src: SourcePk,
        fid: LibraryFileId,
        id: &str,
        target: SongStatus,
    ) -> SongId {
        let sid = SongId::new(id).expect("song id");
        let new_song = NewSong {
            source_id: sid.clone(),
            source_type: SourceType::Textfile,
            search_mode: SearchMode::Track,
            raw_title: "Artist - Title".to_string(),
            artist: "Artist".to_string(),
            title: "Title".to_string(),
            version: None,
            source_table_id: Some(src),
        };
        store
            .add_songs(&[new_song], Some(src))
            .expect("insert seed song");

        let peer = PeerUsername::new("seed_peer").expect("peer");
        let sel = sample_selection("seed_peer", "@@seed_peer\\Artist - Title.mp3", "mp3");
        let flac_sel = sample_selection("flac_peer", "@@flac_peer\\Artist - Title.flac", "flac");

        match target {
            SongStatus::New => {}
            SongStatus::Searching => {
                lifecycle.begin_search(&sid).expect("New -> Searching");
            }
            SongStatus::Queued => {
                lifecycle.begin_search(&sid).expect("New -> Searching");
                lifecycle
                    .mark_queued_from_search(&sid, &sel)
                    .expect("Searching -> Queued");
            }
            SongStatus::Downloading => {
                lifecycle.begin_search(&sid).expect("New -> Searching");
                lifecycle
                    .mark_downloading_album_from_search(&sid, &peer, &sample_album_files())
                    .expect("Searching -> Downloading");
            }
            SongStatus::Downloaded => {
                lifecycle.begin_search(&sid).expect("New -> Searching");
                lifecycle
                    .mark_queued_from_search(&sid, &sel)
                    .expect("Searching -> Queued");
                lifecycle
                    .mark_downloaded(&sid, Some("/staging/Artist - Title.mp3"))
                    .expect("Queued -> Downloaded");
            }
            SongStatus::Delivered => {
                lifecycle.begin_search(&sid).expect("New -> Searching");
                lifecycle
                    .mark_queued_from_search(&sid, &sel)
                    .expect("Searching -> Queued");
                lifecycle
                    .mark_downloaded(&sid, Some("/staging/Artist - Title.mp3"))
                    .expect("Queued -> Downloaded");
                let target = sample_delivery_target(src, fid);
                lifecycle
                    .mark_delivered(&sid, &target.delivered_path, std::slice::from_ref(&target))
                    .expect("Downloaded -> Delivered");
            }
            SongStatus::NotFound => {
                lifecycle.begin_search(&sid).expect("New -> Searching");
                lifecycle
                    .mark_not_found(&sid)
                    .expect("Searching -> NotFound");
            }
            SongStatus::NoMatch => {
                lifecycle.begin_search(&sid).expect("New -> Searching");
                lifecycle.mark_no_match(&sid).expect("Searching -> NoMatch");
            }
            SongStatus::Stalled => {
                lifecycle.begin_search(&sid).expect("New -> Searching");
                lifecycle
                    .mark_queued_from_search(&sid, &sel)
                    .expect("Searching -> Queued");
                lifecycle.mark_stalled(&sid).expect("Queued -> Stalled");
            }
            SongStatus::StalledWaiting => {
                lifecycle.begin_search(&sid).expect("New -> Searching");
                lifecycle
                    .mark_queued_from_search(&sid, &sel)
                    .expect("Searching -> Queued");
                lifecycle
                    .mark_stalled_waiting(&sid)
                    .expect("Queued -> StalledWaiting");
            }
            SongStatus::UpgradeQueued => {
                lifecycle.begin_search(&sid).expect("New -> Searching");
                lifecycle
                    .mark_queued_from_search(&sid, &sel)
                    .expect("Searching -> Queued");
                lifecycle
                    .mark_downloaded(&sid, Some("/staging/Artist - Title.mp3"))
                    .expect("Queued -> Downloaded");
                let target = sample_delivery_target(src, fid);
                lifecycle
                    .mark_delivered(&sid, &target.delivered_path, std::slice::from_ref(&target))
                    .expect("Downloaded -> Delivered");
                lifecycle
                    .queue_upgrade(&sid, &flac_sel)
                    .expect("Delivered -> UpgradeQueued");
            }
            SongStatus::Upgraded => {
                lifecycle.begin_search(&sid).expect("New -> Searching");
                lifecycle
                    .mark_queued_from_search(&sid, &sel)
                    .expect("Searching -> Queued");
                lifecycle
                    .mark_downloaded(&sid, Some("/staging/Artist - Title.mp3"))
                    .expect("Queued -> Downloaded");
                let target = sample_delivery_target(src, fid);
                lifecycle
                    .mark_delivered(&sid, &target.delivered_path, std::slice::from_ref(&target))
                    .expect("Downloaded -> Delivered");
                lifecycle
                    .queue_upgrade(&sid, &flac_sel)
                    .expect("Delivered -> UpgradeQueued");
                lifecycle
                    .mark_upgraded(&sid, Some("/staging/Artist - Title.flac"))
                    .expect("UpgradeQueued -> Upgraded");
            }
            SongStatus::Removed => {
                lifecycle.mark_removed(&sid, false).expect("New -> Removed");
            }
        }

        let actual = store
            .get_song(&sid)
            .expect("get seeded")
            .expect("row exists")
            .status;
        assert_eq!(actual, target, "seeded song did not land in {target}");
        sid
    }

    /// Attempt the canonical `SongLifecycle` transition targeting `to` from `from`.
    fn attempt_transition(
        lifecycle: &SongLifecycle,
        sid: &SongId,
        from: SongStatus,
        to: SongStatus,
        src: SourcePk,
        fid: LibraryFileId,
    ) -> Result<(), SongError> {
        let sel = sample_selection("alt_peer", "@@alt_peer\\track.flac", "flac");
        let target = sample_delivery_target(src, fid);
        match to {
            SongStatus::New => lifecycle.retry_song(sid),
            SongStatus::Searching => lifecycle.begin_search(sid).map(|_| ()),
            SongStatus::Queued => lifecycle.enqueue_manual_file(sid, &sample_manual_file()),
            SongStatus::Downloading => lifecycle
                .enqueue_manual_folder(sid, &sample_manual_folder())
                .map(|_| ()),
            SongStatus::Downloaded => {
                if from == SongStatus::UpgradeQueued {
                    lifecycle.restore_failed_upgrade(sid, SongStatus::Downloaded)
                } else {
                    lifecycle.mark_downloaded(sid, Some("/staging/track.flac"))
                }
            }
            SongStatus::Delivered => {
                if from == SongStatus::UpgradeQueued {
                    lifecycle.restore_failed_upgrade(sid, SongStatus::Delivered)
                } else {
                    let mirror = target.delivered_path.clone();
                    lifecycle.mark_delivered(sid, &mirror, &[target])
                }
            }
            SongStatus::NotFound => lifecycle.mark_not_found(sid),
            SongStatus::NoMatch => lifecycle.mark_no_match(sid),
            SongStatus::Stalled => lifecycle.mark_stalled(sid),
            SongStatus::StalledWaiting => lifecycle.mark_stalled_waiting(sid),
            SongStatus::UpgradeQueued => {
                if from == SongStatus::UpgradeQueued {
                    lifecycle.queue_alternative_peer(sid, &sel)
                } else {
                    lifecycle.queue_upgrade(sid, &sel)
                }
            }
            SongStatus::Upgraded => lifecycle.mark_upgraded(sid, Some("/staging/track.flac")),
            SongStatus::Removed => lifecycle.mark_removed(sid, false),
        }
    }

    #[test]
    fn song_transition_table_has_no_duplicates_and_rejects_impossible_jumps() {
        let mut seen = HashSet::new();
        for &edge in ALLOWED_SONG_TRANSITIONS {
            assert!(
                seen.insert(edge),
                "duplicate song transition in table: {edge:?}"
            );
        }

        // Core valid lifecycle edges.
        assert!(is_allowed_song_transition(
            SongStatus::New,
            SongStatus::Searching
        ));
        assert!(is_allowed_song_transition(
            SongStatus::Searching,
            SongStatus::Queued
        ));
        assert!(is_allowed_song_transition(
            SongStatus::Queued,
            SongStatus::Downloaded
        ));
        assert!(is_allowed_song_transition(
            SongStatus::Downloaded,
            SongStatus::Delivered
        ));
        assert!(is_allowed_song_transition(
            SongStatus::Delivered,
            SongStatus::UpgradeQueued
        ));
        assert!(is_allowed_song_transition(
            SongStatus::UpgradeQueued,
            SongStatus::Upgraded
        ));
        assert!(is_allowed_song_transition(
            SongStatus::Upgraded,
            SongStatus::Delivered
        ));

        // Disallowed shortcut jumps.
        assert!(!is_allowed_song_transition(
            SongStatus::New,
            SongStatus::Delivered
        ));
        assert!(!is_allowed_song_transition(
            SongStatus::New,
            SongStatus::Downloaded
        ));
        assert!(!is_allowed_song_transition(
            SongStatus::New,
            SongStatus::UpgradeQueued
        ));
        assert!(!is_allowed_song_transition(
            SongStatus::NotFound,
            SongStatus::Delivered
        ));
        assert!(!is_allowed_song_transition(
            SongStatus::NoMatch,
            SongStatus::Downloaded
        ));
        assert!(!is_allowed_song_transition(
            SongStatus::Removed,
            SongStatus::Delivered
        ));
        assert!(!is_allowed_song_transition(
            SongStatus::Queued,
            SongStatus::Delivered
        ));
    }

    #[test]
    fn membership_transition_table_has_no_duplicates_and_rejects_invalid_edges() {
        let mut seen = HashSet::new();
        for &edge in ALLOWED_MEMBERSHIP_TRANSITIONS {
            assert!(
                seen.insert(edge),
                "duplicate membership transition in table: {edge:?}"
            );
        }

        assert!(is_allowed_membership_transition(
            MembershipStatus::Pending,
            MembershipStatus::Delivered
        ));
        assert!(is_allowed_membership_transition(
            MembershipStatus::Delivered,
            MembershipStatus::Pending
        ));
        assert!(!is_allowed_membership_transition(
            MembershipStatus::Failed,
            MembershipStatus::Delivered
        ));
        assert!(!is_allowed_membership_transition(
            MembershipStatus::Pending,
            MembershipStatus::Pending
        ));
    }

    #[test]
    fn exhaustive_song_transition_table_matches_every_allowed_and_disallowed_pair() {
        let db = open_test_db();
        let src = seed_source(&db, 1, "List", "List", true, None);
        let fid = seed_file(&db, 10, "/dest/List/Artist - Title.flac", 20_000_000);
        let store = SongStore::new(Arc::clone(&db));
        let lifecycle = SongLifecycle::new(store.clone());

        let mut allowed_checked = 0usize;
        let mut disallowed_checked = 0usize;

        for (i, &from) in SongStatus::ALL.iter().enumerate() {
            for (j, &to) in SongStatus::ALL.iter().enumerate() {
                let id = format!("tf:matrix-{i}-{j}");
                let sid = seed_song_in_status(&store, &lifecycle, src, fid, &id, from);
                let before_song: SongRecord =
                    store.get_song(&sid).expect("before song").expect("exists");
                let before_album_files = store.get_album_files(&sid).expect("before album_files");
                let before_mems = store.get_memberships(&sid).expect("before mems");

                let result = attempt_transition(&lifecycle, &sid, from, to, src, fid);

                if is_allowed_song_transition(from, to) {
                    assert!(
                        result.is_ok(),
                        "expected allowed transition {from} -> {to} to succeed, got {result:?}"
                    );
                    let after_song = store.get_song(&sid).expect("after song").expect("exists");
                    assert_eq!(
                        after_song.status, to,
                        "transition {from} -> {to} did not persist target status"
                    );
                    allowed_checked += 1;
                } else {
                    match result {
                        Err(SongError::InvalidTransition {
                            song_id,
                            from: err_from,
                            to: err_to,
                        }) => {
                            assert_eq!(song_id, sid);
                            assert_eq!(err_from, from);
                            assert_eq!(err_to, to);
                        }
                        other => {
                            panic!("expected InvalidTransition({from} -> {to}), got {other:?}")
                        }
                    }
                    let after_song = store.get_song(&sid).expect("after song").expect("exists");
                    let after_album_files = store.get_album_files(&sid).expect("after album_files");
                    let after_mems = store.get_memberships(&sid).expect("after mems");
                    assert_eq!(
                        after_song, before_song,
                        "disallowed transition {from} -> {to} mutated song row"
                    );
                    assert_eq!(
                        after_album_files, before_album_files,
                        "disallowed transition {from} -> {to} mutated album_files"
                    );
                    assert_eq!(
                        after_mems, before_mems,
                        "disallowed transition {from} -> {to} mutated memberships"
                    );
                    disallowed_checked += 1;
                }
            }
        }

        assert_eq!(allowed_checked, ALLOWED_SONG_TRANSITIONS.len());
        assert_eq!(
            allowed_checked + disallowed_checked,
            SongStatus::ALL.len() * SongStatus::ALL.len()
        );

        // Verify method-specific guards when another method owns the `(from, to)` edge.
        let upg = seed_song_in_status(
            &store,
            &lifecycle,
            src,
            fid,
            "tf:guard-upg",
            SongStatus::UpgradeQueued,
        );
        assert!(matches!(
            lifecycle.mark_downloaded(&upg, Some("/staging/x.flac")),
            Err(SongError::InvalidTransition {
                from: SongStatus::UpgradeQueued,
                to: SongStatus::Downloaded,
                ..
            })
        ));
        let target = sample_delivery_target(src, fid);
        assert!(matches!(
            lifecycle.mark_delivered(&upg, &target.delivered_path, std::slice::from_ref(&target)),
            Err(SongError::InvalidTransition {
                from: SongStatus::UpgradeQueued,
                to: SongStatus::Delivered,
                ..
            })
        ));
        assert!(matches!(
            lifecycle.queue_upgrade(&upg, &sample_selection("p", "@@p\\x.flac", "flac")),
            Err(SongError::InvalidTransition {
                from: SongStatus::UpgradeQueued,
                to: SongStatus::UpgradeQueued,
                ..
            })
        ));

        let delivered = seed_song_in_status(
            &store,
            &lifecycle,
            src,
            fid,
            "tf:guard-deliv",
            SongStatus::Delivered,
        );
        assert!(matches!(
            lifecycle.defer_search_to_new(&delivered),
            Err(SongError::InvalidTransition {
                from: SongStatus::Delivered,
                to: SongStatus::New,
                ..
            })
        ));
        assert!(matches!(
            lifecycle.restore_after_outage(
                &delivered,
                &PreSearchSnapshot {
                    search_attempts: 0,
                    last_search_date: None,
                },
            ),
            Err(SongError::InvalidTransition {
                from: SongStatus::Delivered,
                to: SongStatus::New,
                ..
            })
        ));
        assert!(matches!(
            lifecycle.reset_missing_staging(&delivered),
            Err(SongError::InvalidTransition {
                from: SongStatus::Delivered,
                to: SongStatus::New,
                ..
            })
        ));
        assert!(matches!(
            lifecycle.reset_album_for_retry(&delivered, false),
            Err(SongError::InvalidTransition {
                from: SongStatus::Delivered,
                to: SongStatus::New,
                ..
            })
        ));
    }

    #[test]
    fn exhaustive_membership_transition_table_matches_every_allowed_and_disallowed_pair() {
        let db = open_test_db();
        let src = seed_source(&db, 1, "List", "List", true, None);
        let fid = seed_file(&db, 20, "/dest/List/Track.flac", 12_345);
        let store = SongStore::new(Arc::clone(&db));
        let lifecycle = SongLifecycle::new(store.clone());

        let mut allowed_checked = 0usize;
        let mut disallowed_checked = 0usize;

        for (i, &from) in MembershipStatus::ALL.iter().enumerate() {
            for (j, &to) in MembershipStatus::ALL.iter().enumerate() {
                let sid = SongId::new(format!("tf:mem-{i}-{j}")).expect("id");
                store
                    .add_songs(
                        &[NewSong {
                            source_id: sid.clone(),
                            source_type: SourceType::Textfile,
                            search_mode: SearchMode::Track,
                            raw_title: "A - B".to_string(),
                            artist: "A".to_string(),
                            title: "B".to_string(),
                            version: None,
                            source_table_id: Some(src),
                        }],
                        Some(src),
                    )
                    .expect("add song");

                let target = DeliveryCommitTarget {
                    source_pk: src,
                    delivered_path: "List/Track.flac".to_string(),
                    delivered_file_id: Some(fid),
                    delivered_size: Some(12_345),
                };

                // Reach `from` from `Pending`.
                match from {
                    MembershipStatus::Pending => {}
                    MembershipStatus::Delivered => {
                        lifecycle
                            .set_membership_status(
                                &sid,
                                src,
                                MembershipStatus::Delivered,
                                Some(&target),
                            )
                            .expect("Pending -> Delivered");
                    }
                    MembershipStatus::Missing => {
                        lifecycle
                            .set_membership_status(&sid, src, MembershipStatus::Missing, None)
                            .expect("Pending -> Missing");
                    }
                    MembershipStatus::Failed => {
                        lifecycle
                            .set_membership_status(&sid, src, MembershipStatus::Failed, None)
                            .expect("Pending -> Failed");
                    }
                }

                let before = store.get_memberships(&sid).expect("before")[0].clone();
                assert_eq!(before.status, from);

                let maybe_target = (to == MembershipStatus::Delivered).then_some(&target);
                let result = lifecycle.set_membership_status(&sid, src, to, maybe_target);

                if is_allowed_membership_transition(from, to) {
                    assert!(
                        result.is_ok(),
                        "expected allowed membership {from} -> {to} to succeed, got {result:?}"
                    );
                    let after = store.get_memberships(&sid).expect("after")[0].clone();
                    assert_eq!(after.status, to);
                    allowed_checked += 1;
                } else {
                    match result {
                        Err(SongError::InvalidMembershipTransition {
                            song_id,
                            source_pk,
                            from: err_from,
                            to: err_to,
                        }) => {
                            assert_eq!(song_id, sid);
                            assert_eq!(source_pk, src);
                            assert_eq!(err_from, from);
                            assert_eq!(err_to, to);
                        }
                        other => panic!(
                            "expected InvalidMembershipTransition({from} -> {to}), got {other:?}"
                        ),
                    }
                    let after = store.get_memberships(&sid).expect("after")[0].clone();
                    assert_eq!(
                        after, before,
                        "disallowed membership transition {from} -> {to} mutated row"
                    );
                    disallowed_checked += 1;
                }
            }
        }

        assert_eq!(allowed_checked, ALLOWED_MEMBERSHIP_TRANSITIONS.len());
        assert_eq!(
            allowed_checked + disallowed_checked,
            MembershipStatus::ALL.len() * MembershipStatus::ALL.len()
        );
    }

    #[test]
    fn manual_single_file_and_folder_enqueue_and_retry_preserve_delivery_records() {
        let db = open_test_db();
        let src_active = seed_source(&db, 1, "Active", "Active", true, None);
        let src_disabled = seed_source(&db, 2, "Disabled", "Disabled", false, None);
        let src_deleted = seed_source(
            &db,
            3,
            "Deleted",
            "Deleted",
            true,
            Some("2026-12-07T00:00:00Z"),
        );
        let fid_track = seed_file(&db, 50, "/dest/Active/Artist - Title.mp3", 8_000_000);
        let fid_alb = seed_file(&db, 51, "/dest/Active/Alb/01.flac", 15_000_000);

        let store = SongStore::new(Arc::clone(&db));
        let lifecycle = SongLifecycle::new(store.clone());

        // 1. Track-mode delivered song across active, disabled, and deleted sources.
        let sid = seed_song_in_status(
            &store,
            &lifecycle,
            src_active,
            fid_track,
            "tf:manual-track",
            SongStatus::Downloaded,
        );
        let base_song = store.get_song(&sid).expect("get").expect("exists");
        let extra = NewSong {
            source_id: sid.clone(),
            source_type: base_song.source_type,
            search_mode: base_song.search_mode,
            raw_title: base_song.raw_title.clone(),
            artist: base_song.artist.clone(),
            title: base_song.title.clone(),
            version: None,
            source_table_id: None,
        };
        store
            .add_songs(std::slice::from_ref(&extra), Some(src_disabled))
            .expect("attach disabled");
        store
            .add_songs(&[extra], Some(src_deleted))
            .expect("attach deleted");

        let targets = vec![
            DeliveryCommitTarget {
                source_pk: src_active,
                delivered_path: "Active/Artist - Title.mp3".to_string(),
                delivered_file_id: Some(fid_track),
                delivered_size: Some(8_000_000),
            },
            DeliveryCommitTarget {
                source_pk: src_disabled,
                delivered_path: "Disabled/Artist - Title.mp3".to_string(),
                delivered_file_id: Some(fid_track),
                delivered_size: Some(8_000_000),
            },
            DeliveryCommitTarget {
                source_pk: src_deleted,
                delivered_path: "Deleted/Artist - Title.mp3".to_string(),
                delivered_file_id: Some(fid_track),
                delivered_size: Some(8_000_000),
            },
        ];
        lifecycle
            .mark_delivered(&sid, "Active/Artist - Title.mp3", &targets)
            .expect("deliver to all 3 sources");
        store
            .replace_delivered_album_files(
                &sid,
                src_active,
                &[DeliveredAlbumFileRecord {
                    song_id: sid.clone(),
                    source_pk: src_active,
                    file_id: fid_alb,
                    rel_in_album: "01.flac".to_string(),
                    delivered_size: Some(15_000_000),
                }],
            )
            .expect("record delivered album file");
        store
            .record_stall_progress(
                &sid,
                &StallProgressUpdate {
                    stall_check_bytes: Some(512),
                    stall_check_time: Some("2026-12-07T00:10:00Z".to_string()),
                    stall_active_secs: 600,
                },
            )
            .expect("set stall counters");

        // Manual single-file enqueue on track-mode song preserves search_mode=Track and delivery
        // records, clears local_path/date_delivered/stall counters, and adds no album_files.
        lifecycle
            .enqueue_manual_file(&sid, &sample_manual_file())
            .expect("manual single-file enqueue");
        let after_file = store.get_song(&sid).expect("get").expect("row");
        assert_eq!(after_file.status, SongStatus::Queued);
        assert_eq!(after_file.search_mode, SearchMode::Track);
        assert_eq!(after_file.selected_format.as_deref(), Some("flac"));
        assert_eq!(after_file.date_delivered, None);
        assert_eq!(after_file.local_path, None);
        assert_eq!(after_file.stall_check_bytes, None);
        assert_eq!(after_file.stall_check_time, None);
        assert_eq!(after_file.stall_active_secs, 0);
        assert_eq!(
            after_file.delivered_path.as_deref(),
            Some("Active/Artist - Title.mp3")
        );
        assert!(store
            .get_album_files(&sid)
            .expect("no album files")
            .is_empty());

        // Manual folder enqueue switches search_mode to Album, transitions to Downloading, and
        // replaces album_files atomically while preserving delivery records.
        let folder_input = ManualEnqueueFolder {
            username: PeerUsername::new("album_peer").expect("peer"),
            files: vec![
                NewAlbumFile {
                    filename: RemotePath::new("@@album_peer\\Alb\\01.flac").expect("p1"),
                    size: NonZeroU64::new(10_000_000).expect("s1"),
                    extension: "flac".to_string(),
                },
                NewAlbumFile {
                    filename: RemotePath::new("@@album_peer\\Alb\\02.flac").expect("p2"),
                    size: NonZeroU64::new(11_000_000).expect("s2"),
                    extension: "flac".to_string(),
                },
            ],
        };
        let inserted = lifecycle
            .enqueue_manual_folder(&sid, &folder_input)
            .expect("manual folder enqueue");
        assert_eq!(inserted, 2);
        let after_folder = store.get_song(&sid).expect("get").expect("row");
        assert_eq!(after_folder.status, SongStatus::Downloading);
        assert_eq!(after_folder.search_mode, SearchMode::Album);
        assert_eq!(store.get_album_files(&sid).expect("album files").len(), 2);

        // Manual single-file enqueue while in album mode preserves search_mode=Album and appends
        // an album_files row.
        lifecycle
            .enqueue_manual_file(&sid, &sample_manual_file())
            .expect("manual single-file enqueue on album");
        let after_album_file = store.get_song(&sid).expect("get").expect("row");
        assert_eq!(after_album_file.status, SongStatus::Queued);
        assert_eq!(after_album_file.search_mode, SearchMode::Album);
        assert_eq!(store.get_album_files(&sid).expect("appended").len(), 3);

        // Retry resets song to New, deletes album_files, resets ONLY active memberships to Pending,
        // and PRESERVES delivered_path, delivered_file_id, delivered_size, and delivered_album_files!
        store
            .add_failed_peer(&sid, &PeerUsername::new("bad_peer").expect("peer"))
            .expect("add failed peer");
        lifecycle.retry_song(&sid).expect("retry song");

        let after_retry = store.get_song(&sid).expect("get").expect("row");
        assert_eq!(after_retry.status, SongStatus::New);
        assert_eq!(after_retry.search_attempts, 0);
        assert_eq!(after_retry.failed_peers_json, None);
        assert_eq!(after_retry.selected_filename, None);
        assert_eq!(after_retry.slsk_username, None);
        assert_eq!(after_retry.stall_active_secs, 0);
        assert_eq!(after_retry.alt_source_count, 0);
        assert_eq!(
            after_retry.delivered_path.as_deref(),
            Some("Active/Artist - Title.mp3")
        );
        assert!(store.get_album_files(&sid).expect("cleared").is_empty());

        let mems = store.get_memberships(&sid).expect("mems after retry");
        assert_eq!(mems.len(), 3);
        let active_mem = mems
            .iter()
            .find(|m| m.source_pk == src_active)
            .expect("active");
        assert_eq!(active_mem.status, MembershipStatus::Pending);
        assert_eq!(
            active_mem.delivered_path.as_deref(),
            Some("Active/Artist - Title.mp3")
        );
        assert_eq!(active_mem.delivered_file_id, Some(fid_track));
        assert_eq!(active_mem.delivered_size, Some(8_000_000));

        let disabled_mem = mems
            .iter()
            .find(|m| m.source_pk == src_disabled)
            .expect("disabled");
        assert_eq!(disabled_mem.status, MembershipStatus::Delivered);
        let deleted_mem = mems
            .iter()
            .find(|m| m.source_pk == src_deleted)
            .expect("deleted");
        assert_eq!(deleted_mem.status, MembershipStatus::Delivered);

        let delivered_alb_rows = store
            .get_delivered_album_files(&sid, src_active)
            .expect("preserved delivered_album_files");
        assert_eq!(delivered_alb_rows.len(), 1);
        assert_eq!(delivered_alb_rows[0].file_id, fid_alb);
    }

    #[test]
    fn search_outage_upgrade_restore_batch_resets_and_metrics_behave_per_spec() {
        let db = open_test_db();
        let src = seed_source(&db, 1, "Main", "Café del Mar", true, None);
        let fid1 = seed_file(&db, 60, "/dest/Café del Mar/Track.flac", 12_000_000);
        let fid2 = seed_file(&db, 61, "/dest/Café del Mar/Album/01.flac", 14_000_000);
        let store = SongStore::new(Arc::clone(&db));
        let lifecycle = SongLifecycle::new(store.clone());

        // Search outage restore does not burn search_attempts; defer keeps incremented attempts.
        let sid = seed_song_in_status(&store, &lifecycle, src, fid1, "tf:outage", SongStatus::New);
        let snap = lifecycle.begin_search(&sid).expect("begin search 1");
        assert_eq!(snap.search_attempts, 0);
        assert_eq!(snap.last_search_date, None);
        assert_eq!(
            store
                .get_song(&sid)
                .expect("get")
                .expect("row")
                .search_attempts,
            1
        );

        lifecycle
            .restore_after_outage(&sid, &snap)
            .expect("restore outage");
        let restored = store.get_song(&sid).expect("get").expect("row");
        assert_eq!(restored.status, SongStatus::New);
        assert_eq!(restored.search_attempts, 0);
        assert_eq!(restored.last_search_date, None);

        lifecycle.begin_search(&sid).expect("begin search 2");
        lifecycle.defer_search_to_new(&sid).expect("defer search");
        let deferred = store.get_song(&sid).expect("get").expect("row");
        assert_eq!(deferred.status, SongStatus::New);
        assert_eq!(deferred.search_attempts, 1);
        assert!(deferred.last_search_date.is_some());

        // Upgrade restore resets selected_format to mp3 and clears stall / alt_source_count.
        let upg_id = seed_song_in_status(
            &store,
            &lifecycle,
            src,
            fid1,
            "tf:upg-restore",
            SongStatus::UpgradeQueued,
        );
        lifecycle
            .queue_alternative_peer(
                &upg_id,
                &sample_selection("peer2", "@@peer2\\track.flac", "flac"),
            )
            .expect("queue alt peer");
        assert_eq!(
            store
                .get_song(&upg_id)
                .expect("get")
                .expect("row")
                .alt_source_count,
            1
        );
        lifecycle
            .restore_failed_upgrade(&upg_id, SongStatus::Delivered)
            .expect("restore failed upgrade");
        let restored_upg = store.get_song(&upg_id).expect("get").expect("row");
        assert_eq!(restored_upg.status, SongStatus::Delivered);
        assert_eq!(restored_upg.selected_format.as_deref(), Some("mp3"));
        assert_eq!(restored_upg.alt_source_count, 0);

        // Missing staging FLAC on Upgraded returns to Delivered with mp3 format.
        let upg_missing = seed_song_in_status(
            &store,
            &lifecycle,
            src,
            fid1,
            "tf:upg-missing",
            SongStatus::Upgraded,
        );
        lifecycle
            .restore_upgrade_missing_staging(&upg_missing)
            .expect("restore missing staging");
        let restored_ms = store.get_song(&upg_missing).expect("get").expect("row");
        assert_eq!(restored_ms.status, SongStatus::Delivered);
        assert_eq!(restored_ms.local_path, None);
        assert_eq!(restored_ms.selected_format.as_deref(), Some("mp3"));

        // Album reset from Downloading increments alt_source_count and preserves failed_peers_json.
        let alb_id = SongId::new("dc:alb-retry").expect("id");
        store
            .add_songs(
                &[NewSong {
                    source_id: alb_id.clone(),
                    source_type: SourceType::Discogs,
                    search_mode: SearchMode::Album,
                    raw_title: "Artist - Album".to_string(),
                    artist: "Artist".to_string(),
                    title: "Album".to_string(),
                    version: None,
                    source_table_id: Some(src),
                }],
                Some(src),
            )
            .expect("add album");
        lifecycle.begin_search(&alb_id).expect("alb search");
        lifecycle
            .mark_downloading_album_from_search(
                &alb_id,
                &PeerUsername::new("bad_alb_peer").expect("peer"),
                &sample_album_files(),
            )
            .expect("alb downloading");
        store
            .add_failed_peer(&alb_id, &PeerUsername::new("bad_alb_peer").expect("peer"))
            .expect("record failed peer");
        lifecycle
            .reset_album_for_retry(&alb_id, true)
            .expect("reset album from downloading");
        let alb_after = store.get_song(&alb_id).expect("get").expect("row");
        assert_eq!(alb_after.status, SongStatus::New);
        assert_eq!(alb_after.alt_source_count, 1);
        assert_eq!(store.get_failed_peers(&alb_id).expect("peers").len(), 1);
        assert!(store.get_album_files(&alb_id).expect("cleared").is_empty());

        // Missing membership filter & deterministic library track/playlist IDs (with NFC/NFD parity).
        let track_nfd_path = "Cafe\u{0301} del Mar/Bjo\u{0308}rk - Jo\u{0301}ga.flac";
        let track_nfc_path = "Caf\u{00e9} del Mar/Bj\u{00f6}rk - J\u{00f3}ga.flac";
        let track_deliv = seed_song_in_status(
            &store,
            &lifecycle,
            src,
            fid1,
            "tf:nfc-track",
            SongStatus::Downloaded,
        );
        lifecycle
            .mark_delivered(
                &track_deliv,
                track_nfd_path,
                &[DeliveryCommitTarget {
                    source_pk: src,
                    delivered_path: track_nfd_path.to_string(),
                    delivered_file_id: Some(fid1),
                    delivered_size: Some(12_000_000),
                }],
            )
            .expect("deliver track");

        let alb_deliv = SongId::new("dc:nfc-album").expect("id");
        store
            .add_songs(
                &[NewSong {
                    source_id: alb_deliv.clone(),
                    source_type: SourceType::Discogs,
                    search_mode: SearchMode::Album,
                    raw_title: "Bjork - Homogenic".to_string(),
                    artist: "Bjork".to_string(),
                    title: "Homogenic".to_string(),
                    version: None,
                    source_table_id: Some(src),
                }],
                Some(src),
            )
            .expect("add album");
        lifecycle.begin_search(&alb_deliv).expect("search");
        lifecycle
            .mark_downloading_album_from_search(
                &alb_deliv,
                &PeerUsername::new("p").expect("p"),
                &sample_album_files(),
            )
            .expect("downloading");
        lifecycle
            .mark_downloaded(&alb_deliv, Some("/staging/Homogenic"))
            .expect("downloaded");
        let alb_path = "Caf\u{00e9} del Mar/Bjork - Homogenic";
        lifecycle
            .mark_delivered(
                &alb_deliv,
                alb_path,
                &[DeliveryCommitTarget {
                    source_pk: src,
                    delivered_path: alb_path.to_string(),
                    delivered_file_id: Some(fid2),
                    delivered_size: Some(14_000_000),
                }],
            )
            .expect("deliver album");

        // Mark one membership Missing and check `SourceSongStatusFilter::MissingMembership`.
        lifecycle
            .set_membership_status(&sid, src, MembershipStatus::Missing, None)
            .expect("mark missing");

        let missing_page = store
            .get_source_songs(
                src,
                &SourceSongsQuery {
                    status: Some(SourceSongStatusFilter::MissingMembership),
                    ..SourceSongsQuery::default()
                },
            )
            .expect("missing page");
        assert_eq!(missing_page.total, 1);
        assert_eq!(missing_page.songs[0].song_id, sid);
        assert_eq!(
            missing_page.songs[0].membership_status,
            Some(MembershipStatus::Missing)
        );

        let all_page = store
            .get_source_songs(
                src,
                &SourceSongsQuery {
                    sort: SourceSongsSort::Title,
                    dir: SortDirection::Asc,
                    ..SourceSongsQuery::default()
                },
            )
            .expect("all page");
        let track_row = all_page
            .songs
            .iter()
            .find(|r| r.song_id == track_deliv)
            .expect("track row");
        assert_eq!(
            track_row.library_track_id.as_deref(),
            Some(compute_track_id("dest", track_nfc_path).as_str())
        );
        assert_eq!(track_row.library_playlist_id, None);

        let album_row = all_page
            .songs
            .iter()
            .find(|r| r.song_id == alb_deliv)
            .expect("album row");
        assert_eq!(album_row.library_track_id, None);
        assert_eq!(
            album_row.library_playlist_id.as_deref(),
            Some(compute_folder_id("dest", alb_path).as_str())
        );

        // Batch resets: with cooldown_days = 0, not_found / no_match / stalled reset cleanly.
        let nf_track = seed_song_in_status(
            &store,
            &lifecycle,
            src,
            fid1,
            "tf:batch-nf",
            SongStatus::NotFound,
        );
        let nm_track = seed_song_in_status(
            &store,
            &lifecycle,
            src,
            fid1,
            "tf:batch-nm",
            SongStatus::NoMatch,
        );
        let st_track = seed_song_in_status(
            &store,
            &lifecycle,
            src,
            fid1,
            "tf:batch-st",
            SongStatus::Stalled,
        );
        let nf_alb = SongId::new("dc:batch-alb-nf").expect("id");
        store
            .add_songs(
                &[NewSong {
                    source_id: nf_alb.clone(),
                    source_type: SourceType::Discogs,
                    search_mode: SearchMode::Album,
                    raw_title: "A - B".to_string(),
                    artist: "A".to_string(),
                    title: "B".to_string(),
                    version: None,
                    source_table_id: Some(src),
                }],
                Some(src),
            )
            .expect("add nf alb");
        lifecycle.begin_search(&nf_alb).expect("alb search");
        lifecycle.mark_not_found(&nf_alb).expect("alb not_found");

        // With 7-day cooldown, freshly searched songs are NOT reset.
        let skipped_tracks = lifecycle.reset_retryable_tracks(7).expect("7d tracks");
        assert_eq!(skipped_tracks.total(), 0);
        assert_eq!(lifecycle.reset_retryable_albums(7).expect("7d albums"), 0);

        // With 0-day cooldown, all retryable active-source songs reset.
        let reset_tracks = lifecycle.reset_retryable_tracks(0).expect("0d tracks");
        assert_eq!(reset_tracks.not_found, 1);
        assert_eq!(reset_tracks.no_match, 1);
        assert_eq!(reset_tracks.stalled, 1);
        assert_eq!(
            store.get_song(&nf_track).expect("nf").expect("row").status,
            SongStatus::New
        );
        assert_eq!(
            store.get_song(&nm_track).expect("nm").expect("row").status,
            SongStatus::New
        );
        assert_eq!(
            store.get_song(&st_track).expect("st").expect("row").status,
            SongStatus::New
        );
        assert_eq!(lifecycle.reset_retryable_albums(0).expect("0d albums"), 1);
        let reset_alb = store.get_song(&nf_alb).expect("alb").expect("row");
        assert_eq!(reset_alb.status, SongStatus::New);
        assert_eq!(reset_alb.search_attempts, 0);
    }

    #[test]
    fn file_backed_app_db_exposes_song_store_and_lifecycle_writes_to_read_connection() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db_path = tmp.path().join("songs-read-visibility.db");
        let db = Arc::new(
            AppDb::open(&db_path, &[core_migrations(), sync_migrations()])
                .expect("open file-backed db"),
        );

        let src = seed_source(&db, 1, "Crate", "Crate", true, None);
        let fid = seed_file(&db, 77, "/dest/Crate/Artist - Track.flac", 30_000_000);
        let store = SongStore::new(Arc::clone(&db));
        let lifecycle = SongLifecycle::new(store.clone());

        let sid = SongId::new("tf:file-backed-1").expect("id");
        assert_eq!(
            store
                .add_songs(
                    &[NewSong {
                        source_id: sid.clone(),
                        source_type: SourceType::Textfile,
                        search_mode: SearchMode::Track,
                        raw_title: "Artist - Track".to_string(),
                        artist: "Artist".to_string(),
                        title: "Track".to_string(),
                        version: None,
                        source_table_id: Some(src),
                    }],
                    Some(src),
                )
                .expect("add song"),
            1
        );

        // Immediately visible through the separate read-only connection.
        assert_eq!(
            store
                .get_song(&sid)
                .expect("read after add")
                .expect("row")
                .status,
            SongStatus::New
        );

        lifecycle.begin_search(&sid).expect("searching");
        lifecycle
            .mark_queued_from_search(
                &sid,
                &sample_selection("peer", "@@peer\\track.flac", "flac"),
            )
            .expect("queued");
        lifecycle
            .mark_downloaded(&sid, Some("/staging/track.flac"))
            .expect("downloaded");
        let target = DeliveryCommitTarget {
            source_pk: src,
            delivered_path: "Crate/Artist - Track.flac".to_string(),
            delivered_file_id: Some(fid),
            delivered_size: Some(30_000_000),
        };
        let mirror = target.delivered_path.clone();
        lifecycle
            .mark_delivered(&sid, &mirror, &[target])
            .expect("delivered");

        let read_song = store
            .get_song(&sid)
            .expect("read after deliver")
            .expect("row");
        assert_eq!(read_song.status, SongStatus::Delivered);
        let read_metrics = store.compute_source_metrics(src).expect("read metrics");
        assert_eq!(read_metrics.delivered, 1);
        assert_eq!(read_metrics.total, 1);

        let page = store
            .get_source_songs(src, &SourceSongsQuery::default())
            .expect("read source songs");
        assert_eq!(page.total, 1);
        assert_eq!(
            page.songs[0].library_track_id.as_deref(),
            Some(compute_track_id("dest", "Crate/Artist - Track.flac").as_str())
        );

        let fk_violations: usize = db
            .read(|conn| {
                let mut stmt = conn.prepare("PRAGMA foreign_key_check")?;
                let count = stmt.query_map([], |_| Ok(()))?.count();
                Ok::<_, AppDbError>(count)
            })
            .expect("fk check");
        assert_eq!(fk_violations, 0);

        db.close().expect("close file-backed db");
    }

    #[test]
    fn metrics_bucket_rules_removal_atomicity_and_album_attempt_cap_hold() {
        let db = open_test_db();
        let src_a = seed_source(&db, 1, "A", "FolderA", true, None);
        let src_b = seed_source(&db, 2, "B", "FolderB", true, None);
        let src_disabled = seed_source(&db, 3, "Off", "FolderOff", false, None);
        let fid = seed_file(&db, 80, "/dest/FolderA/Track.flac", 11_000_000);
        let store = SongStore::new(Arc::clone(&db));
        let lifecycle = SongLifecycle::new(store.clone());

        // 1. Transaction atomicity on mark_delivered: if second target membership is Failed,
        //    neither first membership nor songs.status changes.
        let atomic_id = seed_song_in_status(
            &store,
            &lifecycle,
            src_a,
            fid,
            "tf:atomic-deliv",
            SongStatus::Downloaded,
        );
        let atomic_song = store.get_song(&atomic_id).expect("get").expect("row");
        store
            .add_songs(
                &[NewSong {
                    source_id: atomic_id.clone(),
                    source_type: atomic_song.source_type,
                    search_mode: atomic_song.search_mode,
                    raw_title: atomic_song.raw_title,
                    artist: atomic_song.artist,
                    title: atomic_song.title,
                    version: None,
                    source_table_id: Some(src_b),
                }],
                Some(src_b),
            )
            .expect("attach src_b");
        lifecycle
            .set_membership_status(&atomic_id, src_b, MembershipStatus::Failed, None)
            .expect("fail src_b membership");

        let atomic_err = lifecycle.mark_delivered(
            &atomic_id,
            "FolderA/Track.flac",
            &[
                DeliveryCommitTarget {
                    source_pk: src_a,
                    delivered_path: "FolderA/Track.flac".to_string(),
                    delivered_file_id: Some(fid),
                    delivered_size: Some(11_000_000),
                },
                DeliveryCommitTarget {
                    source_pk: src_b,
                    delivered_path: "FolderB/Track.flac".to_string(),
                    delivered_file_id: Some(fid),
                    delivered_size: Some(11_000_000),
                },
            ],
        );
        assert!(matches!(
            atomic_err,
            Err(SongError::InvalidMembershipTransition {
                from: MembershipStatus::Failed,
                to: MembershipStatus::Delivered,
                ..
            })
        ));
        assert_eq!(
            store
                .get_song(&atomic_id)
                .expect("get")
                .expect("row")
                .status,
            SongStatus::Downloaded
        );
        let mems_atomic = store.get_memberships(&atomic_id).expect("mems");
        assert_eq!(
            mems_atomic
                .iter()
                .find(|m| m.source_pk == src_a)
                .expect("a")
                .status,
            MembershipStatus::Pending
        );

        // 2. mark_removed with mark_active_memberships_failed = true fails active memberships
        //    while leaving disabled memberships unchanged.
        let rem_id = seed_song_in_status(&store, &lifecycle, src_a, fid, "tf:rem", SongStatus::New);
        let rem_song = store.get_song(&rem_id).expect("get").expect("row");
        store
            .add_songs(
                &[NewSong {
                    source_id: rem_id.clone(),
                    source_type: rem_song.source_type,
                    search_mode: rem_song.search_mode,
                    raw_title: rem_song.raw_title,
                    artist: rem_song.artist,
                    title: rem_song.title,
                    version: None,
                    source_table_id: Some(src_disabled),
                }],
                Some(src_disabled),
            )
            .expect("attach disabled");
        lifecycle
            .mark_removed(&rem_id, true)
            .expect("mark removed failing active");
        let rem_mems = store.get_memberships(&rem_id).expect("rem mems");
        assert_eq!(
            rem_mems
                .iter()
                .find(|m| m.source_pk == src_a)
                .expect("a")
                .status,
            MembershipStatus::Failed
        );
        assert_eq!(
            rem_mems
                .iter()
                .find(|m| m.source_pk == src_disabled)
                .expect("disabled")
                .status,
            MembershipStatus::Pending
        );

        // 3. Album search attempt cap (< 10) in get_pending_albums.
        let cap_alb = SongId::new("dc:cap-alb").expect("id");
        store
            .add_songs(
                &[NewSong {
                    source_id: cap_alb.clone(),
                    source_type: SourceType::Discogs,
                    search_mode: SearchMode::Album,
                    raw_title: "Cap - Album".to_string(),
                    artist: "Cap".to_string(),
                    title: "Album".to_string(),
                    version: None,
                    source_table_id: Some(src_a),
                }],
                Some(src_a),
            )
            .expect("add cap alb");
        for attempt in 1..=9 {
            lifecycle.begin_search(&cap_alb).expect("search");
            lifecycle.defer_search_to_new(&cap_alb).expect("defer");
            assert!(
                store
                    .get_pending_albums()
                    .expect("pending")
                    .iter()
                    .any(|s| s.source_id == cap_alb),
                "album should remain pending at attempt {attempt}"
            );
        }
        lifecycle.begin_search(&cap_alb).expect("search 10");
        lifecycle.defer_search_to_new(&cap_alb).expect("defer 10");
        assert!(
            !store
                .get_pending_albums()
                .expect("pending after 10")
                .iter()
                .any(|s| s.source_id == cap_alb),
            "album must drop out of get_pending_albums at 10 attempts"
        );

        // 4. Exhaustive bucket classification in compute_source_metrics / compute_metrics_for_all_sources
        //    on a dedicated clean source:
        let src_m = seed_source(&db, 10, "Metrics", "Metrics", true, None);
        // - New + Pending -> pending=1, active=0
        seed_song_in_status(&store, &lifecycle, src_m, fid, "tf:m-new", SongStatus::New);
        // - Queued + Pending -> pending=1, active=1
        seed_song_in_status(&store, &lifecycle, src_m, fid, "tf:m-q", SongStatus::Queued);
        // - UpgradeQueued with membership Delivered -> delivered=1 (membership Delivered overrides!)
        seed_song_in_status(
            &store,
            &lifecycle,
            src_m,
            fid,
            "tf:m-upgq-deliv",
            SongStatus::UpgradeQueued,
        );
        // - Delivered song whose membership was marked Missing -> failed=1 (membership Missing overrides!)
        let m_deliv_missing = seed_song_in_status(
            &store,
            &lifecycle,
            src_m,
            fid,
            "tf:m-deliv-missing",
            SongStatus::Delivered,
        );
        lifecycle
            .set_membership_status(&m_deliv_missing, src_m, MembershipStatus::Missing, None)
            .expect("mark missing");
        // - Upgraded with date_delivered = None (via Downloaded -> UpgradeQueued -> Upgraded) -> pending=1, active=0
        let m_upg_nodeliv = seed_song_in_status(
            &store,
            &lifecycle,
            src_m,
            fid,
            "tf:m-upg-nodeliv",
            SongStatus::Downloaded,
        );
        lifecycle
            .queue_upgrade(
                &m_upg_nodeliv,
                &sample_selection("p", "@@p\\f.flac", "flac"),
            )
            .expect("queue upgrade from downloaded");
        lifecycle
            .mark_upgraded(&m_upg_nodeliv, Some("/staging/f.flac"))
            .expect("mark upgraded");
        // - NotFound + Pending -> failed=1
        seed_song_in_status(
            &store,
            &lifecycle,
            src_m,
            fid,
            "tf:m-nf",
            SongStatus::NotFound,
        );
        // - Legacy row with source_table_id = src_m and NO source_songs row -> counted once as pending=1
        db.transaction(|tx| {
            tx.execute(
                "INSERT INTO songs (source_id, source_type, search_mode, raw_title, artist, title, status, date_added, source_table_id)
                 VALUES ('yt:legacy-only', 'youtube', 'track', 'Legacy - Song', 'Legacy', 'Song', 'new', '2026-12-07T00:00:00Z', ?1)",
                [src_m.get()],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("seed legacy row");

        let single = store.compute_source_metrics(src_m).expect("single metrics");
        let all = store
            .compute_metrics_for_all_sources()
            .expect("all metrics");
        assert_eq!(single, *all.get(&src_m).expect("src_m in all"));
        assert_eq!(single.total, 7);
        assert_eq!(single.delivered, 1); // m-upgq-deliv
        assert_eq!(single.failed, 2); // m-deliv-missing + m-nf
        assert_eq!(single.pending, 4); // m-new + m-q + m-upg-nodeliv + legacy-only
        assert_eq!(single.active, 1); // m-q

        // Empty source has total_pages == 1 in get_source_songs and zero metrics.
        let src_empty = seed_source(&db, 11, "Empty", "Empty", true, None);
        let empty_page = store
            .get_source_songs(src_empty, &SourceSongsQuery::default())
            .expect("empty source page");
        assert_eq!(empty_page.total, 0);
        assert_eq!(empty_page.total_pages, 1);
        assert_eq!(empty_page.metrics, SourceMetrics::default());
        assert!(!all.contains_key(&src_empty));
    }
}
