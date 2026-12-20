//! Song persistence and lifecycle state machine (`SongStore` and `SongLifecycle`).
//!
//! # Architecture and design choice
//!
//! Two module layouts were compared before committing this skeleton.
//!
//! 1. Separate top-level modules `song_store` and `song_lifecycle`, with status-updating methods
//!    marked `pub(crate)` on `SongStore`. In that layout, `sources`, `manual_search`, `pipeline`,
//!    and `delivery` can call `SongStore` directly and skip transition checks, turning
//!    `CODING_STANDARDS.md` rule 1 into a convention instead of a compiler check.
//! 2. One `songs` module whose private `store` submodule owns every SQL statement on `songs`,
//!    `source_songs`, `album_files`, and `delivered_album_files`, and exposes status-mutating
//!    methods only as `pub(super)`. Because `store` is private to `songs`, ONLY `SongLifecycle`
//!    (in the sibling `lifecycle` submodule) can invoke status mutations, and the Rust compiler
//!    rejects any bypass from other modules or crates.
//!
//! This module uses layout 2.
//!
//! # Invariants
//!
//! - Every read runs on [`soulsync_core::app_db::AppDb::read`]. Every write runs inside one short
//!   [`soulsync_core::app_db::AppDb::transaction`] with zero locks held across network or disk I/O
//!   (`CODING_STANDARDS.md` rule 3) and zero SQLite destructive conflict-replacement SQL (rule 2).
//! - Retry transitions reset `songs.status` to `New` and active `source_songs.status` to `Pending`
//!   while preserving `delivered_path`, `delivered_file_id`, and `delivered_size` so Phase 5
//!   delivery can adopt existing files on disk without making `(2)` duplicates.

mod album_file_retry;
mod lifecycle;
mod store;
mod types;

pub use lifecycle::{
    is_allowed_album_file_transition, is_allowed_membership_transition, is_allowed_song_transition,
    SongLifecycle, ALLOWED_ALBUM_FILE_TRANSITIONS, ALLOWED_MEMBERSHIP_TRANSITIONS,
    ALLOWED_SONG_TRANSITIONS,
};
pub use store::SongStore;
#[cfg(test)]
pub(crate) use types::DeliveryCommitTarget;
pub use types::{
    ActiveMembership, AlbumDeliveryCommit, AlbumDeliveryCommitted, AlbumFileId, AlbumFilePlacement,
    AlbumFileRecord, AlbumFileRetry, AlbumFileStatus, AlbumPlacement, CommittedAlbumPlacement,
    CommittedPlacement, DeliveredAlbumFileLocation, DeliveredAlbumFileRecord,
    DeliveredFileLocation, DeliveredMembership, DeliveredStaging, DeliveryCandidate,
    DeliveryRecordRef, LibraryFileId, ManualEnqueueFile, ManualEnqueueFolder, MembershipStatus,
    NewAlbumFile, NewSong, PipelineRunRecord, PipelineRunStart, PreSearchSnapshot,
    QueueTrackSelection, RetryResetCounts, SearchMode, SongError, SongId, SongMembership,
    SongRecord, SongStatus, SongStatusNote, SortDirection, SourceMetrics, SourcePk, SourceSongRow,
    SourceSongStatusFilter, SourceSongsPageData, SourceSongsQuery, SourceSongsSort, SourceType,
    StagedBinding, StagingReferences, StallProgressUpdate, TrackDeliveryCommit,
    TrackDeliveryCommitted, TrackDeliveryKind, TrackPlacement,
};
pub(crate) use types::{SourceHold, StagedBindingRecord, StagedBindingWrite};

#[cfg(test)]
mod lifecycle_ops_tests;
