//! Domain types, branded IDs, status enums, query DTOs, and typed errors for [`super`].

use std::error::Error;
use std::fmt;
use std::num::NonZeroU64;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use soulsync_core::app_db::AppDbError;
use soulsync_core::library_db::{LibraryDbError, SeenFile};
use soulsync_core::settings::SettingsError;

use crate::pipeline::{HeadlineLevel, PipelineRunStatus};
use crate::slskd::{PeerUsername, RemotePath};
use crate::status::EngineRunCounts;

/// Validated non-empty identifier for a song (`songs.source_id`, such as `"tf:a1b2c3d4e5f6"` or
/// `"yt:dQw4w9WgXcQ"`).
///
/// Separate from library track IDs (`soulsync_core::track_id`) and database source primary keys
/// ([`SourcePk`]) so callers cannot swap them.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SongId(String);

impl SongId {
    /// Validate and wrap a song identifier.
    pub fn new(raw: impl Into<String>) -> Result<Self, SongError> {
        let value = raw.into();
        let trimmed = value.trim();
        if trimmed.is_empty() {
            return Err(SongError::InvalidId {
                kind: "song_id",
                reason: "song ID must not be empty".to_string(),
            });
        }
        if trimmed.contains('\0') {
            return Err(SongError::InvalidId {
                kind: "song_id",
                reason: "song ID must not contain NUL bytes".to_string(),
            });
        }
        Ok(Self(trimmed.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SongId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Validated positive primary key of a row in `sources` (`sources.id` / `source_songs.source_pk`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SourcePk(i64);

impl SourcePk {
    /// Wrap `id` when strictly positive (`> 0`).
    pub fn new(id: i64) -> Result<Self, SongError> {
        if id <= 0 {
            return Err(SongError::InvalidId {
                kind: "source_pk",
                reason: format!("source primary key must be positive, got {id}"),
            });
        }
        Ok(Self(id))
    }

    pub const fn get(self) -> i64 {
        self.0
    }
}

impl fmt::Display for SourcePk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Validated positive primary key of a row in `album_files` (`album_files.id`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AlbumFileId(i64);

impl AlbumFileId {
    pub fn new(id: i64) -> Result<Self, SongError> {
        if id <= 0 {
            return Err(SongError::InvalidId {
                kind: "album_file_id",
                reason: format!("album file ID must be positive, got {id}"),
            });
        }
        Ok(Self(id))
    }

    pub const fn get(self) -> i64 {
        self.0
    }
}

impl fmt::Display for AlbumFileId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Validated positive file ID referencing `files(file_id)` in `soulsync-core`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LibraryFileId(i64);

impl LibraryFileId {
    pub fn new(id: i64) -> Result<Self, SongError> {
        if id <= 0 {
            return Err(SongError::InvalidId {
                kind: "library_file_id",
                reason: format!("library file ID must be positive, got {id}"),
            });
        }
        Ok(Self(id))
    }

    pub const fn get(self) -> i64 {
        self.0
    }
}

impl fmt::Display for LibraryFileId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// All 13 lifecycle statuses a song can hold in `songs.status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SongStatus {
    New,
    Searching,
    Queued,
    Downloading,
    Downloaded,
    Delivered,
    NotFound,
    NoMatch,
    Stalled,
    StalledWaiting,
    UpgradeQueued,
    Upgraded,
    Removed,
}

impl SongStatus {
    /// Every valid [`SongStatus`] variant in canonical order (used by exhaustive lifecycle tests).
    pub const ALL: [Self; 13] = [
        Self::New,
        Self::Searching,
        Self::Queued,
        Self::Downloading,
        Self::Downloaded,
        Self::Delivered,
        Self::NotFound,
        Self::NoMatch,
        Self::Stalled,
        Self::StalledWaiting,
        Self::UpgradeQueued,
        Self::Upgraded,
        Self::Removed,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::New => "new",
            Self::Searching => "searching",
            Self::Queued => "queued",
            Self::Downloading => "downloading",
            Self::Downloaded => "downloaded",
            Self::Delivered => "delivered",
            Self::NotFound => "not_found",
            Self::NoMatch => "no_match",
            Self::Stalled => "stalled",
            Self::StalledWaiting => "stalled_waiting",
            Self::UpgradeQueued => "upgrade_queued",
            Self::Upgraded => "upgraded",
            Self::Removed => "removed",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, SongError> {
        match raw {
            "new" => Ok(Self::New),
            "searching" => Ok(Self::Searching),
            "queued" => Ok(Self::Queued),
            "downloading" => Ok(Self::Downloading),
            "downloaded" => Ok(Self::Downloaded),
            "delivered" => Ok(Self::Delivered),
            "not_found" => Ok(Self::NotFound),
            "no_match" => Ok(Self::NoMatch),
            "stalled" => Ok(Self::Stalled),
            "stalled_waiting" => Ok(Self::StalledWaiting),
            "upgrade_queued" => Ok(Self::UpgradeQueued),
            "upgraded" => Ok(Self::Upgraded),
            "removed" => Ok(Self::Removed),
            other => Err(SongError::InvalidStatus(other.to_string())),
        }
    }
}

impl fmt::Display for SongStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// All 4 statuses a song's source membership can hold in `source_songs.status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MembershipStatus {
    Pending,
    Delivered,
    Failed,
    Missing,
}

impl MembershipStatus {
    /// Every valid [`MembershipStatus`] variant in canonical order.
    pub const ALL: [Self; 4] = [Self::Pending, Self::Delivered, Self::Failed, Self::Missing];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Delivered => "delivered",
            Self::Failed => "failed",
            Self::Missing => "missing",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, SongError> {
        match raw {
            "pending" => Ok(Self::Pending),
            "delivered" => Ok(Self::Delivered),
            "failed" => Ok(Self::Failed),
            "missing" => Ok(Self::Missing),
            other => Err(SongError::InvalidMembershipStatus(other.to_string())),
        }
    }
}

impl fmt::Display for MembershipStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Status of one file tracked inside `album_files.status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlbumFileStatus {
    Queued,
    Downloaded,
    Failed,
}

impl AlbumFileStatus {
    pub const ALL: [Self; 3] = [Self::Queued, Self::Downloaded, Self::Failed];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Downloaded => "downloaded",
            Self::Failed => "failed",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, SongError> {
        match raw {
            "queued" => Ok(Self::Queued),
            "downloaded" => Ok(Self::Downloaded),
            "failed" => Ok(Self::Failed),
            other => Err(SongError::InvalidAlbumFileStatus(other.to_string())),
        }
    }
}

impl fmt::Display for AlbumFileStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Whether a song is searched and delivered as a single track or as an album folder.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchMode {
    Track,
    Album,
}

impl SearchMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Track => "track",
            Self::Album => "album",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, SongError> {
        match raw {
            "track" => Ok(Self::Track),
            "album" => Ok(Self::Album),
            other => Err(SongError::InvalidSearchMode(other.to_string())),
        }
    }
}

impl fmt::Display for SearchMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Supported source kinds stored in `sources.type` and `songs.source_type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceType {
    Youtube,
    Spotify,
    Discogs,
    Textfile,
}

impl SourceType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Youtube => "youtube",
            Self::Spotify => "spotify",
            Self::Discogs => "discogs",
            Self::Textfile => "textfile",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, SongError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "youtube" => Ok(Self::Youtube),
            "spotify" => Ok(Self::Spotify),
            "discogs" => Ok(Self::Discogs),
            "textfile" => Ok(Self::Textfile),
            _ => Err(SongError::InvalidSourceType(raw.to_string())),
        }
    }
}

impl fmt::Display for SourceType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Allowlisted sort column for paginated source song queries (`api_sources.py`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceSongsSort {
    #[default]
    DateAdded,
    Artist,
    Title,
    Status,
    DateDelivered,
    DateQueued,
}

/// Sort direction for paginated source song queries.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SortDirection {
    Asc,
    #[default]
    Desc,
}

/// Filter applied to the status dropdown on Source Detail (`"missing"` targets `source_songs.status`,
/// while every other value targets `songs.status`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceSongStatusFilter {
    Song(SongStatus),
    MissingMembership,
}

impl SourceSongStatusFilter {
    pub fn parse(raw: &str) -> Result<Self, SongError> {
        if raw == "missing" {
            return Ok(Self::MissingMembership);
        }
        SongStatus::parse(raw).map(Self::Song)
    }
}

/// Input entry passed to [`super::SongStore::add_songs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSong {
    pub source_id: SongId,
    pub source_type: SourceType,
    pub search_mode: SearchMode,
    pub raw_title: String,
    pub artist: String,
    pub title: String,
    pub version: Option<String>,
    pub source_table_id: Option<SourcePk>,
}

/// Complete row from the `songs` table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SongRecord {
    pub rowid: i64,
    pub source_id: SongId,
    pub source_type: SourceType,
    pub search_mode: SearchMode,
    pub raw_title: String,
    pub artist: String,
    pub title: String,
    pub version: Option<String>,
    pub status: SongStatus,
    pub date_added: String,
    pub date_downloaded: Option<String>,
    pub slsk_username: Option<PeerUsername>,
    pub selected_filename: Option<RemotePath>,
    pub selected_format: Option<String>,
    pub selected_bitrate: Option<u32>,
    pub date_queued: Option<String>,
    pub local_path: Option<String>,
    pub date_delivered: Option<String>,
    pub delivered_path: Option<String>,
    pub last_upgrade_check: Option<String>,
    pub stall_check_bytes: Option<u64>,
    pub stall_check_time: Option<String>,
    pub stall_active_secs: i64,
    pub alt_source_count: i64,
    pub last_search_date: Option<String>,
    pub search_attempts: i64,
    pub source_table_id: Option<SourcePk>,
    pub tracklist_json: Option<String>,
    pub failed_peers_json: Option<String>,
    /// The size of the transfer the song waits on, recorded at enqueue with `selected_filename`.
    /// `None` for a song queued before the column existed, or imported with none.
    pub selected_size: Option<u64>,
}

/// Row from `source_songs` associating a song with one source and its delivery record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SongMembership {
    pub song_id: SongId,
    pub source_pk: SourcePk,
    pub status: MembershipStatus,
    pub date_added: String,
    pub delivered_path: Option<String>,
    pub delivered_file_id: Option<LibraryFileId>,
    pub delivered_size: Option<u64>,
}

/// Active (enabled, non-deleted) source membership joined with source folder metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveMembership {
    pub source_pk: SourcePk,
    pub folder_name: String,
    pub source_name: String,
    pub status: MembershipStatus,
    pub delivered_path: Option<String>,
    pub delivered_file_id: Option<LibraryFileId>,
    pub delivered_size: Option<u64>,
}

/// Input item for inserting rows into `album_files`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewAlbumFile {
    pub filename: RemotePath,
    pub size: NonZeroU64,
    pub extension: String,
}

/// Row from `album_files`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlbumFileRecord {
    pub id: AlbumFileId,
    pub source_id: SongId,
    pub slsk_username: PeerUsername,
    pub filename: RemotePath,
    pub size: u64,
    pub extension: String,
    pub status: AlbumFileStatus,
    pub date_queued: String,
    pub date_downloaded: Option<String>,
    pub local_path: Option<String>,
    /// Album file retries this file has used, from 0 to [`crate::pacing::ALBUM_FILE_RETRIES`].
    pub retry_count: u32,
    /// Time of the file's last failure, `None` unless the row is `failed`. A row that failed
    /// before sync schema v4 has none.
    pub date_failed: Option<String>,
}

/// What may happen next to a `failed` album file, from [`AlbumFileRecord::retry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlbumFileRetry {
    /// Album file retry `number` of [`crate::pacing::ALBUM_FILE_RETRIES`] may start from
    /// `not_before` on.
    Scheduled {
        number: u32,
        not_before: DateTime<Utc>,
    },
    /// The file has used every album file retry, so its album resets.
    UsedUp,
}

/// Row from `delivered_album_files` (Phase 5 file-ID album delivery records).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveredAlbumFileRecord {
    pub song_id: SongId,
    pub source_pk: SourcePk,
    pub file_id: LibraryFileId,
    pub rel_in_album: String,
    pub delivered_size: Option<u64>,
}

/// Aggregated per-source counts matching `api_sources.py` bucket rules.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceMetrics {
    pub total: u64,
    pub delivered: u64,
    pub pending: u64,
    pub active: u64,
    pub failed: u64,
}

/// Pagination, filtering, and sorting parameters for [`super::SongStore::get_source_songs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceSongsQuery {
    pub q: Option<String>,
    pub status: Option<SourceSongStatusFilter>,
    pub sort: SourceSongsSort,
    pub dir: SortDirection,
    pub page: u32,
    pub per_page: u32,
}

impl Default for SourceSongsQuery {
    fn default() -> Self {
        Self {
            q: None,
            status: None,
            sort: SourceSongsSort::DateAdded,
            dir: SortDirection::Desc,
            page: 1,
            per_page: 50,
        }
    }
}

/// One row rendered on Source Detail, matching `SourceSong` in `webapp/src/types/sync.ts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceSongRow {
    pub song_id: SongId,
    pub rowid: i64,
    pub artist: String,
    pub title: String,
    pub status: SongStatus,
    pub membership_status: Option<MembershipStatus>,
    pub source_type: SourceType,
    pub search_mode: SearchMode,
    pub selected_format: Option<String>,
    pub selected_bitrate: Option<u32>,
    pub delivered_path: Option<String>,
    pub library_track_id: Option<String>,
    pub library_playlist_id: Option<String>,
    pub date_added: Option<String>,
    pub date_queued: Option<String>,
    pub date_downloaded: Option<String>,
    pub date_delivered: Option<String>,
    /// Why an album row waits, shown under its status badge. `None` for a track-mode song and
    /// for an album with nothing to say.
    pub status_note: Option<SongStatusNote>,
}

/// Why an album on Source Detail waits, decided by the sync engine. The page words it, and the
/// limits travel with the note so the page repeats no pacing number.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SongStatusNote {
    /// A `downloading` album with a failed file that has an album file retry left. `retry` and
    /// `not_before` (RFC 3339 UTC) come from the file whose retry may start first.
    AlbumFileRetry {
        failed_files: u32,
        retry: u32,
        retry_limit: u32,
        not_before: String,
    },
    /// A `new` album that was searched before or has a failed peer, which its next search skips.
    AlbumSearch {
        search_attempts: u32,
        attempt_limit: u32,
        failed_peers: u32,
    },
}

/// Paginated song list and source-scoped metrics returned by [`super::SongStore::get_source_songs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceSongsPageData {
    pub songs: Vec<SourceSongRow>,
    pub metrics: SourceMetrics,
    pub statuses: Vec<SongStatus>,
    pub page: u32,
    pub per_page: u32,
    pub total: u64,
    pub total_pages: u32,
}

/// Metadata recorded when a track or upgrade download is queued on Soulseek.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueTrackSelection {
    pub username: PeerUsername,
    pub filename: RemotePath,
    /// The size of the transfer the song waits on: the size slskd queued, or the size of the
    /// in-progress transfer the song shares when slskd skipped the enqueue.
    pub size: NonZeroU64,
    pub format: Option<String>,
    pub bitrate: Option<u32>,
}

/// Metadata recorded when manual search enqueues a single file (`api_search.py`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManualEnqueueFile {
    pub username: PeerUsername,
    pub filename: RemotePath,
    pub size: NonZeroU64,
    pub format: Option<String>,
}

/// Metadata recorded when manual search enqueues an entire peer folder (`api_search.py`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManualEnqueueFolder {
    pub username: PeerUsername,
    pub files: Vec<NewAlbumFile>,
}

/// Snapshot captured by [`super::SongLifecycle::begin_search`] so an outage or shutdown restores
/// `search_attempts` and `last_search_date` without burning an attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreSearchSnapshot {
    pub search_attempts: i64,
    pub last_search_date: Option<String>,
}

/// Delivery record written by the test-only [`super::SongLifecycle::mark_delivered`] seed helper.
///
/// Production delivery commits take a [`TrackPlacement`] or [`AlbumPlacement`] instead, so the
/// file ID always comes from registering the placed file in the same transaction.
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryCommitTarget {
    pub source_pk: SourcePk,
    pub delivered_path: String,
    pub delivered_file_id: Option<LibraryFileId>,
    pub delivered_size: Option<u64>,
}

/// One placed or adopted audio file for one membership's track delivery.
///
/// The file ID is never passed in: the commit registers `file` with
/// `LibraryDb::register_file_in_tx` and records the file ID that registration returns, in the
/// same transaction as the status change.
#[derive(Debug, Clone)]
pub struct TrackPlacement {
    pub source_pk: SourcePk,
    /// Path relative to the dest root, as stored in `source_songs.delivered_path`.
    pub delivered_path: String,
    /// The placed or adopted file as it is on disk now.
    pub file: SeenFile,
    /// The incoming file's byte size, recorded as `source_songs.delivered_size`. It differs
    /// from `file.size_bytes` when delivery adopted a file that a fill-empty write changed, and
    /// keeping the incoming size lets the next delivery of the same file adopt it again.
    pub delivered_size: u64,
}

/// Which song transition a track delivery commit makes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrackDeliveryKind {
    /// `Downloaded -> Delivered`.
    First,
    /// `Upgraded -> Delivered`. `replaced_file_id` is the delivered MP3's file ID, when the
    /// record has one: its custom tags are copied onto every placed FLAC in the commit, in both
    /// upgrade placements (beside the MP3 or in the source folder).
    Upgrade {
        replaced_file_id: Option<LibraryFileId>,
    },
}

/// Input of [`super::SongLifecycle::commit_track_delivery`].
#[derive(Debug, Clone)]
pub struct TrackDeliveryCommit {
    pub song_id: SongId,
    pub kind: TrackDeliveryKind,
    /// Path written to `songs.delivered_path`, relative to the dest root.
    pub mirror_path: String,
    /// One entry per membership delivered by this commit, each with a distinct `source_pk`.
    pub placements: Vec<TrackPlacement>,
}

/// The delivery record one membership holds after a commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommittedPlacement {
    pub source_pk: SourcePk,
    pub file_id: LibraryFileId,
    pub delivered_size: u64,
}

/// The staging paths a song's records named when its delivery commit succeeded:
/// `songs.local_path` for a track or upgrade, every `album_files.local_path` for an album.
///
/// Only a successful delivery commit in [`super::SongStore`] creates one, and it is the
/// evidence the staging delete rule asks for before delivery deletes a staged file
/// (`crate::staging::StagedDelete::Delivered`). A fan-out commit carries an empty one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeliveredStaging {
    /// The song whose commit recorded the paths; `None` for a fan-out commit.
    song_id: Option<SongId>,
    paths: Vec<std::path::PathBuf>,
}

impl DeliveredStaging {
    pub(super) fn recorded(song_id: &SongId, paths: impl IntoIterator<Item = String>) -> Self {
        Self {
            song_id: Some(song_id.clone()),
            paths: paths.into_iter().map(std::path::PathBuf::from).collect(),
        }
    }

    /// The song whose delivery commit recorded the paths.
    pub(crate) fn song_id(&self) -> Option<&SongId> {
        self.song_id.as_ref()
    }

    pub(crate) fn staged_paths(&self) -> &[std::path::PathBuf] {
        &self.paths
    }
}

/// A finished file in a staging folder bound to the one transfer whose download it is: slskd's
/// transfer key `(peer, remote_path)` and the size the engine recorded for that transfer.
///
/// A `staged_bindings` row is written once, in the transaction that records the completion
/// (`mark_downloaded_bound`, `mark_upgraded_bound`, `mark_album_file_downloaded_bound`), and
/// `local_path` is unique: a file is bound to at most one transfer. Two songs that share one
/// transfer share its binding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedBinding {
    /// The canonical staged path, as `songs.local_path` and `album_files.local_path` record it.
    pub local_path: String,
    pub peer: PeerUsername,
    pub remote_path: RemotePath,
    pub size: NonZeroU64,
}

/// Which sources hold a song.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SourceHold {
    /// An enabled source that is not deleted.
    Active,
    /// Only disabled sources that are not deleted. The poller and delivery leave the song alone
    /// until a source is enabled: its transfers keep running, nothing is searched, enqueued,
    /// cancelled, delivered or deleted.
    Disabled,
    /// Every source is deleted.
    Deleted,
}

/// A staged binding as the engine reads it back: the transfer poll, to find which staged files
/// are some transfer's, and the staging delete rule's `Abandoned` reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StagedBindingRecord {
    /// The canonical staged path the binding names.
    pub(crate) local_path: String,
    /// The transfer that wrote the bound file.
    pub(crate) peer: PeerUsername,
    pub(crate) remote_path: RemotePath,
    /// The size the engine recorded for the transfer that wrote the file.
    pub(crate) size: NonZeroU64,
    /// When the engine bound the file, on its clock. slskd wrote the bound file before then.
    pub(crate) bound_at: chrono::DateTime<chrono::Utc>,
    /// Set when every song and album that held the binding released it. `None` while a song
    /// or album still holds it, by its staged path or by its transfer, or when no transition
    /// released it yet.
    pub(crate) release: Option<BindingRelease>,
}

/// A staged binding to write in a completion's transaction, and the stale binding of another
/// transfer it takes the place of at the same path.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StagedBindingWrite<'a> {
    pub(crate) binding: &'a StagedBinding,
    /// A released binding whose file is gone: the file now at its path is not the one it names
    /// (`StagingIndex::locate_finished`). The write replaces it only while it is still that
    /// binding and no song or album holds it.
    pub(crate) replaces: Option<&'a StagedBindingRecord>,
}

/// When the last song or album that held a staged binding released it, and which song that was.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BindingRelease {
    pub(crate) at: chrono::DateTime<chrono::Utc>,
    /// `None` when the row names no song or a song ID that does not parse.
    pub(crate) by: Option<SongId>,
}

/// Result of [`super::SongLifecycle::commit_track_delivery`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackDeliveryCommitted {
    pub placements: Vec<CommittedPlacement>,
    /// The staged file the commit recorded, which delivery may now delete.
    pub delivered_staging: DeliveredStaging,
    /// Custom tags added to the placed files from the replaced file (upgrades only).
    pub custom_tags_copied: usize,
    /// For an upgrade with a replaced file ID: how many delivery records (memberships of any
    /// song and `delivered_album_files` rows) still point at the replaced file after the commit.
    /// The replaced file may be deleted only when this is `Some(0)`.
    pub replaced_file_records_left: Option<usize>,
    /// `true` when an earlier call already committed exactly this delivery, so this call wrote
    /// nothing (a retry after a crash between the commit and the caller's next step).
    pub already_committed: bool,
}

/// One audio file of a placed or adopted album folder.
#[derive(Debug, Clone)]
pub struct AlbumFilePlacement {
    /// Path inside the album folder, such as `CD1/01 Track.flac`.
    pub rel_in_album: String,
    /// The placed or adopted file as it is on disk now.
    pub file: SeenFile,
    /// The incoming file's byte size, recorded as `delivered_album_files.delivered_size`, for
    /// the same reason as [`TrackPlacement::delivered_size`].
    pub delivered_size: u64,
}

/// One membership's album delivery: the album folder and its audio files.
///
/// Non-audio files such as `cover.jpg`, `.cue` and `.log` are not listed: they get no file ID.
#[derive(Debug, Clone)]
pub struct AlbumPlacement {
    pub source_pk: SourcePk,
    /// Album folder path relative to the dest root, as stored in `source_songs.delivered_path`.
    pub delivered_path: String,
    pub files: Vec<AlbumFilePlacement>,
}

/// Input of [`super::SongLifecycle::commit_album_delivery`].
#[derive(Debug, Clone)]
pub struct AlbumDeliveryCommit {
    pub song_id: SongId,
    /// Path written to `songs.delivered_path`, relative to the dest root.
    pub mirror_path: String,
    pub placements: Vec<AlbumPlacement>,
}

/// The `delivered_album_files` rows one membership holds after an album commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedAlbumPlacement {
    pub source_pk: SourcePk,
    pub files: Vec<DeliveredAlbumFileRecord>,
}

/// Result of [`super::SongLifecycle::commit_album_delivery`] and
/// [`super::SongLifecycle::commit_album_fanout`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlbumDeliveryCommitted {
    pub placements: Vec<CommittedAlbumPlacement>,
    /// The staged album files the commit recorded, which delivery may now delete. Empty for a
    /// fan-out.
    pub delivered_staging: DeliveredStaging,
    /// `true` when an earlier call already committed exactly this delivery and this call wrote
    /// nothing.
    pub already_committed: bool,
}

/// Where a delivered track's file is now, read through its file ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveredFileLocation {
    pub file_id: LibraryFileId,
    pub delivered_size: Option<u64>,
    /// `files.abs_path` when the file ID has a live row, `None` for a vanished file.
    pub live_abs_path: Option<String>,
}

/// One `delivered_album_files` row with the live path of its file ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveredAlbumFileLocation {
    pub file_id: LibraryFileId,
    pub rel_in_album: String,
    pub delivered_size: Option<u64>,
    /// `files.abs_path` when the file ID has a live row, `None` for a vanished file.
    pub live_abs_path: Option<String>,
}

/// A membership whose status is `delivered`, with its delivery records.
///
/// Every lookup that feeds fan-out, upgrades, or the source folder reconcile returns only
/// memberships with `source_songs.status = 'delivered'` (ADR-0005).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveredMembership {
    pub song_id: SongId,
    pub source_pk: SourcePk,
    pub search_mode: SearchMode,
    /// `true` when the source is enabled and not soft-deleted.
    pub source_active: bool,
    pub delivered_path: Option<String>,
    /// The track's delivery record, when the membership has a file ID.
    pub track_file: Option<DeliveredFileLocation>,
    /// The album's delivery records, ordered by `rel_in_album`.
    pub album_files: Vec<DeliveredAlbumFileLocation>,
}

/// A song ready for delivery, upgrade delivery, or fan-out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryCandidate {
    pub song: SongRecord,
    /// Enabled, non-deleted memberships of any status, ordered by `source_pk`.
    pub memberships: Vec<ActiveMembership>,
    /// Memberships with status `delivered`, of any source, ordered by `source_pk`: the files a
    /// fan-out copies from and the MP3 an upgrade replaces.
    pub delivered: Vec<DeliveredMembership>,
}

/// One delivery record that points at a file ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryRecordRef {
    /// `source_songs.delivered_file_id` of a membership, whatever its status.
    Track {
        song_id: SongId,
        source_pk: SourcePk,
        status: MembershipStatus,
    },
    /// A `delivered_album_files` row.
    AlbumFile {
        song_id: SongId,
        source_pk: SourcePk,
        rel_in_album: String,
    },
}

/// Remote file names and staging paths that songs in a kept status record. The poller keeps the
/// slskd rows of these remote files listed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StagingReferences {
    /// `songs.selected_filename` of songs in a kept status and every `album_files.filename`.
    pub remote_filenames: Vec<String>,
    /// `songs.local_path` of songs in a kept status and every `album_files.local_path`.
    pub local_paths: Vec<String>,
}

/// The row [`super::SongLifecycle::start_pipeline_run`] opened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineRunStart {
    pub run_id: i64,
    pub run_number: i64,
    /// RFC 3339 UTC, from the caller's `Clock`.
    pub started_at: String,
}

/// One `pipeline_runs` row. `ActivityService` maps it to `PipelineRunSummary`.
#[derive(Debug, Clone, PartialEq)]
pub struct PipelineRunRecord {
    pub id: i64,
    pub run_number: i64,
    pub started_at: String,
    pub finished_at: Option<String>,
    pub duration_secs: Option<f64>,
    pub counts: EngineRunCounts,
    pub status: PipelineRunStatus,
    pub headline: Option<String>,
    pub headline_level: HeadlineLevel,
}

/// Non-status stall progress fields updated on `songs` during Phase 5 transfer polling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StallProgressUpdate {
    pub stall_check_bytes: Option<u64>,
    pub stall_check_time: Option<String>,
    pub stall_active_secs: i64,
}

/// Counts returned by [`super::SongLifecycle::reset_retryable_tracks`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RetryResetCounts {
    pub not_found: usize,
    pub no_match: usize,
    pub stalled: usize,
}

impl RetryResetCounts {
    pub const fn total(self) -> usize {
        self.not_found + self.no_match + self.stalled
    }
}

/// Typed errors returned by [`super::SongStore`], [`super::SongLifecycle`], and branded song IDs.
#[derive(Debug)]
pub enum SongError {
    /// Underlying [`soulsync_core::app_db::AppDb`] failure.
    Db(AppDbError),
    /// SQLite statement or row decoding error.
    Sql(rusqlite::Error),
    /// Requested song does not exist in `songs`.
    NotFound(SongId),
    /// Requested `album_files` row does not exist.
    AlbumFileNotFound(AlbumFileId),
    /// Requested `(song_id, source_pk)` row does not exist in `source_songs`.
    MembershipNotFound {
        song_id: SongId,
        source_pk: SourcePk,
    },
    /// A branded ID failed validation.
    InvalidId { kind: &'static str, reason: String },
    /// Unrecognized `songs.status` string.
    InvalidStatus(String),
    /// Unrecognized `source_songs.status` string.
    InvalidMembershipStatus(String),
    /// Unrecognized `album_files.status` string.
    InvalidAlbumFileStatus(String),
    /// Unrecognized `songs.search_mode` string.
    InvalidSearchMode(String),
    /// Unrecognized `source_type` string.
    InvalidSourceType(String),
    /// Requested song status transition is forbidden by [`super::ALLOWED_SONG_TRANSITIONS`].
    InvalidTransition {
        song_id: SongId,
        from: SongStatus,
        to: SongStatus,
    },
    /// Requested membership transition is forbidden by [`super::ALLOWED_MEMBERSHIP_TRANSITIONS`].
    InvalidMembershipTransition {
        song_id: SongId,
        source_pk: SourcePk,
        from: MembershipStatus,
        to: MembershipStatus,
    },
    /// A stored database column held corrupt or unparseable data.
    CorruptData {
        column: &'static str,
        detail: String,
    },
    /// Caller passed invalid arguments (for example an empty file list on folder enqueue).
    InvalidInput(String),
    /// Registering a delivered file or copying its custom tags in the library failed.
    Library(LibraryDbError),
    /// Reading the library roots from the settings store failed.
    Settings(SettingsError),
    /// Requested album file transition is forbidden by [`super::ALLOWED_ALBUM_FILE_TRANSITIONS`].
    InvalidAlbumFileTransition {
        album_file_id: AlbumFileId,
        from: AlbumFileStatus,
        to: AlbumFileStatus,
    },
    /// The `album_files` row used every album file retry, so it gets no other. Nothing was
    /// changed.
    AlbumFileRetriesUsedUp(AlbumFileId),
    /// A track operation was asked of an album song, or the other way round.
    SearchModeMismatch {
        song_id: SongId,
        expected: SearchMode,
        actual: SearchMode,
    },
    /// The operation needs the song in another status; the song is left unchanged.
    WrongSongStatus {
        song_id: SongId,
        status: SongStatus,
        operation: &'static str,
    },
    /// The song already has different `album_files` rows.
    AlbumFilesAlreadySet(SongId),
    /// Requested `pipeline_runs` row does not exist.
    PipelineRunNotFound(i64),
    /// A `pipeline_runs` row is still `running`, so another run cannot start. Startup recovery
    /// closes rows left by a crash.
    PipelineRunAlreadyRunning { run_id: i64 },
    /// Requested `pipeline_runs.status` change is not allowed.
    InvalidPipelineRunTransition {
        run_id: i64,
        from: PipelineRunStatus,
        to: PipelineRunStatus,
    },
    /// The staged file is already bound to another transfer, so it is not this transfer's
    /// download. Nothing was changed.
    StagedFileBound { local_path: String },
}

impl From<LibraryDbError> for SongError {
    fn from(source: LibraryDbError) -> Self {
        Self::Library(source)
    }
}

impl From<SettingsError> for SongError {
    fn from(source: SettingsError) -> Self {
        Self::Settings(source)
    }
}

impl From<AppDbError> for SongError {
    fn from(source: AppDbError) -> Self {
        Self::Db(source)
    }
}

impl From<rusqlite::Error> for SongError {
    fn from(source: rusqlite::Error) -> Self {
        Self::Sql(source)
    }
}

impl fmt::Display for SongError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Db(source) => write!(f, "song store database error: {source}"),
            Self::Sql(source) => write!(f, "song store query failed: {source}"),
            Self::NotFound(song_id) => write!(f, "song not found: {song_id}"),
            Self::AlbumFileNotFound(id) => write!(f, "album file not found: {id}"),
            Self::MembershipNotFound { song_id, source_pk } => {
                write!(
                    f,
                    "membership not found for song {song_id} in source {source_pk}"
                )
            }
            Self::InvalidId { kind, reason } => write!(f, "invalid {kind}: {reason}"),
            Self::InvalidStatus(value) => write!(f, "invalid song status: {value:?}"),
            Self::InvalidMembershipStatus(value) => {
                write!(f, "invalid membership status: {value:?}")
            }
            Self::InvalidAlbumFileStatus(value) => {
                write!(f, "invalid album file status: {value:?}")
            }
            Self::InvalidSearchMode(value) => write!(f, "invalid search mode: {value:?}"),
            Self::InvalidSourceType(value) => write!(f, "invalid source type: {value:?}"),
            Self::InvalidTransition { song_id, from, to } => {
                write!(
                    f,
                    "invalid song status transition for {song_id}: {from} to {to}"
                )
            }
            Self::InvalidMembershipTransition {
                song_id,
                source_pk,
                from,
                to,
            } => write!(
                f,
                "invalid membership transition for {song_id} (source {source_pk}): {from} to {to}"
            ),
            Self::CorruptData { column, detail } => {
                write!(f, "corrupt data in {column}: {detail}")
            }
            Self::InvalidInput(reason) => write!(f, "invalid song input: {reason}"),
            Self::Library(source) => write!(f, "library registration failed: {source}"),
            Self::Settings(source) => write!(f, "reading library roots failed: {source}"),
            Self::InvalidAlbumFileTransition {
                album_file_id,
                from,
                to,
            } => write!(
                f,
                "invalid album file transition for {album_file_id}: {from} to {to}"
            ),
            Self::AlbumFileRetriesUsedUp(id) => {
                write!(f, "album file {id} has used every album file retry")
            }
            Self::SearchModeMismatch {
                song_id,
                expected,
                actual,
            } => write!(
                f,
                "song {song_id} has search mode {actual}, this operation needs {expected}"
            ),
            Self::WrongSongStatus {
                song_id,
                status,
                operation,
            } => write!(
                f,
                "{operation} is not allowed while song {song_id} is {status}"
            ),
            Self::AlbumFilesAlreadySet(song_id) => {
                write!(f, "song {song_id} already has different album files")
            }
            Self::PipelineRunNotFound(run_id) => write!(f, "pipeline run not found: {run_id}"),
            Self::PipelineRunAlreadyRunning { run_id } => {
                write!(f, "pipeline run {run_id} is still running")
            }
            Self::InvalidPipelineRunTransition { run_id, from, to } => write!(
                f,
                "invalid pipeline run transition for {run_id}: {} to {}",
                from.as_str(),
                to.as_str()
            ),
            Self::StagedFileBound { local_path } => write!(
                f,
                "staged file {local_path} is already bound to another transfer"
            ),
        }
    }
}

impl Error for SongError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Db(source) => Some(source),
            Self::Sql(source) => Some(source),
            Self::Library(source) => Some(source),
            Self::Settings(source) => Some(source),
            Self::NotFound(_)
            | Self::AlbumFileNotFound(_)
            | Self::MembershipNotFound { .. }
            | Self::InvalidId { .. }
            | Self::InvalidStatus(_)
            | Self::InvalidMembershipStatus(_)
            | Self::InvalidAlbumFileStatus(_)
            | Self::InvalidSearchMode(_)
            | Self::InvalidSourceType(_)
            | Self::InvalidTransition { .. }
            | Self::InvalidMembershipTransition { .. }
            | Self::CorruptData { .. }
            | Self::InvalidInput(_)
            | Self::InvalidAlbumFileTransition { .. }
            | Self::AlbumFileRetriesUsedUp(_)
            | Self::SearchModeMismatch { .. }
            | Self::WrongSongStatus { .. }
            | Self::AlbumFilesAlreadySet(_)
            | Self::StagedFileBound { .. }
            | Self::PipelineRunNotFound(_)
            | Self::PipelineRunAlreadyRunning { .. }
            | Self::InvalidPipelineRunTransition { .. } => None,
        }
    }
}
