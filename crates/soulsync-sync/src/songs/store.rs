//! Single SQL owner for `songs`, `source_songs`, `album_files`, and `delivered_album_files`.
//!
//! # Privacy boundary (`CODING_STANDARDS.md` rule 1)
//!
//! This submodule is private inside `songs`. Every method that modifies `songs.status`,
//! `source_songs.status`, `album_files.status`, `pipeline_runs.status`, or writes a delivery
//! record has `pub(super)` visibility so ONLY [`super::SongLifecycle`] can invoke it. Public
//! methods cover reads, idempotent ingestion (`add_songs`, which inserts rows in their initial
//! status), and non-status metadata updates. `webapp/src-tauri/tests/repo_invariants.rs` checks
//! that `store` stays private and that no unrestricted `pub fn` here writes a status.
//!
//! Every read uses [`AppDb::read`], every write uses one short [`AppDb::transaction`], and zero
//! SQL statements use SQLite's destructive conflict-replacement clause.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::num::NonZeroU64;
use std::sync::Arc;

use chrono::{DateTime, Duration, SecondsFormat, Utc};
use rusqlite::{params, types::Value as SqlValue, Connection, OptionalExtension, Row, Transaction};
use soulsync_core::app_db::AppDb;
use soulsync_core::library_db::{LibraryDb, SeenFile};
use soulsync_core::settings::{LibraryRoots, SettingsStore};
use soulsync_core::track_id::{compute_folder_id, compute_track_id};
use tracing::warn;
use unicode_normalization::UnicodeNormalization;

use crate::pacing::{ALBUM_FILE_RETRIES, ALBUM_MAX_ATTEMPTS};
use crate::pipeline::{HeadlineLevel, PipelineRunOutcome, PipelineRunStatus};
use crate::slskd::{PeerUsername, RemotePath};
use crate::status::EngineRunCounts;

use super::lifecycle::{
    is_allowed_album_file_transition, is_allowed_membership_transition, is_allowed_song_transition,
};
#[cfg(test)]
use super::types::DeliveryCommitTarget;
use super::types::{
    ActiveMembership, AlbumDeliveryCommit, AlbumDeliveryCommitted, AlbumFileId, AlbumFileRecord,
    AlbumFileRetry, AlbumFileStatus, AlbumPlacement, CommittedAlbumPlacement, CommittedPlacement,
    DeliveredAlbumFileLocation, DeliveredAlbumFileRecord, DeliveredFileLocation,
    DeliveredMembership, DeliveredStaging, DeliveryCandidate, DeliveryRecordRef, LibraryFileId,
    ManualEnqueueFile, ManualEnqueueFolder, MembershipStatus, NewAlbumFile, NewSong,
    PipelineRunRecord, PipelineRunStart, PreSearchSnapshot, QueueTrackSelection, RetryResetCounts,
    SearchMode, SongError, SongId, SongMembership, SongRecord, SongStatus, SongStatusNote,
    SortDirection, SourceMetrics, SourcePk, SourceSongRow, SourceSongStatusFilter,
    SourceSongsPageData, SourceSongsQuery, SourceSongsSort, SourceType, StagingReferences,
    StallProgressUpdate, TrackDeliveryCommit, TrackDeliveryCommitted, TrackDeliveryKind,
    TrackPlacement,
};
use super::types::{BindingRelease, SourceHold, StagedBindingRecord, StagedBindingWrite};

const SONG_SELECT_COLUMNS: &str = "
    rowid,
    source_id,
    source_type,
    search_mode,
    raw_title,
    artist,
    title,
    version,
    status,
    date_added,
    date_downloaded,
    slsk_username,
    selected_filename,
    selected_format,
    selected_bitrate,
    date_queued,
    local_path,
    date_delivered,
    delivered_path,
    last_upgrade_check,
    stall_check_bytes,
    stall_check_time,
    stall_active_secs,
    alt_source_count,
    last_search_date,
    search_attempts,
    source_table_id,
    tracklist_json,
    failed_peers_json,
    selected_size
";

const ACTIVE_SOURCE_EXISTS_SQL: &str = "EXISTS (
    SELECT 1 FROM source_songs ss
    JOIN sources s ON ss.source_pk = s.id
    WHERE ss.song_id = songs.source_id
      AND s.enabled = 1
      AND s.deleted_at IS NULL
)";

/// A source that is not deleted holds the song, enabled or disabled.
const UNDELETED_SOURCE_EXISTS_SQL: &str = "EXISTS (
    SELECT 1 FROM source_songs ss
    JOIN sources s ON ss.source_pk = s.id
    WHERE ss.song_id = songs.source_id
      AND s.deleted_at IS NULL
)";

fn utc_now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn cutoff_iso(cooldown_days: u32) -> String {
    (Utc::now() - Duration::days(i64::from(cooldown_days)))
        .to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// Send a song back to `new` with no transfer, staging path or stall counter, and delete its
/// `album_files` rows. Releases the staged bindings the song held and nobody else holds, at
/// `released_at`.
fn reset_to_new_tx(
    tx: &Transaction<'_>,
    song_id: &SongId,
    released_at: &str,
) -> Result<(), SongError> {
    let held = bindings_held_by_tx(tx, song_id)?;
    tx.execute(
        "DELETE FROM album_files WHERE source_id = ?1",
        [song_id.as_str()],
    )?;
    tx.execute(
        "UPDATE songs
         SET status = 'new',
             local_path = NULL,
             selected_filename = NULL,
             selected_size = NULL,
             selected_format = NULL,
             selected_bitrate = NULL,
             slsk_username = NULL,
             date_queued = NULL,
             stall_check_bytes = NULL,
             stall_check_time = NULL,
             stall_active_secs = 0
         WHERE source_id = ?1",
        [song_id.as_str()],
    )?;
    release_bindings_tx(tx, song_id, &held, released_at)
}

/// SQL condition, true when a song in a kept status or an `album_files` row of such a song
/// still holds the `staged_bindings` row in scope: it records the binding's staged path, or it
/// waits on the binding's transfer `(peer, remote_path)` and may yet take the file as its own.
fn binding_held_sql() -> String {
    format!(
        "(EXISTS (
             SELECT 1 FROM songs s
             WHERE s.status IN {STAGING_KEEP_STATUSES_SQL}
               AND (s.local_path = staged_bindings.local_path
                    OR (s.slsk_username = staged_bindings.peer
                        AND s.selected_filename = staged_bindings.remote_path))
         )
         OR EXISTS (
             SELECT 1 FROM album_files af
             JOIN songs s ON s.source_id = af.source_id
             WHERE s.status IN {STAGING_KEEP_STATUSES_SQL}
               AND (af.local_path = staged_bindings.local_path
                    OR (af.slsk_username = staged_bindings.peer
                        AND af.filename = staged_bindings.remote_path))
         ))"
    )
}

/// The staged paths of the bindings `song_id` names, by staged path or by transfer, whatever its
/// status. Read before a transition so the transition can release them after its writes.
fn bindings_held_by_tx(tx: &Transaction<'_>, song_id: &SongId) -> Result<Vec<String>, SongError> {
    let mut stmt = tx.prepare(
        "SELECT local_path FROM staged_bindings
         WHERE EXISTS (
                 SELECT 1 FROM songs s
                 WHERE s.source_id = ?1
                   AND (s.local_path = staged_bindings.local_path
                        OR (s.slsk_username = staged_bindings.peer
                            AND s.selected_filename = staged_bindings.remote_path))
             )
            OR EXISTS (
                 SELECT 1 FROM album_files af
                 WHERE af.source_id = ?1
                   AND (af.local_path = staged_bindings.local_path
                        OR (af.slsk_username = staged_bindings.peer
                            AND af.filename = staged_bindings.remote_path))
             )",
    )?;
    let paths = stmt
        .query_map([song_id.as_str()], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(paths)
}

/// Mark each binding of `paths` that no song or album holds any more as released by `song_id`
/// at `released_at`. A binding another song still holds is left as it is, so a binding two
/// songs share is released only by the last one to let go.
fn release_bindings_tx(
    tx: &Transaction<'_>,
    song_id: &SongId,
    paths: &[String],
    released_at: &str,
) -> Result<(), SongError> {
    if paths.is_empty() {
        return Ok(());
    }
    let sql = format!(
        "UPDATE staged_bindings SET released_at = ?1, released_by = ?2
         WHERE local_path = ?3 AND NOT {}",
        binding_held_sql()
    );
    let mut stmt = tx.prepare(&sql)?;
    for path in paths {
        stmt.execute(params![released_at, song_id.as_str(), path])?;
    }
    Ok(())
}

type BindingRecordColumns = (
    String,
    i64,
    Option<String>,
    Option<String>,
    bool,
    String,
    String,
    String,
);

/// The columns [`binding_record`] reads, in its order. `held` is [`binding_held_sql`].
fn binding_record_select() -> String {
    format!(
        "SELECT local_path, size, released_at, released_by, {} AS held, bound_at, peer,
                remote_path
         FROM staged_bindings",
        binding_held_sql()
    )
}

fn binding_record_columns(row: &Row<'_>) -> rusqlite::Result<BindingRecordColumns> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
    ))
}

fn binding_record(columns: BindingRecordColumns) -> Result<StagedBindingRecord, SongError> {
    let (local_path, size, released_at, released_by, held, bound_at, peer, remote_path) = columns;
    let peer = PeerUsername::new(peer).map_err(|err| SongError::CorruptData {
        column: "staged_bindings.peer",
        detail: err.to_string(),
    })?;
    let remote_path = RemotePath::new(remote_path).map_err(|err| SongError::CorruptData {
        column: "staged_bindings.remote_path",
        detail: err.to_string(),
    })?;
    let bound_at = DateTime::parse_from_rfc3339(&bound_at)
        .map_err(|err| SongError::CorruptData {
            column: "staged_bindings.bound_at",
            detail: err.to_string(),
        })?
        .with_timezone(&Utc);
    let size = NonZeroU64::new(i64_to_u64(size, "staged_bindings.size")?).ok_or_else(|| {
        SongError::CorruptData {
            column: "staged_bindings.size",
            detail: "size 0".to_string(),
        }
    })?;
    let release = match released_at {
        Some(at) if !held => {
            let at = DateTime::parse_from_rfc3339(&at)
                .map_err(|err| SongError::CorruptData {
                    column: "staged_bindings.released_at",
                    detail: err.to_string(),
                })?
                .with_timezone(&Utc);
            Some(BindingRelease {
                at,
                by: released_by.and_then(|id| SongId::new(id).ok()),
            })
        }
        _ => None,
    };
    Ok(StagedBindingRecord {
        local_path,
        peer,
        remote_path,
        size,
        bound_at,
        release,
    })
}

/// Bind a finished staged file to its transfer at `now`. Binding the same file to the same
/// transfer again moves the binding's time to `now`, since the file at the path may be a later
/// download of that transfer, and clears an earlier release, which no longer counts once a song
/// holds the binding again. A repeat after a crash converges. A
/// file already bound to another transfer is refused with [`SongError::StagedFileBound`], which
/// rolls back the caller's transaction, unless the write replaces that binding: then the stale
/// row goes first, while it still names the same transfer and size, is released, and no song or
/// album holds it.
fn bind_staged_tx(
    tx: &Transaction<'_>,
    write: StagedBindingWrite<'_>,
    now: &str,
) -> Result<(), SongError> {
    let binding = write.binding;
    let size = u64_to_i64(binding.size.get(), "staged_bindings.size")?;
    if let Some(stale) = write.replaces {
        let stale_size = u64_to_i64(stale.size.get(), "staged_bindings.size")?;
        tx.execute(
            &format!(
                "DELETE FROM staged_bindings
                 WHERE local_path = ?1 AND local_path = ?2 AND peer = ?3 AND remote_path = ?4
                   AND size = ?5 AND released_at IS NOT NULL AND NOT {}",
                binding_held_sql()
            ),
            params![
                binding.local_path,
                stale.local_path,
                stale.peer.as_str(),
                stale.remote_path.as_str(),
                stale_size
            ],
        )?;
    }
    tx.execute(
        "INSERT INTO staged_bindings (local_path, peer, remote_path, size, bound_at)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT (local_path) DO UPDATE
             SET bound_at = excluded.bound_at, released_at = NULL, released_by = NULL
             WHERE peer = excluded.peer AND remote_path = excluded.remote_path
               AND size = excluded.size",
        params![
            binding.local_path,
            binding.peer.as_str(),
            binding.remote_path.as_str(),
            size,
            now
        ],
    )?;
    let (peer, remote_path, bound_size): (String, String, i64) = tx.query_row(
        "SELECT peer, remote_path, size FROM staged_bindings WHERE local_path = ?1",
        [binding.local_path.as_str()],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    if peer != binding.peer.as_str()
        || remote_path != binding.remote_path.as_str()
        || bound_size != size
    {
        return Err(SongError::StagedFileBound {
            local_path: binding.local_path.clone(),
        });
    }
    Ok(())
}

fn read_song_status_tx(tx: &Transaction<'_>, song_id: &SongId) -> Result<SongStatus, SongError> {
    let raw: Option<String> = tx
        .query_row(
            "SELECT status FROM songs WHERE source_id = ?1",
            [song_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    let Some(status_raw) = raw else {
        return Err(SongError::NotFound(song_id.clone()));
    };
    SongStatus::parse(&status_raw)
}

fn read_song_status_and_mode_tx(
    tx: &Transaction<'_>,
    song_id: &SongId,
) -> Result<(SongStatus, SearchMode), SongError> {
    let raw: Option<(String, String)> = tx
        .query_row(
            "SELECT status, search_mode FROM songs WHERE source_id = ?1",
            [song_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((status_raw, mode_raw)) = raw else {
        return Err(SongError::NotFound(song_id.clone()));
    };
    Ok((
        SongStatus::parse(&status_raw)?,
        SearchMode::parse(&mode_raw)?,
    ))
}

fn check_song_transition(
    song_id: &SongId,
    from: SongStatus,
    to: SongStatus,
    allowed_from: Option<&[SongStatus]>,
) -> Result<(), SongError> {
    let method_allows = allowed_from.is_none_or(|allowed| allowed.contains(&from));
    if !method_allows || !is_allowed_song_transition(from, to) {
        return Err(SongError::InvalidTransition {
            song_id: song_id.clone(),
            from,
            to,
        });
    }
    Ok(())
}

fn read_membership_status_tx(
    tx: &Transaction<'_>,
    song_id: &SongId,
    source_pk: SourcePk,
) -> Result<MembershipStatus, SongError> {
    let raw: Option<String> = tx
        .query_row(
            "SELECT status FROM source_songs WHERE song_id = ?1 AND source_pk = ?2",
            params![song_id.as_str(), source_pk.get()],
            |row| row.get(0),
        )
        .optional()?;
    let Some(status_raw) = raw else {
        return Err(SongError::MembershipNotFound {
            song_id: song_id.clone(),
            source_pk,
        });
    };
    MembershipStatus::parse(&status_raw)
}

fn check_membership_transition(
    song_id: &SongId,
    source_pk: SourcePk,
    from: MembershipStatus,
    to: MembershipStatus,
) -> Result<(), SongError> {
    if !is_allowed_membership_transition(from, to) {
        return Err(SongError::InvalidMembershipTransition {
            song_id: song_id.clone(),
            source_pk,
            from,
            to,
        });
    }
    Ok(())
}

fn i64_to_u32(value: i64, column: &'static str) -> Result<u32, SongError> {
    u32::try_from(value).map_err(|_| SongError::CorruptData {
        column,
        detail: format!("out-of-range u32 value {value}"),
    })
}

fn i64_to_u64(value: i64, column: &'static str) -> Result<u64, SongError> {
    u64::try_from(value).map_err(|_| SongError::CorruptData {
        column,
        detail: format!("negative u64 value {value}"),
    })
}

fn album_file_retry_count(value: i64) -> Result<u32, SongError> {
    u32::try_from(value).map_err(|_| SongError::CorruptData {
        column: "album_files.retry_count",
        detail: format!("{value} is not a retry count"),
    })
}

fn u64_to_i64(value: u64, field: &'static str) -> Result<i64, SongError> {
    i64::try_from(value)
        .map_err(|_| SongError::InvalidInput(format!("{field} exceeds SQLite i64 range: {value}")))
}

fn normalize_extension(explicit: Option<&str>, filename: &str) -> Option<String> {
    if let Some(raw) = explicit {
        let trimmed = raw.trim().trim_start_matches('.').to_ascii_lowercase();
        if !trimmed.is_empty() {
            return Some(trimmed);
        }
    }
    let normalized = filename.replace('/', "\\");
    let basename = normalized.rsplit('\\').next().unwrap_or("");
    let (stem, suffix) = basename.rsplit_once('.')?;
    if stem.is_empty() {
        return None;
    }
    let suffix = suffix.trim().to_ascii_lowercase();
    if suffix.is_empty() {
        None
    } else {
        Some(suffix)
    }
}

fn insert_album_files_tx(
    tx: &Transaction<'_>,
    song_id: &SongId,
    username: &PeerUsername,
    files: &[NewAlbumFile],
    now: &str,
) -> Result<usize, SongError> {
    let mut stmt = tx.prepare(
        "INSERT INTO album_files
             (source_id, slsk_username, filename, size, extension, status, date_queued)
         VALUES (?1, ?2, ?3, ?4, ?5, 'queued', ?6)",
    )?;
    for file in files {
        let size_i64 = u64_to_i64(file.size.get(), "album_files.size")?;
        let ext =
            normalize_extension(Some(&file.extension), file.filename.as_str()).unwrap_or_default();
        stmt.execute(params![
            song_id.as_str(),
            username.as_str(),
            file.filename.as_str(),
            size_i64,
            ext,
            now,
        ])?;
    }
    Ok(files.len())
}

const ALBUM_FILE_SELECT_COLUMNS: &str = "id, source_id, slsk_username, filename, size, extension,
    status, date_queued, date_downloaded, local_path, retry_count, date_failed";

struct RawAlbumFileRow {
    id: i64,
    source_id: String,
    slsk_username: String,
    filename: String,
    size: i64,
    extension: String,
    status: String,
    date_queued: String,
    date_downloaded: Option<String>,
    local_path: Option<String>,
    retry_count: i64,
    date_failed: Option<String>,
}

impl RawAlbumFileRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            source_id: row.get(1)?,
            slsk_username: row.get(2)?,
            filename: row.get(3)?,
            size: row.get(4)?,
            extension: row.get(5)?,
            status: row.get(6)?,
            date_queued: row.get(7)?,
            date_downloaded: row.get(8)?,
            local_path: row.get(9)?,
            retry_count: row.get(10)?,
            date_failed: row.get(11)?,
        })
    }

    fn into_record(self) -> Result<AlbumFileRecord, SongError> {
        Ok(AlbumFileRecord {
            id: AlbumFileId::new(self.id)?,
            source_id: SongId::new(self.source_id)?,
            slsk_username: PeerUsername::new(self.slsk_username).map_err(|err| {
                SongError::CorruptData {
                    column: "album_files.slsk_username",
                    detail: err.to_string(),
                }
            })?,
            filename: RemotePath::new(self.filename).map_err(|err| SongError::CorruptData {
                column: "album_files.filename",
                detail: err.to_string(),
            })?,
            size: i64_to_u64(self.size, "album_files.size")?,
            extension: self.extension,
            status: AlbumFileStatus::parse(&self.status)?,
            date_queued: self.date_queued,
            date_downloaded: self.date_downloaded,
            local_path: self.local_path,
            retry_count: album_file_retry_count(self.retry_count)?,
            date_failed: self.date_failed,
        })
    }
}

struct RawDeliveredAlbumFileRow {
    song_id: String,
    source_pk: i64,
    file_id: i64,
    rel_in_album: String,
    delivered_size: Option<i64>,
}

impl RawDeliveredAlbumFileRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            song_id: row.get(0)?,
            source_pk: row.get(1)?,
            file_id: row.get(2)?,
            rel_in_album: row.get(3)?,
            delivered_size: row.get(4)?,
        })
    }

    fn into_record(self) -> Result<DeliveredAlbumFileRecord, SongError> {
        Ok(DeliveredAlbumFileRecord {
            song_id: SongId::new(self.song_id)?,
            source_pk: SourcePk::new(self.source_pk)?,
            file_id: LibraryFileId::new(self.file_id)?,
            rel_in_album: self.rel_in_album,
            delivered_size: self
                .delivered_size
                .map(|val| i64_to_u64(val, "delivered_album_files.delivered_size"))
                .transpose()?,
        })
    }
}

fn escape_like_pattern(input: &str) -> String {
    let mut escaped = String::with_capacity(input.len() + 2);
    escaped.push('%');
    for ch in input.chars() {
        match ch {
            '\\' | '%' | '_' => {
                escaped.push('\\');
                escaped.push(ch);
            }
            _ => escaped.push(ch),
        }
    }
    escaped.push('%');
    escaped
}

fn record_metric_bucket(
    metrics: &mut SourceMetrics,
    song_status: SongStatus,
    membership_status: Option<MembershipStatus>,
    date_delivered: Option<&str>,
) {
    metrics.total += 1;
    if membership_status == Some(MembershipStatus::Delivered) {
        metrics.delivered += 1;
        return;
    }
    if matches!(
        membership_status,
        Some(MembershipStatus::Failed | MembershipStatus::Missing)
    ) {
        metrics.failed += 1;
        return;
    }
    let has_delivered_date = date_delivered.is_some_and(|val| !val.is_empty());
    if song_status == SongStatus::Delivered
        || (song_status == SongStatus::Upgraded && has_delivered_date)
    {
        metrics.delivered += 1;
        return;
    }
    if matches!(
        song_status,
        SongStatus::NotFound
            | SongStatus::NoMatch
            | SongStatus::Stalled
            | SongStatus::StalledWaiting
            | SongStatus::Removed
    ) {
        metrics.failed += 1;
        return;
    }
    metrics.pending += 1;
    if matches!(
        song_status,
        SongStatus::Searching
            | SongStatus::Queued
            | SongStatus::Downloading
            | SongStatus::Downloaded
            | SongStatus::UpgradeQueued
    ) {
        metrics.active += 1;
    }
}

fn compute_library_ids_from_delivered_path(
    search_mode: SearchMode,
    delivered_path: Option<&str>,
) -> (Option<String>, Option<String>) {
    let Some(raw) = delivered_path else {
        return (None, None);
    };
    if raw.is_empty() {
        return (None, None);
    }
    let normalized = raw.replace('\\', "/");
    let rel = normalized.trim_start_matches('/');
    if rel.is_empty() {
        return (None, None);
    }
    match search_mode {
        SearchMode::Album => (None, Some(compute_folder_id("dest", rel))),
        SearchMode::Track => (Some(compute_track_id("dest", rel)), None),
    }
}

struct RawSourceSongRow {
    rowid: i64,
    song_id: String,
    artist: String,
    title: String,
    status: String,
    membership_status: Option<String>,
    source_type: String,
    search_mode: String,
    selected_format: Option<String>,
    selected_bitrate: Option<i64>,
    delivered_path: Option<String>,
    date_added: Option<String>,
    date_queued: Option<String>,
    date_downloaded: Option<String>,
    date_delivered: Option<String>,
    live_abs_path: Option<String>,
    search_attempts: i64,
    failed_peers_json: Option<String>,
    /// Filled after the row is read, from the membership's live delivered album files.
    live_album_folder: Option<String>,
    failed_album_files: Vec<AlbumFileRecord>,
    has_active_source: bool,
}

impl RawSourceSongRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            rowid: row.get(0)?,
            song_id: row.get(1)?,
            artist: row.get(2)?,
            title: row.get(3)?,
            status: row.get(4)?,
            membership_status: row.get(5)?,
            source_type: row.get(6)?,
            search_mode: row.get(7)?,
            selected_format: row.get(8)?,
            selected_bitrate: row.get(9)?,
            delivered_path: row.get(10)?,
            date_added: row.get(11)?,
            date_queued: row.get(12)?,
            date_downloaded: row.get(13)?,
            date_delivered: row.get(14)?,
            live_abs_path: row.get(15)?,
            search_attempts: row.get(16)?,
            failed_peers_json: row.get(17)?,
            live_album_folder: None,
            failed_album_files: Vec::new(),
            has_active_source: false,
        })
    }

    fn into_row(self, roots: &LibraryRoots) -> Result<SourceSongRow, SongError> {
        let search_mode = SearchMode::parse(&self.search_mode)?;
        let membership_status = self
            .membership_status
            .as_deref()
            .map(MembershipStatus::parse)
            .transpose()?;
        let (library_track_id, library_playlist_id) = compute_library_ids(
            search_mode,
            membership_status,
            self.live_abs_path.as_deref(),
            self.live_album_folder.as_deref(),
            self.delivered_path.as_deref(),
            roots,
        );
        let selected_bitrate = self
            .selected_bitrate
            .map(|val| i64_to_u32(val, "songs.selected_bitrate"))
            .transpose()?;
        let status = SongStatus::parse(&self.status)?;
        let status_note = match (search_mode, status) {
            _ if !self.has_active_source => None,
            (SearchMode::Album, SongStatus::New) => {
                album_search_note(self.search_attempts, self.failed_peers_json.as_deref())?
            }
            (SearchMode::Album, SongStatus::Downloading) => {
                album_file_retry_note(&self.failed_album_files)
            }
            _ => None,
        };

        Ok(SourceSongRow {
            song_id: SongId::new(self.song_id)?,
            rowid: self.rowid,
            artist: self.artist,
            title: self.title,
            status,
            membership_status,
            source_type: SourceType::parse(&self.source_type)?,
            search_mode,
            selected_format: self.selected_format,
            selected_bitrate,
            delivered_path: self.delivered_path,
            library_track_id,
            library_playlist_id,
            date_added: self.date_added,
            date_queued: self.date_queued,
            date_downloaded: self.date_downloaded,
            date_delivered: self.date_delivered,
            status_note,
        })
    }
}

fn album_file_retry_note(failed_files: &[AlbumFileRecord]) -> Option<SongStatusNote> {
    if failed_files
        .iter()
        .any(|file| file.retry() == Some(AlbumFileRetry::UsedUp))
    {
        return None;
    }
    let (not_before, _, retry) = failed_files
        .iter()
        .filter_map(|file| match file.retry() {
            Some(AlbumFileRetry::Scheduled { number, not_before }) => {
                Some((not_before, file.id, number))
            }
            Some(AlbumFileRetry::UsedUp) | None => None,
        })
        .min()?;
    Some(SongStatusNote::AlbumFileRetry {
        failed_files: u32::try_from(failed_files.len()).unwrap_or(u32::MAX),
        retry,
        retry_limit: ALBUM_FILE_RETRIES,
        not_before: not_before.to_rfc3339_opts(SecondsFormat::Secs, true),
    })
}

fn album_search_note(
    search_attempts: i64,
    failed_peers_json: Option<&str>,
) -> Result<Option<SongStatusNote>, SongError> {
    let search_attempts = i64_to_u32(search_attempts, "songs.search_attempts")?;
    let failed_peers = parse_failed_peers(failed_peers_json)?.len();
    if search_attempts == 0 && failed_peers == 0 {
        return Ok(None);
    }
    Ok(Some(SongStatusNote::AlbumSearch {
        search_attempts,
        attempt_limit: ALBUM_MAX_ATTEMPTS,
        failed_peers: u32::try_from(failed_peers).unwrap_or(u32::MAX),
    }))
}

fn parse_failed_peers(raw: Option<&str>) -> Result<HashSet<PeerUsername>, SongError> {
    let Some(json_str) = raw.filter(|json_str| !json_str.trim().is_empty()) else {
        return Ok(HashSet::new());
    };
    let peers: Vec<String> =
        serde_json::from_str(json_str).map_err(|err| SongError::CorruptData {
            column: "songs.failed_peers_json",
            detail: err.to_string(),
        })?;
    peers
        .into_iter()
        .map(|peer| {
            PeerUsername::new(peer).map_err(|err| SongError::CorruptData {
                column: "songs.failed_peers_json",
                detail: err.to_string(),
            })
        })
        .collect()
}

struct RawSongRow {
    rowid: i64,
    source_id: String,
    source_type: String,
    search_mode: String,
    raw_title: String,
    artist: String,
    title: String,
    version: Option<String>,
    status: String,
    date_added: String,
    date_downloaded: Option<String>,
    slsk_username: Option<String>,
    selected_filename: Option<String>,
    selected_format: Option<String>,
    selected_bitrate: Option<i64>,
    date_queued: Option<String>,
    local_path: Option<String>,
    date_delivered: Option<String>,
    delivered_path: Option<String>,
    last_upgrade_check: Option<String>,
    stall_check_bytes: Option<i64>,
    stall_check_time: Option<String>,
    stall_active_secs: i64,
    alt_source_count: i64,
    last_search_date: Option<String>,
    search_attempts: i64,
    source_table_id: Option<i64>,
    tracklist_json: Option<String>,
    failed_peers_json: Option<String>,
    selected_size: Option<i64>,
}

impl RawSongRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            rowid: row.get(0)?,
            source_id: row.get(1)?,
            source_type: row.get(2)?,
            search_mode: row.get(3)?,
            raw_title: row.get(4)?,
            artist: row.get(5)?,
            title: row.get(6)?,
            version: row.get(7)?,
            status: row.get(8)?,
            date_added: row.get(9)?,
            date_downloaded: row.get(10)?,
            slsk_username: row.get(11)?,
            selected_filename: row.get(12)?,
            selected_format: row.get(13)?,
            selected_bitrate: row.get(14)?,
            date_queued: row.get(15)?,
            local_path: row.get(16)?,
            date_delivered: row.get(17)?,
            delivered_path: row.get(18)?,
            last_upgrade_check: row.get(19)?,
            stall_check_bytes: row.get(20)?,
            stall_check_time: row.get(21)?,
            stall_active_secs: row.get(22)?,
            alt_source_count: row.get(23)?,
            last_search_date: row.get(24)?,
            search_attempts: row.get(25)?,
            source_table_id: row.get(26)?,
            tracklist_json: row.get(27)?,
            failed_peers_json: row.get(28)?,
            selected_size: row.get(29)?,
        })
    }

    fn into_record(self) -> Result<SongRecord, SongError> {
        let slsk_username = self
            .slsk_username
            .map(|raw| {
                PeerUsername::new(raw).map_err(|err| SongError::CorruptData {
                    column: "songs.slsk_username",
                    detail: err.to_string(),
                })
            })
            .transpose()?;
        let selected_filename = self
            .selected_filename
            .map(|raw| {
                RemotePath::new(raw).map_err(|err| SongError::CorruptData {
                    column: "songs.selected_filename",
                    detail: err.to_string(),
                })
            })
            .transpose()?;
        let selected_bitrate = self
            .selected_bitrate
            .map(|val| i64_to_u32(val, "songs.selected_bitrate"))
            .transpose()?;
        let stall_check_bytes = self
            .stall_check_bytes
            .map(|val| i64_to_u64(val, "songs.stall_check_bytes"))
            .transpose()?;
        let source_table_id = self.source_table_id.map(SourcePk::new).transpose()?;
        let selected_size = self
            .selected_size
            .map(|val| i64_to_u64(val, "songs.selected_size"))
            .transpose()?;

        Ok(SongRecord {
            rowid: self.rowid,
            source_id: SongId::new(self.source_id)?,
            source_type: SourceType::parse(&self.source_type)?,
            search_mode: SearchMode::parse(&self.search_mode)?,
            raw_title: self.raw_title,
            artist: self.artist,
            title: self.title,
            version: self.version,
            status: SongStatus::parse(&self.status)?,
            date_added: self.date_added,
            date_downloaded: self.date_downloaded,
            slsk_username,
            selected_filename,
            selected_format: self.selected_format,
            selected_bitrate,
            date_queued: self.date_queued,
            local_path: self.local_path,
            date_delivered: self.date_delivered,
            delivered_path: self.delivered_path,
            last_upgrade_check: self.last_upgrade_check,
            stall_check_bytes,
            stall_check_time: self.stall_check_time,
            stall_active_secs: self.stall_active_secs,
            alt_source_count: self.alt_source_count,
            last_search_date: self.last_search_date,
            search_attempts: self.search_attempts,
            source_table_id,
            tracklist_json: self.tracklist_json,
            failed_peers_json: self.failed_peers_json,
            selected_size,
        })
    }
}

struct RawMembershipRow {
    song_id: String,
    source_pk: i64,
    status: String,
    date_added: String,
    delivered_path: Option<String>,
    delivered_file_id: Option<i64>,
    delivered_size: Option<i64>,
}

impl RawMembershipRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            song_id: row.get(0)?,
            source_pk: row.get(1)?,
            status: row.get(2)?,
            date_added: row.get(3)?,
            delivered_path: row.get(4)?,
            delivered_file_id: row.get(5)?,
            delivered_size: row.get(6)?,
        })
    }

    fn into_membership(self) -> Result<SongMembership, SongError> {
        Ok(SongMembership {
            song_id: SongId::new(self.song_id)?,
            source_pk: SourcePk::new(self.source_pk)?,
            status: MembershipStatus::parse(&self.status)?,
            date_added: self.date_added,
            delivered_path: self.delivered_path,
            delivered_file_id: self.delivered_file_id.map(LibraryFileId::new).transpose()?,
            delivered_size: self
                .delivered_size
                .map(|val| i64_to_u64(val, "source_songs.delivered_size"))
                .transpose()?,
        })
    }
}

struct RawActiveMembershipRow {
    source_pk: i64,
    folder_name: String,
    source_name: String,
    status: String,
    delivered_path: Option<String>,
    delivered_file_id: Option<i64>,
    delivered_size: Option<i64>,
}

impl RawActiveMembershipRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            source_pk: row.get(0)?,
            folder_name: row.get(1)?,
            source_name: row.get(2)?,
            status: row.get(3)?,
            delivered_path: row.get(4)?,
            delivered_file_id: row.get(5)?,
            delivered_size: row.get(6)?,
        })
    }

    fn into_active(self) -> Result<ActiveMembership, SongError> {
        Ok(ActiveMembership {
            source_pk: SourcePk::new(self.source_pk)?,
            folder_name: self.folder_name,
            source_name: self.source_name,
            status: MembershipStatus::parse(&self.status)?,
            delivered_path: self.delivered_path,
            delivered_file_id: self.delivered_file_id.map(LibraryFileId::new).transpose()?,
            delivered_size: self
                .delivered_size
                .map(|val| i64_to_u64(val, "source_songs.delivered_size"))
                .transpose()?,
        })
    }
}

// ---------------------------------------------------------------------------
// Phase 5 helpers: album file checks, delivery commits, delivered-membership reads,
// and `pipeline_runs` rows
// ---------------------------------------------------------------------------

/// Song statuses in which a song holds its staged files and transfers: the staging delete rule
/// keeps a file such a song records, and its binding is not released. The list is the legacy
/// setup's `KEEP_STATUSES` (`automator/poller.py`).
const STAGING_KEEP_STATUSES_SQL: &str = "('new', 'searching', 'queued', 'downloaded', \
     'downloading', 'upgrade_queued', 'upgraded', 'not_found', 'no_match', 'stalled', \
     'stalled_waiting')";

const PIPELINE_RUN_SELECT_COLUMNS: &str = "
    id, run_number, started_at, finished_at, duration_secs,
    new_songs, downloads_queued, delivered, status, headline, headline_level
";

/// Headline of a run that startup found still `running`: the app quit or crashed during it.
const STALE_RUN_HEADLINE: &str = "Run did not finish: the app quit or crashed. See engine.log.";

/// Headline of a run that the scheduler closed after the shutdown grace period.
const INTERRUPTED_RUN_HEADLINE: &str = "Run interrupted before it finished.";

fn rfc3339_secs(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// Seconds between a stored RFC 3339 `started_at` and `finished_at`; `None` when the stored
/// value does not parse, as `automator/state.py` `_compute_duration_secs` does.
fn duration_since(started_at: &str, finished_at: DateTime<Utc>) -> Option<f64> {
    let start = DateTime::parse_from_rfc3339(started_at).ok()?;
    let millis = (finished_at - start.with_timezone(&Utc)).num_milliseconds();
    // Run durations stay far below 2^53 ms, so the conversion is exact.
    #[allow(clippy::cast_precision_loss)]
    let secs = millis as f64 / 1000.0;
    Some(secs.max(0.0))
}

fn check_song_search_mode(
    song_id: &SongId,
    actual: SearchMode,
    expected: SearchMode,
) -> Result<(), SongError> {
    if actual != expected {
        return Err(SongError::SearchModeMismatch {
            song_id: song_id.clone(),
            expected,
            actual,
        });
    }
    Ok(())
}

fn check_song_precondition(
    song_id: &SongId,
    current: SongStatus,
    allowed: &[SongStatus],
    operation: &'static str,
) -> Result<(), SongError> {
    if !allowed.contains(&current) {
        return Err(SongError::WrongSongStatus {
            song_id: song_id.clone(),
            status: current,
            operation,
        });
    }
    Ok(())
}

fn read_album_file_status_tx(
    tx: &Transaction<'_>,
    album_file_id: AlbumFileId,
) -> Result<AlbumFileStatus, SongError> {
    let raw: Option<String> = tx
        .query_row(
            "SELECT status FROM album_files WHERE id = ?1",
            [album_file_id.get()],
            |row| row.get(0),
        )
        .optional()?;
    let Some(status_raw) = raw else {
        return Err(SongError::AlbumFileNotFound(album_file_id));
    };
    AlbumFileStatus::parse(&status_raw)
}

fn check_album_file_retry_tx(
    tx: &Transaction<'_>,
    album_file_id: AlbumFileId,
    to: AlbumFileStatus,
) -> Result<u32, SongError> {
    let raw = tx
        .query_row(
            &format!("SELECT {ALBUM_FILE_SELECT_COLUMNS} FROM album_files WHERE id = ?1"),
            [album_file_id.get()],
            RawAlbumFileRow::from_row,
        )
        .optional()?;
    let Some(raw) = raw else {
        return Err(SongError::AlbumFileNotFound(album_file_id));
    };
    let file = raw.into_record()?;
    check_album_file_transition(album_file_id, file.status, to, &[AlbumFileStatus::Failed])?;
    if file.retry() == Some(AlbumFileRetry::UsedUp) {
        return Err(SongError::AlbumFileRetriesUsedUp(album_file_id));
    }
    let album_status = read_song_status_tx(tx, &file.source_id)?;
    check_song_precondition(
        &file.source_id,
        album_status,
        &[SongStatus::Downloading],
        "album file retry",
    )?;
    Ok(file.retry_count)
}

fn check_album_file_transition(
    album_file_id: AlbumFileId,
    from: AlbumFileStatus,
    to: AlbumFileStatus,
    allowed_from: &[AlbumFileStatus],
) -> Result<(), SongError> {
    if !allowed_from.contains(&from) || !is_allowed_album_file_transition(from, to) {
        return Err(SongError::InvalidAlbumFileTransition {
            album_file_id,
            from,
            to,
        });
    }
    Ok(())
}

/// `(slsk_username, filename)` of every `album_files` row of `song_id`, ordered by `id`.
fn album_file_keys_tx(
    tx: &Transaction<'_>,
    song_id: &SongId,
) -> Result<Vec<(String, String)>, SongError> {
    let mut stmt = tx.prepare(
        "SELECT slsk_username, filename FROM album_files WHERE source_id = ?1 ORDER BY id ASC",
    )?;
    let rows = stmt
        .query_map([song_id.as_str()], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<Vec<(String, String)>, _>>()?;
    Ok(rows)
}

fn requested_album_file_keys(
    username: &PeerUsername,
    files: &[NewAlbumFile],
) -> Vec<(String, String)> {
    files
        .iter()
        .map(|file| {
            (
                username.as_str().to_string(),
                file.filename.as_str().to_string(),
            )
        })
        .collect()
}

fn validate_delivered_path(delivered_path: &str, source_pk: SourcePk) -> Result<(), SongError> {
    if delivered_path.trim().is_empty() {
        return Err(SongError::InvalidInput(format!(
            "delivered_path must not be empty for source {source_pk}"
        )));
    }
    Ok(())
}

fn validate_mirror_path(mirror_path: &str) -> Result<(), SongError> {
    if mirror_path.trim().is_empty() {
        return Err(SongError::InvalidInput(
            "mirror_path must not be empty".to_string(),
        ));
    }
    Ok(())
}

fn validate_track_placements(placements: &[TrackPlacement]) -> Result<(), SongError> {
    if placements.is_empty() {
        return Err(SongError::InvalidInput(
            "a track delivery commit needs at least one placement".to_string(),
        ));
    }
    let mut seen = HashSet::new();
    for placement in placements {
        validate_delivered_path(&placement.delivered_path, placement.source_pk)?;
        if !seen.insert(placement.source_pk) {
            return Err(SongError::InvalidInput(format!(
                "source {} appears twice in one delivery commit",
                placement.source_pk
            )));
        }
        u64_to_i64(placement.delivered_size, "source_songs.delivered_size")?;
    }
    Ok(())
}

fn validate_rel_in_album(rel_in_album: &str) -> Result<(), SongError> {
    let trimmed = rel_in_album.trim();
    if trimmed.is_empty() {
        return Err(SongError::InvalidInput(
            "delivered_album_files rel_in_album must not be empty".to_string(),
        ));
    }
    if trimmed.starts_with('/') || trimmed.split('/').any(|segment| segment == "..") {
        return Err(SongError::InvalidInput(format!(
            "delivered_album_files rel_in_album must stay inside the album folder: {rel_in_album:?}"
        )));
    }
    Ok(())
}

fn validate_album_placements(placements: &[AlbumPlacement]) -> Result<(), SongError> {
    if placements.is_empty() {
        return Err(SongError::InvalidInput(
            "an album delivery commit needs at least one placement".to_string(),
        ));
    }
    let mut seen_sources = HashSet::new();
    for placement in placements {
        validate_delivered_path(&placement.delivered_path, placement.source_pk)?;
        if !seen_sources.insert(placement.source_pk) {
            return Err(SongError::InvalidInput(format!(
                "source {} appears twice in one album delivery commit",
                placement.source_pk
            )));
        }
        if placement.files.is_empty() {
            return Err(SongError::InvalidInput(format!(
                "album delivery for source {} lists no audio file",
                placement.source_pk
            )));
        }
        let mut seen_rel = HashSet::new();
        let mut seen_abs = HashSet::new();
        for file in &placement.files {
            validate_rel_in_album(&file.rel_in_album)?;
            if !seen_rel.insert(file.rel_in_album.as_str()) {
                return Err(SongError::InvalidInput(format!(
                    "rel_in_album {:?} appears twice for source {}",
                    file.rel_in_album, placement.source_pk
                )));
            }
            if !seen_abs.insert(file.file.abs_path.as_str()) {
                return Err(SongError::InvalidInput(format!(
                    "file {:?} appears twice for source {}",
                    file.file.abs_path, placement.source_pk
                )));
            }
            u64_to_i64(file.delivered_size, "delivered_album_files.delivered_size")?;
        }
    }
    Ok(())
}

/// Register a placed file in `files` inside the caller's transaction and return its file ID.
fn register_placed_file_tx(
    tx: &Transaction<'_>,
    file: &SeenFile,
) -> Result<LibraryFileId, SongError> {
    let raw = LibraryDb::register_file_in_tx(tx, file)?;
    LibraryFileId::new(raw)
}

/// The live file ID at `abs_path`, without writing anything.
fn live_file_id_at(conn: &Connection, abs_path: &str) -> Result<Option<LibraryFileId>, SongError> {
    LibraryDb::live_file_by_path_in_tx(conn, abs_path)?
        .map(|live| LibraryFileId::new(live.file_id))
        .transpose()
}

struct MembershipRecordRow {
    status: MembershipStatus,
    delivered_path: Option<String>,
    delivered_file_id: Option<i64>,
    delivered_size: Option<i64>,
}

fn read_membership_record_tx(
    tx: &Transaction<'_>,
    song_id: &SongId,
    source_pk: SourcePk,
) -> Result<MembershipRecordRow, SongError> {
    let raw = tx
        .query_row(
            "SELECT status, delivered_path, delivered_file_id, delivered_size
             FROM source_songs WHERE song_id = ?1 AND source_pk = ?2",
            params![song_id.as_str(), source_pk.get()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    MembershipRecordRow {
                        status: MembershipStatus::Pending,
                        delivered_path: row.get(1)?,
                        delivered_file_id: row.get(2)?,
                        delivered_size: row.get(3)?,
                    },
                ))
            },
        )
        .optional()?;
    let Some((status, record)) = raw else {
        return Err(SongError::MembershipNotFound {
            song_id: song_id.clone(),
            source_pk,
        });
    };
    Ok(MembershipRecordRow {
        status: MembershipStatus::parse(&status)?,
        ..record
    })
}

/// `Some` when the membership already holds exactly this track delivery record.
fn committed_track_placement_tx(
    tx: &Transaction<'_>,
    song_id: &SongId,
    placement: &TrackPlacement,
) -> Result<Option<CommittedPlacement>, SongError> {
    let Some(file_id) = live_file_id_at(tx, &placement.file.abs_path)? else {
        return Ok(None);
    };
    let record = read_membership_record_tx(tx, song_id, placement.source_pk)?;
    let size = u64_to_i64(placement.delivered_size, "source_songs.delivered_size")?;
    let matches = record.status == MembershipStatus::Delivered
        && record.delivered_file_id == Some(file_id.get())
        && record.delivered_size == Some(size)
        && record.delivered_path.as_deref() == Some(placement.delivered_path.as_str());
    Ok(matches.then_some(CommittedPlacement {
        source_pk: placement.source_pk,
        file_id,
        delivered_size: placement.delivered_size,
    }))
}

fn check_membership_delivery(
    song_id: &SongId,
    source_pk: SourcePk,
    current: MembershipStatus,
    allowed_from: &[MembershipStatus],
) -> Result<(), SongError> {
    if !allowed_from.contains(&current)
        || !is_allowed_membership_transition(current, MembershipStatus::Delivered)
    {
        return Err(SongError::InvalidMembershipTransition {
            song_id: song_id.clone(),
            source_pk,
            from: current,
            to: MembershipStatus::Delivered,
        });
    }
    Ok(())
}

/// Register `placement.file` and point the membership's track delivery record at it.
fn write_track_placement_tx(
    tx: &Transaction<'_>,
    song_id: &SongId,
    placement: &TrackPlacement,
    allowed_from: &[MembershipStatus],
    copy_tags_from: Option<LibraryFileId>,
) -> Result<(CommittedPlacement, usize), SongError> {
    let current = read_membership_status_tx(tx, song_id, placement.source_pk)?;
    check_membership_delivery(song_id, placement.source_pk, current, allowed_from)?;
    let file_id = register_placed_file_tx(tx, &placement.file)?;
    let copied = match copy_tags_from {
        Some(from) => LibraryDb::copy_file_tags_in_tx(tx, from.get(), file_id.get())?,
        None => 0,
    };
    let size = u64_to_i64(placement.delivered_size, "source_songs.delivered_size")?;
    tx.execute(
        "UPDATE source_songs
         SET status = 'delivered',
             delivered_path = ?1,
             delivered_file_id = ?2,
             delivered_size = ?3
         WHERE song_id = ?4 AND source_pk = ?5",
        params![
            placement.delivered_path.as_str(),
            file_id.get(),
            size,
            song_id.as_str(),
            placement.source_pk.get(),
        ],
    )?;
    Ok((
        CommittedPlacement {
            source_pk: placement.source_pk,
            file_id,
            delivered_size: placement.delivered_size,
        },
        copied,
    ))
}

fn read_delivered_album_files_tx(
    conn: &Connection,
    song_id: &SongId,
    source_pk: SourcePk,
) -> Result<Vec<DeliveredAlbumFileRecord>, SongError> {
    let mut stmt = conn.prepare(
        "SELECT song_id, source_pk, file_id, rel_in_album, delivered_size
         FROM delivered_album_files
         WHERE song_id = ?1 AND source_pk = ?2
         ORDER BY rel_in_album ASC",
    )?;
    let raw_rows = stmt
        .query_map(
            params![song_id.as_str(), source_pk.get()],
            RawDeliveredAlbumFileRow::from_row,
        )?
        .collect::<Result<Vec<_>, _>>()?;
    raw_rows
        .into_iter()
        .map(RawDeliveredAlbumFileRow::into_record)
        .collect()
}

/// `Some` when the membership already holds exactly this album's delivery records.
fn committed_album_placement_tx(
    tx: &Transaction<'_>,
    song_id: &SongId,
    placement: &AlbumPlacement,
) -> Result<Option<CommittedAlbumPlacement>, SongError> {
    let record = read_membership_record_tx(tx, song_id, placement.source_pk)?;
    if record.status != MembershipStatus::Delivered
        || record.delivered_path.as_deref() != Some(placement.delivered_path.as_str())
    {
        return Ok(None);
    }
    let mut expected = Vec::with_capacity(placement.files.len());
    for file in &placement.files {
        let Some(file_id) = live_file_id_at(tx, &file.file.abs_path)? else {
            return Ok(None);
        };
        expected.push(DeliveredAlbumFileRecord {
            song_id: song_id.clone(),
            source_pk: placement.source_pk,
            file_id,
            rel_in_album: file.rel_in_album.clone(),
            delivered_size: Some(file.delivered_size),
        });
    }
    expected.sort_by(|a, b| a.rel_in_album.cmp(&b.rel_in_album));
    let stored = read_delivered_album_files_tx(tx, song_id, placement.source_pk)?;
    Ok((stored == expected).then_some(CommittedAlbumPlacement {
        source_pk: placement.source_pk,
        files: stored,
    }))
}

/// Register every audio file of the album and replace the membership's album delivery records.
fn write_album_placement_tx(
    tx: &Transaction<'_>,
    song_id: &SongId,
    placement: &AlbumPlacement,
    allowed_from: &[MembershipStatus],
) -> Result<CommittedAlbumPlacement, SongError> {
    let current = read_membership_status_tx(tx, song_id, placement.source_pk)?;
    check_membership_delivery(song_id, placement.source_pk, current, allowed_from)?;

    let mut records = Vec::with_capacity(placement.files.len());
    for file in &placement.files {
        let file_id = register_placed_file_tx(tx, &file.file)?;
        records.push(DeliveredAlbumFileRecord {
            song_id: song_id.clone(),
            source_pk: placement.source_pk,
            file_id,
            rel_in_album: file.rel_in_album.clone(),
            delivered_size: Some(file.delivered_size),
        });
    }

    tx.execute(
        "UPDATE source_songs
         SET status = 'delivered',
             delivered_path = ?1,
             delivered_file_id = NULL,
             delivered_size = NULL
         WHERE song_id = ?2 AND source_pk = ?3",
        params![
            placement.delivered_path.as_str(),
            song_id.as_str(),
            placement.source_pk.get(),
        ],
    )?;
    tx.execute(
        "DELETE FROM delivered_album_files WHERE song_id = ?1 AND source_pk = ?2",
        params![song_id.as_str(), placement.source_pk.get()],
    )?;
    {
        let mut stmt = tx.prepare(
            "INSERT INTO delivered_album_files
                 (song_id, source_pk, file_id, rel_in_album, delivered_size)
             VALUES (?1, ?2, ?3, ?4, ?5)",
        )?;
        for record in &records {
            let size = record
                .delivered_size
                .map(|val| u64_to_i64(val, "delivered_album_files.delivered_size"))
                .transpose()?;
            stmt.execute(params![
                song_id.as_str(),
                placement.source_pk.get(),
                record.file_id.get(),
                record.rel_in_album.as_str(),
                size,
            ])?;
        }
    }
    records.sort_by(|a, b| a.rel_in_album.cmp(&b.rel_in_album));
    Ok(CommittedAlbumPlacement {
        source_pk: placement.source_pk,
        files: records,
    })
}

/// Number of delivery records of any song that point at `file_id`.
fn count_delivery_records_for_file(
    conn: &Connection,
    file_id: LibraryFileId,
) -> Result<usize, SongError> {
    let count: i64 = conn.query_row(
        "SELECT
             (SELECT COUNT(*) FROM source_songs WHERE delivered_file_id = ?1)
           + (SELECT COUNT(*) FROM delivered_album_files WHERE file_id = ?1)",
        [file_id.get()],
        |row| row.get(0),
    )?;
    usize::try_from(count).map_err(|_| SongError::CorruptData {
        column: "delivery_records.count",
        detail: format!("negative count {count}"),
    })
}

/// The staged file a track's record names, for the evidence a delivery commit returns.
fn track_staging_tx(tx: &Transaction<'_>, song_id: &SongId) -> Result<DeliveredStaging, SongError> {
    let path: Option<String> = tx.query_row(
        "SELECT local_path FROM songs WHERE source_id = ?1",
        params![song_id.as_str()],
        |row| row.get(0),
    )?;
    Ok(DeliveredStaging::recorded(song_id, path))
}

/// The staged files an album's `album_files` rows name, for the evidence a delivery commit
/// returns.
fn album_staging_tx(tx: &Transaction<'_>, song_id: &SongId) -> Result<DeliveredStaging, SongError> {
    let mut stmt = tx.prepare(
        "SELECT local_path FROM album_files WHERE source_id = ?1 AND local_path IS NOT NULL",
    )?;
    let paths = stmt
        .query_map(params![song_id.as_str()], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(DeliveredStaging::recorded(song_id, paths))
}

fn mark_song_delivered_tx(
    tx: &Transaction<'_>,
    song_id: &SongId,
    mirror_path: &str,
    now: &str,
) -> Result<(), SongError> {
    tx.execute(
        "UPDATE songs
         SET status = 'delivered',
             date_delivered = ?1,
             delivered_path = ?2
         WHERE source_id = ?3",
        params![now, mirror_path, song_id.as_str()],
    )?;
    Ok(())
}

/// Delivered memberships with their records, for one song or (with `None`) for every song.
fn delivered_memberships(
    conn: &Connection,
    song_id: Option<&SongId>,
) -> Result<Vec<DeliveredMembership>, SongError> {
    let mut stmt = conn.prepare(
        "SELECT ss.song_id, ss.source_pk, sg.search_mode,
                CASE WHEN src.id IS NOT NULL AND src.enabled = 1 AND src.deleted_at IS NULL
                     THEN 1 ELSE 0 END AS source_active,
                ss.delivered_path, ss.delivered_file_id, ss.delivered_size, lf.abs_path
         FROM source_songs ss
         JOIN songs sg ON sg.source_id = ss.song_id
         LEFT JOIN sources src ON src.id = ss.source_pk
         LEFT JOIN files lf ON lf.file_id = ss.delivered_file_id AND lf.vanished_at IS NULL
         WHERE ss.status = 'delivered'
           AND (?1 IS NULL OR ss.song_id = ?1)
         ORDER BY ss.song_id ASC, ss.source_pk ASC",
    )?;
    type Raw = (
        String,
        i64,
        String,
        bool,
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<String>,
    );
    let raw_rows = stmt
        .query_map([song_id.map(SongId::as_str)], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
                row.get(7)?,
            ))
        })?
        .collect::<Result<Vec<Raw>, _>>()?;

    let mut album_stmt = conn.prepare(
        "SELECT daf.file_id, daf.rel_in_album, daf.delivered_size, lf.abs_path
         FROM delivered_album_files daf
         LEFT JOIN files lf ON lf.file_id = daf.file_id AND lf.vanished_at IS NULL
         WHERE daf.song_id = ?1 AND daf.source_pk = ?2
         ORDER BY daf.rel_in_album ASC",
    )?;

    let mut out = Vec::with_capacity(raw_rows.len());
    for (sid, spk, mode, active, delivered_path, file_id, size, live) in raw_rows {
        let album_raw = album_stmt
            .query_map(params![sid.as_str(), spk], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let album_files = album_raw
            .into_iter()
            .map(|(fid, rel_in_album, dsize, live_abs_path)| {
                Ok(DeliveredAlbumFileLocation {
                    file_id: LibraryFileId::new(fid)?,
                    rel_in_album,
                    delivered_size: dsize
                        .map(|val| i64_to_u64(val, "delivered_album_files.delivered_size"))
                        .transpose()?,
                    live_abs_path,
                })
            })
            .collect::<Result<Vec<_>, SongError>>()?;
        let track_file = file_id
            .map(|fid| {
                Ok::<_, SongError>(DeliveredFileLocation {
                    file_id: LibraryFileId::new(fid)?,
                    delivered_size: size
                        .map(|val| i64_to_u64(val, "source_songs.delivered_size"))
                        .transpose()?,
                    live_abs_path: live.clone(),
                })
            })
            .transpose()?;
        out.push(DeliveredMembership {
            song_id: SongId::new(sid)?,
            source_pk: SourcePk::new(spk)?,
            search_mode: SearchMode::parse(&mode)?,
            source_active: active,
            delivered_path,
            track_file,
            album_files,
        });
    }
    Ok(out)
}

fn active_memberships_on(
    conn: &Connection,
    song_id: &SongId,
) -> Result<Vec<ActiveMembership>, SongError> {
    let mut stmt = conn.prepare(
        "SELECT ss.source_pk, s.folder_name, s.name AS source_name, ss.status,
                ss.delivered_path, ss.delivered_file_id, ss.delivered_size
         FROM source_songs ss
         JOIN sources s ON ss.source_pk = s.id
         WHERE ss.song_id = ?1
           AND s.enabled = 1
           AND s.deleted_at IS NULL
         ORDER BY ss.source_pk ASC",
    )?;
    let raw_rows = stmt
        .query_map([song_id.as_str()], RawActiveMembershipRow::from_row)?
        .collect::<Result<Vec<_>, _>>()?;
    raw_rows
        .into_iter()
        .map(RawActiveMembershipRow::into_active)
        .collect()
}

fn songs_matching(
    conn: &Connection,
    where_and_order: &str,
    params: &[&dyn rusqlite::ToSql],
) -> Result<Vec<SongRecord>, SongError> {
    let sql = format!("SELECT {SONG_SELECT_COLUMNS} FROM songs {where_and_order}");
    let mut stmt = conn.prepare(&sql)?;
    let raw_rows = stmt
        .query_map(params, RawSongRow::from_row)?
        .collect::<Result<Vec<_>, _>>()?;
    raw_rows.into_iter().map(RawSongRow::into_record).collect()
}

fn delivery_candidates(
    conn: &Connection,
    songs: Vec<SongRecord>,
) -> Result<Vec<DeliveryCandidate>, SongError> {
    songs
        .into_iter()
        .map(|song| {
            let memberships = active_memberships_on(conn, &song.source_id)?;
            let delivered = delivered_memberships(conn, Some(&song.source_id))?;
            Ok(DeliveryCandidate {
                song,
                memberships,
                delivered,
            })
        })
        .collect()
}

struct RawPipelineRunRow {
    id: i64,
    run_number: i64,
    started_at: String,
    finished_at: Option<String>,
    duration_secs: Option<f64>,
    new_songs: i64,
    downloads_queued: i64,
    delivered: i64,
    status: String,
    headline: Option<String>,
    headline_level: String,
}

impl RawPipelineRunRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            run_number: row.get(1)?,
            started_at: row.get(2)?,
            finished_at: row.get(3)?,
            duration_secs: row.get(4)?,
            new_songs: row.get(5)?,
            downloads_queued: row.get(6)?,
            delivered: row.get(7)?,
            status: row.get(8)?,
            headline: row.get(9)?,
            headline_level: row.get(10)?,
        })
    }

    fn into_record(self) -> Result<PipelineRunRecord, SongError> {
        let status =
            PipelineRunStatus::parse(&self.status).ok_or_else(|| SongError::CorruptData {
                column: "pipeline_runs.status",
                detail: format!("unknown status {:?}", self.status),
            })?;
        let headline_level =
            HeadlineLevel::parse(&self.headline_level).ok_or_else(|| SongError::CorruptData {
                column: "pipeline_runs.headline_level",
                detail: format!("unknown level {:?}", self.headline_level),
            })?;
        Ok(PipelineRunRecord {
            id: self.id,
            run_number: self.run_number,
            started_at: self.started_at,
            finished_at: self.finished_at,
            duration_secs: self.duration_secs,
            counts: EngineRunCounts {
                new_songs: i64_to_u64(self.new_songs, "pipeline_runs.new_songs")?,
                downloads_queued: i64_to_u64(
                    self.downloads_queued,
                    "pipeline_runs.downloads_queued",
                )?,
                delivered: i64_to_u64(self.delivered, "pipeline_runs.delivered")?,
            },
            status,
            headline: self.headline,
            headline_level,
        })
    }
}

fn read_pipeline_run_status_tx(
    tx: &Transaction<'_>,
    run_id: i64,
) -> Result<(PipelineRunStatus, String), SongError> {
    let raw: Option<(String, String)> = tx
        .query_row(
            "SELECT status, started_at FROM pipeline_runs WHERE id = ?1",
            [run_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((status_raw, started_at)) = raw else {
        return Err(SongError::PipelineRunNotFound(run_id));
    };
    let status = PipelineRunStatus::parse(&status_raw).ok_or_else(|| SongError::CorruptData {
        column: "pipeline_runs.status",
        detail: format!("unknown status {status_raw:?}"),
    })?;
    Ok((status, started_at))
}

/// Derive Source Detail's Play track ID from where the delivered file is now.
///
/// ADR-0005: Play acts only on memberships whose status is `delivered`. For a delivered track
/// membership the track ID comes from the live `files.abs_path` of `delivered_file_id` under the
/// dest or share root, so Play follows moves and folder renames. It falls back to the path at
/// delivery time when the file ID is empty, vanished, or outside both roots.
/// Play and Open Album IDs for one Source Detail row. A delivered track's ID follows the live
/// path of its file ID, and a delivered album's playlist ID follows the live folder of its
/// delivered album files. Both fall back to `delivered_path` when the live place is unknown or
/// outside the dest and share roots.
fn compute_library_ids(
    search_mode: SearchMode,
    membership_status: Option<MembershipStatus>,
    live_abs_path: Option<&str>,
    live_album_folder: Option<&str>,
    delivered_path: Option<&str>,
    roots: &LibraryRoots,
) -> (Option<String>, Option<String>) {
    if membership_status.is_some_and(|status| status != MembershipStatus::Delivered) {
        return (None, None);
    }
    let live = match search_mode {
        SearchMode::Track => live_abs_path,
        SearchMode::Album => live_album_folder,
    };
    if let Some((root_key, rel)) = live.and_then(|path| rel_under_library_roots(path, roots)) {
        return match search_mode {
            SearchMode::Track => (Some(compute_track_id(root_key, rel)), None),
            SearchMode::Album => (None, Some(compute_folder_id(root_key, rel))),
        };
    }
    compute_library_ids_from_delivered_path(search_mode, delivered_path)
}

/// The root key and non-empty relative path of an NFC absolute path under the dest or share
/// root.
fn rel_under_library_roots<'a>(
    abs_path: &'a str,
    roots: &LibraryRoots,
) -> Option<(&'static str, &'a str)> {
    let candidates = [
        ("dest", roots.dest_path().map(|root| root.as_path())),
        ("share", roots.share_path().map(|root| root.as_path())),
    ];
    candidates.into_iter().find_map(|(root_key, root)| {
        let root_nfc: String = root?.to_string_lossy().nfc().collect();
        let root_trimmed = root_nfc.trim_end_matches('/');
        if root_trimmed.is_empty() {
            return None;
        }
        abs_path
            .strip_prefix(root_trimmed)
            .and_then(|rest| rest.strip_prefix('/'))
            .filter(|rel| !rel.is_empty())
            .map(|rel| (root_key, rel))
    })
}

/// The live folder of a delivered album: the first live file whose path still ends with its
/// `rel_in_album`, with that suffix removed. A file moved out of the album folder is skipped.
fn live_album_folder(live_files: &[(String, String)]) -> Option<String> {
    live_files.iter().find_map(|(abs_path, rel_in_album)| {
        let rel_nfc: String = rel_in_album.nfc().collect();
        abs_path
            .strip_suffix(rel_nfc.as_str())
            .and_then(|folder| folder.strip_suffix('/'))
            .filter(|folder| !folder.is_empty())
            .map(str::to_string)
    })
}

/// Repository owning all SQL on `songs`, `source_songs`, `album_files`, and
/// `delivered_album_files`.
///
/// Cheap to clone (`Arc<AppDb>`). Status-mutating helpers are `pub(super)` inside the `songs`
/// module so callers outside `songs` cannot bypass [`super::SongLifecycle`]:
///
/// ```compile_fail,E0624
/// use std::sync::Arc;
/// use soulsync_core::app_db::AppDb;
/// use soulsync_core::core_migrations;
/// use soulsync_sync::migrations::sync_migrations;
/// use soulsync_sync::songs::{SongId, SongStore};
///
/// let db = Arc::new(AppDb::open_in_memory(&[core_migrations(), sync_migrations()]).unwrap());
/// let store = SongStore::new(db);
/// let song_id = SongId::new("tf:abc123def456").unwrap();
/// let _ = store.transition_retry_song(&song_id, "2026-12-08T00:00:00Z");
/// ```
///
/// Album-file status mutators stay private to `songs` as well:
///
/// ```compile_fail
/// use std::sync::Arc;
/// use soulsync_core::app_db::AppDb;
/// use soulsync_core::core_migrations;
/// use soulsync_sync::migrations::sync_migrations;
/// use soulsync_sync::songs::{AlbumFileId, AlbumFileStatus, SongStore};
///
/// let db = Arc::new(AppDb::open_in_memory(&[core_migrations(), sync_migrations()]).unwrap());
/// let store = SongStore::new(db);
/// let file_id = AlbumFileId::new(1).unwrap();
/// let now = "2026-12-08T00:00:00Z";
/// let _ = store.transition_album_file_status(file_id, AlbumFileStatus::Downloaded, None, None, now);
/// ```
#[derive(Debug, Clone)]
pub struct SongStore {
    db: Arc<AppDb>,
}

impl SongStore {
    /// Wrap the shared app database as the single song-table repository.
    pub fn new(db: Arc<AppDb>) -> Self {
        Self { db }
    }

    // -----------------------------------------------------------------------
    // Public ingestion, read queries, and non-status metadata updates
    // -----------------------------------------------------------------------

    /// Insert new songs (`INSERT OR IGNORE`) and always record `source_songs` memberships with
    /// initial status `'pending'` inside one short transaction. Returns newly inserted `songs`
    /// row count.
    pub fn add_songs(
        &self,
        songs: &[NewSong],
        default_source_pk: Option<SourcePk>,
    ) -> Result<usize, SongError> {
        if songs.is_empty() {
            return Ok(0);
        }

        let now = utc_now();
        self.db.transaction(|tx| {
            let mut existing_ids = {
                let mut stmt = tx.prepare("SELECT source_id FROM songs")?;
                let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
                let mut ids = HashSet::new();
                for row in rows {
                    ids.insert(row?);
                }
                ids
            };

            let mut songs_inserted = 0usize;
            for song in songs {
                let sid = song.source_id.as_str();
                let artist_empty = song.artist.trim().is_empty();
                let title_empty = song.title.trim().is_empty();
                let source_pk = song.source_table_id.or(default_source_pk);
                let already_known = existing_ids.contains(sid);

                if artist_empty && title_empty && !already_known {
                    warn!(
                        source_type = %song.source_type,
                        song_id = sid,
                        raw_title = %song.raw_title,
                        "dropping unparseable song entry with empty artist and title"
                    );
                    continue;
                }

                if !already_known {
                    let changed = tx.execute(
                        "INSERT OR IGNORE INTO songs
                            (source_id, source_type, search_mode, raw_title, artist, title,
                             version, status, date_added, source_table_id)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'new', ?8, ?9)",
                        params![
                            sid,
                            song.source_type.as_str(),
                            song.search_mode.as_str(),
                            song.raw_title.as_str(),
                            song.artist.as_str(),
                            song.title.as_str(),
                            song.version.as_deref(),
                            now.as_str(),
                            source_pk.map(SourcePk::get),
                        ],
                    )?;
                    if changed > 0 {
                        songs_inserted += 1;
                        existing_ids.insert(sid.to_string());
                    }
                }

                if let Some(spk) = source_pk {
                    tx.execute(
                        "INSERT OR IGNORE INTO source_songs
                            (song_id, source_pk, status, date_added)
                         VALUES (?1, ?2, 'pending', ?3)",
                        params![sid, spk.get(), now.as_str()],
                    )?;
                }
            }

            Ok(songs_inserted)
        })
    }

    /// Fetch a single song by [`SongId`] through [`AppDb::read`].
    pub fn get_song(&self, song_id: &SongId) -> Result<Option<SongRecord>, SongError> {
        let sql = format!("SELECT {SONG_SELECT_COLUMNS} FROM songs WHERE source_id = ?1");
        self.db.read(|conn| {
            let raw = conn
                .query_row(&sql, [song_id.as_str()], RawSongRow::from_row)
                .optional()?;
            raw.map(RawSongRow::into_record).transpose()
        })
    }

    /// Fetch all songs currently in `status`, ordered by `date_added ASC`.
    pub fn get_songs_by_status(&self, status: SongStatus) -> Result<Vec<SongRecord>, SongError> {
        let sql = format!(
            "SELECT {SONG_SELECT_COLUMNS}
             FROM songs
             WHERE status = ?1
             ORDER BY date_added ASC, rowid ASC"
        );
        self.db.read(|conn| {
            let mut stmt = conn.prepare(&sql)?;
            let raw_rows = stmt
                .query_map([status.as_str()], RawSongRow::from_row)?
                .collect::<Result<Vec<_>, _>>()?;
            raw_rows.into_iter().map(RawSongRow::into_record).collect()
        })
    }

    /// Fetch track-mode `new` songs belonging to at least one enabled, non-deleted source.
    pub fn get_pending_tracks(&self) -> Result<Vec<SongRecord>, SongError> {
        let sql = format!(
            "SELECT {SONG_SELECT_COLUMNS}
             FROM songs
             WHERE status = 'new'
               AND search_mode = 'track'
               AND (TRIM(COALESCE(artist, '')) != '' OR TRIM(COALESCE(title, '')) != '')
               AND {ACTIVE_SOURCE_EXISTS_SQL}
             ORDER BY date_added ASC, rowid ASC"
        );
        self.db.read(|conn| {
            let mut stmt = conn.prepare(&sql)?;
            let raw_rows = stmt
                .query_map([], RawSongRow::from_row)?
                .collect::<Result<Vec<_>, _>>()?;
            raw_rows.into_iter().map(RawSongRow::into_record).collect()
        })
    }

    /// Fetch album-mode `new` songs (`search_attempts < 10`) belonging to an active source.
    pub fn get_pending_albums(&self) -> Result<Vec<SongRecord>, SongError> {
        let sql = format!(
            "SELECT {SONG_SELECT_COLUMNS}
             FROM songs
             WHERE search_mode = 'album'
               AND status = 'new'
               AND search_attempts < 10
               AND {ACTIVE_SOURCE_EXISTS_SQL}
             ORDER BY date_added ASC, rowid ASC"
        );
        self.db.read(|conn| {
            let mut stmt = conn.prepare(&sql)?;
            let raw_rows = stmt
                .query_map([], RawSongRow::from_row)?
                .collect::<Result<Vec<_>, _>>()?;
            raw_rows.into_iter().map(RawSongRow::into_record).collect()
        })
    }

    /// Return all known [`SongId`] values currently present in `songs`.
    pub fn get_known_ids(&self) -> Result<HashSet<SongId>, SongError> {
        self.db.read(|conn| {
            let mut stmt = conn.prepare("SELECT source_id FROM songs")?;
            let raw_ids = stmt
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            raw_ids.into_iter().map(SongId::new).collect()
        })
    }

    /// Return a `raw_title -> SongId` map for stored songs, optionally filtered by `source_type`.
    pub fn get_known_raw_titles(
        &self,
        source_type: Option<SourceType>,
    ) -> Result<HashMap<String, SongId>, SongError> {
        self.db.read(|conn| {
            let pairs: Vec<(String, String)> = match source_type {
                Some(kind) => {
                    let mut stmt = conn
                        .prepare("SELECT raw_title, source_id FROM songs WHERE source_type = ?1")?;
                    let rows = stmt
                        .query_map([kind.as_str()], |row| Ok((row.get(0)?, row.get(1)?)))?
                        .collect::<Result<Vec<_>, _>>()?;
                    rows
                }
                None => {
                    let mut stmt = conn.prepare("SELECT raw_title, source_id FROM songs")?;
                    let rows = stmt
                        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                        .collect::<Result<Vec<_>, _>>()?;
                    rows
                }
            };

            let mut out = HashMap::new();
            for (raw_title, sid) in pairs {
                if !raw_title.is_empty() {
                    out.insert(raw_title, SongId::new(sid)?);
                }
            }
            Ok(out)
        })
    }

    /// Return all `source_songs` rows for `song_id` (active, disabled, and deleted sources).
    pub fn get_memberships(&self, song_id: &SongId) -> Result<Vec<SongMembership>, SongError> {
        self.db.read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT song_id, source_pk, status, date_added,
                        delivered_path, delivered_file_id, delivered_size
                 FROM source_songs
                 WHERE song_id = ?1
                 ORDER BY source_pk ASC",
            )?;
            let raw_rows = stmt
                .query_map([song_id.as_str()], RawMembershipRow::from_row)?
                .collect::<Result<Vec<_>, _>>()?;
            raw_rows
                .into_iter()
                .map(RawMembershipRow::into_membership)
                .collect()
        })
    }

    /// Return enabled, non-deleted source memberships for `song_id`, ordered by `source_pk ASC`.
    pub fn get_active_memberships(
        &self,
        song_id: &SongId,
    ) -> Result<Vec<ActiveMembership>, SongError> {
        self.db.read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT ss.source_pk, s.folder_name, s.name AS source_name, ss.status,
                        ss.delivered_path, ss.delivered_file_id, ss.delivered_size
                 FROM source_songs ss
                 JOIN sources s ON ss.source_pk = s.id
                 WHERE ss.song_id = ?1
                   AND s.enabled = 1
                   AND s.deleted_at IS NULL
                 ORDER BY ss.source_pk ASC",
            )?;
            let raw_rows = stmt
                .query_map([song_id.as_str()], RawActiveMembershipRow::from_row)?
                .collect::<Result<Vec<_>, _>>()?;
            raw_rows
                .into_iter()
                .map(RawActiveMembershipRow::into_active)
                .collect()
        })
    }

    /// Which sources hold `song_id`: an enabled one, only disabled ones, or none that is not
    /// deleted.
    pub(crate) fn source_hold(&self, song_id: &SongId) -> Result<SourceHold, SongError> {
        self.db.read(|conn| {
            let (active, held): (bool, bool) = conn.query_row(
                &format!(
                    "SELECT {ACTIVE_SOURCE_EXISTS_SQL}, {UNDELETED_SOURCE_EXISTS_SQL}
                     FROM songs WHERE source_id = ?1"
                ),
                [song_id.as_str()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            Ok(if active {
                SourceHold::Active
            } else if held {
                SourceHold::Disabled
            } else {
                SourceHold::Deleted
            })
        })
    }

    /// Return `true` when `song_id` has at least one row in `source_songs`.
    pub fn has_any_memberships(&self, song_id: &SongId) -> Result<bool, SongError> {
        self.db.read(|conn| {
            let exists: bool = conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM source_songs WHERE song_id = ?1)",
                [song_id.as_str()],
                |row| row.get(0),
            )?;
            Ok(exists)
        })
    }

    /// Compute per-source metrics (`total`, `delivered`, `pending`, `active`, `failed`) for every
    /// source in one [`AppDb::read`] pass, matching `api_sources.py`.
    pub fn compute_metrics_for_all_sources(
        &self,
    ) -> Result<HashMap<SourcePk, SourceMetrics>, SongError> {
        self.db.read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT
                     ss.source_pk AS src_id,
                     s.status AS song_status,
                     ss.status AS membership_status,
                     s.date_delivered AS date_delivered
                 FROM source_songs ss
                 JOIN songs s ON s.source_id = ss.song_id

                 UNION ALL

                 SELECT
                     s.source_table_id AS src_id,
                     s.status AS song_status,
                     NULL AS membership_status,
                     s.date_delivered AS date_delivered
                 FROM songs s
                 WHERE s.source_table_id IS NOT NULL
                   AND NOT EXISTS (
                       SELECT 1 FROM source_songs ss
                       WHERE ss.song_id = s.source_id AND ss.source_pk = s.source_table_id
                   )",
            )?;

            let raw_rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<String>>(3)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;

            let mut metrics_map: HashMap<SourcePk, SourceMetrics> = HashMap::new();
            for (src_id, song_status_raw, membership_raw, date_delivered) in raw_rows {
                let source_pk = SourcePk::new(src_id)?;
                let song_status = SongStatus::parse(&song_status_raw)?;
                let membership_status = membership_raw
                    .as_deref()
                    .map(MembershipStatus::parse)
                    .transpose()?;
                let entry = metrics_map.entry(source_pk).or_default();
                record_metric_bucket(
                    entry,
                    song_status,
                    membership_status,
                    date_delivered.as_deref(),
                );
            }
            Ok(metrics_map)
        })
    }

    /// Compute metrics for one source in [`AppDb::read`].
    pub fn compute_source_metrics(&self, source_pk: SourcePk) -> Result<SourceMetrics, SongError> {
        self.db.read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT s.status, ss.status AS membership_status, s.date_delivered
                 FROM songs s
                 LEFT JOIN source_songs ss
                     ON ss.song_id = s.source_id AND ss.source_pk = ?1
                 WHERE ss.source_pk = ?1 OR (s.source_table_id = ?1 AND ss.song_id IS NULL)",
            )?;
            let raw_rows = stmt
                .query_map([source_pk.get()], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, Option<String>>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;

            let mut metrics = SourceMetrics::default();
            for (song_status_raw, membership_raw, date_delivered) in raw_rows {
                let song_status = SongStatus::parse(&song_status_raw)?;
                let membership_status = membership_raw
                    .as_deref()
                    .map(MembershipStatus::parse)
                    .transpose()?;
                record_metric_bucket(
                    &mut metrics,
                    song_status,
                    membership_status,
                    date_delivered.as_deref(),
                );
            }
            Ok(metrics)
        })
    }

    /// Return paginated, filtered, sorted songs for `source_pk` with deterministic
    /// `library_track_id` / `library_playlist_id` computed via `soulsync_core::track_id`.
    pub fn get_source_songs(
        &self,
        source_pk: SourcePk,
        query: &SourceSongsQuery,
    ) -> Result<SourceSongsPageData, SongError> {
        let page = query.page.max(1);
        let per_page = query.per_page.clamp(1, 200);
        let order_col = match query.sort {
            SourceSongsSort::DateAdded => "COALESCE(ss.date_added, s.date_added)",
            SourceSongsSort::Artist => "s.artist COLLATE NOCASE",
            SourceSongsSort::Title => "s.title COLLATE NOCASE",
            SourceSongsSort::Status => "s.status",
            SourceSongsSort::DateDelivered => "s.date_delivered",
            SourceSongsSort::DateQueued => "s.date_queued",
        };
        let order_dir = match query.dir {
            SortDirection::Asc => "ASC",
            SortDirection::Desc => "DESC",
        };

        let q_trimmed = query
            .q
            .as_deref()
            .map(str::trim)
            .filter(|val| !val.is_empty());

        const BASE_FROM: &str = "
            FROM songs s
            LEFT JOIN source_songs ss
                ON ss.song_id = s.source_id AND ss.source_pk = ?1
            WHERE (ss.source_pk = ?2 OR (s.source_table_id = ?3 AND ss.song_id IS NULL))
        ";

        let roots = SettingsStore::new(Arc::clone(&self.db)).library_roots()?;

        self.db.read(|conn| {
            // 1. Source-scoped unfiltered metrics and distinct statuses.
            let metrics_sql = format!(
                "SELECT s.status, ss.status AS membership_status, s.date_delivered {BASE_FROM}"
            );
            let mut metrics_stmt = conn.prepare(&metrics_sql)?;
            let spk = source_pk.get();
            let scoped_rows = metrics_stmt
                .query_map(params![spk, spk, spk], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, Option<String>>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;

            let mut metrics = SourceMetrics::default();
            let mut statuses_set = BTreeSet::new();
            for (song_status_raw, membership_raw, date_delivered) in scoped_rows {
                let song_status = SongStatus::parse(&song_status_raw)?;
                let membership_status = membership_raw
                    .as_deref()
                    .map(MembershipStatus::parse)
                    .transpose()?;
                statuses_set.insert(song_status);
                record_metric_bucket(
                    &mut metrics,
                    song_status,
                    membership_status,
                    date_delivered.as_deref(),
                );
            }
            let mut statuses: Vec<SongStatus> = statuses_set.into_iter().collect();
            statuses.sort_by_key(|status| status.as_str());

            // 2. Filtered count and paginated rows.
            let mut where_extra = String::new();
            let mut filter_params: Vec<SqlValue> = vec![
                SqlValue::Integer(spk),
                SqlValue::Integer(spk),
                SqlValue::Integer(spk),
            ];
            let mut next_param_idx = 4usize;

            if let Some(status_filter) = query.status {
                match status_filter {
                    SourceSongStatusFilter::MissingMembership => {
                        where_extra.push_str(" AND ss.status = 'missing'");
                    }
                    SourceSongStatusFilter::Song(st) => {
                        where_extra.push_str(&format!(" AND s.status = ?{next_param_idx}"));
                        filter_params.push(SqlValue::Text(st.as_str().to_string()));
                        next_param_idx += 1;
                    }
                }
            }
            if let Some(q) = q_trimmed {
                let like_val = escape_like_pattern(q);
                let p1 = next_param_idx;
                let p2 = next_param_idx + 1;
                where_extra.push_str(&format!(
                    " AND (s.artist LIKE ?{p1} ESCAPE '\\' OR s.title LIKE ?{p2} ESCAPE '\\')"
                ));
                filter_params.push(SqlValue::Text(like_val.clone()));
                filter_params.push(SqlValue::Text(like_val));
                next_param_idx += 2;
            }

            let count_sql = format!("SELECT COUNT(*) {BASE_FROM} {where_extra}");
            let total_i64: i64 = conn.query_row(
                &count_sql,
                rusqlite::params_from_iter(filter_params.iter()),
                |row| row.get(0),
            )?;
            let total = i64_to_u64(total_i64, "songs.count")?;
            let total_pages_u64 = total.div_ceil(u64::from(per_page)).max(1);
            let total_pages = u32::try_from(total_pages_u64).unwrap_or(u32::MAX);

            let offset = i64::from(page - 1) * i64::from(per_page);
            let limit_idx = next_param_idx;
            let offset_idx = next_param_idx + 1;
            let mut page_params = filter_params;
            page_params.push(SqlValue::Integer(i64::from(per_page)));
            page_params.push(SqlValue::Integer(offset));

            let page_sql = format!(
                "SELECT
                     s.rowid AS rowid,
                     s.source_id AS song_id,
                     s.artist,
                     s.title,
                     s.status,
                     ss.status AS membership_status,
                     s.source_type,
                     s.search_mode,
                     s.selected_format,
                     s.selected_bitrate,
                     COALESCE(ss.delivered_path, s.delivered_path) AS delivered_path,
                     COALESCE(ss.date_added, s.date_added) AS date_added,
                     s.date_queued,
                     s.date_downloaded,
                     s.date_delivered,
                     (SELECT lf.abs_path FROM files lf
                      WHERE lf.file_id = ss.delivered_file_id AND lf.vanished_at IS NULL)
                         AS live_abs_path,
                     s.search_attempts,
                     s.failed_peers_json
                 {BASE_FROM}
                 {where_extra}
                 ORDER BY {order_col} {order_dir}, s.rowid DESC
                 LIMIT ?{limit_idx} OFFSET ?{offset_idx}"
            );
            let mut page_stmt = conn.prepare(&page_sql)?;
            let mut raw_rows = page_stmt
                .query_map(
                    rusqlite::params_from_iter(page_params.iter()),
                    RawSourceSongRow::from_row,
                )?
                .collect::<Result<Vec<_>, _>>()?;

            // 3. Live folders of delivered albums, from their delivered album files.
            let mut album_files_stmt = conn.prepare(
                "SELECT lf.abs_path, daf.rel_in_album
                 FROM delivered_album_files daf
                 JOIN files lf ON lf.file_id = daf.file_id AND lf.vanished_at IS NULL
                 WHERE daf.song_id = ?1 AND daf.source_pk = ?2
                 ORDER BY daf.rel_in_album ASC",
            )?;
            for raw in raw_rows.iter_mut().filter(|raw| {
                raw.search_mode == SearchMode::Album.as_str()
                    && raw.membership_status.as_deref()
                        == Some(MembershipStatus::Delivered.as_str())
            }) {
                let live_files = album_files_stmt
                    .query_map(params![raw.song_id, spk], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })?
                    .collect::<Result<Vec<_>, _>>()?;
                raw.live_album_folder = live_album_folder(&live_files);
            }
            let mut active_source_stmt = conn.prepare(&format!(
                "SELECT {ACTIVE_SOURCE_EXISTS_SQL} FROM songs WHERE source_id = ?1"
            ))?;
            let mut failed_files_stmt = conn.prepare(&format!(
                "SELECT {ALBUM_FILE_SELECT_COLUMNS}
                 FROM album_files
                 WHERE source_id = ?1 AND status = 'failed'"
            ))?;
            for raw in raw_rows
                .iter_mut()
                .filter(|raw| raw.search_mode == SearchMode::Album.as_str())
            {
                raw.has_active_source =
                    active_source_stmt.query_row([&raw.song_id], |row| row.get(0))?;
                if !raw.has_active_source || raw.status != SongStatus::Downloading.as_str() {
                    continue;
                }
                raw.failed_album_files = failed_files_stmt
                    .query_map([&raw.song_id], RawAlbumFileRow::from_row)?
                    .collect::<Result<Vec<_>, _>>()?
                    .into_iter()
                    .map(RawAlbumFileRow::into_record)
                    .collect::<Result<_, _>>()?;
            }
            let songs = raw_rows
                .into_iter()
                .map(|raw| raw.into_row(&roots))
                .collect::<Result<Vec<_>, _>>()?;

            Ok(SourceSongsPageData {
                songs,
                metrics,
                statuses,
                page,
                per_page,
                total,
                total_pages,
            })
        })
    }

    /// Store cached Discogs `tracklist_json` without changing song status.
    pub fn set_tracklist_json(
        &self,
        song_id: &SongId,
        tracklist_json: &str,
    ) -> Result<(), SongError> {
        self.db.transaction(|tx| {
            let changed = tx.execute(
                "UPDATE songs SET tracklist_json = ?1 WHERE source_id = ?2",
                params![tracklist_json, song_id.as_str()],
            )?;
            if changed == 0 {
                return Err(SongError::NotFound(song_id.clone()));
            }
            Ok(())
        })
    }

    /// Update `songs.last_upgrade_check` without changing song status.
    pub fn mark_upgrade_checked(
        &self,
        song_id: &SongId,
        checked_at: Option<&str>,
    ) -> Result<(), SongError> {
        let ts = checked_at.map(str::to_owned).unwrap_or_else(utc_now);
        self.db.transaction(|tx| {
            let changed = tx.execute(
                "UPDATE songs SET last_upgrade_check = ?1 WHERE source_id = ?2",
                params![ts.as_str(), song_id.as_str()],
            )?;
            if changed == 0 {
                return Err(SongError::NotFound(song_id.clone()));
            }
            Ok(())
        })
    }

    /// Append `username` to `songs.failed_peers_json` (deduplicated) without changing song status.
    pub fn add_failed_peer(
        &self,
        song_id: &SongId,
        username: &PeerUsername,
    ) -> Result<(), SongError> {
        self.db.transaction(|tx| {
            let raw: Option<Option<String>> = tx
                .query_row(
                    "SELECT failed_peers_json FROM songs WHERE source_id = ?1",
                    [song_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(existing_json) = raw else {
                return Err(SongError::NotFound(song_id.clone()));
            };

            let mut peers: Vec<String> = match existing_json {
                Some(json_str) if !json_str.trim().is_empty() => serde_json::from_str(&json_str)
                    .map_err(|err| SongError::CorruptData {
                        column: "songs.failed_peers_json",
                        detail: err.to_string(),
                    })?,
                _ => Vec::new(),
            };

            if !peers.iter().any(|peer| peer == username.as_str()) {
                peers.push(username.as_str().to_string());
                let encoded =
                    serde_json::to_string(&peers).map_err(|err| SongError::CorruptData {
                        column: "songs.failed_peers_json",
                        detail: err.to_string(),
                    })?;
                tx.execute(
                    "UPDATE songs SET failed_peers_json = ?1 WHERE source_id = ?2",
                    params![encoded, song_id.as_str()],
                )?;
            }
            Ok(())
        })
    }

    /// Return all previously failed peer usernames recorded on `song_id`.
    pub fn get_failed_peers(&self, song_id: &SongId) -> Result<HashSet<PeerUsername>, SongError> {
        self.db.read(|conn| {
            let raw: Option<Option<String>> = conn
                .query_row(
                    "SELECT failed_peers_json FROM songs WHERE source_id = ?1",
                    [song_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            parse_failed_peers(raw.flatten().as_deref())
        })
    }

    /// Update `songs.local_path` without changing song status.
    pub fn set_local_path(
        &self,
        song_id: &SongId,
        local_path: Option<&str>,
    ) -> Result<(), SongError> {
        self.db.transaction(|tx| {
            let changed = tx.execute(
                "UPDATE songs SET local_path = ?1 WHERE source_id = ?2",
                params![local_path, song_id.as_str()],
            )?;
            if changed == 0 {
                return Err(SongError::NotFound(song_id.clone()));
            }
            Ok(())
        })
    }

    /// Test support: write `raw` as the song's queue time (`date_queued`) without changing its
    /// status. `raw` need not parse, so a test can reach the poll's handling of a queue time no
    /// transition writes. Only builds with the `test-support` feature, which release builds
    /// never enable, compile it.
    #[cfg(feature = "test-support")]
    pub fn write_raw_queue_time(&self, song_id: &SongId, raw: &str) -> Result<(), SongError> {
        self.db.transaction(|tx| {
            let changed = tx.execute(
                "UPDATE songs SET date_queued = ?1 WHERE source_id = ?2",
                params![raw, song_id.as_str()],
            )?;
            if changed == 0 {
                return Err(SongError::NotFound(song_id.clone()));
            }
            Ok(())
        })
    }

    /// Record stall byte progress and active-time counter without changing song status.
    pub fn record_stall_progress(
        &self,
        song_id: &SongId,
        update: &StallProgressUpdate,
    ) -> Result<(), SongError> {
        if update.stall_active_secs < 0 {
            return Err(SongError::InvalidInput(format!(
                "stall_active_secs must be non-negative, got {}",
                update.stall_active_secs
            )));
        }
        let bytes_i64 = update
            .stall_check_bytes
            .map(|val| u64_to_i64(val, "songs.stall_check_bytes"))
            .transpose()?;

        self.db.transaction(|tx| {
            let changed = tx.execute(
                "UPDATE songs
                 SET stall_check_bytes = ?1,
                     stall_check_time = ?2,
                     stall_active_secs = ?3
                 WHERE source_id = ?4",
                params![
                    bytes_i64,
                    update.stall_check_time.as_deref(),
                    update.stall_active_secs,
                    song_id.as_str(),
                ],
            )?;
            if changed == 0 {
                return Err(SongError::NotFound(song_id.clone()));
            }
            Ok(())
        })
    }

    /// List all `album_files` rows for `song_id`, ordered by `id ASC`.
    pub fn get_album_files(&self, song_id: &SongId) -> Result<Vec<AlbumFileRecord>, SongError> {
        self.db.read(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {ALBUM_FILE_SELECT_COLUMNS}
                 FROM album_files
                 WHERE source_id = ?1
                 ORDER BY id ASC"
            ))?;
            let raw_rows = stmt
                .query_map([song_id.as_str()], RawAlbumFileRow::from_row)?
                .collect::<Result<Vec<_>, _>>()?;
            raw_rows
                .into_iter()
                .map(RawAlbumFileRow::into_record)
                .collect()
        })
    }

    /// Return `true` iff `song_id` has at least one `album_files` row and all are `Downloaded`.
    pub fn all_album_files_complete(&self, song_id: &SongId) -> Result<bool, SongError> {
        self.db.read(|conn| {
            let (total, done): (i64, i64) = conn.query_row(
                "SELECT COUNT(*),
                        COALESCE(SUM(CASE WHEN status = 'downloaded' THEN 1 ELSE 0 END), 0)
                 FROM album_files
                 WHERE source_id = ?1",
                [song_id.as_str()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            Ok(total > 0 && total == done)
        })
    }

    /// Return `true` when any `album_files` row for `song_id` has status `Failed`.
    pub fn any_album_files_failed(&self, song_id: &SongId) -> Result<bool, SongError> {
        self.db.read(|conn| {
            let any: bool = conn.query_row(
                "SELECT EXISTS (
                     SELECT 1 FROM album_files
                     WHERE source_id = ?1 AND status = 'failed'
                 )",
                [song_id.as_str()],
                |row| row.get(0),
            )?;
            Ok(any)
        })
    }

    /// Read all Phase 5 `delivered_album_files` rows for `(song_id, source_pk)`.
    pub fn get_delivered_album_files(
        &self,
        song_id: &SongId,
        source_pk: SourcePk,
    ) -> Result<Vec<DeliveredAlbumFileRecord>, SongError> {
        self.db.read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT song_id, source_pk, file_id, rel_in_album, delivered_size
                 FROM delivered_album_files
                 WHERE song_id = ?1 AND source_pk = ?2
                 ORDER BY rel_in_album ASC",
            )?;
            let raw_rows = stmt
                .query_map(
                    params![song_id.as_str(), source_pk.get()],
                    RawDeliveredAlbumFileRow::from_row,
                )?
                .collect::<Result<Vec<_>, _>>()?;
            raw_rows
                .into_iter()
                .map(RawDeliveredAlbumFileRow::into_record)
                .collect()
        })
    }

    /// Replace all `delivered_album_files` rows for `(song_id, source_pk)` in one transaction.
    ///
    /// Test-only seed helper: production delivery records come from the delivery commits on
    /// [`super::SongLifecycle`], which register each file in the same transaction.
    #[cfg(test)]
    pub(super) fn replace_delivered_album_files(
        &self,
        song_id: &SongId,
        source_pk: SourcePk,
        files: &[DeliveredAlbumFileRecord],
    ) -> Result<(), SongError> {
        for entry in files {
            if entry.song_id != *song_id || entry.source_pk != source_pk {
                return Err(SongError::InvalidInput(format!(
                    "delivered_album_files entry ({}, {}) does not match target ({song_id}, {source_pk})",
                    entry.song_id, entry.source_pk
                )));
            }
            if entry.rel_in_album.trim().is_empty() {
                return Err(SongError::InvalidInput(
                    "delivered_album_files rel_in_album must not be empty".to_string(),
                ));
            }
        }

        self.db.transaction(|tx| {
            let membership_exists: bool = tx.query_row(
                "SELECT EXISTS (
                     SELECT 1 FROM source_songs
                     WHERE song_id = ?1 AND source_pk = ?2
                 )",
                params![song_id.as_str(), source_pk.get()],
                |row| row.get(0),
            )?;
            if !membership_exists {
                return Err(SongError::MembershipNotFound {
                    song_id: song_id.clone(),
                    source_pk,
                });
            }

            tx.execute(
                "DELETE FROM delivered_album_files WHERE song_id = ?1 AND source_pk = ?2",
                params![song_id.as_str(), source_pk.get()],
            )?;

            let mut stmt = tx.prepare(
                "INSERT INTO delivered_album_files
                     (song_id, source_pk, file_id, rel_in_album, delivered_size)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for entry in files {
                let size_i64 = entry
                    .delivered_size
                    .map(|val| u64_to_i64(val, "delivered_album_files.delivered_size"))
                    .transpose()?;
                stmt.execute(params![
                    song_id.as_str(),
                    source_pk.get(),
                    entry.file_id.get(),
                    entry.rel_in_album.as_str(),
                    size_i64,
                ])?;
            }
            Ok(())
        })
    }

    // -----------------------------------------------------------------------
    // Phase 5 read queries for Transfers, Delivery, Pipeline, and DownloadsService
    // -----------------------------------------------------------------------

    /// Track-mode MP3s past `cooldown_days` since their last upgrade check, belonging to an
    /// active source (`automator/state.py` `get_upgradeable_mp3s`). A `delivered` song counts
    /// only while one of its memberships in an active source has status `delivered`
    /// (ADR-0005: upgrades act only on delivered memberships).
    pub fn get_upgradeable_mp3s(&self, cooldown_days: u32) -> Result<Vec<SongRecord>, SongError> {
        let cutoff = cutoff_iso(cooldown_days);
        let clause = format!(
            "WHERE LOWER(COALESCE(selected_format, '')) = 'mp3'
               AND search_mode = 'track'
               AND {ACTIVE_SOURCE_EXISTS_SQL}
               AND (last_upgrade_check IS NULL OR last_upgrade_check <= ?1)
               AND (
                   status = 'downloaded'
                   OR (
                       status = 'delivered'
                       AND EXISTS (
                           SELECT 1 FROM source_songs dss
                           JOIN sources dsrc ON dss.source_pk = dsrc.id
                           WHERE dss.song_id = songs.source_id
                             AND dss.status = 'delivered'
                             AND dsrc.enabled = 1
                             AND dsrc.deleted_at IS NULL
                       )
                   )
               )
             ORDER BY date_added ASC, rowid ASC"
        );
        self.db
            .read(|conn| songs_matching(conn, &clause, &[&cutoff]))
    }

    /// Album-mode songs in `downloading` (`automator/state.py` `get_downloading_albums`).
    pub fn get_downloading_albums(&self) -> Result<Vec<SongRecord>, SongError> {
        self.db.read(|conn| {
            songs_matching(
                conn,
                "WHERE search_mode = 'album' AND status = 'downloading'
                 ORDER BY date_added ASC, rowid ASC",
                &[],
            )
        })
    }

    /// Track-mode songs ready for first delivery, upgrade delivery, or fan-out
    /// (`automator/state.py` `get_songs_for_delivery`), each with its active memberships and its
    /// `delivered` memberships.
    pub fn get_songs_for_delivery(&self) -> Result<Vec<DeliveryCandidate>, SongError> {
        self.db.read(|conn| {
            let songs = songs_matching(
                conn,
                "WHERE search_mode = 'track'
                   AND (
                       (status IN ('downloaded', 'upgraded') AND local_path IS NOT NULL)
                       OR (
                           status = 'delivered'
                           AND EXISTS (
                               SELECT 1 FROM source_songs pss
                               JOIN sources psrc ON pss.source_pk = psrc.id
                               WHERE pss.song_id = songs.source_id
                                 AND pss.status = 'pending'
                                 AND psrc.enabled = 1
                                 AND psrc.deleted_at IS NULL
                           )
                       )
                   )
                 ORDER BY date_added ASC, rowid ASC",
                &[],
            )?;
            delivery_candidates(conn, songs)
        })
    }

    /// Album-mode songs ready for delivery or fan-out (`automator/state.py`
    /// `get_albums_for_delivery`), each with its active and `delivered` memberships.
    pub fn get_albums_for_delivery(&self) -> Result<Vec<DeliveryCandidate>, SongError> {
        self.db.read(|conn| {
            let songs = songs_matching(
                conn,
                "WHERE search_mode = 'album'
                   AND (
                       (status = 'downloaded' AND local_path IS NOT NULL)
                       OR (
                           status = 'delivered'
                           AND EXISTS (
                               SELECT 1 FROM source_songs pss
                               JOIN sources psrc ON pss.source_pk = psrc.id
                               WHERE pss.song_id = songs.source_id
                                 AND pss.status = 'pending'
                                 AND psrc.enabled = 1
                                 AND psrc.deleted_at IS NULL
                           )
                       )
                   )
                 ORDER BY date_added ASC, rowid ASC",
                &[],
            )?;
            delivery_candidates(conn, songs)
        })
    }

    /// Songs with a transfer SoulSync is waiting on: `queued`, `downloading`, `upgrade_queued`.
    pub fn get_active_download_songs(&self) -> Result<Vec<SongRecord>, SongError> {
        self.db.read(|conn| {
            songs_matching(
                conn,
                "WHERE status IN ('queued', 'downloading', 'upgrade_queued')
                 ORDER BY date_added ASC, rowid ASC",
                &[],
            )
        })
    }

    /// Songs the Downloads page lists under Needs Attention. The caller drops songs whose
    /// `selected_filename` is in slskd's active transfer list. Songs belonging only to
    /// soft-deleted sources are excluded; songs on disabled sources stay listed per ADR-0005.
    pub fn get_attention_songs(&self) -> Result<Vec<SongRecord>, SongError> {
        let sql = format!(
            "WHERE (status IN ('queued', 'stalled', 'stalled_waiting')
                    OR (status = 'downloaded' AND local_path IS NULL AND date_delivered IS NULL))
               AND {UNDELETED_SOURCE_EXISTS_SQL}
             ORDER BY date_queued DESC"
        );
        self.db.read(|conn| songs_matching(conn, &sql, &[]))
    }

    /// Number of songs in `queued`, `downloading`, or `upgrade_queued`.
    pub fn count_active_queue(&self) -> Result<u64, SongError> {
        self.db.read(|conn| {
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM songs
                 WHERE status IN ('queued', 'downloading', 'upgrade_queued')",
                [],
                |row| row.get(0),
            )?;
            i64_to_u64(count, "songs.count")
        })
    }

    /// Remote file names and staging paths that songs in a kept status record. The poller keeps
    /// the slskd rows of these remote files listed.
    pub fn get_active_local_paths(&self) -> Result<StagingReferences, SongError> {
        let remote_sql = format!(
            "SELECT selected_filename FROM songs
             WHERE selected_filename IS NOT NULL AND status IN {STAGING_KEEP_STATUSES_SQL}
             UNION ALL
             SELECT filename FROM album_files"
        );
        let local_sql = format!(
            "SELECT local_path FROM songs
             WHERE local_path IS NOT NULL AND status IN {STAGING_KEEP_STATUSES_SQL}
             UNION ALL
             SELECT local_path FROM album_files WHERE local_path IS NOT NULL"
        );
        self.db.read(|conn| {
            let collect = |sql: &str| -> Result<Vec<String>, SongError> {
                let mut stmt = conn.prepare(sql)?;
                let rows = stmt
                    .query_map([], |row| row.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(rows)
            };
            Ok(StagingReferences {
                remote_filenames: collect(&remote_sql)?,
                local_paths: collect(&local_sql)?,
            })
        })
    }

    /// The remote file names that songs other than `song_id` keep in staging: the
    /// `selected_filename` of songs in a kept status and every `album_files.filename`.
    pub(crate) fn remote_filenames_kept_by_other_songs(
        &self,
        song_id: &SongId,
    ) -> Result<HashSet<String>, SongError> {
        let sql = format!(
            "SELECT selected_filename FROM songs
             WHERE selected_filename IS NOT NULL AND status IN {STAGING_KEEP_STATUSES_SQL}
               AND source_id <> ?1
             UNION ALL
             SELECT filename FROM album_files WHERE source_id <> ?1"
        );
        self.db.read(|conn| {
            let mut stmt = conn.prepare(&sql)?;
            let names = stmt
                .query_map([song_id.as_str()], |row| row.get::<_, String>(0))?
                .collect::<Result<HashSet<_>, _>>()?;
            Ok(names)
        })
    }

    /// `true` when a song other than `song_id` in a kept status records `local_path` as its
    /// staged file, or an `album_files` row of another album in a kept status does: two songs
    /// that shared one transfer through a skipped enqueue share its staged file.
    pub(crate) fn staged_file_kept_by_other_songs(
        &self,
        song_id: &SongId,
        local_path: &str,
    ) -> Result<bool, SongError> {
        let sql = format!(
            "SELECT EXISTS (
                 SELECT 1 FROM songs
                 WHERE local_path = ?2 AND source_id <> ?1
                   AND status IN {STAGING_KEEP_STATUSES_SQL}
                 UNION ALL
                 SELECT 1 FROM album_files af
                 JOIN songs s ON s.source_id = af.source_id
                 WHERE af.local_path = ?2 AND af.source_id <> ?1
                   AND s.status IN {STAGING_KEEP_STATUSES_SQL}
             )"
        );
        self.db.read(|conn| {
            let kept: bool =
                conn.query_row(&sql, params![song_id.as_str(), local_path], |row| {
                    row.get(0)
                })?;
            Ok(kept)
        })
    }

    /// Every staged file the engine bound to a transfer (`staged_bindings`), with its release
    /// when no song or album holds it any more, by staged path.
    pub(crate) fn staged_bindings(&self) -> Result<Vec<StagedBindingRecord>, SongError> {
        let sql = format!("{} ORDER BY local_path", binding_record_select());
        self.db.read(|conn| {
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt
                .query_map([], binding_record_columns)?
                .collect::<Result<Vec<_>, _>>()?;
            rows.into_iter().map(binding_record).collect()
        })
    }

    /// The binding of the staged file at `local_path`, with its release when no song or album
    /// holds it any more. `None` when no binding names the path.
    pub(crate) fn staged_binding_record(
        &self,
        local_path: &str,
    ) -> Result<Option<StagedBindingRecord>, SongError> {
        let sql = format!("{} WHERE local_path = ?1", binding_record_select());
        self.db.read(|conn| {
            let row = conn
                .query_row(&sql, [local_path], binding_record_columns)
                .optional()?;
            row.map(binding_record).transpose()
        })
    }

    /// The bindings no song or album holds that were released at or before `released_before`,
    /// oldest release first.
    pub(crate) fn released_staged_bindings(
        &self,
        released_before: DateTime<Utc>,
    ) -> Result<Vec<StagedBindingRecord>, SongError> {
        let cutoff = released_before.to_rfc3339_opts(SecondsFormat::Secs, true);
        let sql = format!(
            "{} WHERE released_at IS NOT NULL AND released_at <= ?1 AND NOT {}
             ORDER BY released_at, local_path",
            binding_record_select(),
            binding_held_sql()
        );
        self.db.read(|conn| {
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt
                .query_map([cutoff.as_str()], binding_record_columns)?
                .collect::<Result<Vec<_>, _>>()?;
            rows.into_iter().map(binding_record).collect()
        })
    }

    /// Every membership with status `delivered`, grouped by source, with its delivery records
    /// and their live paths (for the startup source folder reconcile).
    pub fn get_delivered_memberships_by_source(
        &self,
    ) -> Result<BTreeMap<SourcePk, Vec<DeliveredMembership>>, SongError> {
        self.db.read(|conn| {
            let mut grouped: BTreeMap<SourcePk, Vec<DeliveredMembership>> = BTreeMap::new();
            for membership in delivered_memberships(conn, None)? {
                grouped
                    .entry(membership.source_pk)
                    .or_default()
                    .push(membership);
            }
            Ok(grouped)
        })
    }

    /// `true` when any delivery record (a membership's track record or a
    /// `delivered_album_files` row, of any song) points at `file_id` with recorded size
    /// `incoming_size` (ADR-0005 adoption rule 2).
    pub fn has_delivery_record_with_size(
        &self,
        file_id: LibraryFileId,
        incoming_size: u64,
    ) -> Result<bool, SongError> {
        let size = u64_to_i64(incoming_size, "incoming_size")?;
        self.db.read(|conn| {
            let found: bool = conn.query_row(
                "SELECT EXISTS (
                     SELECT 1 FROM source_songs
                     WHERE delivered_file_id = ?1 AND delivered_size = ?2
                 ) OR EXISTS (
                     SELECT 1 FROM delivered_album_files
                     WHERE file_id = ?1 AND delivered_size = ?2
                 )",
                params![file_id.get(), size],
                |row| row.get(0),
            )?;
            Ok(found)
        })
    }

    /// Every delivery record that points at `file_id`: memberships of any song and status whose
    /// `delivered_file_id` is `file_id`, then `delivered_album_files` rows.
    pub fn delivery_records_for_file(
        &self,
        file_id: LibraryFileId,
    ) -> Result<Vec<DeliveryRecordRef>, SongError> {
        self.db.read(|conn| {
            let mut out = Vec::new();
            let mut track_stmt = conn.prepare(
                "SELECT song_id, source_pk, status FROM source_songs
                 WHERE delivered_file_id = ?1
                 ORDER BY song_id ASC, source_pk ASC",
            )?;
            let track_rows = track_stmt
                .query_map([file_id.get()], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            for (song_id, source_pk, status) in track_rows {
                out.push(DeliveryRecordRef::Track {
                    song_id: SongId::new(song_id)?,
                    source_pk: SourcePk::new(source_pk)?,
                    status: MembershipStatus::parse(&status)?,
                });
            }
            let mut album_stmt = conn.prepare(
                "SELECT song_id, source_pk, rel_in_album FROM delivered_album_files
                 WHERE file_id = ?1
                 ORDER BY song_id ASC, source_pk ASC, rel_in_album ASC",
            )?;
            let album_rows = album_stmt
                .query_map([file_id.get()], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            for (song_id, source_pk, rel_in_album) in album_rows {
                out.push(DeliveryRecordRef::AlbumFile {
                    song_id: SongId::new(song_id)?,
                    source_pk: SourcePk::new(source_pk)?,
                    rel_in_album,
                });
            }
            Ok(out)
        })
    }

    /// The newest `pipeline_runs` row still `running`, if any.
    pub fn get_running_pipeline_run(&self) -> Result<Option<PipelineRunRecord>, SongError> {
        let sql = format!(
            "SELECT {PIPELINE_RUN_SELECT_COLUMNS} FROM pipeline_runs
             WHERE status = 'running'
             ORDER BY id DESC
             LIMIT 1"
        );
        self.db.read(|conn| {
            let raw = conn
                .query_row(&sql, [], RawPipelineRunRow::from_row)
                .optional()?;
            raw.map(RawPipelineRunRow::into_record).transpose()
        })
    }

    /// The `limit` most recent `pipeline_runs` rows, newest first.
    pub fn recent_pipeline_runs(&self, limit: u32) -> Result<Vec<PipelineRunRecord>, SongError> {
        let sql = format!(
            "SELECT {PIPELINE_RUN_SELECT_COLUMNS} FROM pipeline_runs
             ORDER BY id DESC
             LIMIT ?1"
        );
        self.db.read(|conn| {
            let mut stmt = conn.prepare(&sql)?;
            let raw_rows = stmt
                .query_map([i64::from(limit)], RawPipelineRunRow::from_row)?
                .collect::<Result<Vec<_>, _>>()?;
            raw_rows
                .into_iter()
                .map(RawPipelineRunRow::into_record)
                .collect()
        })
    }

    /// `started_at` of the newest run whose status is not `interrupted`.
    pub(crate) fn last_run_started_not_interrupted(&self) -> Result<Option<String>, SongError> {
        self.db.read(|conn| {
            let started = conn
                .query_row(
                    "SELECT started_at FROM pipeline_runs
                     WHERE status != 'interrupted'
                     ORDER BY id DESC
                     LIMIT 1",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .optional()?;
            Ok(started)
        })
    }

    // -----------------------------------------------------------------------
    // Module-private (`pub(super)`) status mutations, callable only by SongLifecycle
    // -----------------------------------------------------------------------

    pub(super) fn transition_begin_search(
        &self,
        song_id: &SongId,
    ) -> Result<PreSearchSnapshot, SongError> {
        let now = utc_now();
        self.db.transaction(|tx| {
            let row: Option<(String, i64, Option<String>)> = tx
                .query_row(
                    "SELECT status, search_attempts, last_search_date
                     FROM songs WHERE source_id = ?1",
                    [song_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?;
            let Some((status_raw, prev_attempts, prev_last_search)) = row else {
                return Err(SongError::NotFound(song_id.clone()));
            };
            let current = SongStatus::parse(&status_raw)?;
            check_song_transition(
                song_id,
                current,
                SongStatus::Searching,
                Some(&[SongStatus::New]),
            )?;

            tx.execute(
                "UPDATE songs
                 SET status = 'searching',
                     last_search_date = ?1,
                     search_attempts = COALESCE(search_attempts, 0) + 1
                 WHERE source_id = ?2",
                params![now.as_str(), song_id.as_str()],
            )?;
            Ok(PreSearchSnapshot {
                search_attempts: prev_attempts,
                last_search_date: prev_last_search,
            })
        })
    }

    pub(super) fn transition_restore_after_outage(
        &self,
        song_id: &SongId,
        snapshot: &PreSearchSnapshot,
    ) -> Result<(), SongError> {
        self.db.transaction(|tx| {
            let current = read_song_status_tx(tx, song_id)?;
            check_song_transition(
                song_id,
                current,
                SongStatus::New,
                Some(&[SongStatus::Searching]),
            )?;
            tx.execute(
                "UPDATE songs
                 SET status = 'new',
                     search_attempts = ?1,
                     last_search_date = ?2
                 WHERE source_id = ?3",
                params![
                    snapshot.search_attempts,
                    snapshot.last_search_date.as_deref(),
                    song_id.as_str(),
                ],
            )?;
            Ok(())
        })
    }

    pub(super) fn transition_simple_status(
        &self,
        song_id: &SongId,
        next: SongStatus,
        allowed_from: Option<&[SongStatus]>,
    ) -> Result<(), SongError> {
        self.db.transaction(|tx| {
            let current = read_song_status_tx(tx, song_id)?;
            check_song_transition(song_id, current, next, allowed_from)?;
            tx.execute(
                "UPDATE songs SET status = ?1 WHERE source_id = ?2",
                params![next.as_str(), song_id.as_str()],
            )?;
            Ok(())
        })
    }

    pub(super) fn transition_queue_from_search(
        &self,
        song_id: &SongId,
        selection: &QueueTrackSelection,
        queued_at: &str,
    ) -> Result<(), SongError> {
        let now = queued_at.to_string();
        let format = normalize_extension(selection.format.as_deref(), selection.filename.as_str());
        let selected_size = u64_to_i64(selection.size.get(), "songs.selected_size")?;
        self.db.transaction(|tx| {
            let current = read_song_status_tx(tx, song_id)?;
            check_song_transition(
                song_id,
                current,
                SongStatus::Queued,
                Some(&[SongStatus::Searching]),
            )?;
            tx.execute(
                "UPDATE songs
                 SET status = 'queued',
                     slsk_username = ?1,
                     selected_filename = ?2,
                     selected_format = ?3,
                     selected_bitrate = ?4,
                     date_queued = ?5,
                     selected_size = ?7,
                     stall_check_bytes = NULL,
                     stall_check_time = NULL,
                     stall_active_secs = 0
                 WHERE source_id = ?6",
                params![
                    selection.username.as_str(),
                    selection.filename.as_str(),
                    format.as_deref(),
                    selection.bitrate.map(i64::from),
                    now.as_str(),
                    song_id.as_str(),
                    selected_size,
                ],
            )?;
            Ok(())
        })
    }

    pub(super) fn transition_downloading_album_from_search(
        &self,
        song_id: &SongId,
        username: &PeerUsername,
        files: &[NewAlbumFile],
        queued_at: &str,
    ) -> Result<usize, SongError> {
        if files.is_empty() {
            return Err(SongError::InvalidInput(
                "album download requires at least one file".to_string(),
            ));
        }
        let now = queued_at.to_string();
        self.db.transaction(|tx| {
            let current = read_song_status_tx(tx, song_id)?;
            check_song_transition(
                song_id,
                current,
                SongStatus::Downloading,
                Some(&[SongStatus::Searching]),
            )?;
            let inserted = insert_album_files_tx(tx, song_id, username, files, &now)?;
            tx.execute(
                "UPDATE songs
                 SET status = 'downloading',
                     slsk_username = ?1,
                     date_queued = ?2,
                     stall_check_bytes = NULL,
                     stall_check_time = NULL,
                     stall_active_secs = 0
                 WHERE source_id = ?3",
                params![username.as_str(), now.as_str(), song_id.as_str()],
            )?;
            Ok(inserted)
        })
    }

    pub(super) fn transition_manual_enqueue_file(
        &self,
        song_id: &SongId,
        input: &ManualEnqueueFile,
        queued_at: &str,
    ) -> Result<(), SongError> {
        let now = queued_at.to_string();
        let ext = normalize_extension(input.format.as_deref(), input.filename.as_str());
        let size_i64 = u64_to_i64(input.size.get(), "album_files.size")?;

        self.db.transaction(|tx| {
            let (current, search_mode) = read_song_status_and_mode_tx(tx, song_id)?;
            check_song_transition(song_id, current, SongStatus::Queued, None)?;

            // Preserves `search_mode` and existing delivery records (`songs.delivered_path` and
            // `source_songs` delivery columns).
            tx.execute(
                "UPDATE songs
                 SET status = 'queued',
                     selected_filename = ?1,
                     slsk_username = ?2,
                     selected_format = ?3,
                     selected_bitrate = NULL,
                     selected_size = ?6,
                     date_queued = ?4,
                     date_delivered = NULL,
                     local_path = NULL,
                     stall_check_bytes = NULL,
                     stall_check_time = NULL,
                     stall_active_secs = 0
                 WHERE source_id = ?5",
                params![
                    input.filename.as_str(),
                    input.username.as_str(),
                    ext.as_deref(),
                    now.as_str(),
                    song_id.as_str(),
                    size_i64,
                ],
            )?;

            if search_mode == SearchMode::Album {
                tx.execute(
                    "INSERT INTO album_files
                         (source_id, slsk_username, filename, size, extension, status, date_queued)
                     VALUES (?1, ?2, ?3, ?4, ?5, 'queued', ?6)",
                    params![
                        song_id.as_str(),
                        input.username.as_str(),
                        input.filename.as_str(),
                        size_i64,
                        ext.as_deref().unwrap_or(""),
                        now.as_str(),
                    ],
                )?;
            }
            Ok(())
        })
    }

    pub(super) fn transition_manual_enqueue_folder(
        &self,
        song_id: &SongId,
        input: &ManualEnqueueFolder,
        queued_at: &str,
    ) -> Result<usize, SongError> {
        let Some(first_file) = input.files.first() else {
            return Err(SongError::InvalidInput(
                "manual folder enqueue requires at least one file".to_string(),
            ));
        };
        let now = queued_at.to_string();
        let first_size = u64_to_i64(first_file.size.get(), "songs.selected_size")?;

        self.db.transaction(|tx| {
            let current = read_song_status_tx(tx, song_id)?;
            check_song_transition(song_id, current, SongStatus::Downloading, None)?;

            tx.execute(
                "DELETE FROM album_files WHERE source_id = ?1",
                [song_id.as_str()],
            )?;
            tx.execute(
                "UPDATE songs
                 SET status = 'downloading',
                     search_mode = 'album',
                     selected_filename = ?1,
                     slsk_username = ?2,
                     selected_format = NULL,
                     selected_bitrate = NULL,
                     selected_size = ?5,
                     date_queued = ?3,
                     date_delivered = NULL,
                     local_path = NULL,
                     stall_check_bytes = NULL,
                     stall_check_time = NULL,
                     stall_active_secs = 0
                 WHERE source_id = ?4",
                params![
                    first_file.filename.as_str(),
                    input.username.as_str(),
                    now.as_str(),
                    song_id.as_str(),
                    first_size,
                ],
            )?;
            insert_album_files_tx(tx, song_id, &input.username, &input.files, &now)
        })
    }

    pub(super) fn transition_download_complete(
        &self,
        song_id: &SongId,
        next: SongStatus,
        local_path: Option<&str>,
        binding: Option<StagedBindingWrite<'_>>,
        now: &str,
    ) -> Result<(), SongError> {
        let local_path = binding
            .map(|b| b.binding.local_path.as_str())
            .or(local_path);
        let allowed_from: &[SongStatus] = match next {
            SongStatus::Downloaded => &[SongStatus::Queued, SongStatus::Downloading],
            SongStatus::Upgraded => &[SongStatus::UpgradeQueued],
            other => {
                return Err(SongError::InvalidInput(format!(
                    "download completion target must be downloaded or upgraded, got {other}"
                )));
            }
        };
        let now = now.to_string();
        self.db.transaction(|tx| {
            let current = read_song_status_tx(tx, song_id)?;
            check_song_transition(song_id, current, next, Some(allowed_from))?;
            if let Some(binding) = binding {
                bind_staged_tx(tx, binding, &now)?;
            }
            tx.execute(
                "UPDATE songs
                 SET status = ?1,
                     date_downloaded = ?2,
                     local_path = ?3
                 WHERE source_id = ?4",
                params![next.as_str(), now.as_str(), local_path, song_id.as_str()],
            )?;
            Ok(())
        })
    }

    pub(super) fn transition_queue_upgrade(
        &self,
        song_id: &SongId,
        selection: &QueueTrackSelection,
        queued_at: &str,
    ) -> Result<(), SongError> {
        let now = queued_at.to_string();
        let format = normalize_extension(selection.format.as_deref(), selection.filename.as_str());
        let selected_size = u64_to_i64(selection.size.get(), "songs.selected_size")?;
        self.db.transaction(|tx| {
            let current = read_song_status_tx(tx, song_id)?;
            check_song_transition(
                song_id,
                current,
                SongStatus::UpgradeQueued,
                Some(&[SongStatus::Downloaded, SongStatus::Delivered]),
            )?;
            tx.execute(
                "UPDATE songs
                 SET status = 'upgrade_queued',
                     slsk_username = ?1,
                     selected_filename = ?2,
                     selected_format = ?3,
                     selected_bitrate = ?4,
                     selected_size = ?7,
                     date_queued = ?5,
                     last_upgrade_check = ?5,
                     stall_check_bytes = NULL,
                     stall_check_time = NULL,
                     stall_active_secs = 0
                 WHERE source_id = ?6",
                params![
                    selection.username.as_str(),
                    selection.filename.as_str(),
                    format.as_deref(),
                    selection.bitrate.map(i64::from),
                    now.as_str(),
                    song_id.as_str(),
                    selected_size,
                ],
            )?;
            Ok(())
        })
    }

    pub(super) fn transition_queue_alternative_peer(
        &self,
        song_id: &SongId,
        selection: &QueueTrackSelection,
        queued_at: &str,
    ) -> Result<(), SongError> {
        let now = queued_at.to_string();
        let format = normalize_extension(selection.format.as_deref(), selection.filename.as_str());
        let selected_size = u64_to_i64(selection.size.get(), "songs.selected_size")?;
        self.db.transaction(|tx| {
            let current = read_song_status_tx(tx, song_id)?;
            check_song_transition(
                song_id,
                current,
                current,
                Some(&[SongStatus::Queued, SongStatus::UpgradeQueued]),
            )?;
            tx.execute(
                "UPDATE songs
                 SET status = ?1,
                     slsk_username = ?2,
                     selected_filename = ?3,
                     selected_format = ?4,
                     selected_bitrate = ?5,
                     selected_size = ?8,
                     date_queued = ?6,
                     stall_check_bytes = NULL,
                     stall_check_time = NULL,
                     stall_active_secs = 0,
                     alt_source_count = COALESCE(alt_source_count, 0) + 1
                 WHERE source_id = ?7",
                params![
                    current.as_str(),
                    selection.username.as_str(),
                    selection.filename.as_str(),
                    format.as_deref(),
                    selection.bitrate.map(i64::from),
                    now.as_str(),
                    song_id.as_str(),
                    selected_size,
                ],
            )?;
            Ok(())
        })
    }

    pub(super) fn transition_restore_failed_upgrade(
        &self,
        song_id: &SongId,
        target: SongStatus,
    ) -> Result<(), SongError> {
        self.db.transaction(|tx| {
            let current = read_song_status_tx(tx, song_id)?;
            let target_allowed = matches!(
                target,
                SongStatus::Delivered
                    | SongStatus::Downloaded
                    | SongStatus::Stalled
                    | SongStatus::StalledWaiting
            );
            if !target_allowed {
                return Err(SongError::InvalidTransition {
                    song_id: song_id.clone(),
                    from: current,
                    to: target,
                });
            }
            check_song_transition(song_id, current, target, Some(&[SongStatus::UpgradeQueued]))?;

            match target {
                SongStatus::Delivered | SongStatus::Downloaded => {
                    tx.execute(
                        "UPDATE songs
                         SET status = ?1,
                             selected_format = 'mp3',
                             stall_check_bytes = NULL,
                             stall_check_time = NULL,
                             stall_active_secs = 0,
                             alt_source_count = 0
                         WHERE source_id = ?2",
                        params![target.as_str(), song_id.as_str()],
                    )?;
                }
                SongStatus::Stalled | SongStatus::StalledWaiting => {
                    tx.execute(
                        "UPDATE songs SET status = ?1 WHERE source_id = ?2",
                        params![target.as_str(), song_id.as_str()],
                    )?;
                }
                _ => unreachable!("checked above"),
            }
            Ok(())
        })
    }

    #[cfg(test)]
    pub(super) fn transition_mark_delivered(
        &self,
        song_id: &SongId,
        mirror_path: &str,
        targets: &[DeliveryCommitTarget],
    ) -> Result<(), SongError> {
        if mirror_path.trim().is_empty() {
            return Err(SongError::InvalidInput(
                "mirror_path must not be empty".to_string(),
            ));
        }
        for target in targets {
            if target.delivered_path.trim().is_empty() {
                return Err(SongError::InvalidInput(format!(
                    "delivered_path must not be empty for source {}",
                    target.source_pk
                )));
            }
        }
        let now = utc_now();

        self.db.transaction(|tx| {
            let current = read_song_status_tx(tx, song_id)?;
            check_song_transition(
                song_id,
                current,
                SongStatus::Delivered,
                Some(&[SongStatus::Downloaded, SongStatus::Upgraded]),
            )?;

            for target in targets {
                let mem_current = read_membership_status_tx(tx, song_id, target.source_pk)?;
                check_membership_transition(
                    song_id,
                    target.source_pk,
                    mem_current,
                    MembershipStatus::Delivered,
                )?;
                let size_i64 = target
                    .delivered_size
                    .map(|val| u64_to_i64(val, "source_songs.delivered_size"))
                    .transpose()?;
                tx.execute(
                    "UPDATE source_songs
                     SET status = 'delivered',
                         delivered_path = ?1,
                         delivered_file_id = ?2,
                         delivered_size = ?3
                     WHERE song_id = ?4 AND source_pk = ?5",
                    params![
                        target.delivered_path.as_str(),
                        target.delivered_file_id.map(LibraryFileId::get),
                        size_i64,
                        song_id.as_str(),
                        target.source_pk.get(),
                    ],
                )?;
            }

            tx.execute(
                "UPDATE songs
                 SET status = 'delivered',
                     date_delivered = ?1,
                     delivered_path = ?2
                 WHERE source_id = ?3",
                params![now.as_str(), mirror_path, song_id.as_str()],
            )?;
            Ok(())
        })
    }

    pub(super) fn transition_restore_upgrade_missing_staging(
        &self,
        song_id: &SongId,
        released_at: &str,
    ) -> Result<(), SongError> {
        self.db.transaction(|tx| {
            let current = read_song_status_tx(tx, song_id)?;
            check_song_transition(
                song_id,
                current,
                SongStatus::Delivered,
                Some(&[SongStatus::Upgraded]),
            )?;
            let held = bindings_held_by_tx(tx, song_id)?;
            tx.execute(
                "UPDATE songs
                 SET status = 'delivered',
                     local_path = NULL,
                     selected_format = 'mp3'
                 WHERE source_id = ?1",
                [song_id.as_str()],
            )?;
            release_bindings_tx(tx, song_id, &held, released_at)
        })
    }

    pub(super) fn transition_reset_missing_staging(
        &self,
        song_id: &SongId,
        released_at: &str,
    ) -> Result<(), SongError> {
        self.db.transaction(|tx| {
            let current = read_song_status_tx(tx, song_id)?;
            check_song_transition(
                song_id,
                current,
                SongStatus::New,
                Some(&[SongStatus::Downloaded, SongStatus::Upgraded]),
            )?;
            // Delivery found the staged file gone, so no file is bound at its path any more.
            tx.execute(
                "DELETE FROM staged_bindings
                 WHERE local_path = (SELECT local_path FROM songs WHERE source_id = ?1)",
                [song_id.as_str()],
            )?;
            reset_to_new_tx(tx, song_id, released_at)?;
            Ok(())
        })
    }

    /// Forget the binding of a staged file the staging delete rule deleted, or found gone, so the
    /// path is free for the next transfer slskd moves there. Deleting a binding that is not
    /// there changes nothing.
    pub(super) fn unbind_staged_file(&self, local_path: &str) -> Result<(), SongError> {
        self.db.transaction(|tx| {
            tx.execute(
                "DELETE FROM staged_bindings WHERE local_path = ?1",
                [local_path],
            )?;
            Ok(())
        })
    }

    /// `Queued | Downloading -> New` for a song whose every source is deleted and whose download
    /// did not finish, clearing its transfer fields and its `album_files`. Returns `false` and
    /// changes nothing when a source that is not deleted holds the song, enabled or disabled.
    pub(super) fn transition_release_unfinished_without_source(
        &self,
        song_id: &SongId,
        released_at: &str,
    ) -> Result<bool, SongError> {
        self.db.transaction(|tx| {
            let current = read_song_status_tx(tx, song_id)?;
            check_song_transition(
                song_id,
                current,
                SongStatus::New,
                Some(&[SongStatus::Queued, SongStatus::Downloading]),
            )?;
            let held: bool = tx.query_row(
                &format!("SELECT {UNDELETED_SOURCE_EXISTS_SQL} FROM songs WHERE source_id = ?1"),
                [song_id.as_str()],
                |row| row.get(0),
            )?;
            if held {
                return Ok(false);
            }
            reset_to_new_tx(tx, song_id, released_at)?;
            Ok(true)
        })
    }

    pub(super) fn transition_reset_album_for_retry(
        &self,
        song_id: &SongId,
        increment_alt_source: bool,
        released_at: &str,
    ) -> Result<(), SongError> {
        self.db.transaction(|tx| {
            let current = read_song_status_tx(tx, song_id)?;
            check_song_transition(
                song_id,
                current,
                SongStatus::New,
                Some(&[SongStatus::Downloading, SongStatus::NotFound]),
            )?;
            let held = bindings_held_by_tx(tx, song_id)?;

            tx.execute(
                "DELETE FROM album_files WHERE source_id = ?1",
                [song_id.as_str()],
            )?;

            match (current, increment_alt_source) {
                (SongStatus::NotFound, false) => {
                    tx.execute(
                        "UPDATE songs
                         SET status = 'new',
                             search_attempts = 0,
                             failed_peers_json = NULL,
                             stall_check_bytes = NULL,
                             stall_check_time = NULL,
                             stall_active_secs = 0
                         WHERE source_id = ?1",
                        [song_id.as_str()],
                    )?;
                }
                (SongStatus::NotFound, true) => {
                    tx.execute(
                        "UPDATE songs
                         SET status = 'new',
                             search_attempts = 0,
                             failed_peers_json = NULL,
                             alt_source_count = COALESCE(alt_source_count, 0) + 1,
                             stall_check_bytes = NULL,
                             stall_check_time = NULL,
                             stall_active_secs = 0
                         WHERE source_id = ?1",
                        [song_id.as_str()],
                    )?;
                }
                (SongStatus::Downloading, true) => {
                    tx.execute(
                        "UPDATE songs
                         SET status = 'new',
                             alt_source_count = COALESCE(alt_source_count, 0) + 1,
                             stall_check_bytes = NULL,
                             stall_check_time = NULL,
                             stall_active_secs = 0
                         WHERE source_id = ?1",
                        [song_id.as_str()],
                    )?;
                }
                (SongStatus::Downloading, false) => {
                    tx.execute(
                        "UPDATE songs
                         SET status = 'new',
                             stall_check_bytes = NULL,
                             stall_check_time = NULL,
                             stall_active_secs = 0
                         WHERE source_id = ?1",
                        [song_id.as_str()],
                    )?;
                }
                _ => unreachable!("checked above"),
            }
            release_bindings_tx(tx, song_id, &held, released_at)
        })
    }

    pub(super) fn transition_retry_song(
        &self,
        song_id: &SongId,
        released_at: &str,
    ) -> Result<(), SongError> {
        self.db.transaction(|tx| {
            let current = read_song_status_tx(tx, song_id)?;
            check_song_transition(song_id, current, SongStatus::New, None)?;
            let held = bindings_held_by_tx(tx, song_id)?;

            tx.execute(
                "DELETE FROM album_files WHERE source_id = ?1",
                [song_id.as_str()],
            )?;
            // Preserves `songs.delivered_path` and `source_songs.(delivered_path,
            // delivered_file_id, delivered_size)` plus `delivered_album_files` so the next
            // delivery can adopt existing files on disk per ADR-0005.
            tx.execute(
                "UPDATE songs
                 SET status = 'new',
                     search_attempts = 0,
                     failed_peers_json = NULL,
                     date_delivered = NULL,
                     local_path = NULL,
                     selected_filename = NULL,
                     selected_size = NULL,
                     slsk_username = NULL,
                     selected_format = NULL,
                     selected_bitrate = NULL,
                     date_queued = NULL,
                     stall_check_bytes = NULL,
                     stall_check_time = NULL,
                     stall_active_secs = 0,
                     alt_source_count = 0
                 WHERE source_id = ?1",
                [song_id.as_str()],
            )?;
            tx.execute(
                "UPDATE source_songs
                 SET status = 'pending'
                 WHERE song_id = ?1
                   AND status != 'pending'
                   AND source_pk IN (
                       SELECT id FROM sources WHERE enabled = 1 AND deleted_at IS NULL
                   )",
                [song_id.as_str()],
            )?;
            release_bindings_tx(tx, song_id, &held, released_at)
        })
    }

    pub(super) fn transition_reset_retryable_tracks(
        &self,
        cooldown_days: u32,
    ) -> Result<RetryResetCounts, SongError> {
        let cutoff = cutoff_iso(cooldown_days);
        let nf_sql = format!(
            "UPDATE songs
             SET status = 'new'
             WHERE status = 'not_found'
               AND search_mode = 'track'
               AND {ACTIVE_SOURCE_EXISTS_SQL}
               AND (last_search_date IS NULL OR last_search_date <= ?1)"
        );
        let nm_sql = format!(
            "UPDATE songs
             SET status = 'new'
             WHERE status = 'no_match'
               AND search_mode = 'track'
               AND {ACTIVE_SOURCE_EXISTS_SQL}
               AND (last_search_date IS NULL OR last_search_date <= ?1)"
        );
        let st_sql = format!(
            "UPDATE songs
             SET status = 'new',
                 stall_check_bytes = NULL,
                 stall_check_time = NULL,
                 stall_active_secs = 0,
                 alt_source_count = 0
             WHERE status IN ('stalled', 'stalled_waiting')
               AND search_mode = 'track'
               AND {ACTIVE_SOURCE_EXISTS_SQL}
               AND (last_search_date IS NULL OR last_search_date <= ?1)"
        );

        self.db.transaction(|tx| {
            let not_found = tx.execute(&nf_sql, [cutoff.as_str()])?;
            let no_match = tx.execute(&nm_sql, [cutoff.as_str()])?;
            let stalled = tx.execute(&st_sql, [cutoff.as_str()])?;
            Ok(RetryResetCounts {
                not_found,
                no_match,
                stalled,
            })
        })
    }

    pub(super) fn transition_reset_retryable_albums(
        &self,
        cooldown_days: u32,
    ) -> Result<usize, SongError> {
        let cutoff = cutoff_iso(cooldown_days);
        let sql = format!(
            "UPDATE songs
             SET status = 'new',
                 search_attempts = 0,
                 failed_peers_json = NULL,
                 stall_check_bytes = NULL,
                 stall_check_time = NULL,
                 stall_active_secs = 0
             WHERE search_mode = 'album'
               AND status = 'not_found'
               AND {ACTIVE_SOURCE_EXISTS_SQL}
               AND (last_search_date IS NULL OR last_search_date <= ?1)"
        );
        self.db
            .transaction(|tx| Ok(tx.execute(&sql, [cutoff.as_str()])?))
    }

    pub(super) fn transition_mark_removed(
        &self,
        song_id: &SongId,
        mark_active_memberships_failed: bool,
        released_at: &str,
    ) -> Result<(), SongError> {
        self.db.transaction(|tx| {
            let current = read_song_status_tx(tx, song_id)?;
            check_song_transition(song_id, current, SongStatus::Removed, None)?;
            let held = bindings_held_by_tx(tx, song_id)?;
            tx.execute(
                "UPDATE songs SET status = 'removed' WHERE source_id = ?1",
                [song_id.as_str()],
            )?;
            release_bindings_tx(tx, song_id, &held, released_at)?;
            if mark_active_memberships_failed {
                tx.execute(
                    "UPDATE source_songs
                     SET status = 'failed'
                     WHERE song_id = ?1
                       AND status != 'failed'
                       AND source_pk IN (
                           SELECT id FROM sources WHERE enabled = 1 AND deleted_at IS NULL
                       )",
                    [song_id.as_str()],
                )?;
            }
            Ok(())
        })
    }

    #[cfg(test)]
    pub(super) fn transition_membership_status(
        &self,
        song_id: &SongId,
        source_pk: SourcePk,
        next: MembershipStatus,
        delivered_target: Option<&DeliveryCommitTarget>,
    ) -> Result<(), SongError> {
        if let Some(target) = delivered_target {
            if next != MembershipStatus::Delivered {
                return Err(SongError::InvalidInput(format!(
                    "delivered_target is only valid when transitioning membership to delivered, got {next}"
                )));
            }
            if target.source_pk != source_pk {
                return Err(SongError::InvalidInput(format!(
                    "delivered_target source_pk {} does not match {source_pk}",
                    target.source_pk
                )));
            }
            if target.delivered_path.trim().is_empty() {
                return Err(SongError::InvalidInput(
                    "delivered_path must not be empty".to_string(),
                ));
            }
        }

        self.db.transaction(|tx| {
            let current = read_membership_status_tx(tx, song_id, source_pk)?;
            check_membership_transition(song_id, source_pk, current, next)?;

            if let Some(target) = delivered_target {
                let size_i64 = target
                    .delivered_size
                    .map(|val| u64_to_i64(val, "source_songs.delivered_size"))
                    .transpose()?;
                tx.execute(
                    "UPDATE source_songs
                     SET status = ?1,
                         delivered_path = ?2,
                         delivered_file_id = ?3,
                         delivered_size = ?4
                     WHERE song_id = ?5 AND source_pk = ?6",
                    params![
                        next.as_str(),
                        target.delivered_path.as_str(),
                        target.delivered_file_id.map(LibraryFileId::get),
                        size_i64,
                        song_id.as_str(),
                        source_pk.get(),
                    ],
                )?;
                tx.execute(
                    "UPDATE songs
                     SET delivered_path = ?1
                     WHERE source_id = ?2 AND delivered_path IS NULL",
                    params![target.delivered_path.as_str(), song_id.as_str()],
                )?;
            } else {
                tx.execute(
                    "UPDATE source_songs
                     SET status = ?1
                     WHERE song_id = ?2 AND source_pk = ?3",
                    params![next.as_str(), song_id.as_str(), source_pk.get()],
                )?;
            }
            Ok(())
        })
    }
    // -----------------------------------------------------------------------
    // Phase 5 module-private transitions: album files, delivery commits, memberships,
    // startup recovery, and `pipeline_runs`
    // -----------------------------------------------------------------------

    /// Insert the album's `album_files` rows while the song is `downloading` and has none.
    /// A retry with the same files changes nothing and returns 0.
    pub(super) fn transition_set_album_files(
        &self,
        song_id: &SongId,
        username: &PeerUsername,
        files: &[NewAlbumFile],
        queued_at: &str,
    ) -> Result<usize, SongError> {
        if files.is_empty() {
            return Err(SongError::InvalidInput(
                "album files require at least one file".to_string(),
            ));
        }
        let now = queued_at.to_string();
        self.db.transaction(|tx| {
            let (current, mode) = read_song_status_and_mode_tx(tx, song_id)?;
            check_song_search_mode(song_id, mode, SearchMode::Album)?;
            check_song_precondition(
                song_id,
                current,
                &[SongStatus::Downloading],
                "set album files",
            )?;
            let existing = album_file_keys_tx(tx, song_id)?;
            if !existing.is_empty() {
                if existing == requested_album_file_keys(username, files) {
                    return Ok(0);
                }
                return Err(SongError::AlbumFilesAlreadySet(song_id.clone()));
            }
            insert_album_files_tx(tx, song_id, username, files, &now)
        })
    }

    /// Replace the album's `album_files` rows (a new peer folder) while the song is
    /// `downloading`. A retry with the same files keeps the rows and their progress and
    /// returns 0.
    pub(super) fn transition_replace_album_files(
        &self,
        song_id: &SongId,
        username: &PeerUsername,
        files: &[NewAlbumFile],
        queued_at: &str,
    ) -> Result<usize, SongError> {
        if files.is_empty() {
            return Err(SongError::InvalidInput(
                "album files require at least one file".to_string(),
            ));
        }
        let now = queued_at.to_string();
        self.db.transaction(|tx| {
            let (current, mode) = read_song_status_and_mode_tx(tx, song_id)?;
            check_song_search_mode(song_id, mode, SearchMode::Album)?;
            check_song_precondition(
                song_id,
                current,
                &[SongStatus::Downloading],
                "replace album files",
            )?;
            if album_file_keys_tx(tx, song_id)? == requested_album_file_keys(username, files) {
                return Ok(0);
            }
            tx.execute(
                "DELETE FROM album_files WHERE source_id = ?1",
                [song_id.as_str()],
            )?;
            insert_album_files_tx(tx, song_id, username, files, &now)
        })
    }

    /// Move one `album_files` row to `Downloaded` or `Failed`, checked against
    /// [`super::ALLOWED_ALBUM_FILE_TRANSITIONS`]. Repeating the same transition is a retry:
    /// `Downloaded` keeps its first `date_downloaded` and fills `local_path` only when given.
    pub(super) fn transition_album_file_status(
        &self,
        album_file_id: AlbumFileId,
        next: AlbumFileStatus,
        local_path: Option<&str>,
        binding: Option<StagedBindingWrite<'_>>,
        now: &str,
    ) -> Result<(), SongError> {
        let local_path = binding
            .map(|b| b.binding.local_path.as_str())
            .or(local_path);
        let allowed_from: &[AlbumFileStatus] = match next {
            AlbumFileStatus::Downloaded => &[AlbumFileStatus::Queued, AlbumFileStatus::Downloaded],
            AlbumFileStatus::Failed => &[AlbumFileStatus::Queued, AlbumFileStatus::Failed],
            AlbumFileStatus::Queued => {
                return Err(SongError::InvalidInput(
                    "album files enter `queued` on insert or through an album file retry"
                        .to_string(),
                ));
            }
        };
        if next == AlbumFileStatus::Failed && local_path.is_some() {
            return Err(SongError::InvalidInput(
                "a failed album file has no local path".to_string(),
            ));
        }
        let now = now.to_string();
        self.db.transaction(|tx| {
            let current = read_album_file_status_tx(tx, album_file_id)?;
            check_album_file_transition(album_file_id, current, next, allowed_from)?;
            if let Some(binding) = binding {
                bind_staged_tx(tx, binding, &now)?;
            }
            match (current, next) {
                (AlbumFileStatus::Queued, AlbumFileStatus::Downloaded) => {
                    tx.execute(
                        "UPDATE album_files
                         SET status = 'downloaded',
                             date_downloaded = ?1,
                             local_path = ?2
                         WHERE id = ?3",
                        params![now.as_str(), local_path, album_file_id.get()],
                    )?;
                }
                (AlbumFileStatus::Downloaded, AlbumFileStatus::Downloaded) => {
                    tx.execute(
                        "UPDATE album_files
                         SET local_path = COALESCE(?1, local_path)
                         WHERE id = ?2",
                        params![local_path, album_file_id.get()],
                    )?;
                }
                (AlbumFileStatus::Queued, AlbumFileStatus::Failed) => {
                    tx.execute(
                        "UPDATE album_files SET status = 'failed', date_failed = ?1 WHERE id = ?2",
                        params![now.as_str(), album_file_id.get()],
                    )?;
                }
                (AlbumFileStatus::Failed, AlbumFileStatus::Failed) => {}
                _ => {}
            }
            Ok(())
        })
    }

    pub(super) fn transition_retry_album_file(
        &self,
        album_file_id: AlbumFileId,
        now: &str,
    ) -> Result<u32, SongError> {
        let now = now.to_string();
        self.db.transaction(|tx| {
            let retry_count =
                check_album_file_retry_tx(tx, album_file_id, AlbumFileStatus::Queued)?;
            tx.execute(
                "UPDATE album_files
                 SET status = 'queued',
                     retry_count = retry_count + 1,
                     date_failed = NULL,
                     date_queued = ?1
                 WHERE id = ?2",
                params![now.as_str(), album_file_id.get()],
            )?;
            Ok(retry_count + 1)
        })
    }

    pub(super) fn transition_refuse_album_file_retry(
        &self,
        album_file_id: AlbumFileId,
        now: &str,
    ) -> Result<u32, SongError> {
        let now = now.to_string();
        self.db.transaction(|tx| {
            let retry_count =
                check_album_file_retry_tx(tx, album_file_id, AlbumFileStatus::Failed)?;
            tx.execute(
                "UPDATE album_files
                 SET retry_count = retry_count + 1,
                     date_failed = ?1
                 WHERE id = ?2",
                params![now.as_str(), album_file_id.get()],
            )?;
            Ok(retry_count + 1)
        })
    }

    /// Commit a first track delivery or an upgrade: register every placed file, copy the
    /// replaced file's custom tags (upgrades), write each membership's delivery record, and
    /// move the song to `Delivered`, all in one transaction.
    pub(super) fn transition_commit_track_delivery(
        &self,
        commit: &TrackDeliveryCommit,
        released_at: &str,
    ) -> Result<TrackDeliveryCommitted, SongError> {
        validate_mirror_path(&commit.mirror_path)?;
        validate_track_placements(&commit.placements)?;
        let song_id = &commit.song_id;
        let (song_from, replaced): (SongStatus, Option<LibraryFileId>) = match commit.kind {
            TrackDeliveryKind::First => (SongStatus::Downloaded, None),
            TrackDeliveryKind::Upgrade { replaced_file_id } => {
                (SongStatus::Upgraded, replaced_file_id)
            }
        };
        let now = utc_now();

        self.db.transaction(|tx| {
            let (current, mode) = read_song_status_and_mode_tx(tx, song_id)?;
            check_song_search_mode(song_id, mode, SearchMode::Track)?;

            if current == SongStatus::Delivered {
                let mut replayed = Vec::with_capacity(commit.placements.len());
                for placement in &commit.placements {
                    match committed_track_placement_tx(tx, song_id, placement)? {
                        Some(done) => replayed.push(done),
                        None => break,
                    }
                }
                if replayed.len() == commit.placements.len() {
                    let replaced_file_records_left = replaced
                        .map(|old| count_delivery_records_for_file(tx, old))
                        .transpose()?;
                    return Ok(TrackDeliveryCommitted {
                        placements: replayed,
                        delivered_staging: track_staging_tx(tx, song_id)?,
                        custom_tags_copied: 0,
                        replaced_file_records_left,
                        already_committed: true,
                    });
                }
            }

            check_song_transition(song_id, current, SongStatus::Delivered, Some(&[song_from]))?;
            if let Some(old) = replaced {
                // Custom tags come only from a file this song's delivery record points at.
                let owned: bool = tx.query_row(
                    "SELECT EXISTS (
                         SELECT 1 FROM source_songs
                         WHERE song_id = ?1 AND delivered_file_id = ?2 AND status = 'delivered'
                     )",
                    params![song_id.as_str(), old.get()],
                    |row| row.get(0),
                )?;
                if !owned {
                    return Err(SongError::InvalidInput(format!(
                        "replaced file {old} is not the file of a delivered membership of {song_id}"
                    )));
                }
            }

            let mut placements = Vec::with_capacity(commit.placements.len());
            let mut custom_tags_copied = 0usize;
            for placement in &commit.placements {
                let (done, copied) = write_track_placement_tx(
                    tx,
                    song_id,
                    placement,
                    &[
                        MembershipStatus::Pending,
                        MembershipStatus::Missing,
                        MembershipStatus::Delivered,
                    ],
                    replaced,
                )?;
                custom_tags_copied += copied;
                placements.push(done);
            }
            let held = bindings_held_by_tx(tx, song_id)?;
            mark_song_delivered_tx(tx, song_id, &commit.mirror_path, &now)?;
            release_bindings_tx(tx, song_id, &held, released_at)?;
            let replaced_file_records_left = replaced
                .map(|old| count_delivery_records_for_file(tx, old))
                .transpose()?;
            Ok(TrackDeliveryCommitted {
                placements,
                delivered_staging: track_staging_tx(tx, song_id)?,
                custom_tags_copied,
                replaced_file_records_left,
                already_committed: false,
            })
        })
    }

    /// Commit a track fan-out: register each copied file and mark its `Pending` or `Missing`
    /// membership `Delivered`, while the song stays `Delivered`. A placement already committed
    /// with the same file is skipped, so a retry writes nothing.
    pub(super) fn transition_commit_track_fanout(
        &self,
        song_id: &SongId,
        placements: &[TrackPlacement],
    ) -> Result<Vec<CommittedPlacement>, SongError> {
        validate_track_placements(placements)?;
        self.db.transaction(|tx| {
            let (current, mode) = read_song_status_and_mode_tx(tx, song_id)?;
            check_song_search_mode(song_id, mode, SearchMode::Track)?;
            check_song_precondition(song_id, current, &[SongStatus::Delivered], "track fan-out")?;
            let mut out = Vec::with_capacity(placements.len());
            for placement in placements {
                if let Some(done) = committed_track_placement_tx(tx, song_id, placement)? {
                    out.push(done);
                    continue;
                }
                let (done, _) = write_track_placement_tx(
                    tx,
                    song_id,
                    placement,
                    &[MembershipStatus::Pending, MembershipStatus::Missing],
                    None,
                )?;
                out.push(done);
            }
            Ok(out)
        })
    }

    /// Commit a first album delivery: register every audio file, write each membership's
    /// `delivered_album_files` rows and status, and move the song to `Delivered`, all in one
    /// transaction.
    pub(super) fn transition_commit_album_delivery(
        &self,
        commit: &AlbumDeliveryCommit,
        released_at: &str,
    ) -> Result<AlbumDeliveryCommitted, SongError> {
        validate_mirror_path(&commit.mirror_path)?;
        validate_album_placements(&commit.placements)?;
        let song_id = &commit.song_id;
        let now = utc_now();
        self.db.transaction(|tx| {
            let (current, mode) = read_song_status_and_mode_tx(tx, song_id)?;
            check_song_search_mode(song_id, mode, SearchMode::Album)?;

            if current == SongStatus::Delivered {
                let mut replayed = Vec::with_capacity(commit.placements.len());
                for placement in &commit.placements {
                    match committed_album_placement_tx(tx, song_id, placement)? {
                        Some(done) => replayed.push(done),
                        None => break,
                    }
                }
                if replayed.len() == commit.placements.len() {
                    return Ok(AlbumDeliveryCommitted {
                        placements: replayed,
                        delivered_staging: album_staging_tx(tx, song_id)?,
                        already_committed: true,
                    });
                }
            }

            check_song_transition(
                song_id,
                current,
                SongStatus::Delivered,
                Some(&[SongStatus::Downloaded]),
            )?;
            let mut placements = Vec::with_capacity(commit.placements.len());
            for placement in &commit.placements {
                placements.push(write_album_placement_tx(
                    tx,
                    song_id,
                    placement,
                    &[
                        MembershipStatus::Pending,
                        MembershipStatus::Missing,
                        MembershipStatus::Delivered,
                    ],
                )?);
            }
            let held = bindings_held_by_tx(tx, song_id)?;
            mark_song_delivered_tx(tx, song_id, &commit.mirror_path, &now)?;
            release_bindings_tx(tx, song_id, &held, released_at)?;
            Ok(AlbumDeliveryCommitted {
                placements,
                delivered_staging: album_staging_tx(tx, song_id)?,
                already_committed: false,
            })
        })
    }

    /// Commit an album fan-out: register each copied album's audio files and mark its
    /// `Pending` or `Missing` membership `Delivered`, while the song stays `Delivered`.
    pub(super) fn transition_commit_album_fanout(
        &self,
        song_id: &SongId,
        placements: &[AlbumPlacement],
    ) -> Result<AlbumDeliveryCommitted, SongError> {
        validate_album_placements(placements)?;
        self.db.transaction(|tx| {
            let (current, mode) = read_song_status_and_mode_tx(tx, song_id)?;
            check_song_search_mode(song_id, mode, SearchMode::Album)?;
            check_song_precondition(song_id, current, &[SongStatus::Delivered], "album fan-out")?;
            let mut out = Vec::with_capacity(placements.len());
            let mut wrote = false;
            for placement in placements {
                if let Some(done) = committed_album_placement_tx(tx, song_id, placement)? {
                    out.push(done);
                    continue;
                }
                out.push(write_album_placement_tx(
                    tx,
                    song_id,
                    placement,
                    &[MembershipStatus::Pending, MembershipStatus::Missing],
                )?);
                wrote = true;
            }
            Ok(AlbumDeliveryCommitted {
                placements: out,
                delivered_staging: DeliveredStaging::default(),
                already_committed: !wrote,
            })
        })
    }

    /// Mark one membership `Missing` from `Pending`, `Delivered`, or `Missing` (a retry). Keeps
    /// its delivery record.
    pub(super) fn transition_mark_membership_missing(
        &self,
        song_id: &SongId,
        source_pk: SourcePk,
    ) -> Result<(), SongError> {
        self.db.transaction(|tx| {
            let current = read_membership_status_tx(tx, song_id, source_pk)?;
            let allowed_from = [
                MembershipStatus::Pending,
                MembershipStatus::Delivered,
                MembershipStatus::Missing,
            ];
            if !allowed_from.contains(&current) {
                return Err(SongError::InvalidMembershipTransition {
                    song_id: song_id.clone(),
                    source_pk,
                    from: current,
                    to: MembershipStatus::Missing,
                });
            }
            check_membership_transition(song_id, source_pk, current, MembershipStatus::Missing)?;
            if current != MembershipStatus::Missing {
                tx.execute(
                    "UPDATE source_songs SET status = 'missing'
                     WHERE song_id = ?1 AND source_pk = ?2",
                    params![song_id.as_str(), source_pk.get()],
                )?;
            }
            Ok(())
        })
    }

    /// Startup recovery: every `Searching` song goes back to `New`. Returns how many moved.
    pub(super) fn transition_reset_stuck_searching_songs(&self) -> Result<usize, SongError> {
        self.db.transaction(|tx| {
            Ok(tx.execute(
                "UPDATE songs SET status = 'new' WHERE status = 'searching'",
                [],
            )?)
        })
    }

    /// Open a `running` row with the next run number. Refuses while another row is `running`.
    pub(super) fn transition_start_pipeline_run(
        &self,
        started_at: DateTime<Utc>,
    ) -> Result<PipelineRunStart, SongError> {
        let started = rfc3339_secs(started_at);
        self.db.transaction(|tx| {
            let running: Option<i64> = tx
                .query_row(
                    "SELECT id FROM pipeline_runs WHERE status = 'running' ORDER BY id DESC LIMIT 1",
                    [],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(run_id) = running {
                return Err(SongError::PipelineRunAlreadyRunning { run_id });
            }
            let run_number: i64 = tx.query_row(
                "SELECT COALESCE(MAX(run_number), 0) + 1 FROM pipeline_runs",
                [],
                |row| row.get(0),
            )?;
            tx.execute(
                "INSERT INTO pipeline_runs (run_number, started_at, status)
                 VALUES (?1, ?2, 'running')",
                params![run_number, started.as_str()],
            )?;
            Ok(PipelineRunStart {
                run_id: tx.last_insert_rowid(),
                run_number,
                started_at: started.clone(),
            })
        })
    }

    /// Close a `running` row with the run's end state. Repeating a call that already closed the
    /// row with the same status writes nothing.
    pub(super) fn transition_finish_pipeline_run(
        &self,
        outcome: &PipelineRunOutcome,
        finished_at: DateTime<Utc>,
    ) -> Result<(), SongError> {
        if outcome.status == PipelineRunStatus::Running {
            return Err(SongError::InvalidInput(
                "a finished pipeline run cannot have status running".to_string(),
            ));
        }
        let finished = rfc3339_secs(finished_at);
        let new_songs = u64_to_i64(outcome.counts.new_songs, "pipeline_runs.new_songs")?;
        let downloads_queued = u64_to_i64(
            outcome.counts.downloads_queued,
            "pipeline_runs.downloads_queued",
        )?;
        let delivered = u64_to_i64(outcome.counts.delivered, "pipeline_runs.delivered")?;
        self.db.transaction(|tx| {
            let (current, _) = read_pipeline_run_status_tx(tx, outcome.run_id)?;
            if current == outcome.status {
                return Ok(());
            }
            if current != PipelineRunStatus::Running {
                return Err(SongError::InvalidPipelineRunTransition {
                    run_id: outcome.run_id,
                    from: current,
                    to: outcome.status,
                });
            }
            tx.execute(
                "UPDATE pipeline_runs
                 SET finished_at = ?1,
                     duration_secs = ?2,
                     new_songs = ?3,
                     downloads_queued = ?4,
                     delivered = ?5,
                     status = ?6,
                     headline = ?7,
                     headline_level = ?8
                 WHERE id = ?9",
                params![
                    finished.as_str(),
                    outcome.duration.as_secs_f64(),
                    new_songs,
                    downloads_queued,
                    delivered,
                    outcome.status.as_str(),
                    outcome.headline.as_str(),
                    outcome.level.as_str(),
                    outcome.run_id,
                ],
            )?;
            Ok(())
        })
    }

    /// Close a `running` row as `interrupted` (the scheduler after the shutdown grace period).
    /// Repeating it writes nothing.
    pub(super) fn transition_mark_run_interrupted(
        &self,
        run_id: i64,
        at: DateTime<Utc>,
    ) -> Result<(), SongError> {
        let finished = rfc3339_secs(at);
        self.db.transaction(|tx| {
            let (current, started_at) = read_pipeline_run_status_tx(tx, run_id)?;
            if current == PipelineRunStatus::Interrupted {
                return Ok(());
            }
            if current != PipelineRunStatus::Running {
                return Err(SongError::InvalidPipelineRunTransition {
                    run_id,
                    from: current,
                    to: PipelineRunStatus::Interrupted,
                });
            }
            tx.execute(
                "UPDATE pipeline_runs
                 SET finished_at = ?1,
                     duration_secs = ?2,
                     status = 'interrupted',
                     headline = ?3,
                     headline_level = 'warning'
                 WHERE id = ?4",
                params![
                    finished.as_str(),
                    duration_since(&started_at, at),
                    INTERRUPTED_RUN_HEADLINE,
                    run_id,
                ],
            )?;
            Ok(())
        })
    }

    /// Startup recovery: close every `running` row as `failed`, since no run can be in flight
    /// before the scheduler starts. Returns how many rows it closed.
    pub(super) fn transition_mark_stale_running_runs_failed(
        &self,
        at: DateTime<Utc>,
    ) -> Result<usize, SongError> {
        let finished = rfc3339_secs(at);
        self.db.transaction(|tx| {
            let stale: Vec<(i64, String)> = {
                let mut stmt = tx
                    .prepare("SELECT id, started_at FROM pipeline_runs WHERE status = 'running'")?;
                let rows = stmt
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                    .collect::<Result<Vec<_>, _>>()?;
                rows
            };
            for (run_id, started_at) in &stale {
                tx.execute(
                    "UPDATE pipeline_runs
                     SET finished_at = ?1,
                         duration_secs = ?2,
                         status = 'failed',
                         headline = ?3,
                         headline_level = 'error'
                     WHERE id = ?4",
                    params![
                        finished.as_str(),
                        duration_since(started_at, at),
                        STALE_RUN_HEADLINE,
                        run_id,
                    ],
                )?;
            }
            Ok(stale.len())
        })
    }
}

#[cfg(test)]
mod tests {
    use rusqlite::params;
    use soulsync_core::app_db::AppDbError;
    use soulsync_core::core_migrations;

    use crate::migrations::sync_migrations;
    use crate::songs::types::SearchMode;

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

    fn make_song(
        id: &str,
        source_type: SourceType,
        search_mode: SearchMode,
        artist: &str,
        title: &str,
        source_pk: Option<SourcePk>,
    ) -> NewSong {
        NewSong {
            source_id: SongId::new(id).expect("valid song id"),
            source_type,
            search_mode,
            raw_title: format!("{artist} - {title}"),
            artist: artist.to_string(),
            title: title.to_string(),
            version: None,
            source_table_id: source_pk,
        }
    }

    #[test]
    fn add_songs_drops_empty_unknowns_preserves_existing_and_records_multi_playlist_memberships() {
        let db = open_test_db();
        let src_a = seed_source(&db, 1, "Playlist A", "Playlist A", true, None);
        let src_b = seed_source(&db, 2, "Playlist B", "Playlist B", true, None);
        let src_disabled = seed_source(&db, 3, "Disabled", "Disabled", false, None);
        let src_deleted = seed_source(
            &db,
            4,
            "Deleted",
            "Deleted",
            true,
            Some("2026-12-07T00:00:00Z"),
        );
        let store = SongStore::new(Arc::clone(&db));

        // Empty slice is a no-op returning 0.
        assert_eq!(store.add_songs(&[], Some(src_a)).expect("empty add"), 0);

        // First ingest: one valid track, one unparseable empty track (must be dropped).
        let valid = make_song(
            "tf:aaa111222333",
            SourceType::Textfile,
            SearchMode::Track,
            "Burial",
            "Archangel",
            None,
        );
        let empty_unknown = NewSong {
            source_id: SongId::new("tf:empty0000001").expect("id"),
            source_type: SourceType::Textfile,
            search_mode: SearchMode::Track,
            raw_title: "???".to_string(),
            artist: "   ".to_string(),
            title: "".to_string(),
            version: None,
            source_table_id: Some(src_a),
        };
        let inserted = store
            .add_songs(&[valid.clone(), empty_unknown], Some(src_a))
            .expect("initial add_songs");
        assert_eq!(inserted, 1);

        let song = store
            .get_song(&valid.source_id)
            .expect("get_song")
            .expect("inserted song");
        assert_eq!(song.artist, "Burial");
        assert_eq!(song.title, "Archangel");
        assert_eq!(song.status, SongStatus::New);
        assert_eq!(song.source_table_id, Some(src_a));
        assert!(store
            .get_song(&SongId::new("tf:empty0000001").expect("id"))
            .expect("get dropped")
            .is_none());

        // Second ingest of same song into Playlist B (even with different artist/title or empty
        // fields) must preserve the existing song row (inserted == 0) AND create Playlist B's
        // pending membership.
        let duplicate_in_b = NewSong {
            source_id: valid.source_id.clone(),
            source_type: SourceType::Youtube,
            search_mode: SearchMode::Album,
            raw_title: "different".to_string(),
            artist: "".to_string(),
            title: "".to_string(),
            version: Some("Edit".to_string()),
            source_table_id: Some(src_b),
        };
        let inserted_again = store
            .add_songs(&[duplicate_in_b], Some(src_a))
            .expect("second add_songs");
        assert_eq!(inserted_again, 0);

        // Also attach disabled and deleted sources to test active vs all membership filtering.
        store
            .add_songs(std::slice::from_ref(&valid), Some(src_disabled))
            .expect("add disabled membership");
        store
            .add_songs(std::slice::from_ref(&valid), Some(src_deleted))
            .expect("add deleted membership");

        let preserved = store
            .get_song(&valid.source_id)
            .expect("get preserved")
            .expect("song exists");
        assert_eq!(preserved.artist, "Burial");
        assert_eq!(preserved.search_mode, SearchMode::Track);
        assert_eq!(preserved.source_type, SourceType::Textfile);

        assert!(store
            .has_any_memberships(&valid.source_id)
            .expect("has_any"));
        let all_mems = store.get_memberships(&valid.source_id).expect("all mems");
        assert_eq!(all_mems.len(), 4);
        assert!(all_mems
            .iter()
            .all(|m| m.status == MembershipStatus::Pending));

        let active_mems = store
            .get_active_memberships(&valid.source_id)
            .expect("active mems");
        let active_pks: Vec<SourcePk> = active_mems.iter().map(|m| m.source_pk).collect();
        assert_eq!(active_pks, vec![src_a, src_b]);
        assert_eq!(active_mems[0].folder_name, "Playlist A");
        assert_eq!(active_mems[1].source_name, "Playlist B");
    }

    #[test]
    fn read_queries_filter_pending_tracks_pending_albums_known_ids_and_raw_titles() {
        let db = open_test_db();
        let active_src = seed_source(&db, 1, "Active", "Active", true, None);
        let disabled_src = seed_source(&db, 2, "Disabled", "Disabled", false, None);
        let store = SongStore::new(Arc::clone(&db));

        let track_active = make_song(
            "tf:track1",
            SourceType::Textfile,
            SearchMode::Track,
            "Floating Points",
            "Ratio",
            Some(active_src),
        );
        let track_disabled = make_song(
            "yt:track2",
            SourceType::Youtube,
            SearchMode::Track,
            "Four Tet",
            "Lush",
            Some(disabled_src),
        );
        let album_active = make_song(
            "dc:12345",
            SourceType::Discogs,
            SearchMode::Album,
            "Boards of Canada",
            "Geogaddi",
            Some(active_src),
        );

        assert_eq!(
            store
                .add_songs(
                    &[
                        track_active.clone(),
                        track_disabled.clone(),
                        album_active.clone()
                    ],
                    None
                )
                .expect("add_songs"),
            3
        );

        let by_new = store
            .get_songs_by_status(SongStatus::New)
            .expect("by_status");
        assert_eq!(by_new.len(), 3);
        assert!(store
            .get_songs_by_status(SongStatus::Delivered)
            .expect("empty status")
            .is_empty());

        let pending_tracks = store.get_pending_tracks().expect("pending_tracks");
        assert_eq!(pending_tracks.len(), 1);
        assert_eq!(pending_tracks[0].source_id, track_active.source_id);

        let pending_albums = store.get_pending_albums().expect("pending_albums");
        assert_eq!(pending_albums.len(), 1);
        assert_eq!(pending_albums[0].source_id, album_active.source_id);

        let known_ids = store.get_known_ids().expect("known_ids");
        assert_eq!(known_ids.len(), 3);
        assert!(known_ids.contains(&track_active.source_id));
        assert!(known_ids.contains(&track_disabled.source_id));
        assert!(known_ids.contains(&album_active.source_id));

        let all_raw = store.get_known_raw_titles(None).expect("all raw titles");
        assert_eq!(all_raw.len(), 3);
        assert_eq!(
            all_raw.get("Floating Points - Ratio"),
            Some(&track_active.source_id)
        );

        let tf_raw = store
            .get_known_raw_titles(Some(SourceType::Textfile))
            .expect("textfile raw titles");
        assert_eq!(tf_raw.len(), 1);
        assert_eq!(
            tf_raw.get("Floating Points - Ratio"),
            Some(&track_active.source_id)
        );
    }

    #[test]
    fn source_songs_query_paginates_filters_sorts_and_computes_library_ids() {
        let db = open_test_db();
        let src = seed_source(&db, 1, "Main", "Main", true, None);
        let other = seed_source(&db, 2, "Other", "Other", true, None);
        let store = SongStore::new(Arc::clone(&db));

        let s1 = make_song(
            "tf:s1",
            SourceType::Textfile,
            SearchMode::Track,
            "beta_artist",
            "Track 100%",
            Some(src),
        );
        let s2 = make_song(
            "tf:s2",
            SourceType::Textfile,
            SearchMode::Track,
            "Alpha",
            "First",
            Some(src),
        );
        let s3 = make_song(
            "dc:alb1",
            SourceType::Discogs,
            SearchMode::Album,
            "Gamma",
            "Album One",
            Some(src),
        );
        let s_other = make_song(
            "tf:other",
            SourceType::Textfile,
            SearchMode::Track,
            "Alpha",
            "Unrelated",
            Some(other),
        );
        store.add_songs(&[s1, s2, s3, s_other], None).expect("add");

        // Metrics for all sources and single source.
        let all_metrics = store
            .compute_metrics_for_all_sources()
            .expect("all metrics");
        assert_eq!(all_metrics.get(&src).expect("src metrics").total, 3);
        assert_eq!(all_metrics.get(&src).expect("src metrics").pending, 3);
        assert_eq!(all_metrics.get(&other).expect("other metrics").total, 1);
        assert_eq!(
            store.compute_source_metrics(src).expect("single metrics"),
            *all_metrics.get(&src).expect("src metrics")
        );

        // Sort by artist ASC with page size 2.
        let page1 = store
            .get_source_songs(
                src,
                &SourceSongsQuery {
                    q: None,
                    status: None,
                    sort: super::super::types::SourceSongsSort::Artist,
                    dir: super::super::types::SortDirection::Asc,
                    page: 1,
                    per_page: 2,
                },
            )
            .expect("page 1");
        assert_eq!(page1.total, 3);
        assert_eq!(page1.total_pages, 2);
        assert_eq!(page1.page, 1);
        assert_eq!(page1.per_page, 2);
        assert_eq!(page1.songs.len(), 2);
        assert_eq!(page1.songs[0].artist, "Alpha");
        assert_eq!(page1.songs[1].artist, "beta_artist");
        assert_eq!(page1.statuses, vec![SongStatus::New]);

        // Page 2 returns remaining item.
        let page2 = store
            .get_source_songs(
                src,
                &SourceSongsQuery {
                    sort: super::super::types::SourceSongsSort::Artist,
                    dir: super::super::types::SortDirection::Asc,
                    page: 2,
                    per_page: 2,
                    ..SourceSongsQuery::default()
                },
            )
            .expect("page 2");
        assert_eq!(page2.songs.len(), 1);
        assert_eq!(page2.songs[0].artist, "Gamma");

        // LIKE search escapes `%` and `_` literally rather than treating them as wildcards.
        let escaped_q = store
            .get_source_songs(
                src,
                &SourceSongsQuery {
                    q: Some("100%".to_string()),
                    ..SourceSongsQuery::default()
                },
            )
            .expect("escaped q");
        assert_eq!(escaped_q.total, 1);
        assert_eq!(escaped_q.songs[0].song_id.as_str(), "tf:s1");
        // Unfiltered source-scoped metrics still reflect all 3 songs in the source.
        assert_eq!(escaped_q.metrics.total, 3);

        // Clamping: page=0 -> 1, per_page=500 -> 200.
        let clamped = store
            .get_source_songs(
                src,
                &SourceSongsQuery {
                    page: 0,
                    per_page: 500,
                    ..SourceSongsQuery::default()
                },
            )
            .expect("clamped");
        assert_eq!(clamped.page, 1);
        assert_eq!(clamped.per_page, 200);
        assert_eq!(clamped.songs.len(), 3);
    }

    #[test]
    fn non_status_metadata_updates_persist_without_changing_status_and_report_missing_songs() {
        let db = open_test_db();
        let src = seed_source(&db, 1, "Crate", "Crate", true, None);
        let store = SongStore::new(Arc::clone(&db));

        let song = make_song(
            "dc:999",
            SourceType::Discogs,
            SearchMode::Album,
            "Autechre",
            "Amber",
            Some(src),
        );
        let sid = song.source_id.clone();
        store.add_songs(&[song], None).expect("add song");

        let missing_id = SongId::new("dc:does-not-exist").expect("id");

        // tracklist_json
        let tracklist = r#"[{"position":"A1","title":"Foil","duration":"6:04"}]"#;
        store
            .set_tracklist_json(&sid, tracklist)
            .expect("set tracklist");
        assert!(matches!(
            store.set_tracklist_json(&missing_id, tracklist),
            Err(SongError::NotFound(_))
        ));

        // last_upgrade_check
        store
            .mark_upgrade_checked(&sid, Some("2026-12-07T01:02:03Z"))
            .expect("mark upgrade checked explicit");
        let rec = store.get_song(&sid).expect("get").expect("row");
        assert_eq!(
            rec.last_upgrade_check.as_deref(),
            Some("2026-12-07T01:02:03Z")
        );
        store
            .mark_upgrade_checked(&sid, None)
            .expect("mark upgrade checked now");
        assert!(matches!(
            store.mark_upgrade_checked(&missing_id, None),
            Err(SongError::NotFound(_))
        ));

        // failed_peers_json deduplication
        let peer_a = PeerUsername::new("peer_a").expect("peer");
        let peer_b = PeerUsername::new("peer_b").expect("peer");
        assert!(store
            .get_failed_peers(&sid)
            .expect("empty peers")
            .is_empty());
        assert!(store
            .get_failed_peers(&missing_id)
            .expect("missing peers")
            .is_empty());
        store.add_failed_peer(&sid, &peer_a).expect("add peer_a");
        store
            .add_failed_peer(&sid, &peer_a)
            .expect("add peer_a duplicate");
        store.add_failed_peer(&sid, &peer_b).expect("add peer_b");
        let failed = store.get_failed_peers(&sid).expect("failed peers");
        assert_eq!(failed.len(), 2);
        assert!(failed.contains(&peer_a));
        assert!(failed.contains(&peer_b));
        assert!(matches!(
            store.add_failed_peer(&missing_id, &peer_a),
            Err(SongError::NotFound(_))
        ));

        // local_path
        store
            .set_local_path(&sid, Some("/staging/amber"))
            .expect("set local_path");
        assert_eq!(
            store
                .get_song(&sid)
                .expect("get")
                .expect("row")
                .local_path
                .as_deref(),
            Some("/staging/amber")
        );
        store.set_local_path(&sid, None).expect("clear local_path");
        assert!(matches!(
            store.set_local_path(&missing_id, Some("/x")),
            Err(SongError::NotFound(_))
        ));

        // record_stall_progress
        store
            .record_stall_progress(
                &sid,
                &StallProgressUpdate {
                    stall_check_bytes: Some(4096),
                    stall_check_time: Some("2026-12-07T02:00:00Z".to_string()),
                    stall_active_secs: 300,
                },
            )
            .expect("record stall progress");
        assert!(matches!(
            store.record_stall_progress(
                &sid,
                &StallProgressUpdate {
                    stall_check_bytes: None,
                    stall_check_time: None,
                    stall_active_secs: -1,
                },
            ),
            Err(SongError::InvalidInput(_))
        ));

        let final_rec = store.get_song(&sid).expect("get final").expect("row");
        assert_eq!(final_rec.status, SongStatus::New);
        assert_eq!(final_rec.tracklist_json.as_deref(), Some(tracklist));
        assert_eq!(final_rec.local_path, None);
        assert_eq!(final_rec.stall_check_bytes, Some(4096));
        assert_eq!(
            final_rec.stall_check_time.as_deref(),
            Some("2026-12-07T02:00:00Z")
        );
        assert_eq!(final_rec.stall_active_secs, 300);
    }

    #[test]
    fn album_files_and_delivered_album_files_round_trip_and_replace_atomically() {
        use std::num::NonZeroU64;

        let db = open_test_db();
        let src = seed_source(&db, 1, "Albums", "Albums", true, None);
        db.transaction(|tx| {
            tx.execute(
                "INSERT INTO files (file_id, abs_path, inode, size_bytes, mtime_ns, last_seen_at)
                 VALUES (101, '/dest/Albums/Alb/CD1/01.flac', 1, 1000, 1, '2026-12-07T00:00:00Z')",
                [],
            )?;
            tx.execute(
                "INSERT INTO files (file_id, abs_path, inode, size_bytes, mtime_ns, last_seen_at)
                 VALUES (102, '/dest/Albums/Alb/CD1/02.flac', 2, 2000, 1, '2026-12-07T00:00:00Z')",
                [],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("seed files");

        let store = SongStore::new(Arc::clone(&db));
        let song = make_song(
            "dc:alb99",
            SourceType::Discogs,
            SearchMode::Album,
            "Aphex Twin",
            "Drukqs",
            Some(src),
        );
        let sid = song.source_id.clone();
        store.add_songs(&[song], None).expect("add song");

        assert!(!store
            .all_album_files_complete(&sid)
            .expect("empty complete"));
        assert!(!store.any_album_files_failed(&sid).expect("empty failed"));

        let peer1 = PeerUsername::new("peer_one").expect("peer");
        let initial_files = vec![
            NewAlbumFile {
                filename: RemotePath::new("@@peer\\Drukqs\\01.FLAC").expect("path"),
                size: NonZeroU64::new(1000).expect("nz"),
                extension: ".FLAC".to_string(),
            },
            NewAlbumFile {
                filename: RemotePath::new("@@peer\\Drukqs\\02.flac").expect("path"),
                size: NonZeroU64::new(2000).expect("nz"),
                extension: "".to_string(),
            },
        ];
        store.transition_begin_search(&sid).expect("begin search");
        assert_eq!(
            store
                .transition_downloading_album_from_search(
                    &sid,
                    &peer1,
                    &initial_files,
                    "2026-12-08T00:00:00Z"
                )
                .expect("insert album files"),
            2
        );
        let rows = store.get_album_files(&sid).expect("get album files");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].extension, "flac");
        assert_eq!(rows[1].extension, "flac");
        assert_eq!(rows[0].status, AlbumFileStatus::Queued);

        // Complete first file -> still not all complete.
        store
            .transition_album_file_status(
                rows[0].id,
                AlbumFileStatus::Downloaded,
                Some("/staging/Drukqs/01.flac"),
                None,
                "2026-12-08T00:00:00Z",
            )
            .expect("mark first downloaded");
        assert!(!store.all_album_files_complete(&sid).expect("half complete"));

        // Fail second file -> any_album_files_failed true.
        store
            .transition_album_file_status(
                rows[1].id,
                AlbumFileStatus::Failed,
                None,
                None,
                "2026-12-08T00:00:00Z",
            )
            .expect("mark second failed");
        assert!(store.any_album_files_failed(&sid).expect("any failed"));

        // A failed file never becomes downloaded: the album retries from another peer instead.
        assert!(matches!(
            store.transition_album_file_status(
                rows[1].id,
                AlbumFileStatus::Downloaded,
                Some("/staging/Drukqs/02.flac"),
                None,
                "2026-12-08T00:00:00Z",
            ),
            Err(SongError::InvalidAlbumFileTransition { .. })
        ));

        // Unknown album file ID fails cleanly.
        assert!(matches!(
            store.transition_album_file_status(
                AlbumFileId::new(99999).expect("id"),
                AlbumFileStatus::Failed,
                None,
                None,
                "2026-12-08T00:00:00Z",
            ),
            Err(SongError::AlbumFileNotFound(_))
        ));

        // Replace album files atomically with a new peer's file.
        let peer2 = PeerUsername::new("peer_two").expect("peer2");
        let replacement = vec![NewAlbumFile {
            filename: RemotePath::new("@@peer2\\Drukqs\\01.flac").expect("path"),
            size: NonZeroU64::new(1500).expect("nz"),
            extension: "flac".to_string(),
        }];
        assert_eq!(
            store
                .transition_replace_album_files(&sid, &peer2, &replacement, "2026-12-08T00:00:00Z")
                .expect("replace album files"),
            1
        );
        let after_replace = store.get_album_files(&sid).expect("after replace");
        assert_eq!(after_replace.len(), 1);
        assert_eq!(after_replace[0].slsk_username, peer2);
        assert_eq!(after_replace[0].status, AlbumFileStatus::Queued);
        assert!(!store.any_album_files_failed(&sid).expect("none failed"));
        store
            .transition_album_file_status(
                after_replace[0].id,
                AlbumFileStatus::Downloaded,
                Some("/staging/Drukqs/01.flac"),
                None,
                "2026-12-08T00:00:00Z",
            )
            .expect("mark replacement downloaded");
        assert!(store.all_album_files_complete(&sid).expect("all complete"));

        // delivered_album_files round-trip & atomic replacement.
        let f101 = LibraryFileId::new(101).expect("fid");
        let f102 = LibraryFileId::new(102).expect("fid");
        let initial_delivered = vec![
            DeliveredAlbumFileRecord {
                song_id: sid.clone(),
                source_pk: src,
                file_id: f101,
                rel_in_album: "CD1/01.flac".to_string(),
                delivered_size: Some(1000),
            },
            DeliveredAlbumFileRecord {
                song_id: sid.clone(),
                source_pk: src,
                file_id: f102,
                rel_in_album: "CD1/02.flac".to_string(),
                delivered_size: None,
            },
        ];
        store
            .replace_delivered_album_files(&sid, src, &initial_delivered)
            .expect("replace delivered album files");
        let got_delivered = store
            .get_delivered_album_files(&sid, src)
            .expect("get delivered album files");
        assert_eq!(got_delivered, initial_delivered);

        // Replace with single entry drops the removed row cleanly.
        store
            .replace_delivered_album_files(&sid, src, &initial_delivered[..1])
            .expect("shrink delivered album files");
        assert_eq!(
            store
                .get_delivered_album_files(&sid, src)
                .expect("after shrink")
                .len(),
            1
        );

        // Missing membership returns MembershipNotFound.
        let missing_src = SourcePk::new(999).expect("pk");
        assert!(matches!(
            store.replace_delivered_album_files(&sid, missing_src, &[]),
            Err(SongError::MembershipNotFound { .. })
        ));
    }

    #[test]
    fn corrupt_failed_peers_json_returns_typed_corrupt_data_error() {
        let db = open_test_db();
        let src = seed_source(&db, 1, "List", "List", true, None);
        let store = SongStore::new(Arc::clone(&db));

        let song = make_song(
            "tf:corrupt-peers",
            SourceType::Textfile,
            SearchMode::Track,
            "Artist",
            "Title",
            Some(src),
        );
        let sid = song.source_id.clone();
        store.add_songs(&[song], None).expect("add song");

        db.transaction(|tx| {
            tx.execute(
                "UPDATE songs SET failed_peers_json = '{not valid json' WHERE source_id = ?1",
                [sid.as_str()],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("corrupt failed_peers_json");

        assert!(matches!(
            store.get_failed_peers(&sid),
            Err(SongError::CorruptData {
                column: "songs.failed_peers_json",
                ..
            })
        ));
        assert!(matches!(
            store.add_failed_peer(&sid, &PeerUsername::new("p").expect("peer")),
            Err(SongError::CorruptData {
                column: "songs.failed_peers_json",
                ..
            })
        ));
    }

    fn status_note_fixture(
        album_searches: i64,
        album_failed_peers: Option<&str>,
    ) -> (SongStore, SourcePk) {
        let db = open_test_db();
        let src = seed_source(&db, 1, "Notes", "Notes", true, None);
        let store = SongStore::new(Arc::clone(&db));
        let album = make_song(
            "dc:album",
            SourceType::Discogs,
            SearchMode::Album,
            "Rick Wade",
            "Late Night Basix",
            Some(src),
        );
        let track = make_song(
            "tf:track",
            SourceType::Textfile,
            SearchMode::Track,
            "Burial",
            "Archangel",
            Some(src),
        );
        store.add_songs(&[album, track], None).expect("add songs");
        db.transaction(|tx| {
            tx.execute(
                "UPDATE songs SET search_attempts = ?1, failed_peers_json = ?2
                 WHERE source_id = 'dc:album'",
                params![album_searches, album_failed_peers],
            )?;
            tx.execute(
                "UPDATE songs SET search_attempts = 2, failed_peers_json = '[\"peer-a\"]'
                 WHERE source_id = 'tf:track'",
                [],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("set search state");
        (store, src)
    }

    fn status_note_of(store: &SongStore, src: SourcePk, id: &str) -> Option<SongStatusNote> {
        store
            .get_source_songs(src, &SourceSongsQuery::default())
            .expect("source songs")
            .songs
            .into_iter()
            .find(|row| row.song_id.as_str() == id)
            .unwrap_or_else(|| panic!("{id} is not on the source"))
            .status_note
    }

    #[test]
    fn a_searched_new_album_carries_an_album_search_note() {
        let (store, src) = status_note_fixture(2, Some("[\"housemuzique007\"]"));
        assert_eq!(
            status_note_of(&store, src, "dc:album"),
            Some(SongStatusNote::AlbumSearch {
                search_attempts: 2,
                attempt_limit: 10,
                failed_peers: 1,
            })
        );
    }

    #[test]
    fn a_new_album_never_searched_carries_an_album_search_note_for_its_failed_peer() {
        let (store, src) = status_note_fixture(0, Some("[\"housemuzique007\"]"));
        assert_eq!(
            status_note_of(&store, src, "dc:album"),
            Some(SongStatusNote::AlbumSearch {
                search_attempts: 0,
                attempt_limit: 10,
                failed_peers: 1,
            })
        );
    }

    #[test]
    fn a_fresh_new_album_and_a_track_song_carry_no_status_note() {
        let (store, src) = status_note_fixture(0, None);
        assert_eq!(status_note_of(&store, src, "dc:album"), None);
        assert_eq!(status_note_of(&store, src, "tf:track"), None);
    }

    #[test]
    fn a_downloading_album_carries_an_album_file_retry_note_from_its_earliest_failed_file() {
        let (store, src) = status_note_fixture(1, None);
        let used_up = make_song(
            "dc:used-up",
            SourceType::Discogs,
            SearchMode::Album,
            "Autechre",
            "Amber",
            Some(src),
        );
        store
            .add_songs(&[used_up], None)
            .expect("add used-up album");
        store
            .db
            .transaction(|tx| {
                tx.execute(
                    "UPDATE songs SET status = 'downloading', slsk_username = 'housemuzique007'
                     WHERE source_id IN ('dc:album', 'dc:used-up')",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO album_files (source_id, slsk_username, filename, size, extension,
                         status, date_queued, date_downloaded, retry_count, date_failed)
                     VALUES
                     ('dc:album', 'housemuzique007', '@@p\\LNB\\01.flac', 1000, 'flac',
                      'downloaded', '2026-12-19T13:00:00Z', '2026-12-19T13:05:00Z', 0, NULL),
                     ('dc:album', 'housemuzique007', '@@p\\LNB\\02.flac', 1000, 'flac',
                      'failed', '2026-12-19T13:00:00Z', NULL, 0, '2026-12-19T13:30:00Z'),
                     ('dc:album', 'housemuzique007', '@@p\\LNB\\03.flac', 1000, 'flac',
                      'failed', '2026-12-19T12:40:00Z', NULL, 1, '2026-12-19T13:10:00Z'),
                     ('dc:album', 'housemuzique007', '@@p\\LNB\\04.flac', 1000, 'flac',
                      'queued', '2026-12-19T13:00:00Z', NULL, 0, NULL),
                     ('dc:used-up', 'housemuzique007', '@@p\\Amber\\01.flac', 1000, 'flac',
                      'failed', '2026-12-19T13:00:00Z', NULL, 3, '2026-12-19T13:20:00Z')",
                    [],
                )?;
                Ok::<_, AppDbError>(())
            })
            .expect("seed downloading albums");

        assert_eq!(
            status_note_of(&store, src, "dc:album"),
            Some(SongStatusNote::AlbumFileRetry {
                failed_files: 2,
                retry: 2,
                retry_limit: 3,
                not_before: "2026-12-19T14:10:00Z".to_string(),
            })
        );
        assert_eq!(status_note_of(&store, src, "dc:used-up"), None);
    }

    fn seed_downloading_album_files(store: &SongStore, rows: &str) {
        store
            .db
            .transaction(|tx| {
                tx.execute(
                    "UPDATE songs SET status = 'downloading', slsk_username = 'housemuzique007'
                     WHERE source_id = 'dc:album'",
                    [],
                )?;
                tx.execute(
                    &format!(
                        "INSERT INTO album_files (source_id, slsk_username, filename, size,
                             extension, status, date_queued, date_downloaded, retry_count,
                             date_failed)
                         VALUES {rows}"
                    ),
                    [],
                )?;
                Ok::<_, AppDbError>(())
            })
            .expect("seed album files");
    }

    #[test]
    fn a_downloading_album_with_a_file_that_used_all_its_retries_carries_no_album_file_retry_note()
    {
        let (store, src) = status_note_fixture(1, None);
        seed_downloading_album_files(
            &store,
            "('dc:album', 'housemuzique007', '@@p\\LNB\\01.flac', 1000, 'flac',
              'failed', '2026-12-19T13:00:00Z', NULL, 0, '2026-12-19T13:30:00Z'),
             ('dc:album', 'housemuzique007', '@@p\\LNB\\02.flac', 1000, 'flac',
              'failed', '2026-12-19T12:00:00Z', NULL, 3, '2026-12-19T12:50:00Z')",
        );
        assert_eq!(status_note_of(&store, src, "dc:album"), None);
    }

    fn set_source_state(store: &SongStore, src: SourcePk, enabled: bool, deleted_at: Option<&str>) {
        store
            .db
            .transaction(|tx| {
                tx.execute(
                    "UPDATE sources SET enabled = ?1, deleted_at = ?2 WHERE id = ?3",
                    params![i64::from(enabled), deleted_at, src.get()],
                )?;
                Ok::<_, AppDbError>(())
            })
            .expect("update source");
    }

    #[test]
    fn an_album_with_no_active_source_carries_no_status_note() {
        for (enabled, deleted_at) in [(false, None), (true, Some("2026-12-19T12:00:00Z"))] {
            let (store, src) = status_note_fixture(2, Some("[\"housemuzique007\"]"));
            set_source_state(&store, src, enabled, deleted_at);
            assert_eq!(
                status_note_of(&store, src, "dc:album"),
                None,
                "new album, enabled {enabled}, deleted {deleted_at:?}"
            );

            seed_downloading_album_files(
                &store,
                "('dc:album', 'housemuzique007', '@@p\\LNB\\01.flac', 1000, 'flac',
                  'failed', '2026-12-19T13:00:00Z', NULL, 0, '2026-12-19T13:30:00Z')",
            );
            assert_eq!(
                status_note_of(&store, src, "dc:album"),
                None,
                "downloading album, enabled {enabled}, deleted {deleted_at:?}"
            );
        }
    }

    #[test]
    fn an_album_file_retry_note_takes_the_lowest_id_when_two_retries_may_start_at_once() {
        let (store, src) = status_note_fixture(1, None);
        store
            .db
            .transaction(|tx| {
                tx.execute(
                    "UPDATE songs SET status = 'downloading', slsk_username = 'housemuzique007'
                     WHERE source_id = 'dc:album'",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO album_files (source_id, slsk_username, filename, size, extension,
                         status, date_queued, date_downloaded, retry_count, date_failed)
                     VALUES
                     ('dc:album', 'housemuzique007', '@@p\\LNB\\01.flac', 1000, 'flac',
                      'failed', '2026-12-19T12:00:00Z', NULL, 2, '2026-12-19T13:00:00Z'),
                     ('dc:album', 'housemuzique007', '@@p\\LNB\\02.flac', 1000, 'flac',
                      'failed', '2026-12-19T12:00:00Z', NULL, 0, '2026-12-19T13:00:00Z')",
                    [],
                )?;
                Ok::<_, AppDbError>(())
            })
            .expect("seed album files");
        assert_eq!(
            status_note_of(&store, src, "dc:album"),
            Some(SongStatusNote::AlbumFileRetry {
                failed_files: 2,
                retry: 3,
                retry_limit: 3,
                not_before: "2026-12-19T14:00:00Z".to_string(),
            })
        );
    }
}
