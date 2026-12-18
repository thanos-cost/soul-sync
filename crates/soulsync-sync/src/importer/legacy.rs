//! The legacy reader: the legacy setup's `songs.db`, opened read-only, read into typed rows.
//!
//! The connection uses `SQLITE_OPEN_READ_ONLY` and `PRAGMA query_only`, so nothing it runs can
//! write. The reader checks the file header first and refuses a `songs.db` in WAL mode, because a
//! read-only connection to it would create `-wal` and `-shm` files. In DELETE mode a read-only
//! connection creates no file, and a hot `-journal` makes the open fail instead of being rolled
//! back.
//! Every status, type and mode is checked against the sync schema's `CHECK` lists here, at the
//! edge, so the stages work on typed values only.

use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, Row};

use super::error::{ImportError, SongsDbJournal};
use crate::pipeline::{HeadlineLevel, PipelineRunStatus};
use crate::songs::{
    AlbumFileStatus, MembershipStatus, SearchMode, SongId, SongStatus, SourcePk, SourceType,
};

/// The only `songs.db` schema version the importer reads.
pub(crate) const SUPPORTED_USER_VERSION: i64 = 2;

/// How long a read waits while the legacy setup holds a write lock on `songs.db`.
const BUSY_TIMEOUT: Duration = Duration::from_secs(30);

/// The `songs.db` `settings` key of the daily run time.
const SCHEDULED_TIME_KEY: &str = "scheduled_time";

/// An open, read-only `songs.db` whose `user_version` is 2.
pub(crate) struct LegacySongsDb {
    conn: Connection,
}

/// One `sources` row.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct LegacySource {
    pub id: SourcePk,
    pub source_type: SourceType,
    pub name: String,
    pub config_json: String,
    pub enabled: bool,
    pub date_added: String,
    pub date_updated: Option<String>,
    pub deleted_at: Option<String>,
    pub folder_name: Option<String>,
    pub folder_key: Option<String>,
}

/// One `songs` row.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct LegacySong {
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
    pub slsk_username: Option<String>,
    pub selected_filename: Option<String>,
    pub selected_format: Option<String>,
    pub selected_bitrate: Option<i64>,
    pub date_queued: Option<String>,
    pub local_path: Option<String>,
    pub date_delivered: Option<String>,
    pub stall_check_bytes: Option<i64>,
    pub stall_check_time: Option<String>,
    pub alt_source_count: Option<i64>,
    pub last_search_date: Option<String>,
    pub search_attempts: Option<i64>,
    /// The source row this song came from. Orphan songs name a hard-deleted source.
    pub source_table_id: Option<i64>,
    pub tracklist_json: Option<String>,
    pub failed_peers_json: Option<String>,
    pub delivered_path: Option<String>,
    pub last_upgrade_check: Option<String>,
}

/// One `source_songs` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LegacyMembership {
    pub song_id: SongId,
    /// Not checked against `sources` here: the rows stage refuses an orphan membership.
    pub source_pk: i64,
    pub status: MembershipStatus,
    pub date_added: String,
    pub delivered_path: Option<String>,
}

/// One `album_files` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LegacyAlbumFile {
    pub id: i64,
    pub source_id: SongId,
    pub slsk_username: String,
    pub filename: String,
    pub size: i64,
    pub extension: String,
    pub status: AlbumFileStatus,
    pub date_queued: String,
    pub date_downloaded: Option<String>,
    pub local_path: Option<String>,
}

/// One `pipeline_runs` row.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct LegacyPipelineRun {
    pub id: i64,
    pub run_number: i64,
    pub started_at: String,
    pub finished_at: Option<String>,
    pub duration_secs: Option<f64>,
    pub new_songs: Option<i64>,
    pub downloads_queued: Option<i64>,
    pub delivered: Option<i64>,
    pub status: PipelineRunStatus,
    pub headline: Option<String>,
    /// `None` when the legacy column is NULL.
    pub headline_level: Option<HeadlineLevel>,
}

/// Every legacy row the importer uses.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct LegacyRows {
    pub sources: Vec<LegacySource>,
    pub songs: Vec<LegacySong>,
    pub memberships: Vec<LegacyMembership>,
    pub album_files: Vec<LegacyAlbumFile>,
    pub pipeline_runs: Vec<LegacyPipelineRun>,
    /// The `settings` row `scheduled_time`, `HH:MM` local time.
    pub scheduled_time: Option<String>,
}

fn unknown(table: &'static str, column: &'static str, value: &str) -> ImportError {
    ImportError::UnknownLegacyValue {
        table,
        column,
        value: value.to_string(),
    }
}

/// A value read from a row: either a SQLite error or an unknown value.
enum RowError {
    Sql(rusqlite::Error),
    Unknown(ImportError),
}

impl From<rusqlite::Error> for RowError {
    fn from(source: rusqlite::Error) -> Self {
        Self::Sql(source)
    }
}

type RowResult<T> = Result<T, RowError>;

fn parse_with<T, E>(
    table: &'static str,
    column: &'static str,
    raw: String,
    parse: impl FnOnce(&str) -> Result<T, E>,
) -> RowResult<T> {
    parse(&raw).map_err(|_| RowError::Unknown(unknown(table, column, &raw)))
}

fn song_id(table: &'static str, column: &'static str, raw: String) -> RowResult<SongId> {
    parse_with(table, column, raw, |raw| SongId::new(raw))
}

/// The journal of the SQLite file at `path` when its header says it is not a rollback journal
/// file, read from the header's file format bytes 18 and 19 (1 rollback journal, 2 WAL) without
/// opening a connection. `None` for a rollback journal file and for a file too short or without
/// the SQLite header, which the open and the version check then refuse.
fn non_rollback_journal(path: &Path) -> Option<SongsDbJournal> {
    use std::io::Read as _;
    const MAGIC: &[u8; 16] = b"SQLite format 3\0";
    let mut header = [0u8; 20];
    std::fs::File::open(path)
        .ok()?
        .read_exact(&mut header)
        .ok()?;
    if &header[..16] != MAGIC {
        return None;
    }
    match (header[18], header[19]) {
        (1, 1) => None,
        (2, 2) => Some(SongsDbJournal::Wal),
        (write, read) => Some(SongsDbJournal::UnknownFormat { write, read }),
    }
}

impl LegacySongsDb {
    /// Open `path` read-only and require `PRAGMA user_version = 2`.
    pub(crate) fn open(path: &Path) -> Result<Self, ImportError> {
        let open_error = |source| ImportError::SongsDbOpen {
            path: path.to_path_buf(),
            source,
        };
        // Without this check SQLite would report a missing file only at the first read.
        if !path.is_file() {
            return Err(open_error(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
                Some(format!("{} is not a file", path.display())),
            )));
        }
        if let Some(journal) = non_rollback_journal(path) {
            return Err(ImportError::SongsDbNotDeleteMode {
                path: path.to_path_buf(),
                journal,
            });
        }
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(open_error)?;
        conn.busy_timeout(BUSY_TIMEOUT).map_err(open_error)?;
        conn.pragma_update(None, "query_only", "ON")
            .map_err(open_error)?;
        let found: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .map_err(open_error)?;
        if found != SUPPORTED_USER_VERSION {
            return Err(ImportError::UnsupportedSongsDbVersion {
                path: PathBuf::from(path),
                found,
            });
        }
        Ok(Self { conn })
    }

    /// Read every table the importer uses into typed rows.
    pub(crate) fn read_rows(&self) -> Result<LegacyRows, ImportError> {
        Ok(LegacyRows {
            sources: self.read_table(
                "sources",
                "SELECT id, type, name, config_json, enabled, date_added, date_updated, deleted_at,
                        folder_name, folder_key
                 FROM sources ORDER BY id",
                source_row,
            )?,
            songs: self.read_table(
                "songs",
                "SELECT source_id, source_type, search_mode, raw_title, artist, title, version,
                        status, date_added, date_downloaded, slsk_username, selected_filename,
                        selected_format, selected_bitrate, date_queued, local_path, date_delivered,
                        stall_check_bytes, stall_check_time, alt_source_count, last_search_date,
                        search_attempts, source_table_id, tracklist_json, failed_peers_json,
                        delivered_path, last_upgrade_check
                 FROM songs ORDER BY rowid",
                song_row,
            )?,
            memberships: self.read_table(
                "source_songs",
                "SELECT song_id, source_pk, status, date_added, delivered_path
                 FROM source_songs ORDER BY rowid",
                membership_row,
            )?,
            album_files: self.read_table(
                "album_files",
                "SELECT id, source_id, slsk_username, filename, size, extension, status,
                        date_queued, date_downloaded, local_path
                 FROM album_files ORDER BY id",
                album_file_row,
            )?,
            pipeline_runs: self.read_table(
                "pipeline_runs",
                "SELECT id, run_number, started_at, finished_at, duration_secs, new_songs,
                        downloads_queued, delivered, status, headline, headline_level
                 FROM pipeline_runs ORDER BY id",
                pipeline_run_row,
            )?,
            scheduled_time: self.read_scheduled_time()?,
        })
    }

    fn read_table<T>(
        &self,
        table: &'static str,
        sql: &str,
        map: fn(&Row<'_>) -> RowResult<T>,
    ) -> Result<Vec<T>, ImportError> {
        let read_error = |source| ImportError::SongsDbRead { table, source };
        let mut stmt = self.conn.prepare(sql).map_err(read_error)?;
        let mut rows = stmt.query([]).map_err(read_error)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(read_error)? {
            match map(row) {
                Ok(value) => out.push(value),
                Err(RowError::Sql(source)) => return Err(read_error(source)),
                Err(RowError::Unknown(err)) => return Err(err),
            }
        }
        Ok(out)
    }

    fn read_scheduled_time(&self) -> Result<Option<String>, ImportError> {
        let read_error = |source| ImportError::SongsDbRead {
            table: "settings",
            source,
        };
        let mut stmt = self
            .conn
            .prepare("SELECT value FROM settings WHERE key = ?1")
            .map_err(read_error)?;
        let mut rows = stmt.query([SCHEDULED_TIME_KEY]).map_err(read_error)?;
        match rows.next().map_err(read_error)? {
            Some(row) => row.get(0).map_err(read_error),
            None => Ok(None),
        }
    }
}

fn source_row(row: &Row<'_>) -> RowResult<LegacySource> {
    const T: &str = "sources";
    let id: i64 = row.get(0)?;
    let enabled: i64 = row.get(4)?;
    Ok(LegacySource {
        id: SourcePk::new(id).map_err(|_| RowError::Unknown(unknown(T, "id", &id.to_string())))?,
        source_type: parse_with(T, "type", row.get(1)?, SourceType::parse)?,
        name: row.get(2)?,
        config_json: row.get(3)?,
        enabled: match enabled {
            0 => false,
            1 => true,
            other => return Err(RowError::Unknown(unknown(T, "enabled", &other.to_string()))),
        },
        date_added: row.get(5)?,
        date_updated: row.get(6)?,
        deleted_at: row.get(7)?,
        folder_name: row.get(8)?,
        folder_key: row.get(9)?,
    })
}

fn song_row(row: &Row<'_>) -> RowResult<LegacySong> {
    const T: &str = "songs";
    Ok(LegacySong {
        source_id: song_id(T, "source_id", row.get(0)?)?,
        source_type: parse_with(T, "source_type", row.get(1)?, SourceType::parse)?,
        search_mode: parse_with(T, "search_mode", row.get(2)?, SearchMode::parse)?,
        raw_title: row.get(3)?,
        artist: row.get(4)?,
        title: row.get(5)?,
        version: row.get(6)?,
        status: parse_with(T, "status", row.get(7)?, SongStatus::parse)?,
        date_added: row.get(8)?,
        date_downloaded: row.get(9)?,
        slsk_username: row.get(10)?,
        selected_filename: row.get(11)?,
        selected_format: row.get(12)?,
        selected_bitrate: row.get(13)?,
        date_queued: row.get(14)?,
        local_path: row.get(15)?,
        date_delivered: row.get(16)?,
        stall_check_bytes: row.get(17)?,
        stall_check_time: row.get(18)?,
        alt_source_count: row.get(19)?,
        last_search_date: row.get(20)?,
        search_attempts: row.get(21)?,
        source_table_id: row.get(22)?,
        tracklist_json: row.get(23)?,
        failed_peers_json: row.get(24)?,
        delivered_path: row.get(25)?,
        last_upgrade_check: row.get(26)?,
    })
}

fn membership_row(row: &Row<'_>) -> RowResult<LegacyMembership> {
    const T: &str = "source_songs";
    Ok(LegacyMembership {
        song_id: song_id(T, "song_id", row.get(0)?)?,
        source_pk: row.get(1)?,
        status: parse_with(T, "status", row.get(2)?, MembershipStatus::parse)?,
        date_added: row.get(3)?,
        delivered_path: row.get(4)?,
    })
}

fn album_file_row(row: &Row<'_>) -> RowResult<LegacyAlbumFile> {
    const T: &str = "album_files";
    Ok(LegacyAlbumFile {
        id: row.get(0)?,
        source_id: song_id(T, "source_id", row.get(1)?)?,
        slsk_username: row.get(2)?,
        filename: row.get(3)?,
        size: row.get(4)?,
        extension: row.get(5)?,
        status: parse_with(T, "status", row.get(6)?, AlbumFileStatus::parse)?,
        date_queued: row.get(7)?,
        date_downloaded: row.get(8)?,
        local_path: row.get(9)?,
    })
}

fn pipeline_run_row(row: &Row<'_>) -> RowResult<LegacyPipelineRun> {
    const T: &str = "pipeline_runs";
    let headline_level: Option<String> = row.get(10)?;
    Ok(LegacyPipelineRun {
        id: row.get(0)?,
        run_number: row.get(1)?,
        started_at: row.get(2)?,
        finished_at: row.get(3)?,
        duration_secs: row.get(4)?,
        new_songs: row.get(5)?,
        downloads_queued: row.get(6)?,
        delivered: row.get(7)?,
        status: parse_with(T, "status", row.get(8)?, |raw| {
            PipelineRunStatus::parse(raw).ok_or(())
        })?,
        headline: row.get(9)?,
        headline_level: match headline_level {
            Some(raw) => Some(parse_with(T, "headline_level", raw, legacy_headline_level)?),
            None => None,
        },
    })
}

/// A legacy `pipeline_runs.headline_level`. The legacy setup writes `success` for a run that queued
/// downloads or parsed new songs (`automator/main.py` `run_pipeline`: `headline_level =
/// "success"` after "Queued N new downloads" and "Parsed N new songs"). The engine gives those
/// two headlines the info level (`pipeline::run::headline`), so `success` reads as info.
fn legacy_headline_level(raw: &str) -> Result<HeadlineLevel, ()> {
    match raw {
        "success" => Ok(HeadlineLevel::Info),
        other => HeadlineLevel::parse(other).ok_or(()),
    }
}

#[cfg(all(test, feature = "test-support"))]
mod tests {
    use super::*;
    use crate::importer::fixture::LegacyFixture;

    #[test]
    fn the_standard_fixture_reads_into_typed_rows() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (fixture, counts) =
            LegacyFixture::standard(&tmp.path().join("fx"), None).expect("fixture");

        let rows = LegacySongsDb::open(&fixture.layout().songs_db)
            .expect("open")
            .read_rows()
            .expect("read");

        assert_eq!(rows.sources.len(), counts.sources);
        assert_eq!(rows.songs.len(), counts.songs);
        assert_eq!(rows.memberships.len(), counts.memberships);
        assert_eq!(rows.album_files.len(), counts.album_audio_files);
        assert_eq!(rows.pipeline_runs.len(), counts.pipeline_runs);
        assert_eq!(rows.scheduled_time.as_deref(), Some("04:30"));
        for status in SongStatus::ALL {
            assert!(
                rows.songs.iter().any(|song| song.status == status),
                "{status} missing"
            );
        }
        let deleted: Vec<_> = rows
            .sources
            .iter()
            .filter(|s| s.deleted_at.is_some())
            .collect();
        assert_eq!(deleted.len(), 1);
        assert!(!deleted[0].enabled);
        assert!(rows
            .pipeline_runs
            .iter()
            .any(|run| run.status == PipelineRunStatus::Running && run.finished_at.is_none()));
        let levels: Vec<_> = rows
            .pipeline_runs
            .iter()
            .map(|run| run.headline_level)
            .collect();
        assert_eq!(
            levels,
            [
                HeadlineLevel::Info,
                HeadlineLevel::Error,
                HeadlineLevel::Info,
                HeadlineLevel::Info,
                HeadlineLevel::Warning,
                HeadlineLevel::Warning,
            ]
            .map(Some),
            "the legacy setup's success level reads as info"
        );
        let orphans = rows
            .songs
            .iter()
            .filter(|song| song.source_table_id == Some(6))
            .count();
        assert_eq!(orphans, counts.orphan_songs);
        let album = rows
            .songs
            .iter()
            .find(|song| song.search_mode == SearchMode::Album)
            .expect("album song");
        assert_eq!(album.source_type, SourceType::Discogs);
        assert_eq!(
            album.delivered_path.as_deref(),
            Some("/dest/Crates/Fixture Artist - Album")
        );
    }

    #[test]
    fn the_connection_refuses_writes() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let fixture = LegacyFixture::create(&tmp.path().join("fx"), None).expect("fixture");
        let db = LegacySongsDb::open(&fixture.layout().songs_db).expect("open");
        let err = db
            .conn
            .execute(
                "INSERT INTO settings (key, value, updated_at) VALUES ('k', 'v', 'now')",
                [],
            )
            .expect_err("write refused");
        assert!(matches!(err, rusqlite::Error::SqliteFailure(..)), "{err:?}");
    }
}
