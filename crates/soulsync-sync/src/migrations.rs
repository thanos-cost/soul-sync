//! App database migrations owned by `soulsync-sync` under the `"sync"` scope.
//!
//! # Architecture and design choice
//!
//! Two layouts were compared before committing this schema.
//!
//! 1. Keep sync tables in a separate `songs.db` file managed by `soulsync-sync`. That shape
//!    blocks atomic transactions between delivery records and library `files(file_id)` rows in
//!    Phase 5 and duplicates WAL, backup, and shutdown coordination.
//! 2. Register an independent `"sync"` [`MigrationSet`] on [`soulsync_core::app_db::AppDb`]
//!    applied immediately after [`soulsync_core::core_migrations`]. `source_songs.delivered_file_id`
//!    and `delivered_album_files.file_id` reference `files(file_id)` directly in the same database,
//!    and settings stay on `core`'s `settings` table with no duplicate table.
//!
//! This module uses layout 2.
//!
//! # Schema invariants
//!
//! - Scope `"sync"` starts at version 1 and never creates a duplicate `settings` table.
//! - Text file source contents live in `sources.content` instead of loose files on disk.
//! - `songs.stall_active_secs`, `source_songs.delivered_file_id`, `source_songs.delivered_size`,
//!   and `delivered_album_files` exist from v1 so Phase 5 file-ID delivery rules and active-time
//!   stall counters require no destructive table rebuilds.
//! - `songs.source_table_id` carries no foreign key so Phase 6 can import legacy `songs.db` rows
//!   that predate `source_songs`. `source_songs.source_pk` carries `REFERENCES sources(id)` because
//!   sources are always soft-deleted via `deleted_at`.
//! - Every DDL statement avoids SQLite's destructive conflict replacement clause
//!   (`CODING_STANDARDS.md` rule 2).

use soulsync_core::app_db::{Migration, MigrationSet};

/// Migration scope owned by `soulsync-sync`.
pub const SYNC_SCOPE: &str = "sync";

/// Migration version for the initial Phase 3 sync engine schema.
pub const SYNC_SCHEMA_V1: i64 = 1;

/// Migration version that records each song's transfer size at enqueue and binds each finished
/// staged file to one transfer.
pub const SYNC_SCHEMA_V2: i64 = 2;

/// Migration version that records which song last released a staged binding.
pub const SYNC_SCHEMA_V3: i64 = 3;

/// Migration version that records each album file's retry count and last failure time.
pub const SYNC_SCHEMA_V4: i64 = 4;

const SYNC_V1_SQL: &str = "
CREATE TABLE sources (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    type         TEXT NOT NULL
        CHECK (type IN ('youtube', 'spotify', 'discogs', 'textfile')),
    name         TEXT NOT NULL,
    folder_name  TEXT NOT NULL,
    folder_key   TEXT NOT NULL,
    config_json  TEXT NOT NULL DEFAULT '{}',
    content      TEXT,
    enabled      INTEGER NOT NULL DEFAULT 1
        CHECK (enabled IN (0, 1)),
    date_added   TEXT NOT NULL,
    date_updated TEXT,
    deleted_at   TEXT
);
CREATE UNIQUE INDEX idx_sources_folder_key ON sources (folder_key);

CREATE TABLE songs (
    source_id           TEXT PRIMARY KEY,
    source_type         TEXT NOT NULL DEFAULT 'youtube'
        CHECK (source_type IN ('youtube', 'spotify', 'discogs', 'textfile')),
    search_mode         TEXT NOT NULL DEFAULT 'track'
        CHECK (search_mode IN ('track', 'album')),
    raw_title           TEXT NOT NULL,
    artist              TEXT NOT NULL,
    title               TEXT NOT NULL,
    version             TEXT,
    status              TEXT NOT NULL DEFAULT 'new'
        CHECK (status IN (
            'new',
            'searching',
            'queued',
            'downloading',
            'downloaded',
            'delivered',
            'not_found',
            'no_match',
            'stalled',
            'stalled_waiting',
            'upgrade_queued',
            'upgraded',
            'removed'
        )),
    date_added          TEXT NOT NULL,
    date_downloaded     TEXT,
    slsk_username       TEXT,
    selected_filename   TEXT,
    selected_format     TEXT,
    selected_bitrate    INTEGER,
    date_queued         TEXT,
    local_path          TEXT,
    date_delivered      TEXT,
    delivered_path      TEXT,
    last_upgrade_check  TEXT,
    stall_check_bytes   INTEGER,
    stall_check_time    TEXT,
    stall_active_secs   INTEGER NOT NULL DEFAULT 0,
    alt_source_count    INTEGER NOT NULL DEFAULT 0,
    last_search_date    TEXT,
    search_attempts     INTEGER NOT NULL DEFAULT 0,
    source_table_id     INTEGER,
    tracklist_json      TEXT,
    failed_peers_json   TEXT
);
CREATE INDEX idx_songs_status ON songs (status);
CREATE INDEX idx_songs_source_type_table ON songs (source_type, source_table_id);
CREATE INDEX idx_songs_mode_status ON songs (search_mode, status);
CREATE INDEX idx_songs_selected_filename ON songs (selected_filename);

CREATE TABLE source_songs (
    song_id           TEXT NOT NULL REFERENCES songs (source_id) ON DELETE CASCADE,
    source_pk         INTEGER NOT NULL REFERENCES sources (id),
    status            TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'delivered', 'failed', 'missing')),
    date_added        TEXT NOT NULL,
    delivered_path    TEXT,
    delivered_file_id INTEGER REFERENCES files (file_id),
    delivered_size    INTEGER,
    PRIMARY KEY (song_id, source_pk)
);
CREATE INDEX idx_source_songs_source_pk ON source_songs (source_pk);
CREATE INDEX idx_source_songs_status ON source_songs (status);
CREATE INDEX idx_source_songs_delivered_file_id ON source_songs (delivered_file_id);

CREATE TABLE album_files (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id       TEXT NOT NULL REFERENCES songs (source_id) ON DELETE CASCADE,
    slsk_username   TEXT NOT NULL,
    filename        TEXT NOT NULL,
    size            INTEGER NOT NULL,
    extension       TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'downloaded', 'failed')),
    date_queued     TEXT NOT NULL,
    date_downloaded TEXT,
    local_path      TEXT
);
CREATE INDEX idx_album_files_source_id ON album_files (source_id);
CREATE INDEX idx_album_files_status ON album_files (status);

CREATE TABLE delivered_album_files (
    song_id        TEXT NOT NULL,
    source_pk      INTEGER NOT NULL,
    file_id        INTEGER NOT NULL REFERENCES files (file_id),
    rel_in_album   TEXT NOT NULL,
    delivered_size INTEGER,
    PRIMARY KEY (song_id, source_pk, file_id),
    UNIQUE (song_id, source_pk, rel_in_album),
    FOREIGN KEY (song_id, source_pk) REFERENCES source_songs (song_id, source_pk) ON DELETE CASCADE
);
CREATE INDEX idx_delivered_album_files_file_id ON delivered_album_files (file_id);

CREATE TABLE pipeline_runs (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    run_number       INTEGER NOT NULL,
    started_at       TEXT NOT NULL,
    finished_at      TEXT,
    duration_secs    REAL,
    new_songs        INTEGER NOT NULL DEFAULT 0,
    downloads_queued INTEGER NOT NULL DEFAULT 0,
    delivered        INTEGER NOT NULL DEFAULT 0,
    status           TEXT NOT NULL DEFAULT 'running'
        CHECK (status IN ('running', 'completed', 'failed', 'interrupted')),
    headline         TEXT,
    headline_level   TEXT NOT NULL DEFAULT 'info'
);
CREATE INDEX idx_pipeline_runs_started_at ON pipeline_runs (started_at DESC);
";

/// Additive only: a nullable column, so every existing row keeps its values and reads `NULL`, and
/// a new table that starts empty.
///
/// `staged_bindings` binds each finished staged file to the one transfer whose download it is.
/// `released_at` is set once every song and album that held the file let it go.
const SYNC_V2_SQL: &str = "
ALTER TABLE songs ADD COLUMN selected_size INTEGER;

CREATE TABLE staged_bindings (
    local_path  TEXT PRIMARY KEY,
    peer        TEXT NOT NULL,
    remote_path TEXT NOT NULL,
    size        INTEGER NOT NULL CHECK (size > 0),
    bound_at    TEXT NOT NULL,
    released_at TEXT
);
";

/// Additive only: a nullable column, so every binding keeps its values and reads `NULL`.
///
/// `released_by` names the song whose transition last released the binding, for the
/// `engine.log` line that the staging delete rule's `Abandoned` reason writes per delete.
const SYNC_V3_SQL: &str = "
ALTER TABLE staged_bindings ADD COLUMN released_by TEXT;
";

/// Additive only: a column with a default and a nullable column, so every album file keeps its
/// values and reads a retry count of 0 and no failure time.
///
/// `retry_count` is how many album file retries the file has used. `date_failed` is the time of
/// the file's last failure, `NULL` unless the row is `failed`. The retry limit lives in
/// [`crate::pacing::ALBUM_FILE_RETRIES`], not in the CHECK, so changing it needs no migration.
const SYNC_V4_SQL: &str = "
ALTER TABLE album_files ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0
    CHECK (retry_count >= 0);
ALTER TABLE album_files ADD COLUMN date_failed TEXT;
";

const SYNC_MIGRATION_STEPS: &[Migration] = &[
    Migration::sql(SYNC_SCHEMA_V1, SYNC_V1_SQL),
    Migration::sql(SYNC_SCHEMA_V2, SYNC_V2_SQL),
    Migration::sql(SYNC_SCHEMA_V3, SYNC_V3_SQL),
    Migration::sql(SYNC_SCHEMA_V4, SYNC_V4_SQL),
];

/// Ordered app database migrations owned by `soulsync-sync`.
pub const SYNC_MIGRATIONS: MigrationSet<'static> =
    MigrationSet::new(SYNC_SCOPE, SYNC_MIGRATION_STEPS);

/// Ordered app database migrations owned by `soulsync-sync`.
///
/// Register after [`soulsync_core::core_migrations`] when opening [`soulsync_core::app_db::AppDb`]
/// because `source_songs.delivered_file_id` and `delivered_album_files.file_id` reference core's
/// `files(file_id)` table.
pub fn sync_migrations() -> MigrationSet<'static> {
    SYNC_MIGRATIONS
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use rusqlite::params;
    use soulsync_core::app_db::{AppDb, AppDbError};
    use soulsync_core::core_migrations;

    use super::*;

    fn table_columns(db: &AppDb, table: &str) -> BTreeSet<String> {
        let pragma = format!("PRAGMA table_info({table})");
        db.read(|conn| {
            let mut stmt = conn.prepare(&pragma)?;
            let cols = stmt
                .query_map([], |row| row.get::<_, String>(1))?
                .collect::<Result<BTreeSet<_>, _>>()?;
            Ok::<_, AppDbError>(cols)
        })
        .expect("read table_info")
    }

    #[test]
    fn sync_migrations_apply_cleanly_after_core_migrations_with_expected_schema_and_fks() {
        let db = AppDb::open_in_memory(&[core_migrations(), sync_migrations()])
            .expect("open in-memory app db with core + sync migrations");

        let sync_version: i64 = db
            .read(|conn| {
                let version = conn.query_row(
                    "SELECT MAX(version) FROM schema_migrations WHERE scope = ?1",
                    [SYNC_SCOPE],
                    |row| row.get(0),
                )?;
                Ok::<_, AppDbError>(version)
            })
            .expect("read sync schema version");
        assert_eq!(sync_version, SYNC_SCHEMA_V4);

        let tables: BTreeSet<String> = db
            .read(|conn| {
                let mut stmt =
                    conn.prepare("SELECT name FROM sqlite_master WHERE type = 'table'")?;
                let names = stmt
                    .query_map([], |row| row.get::<_, String>(0))?
                    .collect::<Result<BTreeSet<_>, _>>()?;
                Ok::<_, AppDbError>(names)
            })
            .expect("list tables");

        for expected in [
            "sources",
            "songs",
            "source_songs",
            "album_files",
            "delivered_album_files",
            "pipeline_runs",
            "files",
            "settings",
        ] {
            assert!(
                tables.contains(expected),
                "missing expected table {expected}"
            );
        }

        let sources_cols = table_columns(&db, "sources");
        for col in [
            "id",
            "type",
            "name",
            "folder_name",
            "folder_key",
            "config_json",
            "content",
            "enabled",
            "date_added",
            "date_updated",
            "deleted_at",
        ] {
            assert!(sources_cols.contains(col), "sources missing column {col}");
        }

        let songs_cols = table_columns(&db, "songs");
        for col in [
            "source_id",
            "source_type",
            "search_mode",
            "raw_title",
            "artist",
            "title",
            "version",
            "status",
            "date_added",
            "delivered_path",
            "last_upgrade_check",
            "stall_check_bytes",
            "stall_check_time",
            "stall_active_secs",
            "alt_source_count",
            "last_search_date",
            "search_attempts",
            "source_table_id",
            "tracklist_json",
            "failed_peers_json",
        ] {
            assert!(songs_cols.contains(col), "songs missing column {col}");
        }

        let source_songs_cols = table_columns(&db, "source_songs");
        for col in [
            "song_id",
            "source_pk",
            "status",
            "date_added",
            "delivered_path",
            "delivered_file_id",
            "delivered_size",
        ] {
            assert!(
                source_songs_cols.contains(col),
                "source_songs missing column {col}"
            );
        }

        let delivered_album_cols = table_columns(&db, "delivered_album_files");
        for col in [
            "song_id",
            "source_pk",
            "file_id",
            "rel_in_album",
            "delivered_size",
        ] {
            assert!(
                delivered_album_cols.contains(col),
                "delivered_album_files missing column {col}"
            );
        }

        // Verify valid cross-scope FK wiring (`source_songs` & `delivered_album_files` -> `files`).
        db.transaction(|tx| {
            tx.execute(
                "INSERT INTO files (file_id, abs_path, inode, size_bytes, mtime_ns, last_seen_at)
                 VALUES (10, '/music/dest/List/01.flac', 100, 1234567, 1, '2026-12-07T00:00:00Z')",
                [],
            )?;
            tx.execute(
                "INSERT INTO sources (id, type, name, folder_name, folder_key, config_json, content, enabled, date_added)
                 VALUES (1, 'textfile', 'List', 'List', 'list', '{\"mode\":\"track\"}', 'Radiohead - Creep', 1, '2026-12-07T00:00:00Z')",
                [],
            )?;
            tx.execute(
                "INSERT INTO songs (source_id, source_type, search_mode, raw_title, artist, title, status, date_added)
                 VALUES ('tf:abc123def456', 'textfile', 'track', 'Radiohead - Creep', 'Radiohead', 'Creep', 'delivered', '2026-12-07T00:00:00Z')",
                [],
            )?;
            tx.execute(
                "INSERT INTO source_songs (song_id, source_pk, status, date_added, delivered_path, delivered_file_id, delivered_size)
                 VALUES (?1, 1, 'delivered', '2026-12-07T00:00:00Z', 'List/01.flac', 10, 1234567)",
                params!["tf:abc123def456"],
            )?;
            tx.execute(
                "INSERT INTO delivered_album_files (song_id, source_pk, file_id, rel_in_album, delivered_size)
                 VALUES (?1, 1, 10, '01.flac', 1234567)",
                params!["tf:abc123def456"],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("insert valid sync + core linked rows");

        let fk_violations: usize = db
            .read(|conn| {
                let mut stmt = conn.prepare("PRAGMA foreign_key_check")?;
                let count = stmt.query_map([], |_| Ok(()))?.count();
                Ok::<_, AppDbError>(count)
            })
            .expect("run foreign_key_check");
        assert_eq!(fk_violations, 0);

        // Invalid delivered_file_id referencing missing `files(file_id)` must fail FK enforcement.
        let bad_fk = db.transaction(|tx| {
            tx.execute(
                "INSERT INTO songs (source_id, source_type, search_mode, raw_title, artist, title, status, date_added)
                 VALUES ('tf:badfk', 'textfile', 'track', 'A - B', 'A', 'B', 'new', '2026-12-07T00:00:00Z')",
                [],
            )?;
            tx.execute(
                "INSERT INTO source_songs (song_id, source_pk, status, date_added, delivered_file_id)
                 VALUES ('tf:badfk', 1, 'pending', '2026-12-07T00:00:00Z', 9999)",
                [],
            )?;
            Ok::<_, AppDbError>(())
        });
        assert!(
            bad_fk.is_err(),
            "dangling delivered_file_id must fail foreign key check"
        );

        // Verify all required indexes exist.
        let indexes: BTreeSet<String> = db
            .read(|conn| {
                let mut stmt =
                    conn.prepare("SELECT name FROM sqlite_master WHERE type = 'index'")?;
                let names = stmt
                    .query_map([], |row| row.get::<_, String>(0))?
                    .collect::<Result<BTreeSet<_>, _>>()?;
                Ok::<_, AppDbError>(names)
            })
            .expect("list indexes");
        for expected_idx in [
            "idx_sources_folder_key",
            "idx_songs_status",
            "idx_songs_source_type_table",
            "idx_songs_mode_status",
            "idx_songs_selected_filename",
            "idx_source_songs_source_pk",
            "idx_source_songs_status",
            "idx_source_songs_delivered_file_id",
            "idx_album_files_source_id",
            "idx_album_files_status",
            "idx_delivered_album_files_file_id",
            "idx_pipeline_runs_started_at",
        ] {
            assert!(
                indexes.contains(expected_idx),
                "missing expected index {expected_idx}"
            );
        }

        // Verify CHECK constraints reject invalid domain values.
        let bad_song_status = db.transaction(|tx| {
            tx.execute(
                "INSERT INTO songs (source_id, source_type, search_mode, raw_title, artist, title, status, date_added)
                 VALUES ('tf:badstatus', 'textfile', 'track', 'A - B', 'A', 'B', 'bogus', '2026-12-07T00:00:00Z')",
                [],
            )?;
            Ok::<_, AppDbError>(())
        });
        assert!(
            bad_song_status.is_err(),
            "invalid songs.status must fail CHECK constraint"
        );

        let bad_membership_status = db.transaction(|tx| {
            tx.execute(
                "INSERT INTO songs (source_id, source_type, search_mode, raw_title, artist, title, status, date_added)
                 VALUES ('tf:badmem', 'textfile', 'track', 'A - B', 'A', 'B', 'new', '2026-12-07T00:00:00Z')",
                [],
            )?;
            tx.execute(
                "INSERT INTO source_songs (song_id, source_pk, status, date_added)
                 VALUES ('tf:badmem', 1, 'unknown', '2026-12-07T00:00:00Z')",
                [],
            )?;
            Ok::<_, AppDbError>(())
        });
        assert!(
            bad_membership_status.is_err(),
            "invalid source_songs.status must fail CHECK constraint"
        );
    }

    #[test]
    fn file_backed_fresh_db_applies_core_and_sync_idempotently_and_exposes_writes_to_reader() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db_path = tmp.path().join("app.db");
        let expected_core_ver = core_migrations().migrations().len() as i64;

        let db = AppDb::open(&db_path, &[core_migrations(), sync_migrations()])
            .expect("open fresh file-backed db with core + sync migrations");

        let (core_ver, sync_ver): (i64, i64) = db
            .read(|conn| {
                let core: i64 = conn.query_row(
                    "SELECT MAX(version) FROM schema_migrations WHERE scope = 'core'",
                    [],
                    |row| row.get(0),
                )?;
                let sync: i64 = conn.query_row(
                    "SELECT MAX(version) FROM schema_migrations WHERE scope = ?1",
                    [SYNC_SCOPE],
                    |row| row.get(0),
                )?;
                Ok::<_, AppDbError>((core, sync))
            })
            .expect("read schema_migrations versions");
        assert_eq!(core_ver, expected_core_ver);
        assert_eq!(sync_ver, SYNC_SCHEMA_V4);

        db.transaction(|tx| {
            tx.execute(
                "INSERT INTO files (file_id, abs_path, inode, size_bytes, mtime_ns, last_seen_at)
                 VALUES (42, '/music/dest/Mix/01.flac', 200, 9876543, 10, '2026-12-07T00:00:00Z')",
                [],
            )?;
            tx.execute(
                "INSERT INTO sources (id, type, name, folder_name, folder_key, config_json, content, enabled, date_added)
                 VALUES (1, 'textfile', 'Mix', 'Mix', 'mix', '{\"mode\":\"album\"}', 'Boards of Canada - Geogaddi', 1, '2026-12-07T00:00:00Z')",
                [],
            )?;
            tx.execute(
                "INSERT INTO songs (source_id, source_type, search_mode, raw_title, artist, title, status, date_added, stall_active_secs)
                 VALUES ('Boards of Canada - Geogaddi', 'textfile', 'album', 'Boards of Canada - Geogaddi', 'Boards of Canada', 'Geogaddi', 'delivered', '2026-12-07T00:00:00Z', 120)",
                [],
            )?;
            tx.execute(
                "INSERT INTO source_songs (song_id, source_pk, status, date_added, delivered_path, delivered_file_id, delivered_size)
                 VALUES ('Boards of Canada - Geogaddi', 1, 'delivered', '2026-12-07T00:00:00Z', 'Mix/Boards of Canada - Geogaddi', 42, 9876543)",
                [],
            )?;
            tx.execute(
                "INSERT INTO delivered_album_files (song_id, source_pk, file_id, rel_in_album, delivered_size)
                 VALUES ('Boards of Canada - Geogaddi', 1, 42, 'CD1/01.flac', 9876543)",
                [],
            )?;
            tx.execute(
                "INSERT INTO pipeline_runs (run_number, started_at, status)
                 VALUES (1, '2026-12-07T00:00:00Z', 'completed')",
                [],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("commit cross-scope sync rows");

        // Verify the separate read-only connection observes committed writes and zero FK issues.
        let (stall_secs, rel_in_album, fk_violations): (i64, String, usize) = db
            .read(|conn| {
                let stall: i64 = conn.query_row(
                    "SELECT stall_active_secs FROM songs WHERE source_id = 'Boards of Canada - Geogaddi'",
                    [],
                    |row| row.get(0),
                )?;
                let rel: String = conn.query_row(
                    "SELECT rel_in_album FROM delivered_album_files WHERE file_id = 42",
                    [],
                    |row| row.get(0),
                )?;
                let mut fk_stmt = conn.prepare("PRAGMA foreign_key_check")?;
                let fks = fk_stmt.query_map([], |_| Ok(()))?.count();
                Ok::<_, AppDbError>((stall, rel, fks))
            })
            .expect("read committed rows via read-only connection");
        assert_eq!(stall_secs, 120);
        assert_eq!(rel_in_album, "CD1/01.flac");
        assert_eq!(fk_violations, 0);

        db.close().expect("close fresh db cleanly");

        // Reopen idempotently and confirm both data and schema versions persist intact.
        let reopened = AppDb::open(&db_path, &[core_migrations(), sync_migrations()])
            .expect("reopen file-backed db idempotently");
        let (reopened_sync_ver, persisted_file_id, reopened_fks): (i64, i64, usize) = reopened
            .read(|conn| {
                let ver: i64 = conn.query_row(
                    "SELECT MAX(version) FROM schema_migrations WHERE scope = ?1",
                    [SYNC_SCOPE],
                    |row| row.get(0),
                )?;
                let fid: i64 = conn.query_row(
                    "SELECT delivered_file_id FROM source_songs WHERE song_id = 'Boards of Canada - Geogaddi' AND source_pk = 1",
                    [],
                    |row| row.get(0),
                )?;
                let mut fk_stmt = conn.prepare("PRAGMA foreign_key_check")?;
                let fks = fk_stmt.query_map([], |_| Ok(()))?.count();
                Ok::<_, AppDbError>((ver, fid, fks))
            })
            .expect("read persisted rows after reopen");
        assert_eq!(reopened_sync_ver, SYNC_SCHEMA_V4);
        assert_eq!(persisted_file_id, 42);
        assert_eq!(reopened_fks, 0);
        reopened.close().expect("close reopened db");
    }

    #[test]
    fn file_backed_existing_core_db_applies_sync_migrations_preserving_core_data() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db_path = tmp.path().join("existing-core.db");
        let expected_core_ver = core_migrations().migrations().len() as i64;

        // First open with core migrations only (simulating an existing app database at latest core).
        {
            let core_only = AppDb::open(&db_path, &[core_migrations()])
                .expect("open file-backed db with core migrations only");
            core_only
                .transaction(|tx| {
                    tx.execute(
                        "INSERT INTO files (file_id, abs_path, inode, size_bytes, mtime_ns, last_seen_at)
                         VALUES (7, '/music/dest/Crate/Track.flac', 777, 5555555, 99, '2026-12-06T12:00:00Z')",
                        [],
                    )?;
                    tx.execute(
                        "INSERT INTO settings (key, value, updated_at)
                         VALUES ('library.dest_root', '/music/dest', '2026-12-06T12:00:00Z')",
                        [],
                    )?;
                    Ok::<_, AppDbError>(())
                })
                .expect("seed existing core data");

            let sync_rows: i64 = core_only
                .read(|conn| {
                    let count: i64 = conn.query_row(
                        "SELECT COUNT(*) FROM schema_migrations WHERE scope = ?1",
                        [SYNC_SCOPE],
                        |row| row.get(0),
                    )?;
                    Ok::<_, AppDbError>(count)
                })
                .expect("confirm sync scope absent before upgrade");
            assert_eq!(sync_rows, 0);
            core_only.close().expect("close core-only db");
        }

        // Now open the same file with both core and sync migration scopes.
        let upgraded = AppDb::open(&db_path, &[core_migrations(), sync_migrations()])
            .expect("apply sync migrations onto existing core db");

        let (core_ver, sync_ver, dest_root): (i64, i64, String) = upgraded
            .read(|conn| {
                let core: i64 = conn.query_row(
                    "SELECT MAX(version) FROM schema_migrations WHERE scope = 'core'",
                    [],
                    |row| row.get(0),
                )?;
                let sync: i64 = conn.query_row(
                    "SELECT MAX(version) FROM schema_migrations WHERE scope = ?1",
                    [SYNC_SCOPE],
                    |row| row.get(0),
                )?;
                let setting: String = conn.query_row(
                    "SELECT value FROM settings WHERE key = 'library.dest_root'",
                    [],
                    |row| row.get(0),
                )?;
                Ok::<_, AppDbError>((core, sync, setting))
            })
            .expect("verify upgraded scopes and preserved core settings");
        assert_eq!(core_ver, expected_core_ver);
        assert_eq!(sync_ver, SYNC_SCHEMA_V4);
        assert_eq!(dest_root, "/music/dest");

        // Link a new sync delivery record against the pre-existing core `files(file_id = 7)` row.
        upgraded
            .transaction(|tx| {
                tx.execute(
                    "INSERT INTO sources (id, type, name, folder_name, folder_key, config_json, content, enabled, date_added)
                     VALUES (1, 'textfile', 'Crate', 'Crate', 'crate', '{\"mode\":\"track\"}', 'Aphex Twin - Xtal', 1, '2026-12-07T00:00:00Z')",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO songs (source_id, source_type, search_mode, raw_title, artist, title, status, date_added)
                     VALUES ('tf:112233445566', 'textfile', 'track', 'Aphex Twin - Xtal', 'Aphex Twin', 'Xtal', 'delivered', '2026-12-07T00:00:00Z')",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO source_songs (song_id, source_pk, status, date_added, delivered_path, delivered_file_id, delivered_size)
                     VALUES ('tf:112233445566', 1, 'delivered', '2026-12-07T00:00:00Z', 'Crate/Track.flac', 7, 5555555)",
                    [],
                )?;
                Ok::<_, AppDbError>(())
            })
            .expect("insert sync record referencing pre-existing core file");

        let fk_violations: usize = upgraded
            .read(|conn| {
                let mut stmt = conn.prepare("PRAGMA foreign_key_check")?;
                let count = stmt.query_map([], |_| Ok(()))?.count();
                Ok::<_, AppDbError>(count)
            })
            .expect("check foreign keys after upgrade");
        assert_eq!(fk_violations, 0);
        upgraded.close().expect("close upgraded db");

        // Reopen once more to confirm idempotency on an already-upgraded database.
        let reopened = AppDb::open(&db_path, &[core_migrations(), sync_migrations()])
            .expect("reopen upgraded db idempotently");
        let file_id: i64 = reopened
            .read(|conn| {
                let id: i64 = conn.query_row(
                    "SELECT delivered_file_id FROM source_songs WHERE song_id = 'tf:112233445566' AND source_pk = 1",
                    [],
                    |row| row.get(0),
                )?;
                Ok::<_, AppDbError>(id)
            })
            .expect("read linked delivery after second reopen");
        assert_eq!(file_id, 7);
        reopened.close().expect("close reopened upgraded db");
    }

    /// A database at sync v1, as every engine and the owner's app had it, holding a queued
    /// track, a downloaded album and its `album_files` rows.
    #[test]
    fn a_v1_database_upgrades_to_v2_with_every_row_intact() {
        const V1_ONLY: &[Migration] = &[Migration::sql(SYNC_SCHEMA_V1, SYNC_V1_SQL)];
        let tmp = tempfile::tempdir().expect("tempdir");
        let db_path = tmp.path().join("v1.db");
        {
            let v1 = AppDb::open(
                &db_path,
                &[core_migrations(), MigrationSet::new(SYNC_SCOPE, V1_ONLY)],
            )
            .expect("open at sync v1");
            v1.transaction(|tx| {
                tx.execute(
                    "INSERT INTO songs (source_id, source_type, search_mode, raw_title, artist, title,
                         status, date_added, slsk_username, selected_filename, local_path)
                     VALUES ('tf:aaaaaaaaaaaa', 'textfile', 'track', 'A - B', 'A', 'B', 'queued',
                         '2026-12-07T00:00:00Z', 'peer', '@@peer\\Music\\B.flac', NULL),
                            ('tf:bbbbbbbbbbbb', 'textfile', 'album', 'C - D', 'C', 'D', 'downloaded',
                         '2026-12-07T00:00:00Z', 'peer', NULL, '/staging/D')",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO album_files (source_id, slsk_username, filename, size, extension,
                         status, date_queued, local_path)
                     VALUES ('tf:bbbbbbbbbbbb', 'peer', '@@peer\\D\\01.flac', 4242, 'flac',
                         'downloaded', '2026-12-07T00:00:00Z', '/staging/D/01.flac')",
                    [],
                )?;
                Ok::<_, AppDbError>(())
            })
            .expect("seed v1 rows");
            v1.close().expect("close v1 db");
        }

        let upgraded = AppDb::open(&db_path, &[core_migrations(), sync_migrations()])
            .expect("upgrade to the latest sync version");
        type SongRow = (String, String, Option<String>, Option<i64>);
        let (version, songs, album_file): (i64, Vec<SongRow>, (i64, Option<String>)) = upgraded
            .read(|conn| {
                let version = conn.query_row(
                    "SELECT MAX(version) FROM schema_migrations WHERE scope = ?1",
                    [SYNC_SCOPE],
                    |row| row.get(0),
                )?;
                let mut stmt = conn.prepare(
                    "SELECT source_id, status, local_path, selected_size FROM songs ORDER BY source_id",
                )?;
                let songs = stmt
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))?
                    .collect::<Result<Vec<_>, _>>()?;
                let album_file = conn.query_row(
                    "SELECT size, local_path FROM album_files",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                Ok::<_, AppDbError>((version, songs, album_file))
            })
            .expect("read upgraded rows");
        assert_eq!(version, SYNC_SCHEMA_V4);
        assert_eq!(
            songs,
            vec![
                (
                    "tf:aaaaaaaaaaaa".to_string(),
                    "queued".to_string(),
                    None,
                    None
                ),
                (
                    "tf:bbbbbbbbbbbb".to_string(),
                    "downloaded".to_string(),
                    Some("/staging/D".to_string()),
                    None
                ),
            ]
        );
        assert_eq!(album_file, (4242, Some("/staging/D/01.flac".to_string())));
        let bindings: i64 = upgraded
            .read(|conn| {
                let count =
                    conn.query_row("SELECT COUNT(*) FROM staged_bindings", [], |row| row.get(0))?;
                Ok::<_, AppDbError>(count)
            })
            .expect("staged_bindings exists");
        assert_eq!(bindings, 0, "the upgrade binds no file");
        assert_eq!(
            table_columns(&upgraded, "staged_bindings"),
            [
                "bound_at",
                "local_path",
                "peer",
                "released_at",
                "released_by",
                "remote_path",
                "size"
            ]
            .into_iter()
            .map(String::from)
            .collect::<BTreeSet<_>>()
        );
        upgraded.close().expect("close upgraded db");
    }

    /// A database at sync v2 holding a released binding and a held one.
    #[test]
    fn a_v2_database_upgrades_to_v3_with_every_binding_intact() {
        const V2_ONLY: &[Migration] = &[
            Migration::sql(SYNC_SCHEMA_V1, SYNC_V1_SQL),
            Migration::sql(SYNC_SCHEMA_V2, SYNC_V2_SQL),
        ];
        let tmp = tempfile::tempdir().expect("tempdir");
        let db_path = tmp.path().join("v2.db");
        {
            let v2 = AppDb::open(
                &db_path,
                &[core_migrations(), MigrationSet::new(SYNC_SCOPE, V2_ONLY)],
            )
            .expect("open at sync v2");
            v2.transaction(|tx| {
                tx.execute(
                    "INSERT INTO staged_bindings (local_path, peer, remote_path, size, bound_at,
                         released_at)
                     VALUES ('/staging/A/01.flac', 'peer', '@@peer\\A\\01.flac', 4242,
                         '2026-12-07T00:00:00Z', '2026-12-08T00:00:00Z'),
                            ('/staging/B/02.flac', 'peer', '@@peer\\B\\02.flac', 99,
                         '2026-12-07T00:00:00Z', NULL)",
                    [],
                )?;
                Ok::<_, AppDbError>(())
            })
            .expect("seed v2 rows");
            v2.close().expect("close v2 db");
        }

        let upgraded = AppDb::open(&db_path, &[core_migrations(), sync_migrations()])
            .expect("upgrade to the latest sync version");
        type BindingRow = (
            String,
            String,
            String,
            i64,
            String,
            Option<String>,
            Option<String>,
        );
        let (version, rows): (i64, Vec<BindingRow>) = upgraded
            .read(|conn| {
                let version = conn.query_row(
                    "SELECT MAX(version) FROM schema_migrations WHERE scope = ?1",
                    [SYNC_SCOPE],
                    |row| row.get(0),
                )?;
                let mut stmt = conn.prepare(
                    "SELECT local_path, peer, remote_path, size, bound_at, released_at, released_by
                     FROM staged_bindings ORDER BY local_path",
                )?;
                let rows = stmt
                    .query_map([], |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                            row.get(6)?,
                        ))
                    })?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok::<_, AppDbError>((version, rows))
            })
            .expect("read upgraded rows");
        assert_eq!(version, SYNC_SCHEMA_V4);
        assert_eq!(
            rows,
            vec![
                (
                    "/staging/A/01.flac".to_string(),
                    "peer".to_string(),
                    "@@peer\\A\\01.flac".to_string(),
                    4242,
                    "2026-12-07T00:00:00Z".to_string(),
                    Some("2026-12-08T00:00:00Z".to_string()),
                    None
                ),
                (
                    "/staging/B/02.flac".to_string(),
                    "peer".to_string(),
                    "@@peer\\B\\02.flac".to_string(),
                    99,
                    "2026-12-07T00:00:00Z".to_string(),
                    None,
                    None
                ),
            ]
        );
        upgraded.close().expect("close upgraded db");
    }

    /// A database at sync v3 holding a queued, a downloaded and a failed album file.
    #[test]
    fn a_v3_database_upgrades_to_v4_with_every_album_file_intact() {
        const V3_ONLY: &[Migration] = &[
            Migration::sql(SYNC_SCHEMA_V1, SYNC_V1_SQL),
            Migration::sql(SYNC_SCHEMA_V2, SYNC_V2_SQL),
            Migration::sql(SYNC_SCHEMA_V3, SYNC_V3_SQL),
        ];
        let tmp = tempfile::tempdir().expect("tempdir");
        let db_path = tmp.path().join("v3.db");
        {
            let v3 = AppDb::open(
                &db_path,
                &[core_migrations(), MigrationSet::new(SYNC_SCOPE, V3_ONLY)],
            )
            .expect("open at sync v3");
            v3.transaction(|tx| {
                tx.execute(
                    "INSERT INTO songs (source_id, source_type, search_mode, raw_title, artist, title,
                         status, date_added, slsk_username)
                     VALUES ('tf:cccccccccccc', 'textfile', 'album', 'E - F', 'E', 'F',
                         'downloading', '2026-12-07T00:00:00Z', 'peer')",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO album_files (source_id, slsk_username, filename, size, extension,
                         status, date_queued, date_downloaded, local_path)
                     VALUES ('tf:cccccccccccc', 'peer', '@@peer\\F\\01.flac', 101, 'flac',
                         'queued', '2026-12-07T00:00:00Z', NULL, NULL),
                            ('tf:cccccccccccc', 'peer', '@@peer\\F\\02.flac', 202, 'flac',
                         'downloaded', '2026-12-07T00:00:01Z', '2026-12-07T01:00:00Z',
                         '/staging/F/02.flac'),
                            ('tf:cccccccccccc', 'peer', '@@peer\\F\\03.flac', 303, 'flac',
                         'failed', '2026-12-07T00:00:02Z', NULL, NULL)",
                    [],
                )?;
                Ok::<_, AppDbError>(())
            })
            .expect("seed v3 rows");
            v3.close().expect("close v3 db");
        }

        let upgraded = AppDb::open(&db_path, &[core_migrations(), sync_migrations()])
            .expect("upgrade to the latest sync version");
        type AlbumFileRow = (
            String,
            String,
            String,
            i64,
            String,
            String,
            String,
            Option<String>,
            Option<String>,
            i64,
            Option<String>,
        );
        let (version, rows): (i64, Vec<AlbumFileRow>) = upgraded
            .read(|conn| {
                let version = conn.query_row(
                    "SELECT MAX(version) FROM schema_migrations WHERE scope = ?1",
                    [SYNC_SCOPE],
                    |row| row.get(0),
                )?;
                let mut stmt = conn.prepare(
                    "SELECT source_id, slsk_username, filename, size, extension, status,
                            date_queued, date_downloaded, local_path, retry_count, date_failed
                     FROM album_files ORDER BY id",
                )?;
                let rows = stmt
                    .query_map([], |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                            row.get(6)?,
                            row.get(7)?,
                            row.get(8)?,
                            row.get(9)?,
                            row.get(10)?,
                        ))
                    })?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok::<_, AppDbError>((version, rows))
            })
            .expect("read upgraded rows");
        assert_eq!(version, SYNC_SCHEMA_V4);
        let row = |file: &str, size: i64, status: &str, queued: &str, done: Option<&str>| {
            (
                "tf:cccccccccccc".to_string(),
                "peer".to_string(),
                format!("@@peer\\F\\{file}"),
                size,
                "flac".to_string(),
                status.to_string(),
                queued.to_string(),
                done.map(String::from),
                done.map(|_| format!("/staging/F/{file}")),
                0,
                None,
            )
        };
        assert_eq!(
            rows,
            vec![
                row("01.flac", 101, "queued", "2026-12-07T00:00:00Z", None),
                row(
                    "02.flac",
                    202,
                    "downloaded",
                    "2026-12-07T00:00:01Z",
                    Some("2026-12-07T01:00:00Z")
                ),
                row("03.flac", 303, "failed", "2026-12-07T00:00:02Z", None),
            ]
        );

        let negative_count = upgraded.transaction(|tx| {
            tx.execute("UPDATE album_files SET retry_count = -1", [])?;
            Ok::<_, AppDbError>(())
        });
        assert!(
            negative_count.is_err(),
            "a negative retry count must fail the CHECK constraint"
        );
        upgraded.close().expect("close upgraded db");
    }

    /// INTERROGATE: upgrade a copy of a real-shaped v3 database, then open it as an older build.
    #[test]
    fn interrogate_real_shaped_v3_copy_upgrades_and_older_build_refuses() {
        const V3_ONLY: &[Migration] = &[
            Migration::sql(SYNC_SCHEMA_V1, SYNC_V1_SQL),
            Migration::sql(SYNC_SCHEMA_V2, SYNC_V2_SQL),
            Migration::sql(SYNC_SCHEMA_V3, SYNC_V3_SQL),
        ];
        let Ok(path) = std::env::var("INTERROGATE_V3_DB") else {
            eprintln!("INTERROGATE_V3_DB not set, skipped");
            return;
        };
        let path = std::path::PathBuf::from(path);
        let dump = |db: &AppDb| -> Vec<String> {
            db.read(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT id || '|' || source_id || '|' || slsk_username || '|' || filename || '|' || size
                        || '|' || extension || '|' || status || '|' || date_queued || '|'
                        || COALESCE(date_downloaded, 'NULL') || '|' || COALESCE(local_path, 'NULL')
                     FROM album_files ORDER BY id",
                )?;
                let rows = stmt
                    .query_map([], |row| row.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok::<_, AppDbError>(rows)
            })
            .expect("dump")
        };
        let before = {
            let v3 = AppDb::open(&path, &[core_migrations(), MigrationSet::new(SYNC_SCOPE, V3_ONLY)])
                .expect("open at v3");
            let rows = dump(&v3);
            v3.close().expect("close");
            rows
        };
        let upgraded = AppDb::open(&path, &[core_migrations(), sync_migrations()]).expect("upgrade");
        let after = dump(&upgraded);
        let (version, new_cols, fk): (i64, Vec<(i64, Option<String>)>, i64) = upgraded
            .read(|conn| {
                let version = conn.query_row(
                    "SELECT MAX(version) FROM schema_migrations WHERE scope = ?1",
                    [SYNC_SCOPE],
                    |row| row.get(0),
                )?;
                let mut stmt = conn.prepare("SELECT retry_count, date_failed FROM album_files ORDER BY id")?;
                let cols = stmt
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                    .collect::<Result<Vec<_>, _>>()?;
                let fk: i64 = conn.query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |r| r.get(0))?;
                Ok::<_, AppDbError>((version, cols, fk))
            })
            .expect("read");
        upgraded.close().expect("close");
        eprintln!("rows before={} after={} equal={} version={version} new_cols={new_cols:?} fk_violations={fk}",
            before.len(), after.len(), before == after);
        assert_eq!(before, after);
        assert_eq!(version, SYNC_SCHEMA_V4);
        assert!(new_cols.iter().all(|(count, failed)| *count == 0 && failed.is_none()));

        let older = AppDb::open(&path, &[core_migrations(), MigrationSet::new(SYNC_SCOPE, V3_ONLY)]);
        match older {
            Ok(db) => {
                db.close().expect("close");
                panic!("an older build opened the v4 database");
            }
            Err(err) => eprintln!("older build refused: {err}"),
        }
    }
}
