//! `reset_engine_data` on synthetic fixtures: what it deletes and what it keeps.
//!
//! Every test builds its fixture with the legacy fixture builder in a `tempfile` folder and calls
//! `reset_engine_data` the way the shell does. None reads the owner's files. The refusal while an
//! app instance runs belongs to the shell, so `webapp/src-tauri/tests/reset_engine_data_cli.rs`
//! tests it.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use rusqlite::types::Value;
use soulsync_core::app_db::{AppDb, AppDbError};
use soulsync_core::secrets::FileSecretStore;
use soulsync_core::settings::SettingsStore;
use soulsync_sync::importer::fixture::LegacyFixture;
use soulsync_sync::importer::{
    reset_engine_data, run_import, ImportError, ImportReport, ResetDeps, ResetEngineDataError,
    ResetEngineDataReport,
};
use soulsync_sync::settings::EngineSettings;

const ENGINE_TABLES: [&str; 6] = [
    "sources",
    "songs",
    "source_songs",
    "album_files",
    "delivered_album_files",
    "pipeline_runs",
];

/// A different number of rows in each engine table, so a report that mixes two counts up fails.
const FILLED: ResetEngineDataReport = ResetEngineDataReport {
    rows_deleted: [
        ("sources", 2),
        ("songs", 3),
        ("source_songs", 4),
        ("album_files", 5),
        ("delivered_album_files", 6),
        ("pipeline_runs", 7),
    ],
};

struct Case {
    _tmp: tempfile::TempDir,
    fixture: LegacyFixture,
}

fn standard() -> Case {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (fixture, _) = LegacyFixture::standard(&tmp.path().join("fx"), None).expect("fixture");
    Case { _tmp: tmp, fixture }
}

fn with_app_db<T>(fixture: &LegacyFixture, f: impl FnOnce(&Arc<AppDb>) -> T) -> T {
    let db = fixture.open_app_db().expect("open app db");
    let value = f(&db);
    db.close().expect("close app db");
    value
}

fn engine_settings(fixture: &LegacyFixture, db: &Arc<AppDb>) -> EngineSettings {
    let secrets = Arc::new(FileSecretStore::new(fixture.app_paths(true).secrets_path()));
    EngineSettings::new(SettingsStore::new(Arc::clone(db)), secrets)
}

fn execute(db: &AppDb, sql: &str) {
    db.transaction(|tx| tx.execute_batch(sql).map_err(AppDbError::from))
        .unwrap_or_else(|err| panic!("{err}: {sql}"));
}

/// Rows in every engine table, as many per table as [`FILLED`] says, with delivery records that
/// point at `files` rows, and the built-in engine on.
fn fill_engine_data(fixture: &LegacyFixture) {
    with_app_db(fixture, |db| {
        execute(
            db,
            "INSERT INTO files (file_id, abs_path, inode, size_bytes, mtime_ns, last_seen_at)
             VALUES (101, '/fixture/one.mp3', 1, 10, 1, '2026-12-01'),
                    (102, '/fixture/two.mp3', 2, 20, 2, '2026-12-01');

             INSERT INTO sources (id, type, name, folder_name, folder_key, date_added)
             VALUES (1, 'youtube', 'A', 'A', 'a', '2026-12-01'),
                    (2, 'discogs', 'B', 'B', 'b', '2026-12-01');

             INSERT INTO songs (source_id, raw_title, artist, title, status, date_added)
             VALUES ('s1', 'r', 'a', 't', 'delivered', '2026-12-01'),
                    ('s2', 'r', 'a', 't', 'queued', '2026-12-01'),
                    ('s3', 'r', 'a', 't', 'new', '2026-12-01');

             INSERT INTO source_songs
                 (song_id, source_pk, status, date_added, delivered_path, delivered_file_id,
                  delivered_size)
             VALUES ('s1', 1, 'delivered', '2026-12-01', '/fixture/one.mp3', 101, 10),
                    ('s1', 2, 'delivered', '2026-12-01', '/fixture/two.mp3', 102, 20),
                    ('s2', 1, 'pending', '2026-12-01', NULL, NULL, NULL),
                    ('s3', 1, 'pending', '2026-12-01', NULL, NULL, NULL);

             INSERT INTO album_files
                 (source_id, slsk_username, filename, size, extension, date_queued)
             VALUES ('s1', 'p', '1.flac', 1, 'flac', '2026-12-01'),
                    ('s1', 'p', '2.flac', 1, 'flac', '2026-12-01'),
                    ('s2', 'p', '3.flac', 1, 'flac', '2026-12-01'),
                    ('s2', 'p', '4.flac', 1, 'flac', '2026-12-01'),
                    ('s3', 'p', '5.flac', 1, 'flac', '2026-12-01');

             INSERT INTO delivered_album_files (song_id, source_pk, file_id, rel_in_album)
             VALUES ('s1', 1, 101, '1.flac'), ('s1', 1, 102, '2.flac'),
                    ('s1', 2, 101, '1.flac'), ('s1', 2, 102, '2.flac'),
                    ('s2', 1, 101, '1.flac'), ('s2', 1, 102, '2.flac');

             INSERT INTO pipeline_runs (run_number, started_at)
             VALUES (1, 't'), (2, 't'), (3, 't'), (4, 't'), (5, 't'), (6, 't'), (7, 't');",
        );
        engine_settings(fixture, db)
            .set_built_in_engine(true)
            .expect("turn the engine on");
    });
}

/// Run the reset as the shell does.
fn reset(fixture: &LegacyFixture) -> Result<ResetEngineDataReport, ResetEngineDataError> {
    with_app_db(fixture, |db| {
        reset_engine_data(ResetDeps {
            db: Arc::clone(db),
            settings: SettingsStore::new(Arc::clone(db)),
            secrets: Arc::new(FileSecretStore::new(fixture.app_paths(true).secrets_path())),
        })
    })
}

fn engine_row_counts(fixture: &LegacyFixture) -> [usize; 6] {
    with_app_db(fixture, |db| {
        ENGINE_TABLES.map(|table| {
            db.read(|conn| {
                conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(AppDbError::from)
            })
            .map(|count| usize::try_from(count).expect("row count"))
            .expect("count rows")
        })
    })
}

fn built_in_engine(fixture: &LegacyFixture) -> bool {
    with_app_db(fixture, |db| {
        engine_settings(fixture, db)
            .load()
            .expect("engine settings")
            .built_in_engine
    })
}

#[test]
fn a_reset_empties_every_engine_table_and_turns_the_built_in_engine_off() {
    let case = standard();
    let fixture = &case.fixture;
    fill_engine_data(fixture);
    assert_eq!(engine_row_counts(fixture), [2, 3, 4, 5, 6, 7]);
    assert!(built_in_engine(fixture));

    let report = reset(fixture).expect("reset");

    assert_eq!(report, FILLED);
    assert_eq!(engine_row_counts(fixture), [0; 6]);
    assert!(!built_in_engine(fixture));
}

/// Every row of every app database table outside the engine tables, without the switch's own row.
fn kept_rows(fixture: &LegacyFixture) -> BTreeMap<String, Vec<String>> {
    with_app_db(fixture, |db| {
        db.read(|conn| {
            let tables = conn
                .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            let mut kept = BTreeMap::new();
            for table in tables {
                if ENGINE_TABLES.contains(&table.as_str()) {
                    continue;
                }
                let only_other_settings = if table == "settings" {
                    " WHERE key <> 'engine.built_in_engine'"
                } else {
                    ""
                };
                let mut stmt =
                    conn.prepare(&format!("SELECT * FROM {table}{only_other_settings}"))?;
                let columns = stmt.column_count();
                let mut rows = stmt
                    .query_map([], |row| {
                        (0..columns)
                            .map(|column| row.get::<_, Value>(column))
                            .collect::<Result<Vec<_>, _>>()
                            .map(|values| format!("{values:?}"))
                    })?
                    .collect::<Result<Vec<_>, _>>()?;
                rows.sort();
                kept.insert(table, rows);
            }
            Ok::<_, AppDbError>(kept)
        })
        .expect("read kept rows")
    })
}

/// Bytes and modified time of every file of the fixture except the open app database's own three.
fn files_on_disk(fixture: &LegacyFixture) -> BTreeMap<PathBuf, (Vec<u8>, SystemTime)> {
    fn walk(dir: &Path, out: &mut BTreeMap<PathBuf, (Vec<u8>, SystemTime)>) {
        for entry in fs::read_dir(dir).expect("read dir") {
            let path = entry.expect("dir entry").path();
            if path.is_dir() {
                walk(&path, out);
            } else {
                let bytes = fs::read(&path).expect("read file");
                let modified = fs::metadata(&path)
                    .and_then(|metadata| metadata.modified())
                    .expect("modified time");
                out.insert(path, (bytes, modified));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(&fixture.layout().folder, &mut out);
    let app_db = fixture.app_paths(true).app_db_path();
    for suffix in ["", "-wal", "-shm"] {
        out.remove(&PathBuf::from(format!("{}{suffix}", app_db.display())));
    }
    out
}

#[test]
fn a_reset_keeps_library_files_tags_analysis_other_settings_secrets_songs_db_and_backups() {
    let case = standard();
    let fixture = &case.fixture;
    let layout = fixture.layout();
    fill_engine_data(fixture);
    with_app_db(fixture, |db| {
        execute(
            db,
            "INSERT INTO tags (tag_id, name, name_key, created_at, colour)
             VALUES (1, 'Warm up', 'warm up', '2026-12-01', '#ff0000');
             INSERT INTO file_tags (file_id, tag_id, added_at) VALUES (101, 1, '2026-12-01');
             INSERT INTO settings (key, value, updated_at)
             VALUES ('engine.scheduled_time', '04:30', '2026-12-01'),
                    ('engine.download_dir', '/fixture/downloads', '2026-12-01');",
        );
        engine_settings(fixture, db)
            .set_soulseek_credentials("fixture-user", "fixture-password")
            .expect("write the secret file");
    });
    let backups = layout.folder.join("backups");
    fs::create_dir_all(&backups).expect("backups folder");
    fs::copy(&layout.songs_db, backups.join("step1-songs.db")).expect("songs.db backup");
    fs::copy(
        fixture.app_paths(true).app_db_path(),
        layout.data_folder.join("library.db.backup"),
    )
    .expect("app database backup");

    let rows_before = kept_rows(fixture);
    let files_before = files_on_disk(fixture);
    for table in ["files", "tags", "file_tags", "analysis", "settings"] {
        assert!(!rows_before[table].is_empty(), "{table} has no row to keep");
    }
    assert!(rows_before["settings"]
        .iter()
        .any(|row| row.contains("library.dest_root")));
    for path in [
        fixture.app_paths(true).secrets_path(),
        layout.songs_db.clone(),
        layout
            .dest_root
            .join("Chill/Fixture Artist - delivered.mp3"),
        backups.join("step1-songs.db"),
        layout.data_folder.join("library.db.backup"),
    ] {
        assert!(
            files_before.contains_key(&path),
            "{} missing",
            path.display()
        );
    }

    assert_eq!(reset(fixture).expect("reset"), FILLED);

    assert_eq!(kept_rows(fixture), rows_before);
    assert_eq!(files_on_disk(fixture), files_before);
}

fn import(fixture: &LegacyFixture) -> Result<ImportReport, ImportError> {
    run_import(fixture.import_options(), fixture.import_deps())
}

#[test]
fn an_import_refused_for_engine_data_succeeds_after_a_reset() {
    let case = standard();
    let fixture = &case.fixture;
    fill_engine_data(fixture);
    let refusal = import(fixture).expect_err("the engine tables hold rows");
    assert!(
        matches!(refusal, ImportError::EngineTablesNotEmpty { .. }),
        "{refusal}"
    );

    reset(fixture).expect("reset");

    import(fixture).expect("import after the reset");
}

#[test]
fn a_reset_of_empty_engine_tables_reports_zero_rows() {
    let case = standard();

    let report = reset(&case.fixture).expect("reset");

    assert_eq!(report, ResetEngineDataReport::default());
    assert!(!built_in_engine(&case.fixture));
}

#[test]
fn a_reset_that_fails_while_deleting_keeps_every_row_and_the_switch() {
    let case = standard();
    let fixture = &case.fixture;
    fill_engine_data(fixture);
    // `pipeline_runs` is deleted last, so every other delete has run when this one fails.
    with_app_db(fixture, |db| {
        execute(
            db,
            "CREATE TRIGGER fail_reset BEFORE DELETE ON pipeline_runs
             BEGIN SELECT RAISE(ABORT, 'fixture failure'); END;",
        );
    });

    let err = reset(fixture).expect_err("the delete fails");

    assert!(matches!(err, ResetEngineDataError::Db(_)), "{err}");
    assert_eq!(engine_row_counts(fixture), [2, 3, 4, 5, 6, 7]);
    assert!(built_in_engine(fixture));
}

#[test]
fn a_second_reset_turns_the_switch_off_when_the_first_could_not() {
    let case = standard();
    let fixture = &case.fixture;
    fill_engine_data(fixture);
    with_app_db(fixture, |db| {
        execute(
            db,
            "CREATE TRIGGER fail_switch BEFORE UPDATE ON settings
             WHEN NEW.key = 'engine.built_in_engine'
             BEGIN SELECT RAISE(ABORT, 'fixture failure'); END;",
        );
    });
    let err = reset(fixture).expect_err("the switch write fails");
    assert!(matches!(err, ResetEngineDataError::Settings(_)), "{err}");
    assert!(built_in_engine(fixture));
    with_app_db(fixture, |db| execute(db, "DROP TRIGGER fail_switch;"));

    let report = reset(fixture).expect("second reset");

    assert_eq!(report, ResetEngineDataReport::default());
    assert_eq!(engine_row_counts(fixture), [0; 6]);
    assert!(!built_in_engine(fixture));
}
