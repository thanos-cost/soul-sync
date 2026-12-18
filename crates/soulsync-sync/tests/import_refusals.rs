//! `run_import` on synthetic fixtures: the order of a run and every refusal.
//!
//! Every test builds its fixture with the legacy fixture builder in a `tempfile` folder and calls
//! `run_import` the way the shell does. None reads the owner's files.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use rusqlite::OptionalExtension;
use soulsync_core::app_db::AppDbError;
use soulsync_core::dest_sentinel;
use soulsync_core::settings::SettingsStore;
use soulsync_sync::importer::fixture::{FixtureEnv, LegacyFixture, FIXTURE_SECRET_VALUES};
use soulsync_sync::importer::{
    run_import, DestCheck, ImportError, ImportOptions, ImportReport, RootsMigrationState,
    SongsDbJournal,
};
use soulsync_sync::settings::EngineSettings;
use soulsync_test_support::capture_tracing;

const ENGINE_TABLES: [&str; 6] = [
    "sources",
    "songs",
    "source_songs",
    "album_files",
    "delivered_album_files",
    "pipeline_runs",
];

struct Case {
    _tmp: tempfile::TempDir,
    fixture: LegacyFixture,
}

fn standard() -> Case {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (fixture, _) = LegacyFixture::standard(&tmp.path().join("fx"), None).expect("fixture");
    Case { _tmp: tmp, fixture }
}

/// Run the import as the shell does.
fn import_with(
    fixture: &LegacyFixture,
    options: ImportOptions,
) -> Result<ImportReport, ImportError> {
    run_import(options, fixture.import_deps())
}

fn import(fixture: &LegacyFixture) -> Result<ImportReport, ImportError> {
    import_with(fixture, fixture.import_options())
}

/// The bytes of the data folder's app database and secret file.
#[derive(Debug, PartialEq, Eq)]
struct DataFolderBytes {
    library_db: Option<Vec<u8>>,
    secrets: Option<Vec<u8>>,
}

fn data_folder_bytes(fixture: &LegacyFixture) -> DataFolderBytes {
    let paths = fixture.app_paths(true);
    DataFolderBytes {
        library_db: fs::read(paths.app_db_path()).ok(),
        secrets: fs::read(paths.secrets_path()).ok(),
    }
}

/// The bytes and modified time of the fixture `songs.db`.
#[derive(Debug, PartialEq, Eq)]
struct SongsDbState {
    bytes: Vec<u8>,
    modified: SystemTime,
}

fn songs_db_state(fixture: &LegacyFixture) -> SongsDbState {
    let path = &fixture.layout().songs_db;
    SongsDbState {
        bytes: fs::read(path).expect("read songs.db"),
        modified: fs::metadata(path)
            .and_then(|m| m.modified())
            .expect("songs.db mtime"),
    }
}

fn assert_songs_db_untouched(fixture: &LegacyFixture, before: &SongsDbState) {
    assert_eq!(&songs_db_state(fixture), before, "songs.db changed");
    let songs_db = &fixture.layout().songs_db;
    for suffix in ["-journal", "-wal", "-shm"] {
        let side = PathBuf::from(format!("{}{suffix}", songs_db.display()));
        assert!(!side.exists(), "{} appeared", side.display());
    }
}

/// Run `run` and assert it refused before writing: the app database, the secret file and
/// `songs.db` keep their bytes.
fn assert_refused_without_write(
    fixture: &LegacyFixture,
    run: impl FnOnce() -> Result<ImportReport, ImportError>,
) -> ImportError {
    let data_before = data_folder_bytes(fixture);
    let songs_before = songs_db_state(fixture);
    let err = run().expect_err("import should refuse");
    assert_eq!(
        data_folder_bytes(fixture),
        data_before,
        "data folder changed: {err}"
    );
    assert_songs_db_untouched(fixture, &songs_before);
    err
}

/// What a refusal after the roots migration may not change: every `settings` row, every engine
/// row count and the secret file's bytes. Opening the app database rewrites its header, so these
/// refusals compare contents, not file bytes.
#[derive(Debug, PartialEq, Eq)]
struct DataFolderContents {
    settings: Vec<(String, String)>,
    engine_rows: Vec<(&'static str, i64)>,
    secrets: Option<Vec<u8>>,
}

fn data_folder_contents(fixture: &LegacyFixture) -> DataFolderContents {
    let db = fixture.open_app_db().expect("open app db");
    let settings = db
        .read(|conn| {
            let mut stmt = conn.prepare("SELECT key, value FROM settings ORDER BY key")?;
            let rows = stmt
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<Result<Vec<_>, _>>();
            rows.map_err(AppDbError::from)
        })
        .expect("read settings");
    db.close().expect("close");
    DataFolderContents {
        settings,
        engine_rows: engine_row_counts(fixture),
        secrets: fs::read(fixture.app_paths(true).secrets_path()).ok(),
    }
}

/// Run `run` and assert it refused after the roots migration had already run, changing no
/// setting, no engine row, the secret file and `songs.db`.
fn assert_refused_after_roots_migration(
    fixture: &LegacyFixture,
    run: impl FnOnce() -> Result<ImportReport, ImportError>,
) -> ImportError {
    let contents_before = data_folder_contents(fixture);
    let songs_before = songs_db_state(fixture);
    let err = run().expect_err("import should refuse");
    assert_eq!(
        data_folder_contents(fixture),
        contents_before,
        "data folder changed: {err}"
    );
    assert_songs_db_untouched(fixture, &songs_before);
    err
}

fn engine_row_counts(fixture: &LegacyFixture) -> Vec<(&'static str, i64)> {
    let db = fixture.open_app_db().expect("open app db");
    let counts = db
        .read(|conn| {
            ENGINE_TABLES
                .iter()
                .map(|table| {
                    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                        row.get(0)
                    })
                    .map(|count| (*table, count))
                })
                .collect::<Result<Vec<_>, _>>()
                .map_err(AppDbError::from)
        })
        .expect("count rows");
    db.close().expect("close");
    counts
}

fn built_in_engine(fixture: &LegacyFixture) -> bool {
    let db = fixture.open_app_db().expect("open app db");
    let deps = fixture.import_deps();
    let on = EngineSettings::new(
        SettingsStore::new(Arc::clone(&db)),
        Arc::clone(&deps.secrets),
    )
    .load()
    .expect("engine settings")
    .built_in_engine;
    db.close().expect("close");
    on
}

fn write_sentinel(dir: &Path, uuid: &str) {
    fs::write(
        dir.join(dest_sentinel::SENTINEL_FILENAME),
        format!("{{\"volume_uuid\": \"{uuid}\", \"created_at\": \"2026-12-01T00:00:00Z\"}}"),
    )
    .expect("write sentinel");
}

#[test]
fn a_full_run_on_the_standard_fixture_imports_its_rows_turns_on_the_engine_and_succeeds() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (fixture, counts) = LegacyFixture::standard(&tmp.path().join("fx"), None).expect("fixture");
    let fixture = &fixture;
    let songs_before = songs_db_state(fixture);

    let report = import(fixture).expect("import succeeds");

    assert_eq!(report.roots_migration, RootsMigrationState::AlreadyRan);
    assert_eq!(
        (
            report.sources,
            report.songs,
            report.memberships,
            report.album_files,
            report.pipeline_runs
        ),
        (
            counts.sources,
            counts.songs,
            counts.memberships,
            counts.album_audio_files,
            counts.pipeline_runs
        )
    );
    assert_eq!(report.warnings.len(), counts.missing_text_files);
    assert_eq!(report.unmatched_deliveries.len(), counts.moved_tracks);
    assert!(report.secrets_set.anthropic_api_key && !report.secrets_set.slsk_username);
    assert!(report.engine_settings_set.built_in_engine);
    assert!(built_in_engine(fixture));
    assert_songs_db_untouched(fixture, &songs_before);

    // A second run finds the engine tables full and refuses without a write.
    let rows_before = engine_row_counts(fixture);
    let err = import(fixture).expect_err("second import refused");
    assert!(
        matches!(err, ImportError::EngineTablesNotEmpty { .. }),
        "{err:?}"
    );
    assert_eq!(engine_row_counts(fixture), rows_before);
    assert_songs_db_untouched(fixture, &songs_before);
}

/// A data folder the app has launched on holds `library.roots_migrated = 1`, because the app's
/// launch runs the roots migration before any setting is saved. The verify skill's migration
/// safety guard refuses a data folder with `files` rows and no marker.
#[test]
fn the_standard_fixture_data_folder_holds_the_roots_migrated_marker_a_launched_app_writes() {
    let case = standard();
    let db = case.fixture.open_app_db().expect("open app db");
    let marker: Option<String> = db
        .read(|conn| {
            conn.query_row(
                "SELECT value FROM settings WHERE key = 'library.roots_migrated'",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(AppDbError::from)
        })
        .expect("read marker");
    db.close().expect("close");
    assert_eq!(marker.as_deref(), Some("1"));
}

#[test]
fn an_unsupported_songs_db_version_is_refused_before_any_write() {
    let case = standard();
    case.fixture.set_user_version(1).expect("set version");
    let err = assert_refused_without_write(&case.fixture, || import(&case.fixture));
    assert!(
        matches!(err, ImportError::UnsupportedSongsDbVersion { found: 1, .. }),
        "{err:?}"
    );
}

/// A read-only connection to a WAL-mode database creates `-wal` and `-shm` files beside it, so
/// the importer refuses a `songs.db` that is not in DELETE mode before it opens the file.
#[test]
fn a_songs_db_in_wal_mode_is_refused_before_it_is_opened() {
    let case = standard();
    let songs_db = &case.fixture.layout().songs_db;
    {
        let conn = rusqlite::Connection::open(songs_db).expect("open songs.db");
        let mode: String = conn
            .query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
            .expect("set WAL mode");
        assert_eq!(mode, "wal");
    }
    for suffix in ["-wal", "-shm"] {
        assert!(!PathBuf::from(format!("{}{suffix}", songs_db.display())).exists());
    }

    let err = assert_refused_without_write(&case.fixture, || import(&case.fixture));
    assert!(
        matches!(
            err,
            ImportError::SongsDbNotDeleteMode {
                journal: SongsDbJournal::Wal,
                ..
            }
        ),
        "{err:?}"
    );
    assert!(err.to_string().contains("journal mode wal"), "{err}");

    // File format bytes SQLite does not define are refused the same way, naming both bytes.
    let mut bytes = fs::read(songs_db).expect("read songs.db");
    bytes[18] = 3;
    bytes[19] = 3;
    fs::write(songs_db, &bytes).expect("write songs.db");
    let err = assert_refused_without_write(&case.fixture, || import(&case.fixture));
    assert!(
        matches!(
            err,
            ImportError::SongsDbNotDeleteMode {
                journal: SongsDbJournal::UnknownFormat { write: 3, read: 3 },
                ..
            }
        ),
        "{err:?}"
    );
}

#[test]
fn a_songs_db_that_cannot_be_opened_is_refused_before_any_write() {
    let case = standard();
    let fixture = &case.fixture;

    let mut missing = fixture.import_options();
    missing.songs_db = fixture.layout().repo_data_dir.join("absent.db");
    let err = assert_refused_without_write(fixture, || import_with(fixture, missing));
    assert!(matches!(err, ImportError::SongsDbOpen { .. }), "{err:?}");
    assert!(!fixture.layout().repo_data_dir.join("absent.db").exists());

    let garbage = fixture.layout().repo_data_dir.join("garbage.db");
    fs::write(&garbage, vec![7u8; 4096]).expect("write garbage");
    let mut not_sqlite = fixture.import_options();
    not_sqlite.songs_db = garbage.clone();
    let err = assert_refused_without_write(fixture, || import_with(fixture, not_sqlite));
    assert!(matches!(err, ImportError::SongsDbOpen { .. }), "{err:?}");
    assert_eq!(fs::read(&garbage).expect("read garbage"), vec![7u8; 4096]);
}

#[test]
fn a_missing_dest_sentinel_is_refused_before_the_roots_migration() {
    let case = standard();
    let fixture = &case.fixture;
    fs::remove_file(
        fixture
            .layout()
            .dest_root
            .join(dest_sentinel::SENTINEL_FILENAME),
    )
    .expect("remove sentinel");
    let err = assert_refused_without_write(fixture, || import(fixture));
    assert!(
        matches!(
            err,
            ImportError::DestUnavailable {
                check: DestCheck::BeforeRootsMigration,
                ..
            }
        ),
        "{err:?}"
    );

    // On a fresh data folder the roots migration would record the dest root without its
    // identifier; the refusal comes first, so no app database is even created.
    let tmp = tempfile::tempdir().expect("tempdir");
    let fresh = LegacyFixture::create(&tmp.path().join("fx"), None).expect("fixture");
    fresh.write_env(&fresh.standard_env()).expect("env");
    fresh.write_spotify_cache().expect("cache");
    fs::remove_file(
        fresh
            .layout()
            .dest_root
            .join(dest_sentinel::SENTINEL_FILENAME),
    )
    .expect("remove sentinel");
    let err = import(&fresh).expect_err("refused");
    assert!(
        matches!(
            err,
            ImportError::DestUnavailable {
                check: DestCheck::BeforeRootsMigration,
                ..
            }
        ),
        "{err:?}"
    );
    assert!(!fresh.app_paths(true).app_db_path().exists());
}

#[test]
fn a_dest_root_that_is_not_dest_available_after_the_roots_migration_is_refused() {
    let case = standard();
    let fixture = &case.fixture;
    // The sentinel is readable but carries another identifier than the settings store records.
    let sentinel = fixture
        .layout()
        .dest_root
        .join(dest_sentinel::SENTINEL_FILENAME);
    fs::remove_file(&sentinel).expect("remove sentinel");
    write_sentinel(
        &fixture.layout().dest_root,
        "00000000-0000-4000-8000-00000000abcd",
    );
    let err = assert_refused_after_roots_migration(fixture, || import(fixture));
    assert!(
        matches!(
            err,
            ImportError::DestUnavailable {
                check: DestCheck::AfterRootsMigration,
                ..
            }
        ),
        "{err:?}"
    );
}

#[test]
fn a_dest_dir_or_share_dir_that_differs_from_the_migrated_roots_is_refused_with_both_pairs() {
    let case = standard();
    let fixture = &case.fixture;
    let layout = fixture.layout().clone();
    let other_dest = layout.folder.join("elsewhere/Sync");
    fs::create_dir_all(&other_dest).expect("mkdir");
    write_sentinel(&other_dest, "00000000-0000-4000-8000-0000000000ee");

    for (env_dest, env_share) in [
        (other_dest.clone(), layout.share_root.clone()),
        (layout.dest_root.clone(), layout.folder.join("elsewhere")),
    ] {
        fixture
            .write_env(&FixtureEnv {
                dest_dir: Some(env_dest.clone()),
                share_dir: Some(env_share.clone()),
                ..fixture.standard_env()
            })
            .expect("env");
        let err = assert_refused_after_roots_migration(fixture, || import(fixture));
        match err {
            ImportError::LibraryRootsMismatch {
                env_dest: got_env_dest,
                env_share: got_env_share,
                settings_dest,
                settings_share,
            } => {
                assert_eq!(got_env_dest, env_dest);
                assert_eq!(got_env_share, env_share);
                assert_eq!(settings_dest, Some(layout.dest_root.clone()));
                assert_eq!(settings_share, Some(layout.share_root.clone()));
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}

#[test]
fn library_roots_left_unset_by_the_roots_migration_count_as_a_mismatch() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let fixture = LegacyFixture::create(&tmp.path().join("fx"), None).expect("fixture");
    fixture.write_env(&fixture.standard_env()).expect("env");
    fixture.write_spotify_cache().expect("cache");
    // A fresh data folder: no config.json and no files rows, so the migration leaves both unset.
    let err = import(&fixture).expect_err("refused");
    match err {
        ImportError::LibraryRootsMismatch {
            settings_dest,
            settings_share,
            ..
        } => {
            assert_eq!(settings_dest, None);
            assert_eq!(settings_share, None);
        }
        other => panic!("unexpected {other:?}"),
    }
    let db = fixture.open_app_db().expect("open app db");
    let roots = SettingsStore::new(Arc::clone(&db))
        .library_roots()
        .expect("roots");
    db.close().expect("close");
    assert!(roots.is_empty());
}

#[test]
fn engine_tables_that_hold_rows_are_refused_before_any_engine_write() {
    for (table, insert) in [
        (
            "sources",
            "INSERT INTO sources (id, type, name, folder_name, folder_key, date_added)
             VALUES (40, 'youtube', 'Test', 'Test', 'test', '2026-12-01T00:00:00Z')",
        ),
        (
            "pipeline_runs",
            "INSERT INTO pipeline_runs (run_number, started_at, status)
             VALUES (1, '2026-12-01T00:00:00Z', 'completed')",
        ),
    ] {
        let tmp = tempfile::tempdir().expect("tempdir");
        let fixture = LegacyFixture::create(&tmp.path().join("fx"), None).expect("fixture");
        fixture.write_env(&fixture.standard_env()).expect("env");
        fixture.write_spotify_cache().expect("cache");
        fixture
            .prepare_data_folder_with(|db| {
                db.transaction(|tx| tx.execute(insert, []).map(|_| ()).map_err(AppDbError::from))
            })
            .expect("prepare");
        let err = assert_refused_after_roots_migration(&fixture, || import(&fixture));
        match err {
            ImportError::EngineTablesNotEmpty { tables } => assert_eq!(tables, vec![(table, 1)]),
            other => panic!("unexpected {other:?}"),
        }
    }
}

#[test]
fn a_missing_dest_dir_share_dir_or_download_dir_is_refused_before_any_write() {
    let case = standard();
    let fixture = &case.fixture;
    let full = fixture.standard_env();
    for (key, env) in [
        (
            "DEST_DIR",
            FixtureEnv {
                dest_dir: None,
                ..full.clone()
            },
        ),
        (
            "SHARE_DIR",
            FixtureEnv {
                share_dir: None,
                ..full.clone()
            },
        ),
        (
            "DOWNLOAD_DIR",
            FixtureEnv {
                download_dir: None,
                ..full.clone()
            },
        ),
    ] {
        fixture.write_env(&env).expect("env");
        let err = assert_refused_without_write(fixture, || import(fixture));
        assert!(
            matches!(err, ImportError::MissingEnvPath { key: got } if got == key),
            "{key}: {err:?}"
        );
    }
}

#[test]
fn a_songs_db_value_outside_the_sync_schema_is_refused_before_any_engine_row() {
    let case = standard();
    let fixture = &case.fixture;
    fixture
        .set_raw_song_status("yt:status-new", "parked")
        .expect("raw status");
    let songs_before = songs_db_state(fixture);
    let err = import(fixture).expect_err("refused");
    match err {
        ImportError::UnknownLegacyValue {
            table,
            column,
            value,
        } => {
            assert_eq!(
                (table, column, value.as_str()),
                ("songs", "status", "parked")
            );
        }
        other => panic!("unexpected {other:?}"),
    }
    assert!(engine_row_counts(fixture)
        .iter()
        .all(|(_, count)| *count == 0));
    assert!(!built_in_engine(fixture));
    assert_songs_db_untouched(fixture, &songs_before);
}

fn assert_holds_no_secret(text: &str) {
    for secret in FIXTURE_SECRET_VALUES {
        assert!(!text.contains(secret), "secret leaked into {text:?}");
    }
}

#[test]
fn no_fixture_secret_reaches_the_report_an_error_or_a_log_line() {
    let case = standard();
    let fixture = &case.fixture;
    fixture
        .write_env(&FixtureEnv {
            soulseek_credentials: true,
            ..fixture.standard_env()
        })
        .expect("env");

    let (result, lines) = capture_tracing(|| import(fixture));
    let report = result.expect("import succeeds");
    assert!(!lines.is_empty(), "captured no log line");
    assert!(
        lines.iter().any(|line| line.contains("import finished")),
        "{lines:?}"
    );
    for line in &lines {
        assert_holds_no_secret(line);
    }
    assert_holds_no_secret(&report.to_string());
    assert_holds_no_secret(&format!("{report:?}"));

    // A refusal, and an `.env` error on a line that holds a secret.
    fixture.set_user_version(1).expect("set version");
    let (result, lines) = capture_tracing(|| import(fixture));
    let err = result.expect_err("refused");
    assert!(
        matches!(err, ImportError::UnsupportedSongsDbVersion { found: 1, .. }),
        "{err:?}"
    );
    assert!(!lines.is_empty(), "captured no log line");
    for line in &lines {
        assert_holds_no_secret(line);
    }
    assert_holds_no_secret(&err.to_string());

    let env_text = fs::read_to_string(&fixture.layout().env_file).expect("read env");
    let broken = env_text.replace(
        &format!(
            "SLSK_PASSWORD=\"{}\"",
            soulsync_sync::importer::fixture::FIXTURE_SLSK_PASSWORD
        ),
        &format!(
            "SLSK_PASSWORD=\"{}",
            soulsync_sync::importer::fixture::FIXTURE_SLSK_PASSWORD
        ),
    );
    assert_ne!(broken, env_text);
    fs::write(&fixture.layout().env_file, broken).expect("write env");
    let (result, lines) = capture_tracing(|| import(fixture));
    let err = result.expect_err("refused");
    assert!(matches!(err, ImportError::EnvFile(_)), "{err:?}");
    assert!(!lines.is_empty(), "captured no log line");
    for text in lines
        .iter()
        .cloned()
        .chain([err.to_string(), format!("{err:?}")])
    {
        assert_holds_no_secret(&text);
    }
}
