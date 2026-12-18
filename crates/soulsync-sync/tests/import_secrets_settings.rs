//! `run_import`'s secrets and settings stage on synthetic fixtures: the secret file, the engine
//! settings and the built-in engine switch.
//!
//! Every test builds its fixture with the legacy fixture builder in a `tempfile` folder and calls
//! `run_import` the way the shell does. Every secret is a made-up value. None reads the owner's
//! `.env`, `data/.spotify_cache` or any other file of theirs.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;

use rusqlite::types::Value;
use soulsync_core::app_db::{AppDb, AppDbError};
use soulsync_core::secrets::{FileSecretStore, SecretStore, SecretValue, Secrets};
use soulsync_core::settings::SettingsStore;
use soulsync_sync::importer::fixture::{
    FixtureEnv, LegacyFixture, FIXTURE_ANTHROPIC_KEY, FIXTURE_DISCOGS_TOKEN, FIXTURE_SECRET_VALUES,
    FIXTURE_SLSK_PASSWORD, FIXTURE_SLSK_USERNAME, FIXTURE_SPOTIFY_CLIENT_ID,
    FIXTURE_SPOTIFY_CLIENT_SECRET, FIXTURE_SPOTIFY_REFRESH_TOKEN,
};
use soulsync_sync::importer::{run_import, ImportError, ImportReport};
use soulsync_sync::settings::{EngineSettings, ScheduledTime, SlskdApiKey};
use soulsync_test_support::capture_tracing;

/// A made-up slskd API key stored before the import. It meets slskd's key rules.
const KEY_BEFORE_IMPORT: &str = "fixture-old-slskd-key-0123456789";

/// A made-up Soulseek username stored before the import, for an `.env` that holds none.
const USERNAME_BEFORE_IMPORT: &str = "fixture-stored-slsk-user-9a8b";

const ENGINE_TABLES: [&str; 6] = [
    "sources",
    "songs",
    "source_songs",
    "album_files",
    "delivered_album_files",
    "pipeline_runs",
];

/// A trigger that fails the row transaction's last insert, after every other engine row of the
/// transaction was written.
const BREAK_ROW_TRANSACTION: &str =
    "CREATE TRIGGER fixture_break_rows BEFORE INSERT ON delivered_album_files
     BEGIN SELECT RAISE(ABORT, 'fixture: row transaction broken'); END;";

struct Case {
    _tmp: tempfile::TempDir,
    fixture: LegacyFixture,
}

impl Case {
    /// The standard fixture, whose `.env` holds the provider keys and no Soulseek account.
    fn standard() -> Self {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (fixture, _) = LegacyFixture::standard(&tmp.path().join("fx"), None).expect("fixture");
        Self { _tmp: tmp, fixture }
    }

    /// The standard fixture with a Soulseek account in its `.env` as well.
    fn with_every_secret() -> Self {
        let case = Self::standard();
        case.fixture
            .write_env(&FixtureEnv {
                soulseek_credentials: true,
                ..case.fixture.standard_env()
            })
            .expect("env");
        case
    }

    fn secret_store(&self) -> FileSecretStore {
        FileSecretStore::new(self.fixture.app_paths(true).secrets_path())
    }

    fn store_before_import(&self, mutate: impl FnOnce(&mut Secrets)) {
        let mut secrets = Secrets::default();
        mutate(&mut secrets);
        self.secret_store().save(&secrets).expect("save secrets");
    }

    fn import(&self) -> Result<ImportReport, ImportError> {
        run_import(self.fixture.import_options(), self.fixture.import_deps())
    }

    fn stored(&self) -> Secrets {
        self.secret_store().load().expect("load secrets")
    }

    fn with_app_db<T>(&self, f: impl FnOnce(&Arc<AppDb>) -> T) -> T {
        let db = self.fixture.open_app_db().expect("open app db");
        let value = f(&db);
        db.close().expect("close app db");
        value
    }

    fn execute(&self, sql: &str) {
        self.with_app_db(|db| {
            db.transaction(|tx| tx.execute_batch(sql).map_err(AppDbError::from))
                .unwrap_or_else(|err| panic!("{err}: {sql}"));
        });
    }

    fn engine_settings<T>(&self, f: impl FnOnce(&EngineSettings) -> T) -> T {
        self.with_app_db(|db| {
            let secrets: Arc<dyn SecretStore> = Arc::new(self.secret_store());
            f(&EngineSettings::new(
                SettingsStore::new(Arc::clone(db)),
                secrets,
            ))
        })
    }

    fn built_in_engine(&self) -> bool {
        self.engine_settings(|s| s.load().expect("engine settings").built_in_engine)
    }

    fn engine_row_counts(&self) -> Vec<i64> {
        self.with_app_db(|db| {
            db.read(|conn| {
                ENGINE_TABLES
                    .iter()
                    .map(|table| {
                        conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
                    })
                    .collect::<Result<Vec<i64>, _>>()
                    .map_err(AppDbError::from)
            })
            .expect("count rows")
        })
    }

    /// `text` with the fixture folder written as `<fixture>` and the dest sentinel identifier as
    /// `<sentinel>`, so two fixtures compare equal.
    fn normalized(&self, text: &str) -> String {
        text.replace(
            &self.fixture.layout().folder.display().to_string(),
            "<fixture>",
        )
        .replace(self.fixture.sentinel_uuid().as_str(), "<sentinel>")
    }

    /// Every settings row and every engine row as text, normalized by [`Case::normalized`].
    fn database_state(&self) -> Vec<String> {
        self.with_app_db(|db| {
            db.read(|conn| {
                let mut out = Vec::new();
                let queries =
                    std::iter::once("SELECT key, value FROM settings ORDER BY key".to_string())
                        .chain(
                            ENGINE_TABLES
                                .iter()
                                .map(|t| format!("SELECT '{t}', * FROM {t} ORDER BY 2, 3")),
                        );
                for sql in queries {
                    let mut stmt = conn.prepare(&sql)?;
                    let columns = stmt.column_count();
                    let mut rows = stmt.query([])?;
                    while let Some(row) = rows.next()? {
                        let cells = (0..columns)
                            .map(|i| row.get::<_, Value>(i).map(|v| format!("{v:?}")))
                            .collect::<Result<Vec<_>, _>>()?;
                        out.push(self.normalized(&cells.join(" | ")));
                    }
                }
                Ok::<_, AppDbError>(out)
            })
            .expect("read database state")
        })
    }
}

fn secret(raw: &str) -> Option<SecretValue> {
    SecretValue::new(raw)
}

fn exposed(value: &Option<SecretValue>) -> Option<&str> {
    value.as_ref().map(SecretValue::expose)
}

/// Import the fixture with every secret in `.env` and return the report and the secret file.
fn import_every_secret() -> (ImportReport, Secrets) {
    let case = Case::with_every_secret();
    case.store_before_import(|s| s.slskd_api_key = secret(KEY_BEFORE_IMPORT));
    let report = case.import().expect("import succeeds");
    (report, case.stored())
}

// ---------------------------------------------------------------------------
// One test per secret
// ---------------------------------------------------------------------------

#[test]
fn the_soulseek_username_moves_into_the_soulseek_account() {
    let (report, stored) = import_every_secret();
    assert_eq!(exposed(&stored.slsk_username), Some(FIXTURE_SLSK_USERNAME));
    assert!(report.secrets_set.slsk_username);
}

#[test]
fn the_soulseek_password_moves_into_the_soulseek_account() {
    let (report, stored) = import_every_secret();
    assert_eq!(exposed(&stored.slsk_password), Some(FIXTURE_SLSK_PASSWORD));
    assert!(report.secrets_set.slsk_password);
}

#[test]
fn the_anthropic_key_moves_into_the_secret_store() {
    let (report, stored) = import_every_secret();
    assert_eq!(
        exposed(&stored.anthropic_api_key),
        Some(FIXTURE_ANTHROPIC_KEY)
    );
    assert!(report.secrets_set.anthropic_api_key);
}

#[test]
fn the_discogs_token_moves_into_the_secret_store() {
    let (report, stored) = import_every_secret();
    assert_eq!(exposed(&stored.discogs_token), Some(FIXTURE_DISCOGS_TOKEN));
    assert!(report.secrets_set.discogs_token);
}

#[test]
fn the_spotify_client_id_moves_into_the_spotify_app_credentials() {
    let (report, stored) = import_every_secret();
    assert_eq!(
        exposed(&stored.spotify_client_id),
        Some(FIXTURE_SPOTIFY_CLIENT_ID)
    );
    assert!(report.secrets_set.spotify_client_id);
}

#[test]
fn the_spotify_client_secret_moves_into_the_spotify_app_credentials() {
    let (report, stored) = import_every_secret();
    assert_eq!(
        exposed(&stored.spotify_client_secret),
        Some(FIXTURE_SPOTIFY_CLIENT_SECRET)
    );
    assert!(report.secrets_set.spotify_client_secret);
}

#[test]
fn the_spotify_cache_refresh_token_moves_into_the_spotify_refresh_token() {
    let (report, stored) = import_every_secret();
    assert_eq!(
        exposed(&stored.spotify_refresh_token),
        Some(FIXTURE_SPOTIFY_REFRESH_TOKEN)
    );
    assert!(report.secrets_set.spotify_refresh_token);
}

#[test]
fn a_fresh_slskd_api_key_replaces_the_stored_one_and_meets_slskd_key_rules() {
    let (report, stored) = import_every_secret();
    let key = stored.slskd_api_key.expect("an slskd API key is stored");
    assert_ne!(key.expose(), KEY_BEFORE_IMPORT);
    SlskdApiKey::from_secret(key).expect("the key meets slskd's key rules");
    assert!(report.secrets_set.slskd_api_key);
}

// ---------------------------------------------------------------------------
// Keys absent from `.env`, the file mode and fields the import does not set
// ---------------------------------------------------------------------------

#[test]
fn a_key_absent_from_env_stays_unset_is_reported_as_not_set_and_the_import_succeeds() {
    // The standard `.env` holds no Soulseek username or password.
    let case = Case::standard();

    let report = case.import().expect("import succeeds");

    let stored = case.stored();
    assert_eq!(exposed(&stored.slsk_username), None);
    assert_eq!(exposed(&stored.slsk_password), None);
    assert!(!report.secrets_set.slsk_username);
    assert!(!report.secrets_set.slsk_password);
    let text = report.to_string();
    assert!(text.contains("slsk_username: not set"), "{text}");
    assert!(text.contains("slsk_password: not set"), "{text}");
    assert!(text.contains("anthropic_api_key: set"), "{text}");
}

#[test]
fn the_secret_file_has_mode_0600_and_keeps_a_field_the_import_does_not_set() {
    let case = Case::standard();
    case.store_before_import(|s| s.slsk_username = secret(USERNAME_BEFORE_IMPORT));

    case.import().expect("import succeeds");

    let path = case.fixture.app_paths(true).secrets_path();
    let mode = fs::metadata(&path)
        .expect("secret file")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600, "mode {mode:o}");
    let stored = case.stored();
    assert_eq!(exposed(&stored.slsk_username), Some(USERNAME_BEFORE_IMPORT));
    assert_eq!(
        exposed(&stored.anthropic_api_key),
        Some(FIXTURE_ANTHROPIC_KEY)
    );
}

// ---------------------------------------------------------------------------
// Engine settings and the switch
// ---------------------------------------------------------------------------

#[test]
fn an_import_sets_the_download_dir_the_scheduled_time_and_turns_on_the_built_in_engine() {
    let case = Case::standard();

    let report = case.import().expect("import succeeds");

    let (download_dir, scheduled_time) = case.engine_settings(|s| {
        (
            s.download_dir().expect("download dir"),
            s.scheduled_time().expect("scheduled time"),
        )
    });
    assert_eq!(
        download_dir,
        Some(case.fixture.layout().downloads_dir.clone())
    );
    // The standard fixture's `songs.db` holds `scheduled_time` 04:30.
    assert_eq!(scheduled_time, ScheduledTime::parse("04:30").expect("time"));
    assert!(case.built_in_engine());
    assert!(report.engine_settings_set.download_dir);
    assert!(report.engine_settings_set.scheduled_time);
    assert!(report.engine_settings_set.built_in_engine);
}

#[test]
fn a_songs_db_without_a_scheduled_time_keeps_the_default() {
    let case = Case::standard();
    case.fixture
        .with_songs_db(|conn| {
            conn.execute("DELETE FROM settings WHERE key = 'scheduled_time'", [])
                .map(|_| ())
        })
        .expect("delete scheduled_time");

    let report = case.import().expect("import succeeds");

    let scheduled_time = case.engine_settings(|s| s.scheduled_time().expect("scheduled time"));
    assert_eq!(scheduled_time, ScheduledTime::parse("00:00").expect("time"));
    assert!(!report.engine_settings_set.scheduled_time);
    assert!(case.built_in_engine());
}

// ---------------------------------------------------------------------------
// A failed row transaction
// ---------------------------------------------------------------------------

/// The fixture files a stage could leave behind in the data folder, apart from the app database.
/// Every file under `dir` with its bytes, by path relative to `dir`.
fn folder_bytes(dir: &std::path::Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    fn walk(
        base: &std::path::Path,
        dir: &std::path::Path,
        out: &mut std::collections::BTreeMap<PathBuf, Vec<u8>>,
    ) {
        for entry in fs::read_dir(dir).expect("read folder") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                walk(base, &path, out);
            } else {
                let rel = path
                    .strip_prefix(base)
                    .expect("relative path")
                    .to_path_buf();
                out.insert(rel, fs::read(&path).expect("read file"));
            }
        }
    }
    let mut out = std::collections::BTreeMap::new();
    walk(dir, dir, &mut out);
    out
}

/// A refusal that the legacy inputs alone decide is found before the first write: no secret,
/// no setting and no app database change.
#[test]
fn a_refusal_in_the_legacy_data_leaves_the_data_folder_untouched() {
    let cases = [
        (
            "a bad scheduled_time",
            "UPDATE settings SET value = '25:99' WHERE key = 'scheduled_time'",
        ),
        (
            "a membership of a missing source",
            "INSERT INTO source_songs (song_id, source_pk, status, date_added)
             VALUES ('yt:status-new', 99, 'pending', '2026-12-01T10:00:00+00:00')",
        ),
    ];
    for (label, sql) in cases {
        let case = Case::with_every_secret();
        case.fixture
            .with_songs_db(|conn| conn.execute_batch(sql))
            .unwrap_or_else(|err| panic!("{label}: {err}"));
        let data_folder = case.fixture.layout().data_folder.clone();
        let before = folder_bytes(&data_folder);

        let err = case.import().expect_err(label);

        match (label, &err) {
            ("a bad scheduled_time", ImportError::Settings(_))
            | ("a membership of a missing source", ImportError::OrphanMembership { .. }) => {}
            _ => panic!("{label}: unexpected error {err:?}"),
        }
        let after = folder_bytes(&data_folder);
        let changed: Vec<&PathBuf> = before
            .keys()
            .chain(after.keys())
            .filter(|path| before.get(*path) != after.get(*path))
            .collect();
        assert!(
            changed.is_empty(),
            "{label}: these data folder files changed: {changed:?}"
        );
    }
}

fn stray_files(case: &Case) -> Vec<PathBuf> {
    let data_folder = &case.fixture.layout().data_folder;
    fs::read_dir(data_folder)
        .expect("list data folder")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| {
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            !name.starts_with("library.db") && name != "secrets.json" && name != "Caches"
        })
        .collect()
}

#[test]
fn a_run_that_fails_in_the_row_transaction_leaves_the_built_in_engine_off() {
    let case = Case::with_every_secret();
    case.execute(BREAK_ROW_TRANSACTION);
    let strays_before = stray_files(&case);

    let err = case.import().expect_err("the row transaction fails");

    assert!(matches!(err, ImportError::Db(_)), "{err:?}");
    assert!(
        !case.built_in_engine(),
        "the switch was set before the rows committed"
    );
    assert_eq!(case.engine_row_counts(), [0; 6]);
    // The secrets and settings written before the row transaction are whole: one secret file
    // that loads with every key, no temporary file beside it, and both settings.
    let stored = case.stored();
    assert_eq!(exposed(&stored.slsk_username), Some(FIXTURE_SLSK_USERNAME));
    assert_eq!(
        exposed(&stored.spotify_refresh_token),
        Some(FIXTURE_SPOTIFY_REFRESH_TOKEN)
    );
    assert!(stored.slskd_api_key.is_some());
    assert_eq!(stray_files(&case), strays_before);
    let (download_dir, scheduled_time) = case.engine_settings(|s| {
        (
            s.download_dir().expect("download dir"),
            s.scheduled_time().expect("scheduled time"),
        )
    });
    assert_eq!(
        download_dir,
        Some(case.fixture.layout().downloads_dir.clone())
    );
    assert_eq!(scheduled_time, ScheduledTime::parse("04:30").expect("time"));
}

/// The secret file without the slskd API key, which every run replaces.
fn secrets_but_the_api_key(case: &Case) -> Vec<Option<String>> {
    let s = case.stored();
    [
        &s.slsk_username,
        &s.slsk_password,
        &s.anthropic_api_key,
        &s.discogs_token,
        &s.spotify_client_id,
        &s.spotify_client_secret,
        &s.spotify_refresh_token,
    ]
    .into_iter()
    .map(|value| exposed(value).map(str::to_string))
    .collect()
}

#[test]
fn a_rerun_after_a_failed_row_transaction_converges_to_one_clean_run() {
    let clean = Case::with_every_secret();
    let clean_report = clean.import().expect("clean import succeeds");

    let rerun = Case::with_every_secret();
    rerun.execute(BREAK_ROW_TRANSACTION);
    rerun.import().expect_err("the row transaction fails");
    let key_after_failure = rerun
        .stored()
        .slskd_api_key
        .expect("key")
        .expose()
        .to_string();
    rerun.execute("DROP TRIGGER fixture_break_rows;");
    let rerun_report = rerun.import().expect("rerun succeeds");

    assert_eq!(
        rerun.normalized(&rerun_report.to_string()),
        clean.normalized(&clean_report.to_string())
    );
    assert_eq!(
        secrets_but_the_api_key(&rerun),
        secrets_but_the_api_key(&clean)
    );
    let key_after_rerun = rerun
        .stored()
        .slskd_api_key
        .expect("key")
        .expose()
        .to_string();
    assert_ne!(key_after_rerun, key_after_failure);
    let rerun_state = rerun.database_state();
    assert!(
        rerun_state
            .iter()
            .any(|row| row.contains("engine.built_in_engine")),
        "{rerun_state:?}"
    );
    assert_eq!(rerun_state, clean.database_state());
    assert!(rerun.built_in_engine());
}

// ---------------------------------------------------------------------------
// No secret leaves the secret file
// ---------------------------------------------------------------------------

fn assert_holds_no_secret(text: &str, extra: &[&str]) {
    for secret in FIXTURE_SECRET_VALUES.iter().chain(extra) {
        assert!(!text.contains(secret), "a secret leaked into {text:?}");
    }
}

#[test]
fn no_secret_reaches_a_log_line_the_report_or_an_error() {
    let case = Case::with_every_secret();
    case.store_before_import(|s| s.slskd_api_key = secret(KEY_BEFORE_IMPORT));

    // A run that fails in the row transaction, after the secrets were written.
    case.execute(BREAK_ROW_TRANSACTION);
    let (result, failed_lines) = capture_tracing(|| case.import());
    let err = result.expect_err("the row transaction fails");
    let first_key = case
        .stored()
        .slskd_api_key
        .expect("key")
        .expose()
        .to_string();

    case.execute("DROP TRIGGER fixture_break_rows;");
    let (result, lines) = capture_tracing(|| case.import());
    let report = result.expect("import succeeds");
    let second_key = case
        .stored()
        .slskd_api_key
        .expect("key")
        .expose()
        .to_string();

    let extra = [KEY_BEFORE_IMPORT, first_key.as_str(), second_key.as_str()];
    assert!(
        !failed_lines.is_empty(),
        "captured no log line from the failed run"
    );
    assert!(
        lines.iter().any(|line| line.contains("secrets written")),
        "{lines:?}"
    );
    for line in failed_lines.iter().chain(&lines) {
        assert_holds_no_secret(line, &extra);
    }
    assert_holds_no_secret(&err.to_string(), &extra);
    assert_holds_no_secret(&format!("{err:?}"), &extra);
    assert_holds_no_secret(&report.to_string(), &extra);
    assert_holds_no_secret(&format!("{report:?}"), &extra);
}
