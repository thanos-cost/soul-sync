//! The importer: one run that carries the legacy setup's history into the app database.
//!
//! [`run_import`] is the only entry. It reads the legacy setup's `songs.db` read-only, its `.env`
//! and its `.spotify_cache`, refuses every unsafe case of the Phase 6 cutover,
//! runs the library roots migration, and writes in a fixed order so a rerun
//! after any failure converges:
//!
//! 1. Every refusal the inputs alone decide, before the first write, so it leaves the data
//!    folder untouched: inputs, `songs.db`, the dest sentinel at `DEST_DIR`, then
//!    every legacy row read, the engine settings checked and the rows planned.
//! 2. Opening the app database, the library roots migration, then the roots checks and the
//!    engine tables check.
//! 3. The library scan and the delivery records planned with no app database lock held
//!    (`CODING_STANDARDS.md` rule 3).
//! 4. The secrets, then `engine.download_dir` and `engine.scheduled_time`.
//! 5. One [`AppDb::transaction`] with every engine row: rows, then delivery records.
//! 6. `engine.built_in_engine` set to true, only after that transaction committed.
//!
//! A failure before or inside step 5 leaves the engine tables empty and the switch off.
//!
//! Stage modules hold the work each later ticket fills: [`rows`], [`deliveries`], [`secrets`]
//! and [`reset`]. This module and its stage modules are the third owner of SQL on song tables
//! that `CODING_STANDARDS.md` rule 1 allows.

mod deliveries;
mod env;
mod error;
#[cfg(feature = "test-support")]
pub mod fixture;
mod legacy;
mod paths;
mod report;
mod reset;
mod rows;
mod secrets;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use soulsync_core::app_db::AppDb;
use soulsync_core::app_paths::{AppPaths, DestRootPath};
use soulsync_core::dest_sentinel;
use soulsync_core::secrets::SecretStore;
use soulsync_core::settings::{
    LegacyMigrationPlan, LibraryRootMigrationOutcome, LibraryRoots, SettingsStore,
};

use crate::settings::EngineSettings;

pub use error::{DestCheck, ImportError, SongsDbJournal};
pub use report::{
    DeliveryCounts, DeliveryKind, EngineSettingsSet, ImportReport, ImportWarning,
    RootsMigrationState, SecretKeysSet, StatusRule, UnmatchedDelivery,
};
pub use reset::{reset_engine_data, ResetDeps, ResetEngineDataError, ResetEngineDataReport};

use env::LegacyEnv;
use paths::ContainerPathRewrite;

/// Tracing target of the importer's log lines.
const LOG_TARGET: &str = "soulsync_sync::importer";

/// The engine tables, parents before children: the tables [`run_import`] requires empty, in the
/// order its refusal lists them, and the tables [`reset_engine_data`] empties.
const ENGINE_TABLES: [&str; 6] = [
    "sources",
    "songs",
    "source_songs",
    "album_files",
    "delivered_album_files",
    "pipeline_runs",
];

/// The three inputs of `soulsync import`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportOptions {
    /// The legacy setup's `songs.db`, opened read-only.
    pub songs_db: PathBuf,
    /// The legacy setup's `.env`. `/data` in container paths maps to the `data/` folder beside it.
    pub env_file: PathBuf,
    /// The legacy setup's spotipy `.spotify_cache`.
    pub spotify_cache: PathBuf,
}

/// What [`run_import`] reads and writes besides its inputs.
///
/// [`run_import`] opens the app database at `app_paths.app_db_path()` itself, with the core and
/// sync migrations, only after the refusals that need no write: opening runs the migrations,
/// which write, and a refusal before the roots migration must leave the file byte-identical. It
/// closes the database before it returns.
pub struct ImportDeps {
    pub app_paths: AppPaths,
    /// The data folder's secret store, `FileSecretStore` at `app_paths.secrets_path()` in the app.
    pub secrets: Arc<dyn SecretStore>,
}

/// What the deliveries stage reads. Built after the roots checks, with no app database lock held.
pub(crate) struct PlanInputs<'a> {
    pub env: &'a LegacyEnv,
    pub roots: &'a LibraryRoots,
    pub db: &'a Arc<AppDb>,
    /// The data folder's paths, for the deliveries stage's library scan.
    pub app_paths: &'a AppPaths,
}

/// Run the importer once. See the module documentation for the order of a run.
pub fn run_import(options: ImportOptions, deps: ImportDeps) -> Result<ImportReport, ImportError> {
    tracing::info!(
        target: LOG_TARGET,
        songs_db = %options.songs_db.display(),
        data_folder = %deps.app_paths.data_dir.display(),
        "import started"
    );
    let result = run_stages(&options, &deps);
    match &result {
        Ok(report) => tracing::info!(
            target: LOG_TARGET,
            sources = report.sources,
            songs = report.songs,
            memberships = report.memberships,
            built_in_engine = report.engine_settings_set.built_in_engine,
            "import finished"
        ),
        Err(err) => tracing::warn!(target: LOG_TARGET, cause = %err, "import refused or failed"),
    }
    result
}

/// What step 1 checked and planned from the inputs alone.
struct CheckedInputs {
    env: LegacyEnv,
    env_dest: DestRootPath,
    engine_settings: secrets::EngineSettingsPlan,
    rows_plan: rows::RowsPlan,
}

fn run_stages(options: &ImportOptions, deps: &ImportDeps) -> Result<ImportReport, ImportError> {
    // 1. Every refusal the inputs alone decide, before the first write.
    let env = env::read_legacy_env(&options.env_file, &options.spotify_cache)?;
    let legacy_db = legacy::LegacySongsDb::open(&options.songs_db)?;
    let env_dest = check_dest_sentinel(&env.dest_dir)?;
    let legacy_rows = legacy_db.read_rows()?;
    drop(legacy_db);
    let engine_settings =
        secrets::plan_engine_settings(&env, legacy_rows.scheduled_time.as_deref())?;
    let rows_plan = rows::plan_rows(&legacy_rows, &ContainerPathRewrite::new(&env))?;
    let checked = CheckedInputs {
        env,
        env_dest,
        engine_settings,
        rows_plan,
    };

    let db = Arc::new(AppDb::open(
        &deps.app_paths.app_db_path(),
        &[
            soulsync_core::core_migrations(),
            crate::migrations::sync_migrations(),
        ],
    )?);
    let settings = SettingsStore::new(Arc::clone(&db));
    let result = run_writing_stages(deps, checked, &db, &settings);
    if let Err(err) = db.close() {
        tracing::warn!(target: LOG_TARGET, cause = %err, "closing the app database failed");
    }
    result
}

/// Steps 2 to 6, on the open app database.
fn run_writing_stages(
    deps: &ImportDeps,
    checked: CheckedInputs,
    db: &Arc<AppDb>,
    settings: &SettingsStore,
) -> Result<ImportReport, ImportError> {
    let CheckedInputs {
        env,
        env_dest,
        engine_settings: engine_settings_plan,
        rows_plan,
    } = checked;
    let env = &env;
    // 2. The library roots migration, then the checks that read its result.
    let roots_migration = run_roots_migration(&deps.app_paths, settings)?;
    let roots = settings
        .library_roots()
        .map_err(ImportError::RootsMigration)?;
    check_roots_match(env, &roots)?;
    if !roots.is_dest_available() {
        return Err(ImportError::DestUnavailable {
            dest: env_dest.into_path_buf(),
            check: DestCheck::AfterRootsMigration,
            reason: "the dest sentinel does not carry the identifier the settings store records"
                .to_string(),
        });
    }
    check_engine_tables_empty(db)?;

    // 3. Scan and plan the delivery records with no app database lock held.
    let inputs = PlanInputs {
        env,
        roots: &roots,
        db,
        app_paths: &deps.app_paths,
    };
    let deliveries_plan = deliveries::plan_deliveries(&inputs, &rows_plan)?;

    // 4. Secrets, then the engine settings other than the switch.
    let engine_settings = EngineSettings::new(settings.clone(), Arc::clone(&deps.secrets));
    let secrets_set = secrets::write_secrets(deps.secrets.as_ref(), env)?;
    let mut engine_settings_set =
        secrets::write_engine_settings(&engine_settings, &engine_settings_plan)?;

    // 5. Every engine row in one transaction.
    db.transaction(|tx| {
        rows::insert_rows_in_tx(tx, &rows_plan)?;
        deliveries::insert_delivery_records_in_tx(tx, &deliveries_plan)?;
        Ok::<_, ImportError>(())
    })?;

    // 6. The switch, only after the rows committed.
    engine_settings_set.built_in_engine = secrets::turn_on_built_in_engine(&engine_settings)?;

    let row_counts = rows_plan.counts();
    let delivery_counts = deliveries_plan.counts();
    Ok(ImportReport {
        roots_migration,
        sources: row_counts.sources,
        songs: row_counts.songs,
        memberships: row_counts.memberships,
        album_files: row_counts.album_files,
        album_files_skipped: row_counts.album_files_skipped,
        pipeline_runs: row_counts.pipeline_runs,
        deliveries: delivery_counts.counts,
        status_changes: row_counts.status_changes,
        warnings: row_counts.warnings,
        unmatched_deliveries: delivery_counts.unmatched,
        secrets_set,
        engine_settings_set,
    })
}

/// Refuse unless `DEST_DIR` holds a readable dest sentinel, before the roots migration can record
/// the dest root without its identifier.
fn check_dest_sentinel(dest_dir: &Path) -> Result<DestRootPath, ImportError> {
    let unavailable = |reason: String| ImportError::DestUnavailable {
        dest: dest_dir.to_path_buf(),
        check: DestCheck::BeforeRootsMigration,
        reason,
    };
    let dest = DestRootPath::from_path(dest_dir.to_path_buf())
        .map_err(|err| unavailable(err.to_string()))?;
    match dest_sentinel::read_sentinel(&dest) {
        Ok(Some(_)) => Ok(dest),
        Ok(None) => Err(unavailable(format!(
            "no {} file in DEST_DIR",
            dest_sentinel::SENTINEL_FILENAME
        ))),
        Err(err) => Err(unavailable(err.to_string())),
    }
}

fn run_roots_migration(
    app_paths: &AppPaths,
    settings: &SettingsStore,
) -> Result<RootsMigrationState, ImportError> {
    let plan = LegacyMigrationPlan::for_app_paths(app_paths);
    let outcome = settings
        .migrate_legacy_library_roots(&plan)
        .map_err(ImportError::RootsMigration)?;
    tracing::info!(target: LOG_TARGET, ?outcome, "library roots migration checked");
    Ok(match outcome {
        LibraryRootMigrationOutcome::AlreadyMigrated => RootsMigrationState::AlreadyRan,
        _ => RootsMigrationState::RanNow,
    })
}

/// Refuse unless `DEST_DIR` and `SHARE_DIR` name the migrated roots. Unset roots count as a
/// mismatch. Paths compare component by component, so a trailing slash does not matter.
fn check_roots_match(env: &LegacyEnv, roots: &LibraryRoots) -> Result<(), ImportError> {
    let settings_dest = roots.dest_path().map(|path| path.as_path().to_path_buf());
    let settings_share = roots.share_path().map(|path| path.as_path().to_path_buf());
    let dest_matches = settings_dest.as_deref() == Some(env.dest_dir.as_path());
    let share_matches = settings_share.as_deref() == Some(env.share_dir.as_path());
    if dest_matches && share_matches {
        return Ok(());
    }
    Err(ImportError::LibraryRootsMismatch {
        env_dest: env.dest_dir.clone(),
        env_share: env.share_dir.clone(),
        settings_dest,
        settings_share,
    })
}

fn check_engine_tables_empty(db: &AppDb) -> Result<(), ImportError> {
    let counts = db.read(|conn| {
        let mut counts = Vec::new();
        for table in ENGINE_TABLES {
            let count: i64 =
                conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                    row.get(0)
                })?;
            if count > 0 {
                counts.push((table, count));
            }
        }
        Ok::<_, soulsync_core::app_db::AppDbError>(counts)
    })?;
    if counts.is_empty() {
        Ok(())
    } else {
        Err(ImportError::EngineTablesNotEmpty { tables: counts })
    }
}
