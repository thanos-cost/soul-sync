//! Core library, app database, and audio analysis for SoulSync.

pub mod analysis;
pub mod app_db;
pub mod app_paths;
pub mod audio_decode;
pub mod dest_sentinel;
pub mod events;
pub mod file_ops;
pub mod fill_empty_writer;
pub mod harmonic;
pub mod library;
pub mod library_db;
#[cfg(debug_assertions)]
pub mod root_limit;
pub mod secrets;
pub mod settings;
pub mod track_id;
pub mod waveform;

const CORE_MIGRATION_STEPS: &[app_db::Migration] = &[
    library_db::MIGRATION_1,
    library_db::MIGRATION_2,
    library_db::MIGRATION_3,
    app_db::Migration::sql(
        settings::SETTINGS_MIGRATION_VERSION,
        settings::SETTINGS_TABLE_SQL,
    ),
];

/// Ordered app database migrations owned by `soulsync-core`.
pub const CORE_MIGRATIONS: app_db::MigrationSet<'static> =
    app_db::MigrationSet::new(app_db::CORE_SCOPE, CORE_MIGRATION_STEPS);

/// Ordered app database migrations owned by `soulsync-core`.
pub fn core_migrations() -> app_db::MigrationSet<'static> {
    CORE_MIGRATIONS
}
