//! [`ImportError`]: every refusal and failure of [`super::run_import`].

use std::error::Error;
use std::fmt;
use std::path::PathBuf;

use soulsync_core::app_db::AppDbError;
use soulsync_core::secrets::SecretStoreError;
use soulsync_core::settings::SettingsError;

use crate::provider_seed::SeedProviderSecretsError;
use crate::settings::EngineSettingsError;

/// When the importer found the dest root unavailable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DestCheck {
    /// `DEST_DIR` had no readable dest sentinel, so the roots migration did not run.
    BeforeRootsMigration,
    /// After the roots migration, the dest root was not dest available.
    AfterRootsMigration,
}

/// Every refusal and failure of [`super::run_import`].
///
/// No variant holds a secret value or a raw `.env` line: `.env` and `.spotify_cache` errors name
/// the file, the line number and the key only.
#[derive(Debug)]
pub enum ImportError {
    /// `songs.db` could not be opened read-only.
    SongsDbOpen {
        path: PathBuf,
        source: rusqlite::Error,
    },
    /// Reading a table of `songs.db` failed.
    SongsDbRead {
        table: &'static str,
        source: rusqlite::Error,
    },
    /// `songs.db` is not at `PRAGMA user_version = 2`.
    UnsupportedSongsDbVersion { path: PathBuf, found: i64 },
    /// `songs.db`'s header says it is not in DELETE journal mode, so a read-only connection
    /// would create files beside it. Refused before any connection opens the file.
    SongsDbNotDeleteMode {
        path: PathBuf,
        journal: SongsDbJournal,
    },
    /// A `songs.db` value lies outside the sync schema's `CHECK` lists or ID rules.
    UnknownLegacyValue {
        table: &'static str,
        column: &'static str,
        value: String,
    },
    /// The `.env` file could not be read or parsed.
    EnvFile(SeedProviderSecretsError),
    /// The `.spotify_cache` file could not be read or parsed.
    SpotifyCache(SeedProviderSecretsError),
    /// A required `.env` path key (`DEST_DIR`, `SHARE_DIR` or `DOWNLOAD_DIR`) is absent or blank.
    MissingEnvPath { key: &'static str },
    /// A required `.env` path key holds a relative path.
    RelativeEnvPath { key: &'static str },
    /// The dest root is unavailable; see [`DestCheck`] for when.
    DestUnavailable {
        dest: PathBuf,
        check: DestCheck,
        reason: String,
    },
    /// The library roots migration or reading its result failed.
    RootsMigration(SettingsError),
    /// `DEST_DIR` or `SHARE_DIR` differs from the migrated library roots. Unset roots are `None`.
    LibraryRootsMismatch {
        env_dest: PathBuf,
        env_share: PathBuf,
        settings_dest: Option<PathBuf>,
        settings_share: Option<PathBuf>,
    },
    /// An engine table already holds rows, with each non-empty table and its row count.
    EngineTablesNotEmpty { tables: Vec<(&'static str, i64)> },
    /// A `source_songs` row names a source that `songs.db` does not hold.
    OrphanMembership { song_id: String, source_pk: i64 },
    /// Scanning a library root failed.
    Scan { root: PathBuf, reason: String },
    /// An engine setting value from `.env` or `songs.db` was refused, or writing it failed.
    Settings(EngineSettingsError),
    /// Writing the secret file failed.
    SecretStore(SecretStoreError),
    /// An app database operation failed.
    Db(AppDbError),
}

impl From<AppDbError> for ImportError {
    fn from(source: AppDbError) -> Self {
        Self::Db(source)
    }
}

impl From<rusqlite::Error> for ImportError {
    fn from(source: rusqlite::Error) -> Self {
        Self::Db(AppDbError::Sql(source))
    }
}

impl From<EngineSettingsError> for ImportError {
    fn from(source: EngineSettingsError) -> Self {
        Self::Settings(source)
    }
}

impl From<SecretStoreError> for ImportError {
    fn from(source: SecretStoreError) -> Self {
        Self::SecretStore(source)
    }
}

fn display_optional(path: &Option<PathBuf>) -> String {
    match path {
        Some(path) => path.display().to_string(),
        None => "unset".to_string(),
    }
}

/// The journal a `songs.db` header names when it is not a rollback journal file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SongsDbJournal {
    /// Header file format bytes 2 and 2: WAL mode.
    Wal,
    /// Header file format bytes SQLite does not define.
    UnknownFormat { write: u8, read: u8 },
}

impl fmt::Display for SongsDbJournal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Wal => write!(f, "wal"),
            Self::UnknownFormat { write, read } => {
                write!(f, "unknown (file format bytes {write} and {read})")
            }
        }
    }
}

impl fmt::Display for ImportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SongsDbOpen { path, source } => write!(
                f,
                "could not open songs.db read-only at {}: {source}",
                path.display()
            ),
            Self::SongsDbRead { table, source } => {
                write!(f, "could not read table {table} of songs.db: {source}")
            }
            Self::UnsupportedSongsDbVersion { path, found } => write!(
                f,
                "songs.db at {} has user_version {found}; the importer reads only version 2",
                path.display()
            ),
            Self::SongsDbNotDeleteMode { path, journal } => write!(
                f,
                "songs.db at {} is in journal mode {journal}; the importer reads only a songs.db in DELETE mode",
                path.display()
            ),
            Self::UnknownLegacyValue {
                table,
                column,
                value,
            } => write!(
                f,
                "songs.db holds {value:?} in {table}.{column}, which the sync engine does not know"
            ),
            Self::EnvFile(source) => write!(f, ".env: {source}"),
            Self::SpotifyCache(source) => write!(f, ".spotify_cache: {source}"),
            Self::MissingEnvPath { key } => write!(f, ".env has no value for {key}"),
            Self::RelativeEnvPath { key } => {
                write!(f, ".env value for {key} is not an absolute path")
            }
            Self::DestUnavailable {
                dest,
                check,
                reason,
            } => {
                let when = match check {
                    DestCheck::BeforeRootsMigration => "before the library roots migration",
                    DestCheck::AfterRootsMigration => "after the library roots migration",
                };
                write!(
                    f,
                    "dest root {} is unavailable {when}: {reason}",
                    dest.display()
                )
            }
            Self::RootsMigration(source) => write!(f, "library roots migration failed: {source}"),
            Self::LibraryRootsMismatch {
                env_dest,
                env_share,
                settings_dest,
                settings_share,
            } => write!(
                f,
                "the library roots differ from .env: DEST_DIR={} against dest root {}, SHARE_DIR={} against share root {}",
                env_dest.display(),
                display_optional(settings_dest),
                env_share.display(),
                display_optional(settings_share)
            ),
            Self::EngineTablesNotEmpty { tables } => {
                let listed: Vec<String> = tables
                    .iter()
                    .map(|(table, count)| format!("{table} ({count} rows)"))
                    .collect();
                write!(
                    f,
                    "engine tables already hold data: {}; run `soulsync reset-engine-data` first",
                    listed.join(", ")
                )
            }
            Self::OrphanMembership { song_id, source_pk } => write!(
                f,
                "songs.db lists song {song_id} in source {source_pk}, which has no sources row"
            ),
            Self::Scan { root, reason } => {
                write!(f, "scanning library root {} failed: {reason}", root.display())
            }
            Self::Settings(source) => write!(f, "writing engine settings failed: {source}"),
            Self::SecretStore(source) => write!(f, "writing the secret file failed: {source}"),
            Self::Db(source) => write!(f, "{source}"),
        }
    }
}

impl Error for ImportError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::SongsDbOpen { source, .. } | Self::SongsDbRead { source, .. } => Some(source),
            Self::EnvFile(source) | Self::SpotifyCache(source) => Some(source),
            Self::RootsMigration(source) => Some(source),
            Self::Settings(source) => Some(source),
            Self::SecretStore(source) => Some(source),
            Self::Db(source) => Some(source),
            Self::UnsupportedSongsDbVersion { .. }
            | Self::SongsDbNotDeleteMode { .. }
            | Self::UnknownLegacyValue { .. }
            | Self::MissingEnvPath { .. }
            | Self::RelativeEnvPath { .. }
            | Self::DestUnavailable { .. }
            | Self::LibraryRootsMismatch { .. }
            | Self::EngineTablesNotEmpty { .. }
            | Self::OrphanMembership { .. }
            | Self::Scan { .. } => None,
        }
    }
}
