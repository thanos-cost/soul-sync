//! Settings store owning the `settings` table in [`AppDb`].
//!
//! # Architecture and design choice
//!
//! Two shapes were compared before committing this skeleton.
//!
//! 1. A thin string key-value store (`get(&str)`, `set(&str, &str)`) where `library/mod.rs`
//!    assembles library roots across separate reads and writes and runs legacy migration itself.
//!    That shape lets callers write `dest_root` without updating `dest_sentinel_uuid`, observe
//!    torn reads across concurrent writes, and forces migration tests to boot `LibraryState`.
//! 2. One deep [`SettingsStore`] wrapping `Arc<AppDb>` that owns all SQL on `settings`, models
//!    library roots as one typed view ([`LibraryRoots`] and [`ConfiguredDestRoot`]) making an
//!    orphaned sentinel UUID without a dest root unrepresentable, owns the three-case legacy
//!    migration entry point, and exposes a validated namespaced batch seam ([`SettingNamespace`],
//!    [`SettingKey`], [`SettingWrite`]) for future `EngineSettings` in `soulsync-sync` and UI
//!    settings in `webapp/src-tauri`.
//!
//! This module uses shape 2.
//!
//! # Schema, locking, and ownership invariants
//!
//! - Core migration 4 ([`SETTINGS_MIGRATION_VERSION`], [`SETTINGS_TABLE_SQL`]) creates the
//!   `settings(key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL)` table and is
//!   registered in [`crate::core_migrations`].
//! - Every read goes through [`AppDb::read`]. Every write goes through [`AppDb::transaction`]
//!   using `INSERT ... ON CONFLICT(key) DO UPDATE` or `DELETE`, never SQL `OR REPLACE`
//!   (`CODING_STANDARDS.md` rule 2).
//! - No [`AppDb`] lock is ever held across filesystem I/O (`CODING_STANDARDS.md` rule 3). Legacy
//!   migration reads `config.json` and probes `.soulsync-dest` before opening its single write
//!   transaction, and re-checks the migration completion marker inside the transaction.
//! - The `library.*` key namespace (`library.dest_root`, `library.dest_sentinel_uuid`,
//!   `library.share_root`, `library.roots_migrated`) stays private to [`SettingsStore`], so
//!   external typed views using [`SettingNamespace::Engine`] and [`SettingNamespace::Ui`] cannot
//!   collide with or corrupt library root invariants.

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chrono::{SecondsFormat, Utc};
use rusqlite::{params, OptionalExtension, Transaction};
use serde::Deserialize;

use crate::app_db::{AppDb, AppDbError};
use crate::app_paths::AppPaths;
pub use crate::app_paths::{DestRootPath, RootPathError, ShareRootPath};
pub use crate::dest_sentinel::SentinelUuid;
use crate::dest_sentinel::{DestSentinel, DestSentinelError};
#[cfg(debug_assertions)]
use crate::root_limit::{RootLimitError, VerifyRootLimit};

/// Core migration version that creates the `settings` table.
pub const SETTINGS_MIGRATION_VERSION: i64 = 4;

/// DDL for core migration 4. Contains no SQL `OR REPLACE`.
pub const SETTINGS_TABLE_SQL: &str = "CREATE TABLE settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL
);";

const KEY_LIBRARY_DEST_ROOT: &str = "library.dest_root";
const KEY_LIBRARY_DEST_SENTINEL_UUID: &str = "library.dest_sentinel_uuid";
const KEY_LIBRARY_SHARE_ROOT: &str = "library.share_root";
const KEY_LIBRARY_ROOTS_MIGRATED: &str = "library.roots_migrated";
const MIGRATED_MARKER_VALUE: &str = "1";
const UI_HIDE_DOCK_ICON_WHEN_CLOSED: &str = "hide_dock_icon_when_closed";
const UI_ONBOARDING_COMPLETED: &str = "onboarding_completed";

const UPSERT_SETTING_SQL: &str = "INSERT INTO settings (key, value, updated_at)
    VALUES (?1, ?2, ?3)
    ON CONFLICT(key) DO UPDATE SET
        value = excluded.value,
        updated_at = excluded.updated_at";

const DELETE_SETTING_SQL: &str = "DELETE FROM settings WHERE key = ?1";

/// A configured dest root paired with its recorded `.soulsync-dest` UUID when known.
///
/// Pairing the UUID with the dest root makes the illegal state "sentinel UUID without a dest
/// root" unrepresentable. `sentinel_uuid` is `Some` after any user root selection and after a
/// migration that found `.soulsync-dest` on disk. It is `None` only when legacy migration ran
/// while the dest root was absent or unmounted, in which case `dest_available` stays `false`
/// until the user selects or initializes the dest root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfiguredDestRoot {
    pub path: DestRootPath,
    pub sentinel_uuid: Option<SentinelUuid>,
}

/// Typed view of the library roots stored in the `settings` table.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LibraryRoots {
    pub dest: Option<ConfiguredDestRoot>,
    pub share: Option<ShareRootPath>,
}

impl LibraryRoots {
    pub fn dest_path(&self) -> Option<&DestRootPath> {
        self.dest.as_ref().map(|dest| &dest.path)
    }

    pub fn dest_sentinel_uuid(&self) -> Option<&SentinelUuid> {
        self.dest
            .as_ref()
            .and_then(|dest| dest.sentinel_uuid.as_ref())
    }

    pub fn share_path(&self) -> Option<&ShareRootPath> {
        self.share.as_ref()
    }

    /// Return `true` when neither a dest root nor a share root is configured.
    pub fn is_empty(&self) -> bool {
        self.dest.is_none() && self.share.is_none()
    }

    /// Check whether the configured dest root is currently mounted and carries the recorded
    /// `.soulsync-dest` UUID. Call outside any [`AppDb`] lock.
    pub fn is_dest_available(&self) -> bool {
        match (self.dest_path(), self.dest_sentinel_uuid()) {
            (Some(path), Some(uuid)) => crate::dest_sentinel::is_dest_available(path, uuid),
            _ => false,
        }
    }
}

/// Namespaces exposed on the shared `settings` table for future typed views outside this module.
///
/// The `library` namespace is intentionally omitted so only [`SettingsStore`]'s typed library
/// root methods can mutate `library.*` rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SettingNamespace {
    /// Sync engine settings owned by `crates/soulsync-sync` (`engine.*`).
    Engine,
    /// Desktop UI preferences owned by `webapp/src-tauri` (`ui.*`).
    Ui,
}

impl SettingNamespace {
    pub const fn prefix(self) -> &'static str {
        match self {
            Self::Engine => "engine",
            Self::Ui => "ui",
        }
    }
}

/// Validated namespaced key inside the `settings` table (`<namespace>.<name>`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SettingKey {
    namespace: SettingNamespace,
    full_key: String,
}

impl SettingKey {
    /// Build a validated key under `namespace`.
    ///
    /// `name` must be non-empty, use only ASCII lowercase letters, ASCII digits, `_`, or `.`,
    /// and must not start with `.`, end with `.`, or contain `..`.
    pub fn new(namespace: SettingNamespace, name: &str) -> Result<Self, SettingsError> {
        if name.is_empty()
            || name.starts_with('.')
            || name.ends_with('.')
            || name.contains("..")
            || !name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'.')
        {
            return Err(SettingsError::InvalidKey {
                key: format!("{}.{name}", namespace.prefix()),
                reason: "setting name must be non-empty lowercase ASCII segments separated by '.'"
                    .to_string(),
            });
        }
        Ok(Self {
            namespace,
            full_key: format!("{}.{name}", namespace.prefix()),
        })
    }

    pub fn engine(name: &str) -> Result<Self, SettingsError> {
        Self::new(SettingNamespace::Engine, name)
    }

    pub fn ui(name: &str) -> Result<Self, SettingsError> {
        Self::new(SettingNamespace::Ui, name)
    }

    pub const fn namespace(&self) -> SettingNamespace {
        self.namespace
    }

    pub fn as_str(&self) -> &str {
        &self.full_key
    }
}

impl fmt::Display for SettingKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.full_key)
    }
}

/// One write step inside [`SettingsStore::apply_writes`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SettingWrite {
    /// Insert or update `key` with `value` (via `ON CONFLICT(key) DO UPDATE`).
    Set { key: SettingKey, value: String },
    /// Delete `key` if present.
    Remove { key: SettingKey },
}

/// Parameterized inputs for the one-time Phase 1 legacy library-root migration.
///
/// Production startup constructs this with [`LegacyMigrationPlan::for_app_paths`], which sets no
/// fallback dest root, so Case 2 leaves the roots unset and onboarding asks for them. Synthetic
/// tests construct it with [`LegacyMigrationPlan::new`] to exercise the Case 2 fallback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyMigrationPlan {
    /// Path to legacy `config.json` (typically [`AppPaths::config_path`]).
    pub config_json_path: PathBuf,
    /// Fallback dest root used only in Case 2 (no `config.json`, existing `files` rows). `None`
    /// leaves the roots unset in Case 2.
    pub legacy_default_dest_root: Option<DestRootPath>,
}

impl LegacyMigrationPlan {
    /// Build a custom plan for synthetic tests with a Case 2 fallback dest root.
    pub fn new(config_json_path: PathBuf, legacy_default_dest_root: DestRootPath) -> Self {
        Self {
            config_json_path,
            legacy_default_dest_root: Some(legacy_default_dest_root),
        }
    }

    /// Build the production migration plan for an app instance's [`AppPaths`].
    pub fn for_app_paths(paths: &AppPaths) -> Self {
        Self {
            config_json_path: paths.config_path(),
            legacy_default_dest_root: None,
        }
    }
}

/// Outcome returned by [`SettingsStore::migrate_legacy_library_roots`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LibraryRootMigrationOutcome {
    /// Migration already completed on an earlier launch. Existing settings were untouched.
    AlreadyMigrated,
    /// Case 1: migrated `root_path` from legacy `config.json`.
    MigratedFromConfigJson(LibraryRoots),
    /// Case 2: no `config.json`, but `files` held rows; migrated the legacy default dest root.
    MigratedFromLegacyDefault(LibraryRoots),
    /// Case 3: no `config.json`, and either no `files` rows or no Case 2 fallback in the plan;
    /// left both roots unset.
    InitializedUnset,
    /// Debug-only: `SOULSYNC_VERIFY_ROOT_LIMIT` refused the roots migration would have recorded.
    #[cfg(debug_assertions)]
    RefusedByRootLimit,
}

/// Typed errors returned by [`SettingsStore`] and [`SettingKey`].
#[derive(Debug)]
pub enum SettingsError {
    /// An [`AppDb`] operation or lock failed.
    Db(AppDbError),
    /// A SQLite query failed inside a read or transaction.
    Sql(rusqlite::Error),
    /// A supplied or stored library root path failed validation.
    InvalidRootPath(RootPathError),
    /// A supplied setting key failed validation.
    InvalidKey { key: String, reason: String },
    /// A persisted row in `settings` could not be parsed into its typed view.
    CorruptValue { key: String, reason: String },
    /// Reading or parsing legacy `config.json` failed during Phase 1 migration.
    LegacyConfig { path: PathBuf, reason: String },
    /// Inspecting `.soulsync-dest` failed during Phase 1 migration.
    Sentinel(DestSentinelError),
    /// Debug-only: `SOULSYNC_VERIFY_ROOT_LIMIT` refused a library root write.
    #[cfg(debug_assertions)]
    RootLimit(RootLimitError),
}

impl From<AppDbError> for SettingsError {
    fn from(source: AppDbError) -> Self {
        Self::Db(source)
    }
}

impl From<rusqlite::Error> for SettingsError {
    fn from(source: rusqlite::Error) -> Self {
        Self::Sql(source)
    }
}

impl From<RootPathError> for SettingsError {
    fn from(source: RootPathError) -> Self {
        Self::InvalidRootPath(source)
    }
}

impl From<DestSentinelError> for SettingsError {
    fn from(source: DestSentinelError) -> Self {
        Self::Sentinel(source)
    }
}

#[cfg(debug_assertions)]
impl From<RootLimitError> for SettingsError {
    fn from(source: RootLimitError) -> Self {
        Self::RootLimit(source)
    }
}

impl fmt::Display for SettingsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Db(source) => write!(f, "settings database error: {source}"),
            Self::Sql(source) => write!(f, "settings query failed: {source}"),
            Self::InvalidRootPath(source) => write!(f, "invalid library root setting: {source}"),
            Self::InvalidKey { key, reason } => {
                write!(f, "invalid setting key \"{key}\": {reason}")
            }
            Self::CorruptValue { key, reason } => {
                write!(f, "corrupt setting value for \"{key}\": {reason}")
            }
            Self::LegacyConfig { path, reason } => {
                write!(
                    f,
                    "failed to read legacy config at {}: {reason}",
                    path.display()
                )
            }
            Self::Sentinel(source) => {
                write!(f, "dest sentinel check failed during migration: {source}")
            }
            #[cfg(debug_assertions)]
            Self::RootLimit(source) => write!(f, "{source}"),
        }
    }
}

impl Error for SettingsError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Db(source) => Some(source),
            Self::Sql(source) => Some(source),
            Self::InvalidRootPath(source) => Some(source),
            Self::Sentinel(source) => Some(source),
            #[cfg(debug_assertions)]
            Self::RootLimit(source) => Some(source),
            Self::InvalidKey { .. } | Self::CorruptValue { .. } | Self::LegacyConfig { .. } => None,
        }
    }
}

#[derive(Deserialize)]
struct LegacyDesktopConfig {
    root_path: String,
}

fn read_legacy_config_json(path: &Path) -> Result<Option<DestRootPath>, SettingsError> {
    let raw = match std::fs::read_to_string(path) {
        Ok(raw) => raw,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(SettingsError::LegacyConfig {
                path: path.to_path_buf(),
                reason: err.to_string(),
            });
        }
    };
    let parsed: LegacyDesktopConfig =
        serde_json::from_str(&raw).map_err(|err| SettingsError::LegacyConfig {
            path: path.to_path_buf(),
            reason: err.to_string(),
        })?;
    let dest =
        DestRootPath::parse(&parsed.root_path).map_err(|err| SettingsError::LegacyConfig {
            path: path.to_path_buf(),
            reason: err.to_string(),
        })?;
    Ok(Some(dest))
}

/// Derive a safe share root once during Phase 1 migration ONLY when `dest` sits strictly inside a
/// subdirectory of an external macOS volume (`/Volumes/<vol>/<subdir>/...`, such as
/// `/Volumes/External/MUSIC/SoulseekSync` -> `/Volumes/External/MUSIC`).
///
/// Never attaches `$HOME`, `/`, `/Volumes`, or `/Volumes/<vol>` itself.
fn derive_safe_share_parent(dest: &DestRootPath) -> Option<ShareRootPath> {
    use std::ffi::OsStr;
    use std::path::Component;

    let vol_root = crate::file_ops::volume_mount_point(dest.as_path())?;
    let mut segments: Vec<&OsStr> = Vec::new();
    for component in dest.as_path().components() {
        match component {
            Component::RootDir | Component::CurDir => {}
            Component::ParentDir => {
                segments.pop();
            }
            Component::Normal(seg) => segments.push(seg),
            Component::Prefix(_) => return None,
        }
    }
    if segments.len() < 4 {
        return None;
    }
    let mut parent = vol_root;
    for segment in &segments[2..segments.len() - 1] {
        parent.push(segment);
    }
    ShareRootPath::from_path(parent).ok()
}

fn now_iso() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn path_to_utf8<'a>(key: &str, path: &'a Path) -> Result<&'a str, SettingsError> {
    path.to_str().ok_or_else(|| SettingsError::CorruptValue {
        key: key.to_string(),
        reason: "path is not valid UTF-8".to_string(),
    })
}

fn parse_stored_dest_root(raw: &str) -> Result<DestRootPath, SettingsError> {
    if raw.trim().is_empty() {
        return Err(RootPathError::Empty.into());
    }
    Ok(DestRootPath::from_path(PathBuf::from(raw))?)
}

fn parse_stored_share_root(raw: &str) -> Result<ShareRootPath, SettingsError> {
    if raw.trim().is_empty() {
        return Err(RootPathError::Empty.into());
    }
    Ok(ShareRootPath::from_path(PathBuf::from(raw))?)
}

fn upsert_setting(
    tx: &Transaction<'_>,
    key: &str,
    value: &str,
    now: &str,
) -> Result<(), SettingsError> {
    tx.execute(UPSERT_SETTING_SQL, params![key, value, now])?;
    Ok(())
}

fn delete_setting(tx: &Transaction<'_>, key: &str) -> Result<(), SettingsError> {
    tx.execute(DELETE_SETTING_SQL, [key])?;
    Ok(())
}

#[cfg(debug_assertions)]
struct CheckedRootPaths {
    dest: Option<DestRootPath>,
    share: Option<ShareRootPath>,
}

/// Repository owning the `settings` table in [`AppDb`].
///
/// Cheap to clone (`Arc<AppDb>`). Reads always run on [`AppDb::read`] and writes always run in
/// [`AppDb::transaction`].
#[derive(Debug, Clone)]
pub struct SettingsStore {
    db: Arc<AppDb>,
    #[cfg(debug_assertions)]
    root_limit: Option<VerifyRootLimit>,
}

impl SettingsStore {
    pub fn new(db: Arc<AppDb>) -> Self {
        Self {
            db,
            #[cfg(all(debug_assertions, not(test)))]
            root_limit: VerifyRootLimit::from_env(),
            #[cfg(all(debug_assertions, test))]
            root_limit: None,
        }
    }

    #[cfg(all(debug_assertions, test))]
    pub(crate) fn new_with_root_limit(db: Arc<AppDb>, root_limit: Option<VerifyRootLimit>) -> Self {
        Self { db, root_limit }
    }

    #[cfg(debug_assertions)]
    pub fn verify_root_limit(&self) -> Option<&VerifyRootLimit> {
        self.root_limit.as_ref()
    }

    #[cfg(debug_assertions)]
    pub fn check_root_limit_path(
        &self,
        candidate: &Path,
    ) -> Result<Option<PathBuf>, RootLimitError> {
        match &self.root_limit {
            Some(limit) => limit.check_path(candidate).map(Some),
            None => Ok(None),
        }
    }

    #[cfg(debug_assertions)]
    pub fn check_root_limit_valid(&self) -> Result<(), RootLimitError> {
        if let Some(limit) = &self.root_limit {
            limit.require_valid()?;
        }
        Ok(())
    }

    /// When the debug-only verify root limit is active, validate `dest` and `share` against the
    /// pinned limit and return their canonicalized paths. On refusal, log a warning and return
    /// `Ok(None)` so callers can fall back to unset roots. Without a limit, returns `(dest, share)`
    /// unchanged.
    #[cfg(debug_assertions)]
    fn canonicalize_roots_for_limit(
        &self,
        dest: Option<DestRootPath>,
        share: Option<ShareRootPath>,
        context: &str,
        fallback_note: &str,
    ) -> Result<Option<CheckedRootPaths>, SettingsError> {
        let Some(limit) = &self.root_limit else {
            return Ok(Some(CheckedRootPaths { dest, share }));
        };
        match limit.check_roots_pair(
            dest.as_ref().map(DestRootPath::as_path),
            share.as_ref().map(ShareRootPath::as_path),
        ) {
            Ok((canon_dest, canon_share)) => {
                let dest = canon_dest.map(DestRootPath::from_path).transpose()?;
                let share = canon_share.map(ShareRootPath::from_path).transpose()?;
                Ok(Some(CheckedRootPaths { dest, share }))
            }
            Err(err) => {
                tracing::warn!(
                    "verify root limit refused {context} (dest={:?}, share={:?}): {err}; {fallback_note}",
                    dest.as_ref().map(DestRootPath::as_path),
                    share.as_ref().map(ShareRootPath::as_path),
                );
                Ok(None)
            }
        }
    }

    /// Load the typed library roots view in one [`AppDb::read`] call.
    pub fn library_roots(&self) -> Result<LibraryRoots, SettingsError> {
        let (raw_dest, raw_uuid, raw_share) = self.db.read(|conn| {
            let mut stmt =
                conn.prepare("SELECT key, value FROM settings WHERE key IN (?1, ?2, ?3)")?;
            let mut rows = stmt.query([
                KEY_LIBRARY_DEST_ROOT,
                KEY_LIBRARY_DEST_SENTINEL_UUID,
                KEY_LIBRARY_SHARE_ROOT,
            ])?;

            let mut dest_val: Option<String> = None;
            let mut uuid_val: Option<String> = None;
            let mut share_val: Option<String> = None;

            while let Some(row) = rows.next()? {
                let key: String = row.get(0)?;
                let value: String = row.get(1)?;
                match key.as_str() {
                    KEY_LIBRARY_DEST_ROOT => dest_val = Some(value),
                    KEY_LIBRARY_DEST_SENTINEL_UUID => uuid_val = Some(value),
                    KEY_LIBRARY_SHARE_ROOT => share_val = Some(value),
                    _ => {}
                }
            }
            Ok::<_, SettingsError>((dest_val, uuid_val, share_val))
        })?;

        let dest = match (raw_dest, raw_uuid) {
            (Some(dest_str), Some(uuid_str)) => {
                let path = parse_stored_dest_root(&dest_str)?;
                let sentinel_uuid =
                    SentinelUuid::parse(&uuid_str).map_err(|err| SettingsError::CorruptValue {
                        key: KEY_LIBRARY_DEST_SENTINEL_UUID.to_string(),
                        reason: err.to_string(),
                    })?;
                Some(ConfiguredDestRoot {
                    path,
                    sentinel_uuid: Some(sentinel_uuid),
                })
            }
            (Some(dest_str), None) => {
                let path = parse_stored_dest_root(&dest_str)?;
                Some(ConfiguredDestRoot {
                    path,
                    sentinel_uuid: None,
                })
            }
            (None, Some(_)) => {
                return Err(SettingsError::CorruptValue {
                    key: KEY_LIBRARY_DEST_SENTINEL_UUID.to_string(),
                    reason: "dest sentinel UUID is stored without a dest root".to_string(),
                });
            }
            (None, None) => None,
        };

        let share = match raw_share {
            Some(share_str) => Some(parse_stored_share_root(&share_str)?),
            None => None,
        };

        #[cfg(debug_assertions)]
        let (dest, share) = if dest.is_none() && share.is_none() {
            (dest, share)
        } else {
            let (dest_path, dest_uuid) = match dest {
                Some(configured) => (Some(configured.path), configured.sentinel_uuid),
                None => (None, None),
            };
            match self.canonicalize_roots_for_limit(
                dest_path,
                share,
                "stored library roots",
                "starting with no roots loaded",
            )? {
                Some(checked) => (
                    checked.dest.map(|path| ConfiguredDestRoot {
                        path,
                        sentinel_uuid: dest_uuid,
                    }),
                    checked.share,
                ),
                None => return Ok(LibraryRoots::default()),
            }
        };

        Ok(LibraryRoots { dest, share })
    }

    /// Persist `dest_root` together with its verified `.soulsync-dest` `sentinel_uuid` in one
    /// [`AppDb::transaction`], preserving `share_root`.
    ///
    /// Callers must validate the folder and run [`crate::dest_sentinel::adopt_or_create`] before
    /// calling this method so no database lock is held across disk I/O.
    pub fn set_dest_root(
        &self,
        dest_root: &DestRootPath,
        sentinel_uuid: &SentinelUuid,
    ) -> Result<(), SettingsError> {
        #[cfg(debug_assertions)]
        let canonical_dest = self.check_root_limit_path(dest_root.as_path())?;
        #[cfg(debug_assertions)]
        let dest_path = canonical_dest.as_deref().unwrap_or(dest_root.as_path());
        #[cfg(not(debug_assertions))]
        let dest_path = dest_root.as_path();
        let dest_str = path_to_utf8(KEY_LIBRARY_DEST_ROOT, dest_path)?;
        let now = now_iso();
        self.db.transaction(|tx| {
            upsert_setting(tx, KEY_LIBRARY_DEST_ROOT, dest_str, &now)?;
            upsert_setting(
                tx,
                KEY_LIBRARY_DEST_SENTINEL_UUID,
                sentinel_uuid.as_str(),
                &now,
            )?;
            Ok(())
        })
    }

    /// Persist or clear the optional `share_root` in one [`AppDb::transaction`], preserving the
    /// dest root and its sentinel UUID.
    pub fn set_share_root(&self, share_root: Option<&ShareRootPath>) -> Result<(), SettingsError> {
        #[cfg(debug_assertions)]
        let canonical_share = match share_root {
            Some(path) => self.check_root_limit_path(path.as_path())?,
            None => {
                self.check_root_limit_valid()?;
                None
            }
        };
        #[cfg(debug_assertions)]
        let share_path = canonical_share
            .as_deref()
            .or_else(|| share_root.map(ShareRootPath::as_path));
        #[cfg(not(debug_assertions))]
        let share_path = share_root.map(ShareRootPath::as_path);
        let share_str = match share_path {
            Some(path) => Some(path_to_utf8(KEY_LIBRARY_SHARE_ROOT, path)?),
            None => None,
        };
        let now = now_iso();
        self.db.transaction(|tx| {
            match share_str {
                Some(value) => upsert_setting(tx, KEY_LIBRARY_SHARE_ROOT, value, &now)?,
                None => delete_setting(tx, KEY_LIBRARY_SHARE_ROOT)?,
            }
            Ok(())
        })
    }

    /// Replace the entire [`LibraryRoots`] view atomically in one [`AppDb::transaction`].
    pub fn set_library_roots(&self, roots: &LibraryRoots) -> Result<(), SettingsError> {
        #[cfg(debug_assertions)]
        let (canonical_dest, canonical_share) = match &self.root_limit {
            Some(limit) => limit.check_roots_pair(
                roots.dest_path().map(DestRootPath::as_path),
                roots.share_path().map(ShareRootPath::as_path),
            )?,
            None => (None, None),
        };
        #[cfg(debug_assertions)]
        let dest_path = canonical_dest
            .as_deref()
            .or_else(|| roots.dest_path().map(DestRootPath::as_path));
        #[cfg(not(debug_assertions))]
        let dest_path = roots.dest_path().map(DestRootPath::as_path);
        #[cfg(debug_assertions)]
        let share_path = canonical_share
            .as_deref()
            .or_else(|| roots.share_path().map(ShareRootPath::as_path));
        #[cfg(not(debug_assertions))]
        let share_path = roots.share_path().map(ShareRootPath::as_path);
        let dest_str = match dest_path {
            Some(path) => Some(path_to_utf8(KEY_LIBRARY_DEST_ROOT, path)?),
            None => None,
        };
        let uuid_str = roots
            .dest
            .as_ref()
            .and_then(|dest| dest.sentinel_uuid.as_ref())
            .map(SentinelUuid::as_str);
        let share_str = match share_path {
            Some(path) => Some(path_to_utf8(KEY_LIBRARY_SHARE_ROOT, path)?),
            None => None,
        };
        let now = now_iso();

        self.db.transaction(|tx| {
            match dest_str {
                Some(dest_val) => {
                    upsert_setting(tx, KEY_LIBRARY_DEST_ROOT, dest_val, &now)?;
                    match uuid_str {
                        Some(uuid_val) => {
                            upsert_setting(tx, KEY_LIBRARY_DEST_SENTINEL_UUID, uuid_val, &now)?;
                        }
                        None => delete_setting(tx, KEY_LIBRARY_DEST_SENTINEL_UUID)?,
                    }
                }
                None => {
                    delete_setting(tx, KEY_LIBRARY_DEST_ROOT)?;
                    delete_setting(tx, KEY_LIBRARY_DEST_SENTINEL_UUID)?;
                }
            }
            match share_str {
                Some(share_val) => upsert_setting(tx, KEY_LIBRARY_SHARE_ROOT, share_val, &now)?,
                None => delete_setting(tx, KEY_LIBRARY_SHARE_ROOT)?,
            }
            Ok(())
        })
    }

    /// Read one namespaced setting through [`AppDb::read`].
    pub fn get_entry(&self, key: &SettingKey) -> Result<Option<String>, SettingsError> {
        self.db.read(|conn| {
            let value = conn
                .query_row(
                    "SELECT value FROM settings WHERE key = ?1",
                    [key.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(value)
        })
    }

    /// Read a `"true"` or `"false"` setting. False when unset.
    fn get_flag(&self, key: &SettingKey) -> Result<bool, SettingsError> {
        match self.get_entry(key)?.as_deref() {
            None | Some("false") => Ok(false),
            Some("true") => Ok(true),
            Some(other) => Err(SettingsError::CorruptValue {
                key: key.to_string(),
                reason: format!("expected \"true\" or \"false\", found {other:?}"),
            }),
        }
    }

    /// Whether the Dock icon is hidden while the window is closed (`ui.hide_dock_icon_when_closed`).
    /// False when unset.
    pub fn hide_dock_icon_when_closed(&self) -> Result<bool, SettingsError> {
        let key = SettingKey::ui(UI_HIDE_DOCK_ICON_WHEN_CLOSED)?;
        self.get_flag(&key)
    }

    /// Turn the Dock icon setting on or off. Writing the stored value again changes nothing.
    pub fn set_hide_dock_icon_when_closed(&self, hide: bool) -> Result<(), SettingsError> {
        let key = SettingKey::ui(UI_HIDE_DOCK_ICON_WHEN_CLOSED)?;
        let value = if hide { "true" } else { "false" }.to_string();
        self.apply_writes(&[SettingWrite::Set { key, value }])
    }

    /// Whether the user finished onboarding (`ui.onboarding_completed`). False when unset.
    pub fn onboarding_completed(&self) -> Result<bool, SettingsError> {
        let key = SettingKey::ui(UI_ONBOARDING_COMPLETED)?;
        self.get_flag(&key)
    }

    /// Record that the user finished onboarding. Recording it again changes nothing.
    pub fn record_onboarding_completed(&self) -> Result<(), SettingsError> {
        let key = SettingKey::ui(UI_ONBOARDING_COMPLETED)?;
        self.apply_writes(&[SettingWrite::Set {
            key,
            value: "true".to_string(),
        }])
    }

    /// Whether the main window shows onboarding: only with no dest root and no recorded
    /// completion, so an app folder with a dest root never shows it, and clearing the dest root
    /// after onboarding does not bring it back.
    pub fn onboarding_due(&self) -> Result<bool, SettingsError> {
        Ok(self.library_roots()?.dest.is_none() && !self.onboarding_completed()?)
    }

    /// Read all entries under `namespace` in one [`AppDb::read`] snapshot.
    ///
    /// Returned map keys omit the `<namespace>.` prefix (for example `"scheduled_time"` rather
    /// than `"engine.scheduled_time"`).
    pub fn list_namespace(
        &self,
        namespace: SettingNamespace,
    ) -> Result<BTreeMap<String, String>, SettingsError> {
        let lower = format!("{}.", namespace.prefix());
        let upper = format!("{}/", namespace.prefix());
        self.db.read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT key, value FROM settings WHERE key > ?1 AND key < ?2 ORDER BY key",
            )?;
            let mut rows = stmt.query([&lower, &upper])?;
            let mut entries = BTreeMap::new();
            while let Some(row) = rows.next()? {
                let full_key: String = row.get(0)?;
                let value: String = row.get(1)?;
                if let Some(name) = full_key.strip_prefix(&lower) {
                    entries.insert(name.to_string(), value);
                }
            }
            Ok(entries)
        })
    }

    /// Apply a batch of namespaced writes atomically in one [`AppDb::transaction`].
    pub fn apply_writes(&self, writes: &[SettingWrite]) -> Result<(), SettingsError> {
        if writes.is_empty() {
            return Ok(());
        }
        let now = now_iso();
        self.db.transaction(|tx| {
            let mut upsert_stmt = tx.prepare_cached(UPSERT_SETTING_SQL)?;
            let mut delete_stmt = tx.prepare_cached(DELETE_SETTING_SQL)?;
            for write in writes {
                match write {
                    SettingWrite::Set { key, value } => {
                        upsert_stmt.execute(params![key.as_str(), value.as_str(), &now])?;
                    }
                    SettingWrite::Remove { key } => {
                        delete_stmt.execute([key.as_str()])?;
                    }
                }
            }
            Ok(())
        })
    }

    /// Run the one-time Phase 1 legacy library-root migration using on-disk `.soulsync-dest`
    /// inspection via [`crate::dest_sentinel::read_sentinel`].
    ///
    /// Must run at startup before any library scan or analysis starts. Safe and idempotent on
    /// repeated calls.
    pub fn migrate_legacy_library_roots(
        &self,
        plan: &LegacyMigrationPlan,
    ) -> Result<LibraryRootMigrationOutcome, SettingsError> {
        self.migrate_legacy_library_roots_with(plan, crate::dest_sentinel::read_sentinel)
    }

    /// Run the one-time Phase 1 legacy library-root migration with an injected sentinel reader.
    ///
    /// Lets synthetic tests exercise `/Volumes/<vol>/<subdir>` share-root derivation and sentinel
    /// UUID adoption for Case 1 and Case 2 without reading `/Volumes/External` on disk.
    pub fn migrate_legacy_library_roots_with<F>(
        &self,
        plan: &LegacyMigrationPlan,
        read_sentinel: F,
    ) -> Result<LibraryRootMigrationOutcome, SettingsError>
    where
        F: FnOnce(&DestRootPath) -> Result<Option<DestSentinel>, DestSentinelError>,
    {
        let (settings_non_empty, has_files_rows) = self.db.read(|conn| {
            let non_empty: bool =
                conn.query_row("SELECT EXISTS (SELECT 1 FROM settings)", [], |row| {
                    row.get(0)
                })?;
            let has_files: bool = if non_empty {
                false
            } else {
                conn.query_row("SELECT EXISTS (SELECT 1 FROM files)", [], |row| row.get(0))?
            };
            Ok::<_, SettingsError>((non_empty, has_files))
        })?;

        if settings_non_empty {
            return Ok(LibraryRootMigrationOutcome::AlreadyMigrated);
        }

        #[cfg(debug_assertions)]
        if let Some(limit) = &self.root_limit {
            if let Err(err) = limit.require_valid() {
                tracing::warn!(
                    "verify root limit refused legacy library root migration: {err}; leaving roots unset"
                );
                return Ok(LibraryRootMigrationOutcome::RefusedByRootLimit);
            }
        }

        enum PlannedSource {
            ConfigJson,
            LegacyDefault,
        }

        struct PlannedRoots {
            source: PlannedSource,
            roots: LibraryRoots,
            dest_str: String,
            share_str: Option<String>,
        }

        // All filesystem I/O (reading config.json and probing .soulsync-dest) runs outside any
        // AppDb lock (CODING_STANDARDS.md rule 3).
        let candidate = if let Some(dest_root) = read_legacy_config_json(&plan.config_json_path)? {
            Some((PlannedSource::ConfigJson, dest_root))
        } else if let (true, Some(default_root)) = (has_files_rows, &plan.legacy_default_dest_root)
        {
            Some((PlannedSource::LegacyDefault, default_root.clone()))
        } else {
            None
        };

        let planned = if let Some((source, dest_root)) = candidate {
            let share = derive_safe_share_parent(&dest_root);
            #[cfg(debug_assertions)]
            let (dest_root, share) = {
                let context = match source {
                    PlannedSource::ConfigJson => format!(
                        "legacy library root migration from {}",
                        plan.config_json_path.display()
                    ),
                    PlannedSource::LegacyDefault => {
                        "legacy default library root migration".to_string()
                    }
                };
                match self.canonicalize_roots_for_limit(
                    Some(dest_root),
                    share,
                    &context,
                    "leaving roots unset",
                )? {
                    Some(CheckedRootPaths {
                        dest: Some(dest_root),
                        share,
                    }) => (dest_root, share),
                    Some(CheckedRootPaths { dest: None, .. }) | None => {
                        return Ok(LibraryRootMigrationOutcome::RefusedByRootLimit);
                    }
                }
            };
            let sentinel_uuid = read_sentinel(&dest_root)?.map(|sentinel| sentinel.volume_uuid);
            let dest_str = path_to_utf8(KEY_LIBRARY_DEST_ROOT, dest_root.as_path())?.to_string();
            let share_str = match &share {
                Some(path) => {
                    Some(path_to_utf8(KEY_LIBRARY_SHARE_ROOT, path.as_path())?.to_string())
                }
                None => None,
            };
            Some(PlannedRoots {
                source,
                roots: LibraryRoots {
                    dest: Some(ConfiguredDestRoot {
                        path: dest_root,
                        sentinel_uuid,
                    }),
                    share,
                },
                dest_str,
                share_str,
            })
        } else {
            None
        };

        let now = now_iso();
        self.db.transaction(|tx| {
            let already_populated: bool =
                tx.query_row("SELECT EXISTS (SELECT 1 FROM settings)", [], |row| {
                    row.get(0)
                })?;
            if already_populated {
                return Ok(LibraryRootMigrationOutcome::AlreadyMigrated);
            }

            match planned {
                Some(PlannedRoots {
                    source,
                    roots,
                    dest_str,
                    share_str,
                }) => {
                    upsert_setting(tx, KEY_LIBRARY_DEST_ROOT, &dest_str, &now)?;
                    if let Some(uuid) = roots.dest_sentinel_uuid() {
                        upsert_setting(tx, KEY_LIBRARY_DEST_SENTINEL_UUID, uuid.as_str(), &now)?;
                    }
                    if let Some(share_val) = share_str.as_deref() {
                        upsert_setting(tx, KEY_LIBRARY_SHARE_ROOT, share_val, &now)?;
                    }
                    upsert_setting(tx, KEY_LIBRARY_ROOTS_MIGRATED, MIGRATED_MARKER_VALUE, &now)?;
                    match source {
                        PlannedSource::ConfigJson => {
                            Ok(LibraryRootMigrationOutcome::MigratedFromConfigJson(roots))
                        }
                        PlannedSource::LegacyDefault => Ok(
                            LibraryRootMigrationOutcome::MigratedFromLegacyDefault(roots),
                        ),
                    }
                }
                None => {
                    upsert_setting(tx, KEY_LIBRARY_ROOTS_MIGRATED, MIGRATED_MARKER_VALUE, &now)?;
                    Ok(LibraryRootMigrationOutcome::InitializedUnset)
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    use rusqlite::Connection;

    use crate::dest_sentinel::{adopt_or_create, sentinel_path};
    use crate::library_db::LibraryDb;

    fn open_in_memory_store() -> (Arc<AppDb>, SettingsStore) {
        let db = Arc::new(AppDb::open_in_memory(&[crate::core_migrations()]).expect("open mem db"));
        let store = SettingsStore::new(Arc::clone(&db));
        (db, store)
    }

    #[test]
    fn hide_dock_icon_when_closed_is_false_when_unset_and_round_trips_under_ui() {
        let (_db, store) = open_in_memory_store();
        assert!(!store.hide_dock_icon_when_closed().expect("read unset"));

        store
            .set_hide_dock_icon_when_closed(true)
            .expect("turn the setting on");
        assert!(store.hide_dock_icon_when_closed().expect("read on"));
        let key = SettingKey::ui("hide_dock_icon_when_closed").expect("valid ui key");
        assert_eq!(
            store.get_entry(&key).expect("read raw entry").as_deref(),
            Some("true")
        );

        // Writing the same value again changes nothing.
        store
            .set_hide_dock_icon_when_closed(true)
            .expect("turn the setting on again");
        assert!(store.hide_dock_icon_when_closed().expect("read on again"));

        store
            .set_hide_dock_icon_when_closed(false)
            .expect("turn the setting off");
        assert!(!store.hide_dock_icon_when_closed().expect("read off"));
        assert_eq!(
            store.get_entry(&key).expect("read raw entry").as_deref(),
            Some("false")
        );
    }

    #[test]
    fn hide_dock_icon_when_closed_refuses_a_stored_value_that_is_not_a_boolean() {
        let (_db, store) = open_in_memory_store();
        let key = SettingKey::ui("hide_dock_icon_when_closed").expect("valid ui key");
        for raw in ["1", "True", "", "yes"] {
            store
                .apply_writes(&[SettingWrite::Set {
                    key: key.clone(),
                    value: raw.to_string(),
                }])
                .expect("store the raw value");
            let err = store
                .hide_dock_icon_when_closed()
                .expect_err("a non-boolean value is refused");
            assert!(
                matches!(err, SettingsError::CorruptValue { ref key, .. } if key == "ui.hide_dock_icon_when_closed"),
                "{raw:?}: {err:?}"
            );
        }
    }

    #[test]
    fn hide_dock_icon_when_closed_leaves_the_other_settings_alone() {
        let (_db, store) = open_in_memory_store();
        let engine_key = SettingKey::engine("built_in_engine").expect("valid engine key");
        store
            .apply_writes(&[SettingWrite::Set {
                key: engine_key.clone(),
                value: "true".to_string(),
            }])
            .expect("set the engine switch");
        store
            .set_hide_dock_icon_when_closed(true)
            .expect("turn the setting on");
        assert_eq!(
            store.get_entry(&engine_key).expect("read").as_deref(),
            Some("true")
        );
        assert_eq!(
            store
                .list_namespace(SettingNamespace::Ui)
                .expect("list ui")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![("hide_dock_icon_when_closed".to_string(), "true".to_string())]
        );
    }

    fn set_fixture_dest_root(store: &SettingsStore, dir: &Path) {
        let dest = DestRootPath::from_path(dir.to_path_buf()).expect("absolute dest root");
        let sentinel = adopt_or_create(&dest)
            .expect("write the dest sentinel")
            .into_sentinel();
        store
            .set_dest_root(&dest, &sentinel.volume_uuid)
            .expect("set the dest root");
    }

    #[test]
    fn onboarding_completed_is_false_until_recorded_and_recording_it_twice_keeps_it() {
        let (_db, store) = open_in_memory_store();
        assert!(!store.onboarding_completed().expect("read unset"));

        store
            .record_onboarding_completed()
            .expect("record completion");
        assert!(store.onboarding_completed().expect("read recorded"));
        let key = SettingKey::ui("onboarding_completed").expect("valid ui key");
        assert_eq!(
            store.get_entry(&key).expect("read raw entry").as_deref(),
            Some("true")
        );

        store
            .record_onboarding_completed()
            .expect("record completion again");
        assert!(store.onboarding_completed().expect("read recorded again"));
    }

    #[test]
    fn onboarding_completed_refuses_a_stored_value_that_is_not_a_boolean() {
        let (_db, store) = open_in_memory_store();
        let key = SettingKey::ui("onboarding_completed").expect("valid ui key");
        store
            .apply_writes(&[SettingWrite::Set {
                key,
                value: "yes".to_string(),
            }])
            .expect("store the raw value");
        let err = store
            .onboarding_completed()
            .expect_err("a non-boolean value is refused");
        assert!(
            matches!(err, SettingsError::CorruptValue { ref key, .. } if key == "ui.onboarding_completed"),
            "{err:?}"
        );
    }

    #[test]
    fn onboarding_shows_only_with_no_dest_root_and_no_recorded_completion() {
        let temp = tempfile::tempdir().expect("tempdir");
        for (dest_root_set, completed, shows) in [
            (false, false, true),
            (false, true, false),
            (true, false, false),
            (true, true, false),
        ] {
            let (_db, store) = open_in_memory_store();
            if dest_root_set {
                set_fixture_dest_root(&store, temp.path());
            }
            if completed {
                store
                    .record_onboarding_completed()
                    .expect("record completion");
            }
            assert_eq!(
                store.onboarding_due().expect("read the rule"),
                shows,
                "dest root set: {dest_root_set}, completed: {completed}"
            );
        }
    }

    #[test]
    fn a_dest_root_cleared_after_completion_does_not_bring_onboarding_back() {
        let temp = tempfile::tempdir().expect("tempdir");
        let (_db, store) = open_in_memory_store();
        set_fixture_dest_root(&store, temp.path());
        store
            .record_onboarding_completed()
            .expect("record completion");
        store
            .set_library_roots(&LibraryRoots::default())
            .expect("clear the roots");
        assert!(store.library_roots().expect("read roots").dest.is_none());
        assert!(!store.onboarding_due().expect("read the rule"));
    }

    #[test]
    fn in_memory_settings_store_round_trips_typed_library_roots_and_preserves_siblings() {
        let (_db, store) = open_in_memory_store();

        let initial = store.library_roots().expect("read empty roots");
        assert_eq!(initial, LibraryRoots::default());
        assert!(initial.is_empty());
        assert!(!initial.is_dest_available());

        let dest_a = DestRootPath::parse("/Users/test/Music/SoulseekSync").expect("dest a");
        let uuid_a = SentinelUuid::parse("UUID-AAA-111").expect("uuid a");
        let share_a = ShareRootPath::parse("/Users/test/Music").expect("share a");

        store
            .set_dest_root(&dest_a, &uuid_a)
            .expect("set dest root a");
        assert_eq!(
            store.library_roots().expect("read after set_dest_root"),
            LibraryRoots {
                dest: Some(ConfiguredDestRoot {
                    path: dest_a.clone(),
                    sentinel_uuid: Some(uuid_a.clone()),
                }),
                share: None,
            }
        );

        store
            .set_share_root(Some(&share_a))
            .expect("set share root a");
        assert_eq!(
            store.library_roots().expect("read after set_share_root"),
            LibraryRoots {
                dest: Some(ConfiguredDestRoot {
                    path: dest_a.clone(),
                    sentinel_uuid: Some(uuid_a.clone()),
                }),
                share: Some(share_a.clone()),
            }
        );

        // Updating dest root preserves share root.
        let dest_b = DestRootPath::parse("/Users/test/Audio/Drops").expect("dest b");
        let uuid_b = SentinelUuid::parse("UUID-BBB-222").expect("uuid b");
        store
            .set_dest_root(&dest_b, &uuid_b)
            .expect("update dest root to b");
        assert_eq!(
            store.library_roots().expect("read after dest update"),
            LibraryRoots {
                dest: Some(ConfiguredDestRoot {
                    path: dest_b.clone(),
                    sentinel_uuid: Some(uuid_b.clone()),
                }),
                share: Some(share_a.clone()),
            }
        );

        // Clearing share root preserves dest root and UUID.
        store.set_share_root(None).expect("clear share root");
        assert_eq!(
            store.library_roots().expect("read after share clear"),
            LibraryRoots {
                dest: Some(ConfiguredDestRoot {
                    path: dest_b,
                    sentinel_uuid: Some(uuid_b),
                }),
                share: None,
            }
        );

        // Replacing full LibraryRoots with sentinel_uuid = None clears the prior UUID row.
        let without_uuid = LibraryRoots {
            dest: Some(ConfiguredDestRoot {
                path: dest_a,
                sentinel_uuid: None,
            }),
            share: Some(share_a),
        };
        store
            .set_library_roots(&without_uuid)
            .expect("replace roots without uuid");
        assert_eq!(
            store.library_roots().expect("read roots without uuid"),
            without_uuid
        );

        // Replacing with empty LibraryRoots clears all library root rows idempotently.
        store
            .set_library_roots(&LibraryRoots::default())
            .expect("clear all roots");
        store
            .set_library_roots(&LibraryRoots::default())
            .expect("clear all roots twice");
        assert_eq!(
            store.library_roots().expect("read cleared roots"),
            LibraryRoots::default()
        );
    }

    #[test]
    fn library_roots_rejects_corrupt_persisted_rows() {
        // Orphaned sentinel UUID without a dest root.
        let (db, store) = open_in_memory_store();
        db.transaction(|tx| {
            tx.execute(
                "INSERT INTO settings (key, value, updated_at) VALUES (?1, ?2, ?3)",
                [
                    "library.dest_sentinel_uuid",
                    "ORPHAN-UUID",
                    "2026-12-06T00:00:00Z",
                ],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("seed orphan uuid");
        let err = store.library_roots().unwrap_err();
        assert!(
            matches!(err, SettingsError::CorruptValue { ref key, .. } if key == "library.dest_sentinel_uuid"),
            "expected CorruptValue for orphan uuid, got {err:?}"
        );

        // Blank sentinel UUID alongside a valid dest root.
        let (db, store) = open_in_memory_store();
        db.transaction(|tx| {
            tx.execute(
                "INSERT INTO settings (key, value, updated_at) VALUES (?1, ?2, ?3)",
                [
                    "library.dest_root",
                    "/Users/test/Music",
                    "2026-12-06T00:00:00Z",
                ],
            )?;
            tx.execute(
                "INSERT INTO settings (key, value, updated_at) VALUES (?1, ?2, ?3)",
                ["library.dest_sentinel_uuid", "   ", "2026-12-06T00:00:00Z"],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("seed blank uuid");
        let err = store.library_roots().unwrap_err();
        assert!(
            matches!(err, SettingsError::CorruptValue { ref key, .. } if key == "library.dest_sentinel_uuid"),
            "expected CorruptValue for blank uuid, got {err:?}"
        );

        // Relative dest root path.
        let (db, store) = open_in_memory_store();
        db.transaction(|tx| {
            tx.execute(
                "INSERT INTO settings (key, value, updated_at) VALUES (?1, ?2, ?3)",
                ["library.dest_root", "relative/path", "2026-12-06T00:00:00Z"],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("seed relative dest");
        let err = store.library_roots().unwrap_err();
        assert!(
            matches!(
                err,
                SettingsError::InvalidRootPath(RootPathError::NotAbsolute { .. })
            ),
            "expected InvalidRootPath::NotAbsolute, got {err:?}"
        );

        // Empty share root path.
        let (db, store) = open_in_memory_store();
        db.transaction(|tx| {
            tx.execute(
                "INSERT INTO settings (key, value, updated_at) VALUES (?1, ?2, ?3)",
                ["library.share_root", "   ", "2026-12-06T00:00:00Z"],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("seed empty share");
        let err = store.library_roots().unwrap_err();
        assert!(
            matches!(err, SettingsError::InvalidRootPath(RootPathError::Empty)),
            "expected InvalidRootPath::Empty, got {err:?}"
        );
    }

    #[test]
    fn library_roots_is_dest_available_reflects_on_disk_sentinel_state() {
        let (_db, store) = open_in_memory_store();
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest = DestRootPath::from_path(tmp.path().to_path_buf()).expect("dest root");

        let sentinel = adopt_or_create(&dest)
            .expect("create sentinel")
            .into_sentinel();
        store
            .set_dest_root(&dest, &sentinel.volume_uuid)
            .expect("save dest root");
        assert!(store
            .library_roots()
            .expect("load roots")
            .is_dest_available());

        // Mismatched stored UUID reports unavailable.
        let wrong_uuid = SentinelUuid::parse("MISMATCHED-UUID").expect("wrong uuid");
        store
            .set_dest_root(&dest, &wrong_uuid)
            .expect("save mismatched uuid");
        assert!(!store
            .library_roots()
            .expect("load roots")
            .is_dest_available());

        // Restoring matching UUID reports available again, then removing sentinel reports unavailable.
        store
            .set_dest_root(&dest, &sentinel.volume_uuid)
            .expect("restore uuid");
        assert!(store
            .library_roots()
            .expect("load roots")
            .is_dest_available());
        fs::remove_file(sentinel_path(&dest)).expect("remove sentinel");
        assert!(!store
            .library_roots()
            .expect("load roots")
            .is_dest_available());
    }

    #[test]
    fn core_migration_4_upgrades_user_version_2_and_3_databases_and_reopens_idempotently() {
        let tmp = tempfile::tempdir().expect("tempdir");

        // Case 1: legacy PRAGMA user_version = 2 database (owner's pre-Phase-0 shape: no tags.colour).
        let v2_path = tmp.path().join("legacy_v2.db");
        {
            let conn = Connection::open(&v2_path).expect("open v2 db");
            conn.execute_batch(
                "CREATE TABLE files (
                     file_id INTEGER PRIMARY KEY,
                     abs_path TEXT NOT NULL UNIQUE,
                     inode INTEGER NOT NULL,
                     size_bytes INTEGER NOT NULL,
                     mtime_ns INTEGER NOT NULL,
                     last_seen_at TEXT NOT NULL,
                     vanished_at TEXT
                 );
                 CREATE INDEX files_inode_size ON files (inode, size_bytes);
                 CREATE TABLE tags (
                     tag_id INTEGER PRIMARY KEY AUTOINCREMENT,
                     name TEXT NOT NULL,
                     name_key TEXT NOT NULL UNIQUE,
                     created_at TEXT NOT NULL
                 );
                 CREATE TABLE file_tags (
                     file_id INTEGER NOT NULL REFERENCES files (file_id) ON DELETE CASCADE,
                     tag_id INTEGER NOT NULL REFERENCES tags (tag_id) ON DELETE CASCADE,
                     added_at TEXT NOT NULL,
                     PRIMARY KEY (file_id, tag_id)
                 );
                 CREATE INDEX file_tags_tag ON file_tags (tag_id);
                 CREATE TABLE analysis (
                     file_id INTEGER PRIMARY KEY REFERENCES files (file_id) ON DELETE CASCADE,
                     status TEXT NOT NULL,
                     key_camelot TEXT,
                     bpm REAL,
                     key_analyzer TEXT NOT NULL,
                     bpm_analyzer TEXT NOT NULL,
                     analyzed_at TEXT NOT NULL,
                     error TEXT,
                     fill_empty_write TEXT NOT NULL,
                     written_key TEXT,
                     written_bpm INTEGER
                 );
                 INSERT INTO files (file_id, abs_path, inode, size_bytes, mtime_ns, last_seen_at)
                 VALUES (1, '/tmp/music/a.wav', 10, 1024, 5, '2026-12-01T00:00:00Z');
                 INSERT INTO tags (tag_id, name, name_key, created_at)
                 VALUES (1, 'Warmup', 'warmup', '2026-12-01T00:00:00Z');
                 PRAGMA user_version = 2;",
            )
            .expect("seed v2 db");
        }

        let dest = DestRootPath::parse("/tmp/synthetic-dest").expect("dest");
        let uuid = SentinelUuid::parse("SYNTHETIC-UUID-V2").expect("uuid");
        {
            let db =
                Arc::new(AppDb::open(&v2_path, &[crate::core_migrations()]).expect("upgrade v2"));
            let store = SettingsStore::new(Arc::clone(&db));
            let lib_db = LibraryDb::new(Arc::clone(&db));

            // Both migration 3 (tag colour) and migration 4 (settings) ran, updating user_version to 4.
            let uv: i64 = db
                .read(|conn| {
                    let v = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
                    Ok::<_, AppDbError>(v)
                })
                .expect("read user_version");
            assert_eq!(uv, SETTINGS_MIGRATION_VERSION);

            let versions: Vec<(String, i64)> = db
                .read(|conn| {
                    let mut stmt = conn.prepare(
                        "SELECT scope, version FROM schema_migrations ORDER BY scope, version",
                    )?;
                    let rows = stmt
                        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                        .collect::<Result<Vec<_>, _>>()?;
                    Ok::<_, AppDbError>(rows)
                })
                .expect("read schema_migrations");
            assert_eq!(
                versions,
                vec![
                    ("core".to_string(), 1),
                    ("core".to_string(), 2),
                    ("core".to_string(), 3),
                    ("core".to_string(), 4),
                ]
            );

            let tags = lib_db.list_tags().expect("list migrated tags");
            assert_eq!(tags.len(), 1);
            assert!(!tags[0].colour.is_empty());

            store
                .set_dest_root(&dest, &uuid)
                .expect("persist dest on upgraded v2 db");
        }

        // Reopen idempotently and confirm persisted settings and user_version = 4.
        {
            let db =
                Arc::new(AppDb::open(&v2_path, &[crate::core_migrations()]).expect("reopen v2"));
            let store = SettingsStore::new(Arc::clone(&db));
            assert_eq!(
                store.library_roots().expect("read persisted roots"),
                LibraryRoots {
                    dest: Some(ConfiguredDestRoot {
                        path: dest.clone(),
                        sentinel_uuid: Some(uuid.clone()),
                    }),
                    share: None,
                }
            );
        }
        {
            let raw = Connection::open(&v2_path).expect("raw check v2");
            let uv: i64 = raw
                .query_row("PRAGMA user_version", [], |r| r.get(0))
                .expect("read raw user_version");
            assert_eq!(uv, 4);
        }

        // Case 2: legacy PRAGMA user_version = 3 database upgrades cleanly to 4.
        let v3_path = tmp.path().join("legacy_v3.db");
        {
            let conn = Connection::open(&v3_path).expect("open v3 db");
            conn.execute_batch(
                "CREATE TABLE files (
                     file_id INTEGER PRIMARY KEY,
                     abs_path TEXT NOT NULL UNIQUE,
                     inode INTEGER NOT NULL,
                     size_bytes INTEGER NOT NULL,
                     mtime_ns INTEGER NOT NULL,
                     last_seen_at TEXT NOT NULL,
                     vanished_at TEXT
                 );
                 CREATE TABLE tags (
                     tag_id INTEGER PRIMARY KEY AUTOINCREMENT,
                     name TEXT NOT NULL,
                     name_key TEXT NOT NULL UNIQUE,
                     created_at TEXT NOT NULL,
                     colour TEXT NOT NULL DEFAULT ''
                 );
                 CREATE TABLE file_tags (
                     file_id INTEGER NOT NULL REFERENCES files (file_id) ON DELETE CASCADE,
                     tag_id INTEGER NOT NULL REFERENCES tags (tag_id) ON DELETE CASCADE,
                     added_at TEXT NOT NULL,
                     PRIMARY KEY (file_id, tag_id)
                 );
                 CREATE TABLE analysis (
                     file_id INTEGER PRIMARY KEY REFERENCES files (file_id) ON DELETE CASCADE,
                     status TEXT NOT NULL,
                     key_camelot TEXT,
                     bpm REAL,
                     key_analyzer TEXT NOT NULL,
                     bpm_analyzer TEXT NOT NULL,
                     analyzed_at TEXT NOT NULL,
                     error TEXT,
                     fill_empty_write TEXT NOT NULL,
                     written_key TEXT,
                     written_bpm INTEGER
                 );
                 INSERT INTO tags (tag_id, name, name_key, created_at, colour)
                 VALUES (1, 'Peak', 'peak', '2026-12-01T00:00:00Z', '#F87171');
                 PRAGMA user_version = 3;",
            )
            .expect("seed v3 db");
        }
        {
            let db =
                Arc::new(AppDb::open(&v3_path, &[crate::core_migrations()]).expect("upgrade v3"));
            let store = SettingsStore::new(Arc::clone(&db));
            let lib_db = LibraryDb::new(Arc::clone(&db));

            let uv: i64 = db
                .read(|conn| {
                    let v = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
                    Ok::<_, AppDbError>(v)
                })
                .expect("read v3 upgraded user_version");
            assert_eq!(uv, 4);
            assert_eq!(lib_db.list_tags().expect("v3 tags")[0].colour, "#F87171");

            let share = ShareRootPath::parse("/tmp/synthetic-share").expect("share");
            store
                .set_share_root(Some(&share))
                .expect("write share on upgraded v3 db");
            assert_eq!(
                store.library_roots().expect("read v3 upgraded roots").share,
                Some(share)
            );
        }
    }

    #[test]
    fn namespaced_entries_validate_keys_isolate_namespaces_and_apply_batches_atomically() {
        let (_db, store) = open_in_memory_store();

        // Key validation.
        let engine_time = SettingKey::engine("scheduled_time").expect("valid engine key");
        let engine_nested = SettingKey::engine("search.max_retries").expect("nested engine key");
        let ui_theme = SettingKey::ui("theme.mode").expect("valid ui key");
        assert_eq!(engine_time.as_str(), "engine.scheduled_time");
        assert_eq!(engine_time.namespace(), SettingNamespace::Engine);
        assert_eq!(ui_theme.as_str(), "ui.theme.mode");
        assert_eq!(ui_theme.namespace(), SettingNamespace::Ui);

        for invalid in [
            "",
            ".leading",
            "trailing.",
            "a..b",
            "UpperCase",
            "bad-dash",
            "has space",
        ] {
            assert!(
                matches!(
                    SettingKey::engine(invalid),
                    Err(SettingsError::InvalidKey { .. })
                ),
                "expected InvalidKey for {invalid:?}"
            );
        }

        // Seed library roots so we can confirm namespace listings never leak library.* keys.
        let dest = DestRootPath::parse("/tmp/dest").expect("dest");
        let uuid = SentinelUuid::parse("UUID-NS").expect("uuid");
        store.set_dest_root(&dest, &uuid).expect("set dest");

        assert_eq!(store.get_entry(&engine_time).expect("missing entry"), None);
        assert!(store
            .list_namespace(SettingNamespace::Engine)
            .expect("empty engine")
            .is_empty());

        // Empty batch is a clean no-op.
        store.apply_writes(&[]).expect("empty batch");

        // Batch set across namespaces.
        store
            .apply_writes(&[
                SettingWrite::Set {
                    key: engine_time.clone(),
                    value: "04:00".to_string(),
                },
                SettingWrite::Set {
                    key: engine_nested.clone(),
                    value: "3".to_string(),
                },
                SettingWrite::Set {
                    key: ui_theme.clone(),
                    value: "dark".to_string(),
                },
            ])
            .expect("apply initial batch");

        assert_eq!(
            store.get_entry(&engine_time).expect("get engine_time"),
            Some("04:00".to_string())
        );
        assert_eq!(
            store
                .list_namespace(SettingNamespace::Engine)
                .expect("list engine"),
            BTreeMap::from([
                ("scheduled_time".to_string(), "04:00".to_string()),
                ("search.max_retries".to_string(), "3".to_string()),
            ])
        );
        assert_eq!(
            store.list_namespace(SettingNamespace::Ui).expect("list ui"),
            BTreeMap::from([("theme.mode".to_string(), "dark".to_string())])
        );

        // Update in place and remove in one batch, preserving ordering within the batch.
        store
            .apply_writes(&[
                SettingWrite::Set {
                    key: engine_time.clone(),
                    value: "06:30".to_string(),
                },
                SettingWrite::Remove {
                    key: engine_nested.clone(),
                },
                SettingWrite::Set {
                    key: ui_theme.clone(),
                    value: "light".to_string(),
                },
                SettingWrite::Remove {
                    key: ui_theme.clone(),
                },
            ])
            .expect("apply update/remove batch");

        assert_eq!(
            store
                .list_namespace(SettingNamespace::Engine)
                .expect("list engine after update"),
            BTreeMap::from([("scheduled_time".to_string(), "06:30".to_string())])
        );
        assert!(store
            .list_namespace(SettingNamespace::Ui)
            .expect("list ui after remove")
            .is_empty());

        // Library roots were unaffected.
        assert_eq!(
            store.library_roots().expect("roots intact").dest_path(),
            Some(&dest)
        );
    }

    #[test]
    fn file_backed_settings_reads_succeed_while_a_write_transaction_is_open() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("library.db");
        let db = Arc::new(AppDb::open(&path, &[crate::core_migrations()]).expect("open file db"));
        let store = Arc::new(SettingsStore::new(Arc::clone(&db)));

        let dest_before = DestRootPath::parse("/tmp/dest-before").expect("dest before");
        let uuid_before = SentinelUuid::parse("UUID-BEFORE").expect("uuid before");
        let engine_key = SettingKey::engine("scheduled_time").expect("engine key");
        store
            .set_dest_root(&dest_before, &uuid_before)
            .expect("seed dest before");
        store
            .apply_writes(&[SettingWrite::Set {
                key: engine_key.clone(),
                value: "03:00".to_string(),
            }])
            .expect("seed engine before");

        let (tx_open_send, tx_open_recv) = mpsc::channel();
        let (allow_commit_send, allow_commit_recv) = mpsc::channel();

        let writer_db = Arc::clone(&db);
        let writer = thread::spawn(move || {
            writer_db
                .transaction(|tx| {
                    tx.execute(
                        "UPDATE settings SET value = '/tmp/dest-after' WHERE key = 'library.dest_root'",
                        [],
                    )?;
                    tx.execute(
                        "UPDATE settings SET value = '05:00' WHERE key = 'engine.scheduled_time'",
                        [],
                    )?;
                    tx_open_send.send(()).expect("signal open write tx");
                    allow_commit_recv
                        .recv_timeout(Duration::from_secs(5))
                        .expect("wait for concurrent settings reads");
                    Ok::<_, AppDbError>(())
                })
                .expect("commit writer tx");
        });

        tx_open_recv
            .recv_timeout(Duration::from_secs(5))
            .expect("writer entered transaction");

        // Reads on SettingsStore must use AppDb::read() so they succeed immediately while
        // the writer holds an open transaction and observe the pre-commit snapshot.
        let (read_done_send, read_done_recv) = mpsc::channel();
        let reader_store = Arc::clone(&store);
        let reader_key = engine_key.clone();
        let reader = thread::spawn(move || {
            let roots = reader_store
                .library_roots()
                .expect("concurrent library_roots read");
            let entry = reader_store
                .get_entry(&reader_key)
                .expect("concurrent get_entry read");
            let ns = reader_store
                .list_namespace(SettingNamespace::Engine)
                .expect("concurrent list_namespace read");
            read_done_send
                .send((roots, entry, ns))
                .expect("send concurrent read results");
        });

        let (during_roots, during_entry, during_ns) = read_done_recv
            .recv_timeout(Duration::from_secs(5))
            .expect("SettingsStore reads must not block behind open writer transaction");
        assert_eq!(during_roots.dest_path(), Some(&dest_before));
        assert_eq!(during_entry.as_deref(), Some("03:00"));
        assert_eq!(
            during_ns,
            BTreeMap::from([("scheduled_time".to_string(), "03:00".to_string())])
        );

        allow_commit_send.send(()).expect("allow writer commit");
        writer.join().expect("join writer");
        reader.join().expect("join reader");

        // Reads after commit observe the updated values.
        assert_eq!(
            store
                .library_roots()
                .expect("roots after commit")
                .dest_path(),
            Some(&DestRootPath::parse("/tmp/dest-after").expect("dest after"))
        );
        assert_eq!(
            store
                .get_entry(&engine_key)
                .expect("entry after commit")
                .as_deref(),
            Some("05:00")
        );
    }

    fn seed_v2_database_with_file(path: &Path) {
        let conn = Connection::open(path).expect("open v2 db");
        conn.execute_batch(
            "CREATE TABLE files (
                 file_id INTEGER PRIMARY KEY,
                 abs_path TEXT NOT NULL UNIQUE,
                 inode INTEGER NOT NULL,
                 size_bytes INTEGER NOT NULL,
                 mtime_ns INTEGER NOT NULL,
                 last_seen_at TEXT NOT NULL,
                 vanished_at TEXT
             );
             CREATE INDEX files_inode_size ON files (inode, size_bytes);
             CREATE TABLE tags (
                 tag_id INTEGER PRIMARY KEY AUTOINCREMENT,
                 name TEXT NOT NULL,
                 name_key TEXT NOT NULL UNIQUE,
                 created_at TEXT NOT NULL
             );
             CREATE TABLE file_tags (
                 file_id INTEGER NOT NULL REFERENCES files (file_id) ON DELETE CASCADE,
                 tag_id INTEGER NOT NULL REFERENCES tags (tag_id) ON DELETE CASCADE,
                 added_at TEXT NOT NULL,
                 PRIMARY KEY (file_id, tag_id)
             );
             CREATE INDEX file_tags_tag ON file_tags (tag_id);
             CREATE TABLE analysis (
                 file_id INTEGER PRIMARY KEY REFERENCES files (file_id) ON DELETE CASCADE,
                 status TEXT NOT NULL,
                 key_camelot TEXT,
                 bpm REAL,
                 key_analyzer TEXT NOT NULL,
                 bpm_analyzer TEXT NOT NULL,
                 analyzed_at TEXT NOT NULL,
                 error TEXT,
                 fill_empty_write TEXT NOT NULL,
                 written_key TEXT,
                 written_bpm INTEGER
             );
             INSERT INTO files (file_id, abs_path, inode, size_bytes, mtime_ns, last_seen_at)
             VALUES (1, '/synthetic/music/a.wav', 10, 1024, 5, '2026-12-01T00:00:00Z');
             INSERT INTO tags (tag_id, name, name_key, created_at)
             VALUES (1, 'Warmup', 'warmup', '2026-12-01T00:00:00Z');
             PRAGMA user_version = 2;",
        )
        .expect("seed v2 db");
    }

    fn insert_synthetic_file(db: &AppDb, abs_path: &str) {
        db.transaction(|tx| {
            tx.execute(
                "INSERT INTO files (abs_path, inode, size_bytes, mtime_ns, last_seen_at)
                 VALUES (?1, 42, 2048, 10, '2026-12-01T00:00:00Z')",
                [abs_path],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("insert synthetic file row");
    }

    #[test]
    fn migration_case_1_migrates_the_legacy_settings_file_adopts_sentinel_and_derives_share_once() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let unused_default =
            DestRootPath::from_path(tmp.path().join("unused-default")).expect("dest");

        // Subcase 1a: config.json points at a temp folder with an existing .soulsync-dest.
        let dest_with_sentinel = tmp.path().join("TempDestWithSentinel");
        fs::create_dir_all(&dest_with_sentinel).expect("create dest");
        let sentinel_file = dest_with_sentinel.join(".soulsync-dest");
        let raw_sentinel =
            "{\n  \"volume_uuid\": \"EXISTING-CASE1-UUID\",\n  \"created_at\": \"2026-11-01T00:00:00Z\"\n}\n";
        fs::write(&sentinel_file, raw_sentinel).expect("seed sentinel");

        let config_a = tmp.path().join("config-a.json");
        fs::write(
            &config_a,
            serde_json::json!({ "root_path": dest_with_sentinel.to_string_lossy() }).to_string(),
        )
        .expect("write config-a");

        let (db_a, store_a) = open_in_memory_store();
        // Even when files rows exist, config.json takes precedence (Case 1 over Case 2).
        insert_synthetic_file(&db_a, "/synthetic/existing.wav");
        let plan_a = LegacyMigrationPlan::new(config_a, unused_default.clone());
        let outcome_a = store_a
            .migrate_legacy_library_roots(&plan_a)
            .expect("case 1 with sentinel");
        let expected_a = LibraryRoots {
            dest: Some(ConfiguredDestRoot {
                path: DestRootPath::from_path(dest_with_sentinel.clone()).expect("dest path"),
                sentinel_uuid: Some(SentinelUuid::parse("EXISTING-CASE1-UUID").expect("uuid")),
            }),
            share: None,
        };
        assert_eq!(
            outcome_a,
            LibraryRootMigrationOutcome::MigratedFromConfigJson(expected_a.clone())
        );
        assert_eq!(store_a.library_roots().expect("read roots a"), expected_a);
        assert!(expected_a.is_dest_available());
        assert_eq!(
            fs::read_to_string(&sentinel_file).expect("sentinel untouched"),
            raw_sentinel
        );

        // Subcase 1b: config.json points at a temp folder without .soulsync-dest; migration
        // never creates one and leaves dest_available false.
        let dest_no_sentinel = tmp.path().join("TempDestNoSentinel");
        fs::create_dir_all(&dest_no_sentinel).expect("create dest no sentinel");
        let config_b = tmp.path().join("config-b.json");
        fs::write(
            &config_b,
            serde_json::json!({ "root_path": dest_no_sentinel.to_string_lossy() }).to_string(),
        )
        .expect("write config-b");

        let (_db_b, store_b) = open_in_memory_store();
        let plan_b = LegacyMigrationPlan::new(config_b, unused_default.clone());
        let outcome_b = store_b
            .migrate_legacy_library_roots(&plan_b)
            .expect("case 1 without sentinel");
        let expected_b = LibraryRoots {
            dest: Some(ConfiguredDestRoot {
                path: DestRootPath::from_path(dest_no_sentinel.clone()).expect("dest path b"),
                sentinel_uuid: None,
            }),
            share: None,
        };
        assert_eq!(
            outcome_b,
            LibraryRootMigrationOutcome::MigratedFromConfigJson(expected_b.clone())
        );
        assert!(!expected_b.is_dest_available());
        assert!(
            !dest_no_sentinel.join(".soulsync-dest").exists(),
            "migration must never create .soulsync-dest"
        );

        // Subcase 1c: config.json under /Volumes/<drive>/<subdir>/SoulseekSync derives share root
        // once and adopts sentinel through the injected reader without touching /Volumes on disk.
        let config_c = tmp.path().join("config-c.json");
        fs::write(
            &config_c,
            r#"{"root_path": "  /Volumes/SyntheticDrive/Audio/DJ/SoulseekSync  "}"#,
        )
        .expect("write config-c");
        let (_db_c, store_c) = open_in_memory_store();
        let plan_c = LegacyMigrationPlan::new(config_c, unused_default.clone());
        let outcome_c = store_c
            .migrate_legacy_library_roots_with(&plan_c, |dest| {
                assert_eq!(
                    dest.as_path(),
                    Path::new("/Volumes/SyntheticDrive/Audio/DJ/SoulseekSync")
                );
                Ok(Some(DestSentinel {
                    volume_uuid: SentinelUuid::parse("SYNTH-VOL-UUID-C").expect("uuid c"),
                    created_at: Some("2026-12-01T00:00:00Z".to_string()),
                }))
            })
            .expect("case 1 external volume");
        let expected_c = LibraryRoots {
            dest: Some(ConfiguredDestRoot {
                path: DestRootPath::parse("/Volumes/SyntheticDrive/Audio/DJ/SoulseekSync")
                    .expect("dest c"),
                sentinel_uuid: Some(SentinelUuid::parse("SYNTH-VOL-UUID-C").expect("uuid c")),
            }),
            share: Some(ShareRootPath::parse("/Volumes/SyntheticDrive/Audio/DJ").expect("share c")),
        };
        assert_eq!(
            outcome_c,
            LibraryRootMigrationOutcome::MigratedFromConfigJson(expected_c.clone())
        );
        assert_eq!(store_c.library_roots().expect("read roots c"), expected_c);

        // Subcase 1d: direct child of /Volumes/<drive> must never attach /Volumes/<drive> as share.
        let config_d = tmp.path().join("config-d.json");
        fs::write(
            &config_d,
            r#"{"root_path": "/Volumes/SyntheticDrive/SoulseekSync"}"#,
        )
        .expect("write config-d");
        let (_db_d, store_d) = open_in_memory_store();
        let plan_d = LegacyMigrationPlan::new(config_d, unused_default.clone());
        let outcome_d = store_d
            .migrate_legacy_library_roots_with(&plan_d, |_| Ok(None))
            .expect("case 1 volume root direct child");
        assert_eq!(
            outcome_d,
            LibraryRootMigrationOutcome::MigratedFromConfigJson(LibraryRoots {
                dest: Some(ConfiguredDestRoot {
                    path: DestRootPath::parse("/Volumes/SyntheticDrive/SoulseekSync")
                        .expect("dest d"),
                    sentinel_uuid: None,
                }),
                share: None,
            })
        );

        // Subcase 1e: invalid config.json returns LegacyConfig and does not mark migration done.
        for (label, payload) in [
            ("corrupt_json", "{broken"),
            ("empty_root_path", r#"{"root_path": "   "}"#),
            ("relative_root_path", r#"{"root_path": "relative/music"}"#),
        ] {
            let bad_cfg = tmp.path().join(format!("bad-{label}.json"));
            fs::write(&bad_cfg, payload).expect("write bad config");
            let (_db_bad, store_bad) = open_in_memory_store();
            let bad_plan = LegacyMigrationPlan::new(bad_cfg, unused_default.clone());
            let err = store_bad
                .migrate_legacy_library_roots_with(&bad_plan, |_| {
                    panic!("{label}: must not probe sentinel when config.json is invalid")
                })
                .unwrap_err();
            assert!(
                matches!(err, SettingsError::LegacyConfig { .. }),
                "{label}: expected LegacyConfig, got {err:?}"
            );
            // Because migration did not mark completion, fixing config.json allows a retry.
            let retry_plan =
                LegacyMigrationPlan::new(tmp.path().join("absent.json"), unused_default.clone());
            assert_eq!(
                store_bad
                    .migrate_legacy_library_roots_with(&retry_plan, |_| {
                        panic!("retry fresh case must not probe sentinel")
                    })
                    .expect("retry after failed config"),
                LibraryRootMigrationOutcome::InitializedUnset
            );
        }

        // Subcase 1f: corrupt .soulsync-dest returns Sentinel(Corrupt) without touching disk or
        // marking migration complete.
        let dest_corrupt = tmp.path().join("TempDestCorruptSentinel");
        fs::create_dir_all(&dest_corrupt).expect("create corrupt dest");
        let corrupt_sentinel = dest_corrupt.join(".soulsync-dest");
        fs::write(&corrupt_sentinel, b"{not json").expect("seed corrupt sentinel");
        let config_f = tmp.path().join("config-f.json");
        fs::write(
            &config_f,
            serde_json::json!({ "root_path": dest_corrupt.to_string_lossy() }).to_string(),
        )
        .expect("write config-f");
        let (_db_f, store_f) = open_in_memory_store();
        let plan_f = LegacyMigrationPlan::new(config_f, unused_default);
        let err_f = store_f.migrate_legacy_library_roots(&plan_f).unwrap_err();
        assert!(
            matches!(
                err_f,
                SettingsError::Sentinel(DestSentinelError::Corrupt { .. })
            ),
            "expected Sentinel(Corrupt), got {err_f:?}"
        );
        assert_eq!(
            fs::read(&corrupt_sentinel).expect("read corrupt"),
            b"{not json"
        );
    }

    #[test]
    fn production_plan_leaves_roots_unset_for_a_db_with_files_and_no_legacy_settings_file() {
        use crate::app_paths::DefaultAppDirs;

        let tmp = tempfile::tempdir().expect("tempdir");
        let v2_path = tmp.path().join("files_no_config.db");
        seed_v2_database_with_file(&v2_path);
        let paths = AppPaths::resolve(
            DefaultAppDirs {
                data_dir: tmp.path().join("data"),
                cache_dir: tmp.path().join("cache"),
            },
            None,
        );
        let plan = LegacyMigrationPlan::for_app_paths(&paths);

        let db = Arc::new(AppDb::open(&v2_path, &[crate::core_migrations()]).expect("open v2"));
        let store = SettingsStore::new(Arc::clone(&db));
        let outcome = store
            .migrate_legacy_library_roots_with(&plan, |_| {
                panic!("a plan with no fallback must not probe a sentinel")
            })
            .expect("migration");

        assert_eq!(outcome, LibraryRootMigrationOutcome::InitializedUnset);
        assert_eq!(
            store.library_roots().expect("read roots"),
            LibraryRoots {
                dest: None,
                share: None
            }
        );
    }

    #[test]
    fn migration_case_2_upgrades_user_version_2_db_with_files_and_adopts_or_leaves_sentinel_unset()
    {
        let tmp = tempfile::tempdir().expect("tempdir");

        // Subcase 2a: PRAGMA user_version = 2 DB with files rows, no config.json, synthetic
        // /Volumes/<drive>/MUSIC/SoulseekSync legacy default with an existing sentinel UUID.
        let v2_path = tmp.path().join("owner_like_v2.db");
        seed_v2_database_with_file(&v2_path);
        let synthetic_default =
            DestRootPath::parse("/Volumes/SyntheticDrive/MUSIC/SoulseekSync").expect("default");
        let missing_config = tmp.path().join("missing-config.json");

        {
            let db = Arc::new(AppDb::open(&v2_path, &[crate::core_migrations()]).expect("open v2"));
            let store = SettingsStore::new(Arc::clone(&db));
            let plan = LegacyMigrationPlan::new(missing_config.clone(), synthetic_default.clone());

            let outcome = store
                .migrate_legacy_library_roots_with(&plan, |dest| {
                    assert_eq!(dest, &synthetic_default);
                    Ok(Some(DestSentinel {
                        volume_uuid: SentinelUuid::parse("CASE2-ADOPTED-UUID").expect("uuid"),
                        created_at: Some("2026-10-01T00:00:00Z".to_string()),
                    }))
                })
                .expect("case 2 migration");

            let expected = LibraryRoots {
                dest: Some(ConfiguredDestRoot {
                    path: synthetic_default.clone(),
                    sentinel_uuid: Some(SentinelUuid::parse("CASE2-ADOPTED-UUID").expect("uuid")),
                }),
                share: Some(ShareRootPath::parse("/Volumes/SyntheticDrive/MUSIC").expect("share")),
            };
            assert_eq!(
                outcome,
                LibraryRootMigrationOutcome::MigratedFromLegacyDefault(expected.clone())
            );
            assert_eq!(
                store.library_roots().expect("read migrated roots"),
                expected
            );
        }

        // Reopen and confirm migrated roots persist and second run is a no-op.
        {
            let db =
                Arc::new(AppDb::open(&v2_path, &[crate::core_migrations()]).expect("reopen v2"));
            let store = SettingsStore::new(Arc::clone(&db));
            let plan = LegacyMigrationPlan::new(missing_config.clone(), synthetic_default.clone());
            let second = store
                .migrate_legacy_library_roots_with(&plan, |_| {
                    panic!("second migration run must not probe sentinel")
                })
                .expect("second migration");
            assert_eq!(second, LibraryRootMigrationOutcome::AlreadyMigrated);
            let roots = store.library_roots().expect("read after reopen");
            assert_eq!(roots.dest_path(), Some(&synthetic_default));
            assert_eq!(
                roots.dest_sentinel_uuid().map(SentinelUuid::as_str),
                Some("CASE2-ADOPTED-UUID")
            );
            assert_eq!(
                roots.share_path().map(ShareRootPath::as_path),
                Some(Path::new("/Volumes/SyntheticDrive/MUSIC"))
            );
        }

        // Subcase 2b: Case 2 on a temp folder with no sentinel (or unmounted volume): records
        // dest root with sentinel_uuid = None, dest_available = false, and creates no sentinel.
        let unmounted_dest_dir = tmp.path().join("FormerDefaultNoSentinel");
        fs::create_dir_all(&unmounted_dest_dir).expect("create former default dir");
        let (db_no_sentinel, store_no_sentinel) = open_in_memory_store();
        insert_synthetic_file(&db_no_sentinel, "/synthetic/track.wav");
        let plan_no_sentinel = LegacyMigrationPlan::new(
            missing_config,
            DestRootPath::from_path(unmounted_dest_dir.clone()).expect("temp default"),
        );
        let outcome_no_sentinel = store_no_sentinel
            .migrate_legacy_library_roots(&plan_no_sentinel)
            .expect("case 2 without sentinel");
        let expected_no_sentinel = LibraryRoots {
            dest: Some(ConfiguredDestRoot {
                path: DestRootPath::from_path(unmounted_dest_dir.clone()).expect("temp default"),
                sentinel_uuid: None,
            }),
            share: None,
        };
        assert_eq!(
            outcome_no_sentinel,
            LibraryRootMigrationOutcome::MigratedFromLegacyDefault(expected_no_sentinel.clone())
        );
        assert!(!expected_no_sentinel.is_dest_available());
        assert!(
            !unmounted_dest_dir.join(".soulsync-dest").exists(),
            "case 2 migration must never create .soulsync-dest"
        );
    }

    #[test]
    fn migration_case_3_fresh_install_leaves_roots_unset_and_stays_unset_on_restart() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db_path = tmp.path().join("fresh.db");
        let missing_config = tmp.path().join("config.json");
        let synthetic_default =
            DestRootPath::parse("/Volumes/SyntheticDrive/MUSIC/SoulseekSync").expect("default");

        {
            let db =
                Arc::new(AppDb::open(&db_path, &[crate::core_migrations()]).expect("open fresh"));
            let store = SettingsStore::new(Arc::clone(&db));
            let plan = LegacyMigrationPlan::new(missing_config.clone(), synthetic_default.clone());

            let outcome = store
                .migrate_legacy_library_roots_with(&plan, |_| {
                    panic!("fresh install must never probe sentinel")
                })
                .expect("case 3 migration");
            assert_eq!(outcome, LibraryRootMigrationOutcome::InitializedUnset);
            let roots = store.library_roots().expect("read unset roots");
            assert!(roots.is_empty());
            assert!(!roots.is_dest_available());

            // Even if files rows or a config.json appear later, migration already ran.
            insert_synthetic_file(&db, "/synthetic/later.wav");
        }

        fs::write(
            &missing_config,
            r#"{"root_path": "/Volumes/SyntheticDrive/MUSIC/SoulseekSync"}"#,
        )
        .expect("write late config.json");

        let db =
            Arc::new(AppDb::open(&db_path, &[crate::core_migrations()]).expect("reopen fresh"));
        let store = SettingsStore::new(Arc::clone(&db));
        let plan = LegacyMigrationPlan::new(missing_config, synthetic_default);
        let second = store
            .migrate_legacy_library_roots_with(&plan, |_| {
                panic!("repeat migration after case 3 must never probe sentinel")
            })
            .expect("second migration");
        assert_eq!(second, LibraryRootMigrationOutcome::AlreadyMigrated);
        assert!(store.library_roots().expect("roots stay unset").is_empty());
    }

    #[test]
    fn migration_is_idempotent_preserves_user_changes_and_releases_db_locks_during_io() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db_path = tmp.path().join("idempotent.db");
        let config_path = tmp.path().join("config.json");
        let legacy_dest =
            DestRootPath::parse("/Volumes/SyntheticDrive/MUSIC/SoulseekSync").expect("dest");
        fs::write(
            &config_path,
            r#"{"root_path": "/Volumes/SyntheticDrive/MUSIC/SoulseekSync"}"#,
        )
        .expect("write config");

        let db = Arc::new(AppDb::open(&db_path, &[crate::core_migrations()]).expect("open db"));
        let store = SettingsStore::new(Arc::clone(&db));
        let plan = LegacyMigrationPlan::new(config_path.clone(), legacy_dest);

        // Verify no AppDb reader or writer lock is held while read_sentinel runs by performing
        // both a read and a write transaction inside the read_sentinel callback.
        let db_for_probe = Arc::clone(&db);
        let first = store
            .migrate_legacy_library_roots_with(&plan, |_| {
                db_for_probe
                    .read(|conn| {
                        let count: i64 =
                            conn.query_row("SELECT COUNT(*) FROM settings", [], |r| r.get(0))?;
                        assert_eq!(count, 0);
                        Ok::<_, AppDbError>(())
                    })
                    .expect("reader lock must be free during sentinel probe");
                db_for_probe
                    .transaction(|tx| {
                        let count: i64 =
                            tx.query_row("SELECT COUNT(*) FROM settings", [], |r| r.get(0))?;
                        assert_eq!(count, 0);
                        Ok::<_, AppDbError>(())
                    })
                    .expect("writer lock must be free during sentinel probe");
                Ok(Some(DestSentinel {
                    volume_uuid: SentinelUuid::parse("INITIAL-UUID").expect("uuid"),
                    created_at: None,
                }))
            })
            .expect("first migration");
        assert!(matches!(
            first,
            LibraryRootMigrationOutcome::MigratedFromConfigJson(_)
        ));

        // User changes both roots after migration; a subsequent migration run must not overwrite.
        let user_dest = DestRootPath::parse("/Users/test/Music/CustomDest").expect("user dest");
        let user_uuid = SentinelUuid::parse("USER-UUID").expect("user uuid");
        let user_share = ShareRootPath::parse("/Users/test/Music/CustomShare").expect("user share");
        store
            .set_dest_root(&user_dest, &user_uuid)
            .expect("user sets dest");
        store
            .set_share_root(Some(&user_share))
            .expect("user sets share");

        let after_change = store
            .migrate_legacy_library_roots_with(&plan, |_| {
                panic!("migration must not run again after user changed roots")
            })
            .expect("migration after user change");
        assert_eq!(after_change, LibraryRootMigrationOutcome::AlreadyMigrated);
        assert_eq!(
            store.library_roots().expect("user roots preserved"),
            LibraryRoots {
                dest: Some(ConfiguredDestRoot {
                    path: user_dest,
                    sentinel_uuid: Some(user_uuid),
                }),
                share: Some(user_share),
            }
        );

        // Even if the user later clears all library roots, migration stays complete.
        store
            .set_library_roots(&LibraryRoots::default())
            .expect("clear roots");
        let after_clear = store
            .migrate_legacy_library_roots_with(&plan, |_| {
                panic!("migration must stay complete even after roots are cleared")
            })
            .expect("migration after clear");
        assert_eq!(after_clear, LibraryRootMigrationOutcome::AlreadyMigrated);
        assert!(store
            .library_roots()
            .expect("roots stay cleared")
            .is_empty());

        // Concurrent-write race: if another caller populates settings while read_sentinel runs,
        // the in-transaction re-check yields AlreadyMigrated without overwriting the winner.
        let (race_db, race_store) = open_in_memory_store();
        insert_synthetic_file(&race_db, "/synthetic/race.wav");
        let race_plan = LegacyMigrationPlan::new(
            tmp.path().join("no-race-config.json"),
            DestRootPath::parse("/Volumes/SyntheticDrive/MUSIC/SoulseekSync").expect("race dest"),
        );
        let winner_dest = DestRootPath::parse("/Users/test/Music/Winner").expect("winner dest");
        let winner_uuid = SentinelUuid::parse("WINNER-UUID").expect("winner uuid");
        let race_store_writer = race_store.clone();
        let winner_dest_clone = winner_dest.clone();
        let winner_uuid_clone = winner_uuid.clone();
        let race_outcome = race_store
            .migrate_legacy_library_roots_with(&race_plan, |_| {
                race_store_writer
                    .set_dest_root(&winner_dest_clone, &winner_uuid_clone)
                    .expect("concurrent writer wins");
                Ok(Some(DestSentinel {
                    volume_uuid: SentinelUuid::parse("LOSER-UUID").expect("loser uuid"),
                    created_at: None,
                }))
            })
            .expect("race migration returns AlreadyMigrated");
        assert_eq!(race_outcome, LibraryRootMigrationOutcome::AlreadyMigrated);
        assert_eq!(
            race_store.library_roots().expect("winner preserved"),
            LibraryRoots {
                dest: Some(ConfiguredDestRoot {
                    path: winner_dest,
                    sentinel_uuid: Some(winner_uuid),
                }),
                share: None,
            }
        );
    }

    #[test]
    fn legacy_migration_plan_for_app_paths_sets_no_default_and_pins_config_path() {
        use crate::app_paths::DefaultAppDirs;

        // Value comparison only: never touches the filesystem and never runs migration with this plan.
        let default_paths = AppPaths::resolve(
            DefaultAppDirs {
                data_dir: PathBuf::from(
                    "/Users/synthetic/Library/Application Support/com.soulsync.desktop",
                ),
                cache_dir: PathBuf::from("/Users/synthetic/Library/Caches/com.soulsync.desktop"),
            },
            None,
        );
        let default_plan = LegacyMigrationPlan::for_app_paths(&default_paths);
        assert_eq!(default_plan.legacy_default_dest_root, None);
        assert_eq!(
            default_plan.config_json_path,
            PathBuf::from(
                "/Users/synthetic/Library/Application Support/com.soulsync.desktop/config.json"
            )
        );
        assert_eq!(
            default_plan.config_json_path.parent(),
            Some(default_paths.data_dir.as_path())
        );

        let override_paths = AppPaths::resolve(
            DefaultAppDirs {
                data_dir: PathBuf::from(
                    "/Users/synthetic/Library/Application Support/com.soulsync.desktop",
                ),
                cache_dir: PathBuf::from("/Users/synthetic/Library/Caches/com.soulsync.desktop"),
            },
            Some("/synthetic/override/data"),
        );
        let override_plan = LegacyMigrationPlan::for_app_paths(&override_paths);
        assert_eq!(override_plan.legacy_default_dest_root, None);
        assert_eq!(
            override_plan.config_json_path,
            PathBuf::from("/synthetic/override/data/config.json")
        );
        assert_eq!(
            override_plan.config_json_path.parent(),
            Some(override_paths.data_dir.as_path())
        );
    }

    #[cfg(debug_assertions)]
    #[test]
    fn settings_store_new_ignores_verify_root_limit_env_var_under_cfg_test() {
        use crate::root_limit::VERIFY_ROOT_LIMIT_ENV_VAR;

        struct EnvGuard {
            prev: Option<std::ffi::OsString>,
        }
        impl Drop for EnvGuard {
            fn drop(&mut self) {
                match &self.prev {
                    Some(v) => std::env::set_var(VERIFY_ROOT_LIMIT_ENV_VAR, v),
                    None => std::env::remove_var(VERIFY_ROOT_LIMIT_ENV_VAR),
                }
            }
        }

        let _guard = EnvGuard {
            prev: std::env::var_os(VERIFY_ROOT_LIMIT_ENV_VAR),
        };
        std::env::set_var(
            VERIFY_ROOT_LIMIT_ENV_VAR,
            "/nonexistent/soulsync-verify-root-limit-ignored-in-tests",
        );

        let (_db, store) = open_in_memory_store();
        assert!(
            store.verify_root_limit().is_none(),
            "SettingsStore::new must ignore {VERIFY_ROOT_LIMIT_ENV_VAR} under #[cfg(test)]"
        );
        let dest = DestRootPath::parse("/Users/test/Music/Dest").expect("dest");
        let uuid = SentinelUuid::parse("TEST-UUID-ENV-IGNORE").expect("uuid");
        store
            .set_dest_root(&dest, &uuid)
            .expect("writes must succeed even when the env var is exported during unit tests");
    }

    #[test]
    fn without_root_limit_preserves_unmodified_paths_across_migration_writes_and_reads() {
        use std::os::unix::fs::symlink;

        let sandbox = tempfile::tempdir().expect("sandbox tempdir");
        let actual_dest = sandbox.path().join("actual-dest");
        let actual_share = sandbox.path().join("actual-share");
        fs::create_dir_all(&actual_dest).expect("create actual_dest");
        fs::create_dir_all(&actual_share).expect("create actual_share");

        let canonical_dest = actual_dest.canonicalize().expect("canonicalize dest");
        let canonical_share = actual_share.canonicalize().expect("canonicalize share");
        let sentinel = adopt_or_create(&DestRootPath::from_path(canonical_dest.clone()).unwrap())
            .expect("create sentinel")
            .into_sentinel();

        let link_dest = sandbox.path().join("link-dest");
        let link_share = sandbox.path().join("link-share");
        symlink(&actual_dest, &link_dest).expect("symlink dest");
        symlink(&actual_share, &link_share).expect("symlink share");
        assert_ne!(link_dest, canonical_dest);
        assert_ne!(link_share, canonical_share);

        let config_path = sandbox.path().join("config.json");
        fs::write(
            &config_path,
            serde_json::json!({ "root_path": link_dest.to_string_lossy() }).to_string(),
        )
        .expect("write config.json");

        let (db, store) = open_in_memory_store();
        let plan = LegacyMigrationPlan::new(
            config_path,
            DestRootPath::from_path(sandbox.path().join("unused-default")).unwrap(),
        );
        let outcome = store
            .migrate_legacy_library_roots(&plan)
            .expect("migrate without limit");
        let expected_migrated = LibraryRoots {
            dest: Some(ConfiguredDestRoot {
                path: DestRootPath::from_path(link_dest.clone()).unwrap(),
                sentinel_uuid: Some(sentinel.volume_uuid.clone()),
            }),
            share: None,
        };
        assert_eq!(
            outcome,
            LibraryRootMigrationOutcome::MigratedFromConfigJson(expected_migrated.clone())
        );
        assert_eq!(
            store.library_roots().expect("read migrated"),
            expected_migrated
        );

        // Verify direct writes without a limit store and return the exact supplied paths.
        let raw_dest = DestRootPath::from_path(link_dest.clone()).unwrap();
        let raw_share = ShareRootPath::from_path(link_share.clone()).unwrap();
        store
            .set_dest_root(&raw_dest, &sentinel.volume_uuid)
            .expect("set_dest_root without limit");
        store
            .set_share_root(Some(&raw_share))
            .expect("set_share_root without limit");
        let after_single = store.library_roots().expect("read after single writes");
        assert_eq!(after_single.dest_path(), Some(&raw_dest));
        assert_eq!(after_single.share_path(), Some(&raw_share));

        let raw_pair = LibraryRoots {
            dest: Some(ConfiguredDestRoot {
                path: raw_dest.clone(),
                sentinel_uuid: Some(sentinel.volume_uuid),
            }),
            share: Some(raw_share.clone()),
        };
        store
            .set_library_roots(&raw_pair)
            .expect("set_library_roots without limit");
        assert_eq!(store.library_roots().expect("read after batch"), raw_pair);

        // Confirm SQLite rows hold the exact unmodified strings.
        let (stored_dest, stored_share): (String, String) = db
            .read(|conn| {
                let d: String = conn.query_row(
                    "SELECT value FROM settings WHERE key = ?1",
                    [KEY_LIBRARY_DEST_ROOT],
                    |r| r.get(0),
                )?;
                let s: String = conn.query_row(
                    "SELECT value FROM settings WHERE key = ?1",
                    [KEY_LIBRARY_SHARE_ROOT],
                    |r| r.get(0),
                )?;
                Ok::<_, SettingsError>((d, s))
            })
            .expect("read raw settings rows");
        assert_eq!(stored_dest, link_dest.to_string_lossy());
        assert_eq!(stored_share, link_share.to_string_lossy());
    }
}
