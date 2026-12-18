//! Pure resolution of SoulSync's durable data and cache folders, plus validated library root path
//! newtypes.
//!
//! Durable files such as `library.db`, `secrets.json`, and `config.json` live in
//! `data_dir`, which defaults to Application Support. Boot-volume fill-empty write clones use
//! `<data_dir>/tmp` when `data_dir` sits on the boot volume. Rebuildable caches such as
//! `library_cache.db` live in `cache_dir`, which defaults to Caches per ADR-0001.
//!
//! When `SOULSYNC_DATA_DIR` is set to a non-blank path `<override>`, `data_dir`
//! resolves to `<override>` and `cache_dir` resolves to `<override>/caches`.

use std::error::Error;
use std::fmt;
use std::path::{Path, PathBuf};

/// Environment variable that overrides both the durable data folder and the cache folder.
pub const DATA_DIR_ENV_VAR: &str = "SOULSYNC_DATA_DIR";

const OVERRIDE_CACHES_SUBDIR: &str = "caches";
const APP_DB_FILENAME: &str = "library.db";
const CACHE_DB_FILENAME: &str = "library_cache.db";
const CONFIG_FILENAME: &str = "config.json";
const SECRETS_FILENAME: &str = "secrets.json";
const TEMP_DIR_NAME: &str = "tmp";
const LOGS_DIR_NAME: &str = "logs";
const ENGINE_LOG_FILENAME: &str = "engine.log";

/// Why a raw path cannot represent a library root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RootPathError {
    Empty,
    NotAbsolute { path: PathBuf },
}

impl fmt::Display for RootPathError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => write!(f, "library root path cannot be empty"),
            Self::NotAbsolute { path } => {
                write!(f, "library root path must be absolute: {}", path.display())
            }
        }
    }
}

impl Error for RootPathError {}

fn validate_root_str(raw: &str) -> Result<PathBuf, RootPathError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(RootPathError::Empty);
    }
    validate_root_path(PathBuf::from(trimmed))
}

fn validate_root_path(path: PathBuf) -> Result<PathBuf, RootPathError> {
    if path.as_os_str().is_empty() {
        return Err(RootPathError::Empty);
    }
    if !path.is_absolute() {
        return Err(RootPathError::NotAbsolute { path });
    }
    Ok(path)
}

/// Validated absolute path of the dest root, where the sync engine delivers tracks and where the
/// `.soulsync-dest` dest sentinel lives.
///
/// Separate from [`ShareRootPath`] so callers cannot pass a share root to dest-sentinel or
/// delivery APIs.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DestRootPath(PathBuf);

impl DestRootPath {
    /// Parse a raw path string, trimming surrounding whitespace and requiring an absolute path.
    pub fn parse(raw: &str) -> Result<Self, RootPathError> {
        validate_root_str(raw).map(Self)
    }

    /// Wrap an existing [`PathBuf`], requiring it to be non-empty and absolute.
    pub fn from_path(path: PathBuf) -> Result<Self, RootPathError> {
        validate_root_path(path).map(Self)
    }

    pub fn as_path(&self) -> &Path {
        &self.0
    }

    pub fn into_path_buf(self) -> PathBuf {
        self.0
    }

    /// The folder's own name, used as its library root label.
    pub fn folder_name(&self) -> Option<&str> {
        self.0.file_name().and_then(|name| name.to_str())
    }
}

impl AsRef<Path> for DestRootPath {
    fn as_ref(&self) -> &Path {
        self.as_path()
    }
}

impl fmt::Display for DestRootPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.display())
    }
}

/// Validated absolute path of the optional share root.
///
/// Separate from [`DestRootPath`] so callers cannot confuse the optional share root with the
/// delivery destination.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ShareRootPath(PathBuf);

impl ShareRootPath {
    /// Parse a raw path string, trimming surrounding whitespace and requiring an absolute path.
    pub fn parse(raw: &str) -> Result<Self, RootPathError> {
        validate_root_str(raw).map(Self)
    }

    /// Wrap an existing [`PathBuf`], requiring it to be non-empty and absolute.
    pub fn from_path(path: PathBuf) -> Result<Self, RootPathError> {
        validate_root_path(path).map(Self)
    }

    pub fn as_path(&self) -> &Path {
        &self.0
    }

    pub fn into_path_buf(self) -> PathBuf {
        self.0
    }

    /// The folder's own name, used as its library root label.
    pub fn folder_name(&self) -> Option<&str> {
        self.0.file_name().and_then(|name| name.to_str())
    }
}

impl AsRef<Path> for ShareRootPath {
    fn as_ref(&self) -> &Path {
        self.as_path()
    }
}

impl fmt::Display for ShareRootPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.display())
    }
}

/// Platform default Application Support and Caches folders supplied by the desktop shell.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefaultAppDirs {
    pub data_dir: PathBuf,
    pub cache_dir: PathBuf,
}

/// Resolved durable data and cache folders for one SoulSync instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppPaths {
    pub data_dir: PathBuf,
    pub cache_dir: PathBuf,
    pub is_overridden: bool,
}

impl AppPaths {
    /// Resolve the active folders from the platform defaults and the raw value of
    /// [`DATA_DIR_ENV_VAR`]. Unset, empty, and whitespace-only values fall back to `defaults`.
    pub fn resolve(defaults: DefaultAppDirs, override_dir: Option<&str>) -> Self {
        match override_dir
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            Some(override_root) => {
                let data_dir = PathBuf::from(override_root);
                let cache_dir = data_dir.join(OVERRIDE_CACHES_SUBDIR);
                Self {
                    data_dir,
                    cache_dir,
                    is_overridden: true,
                }
            }
            None => Self {
                data_dir: defaults.data_dir,
                cache_dir: defaults.cache_dir,
                is_overridden: false,
            },
        }
    }

    pub fn app_db_path(&self) -> PathBuf {
        self.data_dir.join(APP_DB_FILENAME)
    }

    pub fn cache_db_path(&self) -> PathBuf {
        self.cache_dir.join(CACHE_DB_FILENAME)
    }

    pub fn config_path(&self) -> PathBuf {
        self.data_dir.join(CONFIG_FILENAME)
    }

    /// Path to the mode-0600 JSON secret file inside the data folder.
    pub fn secrets_path(&self) -> PathBuf {
        self.data_dir.join(SECRETS_FILENAME)
    }

    /// Boot-volume temp folder `<data_dir>/tmp` used for fill-empty write clones when both the
    /// target audio file and the data folder sit on the boot volume.
    pub fn temp_dir(&self) -> PathBuf {
        Self::temp_dir_in(&self.data_dir)
    }

    /// Boot-volume temp folder `<data_dir>/tmp` for a resolved data folder path.
    pub fn temp_dir_in(data_dir: &Path) -> PathBuf {
        data_dir.join(TEMP_DIR_NAME)
    }

    /// Folder `<data_dir>/logs` that holds the sync engine's rotating `engine.log`.
    pub fn logs_dir(&self) -> PathBuf {
        self.data_dir.join(LOGS_DIR_NAME)
    }

    /// Path `<data_dir>/logs/engine.log` of the sync engine's rotating log file.
    pub fn engine_log_path(&self) -> PathBuf {
        self.logs_dir().join(ENGINE_LOG_FILENAME)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn logs_dir_and_engine_log_path_follow_the_data_folder_and_its_override() {
        let default_paths = AppPaths::resolve(sample_defaults(), None);
        assert_eq!(
            default_paths.logs_dir(),
            PathBuf::from("/Users/test/Library/Application Support/com.soulsync.desktop/logs")
        );
        assert_eq!(
            default_paths.engine_log_path(),
            PathBuf::from(
                "/Users/test/Library/Application Support/com.soulsync.desktop/logs/engine.log"
            )
        );

        let overridden =
            AppPaths::resolve(sample_defaults(), Some("/Volumes/External/scratch-data"));
        assert_eq!(
            overridden.logs_dir(),
            PathBuf::from("/Volumes/External/scratch-data/logs")
        );
        assert_eq!(
            overridden.engine_log_path(),
            PathBuf::from("/Volumes/External/scratch-data/logs/engine.log")
        );
    }

    fn sample_defaults() -> DefaultAppDirs {
        DefaultAppDirs {
            data_dir: PathBuf::from("/Users/test/Library/Application Support/com.soulsync.desktop"),
            cache_dir: PathBuf::from("/Users/test/Library/Caches/com.soulsync.desktop"),
        }
    }

    #[test]
    fn unset_override_uses_default_application_support_and_caches_folders() {
        let paths = AppPaths::resolve(sample_defaults(), None);

        assert_eq!(DATA_DIR_ENV_VAR, "SOULSYNC_DATA_DIR");
        assert!(!paths.is_overridden);
        assert_eq!(
            paths.data_dir,
            PathBuf::from("/Users/test/Library/Application Support/com.soulsync.desktop")
        );
        assert_eq!(
            paths.cache_dir,
            PathBuf::from("/Users/test/Library/Caches/com.soulsync.desktop")
        );
        assert_eq!(
            paths.app_db_path(),
            PathBuf::from(
                "/Users/test/Library/Application Support/com.soulsync.desktop/library.db"
            )
        );
        assert_eq!(
            paths.config_path(),
            PathBuf::from(
                "/Users/test/Library/Application Support/com.soulsync.desktop/config.json"
            )
        );
        assert_eq!(
            paths.cache_db_path(),
            PathBuf::from("/Users/test/Library/Caches/com.soulsync.desktop/library_cache.db")
        );
        assert_eq!(
            paths.secrets_path(),
            PathBuf::from(
                "/Users/test/Library/Application Support/com.soulsync.desktop/secrets.json"
            )
        );
        assert_eq!(
            paths.temp_dir(),
            PathBuf::from("/Users/test/Library/Application Support/com.soulsync.desktop/tmp")
        );
    }

    #[test]
    fn non_empty_override_relocates_data_folder_and_places_caches_under_it() {
        let paths = AppPaths::resolve(
            sample_defaults(),
            Some("/Volumes/External/test-data/dev-run"),
        );

        assert!(paths.is_overridden);
        assert_eq!(
            paths.data_dir,
            PathBuf::from("/Volumes/External/test-data/dev-run")
        );
        assert_eq!(
            paths.cache_dir,
            PathBuf::from("/Volumes/External/test-data/dev-run/caches")
        );
        assert_eq!(
            paths.app_db_path(),
            PathBuf::from("/Volumes/External/test-data/dev-run/library.db")
        );
        assert_eq!(
            paths.config_path(),
            PathBuf::from("/Volumes/External/test-data/dev-run/config.json")
        );
        assert_eq!(
            paths.cache_db_path(),
            PathBuf::from("/Volumes/External/test-data/dev-run/caches/library_cache.db")
        );
        assert_eq!(
            paths.secrets_path(),
            PathBuf::from("/Volumes/External/test-data/dev-run/secrets.json")
        );
        assert_eq!(
            paths.temp_dir(),
            PathBuf::from("/Volumes/External/test-data/dev-run/tmp")
        );
    }

    #[test]
    fn empty_or_whitespace_only_override_falls_back_to_default_folders() {
        for blank in ["", " ", "   ", "\t\n\r "] {
            let paths = AppPaths::resolve(sample_defaults(), Some(blank));

            assert!(
                !paths.is_overridden,
                "blank value {blank:?} must not override"
            );
            assert_eq!(
                paths.data_dir,
                PathBuf::from("/Users/test/Library/Application Support/com.soulsync.desktop"),
                "blank value {blank:?}"
            );
            assert_eq!(
                paths.cache_dir,
                PathBuf::from("/Users/test/Library/Caches/com.soulsync.desktop"),
                "blank value {blank:?}"
            );
            assert_eq!(
                paths.secrets_path(),
                PathBuf::from(
                    "/Users/test/Library/Application Support/com.soulsync.desktop/secrets.json"
                ),
                "blank value {blank:?}"
            );
            assert_eq!(
                paths.temp_dir(),
                PathBuf::from("/Users/test/Library/Application Support/com.soulsync.desktop/tmp"),
                "blank value {blank:?}"
            );
        }
    }

    #[test]
    fn non_empty_override_trims_surrounding_whitespace() {
        let paths = AppPaths::resolve(
            sample_defaults(),
            Some("  /Volumes/External/test-data/trimmed \n"),
        );

        assert!(paths.is_overridden);
        assert_eq!(
            paths.data_dir,
            PathBuf::from("/Volumes/External/test-data/trimmed")
        );
        assert_eq!(
            paths.cache_dir,
            PathBuf::from("/Volumes/External/test-data/trimmed/caches")
        );
        assert_eq!(
            paths.secrets_path(),
            PathBuf::from("/Volumes/External/test-data/trimmed/secrets.json")
        );
        assert_eq!(
            paths.temp_dir(),
            PathBuf::from("/Volumes/External/test-data/trimmed/tmp")
        );
    }

    #[test]
    fn root_path_newtypes_require_non_empty_absolute_paths() {
        let dest = DestRootPath::parse("  /Users/test/Music/SoulseekSync \n").expect("valid dest");
        assert_eq!(dest.as_path(), Path::new("/Users/test/Music/SoulseekSync"));
        assert_eq!(dest.folder_name(), Some("SoulseekSync"));

        let share =
            ShareRootPath::from_path(PathBuf::from("/Users/test/Music")).expect("valid share");
        assert_eq!(share.as_path(), Path::new("/Users/test/Music"));
        assert_eq!(share.folder_name(), Some("Music"));

        assert_eq!(DestRootPath::parse(""), Err(RootPathError::Empty));
        assert_eq!(DestRootPath::parse("   \t"), Err(RootPathError::Empty));
        assert_eq!(
            DestRootPath::parse("relative/music"),
            Err(RootPathError::NotAbsolute {
                path: PathBuf::from("relative/music")
            })
        );
        assert_eq!(
            ShareRootPath::from_path(PathBuf::new()),
            Err(RootPathError::Empty)
        );
        assert_eq!(
            ShareRootPath::from_path(PathBuf::from("Music")),
            Err(RootPathError::NotAbsolute {
                path: PathBuf::from("Music")
            })
        );
    }
}
