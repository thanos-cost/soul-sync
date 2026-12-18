//! Domain types, path layout, constants, and typed error enums for [`super`].

use std::error::Error;
use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::settings::EngineSettingsError;
use crate::status::EngineStatusError;

/// Subfolder under the app's data folder holding all managed `yt-dlp` files.
pub const YT_DLP_DIR_NAME: &str = "yt-dlp";
/// Staging and download subfolder inside `<data_dir>/yt-dlp/`.
pub const YT_DLP_TMP_DIR_NAME: &str = "tmp";
/// Versioned unpacked releases folder inside `<data_dir>/yt-dlp/`.
pub const YT_DLP_VERSIONS_DIR_NAME: &str = "versions";
/// Relative symlink inside `<data_dir>/yt-dlp/` pointing to `versions/<tag>`.
pub const YT_DLP_ACTIVE_LINK_NAME: &str = "active";
/// Relative symlink inside `<data_dir>/yt-dlp/` pointing to the prior `versions/<tag>` for rollback.
pub const YT_DLP_PREVIOUS_LINK_NAME: &str = "previous";
/// Executable filename unpacked at the root of `yt-dlp_macos.zip`.
pub const YT_DLP_EXECUTABLE_NAME: &str = "yt-dlp_macos";
/// GitHub Releases asset name for the macOS PyInstaller onedir archive.
pub const YT_DLP_ZIP_ASSET_NAME: &str = "yt-dlp_macos.zip";
/// GitHub Releases SHA-256 manifest asset name.
pub const YT_DLP_CHECKSUMS_ASSET_NAME: &str = "SHA2-256SUMS";
/// Default GitHub REST API base URL.
pub const DEFAULT_GITHUB_API_BASE_URL: &str = "https://api.github.com";
/// Official `yt-dlp` repository `<owner>/<repo>` path.
pub const YT_DLP_GITHUB_REPO: &str = "yt-dlp/yt-dlp";
/// Non-generic `User-Agent` sent to GitHub Releases API.
pub const YT_DLP_USER_AGENT: &str = "SoulSync/2.0";
/// Default hard timeout for a `yt-dlp` flat playlist process invocation.
pub const DEFAULT_YT_DLP_TIMEOUT: Duration = Duration::from_secs(60);
/// Default timeout for the post-unpack `--version --no-update --ignore-config` smoke check.
///
/// Cold first-run macOS scanning measured 9.42s on Apple M1 and up to 22.9s in earlier checks,
/// so the smoke check allows at least 60 seconds.
pub const DEFAULT_SMOKE_CHECK_TIMEOUT: Duration = Duration::from_secs(60);
/// Minimum interval in days between automatic weekly `yt-dlp` release checks.
pub const WEEKLY_UPDATE_INTERVAL_DAYS: i64 = 7;

fn validate_version_tag(tag: &str) -> Result<&str, YtDlpUpdateError> {
    let trimmed = tag.trim();
    if trimmed.is_empty()
        || trimmed == "."
        || trimmed == ".."
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains('\0')
        || trimmed != tag
    {
        return Err(YtDlpUpdateError::InvalidVersionTag(tag.to_string()));
    }
    Ok(trimmed)
}

/// Resolved filesystem layout for the managed `yt-dlp` helper under `<data_dir>/yt-dlp/`.
///
/// Always derived from [`soulsync_core::app_paths::AppPaths::data_dir`] (never inside the app
/// bundle and never hard-coded to Application Support), so `SOULSYNC_DATA_DIR` isolates every
/// helper download and activation automatically.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct YtDlpPaths {
    root_dir: PathBuf,
}

impl YtDlpPaths {
    /// Resolve `<data_dir>/yt-dlp/` for the active app data folder.
    pub fn from_data_dir(data_dir: &Path) -> Self {
        Self {
            root_dir: data_dir.join(YT_DLP_DIR_NAME),
        }
    }

    /// Top folder of the yt-dlp helper, `<data_dir>/yt-dlp`.
    pub fn root_dir(&self) -> &Path {
        &self.root_dir
    }

    /// Download and staging folder `<data_dir>/yt-dlp/tmp`.
    pub fn tmp_dir(&self) -> PathBuf {
        self.root_dir.join(YT_DLP_TMP_DIR_NAME)
    }

    /// Versioned unpacked builds folder `<data_dir>/yt-dlp/versions`.
    pub fn versions_dir(&self) -> PathBuf {
        self.root_dir.join(YT_DLP_VERSIONS_DIR_NAME)
    }

    /// Validated unpacked release folder `<data_dir>/yt-dlp/versions/<tag>`.
    pub fn version_dir(&self, tag: &str) -> Result<PathBuf, YtDlpUpdateError> {
        let valid = validate_version_tag(tag)?;
        Ok(self.versions_dir().join(valid))
    }

    /// Relative symlink path `<data_dir>/yt-dlp/active`.
    pub fn active_link(&self) -> PathBuf {
        self.root_dir.join(YT_DLP_ACTIVE_LINK_NAME)
    }

    /// Relative symlink path `<data_dir>/yt-dlp/previous`.
    pub fn previous_link(&self) -> PathBuf {
        self.root_dir.join(YT_DLP_PREVIOUS_LINK_NAME)
    }

    /// Active helper executable `<data_dir>/yt-dlp/active/yt-dlp_macos`.
    pub fn active_executable(&self) -> PathBuf {
        self.active_link().join(YT_DLP_EXECUTABLE_NAME)
    }

    /// Helper executable inside one unpacked release `<data_dir>/yt-dlp/versions/<tag>/yt-dlp_macos`.
    pub fn version_executable(&self, tag: &str) -> Result<PathBuf, YtDlpUpdateError> {
        Ok(self.version_dir(tag)?.join(YT_DLP_EXECUTABLE_NAME))
    }

    /// Relative symlink target `versions/<tag>` stored inside `active` and `previous`.
    pub fn relative_version_target(&self, tag: &str) -> Result<PathBuf, YtDlpUpdateError> {
        let valid = validate_version_tag(tag)?;
        Ok(PathBuf::from(YT_DLP_VERSIONS_DIR_NAME).join(valid))
    }
}

/// One entry emitted by `yt-dlp --flat-playlist --dump-single-json`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlatPlaylistEntry {
    pub id: String,
    pub title: Option<String>,
    pub url: Option<String>,
    pub channel: Option<String>,
    pub uploader: Option<String>,
    pub duration_secs: Option<u64>,
}

impl FlatPlaylistEntry {
    /// Construct a minimal entry with `id` and optional `title`.
    pub fn new(id: impl Into<String>, title: Option<String>) -> Self {
        Self {
            id: id.into(),
            title,
            url: None,
            channel: None,
            uploader: None,
            duration_secs: None,
        }
    }
}

/// Typed errors returned by [`super::YtDlpRunner`] implementations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum YtDlpError {
    /// The managed `yt-dlp` executable is absent or not executable.
    Missing { path: PathBuf },
    /// Caller supplied a blank or invalid playlist URL.
    InvalidInput(String),
    /// Spawning the `yt-dlp` child process failed.
    SpawnFailed { path: PathBuf, detail: String },
    /// The `yt-dlp` child process exceeded its timeout and was terminated.
    TimedOut { timeout_secs: u64 },
    /// The `yt-dlp` invocation was cancelled.
    Cancelled,
    /// `yt-dlp` failed with a non-zero exit code and produced no valid playlist JSON (`null` or empty stdout).
    ProcessFailed {
        exit_code: Option<i32>,
        stderr_summary: String,
    },
    /// `yt-dlp` stdout did not match the expected flat-playlist JSON schema.
    InvalidJson { detail: String },
    /// An internal fake runner mutex was poisoned.
    LockPoisoned,
}

impl fmt::Display for YtDlpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing { path } => {
                write!(
                    f,
                    "yt-dlp executable is missing or not executable at {}",
                    path.display()
                )
            }
            Self::InvalidInput(detail) => write!(f, "invalid YouTube playlist input: {detail}"),
            Self::SpawnFailed { path, detail } => {
                write!(
                    f,
                    "failed to spawn yt-dlp helper at {}: {detail}",
                    path.display()
                )
            }
            Self::TimedOut { timeout_secs } => {
                write!(f, "yt-dlp helper timed out after {timeout_secs}s")
            }
            Self::Cancelled => write!(f, "yt-dlp helper invocation was cancelled"),
            Self::ProcessFailed {
                exit_code,
                stderr_summary,
            } => match exit_code {
                Some(code) if !stderr_summary.is_empty() => {
                    write!(f, "yt-dlp exited with code {code}: {stderr_summary}")
                }
                Some(code) => write!(f, "yt-dlp exited with code {code}"),
                None if !stderr_summary.is_empty() => {
                    write!(f, "yt-dlp terminated unexpectedly: {stderr_summary}")
                }
                None => write!(f, "yt-dlp terminated unexpectedly"),
            },
            Self::InvalidJson { detail } => {
                write!(f, "failed to parse yt-dlp JSON output: {detail}")
            }
            Self::LockPoisoned => write!(f, "yt-dlp runner lock poisoned"),
        }
    }
}

impl Error for YtDlpError {}

/// One downloadable asset listed on a GitHub `yt-dlp` release.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct YtDlpReleaseAsset {
    pub name: String,
    pub download_url: String,
    pub size: u64,
    pub digest: Option<String>,
}

/// Typed release metadata fetched from GitHub Releases `releases/latest`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct YtDlpRelease {
    pub tag_name: String,
    pub published_at: Option<String>,
    pub assets: Vec<YtDlpReleaseAsset>,
}

impl YtDlpRelease {
    /// Find an asset by exact filename.
    pub fn find_asset(&self, name: &str) -> Option<&YtDlpReleaseAsset> {
        self.assets.iter().find(|asset| asset.name == name)
    }
}

/// Local installation snapshot of the managed `yt-dlp` helper inside `<data_dir>/yt-dlp/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct YtDlpStatus {
    pub active_version: Option<String>,
    pub previous_version: Option<String>,
    pub active_executable: PathBuf,
    pub ready: bool,
}

/// Outcome returned by [`super::YtDlpManager`] lifecycle calls (`ensure_ready`,
/// `check_weekly_update`, `install_latest`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum YtDlpInstallOutcome {
    /// An active helper executable was already present on disk.
    AlreadyReady { version: String },
    /// First-launch installation succeeded and activated `version`.
    Installed { version: String },
    /// A newer release was downloaded, verified, smoke-checked, and activated.
    Updated {
        previous_version: Option<String>,
        new_version: String,
    },
    /// GitHub's latest release already matches the active version.
    UpToDate { version: String },
    /// Weekly check interval (`WEEKLY_UPDATE_INTERVAL_DAYS`) has not elapsed yet.
    SkippedInterval { version: String },
}

/// Typed errors returned by [`super::YtDlpManager`], [`super::YtDlpReleaseSource`], and
/// [`super::YtDlpSmokeCheck`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum YtDlpUpdateError {
    /// A release tag contained path separators, traversal segments, NUL, or surrounding whitespace.
    InvalidVersionTag(String),
    /// Constructing the `reqwest::Client` failed.
    HttpClientBuild(String),
    /// Network or timeout failure while querying GitHub Releases or downloading assets.
    Transport(String),
    /// GitHub Releases or asset download returned a non-success HTTP status.
    ReleaseHttp { status: u16, detail: String },
    /// GitHub REST API rate limit was exceeded (HTTP 403 or 429).
    RateLimited {
        reset_epoch_secs: Option<u64>,
        detail: String,
    },
    /// The latest release omitted a required asset (`yt-dlp_macos.zip` or `SHA2-256SUMS`).
    MissingAsset { asset: &'static str, tag: String },
    /// GitHub release JSON could not be decoded into the typed wire struct.
    InvalidResponse { detail: String },
    /// `SHA2-256SUMS` did not contain a valid 64-hex entry for the target archive.
    ChecksumMissing { asset: String },
    /// Computed SHA-256 digest of the downloaded zip did not match `SHA2-256SUMS`.
    ChecksumMismatch { expected: String, actual: String },
    /// The zip archive contained an unsafe path (`..`, absolute path, or escaping symlink).
    UnsafeArchiveEntry { entry: String, reason: String },
    /// Extracting the zip archive failed.
    ArchiveExtraction { detail: String },
    /// Running the post-unpack `--version --no-update --ignore-config` smoke check failed.
    SmokeCheckFailed { detail: String },
    /// Explicit rollback was requested when no `previous` version exists.
    NoPreviousVersion,
    /// Local filesystem operation failed.
    Io {
        path: Option<PathBuf>,
        detail: String,
    },
    /// Reading or updating `engine.yt_dlp_last_checked_at` failed.
    Settings(String),
    /// Updating [`crate::status::EngineStatusStore`] failed.
    Status(String),
    /// An internal fake adapter mutex was poisoned.
    LockPoisoned,
}

impl From<EngineSettingsError> for YtDlpUpdateError {
    fn from(source: EngineSettingsError) -> Self {
        Self::Settings(source.to_string())
    }
}

impl From<EngineStatusError> for YtDlpUpdateError {
    fn from(source: EngineStatusError) -> Self {
        Self::Status(source.to_string())
    }
}

impl fmt::Display for YtDlpUpdateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidVersionTag(tag) => write!(f, "invalid yt-dlp release tag: {tag:?}"),
            Self::HttpClientBuild(detail) => {
                write!(f, "failed to build yt-dlp updater HTTP client: {detail}")
            }
            Self::Transport(detail) => write!(f, "yt-dlp release download failed: {detail}"),
            Self::ReleaseHttp { status, detail } => {
                write!(
                    f,
                    "GitHub release request failed with HTTP {status}: {detail}"
                )
            }
            Self::RateLimited { detail, .. } => {
                write!(
                    f,
                    "GitHub API rate limit exceeded while checking yt-dlp: {detail}"
                )
            }
            Self::MissingAsset { asset, tag } => {
                write!(f, "yt-dlp release {tag} is missing required asset {asset}")
            }
            Self::InvalidResponse { detail } => {
                write!(f, "invalid GitHub release response: {detail}")
            }
            Self::ChecksumMissing { asset } => {
                write!(
                    f,
                    "SHA2-256SUMS is missing a valid digest entry for {asset}"
                )
            }
            Self::ChecksumMismatch { expected, actual } => {
                write!(
                    f,
                    "yt-dlp archive SHA-256 mismatch: expected {expected}, got {actual}"
                )
            }
            Self::UnsafeArchiveEntry { entry, reason } => {
                write!(f, "rejected unsafe zip entry {entry:?}: {reason}")
            }
            Self::ArchiveExtraction { detail } => {
                write!(f, "failed to extract yt-dlp archive: {detail}")
            }
            Self::SmokeCheckFailed { detail } => {
                write!(f, "unpacked yt-dlp helper failed smoke check: {detail}")
            }
            Self::NoPreviousVersion => {
                write!(f, "no previous yt-dlp version is available for rollback")
            }
            Self::Io {
                path: Some(path),
                detail,
            } => write!(f, "yt-dlp filesystem error at {}: {detail}", path.display()),
            Self::Io { path: None, detail } => write!(f, "yt-dlp filesystem error: {detail}"),
            Self::Settings(detail) => write!(f, "yt-dlp settings error: {detail}"),
            Self::Status(detail) => write!(f, "yt-dlp engine status error: {detail}"),
            Self::LockPoisoned => write!(f, "yt-dlp updater lock poisoned"),
        }
    }
}

impl Error for YtDlpUpdateError {}
