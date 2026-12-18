//! Pure configuration writer, spawn environment builder, and binary locator for the
//! supervised slskd helper (`slskd 0.26.2`).
//!
//! All types and functions in this module are free of Tauri dependencies so callers and
//! integration tests can exercise them directly without booting the desktop shell or launching
//! slskd.

mod config;
mod env;
mod locator;

use std::error::Error;
use std::fmt;
use std::path::{Path, PathBuf};

use soulsync_core::app_paths::AppPaths;

pub use config::{
    render_slskd_config, write_slskd_config, ShareRootRole, SlskdConfigError, SlskdPorts,
    SlskdWebPort, SoulseekListenPort, WrittenSlskdConfig, DEFAULT_SOULSEEK_LISTEN_PORT,
    MIN_SOULSEEK_LISTEN_PORT, SLSKD_SHARE_FILTERS, SLSKD_WEB_LISTEN_ADDRESS,
};
pub use env::{
    SlskdEnvError, SlskdSpawnEnv, SlskdWebPassword, ENV_DOTNET_BUNDLE_EXTRACT_BASE_DIR,
    ENV_SLSKD_API_KEY, ENV_SLSKD_APP_DIR, ENV_SLSKD_HEADLESS, ENV_SLSKD_PASSWORD,
    ENV_SLSKD_SLSK_PASSWORD, ENV_SLSKD_SLSK_USERNAME,
};
pub use locator::{
    locate_slskd_binary, locate_slskd_binary_in, SearchedBinaryCandidate, SlskdBinary,
    SlskdBinarySource, SlskdLocatorContext, SlskdLocatorError, CARGO_TARGET_DIR_ENV_VAR,
    SLSKD_BIN_ENV_VAR,
};

const SLSKD_SUBDIR: &str = "slskd";
const SLSKD_CONFIG_FILENAME: &str = "slskd.yml";
const SLSKD_DOWNLOADS_SUBDIR: &str = "downloads";
const SLSKD_INCOMPLETE_SUBDIR: &str = "incomplete";
const SLSKD_DOTNET_EXTRACT_SUBDIR: &str = "dotnet-extract";

/// Why a folder path cannot be used in slskd configuration or spawn environment variables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlskdPathError {
    /// The path is empty.
    Empty,
    /// The path is not absolute.
    NotAbsolute { path: PathBuf },
    /// The path is the filesystem root `/` (rejected by slskd share validation).
    RootMount,
    /// The path is not valid UTF-8 and cannot be written to UTF-8 YAML or environment strings.
    InvalidUtf8 { path: PathBuf },
    /// The path contains a control character such as NUL, CR, or LF.
    ContainsControlChar { path: PathBuf },
    /// The path contains a `.` or `..` traversal segment (rejected by slskd option validation).
    ContainsTraversal { path: PathBuf },
}

impl fmt::Display for SlskdPathError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => write!(f, "path must not be empty"),
            Self::NotAbsolute { path } => {
                write!(f, "path must be absolute: {}", path.display())
            }
            Self::RootMount => write!(f, "path must not be the root mount '/'"),
            Self::InvalidUtf8 { path } => {
                write!(f, "path is not valid UTF-8: {}", path.display())
            }
            Self::ContainsControlChar { path } => {
                write!(
                    f,
                    "path must not contain control characters: {}",
                    path.display()
                )
            }
            Self::ContainsTraversal { path } => {
                write!(
                    f,
                    "path must not contain '.' or '..' traversal segments: {}",
                    path.display()
                )
            }
        }
    }
}

impl Error for SlskdPathError {}

/// Validate and lexically normalize an absolute POSIX path without touching the filesystem.
///
/// Rejects empty paths, relative paths, root `/`, non-UTF-8 bytes, control characters, and `.` or
/// `..` traversal segments. Strips trailing `/` and collapses repeated `/` separators.
pub(crate) fn normalize_clean_abs_path(path: &Path) -> Result<String, SlskdPathError> {
    if path.as_os_str().is_empty() {
        return Err(SlskdPathError::Empty);
    }
    let Some(raw) = path.to_str() else {
        return Err(SlskdPathError::InvalidUtf8 {
            path: path.to_path_buf(),
        });
    };
    if raw
        .chars()
        .any(|ch| ch.is_control() || matches!(ch, '\u{2028}' | '\u{2029}'))
    {
        return Err(SlskdPathError::ContainsControlChar {
            path: path.to_path_buf(),
        });
    }
    if !raw.starts_with('/') {
        return Err(SlskdPathError::NotAbsolute {
            path: path.to_path_buf(),
        });
    }

    let mut segments = Vec::new();
    for segment in raw.split('/') {
        if segment.is_empty() {
            continue;
        }
        if segment == "." || segment == ".." {
            return Err(SlskdPathError::ContainsTraversal {
                path: path.to_path_buf(),
            });
        }
        segments.push(segment);
    }
    if segments.is_empty() {
        return Err(SlskdPathError::RootMount);
    }

    Ok(format!("/{}", segments.join("/")))
}

/// Validated slskd helper folder layout anchored inside SoulSync's data folder (`<data folder>/slskd`).
///
/// Constructed once at the boundary via [`SlskdPaths::from_app_paths`] or [`SlskdPaths::new`], so
/// callers inside this module can trust every path to be absolute, valid UTF-8, free of control
/// characters, and free of traversal segments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlskdPaths {
    app_dir: String,
    config_path: String,
    downloads_dir: String,
    incomplete_dir: String,
    dotnet_extract_dir: String,
}

impl SlskdPaths {
    /// Derive and validate all slskd helper paths from SoulSync's resolved [`AppPaths`].
    pub fn from_app_paths(app_paths: &AppPaths) -> Result<Self, SlskdPathError> {
        Self::new(&app_paths.data_dir)
    }

    /// Derive and validate all slskd helper paths from a resolved data folder path.
    pub fn new(data_dir: &Path) -> Result<Self, SlskdPathError> {
        let normalized_data_dir = normalize_clean_abs_path(data_dir)?;
        let app_dir = format!("{normalized_data_dir}/{SLSKD_SUBDIR}");
        let config_path = format!("{app_dir}/{SLSKD_CONFIG_FILENAME}");
        let downloads_dir = format!("{app_dir}/{SLSKD_DOWNLOADS_SUBDIR}");
        let incomplete_dir = format!("{app_dir}/{SLSKD_INCOMPLETE_SUBDIR}");
        let dotnet_extract_dir = format!("{app_dir}/{SLSKD_DOTNET_EXTRACT_SUBDIR}");
        Ok(Self {
            app_dir,
            config_path,
            downloads_dir,
            incomplete_dir,
            dotnet_extract_dir,
        })
    }

    /// `<data folder>/slskd`, passed as `SLSKD_APP_DIR`.
    pub fn app_dir(&self) -> &Path {
        Path::new(&self.app_dir)
    }

    /// `<data folder>/slskd/slskd.yml`.
    pub fn config_path(&self) -> &Path {
        Path::new(&self.config_path)
    }

    /// `<data folder>/slskd/downloads` or the `engine.download_dir` setting, written as
    /// `directories.downloads`.
    pub fn downloads_dir(&self) -> &Path {
        Path::new(&self.downloads_dir)
    }

    /// `<data folder>/slskd/incomplete`, written as `directories.incomplete`.
    pub fn incomplete_dir(&self) -> &Path {
        Path::new(&self.incomplete_dir)
    }

    /// Point `directories.downloads` at `downloads_dir`, the `engine.download_dir` setting, when
    /// it is set. `None` keeps `<data folder>/slskd/downloads`. The engine's finished-download
    /// lookup and `slskd.yml` both resolve the downloads folder here, so they always agree.
    /// `directories.incomplete` stays `<data folder>/slskd/incomplete`.
    pub(crate) fn with_downloads_dir(
        mut self,
        downloads_dir: Option<&Path>,
    ) -> Result<Self, SlskdPathError> {
        if let Some(dir) = downloads_dir {
            self.downloads_dir = normalize_clean_abs_path(dir)?;
        }
        Ok(self)
    }

    /// `<data folder>/slskd/dotnet-extract`, passed as `DOTNET_BUNDLE_EXTRACT_BASE_DIR`.
    pub fn dotnet_extract_dir(&self) -> &Path {
        Path::new(&self.dotnet_extract_dir)
    }

    pub(crate) fn app_dir_str(&self) -> &str {
        &self.app_dir
    }

    pub(crate) fn downloads_dir_str(&self) -> &str {
        &self.downloads_dir
    }

    pub(crate) fn incomplete_dir_str(&self) -> &str {
        &self.incomplete_dir
    }

    pub(crate) fn dotnet_extract_dir_str(&self) -> &str {
        &self.dotnet_extract_dir
    }
}
