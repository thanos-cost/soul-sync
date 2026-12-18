//! Binary locator for the supervised `slskd` helper executable.
//!
//! Resolves `slskd` in priority order without ever downloading or executing anything:
//! 1. Explicit environment override `SOULSYNC_SLSKD_BIN` (fails closed when set to a bad path).
//! 2. Bundled helper `Contents/Helpers/slskd/slskd` relative to the running executable inside
//!    `SoulSync.app`.
//! 3. Staged development helper `${CARGO_TARGET_DIR:-target}/slskd-helper/slskd` produced by
//!    `scripts/prepare-slskd.sh`.

use std::error::Error;
use std::ffi::{OsStr, OsString};
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// Environment variable overriding the `slskd` helper binary path.
pub const SLSKD_BIN_ENV_VAR: &str = "SOULSYNC_SLSKD_BIN";

/// Cargo target folder environment variable inspected by `scripts/prepare-slskd.sh` and the
/// development binary fallback.
pub const CARGO_TARGET_DIR_ENV_VAR: &str = "CARGO_TARGET_DIR";

const BUNDLE_HELPERS_DIR: &str = "Helpers";
const BUNDLE_SLSKD_SUBDIR: &str = "slskd";
const DEV_SLSKD_HELPER_SUBDIR: &str = "slskd-helper";
const SLSKD_BINARY_NAME: &str = "slskd";

/// Which resolution tier supplied or held a candidate `slskd` binary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlskdBinarySource {
    /// Explicit `SOULSYNC_SLSKD_BIN` environment override.
    EnvOverride,
    /// `Contents/Helpers/slskd/slskd` inside the running macOS `.app` bundle.
    AppBundle,
    /// `${CARGO_TARGET_DIR:-target}/slskd-helper/slskd` staged by `scripts/prepare-slskd.sh`.
    DevTarget,
}

impl fmt::Display for SlskdBinarySource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EnvOverride => f.write_str(SLSKD_BIN_ENV_VAR),
            Self::AppBundle => f.write_str("app bundle"),
            Self::DevTarget => f.write_str("dev target"),
        }
    }
}

/// Resolved, executable `slskd` helper binary on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlskdBinary {
    pub path: PathBuf,
    pub source: SlskdBinarySource,
}

/// One candidate path checked while searching for the `slskd` helper binary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchedBinaryCandidate {
    pub source: SlskdBinarySource,
    pub path: PathBuf,
}

/// Typed errors returned when the `slskd` helper binary cannot be located or executed.
#[derive(Debug)]
pub enum SlskdLocatorError {
    /// `SOULSYNC_SLSKD_BIN` was set, but no file exists at that path.
    OverrideNotFound { path: PathBuf },
    /// A candidate path exists on disk, but is not a regular file (for example, a folder).
    NotAFile {
        source: SlskdBinarySource,
        path: PathBuf,
    },
    /// A candidate regular file exists on disk, but is not executable.
    NotExecutable {
        source: SlskdBinarySource,
        path: PathBuf,
    },
    /// Probing a candidate path failed with an I/O error other than `NotFound`.
    Io {
        source: SlskdBinarySource,
        path: PathBuf,
        io: io::Error,
    },
    /// None of the searched locations contained a `slskd` binary.
    NotFound {
        searched: Vec<SearchedBinaryCandidate>,
    },
}

impl fmt::Display for SlskdLocatorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OverrideNotFound { path } => write!(
                f,
                "{SLSKD_BIN_ENV_VAR} points to a missing slskd binary at {}",
                path.display()
            ),
            Self::NotAFile { source, path } => write!(
                f,
                "slskd helper candidate from {source} at {} is not a regular file",
                path.display()
            ),
            Self::NotExecutable { source, path } => write!(
                f,
                "slskd helper candidate from {source} at {} is not executable",
                path.display()
            ),
            Self::Io { source, path, io } => write!(
                f,
                "failed to inspect slskd helper candidate from {source} at {}: {io}",
                path.display()
            ),
            Self::NotFound { searched } => {
                if searched.is_empty() {
                    write!(
                        f,
                        "slskd helper binary not found (no candidate paths available; set {SLSKD_BIN_ENV_VAR} or run scripts/prepare-slskd.sh)"
                    )
                } else {
                    let locations: Vec<String> = searched
                        .iter()
                        .map(|candidate| {
                            format!("{} ({})", candidate.source, candidate.path.display())
                        })
                        .collect();
                    write!(
                        f,
                        "slskd helper binary not found; searched {}; set {SLSKD_BIN_ENV_VAR} or run scripts/prepare-slskd.sh",
                        locations.join(", ")
                    )
                }
            }
        }
    }
}

impl Error for SlskdLocatorError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io { io, .. } => Some(io),
            Self::OverrideNotFound { .. }
            | Self::NotAFile { .. }
            | Self::NotExecutable { .. }
            | Self::NotFound { .. } => None,
        }
    }
}

/// Injectable inputs for [`locate_slskd_binary_in`].
///
/// Production callers use [`locate_slskd_binary`] (which calls [`Self::from_runtime`]); tests
/// construct this struct directly against temp folders without mutating process environment
/// variables.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SlskdLocatorContext {
    /// Raw value of `SOULSYNC_SLSKD_BIN`, if set.
    pub env_override: Option<OsString>,
    /// Path to the running executable (used to locate `Contents/Helpers/slskd/slskd`).
    pub current_exe: Option<PathBuf>,
    /// Raw value of `CARGO_TARGET_DIR`, if set.
    pub cargo_target_dir: Option<OsString>,
    /// Current working folder used to resolve relative `SOULSYNC_SLSKD_BIN` or `CARGO_TARGET_DIR`.
    pub current_dir: Option<PathBuf>,
    /// Repository root used in development builds for `<repo root>/target/slskd-helper/slskd`.
    pub workspace_root: Option<PathBuf>,
}

impl SlskdLocatorContext {
    /// Gather runtime locator inputs from the current process environment and executable path.
    pub fn from_runtime() -> Self {
        #[cfg(debug_assertions)]
        let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(Path::parent)
            .map(Path::to_path_buf);

        #[cfg(not(debug_assertions))]
        let workspace_root = None;

        Self {
            env_override: std::env::var_os(SLSKD_BIN_ENV_VAR),
            current_exe: std::env::current_exe().ok(),
            cargo_target_dir: std::env::var_os(CARGO_TARGET_DIR_ENV_VAR),
            current_dir: std::env::current_dir().ok(),
            workspace_root,
        }
    }
}

/// Locate the `slskd` helper binary using runtime environment variables and the current executable.
pub fn locate_slskd_binary() -> Result<SlskdBinary, SlskdLocatorError> {
    locate_slskd_binary_in(&SlskdLocatorContext::from_runtime())
}

/// Locate the `slskd` helper binary from explicit [`SlskdLocatorContext`] inputs.
///
/// Checks `SOULSYNC_SLSKD_BIN` first (failing closed when set to a missing or non-executable
/// path), then `Contents/Helpers/slskd/slskd` relative to a `.app/Contents/MacOS/<exe>` binary,
/// then `${CARGO_TARGET_DIR:-target}/slskd-helper/slskd`. Never downloads or spawns anything.
pub fn locate_slskd_binary_in(
    context: &SlskdLocatorContext,
) -> Result<SlskdBinary, SlskdLocatorError> {
    if let Some(override_path) = resolve_env_path(
        context.env_override.as_deref(),
        context.current_dir.as_deref(),
    ) {
        return match probe_executable(&override_path) {
            ProbeOutcome::Executable => Ok(SlskdBinary {
                path: override_path,
                source: SlskdBinarySource::EnvOverride,
            }),
            ProbeOutcome::Missing => Err(SlskdLocatorError::OverrideNotFound {
                path: override_path,
            }),
            ProbeOutcome::NotAFile => Err(SlskdLocatorError::NotAFile {
                source: SlskdBinarySource::EnvOverride,
                path: override_path,
            }),
            ProbeOutcome::NotExecutable => Err(SlskdLocatorError::NotExecutable {
                source: SlskdBinarySource::EnvOverride,
                path: override_path,
            }),
            ProbeOutcome::Io(io) => Err(SlskdLocatorError::Io {
                source: SlskdBinarySource::EnvOverride,
                path: override_path,
                io,
            }),
        };
    }

    let mut searched = Vec::new();

    let bundle_candidate = context.current_exe.as_deref().and_then(bundle_binary_path);
    if let Some(bundle_path) = bundle_candidate {
        match probe_executable(&bundle_path) {
            ProbeOutcome::Executable => {
                return Ok(SlskdBinary {
                    path: bundle_path,
                    source: SlskdBinarySource::AppBundle,
                });
            }
            ProbeOutcome::Missing => {
                searched.push(SearchedBinaryCandidate {
                    source: SlskdBinarySource::AppBundle,
                    path: bundle_path,
                });
            }
            ProbeOutcome::NotAFile => {
                return Err(SlskdLocatorError::NotAFile {
                    source: SlskdBinarySource::AppBundle,
                    path: bundle_path,
                });
            }
            ProbeOutcome::NotExecutable => {
                return Err(SlskdLocatorError::NotExecutable {
                    source: SlskdBinarySource::AppBundle,
                    path: bundle_path,
                });
            }
            ProbeOutcome::Io(io) => {
                return Err(SlskdLocatorError::Io {
                    source: SlskdBinarySource::AppBundle,
                    path: bundle_path,
                    io,
                });
            }
        }
    }

    for dev_path in dev_binary_candidates(context) {
        match probe_executable(&dev_path) {
            ProbeOutcome::Executable => {
                return Ok(SlskdBinary {
                    path: dev_path,
                    source: SlskdBinarySource::DevTarget,
                });
            }
            ProbeOutcome::Missing => {
                searched.push(SearchedBinaryCandidate {
                    source: SlskdBinarySource::DevTarget,
                    path: dev_path,
                });
            }
            ProbeOutcome::NotAFile => {
                return Err(SlskdLocatorError::NotAFile {
                    source: SlskdBinarySource::DevTarget,
                    path: dev_path,
                });
            }
            ProbeOutcome::NotExecutable => {
                return Err(SlskdLocatorError::NotExecutable {
                    source: SlskdBinarySource::DevTarget,
                    path: dev_path,
                });
            }
            ProbeOutcome::Io(io) => {
                return Err(SlskdLocatorError::Io {
                    source: SlskdBinarySource::DevTarget,
                    path: dev_path,
                    io,
                });
            }
        }
    }

    Err(SlskdLocatorError::NotFound { searched })
}

fn resolve_env_path(raw: Option<&OsStr>, current_dir: Option<&Path>) -> Option<PathBuf> {
    let raw = raw?;
    if raw.is_empty() {
        return None;
    }
    let path = match raw.to_str() {
        Some(text) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return None;
            }
            PathBuf::from(trimmed)
        }
        None => PathBuf::from(raw),
    };
    if path.is_absolute() {
        Some(path)
    } else if let Some(cwd) = current_dir {
        Some(cwd.join(path))
    } else {
        Some(path)
    }
}

fn bundle_binary_path(current_exe: &Path) -> Option<PathBuf> {
    let macos_dir = current_exe.parent()?;
    if macos_dir.file_name() != Some(OsStr::new("MacOS")) {
        return None;
    }
    let contents_dir = macos_dir.parent()?;
    if contents_dir.file_name() != Some(OsStr::new("Contents")) {
        return None;
    }
    Some(
        contents_dir
            .join(BUNDLE_HELPERS_DIR)
            .join(BUNDLE_SLSKD_SUBDIR)
            .join(SLSKD_BINARY_NAME),
    )
}

fn target_dir_from_dev_exe(current_exe: &Path) -> Option<PathBuf> {
    let profile_dir = current_exe.parent()?;
    let profile_name = profile_dir.file_name()?.to_str()?;
    if profile_name != "debug" && profile_name != "release" {
        return None;
    }
    let parent = profile_dir.parent()?;
    // Handle `<target>/<triple>/{debug,release}/<exe>` as well as `<target>/{debug,release}/<exe>`.
    if parent
        .file_name()
        .and_then(OsStr::to_str)
        .is_some_and(|name| name.contains("-apple-darwin"))
    {
        return parent.parent().map(Path::to_path_buf);
    }
    Some(parent.to_path_buf())
}

fn dev_binary_candidates(context: &SlskdLocatorContext) -> Vec<PathBuf> {
    if let Some(target_dir) = resolve_env_path(
        context.cargo_target_dir.as_deref(),
        context.current_dir.as_deref(),
    ) {
        return vec![target_dir
            .join(DEV_SLSKD_HELPER_SUBDIR)
            .join(SLSKD_BINARY_NAME)];
    }

    let Some(workspace_root) = &context.workspace_root else {
        return Vec::new();
    };

    let mut candidates = Vec::new();
    if let Some(exe) = context.current_exe.as_deref() {
        if bundle_binary_path(exe).is_none() {
            if let Some(exe_target_dir) = target_dir_from_dev_exe(exe) {
                candidates.push(
                    exe_target_dir
                        .join(DEV_SLSKD_HELPER_SUBDIR)
                        .join(SLSKD_BINARY_NAME),
                );
            }
        }
    }

    let workspace_candidate = workspace_root
        .join("target")
        .join(DEV_SLSKD_HELPER_SUBDIR)
        .join(SLSKD_BINARY_NAME);
    if !candidates.contains(&workspace_candidate) {
        candidates.push(workspace_candidate);
    }

    candidates
}

enum ProbeOutcome {
    Executable,
    Missing,
    NotAFile,
    NotExecutable,
    Io(io::Error),
}

fn probe_executable(path: &Path) -> ProbeOutcome {
    let metadata = match fs::metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return ProbeOutcome::Missing,
        Err(err) => return ProbeOutcome::Io(err),
    };

    if !metadata.is_file() {
        return ProbeOutcome::NotAFile;
    }

    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::PermissionsExt;

        if (metadata.permissions().mode() & 0o111) == 0 {
            return ProbeOutcome::NotExecutable;
        }
        let Ok(c_path) = CString::new(path.as_os_str().as_bytes()) else {
            return ProbeOutcome::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "binary path contains a NUL byte",
            ));
        };
        // SAFETY: `c_path` is a live NUL-terminated path string.
        if unsafe { libc::access(c_path.as_ptr(), libc::X_OK) } != 0 {
            return ProbeOutcome::NotExecutable;
        }
    }

    ProbeOutcome::Executable
}
