//! Debug-build-only library root limit for agent verification runs.
//!
//! Compiled only under `#[cfg(debug_assertions)]`, so release builds contain none of this code
//! and ignore `SOULSYNC_VERIFY_ROOT_LIMIT`.
//!
//! When `SOULSYNC_VERIFY_ROOT_LIMIT` is set in a debug build, every library root write and every
//! stored or migrated library root read passes through this module. Any candidate path that does
//! not canonicalize to an existing folder strictly inside the canonicalized limit folder is
//! refused. If the environment variable is set but empty, non-UTF-8, relative, `/`, missing, or
//! not a folder, the limit fails closed and refuses every library root.

use std::error::Error;
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::Serialize;

/// Environment variable that activates the debug-only verify root limit.
pub const VERIFY_ROOT_LIMIT_ENV_VAR: &str = "SOULSYNC_VERIFY_ROOT_LIMIT";

/// Typed refusal returned when the debug-only verify root limit rejects a library root path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RootLimitError {
    /// `SOULSYNC_VERIFY_ROOT_LIMIT` is set, but empty, non-UTF-8, relative, `/`, missing, or not a
    /// folder. Fails closed and refuses every root.
    InvalidLimit { raw: String, reason: String },
    /// The candidate path is empty, relative, missing, not a folder, or cannot be canonicalized.
    UnresolvablePath { path: PathBuf, reason: String },
    /// The canonicalized candidate path is the limit folder itself or lies outside it.
    OutsideLimit { candidate: PathBuf, limit: PathBuf },
}

impl fmt::Display for RootLimitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLimit { raw, reason } => write!(
                f,
                "verify root limit ({VERIFY_ROOT_LIMIT_ENV_VAR}={raw:?}) is invalid: {reason}; refusing all library roots"
            ),
            Self::UnresolvablePath { path, reason } => write!(
                f,
                "verify root limit refused library root {}: cannot canonicalize folder ({reason})",
                path.display()
            ),
            Self::OutsideLimit { candidate, limit } => write!(
                f,
                "verify root limit refused library root {}: must resolve to a folder inside {}",
                candidate.display(),
                limit.display()
            ),
        }
    }
}

impl Error for RootLimitError {}

/// Live status snapshot exposed by the debug-only `dev_drive` socket for `doctor.sh`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VerifyRootLimitStatus {
    pub active: bool,
    pub status: &'static str,
    pub limit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl VerifyRootLimitStatus {
    pub fn inactive() -> Self {
        Self {
            active: false,
            status: "inactive",
            limit: None,
            error: None,
        }
    }
}

/// Canonicalize `path` with the OS and confirm the resolved entry is an existing folder.
pub(crate) fn canonicalize_existing_dir(path: &Path) -> io::Result<PathBuf> {
    let canonical = fs::canonicalize(path)?;
    let meta = fs::metadata(&canonical)?;
    if !meta.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::NotADirectory,
            "path is not a folder",
        ));
    }
    Ok(canonical)
}

fn validate_limit_dir<F>(raw_limit: &str, mut canonicalize: F) -> Result<PathBuf, RootLimitError>
where
    F: FnMut(&Path) -> io::Result<PathBuf>,
{
    if raw_limit.contains('\0') {
        return Err(RootLimitError::InvalidLimit {
            raw: raw_limit.to_string(),
            reason: "limit contains a NUL byte".to_string(),
        });
    }
    let trimmed = raw_limit.trim();
    if trimmed.is_empty() {
        return Err(RootLimitError::InvalidLimit {
            raw: raw_limit.to_string(),
            reason: "limit is empty".to_string(),
        });
    }
    let limit_path = Path::new(trimmed);
    if !limit_path.is_absolute() {
        return Err(RootLimitError::InvalidLimit {
            raw: raw_limit.to_string(),
            reason: "limit must be an absolute path".to_string(),
        });
    }
    let canonical_limit = canonicalize(limit_path).map_err(|err| RootLimitError::InvalidLimit {
        raw: raw_limit.to_string(),
        reason: format!("cannot canonicalize limit folder: {err}"),
    })?;
    if !canonical_limit.is_absolute() || canonical_limit.parent().is_none() {
        return Err(RootLimitError::InvalidLimit {
            raw: raw_limit.to_string(),
            reason: format!(
                "limit cannot be filesystem root or non-absolute: {}",
                canonical_limit.display()
            ),
        });
    }
    Ok(canonical_limit)
}

fn check_candidate_within_canonical_limit<F>(
    canonical_limit: &Path,
    candidate: &Path,
    mut canonicalize: F,
) -> Result<PathBuf, RootLimitError>
where
    F: FnMut(&Path) -> io::Result<PathBuf>,
{
    if candidate.as_os_str().is_empty() {
        return Err(RootLimitError::UnresolvablePath {
            path: candidate.to_path_buf(),
            reason: "path is empty".to_string(),
        });
    }
    if candidate.as_os_str().to_string_lossy().contains('\0') {
        return Err(RootLimitError::UnresolvablePath {
            path: candidate.to_path_buf(),
            reason: "path contains a NUL byte".to_string(),
        });
    }
    if !candidate.is_absolute() {
        return Err(RootLimitError::UnresolvablePath {
            path: candidate.to_path_buf(),
            reason: "path must be absolute".to_string(),
        });
    }

    let canonical_candidate =
        canonicalize(candidate).map_err(|err| RootLimitError::UnresolvablePath {
            path: candidate.to_path_buf(),
            reason: err.to_string(),
        })?;
    if !canonical_candidate.is_absolute() {
        return Err(RootLimitError::UnresolvablePath {
            path: candidate.to_path_buf(),
            reason: "canonicalized path is not absolute".to_string(),
        });
    }
    if canonical_candidate == canonical_limit || !canonical_candidate.starts_with(canonical_limit) {
        return Err(RootLimitError::OutsideLimit {
            candidate: canonical_candidate,
            limit: canonical_limit.to_path_buf(),
        });
    }
    Ok(canonical_candidate)
}

/// Pure rule: confirm `raw_limit` resolves to a valid non-root folder and `candidate` resolves,
/// after canonicalization, strictly inside it.
pub fn check_root_within_limit<F>(
    raw_limit: &str,
    candidate: &Path,
    mut canonicalize: F,
) -> Result<PathBuf, RootLimitError>
where
    F: FnMut(&Path) -> io::Result<PathBuf>,
{
    let canonical_limit = validate_limit_dir(raw_limit, &mut canonicalize)?;
    check_candidate_within_canonical_limit(&canonical_limit, candidate, canonicalize)
}

/// Configured debug-only verify root limit loaded from `SOULSYNC_VERIFY_ROOT_LIMIT` or injected in
/// tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VerifyRootLimit {
    Active { raw: String, canonical_dir: PathBuf },
    Invalid { raw: String, reason: String },
}

impl VerifyRootLimit {
    /// Load the debug-only verify root limit from `SOULSYNC_VERIFY_ROOT_LIMIT`.
    /// Returns `None` only when the variable is unset. Any present invalid value fails closed.
    pub fn from_env() -> Option<Self> {
        match std::env::var(VERIFY_ROOT_LIMIT_ENV_VAR) {
            Ok(raw) => Some(Self::from_raw(raw)),
            Err(std::env::VarError::NotPresent) => None,
            Err(std::env::VarError::NotUnicode(os)) => Some(Self::Invalid {
                raw: os.to_string_lossy().into_owned(),
                reason: format!("{VERIFY_ROOT_LIMIT_ENV_VAR} is not valid UTF-8"),
            }),
        }
    }

    pub fn from_raw(raw: impl Into<String>) -> Self {
        let raw = raw.into();
        match validate_limit_dir(&raw, canonicalize_existing_dir) {
            Ok(canonical_dir) => Self::Active { raw, canonical_dir },
            Err(RootLimitError::InvalidLimit { raw, reason }) => Self::Invalid { raw, reason },
            Err(other) => Self::Invalid {
                raw,
                reason: other.to_string(),
            },
        }
    }

    pub fn require_valid(&self) -> Result<PathBuf, RootLimitError> {
        match self {
            Self::Active { raw, canonical_dir } => {
                let current_dir = validate_limit_dir(raw, canonicalize_existing_dir)?;
                if &current_dir != canonical_dir {
                    return Err(RootLimitError::InvalidLimit {
                        raw: raw.clone(),
                        reason: format!(
                            "limit folder changed after startup: expected {}, now resolves to {}",
                            canonical_dir.display(),
                            current_dir.display()
                        ),
                    });
                }
                Ok(canonical_dir.clone())
            }
            Self::Invalid { raw, reason } => Err(RootLimitError::InvalidLimit {
                raw: raw.clone(),
                reason: reason.clone(),
            }),
        }
    }

    pub fn check_path(&self, candidate: &Path) -> Result<PathBuf, RootLimitError> {
        let canonical_limit = self.require_valid()?;
        check_candidate_within_canonical_limit(
            &canonical_limit,
            candidate,
            canonicalize_existing_dir,
        )
    }

    pub fn check_roots_pair(
        &self,
        dest: Option<&Path>,
        share: Option<&Path>,
    ) -> Result<(Option<PathBuf>, Option<PathBuf>), RootLimitError> {
        let canonical_limit = self.require_valid()?;
        let canonical_dest = match dest {
            Some(dest_path) => Some(check_candidate_within_canonical_limit(
                &canonical_limit,
                dest_path,
                canonicalize_existing_dir,
            )?),
            None => None,
        };
        let canonical_share = match share {
            Some(share_path) => Some(check_candidate_within_canonical_limit(
                &canonical_limit,
                share_path,
                canonicalize_existing_dir,
            )?),
            None => None,
        };
        Ok((canonical_dest, canonical_share))
    }

    pub fn status_snapshot(&self) -> VerifyRootLimitStatus {
        match self.require_valid() {
            Ok(canonical_dir) => VerifyRootLimitStatus {
                active: true,
                status: "active",
                limit: Some(canonical_dir.to_string_lossy().into_owned()),
                error: None,
            },
            Err(err) => VerifyRootLimitStatus {
                active: false,
                status: "invalid_fail_closed",
                limit: None,
                error: Some(err.to_string()),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::os::unix::fs::symlink;

    use super::*;

    fn fake_canonicalizer(mapping: &[(&str, &str)]) -> impl FnMut(&Path) -> io::Result<PathBuf> {
        let map: HashMap<PathBuf, PathBuf> = mapping
            .iter()
            .map(|(k, v)| (PathBuf::from(k), PathBuf::from(v)))
            .collect();
        move |p: &Path| {
            map.get(p).cloned().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("missing path {}", p.display()),
                )
            })
        }
    }

    #[test]
    fn pure_rule_allows_inside_var_alias_and_different_case_of_same_folder() {
        let mut canon = fake_canonicalizer(&[
            (
                "/var/folders/aa/soulsync-verify",
                "/private/var/folders/aa/soulsync-verify",
            ),
            (
                "/private/var/folders/aa/soulsync-verify",
                "/private/var/folders/aa/soulsync-verify",
            ),
            (
                "/private/var/folders/aa/soulsync-verify/library",
                "/private/var/folders/aa/soulsync-verify/library",
            ),
            (
                "/var/folders/aa/soulsync-verify/shares/crate",
                "/private/var/folders/aa/soulsync-verify/shares/crate",
            ),
            (
                "/VAR/FOLDERS/AA/SOULSYNC-VERIFY/LIBRARY",
                "/private/var/folders/aa/soulsync-verify/library",
            ),
        ]);

        // Inside directly.
        let inside = check_root_within_limit(
            "/private/var/folders/aa/soulsync-verify",
            Path::new("/private/var/folders/aa/soulsync-verify/library"),
            &mut canon,
        )
        .expect("folder inside limit must pass");
        assert_eq!(
            inside,
            PathBuf::from("/private/var/folders/aa/soulsync-verify/library")
        );

        // /var against /private/var in both directions.
        let var_candidate = check_root_within_limit(
            "/private/var/folders/aa/soulsync-verify",
            Path::new("/var/folders/aa/soulsync-verify/shares/crate"),
            &mut canon,
        )
        .expect("/var candidate under /private/var limit must pass");
        assert_eq!(
            var_candidate,
            PathBuf::from("/private/var/folders/aa/soulsync-verify/shares/crate")
        );

        let var_limit = check_root_within_limit(
            "/var/folders/aa/soulsync-verify",
            Path::new("/private/var/folders/aa/soulsync-verify/library"),
            &mut canon,
        )
        .expect("/private/var candidate under /var limit must pass");
        assert_eq!(
            var_limit,
            PathBuf::from("/private/var/folders/aa/soulsync-verify/library")
        );

        // Different letter case of the same folder inside limit (as APFS canonicalizes on disk).
        let diff_case = check_root_within_limit(
            "/private/var/folders/aa/soulsync-verify",
            Path::new("/VAR/FOLDERS/AA/SOULSYNC-VERIFY/LIBRARY"),
            &mut canon,
        )
        .expect("different letter case of same folder inside limit must pass");
        assert_eq!(
            diff_case,
            PathBuf::from("/private/var/folders/aa/soulsync-verify/library")
        );
    }

    #[test]
    fn pure_rule_refuses_outside_dotdot_symlink_escape_limit_itself_sibling_and_case_sensitive_mismatch(
    ) {
        let mut canon = fake_canonicalizer(&[
            (
                "/private/var/folders/aa/soulsync-verify",
                "/private/var/folders/aa/soulsync-verify",
            ),
            (
                "/Volumes/External/MUSIC/SoulseekSync",
                "/Volumes/External/MUSIC/SoulseekSync",
            ),
            (
                "/private/var/folders/aa/soulsync-verify/../outside",
                "/private/var/folders/aa/outside",
            ),
            (
                "/private/var/folders/aa/soulsync-verify/escape-link",
                "/Volumes/External/test-data/outside",
            ),
            (
                "/private/var/folders/aa/soulsync-verify-other/library",
                "/private/var/folders/aa/soulsync-verify-other/library",
            ),
            (
                "/VAR/FOLDERS/AA/SOULSYNC-VERIFY",
                "/private/var/folders/aa/soulsync-verify",
            ),
            (
                "/private/var/folders/aa/SOULSYNC-VERIFY/case-sensitive-other",
                "/private/var/folders/aa/SOULSYNC-VERIFY/case-sensitive-other",
            ),
        ]);
        let limit = "/private/var/folders/aa/soulsync-verify";

        // Outside folder.
        assert_eq!(
            check_root_within_limit(
                limit,
                Path::new("/Volumes/External/MUSIC/SoulseekSync"),
                &mut canon
            ),
            Err(RootLimitError::OutsideLimit {
                candidate: PathBuf::from("/Volumes/External/MUSIC/SoulseekSync"),
                limit: PathBuf::from(limit),
            })
        );

        // `..` that resolves outside.
        assert_eq!(
            check_root_within_limit(
                limit,
                Path::new("/private/var/folders/aa/soulsync-verify/../outside"),
                &mut canon
            ),
            Err(RootLimitError::OutsideLimit {
                candidate: PathBuf::from("/private/var/folders/aa/outside"),
                limit: PathBuf::from(limit),
            })
        );

        // Symlink inside limit that points outside.
        assert_eq!(
            check_root_within_limit(
                limit,
                Path::new("/private/var/folders/aa/soulsync-verify/escape-link"),
                &mut canon
            ),
            Err(RootLimitError::OutsideLimit {
                candidate: PathBuf::from("/Volumes/External/test-data/outside"),
                limit: PathBuf::from(limit),
            })
        );

        // Limit folder itself (and different case spelling of limit folder itself).
        assert!(matches!(
            check_root_within_limit(limit, Path::new(limit), &mut canon),
            Err(RootLimitError::OutsideLimit { .. })
        ));
        assert!(matches!(
            check_root_within_limit(
                limit,
                Path::new("/VAR/FOLDERS/AA/SOULSYNC-VERIFY"),
                &mut canon
            ),
            Err(RootLimitError::OutsideLimit { .. })
        ));

        // Sibling prefix collision.
        assert!(matches!(
            check_root_within_limit(
                limit,
                Path::new("/private/var/folders/aa/soulsync-verify-other/library"),
                &mut canon
            ),
            Err(RootLimitError::OutsideLimit { .. })
        ));

        // Distinct case path on a case-sensitive volume fails closed.
        assert!(matches!(
            check_root_within_limit(
                limit,
                Path::new("/private/var/folders/aa/SOULSYNC-VERIFY/case-sensitive-other"),
                &mut canon
            ),
            Err(RootLimitError::OutsideLimit { .. })
        ));
    }

    #[test]
    fn pure_rule_fails_closed_on_missing_folder_and_invalid_limits() {
        let mut canon = fake_canonicalizer(&[
            (
                "/private/var/folders/aa/soulsync-verify",
                "/private/var/folders/aa/soulsync-verify",
            ),
            (
                "/private/var/folders/aa/soulsync-verify/library",
                "/private/var/folders/aa/soulsync-verify/library",
            ),
            ("/", "/"),
        ]);

        // Missing folder cannot be canonicalized -> refused.
        assert!(matches!(
            check_root_within_limit(
                "/private/var/folders/aa/soulsync-verify",
                Path::new("/private/var/folders/aa/soulsync-verify/missing"),
                &mut canon
            ),
            Err(RootLimitError::UnresolvablePath { ref path, .. })
                if path == Path::new("/private/var/folders/aa/soulsync-verify/missing")
        ));

        // Relative or empty candidate -> refused.
        assert!(matches!(
            check_root_within_limit(
                "/private/var/folders/aa/soulsync-verify",
                Path::new("relative/library"),
                &mut canon
            ),
            Err(RootLimitError::UnresolvablePath { .. })
        ));
        assert!(matches!(
            check_root_within_limit(
                "/private/var/folders/aa/soulsync-verify",
                Path::new(""),
                &mut canon
            ),
            Err(RootLimitError::UnresolvablePath { .. })
        ));

        // Empty, whitespace, relative, root `/`, and unresolvable limits fail closed.
        for bad_limit in [
            "",
            "   ",
            "relative/verify-dir",
            "/",
            "/does/not/exist/verify-dir",
        ] {
            assert!(
                matches!(
                    check_root_within_limit(
                        bad_limit,
                        Path::new("/private/var/folders/aa/soulsync-verify/library"),
                        &mut canon
                    ),
                    Err(RootLimitError::InvalidLimit { .. })
                ),
                "bad limit {bad_limit:?} must fail closed"
            );
        }
    }

    #[test]
    fn real_fs_canonicalize_enforces_folders_symlinks_dotdot_and_apfs_case() {
        let sandbox = tempfile::tempdir().expect("sandbox tempdir");
        let limit_dir = sandbox.path().join("VerifyArea");
        let inside_lib = limit_dir.join("LibraryCrate");
        let outside_dir = sandbox.path().join("OutsideMusic");
        fs::create_dir_all(&inside_lib).unwrap();
        fs::create_dir_all(&outside_dir).unwrap();

        let inside_file = limit_dir.join("track.wav");
        fs::write(&inside_file, b"RIFF").unwrap();

        let escape_link = limit_dir.join("escape-link");
        symlink(&outside_dir, &escape_link).unwrap();

        let inside_link = limit_dir.join("inside-link");
        symlink(&inside_lib, &inside_link).unwrap();

        let limit = VerifyRootLimit::from_raw(limit_dir.to_string_lossy().into_owned());
        assert!(matches!(limit, VerifyRootLimit::Active { .. }));

        let expected_inside = fs::canonicalize(&inside_lib).unwrap();
        assert_eq!(limit.check_path(&inside_lib).unwrap(), expected_inside);
        assert_eq!(limit.check_path(&inside_link).unwrap(), expected_inside);

        // Different letter case of the same folder on macOS APFS.
        let different_case_inside = sandbox.path().join("verifyarea").join("librarycrate");
        if different_case_inside.exists() {
            assert_eq!(
                limit.check_path(&different_case_inside).unwrap(),
                expected_inside
            );
        }

        // Refuses outside, dot-dot escape, symlink escape, limit itself, regular file, missing.
        assert!(matches!(
            limit.check_path(&outside_dir),
            Err(RootLimitError::OutsideLimit { .. })
        ));
        assert!(matches!(
            limit.check_path(&limit_dir.join("..").join("OutsideMusic")),
            Err(RootLimitError::OutsideLimit { .. })
        ));
        assert!(matches!(
            limit.check_path(&escape_link),
            Err(RootLimitError::OutsideLimit { .. })
        ));
        assert!(matches!(
            limit.check_path(&limit_dir),
            Err(RootLimitError::OutsideLimit { .. })
        ));
        assert!(matches!(
            limit.check_path(&inside_file),
            Err(RootLimitError::UnresolvablePath { .. })
        ));
        assert!(matches!(
            limit.check_path(&limit_dir.join("missing")),
            Err(RootLimitError::UnresolvablePath { .. })
        ));

        // Invalid limits (empty, relative, missing, file) fail closed.
        for bad in [
            String::new(),
            "relative/dir".to_string(),
            sandbox
                .path()
                .join("no-such-dir")
                .to_string_lossy()
                .into_owned(),
            inside_file.to_string_lossy().into_owned(),
        ] {
            let bad_limit = VerifyRootLimit::from_raw(bad);
            assert!(matches!(bad_limit, VerifyRootLimit::Invalid { .. }));
            assert!(matches!(
                bad_limit.check_path(&inside_lib),
                Err(RootLimitError::InvalidLimit { .. })
            ));
            assert!(matches!(
                bad_limit.require_valid(),
                Err(RootLimitError::InvalidLimit { .. })
            ));
        }
    }

    #[test]
    fn pinned_limit_fails_closed_when_limit_dir_is_replaced_by_symlink_after_startup() {
        let sandbox = tempfile::tempdir().expect("sandbox tempdir");
        let limit_dir = sandbox.path().join("verify-area");
        let moved_limit_dir = sandbox.path().join("verify-area.moved");
        let inside_lib = limit_dir.join("LibraryCrate");
        let inside_share = limit_dir.join("ShareCrate");
        let outside_dir = sandbox.path().join("outside-music");
        let outside_sub = outside_dir.join("SubCrate");
        fs::create_dir_all(&inside_lib).unwrap();
        fs::create_dir_all(&inside_share).unwrap();
        fs::create_dir_all(&outside_sub).unwrap();

        let limit = VerifyRootLimit::from_raw(limit_dir.to_string_lossy().into_owned());
        let expected_limit = fs::canonicalize(&limit_dir).unwrap();
        let expected_inside = fs::canonicalize(&inside_lib).unwrap();
        let expected_share = fs::canonicalize(&inside_share).unwrap();

        assert_eq!(limit.require_valid().unwrap(), expected_limit);
        assert_eq!(limit.check_path(&inside_lib).unwrap(), expected_inside);
        assert_eq!(
            limit
                .check_roots_pair(Some(&inside_lib), Some(&inside_share))
                .unwrap(),
            (Some(expected_inside), Some(expected_share))
        );
        let initial_status = limit.status_snapshot();
        assert!(initial_status.active);
        assert_eq!(initial_status.status, "active");
        assert_eq!(
            initial_status.limit.as_deref(),
            Some(expected_limit.to_string_lossy().as_ref())
        );
        assert_eq!(initial_status.error, None);

        // Move the limit folder and replace it with a symlink pointing outside.
        fs::rename(&limit_dir, &moved_limit_dir).unwrap();
        symlink(&outside_dir, &limit_dir).unwrap();

        assert!(matches!(
            limit.require_valid(),
            Err(RootLimitError::InvalidLimit { .. })
        ));
        assert!(matches!(
            limit.check_path(&limit_dir.join("SubCrate")),
            Err(RootLimitError::InvalidLimit { .. })
        ));
        assert!(matches!(
            limit.check_path(&outside_sub),
            Err(RootLimitError::InvalidLimit { .. })
        ));
        assert!(matches!(
            limit.check_path(&moved_limit_dir.join("LibraryCrate")),
            Err(RootLimitError::InvalidLimit { .. })
        ));
        assert!(matches!(
            limit.check_roots_pair(Some(&limit_dir.join("SubCrate")), None),
            Err(RootLimitError::InvalidLimit { .. })
        ));

        let swapped_status = limit.status_snapshot();
        assert!(!swapped_status.active);
        assert_eq!(swapped_status.status, "invalid_fail_closed");
        assert_eq!(swapped_status.limit, None);
        assert!(swapped_status.error.is_some());

        let invalid_status = VerifyRootLimit::from_raw("").status_snapshot();
        assert!(!invalid_status.active);
        assert_eq!(invalid_status.status, "invalid_fail_closed");
        assert_eq!(invalid_status.limit, None);
        assert!(invalid_status.error.is_some());
    }
}
