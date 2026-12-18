//! The dest root handle every delivery and upgrade operation takes.
//!
//! [`DestRoot`] can be built only by [`DestRoot::verify`], which reads `.soulsync-dest` and
//! requires its UUID to match the one recorded in the settings store. It never creates or
//! rewrites the sentinel. Functions that place, adopt, or delete files take `&DestRoot`, so code
//! that skipped the sentinel check does not compile.

use std::fs;
use std::path::{Path, PathBuf};

use soulsync_core::dest_sentinel::read_sentinel;
use soulsync_core::settings::LibraryRoots;

use super::DeliveryError;

/// A dest root whose sentinel matched at the start of the current delivery batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DestRoot {
    path: PathBuf,
}

impl DestRoot {
    /// Check the configured dest root: it must exist, be mounted, and hold a valid
    /// `.soulsync-dest` whose UUID equals the recorded one. Read-only.
    pub(crate) fn verify(roots: &LibraryRoots) -> Result<Self, DeliveryError> {
        let Some(configured) = roots.dest.as_ref() else {
            return Err(DeliveryError::DestNotConfigured);
        };
        let Some(expected) = configured.sentinel_uuid.as_ref() else {
            return Err(DeliveryError::DestUnavailable {
                detail: "no dest sentinel UUID is recorded".to_string(),
            });
        };
        match read_sentinel(&configured.path) {
            Ok(Some(sentinel)) if sentinel.volume_uuid == *expected => {}
            Ok(Some(_)) => {
                return Err(DeliveryError::DestUnavailable {
                    detail: "dest sentinel names another volume".to_string(),
                })
            }
            Ok(None) => {
                return Err(DeliveryError::DestUnavailable {
                    detail: "dest root or its sentinel is missing".to_string(),
                })
            }
            Err(err) => {
                return Err(DeliveryError::DestUnavailable {
                    detail: format!("dest sentinel unreadable: {err}"),
                })
            }
        }
        let path =
            fs::canonicalize(configured.path.as_path()).map_err(|source| DeliveryError::Io {
                op: "canonicalize",
                path: configured.path.as_path().to_path_buf(),
                source,
            })?;
        Ok(Self { path })
    }

    /// The canonical dest root.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// `true` when `path` is strictly inside the dest root, compared without touching disk.
    pub(crate) fn contains(&self, path: &Path) -> bool {
        path != self.path && path.starts_with(&self.path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use soulsync_core::app_paths::DestRootPath;
    use soulsync_core::dest_sentinel::{adopt_or_create, sentinel_path, SentinelOutcome};
    use soulsync_core::settings::ConfiguredDestRoot;

    fn roots_for(
        path: &Path,
        uuid: Option<soulsync_core::dest_sentinel::SentinelUuid>,
    ) -> LibraryRoots {
        LibraryRoots {
            dest: Some(ConfiguredDestRoot {
                path: DestRootPath::from_path(path.to_path_buf()).expect("dest root path"),
                sentinel_uuid: uuid,
            }),
            share: None,
        }
    }

    #[test]
    fn verify_accepts_only_a_matching_sentinel_and_never_writes_one() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_path = tmp.path().join("library");
        fs::create_dir(&dest_path).expect("dest folder");
        let dest = DestRootPath::from_path(dest_path.clone()).expect("dest root path");

        assert!(matches!(
            DestRoot::verify(&LibraryRoots::default()),
            Err(DeliveryError::DestNotConfigured)
        ));
        assert!(matches!(
            DestRoot::verify(&roots_for(&dest_path, None)),
            Err(DeliveryError::DestUnavailable { .. })
        ));

        // Missing sentinel: refused, and verify does not create one.
        let probe = soulsync_core::dest_sentinel::SentinelUuid::parse("probe-uuid").expect("uuid");
        assert!(matches!(
            DestRoot::verify(&roots_for(&dest_path, Some(probe.clone()))),
            Err(DeliveryError::DestUnavailable { .. })
        ));
        assert!(!sentinel_path(&dest).exists());

        let sentinel = match adopt_or_create(&dest).expect("create sentinel for the test") {
            SentinelOutcome::Created(sentinel) | SentinelOutcome::Adopted(sentinel) => sentinel,
        };

        // UUID mismatch: refused, sentinel bytes unchanged.
        let before = fs::read(sentinel_path(&dest)).expect("read sentinel");
        assert!(matches!(
            DestRoot::verify(&roots_for(&dest_path, Some(probe))),
            Err(DeliveryError::DestUnavailable { .. })
        ));
        assert_eq!(fs::read(sentinel_path(&dest)).expect("reread"), before);

        // Match: accepted.
        let verified = DestRoot::verify(&roots_for(&dest_path, Some(sentinel.volume_uuid.clone())))
            .expect("matching sentinel");
        let canonical = fs::canonicalize(&dest_path).expect("canonical dest");
        assert_eq!(verified.path(), canonical.as_path());
        assert!(verified.contains(&canonical.join("Playlist A").join("track.flac")));
        assert!(!verified.contains(&canonical));
        assert!(!verified.contains(tmp.path()));

        // Corrupt sentinel: refused, file left as it was.
        fs::write(sentinel_path(&dest), b"not json").expect("corrupt sentinel");
        assert!(matches!(
            DestRoot::verify(&roots_for(&dest_path, Some(sentinel.volume_uuid))),
            Err(DeliveryError::DestUnavailable { .. })
        ));
        assert_eq!(fs::read(sentinel_path(&dest)).expect("reread"), b"not json");
    }
}
