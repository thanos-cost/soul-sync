//! Container path rewrite: `songs.db` paths from the legacy setup's containers to the forms Phase 5
//! stores.

use std::fs;
use std::path::{Path, PathBuf};

use unicode_normalization::UnicodeNormalization;

use super::env::LegacyEnv;

/// Maps the legacy setup's container mount points to the host folders `.env` names: `/downloads`
/// to `DOWNLOAD_DIR`, `/dest` to `DEST_DIR`, `/share` to `SHARE_DIR`, and `/data` to the `data/`
/// folder beside the `.env` file. Matching is by whole path segment, so `/destination` is not
/// `/dest`, and a path under no mount point is returned unchanged.
///
/// `/downloads` maps to the canonical `DOWNLOAD_DIR` when that folder exists, because the engine
/// opens its staging folder canonical (`StagingRoot::open`) and stores every staged path under
/// it. A missing `DOWNLOAD_DIR` holds no staged file, so it maps as written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ContainerPathRewrite {
    mounts: [(&'static str, PathBuf); 4],
    dest_dir: PathBuf,
}

impl ContainerPathRewrite {
    pub(crate) fn new(env: &LegacyEnv) -> Self {
        let downloads =
            fs::canonicalize(&env.download_dir).unwrap_or_else(|_| env.download_dir.clone());
        Self {
            mounts: [
                ("/downloads", downloads),
                ("/dest", env.dest_dir.clone()),
                ("/share", env.share_dir.clone()),
                ("/data", env.data_dir.clone()),
            ],
            dest_dir: env.dest_dir.clone(),
        }
    }

    /// A `songs.db` `delivered_path` in the form Phase 5's delivery stores it: relative to the dest
    /// root, POSIX, in NFC (`delivery::place::rel_to_dest`). The legacy setup stored the same
    /// relative form, and older rows a `/dest/...` container path. A path that resolves outside
    /// the dest root, or to the dest root itself, has no such form and keeps its host path.
    pub(crate) fn delivered_path(&self, stored: &str) -> String {
        let host = self.rewrite(Path::new(stored));
        let rel = if host.is_absolute() {
            match host.strip_prefix(&self.dest_dir) {
                Ok(rel) if !rel.as_os_str().is_empty() => rel,
                _ => return host.to_string_lossy().into_owned(),
            }
        } else {
            host.as_path()
        };
        rel.to_string_lossy().nfc().collect()
    }

    /// The host path for a path stored in `songs.db`.
    pub(crate) fn rewrite(&self, stored: &Path) -> PathBuf {
        for (mount, host) in &self.mounts {
            if let Ok(rest) = stored.strip_prefix(mount) {
                return if rest.as_os_str().is_empty() {
                    host.clone()
                } else {
                    host.join(rest)
                };
            }
        }
        stored.to_path_buf()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rewrite() -> ContainerPathRewrite {
        ContainerPathRewrite::new(&LegacyEnv::for_paths(
            PathBuf::from("/Volumes/Music/Sync"),
            PathBuf::from("/Volumes/Music"),
            PathBuf::from("/Users/owner/Downloads/slskd"),
            PathBuf::from("/Users/owner/soul-sync/data"),
        ))
    }

    #[test]
    fn downloads_maps_to_download_dir() {
        assert_eq!(
            rewrite().rewrite(Path::new("/downloads/peer/Album/01 - Song.flac")),
            PathBuf::from("/Users/owner/Downloads/slskd/peer/Album/01 - Song.flac")
        );
    }

    #[test]
    fn dest_maps_to_dest_dir() {
        assert_eq!(
            rewrite().rewrite(Path::new("/dest/Chill/Artist - Song.mp3")),
            PathBuf::from("/Volumes/Music/Sync/Chill/Artist - Song.mp3")
        );
        assert_eq!(
            rewrite().rewrite(Path::new("/dest")),
            PathBuf::from("/Volumes/Music/Sync")
        );
    }

    #[test]
    fn share_maps_to_share_dir() {
        assert_eq!(
            rewrite().rewrite(Path::new("/share/Old/track.mp3")),
            PathBuf::from("/Volumes/Music/Old/track.mp3")
        );
    }

    #[test]
    fn data_maps_to_the_data_folder_beside_the_dot_env() {
        assert_eq!(
            rewrite().rewrite(Path::new("/data/textfiles/theo.txt")),
            PathBuf::from("/Users/owner/soul-sync/data/textfiles/theo.txt")
        );
    }

    #[test]
    fn a_mount_name_inside_a_longer_segment_is_not_rewritten() {
        for stored in [
            "/destination/a.mp3",
            "/dests/a.mp3",
            "/shared/a.mp3",
            "/database/x",
            "/downloads2/a",
        ] {
            assert_eq!(rewrite().rewrite(Path::new(stored)), PathBuf::from(stored));
        }
    }

    #[test]
    fn a_delivered_path_becomes_dest_relative_in_nfc() {
        let rewrite = rewrite();
        assert_eq!(
            rewrite.delivered_path("/dest/Chill/Artist - Song.mp3"),
            "Chill/Artist - Song.mp3"
        );
        assert_eq!(
            rewrite.delivered_path("Chill/Artist - Song.mp3"),
            "Chill/Artist - Song.mp3"
        );
        assert_eq!(
            rewrite.delivered_path("Chill/Beyonce\u{301}.mp3"),
            "Chill/Beyonc\u{e9}.mp3"
        );
        assert_eq!(
            rewrite.delivered_path("/Volumes/Music/Sync/Crates/Album"),
            "Crates/Album"
        );
    }

    #[test]
    fn a_delivered_path_outside_the_dest_root_keeps_its_host_path() {
        let rewrite = rewrite();
        assert_eq!(
            rewrite.delivered_path("/share/Old/a.mp3"),
            "/Volumes/Music/Old/a.mp3"
        );
        assert_eq!(rewrite.delivered_path("/dest"), "/Volumes/Music/Sync");
    }

    #[test]
    fn a_host_path_is_returned_unchanged() {
        for stored in [
            "/Volumes/Music/Sync/Chill/a.mp3",
            "/Users/owner/x/dest/a.mp3",
            "relative/dest/a.mp3",
        ] {
            assert_eq!(rewrite().rewrite(Path::new(stored)), PathBuf::from(stored));
        }
    }
}
