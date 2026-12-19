//! A scan under the macOS default soft limit of 256 open files must still find every track in
//! a folder tree 300 levels deep. A walk that keeps one open folder handle per level runs out
//! of file descriptors near level 250 and skips everything below.
//!
//! `setrlimit` changes the limit for the whole process, so this test has its own test binary
//! and restores the limit when it ends, even on a panic.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use soulsync_core::app_db::AppDb;
use soulsync_core::core_migrations;
use soulsync_core::events::IgnoringObserver;
use soulsync_core::library::LibraryState;

const DEPTH: usize = 300;
/// The macOS default soft limit on open files.
const OPEN_FILE_LIMIT: libc::rlim_t = 256;

/// Lowers the soft open file limit and restores the earlier limit when dropped.
struct LoweredOpenFileLimit {
    earlier: libc::rlimit,
}

impl LoweredOpenFileLimit {
    fn to(soft: libc::rlim_t) -> Self {
        let mut earlier = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: getrlimit and setrlimit only read and write the rlimit structs passed here.
        assert_eq!(
            unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut earlier) },
            0
        );
        let lowered = libc::rlimit {
            rlim_cur: soft,
            rlim_max: earlier.rlim_max,
        };
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &lowered) }, 0);
        Self { earlier }
    }
}

impl Drop for LoweredOpenFileLimit {
    fn drop(&mut self) {
        // SAFETY: see LoweredOpenFileLimit::to.
        unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &self.earlier) };
    }
}

/// Removes the folder tree deepest level first when dropped. `TempDir` cleanup holds one open
/// folder per level and fails silently under a 256 open file limit at this depth.
struct DeepTreeCleanup {
    root: PathBuf,
    deepest: PathBuf,
}

impl Drop for DeepTreeCleanup {
    fn drop(&mut self) {
        let mut folder = self.deepest.clone();
        while folder.starts_with(&self.root) && folder != self.root {
            if let Ok(entries) = fs::read_dir(&folder) {
                for entry in entries.flatten() {
                    if entry.path().is_file() {
                        let _ = fs::remove_file(entry.path());
                    }
                }
            }
            let _ = fs::remove_dir(&folder);
            folder.pop();
        }
    }
}

#[test]
fn a_scan_under_a_256_open_file_limit_finds_every_track_in_a_300_level_folder_tree() {
    let wav =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/tags/writer_empty.wav");
    let tmp = tempfile::tempdir().expect("tempdir");
    let dest_dir = tmp.path().join("SoulseekSync");
    let mut folder = PathBuf::new();
    let mut expected = Vec::new();
    for level in 1..=DEPTH {
        folder.push("f");
        if level % 25 == 0 {
            let filename = format!("level {level}.wav");
            fs::create_dir_all(dest_dir.join(&folder)).unwrap();
            fs::copy(&wav, dest_dir.join(&folder).join(&filename)).unwrap();
            expected.push(filename);
        }
    }
    assert_eq!(expected.len(), 12);
    let _cleanup = DeepTreeCleanup {
        root: dest_dir.clone(),
        deepest: dest_dir.join(&folder),
    };

    let data_dir = tmp.path().join("data");
    fs::create_dir_all(&data_dir).unwrap();
    let app_db = Arc::new(AppDb::open(&data_dir.join("library.db"), &[core_migrations()]).unwrap());
    let state = LibraryState::new(
        data_dir,
        tmp.path().join("library_cache.db"),
        app_db,
        Arc::new(IgnoringObserver),
    )
    .unwrap();

    {
        let _limit = LoweredOpenFileLimit::to(OPEN_FILE_LIMIT);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
    }

    let mut found: Vec<String> = state
        .list_tracks(Some("dest"))
        .unwrap()
        .into_iter()
        .map(|t| t.filename)
        .collect();
    found.sort();
    expected.sort();
    assert_eq!(found, expected);
}
