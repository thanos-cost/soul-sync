//! Folder changes and track moves on disk, under the index lock. Each change patches the last
//! walk instead of walking the disk again, rebuilds the index, records ID aliases for every
//! changed track ID and folder ID, and moves the app database rows and cache rows to the new
//! paths, so custom tags and cached waveforms follow the files.

use std::collections::HashSet;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};

use super::index::build_index;
use super::meta_cache::{rekey_meta_row, rekey_meta_rows};
use super::scan::{RootWalk, WalkedFolder};
use super::{
    nfc_path, FolderNode, FolderRenameOutcome, LibrarySnapshot, LibraryState, MoveFailure,
    MoveFailureReason, MoveOutcome,
};
use crate::events::{ChangeReason, FolderRename, IdChange, LibraryChange};
use crate::file_ops::{
    create_dir_exclusive, folder_key, move_to_trash, rename_exclusive, sanitize_segment, FsError,
};
use crate::track_id::{compute_folder_id, compute_track_id, is_valid_hex_id};
use crate::waveform::{rekey_waveform_row, rekey_waveform_rows};

const FOLDER_NOT_FOUND: &str = "Folder not found";
const TRACK_NOT_FOUND: &str = "Track not found";

/// An indexed folder, found by its folder ID or by an old ID that a rename replaced.
struct FoundFolder {
    root_key: String,
    rel_path: String,
    abs_dir: PathBuf,
}

/// A track's file as the index knows it before a move.
struct MovingFile {
    track_id: String,
    root_key: String,
    rel_path: String,
    abs_path: PathBuf,
    file_id: Option<i64>,
}

/// The ID changes of one folder rename.
#[derive(Default)]
struct RenamedIds {
    folders: Vec<IdChange>,
    tracks: Vec<IdChange>,
}

impl LibraryState {
    /// Create an empty folder named `name` inside the folder `parent_id`.
    pub fn create_folder(&self, parent_id: &str, name: &str) -> Result<FolderNode, String> {
        if !is_valid_hex_id(parent_id) {
            return Err(FOLDER_NOT_FOUND.to_string());
        }
        let name = folder_name(name)?;
        self.ensure_scanned()?;

        let node = {
            let _index = self.lock_index()?;
            let parent = self.find_folder(parent_id)?;
            ensure_name_free(&parent.abs_dir, &name, None).map_err(|e| e.to_string())?;
            let abs_dir = parent.abs_dir.join(&name);
            let rel_path = join_rel(&parent.rel_path, &name);
            let facts = self.file_facts();

            let mut snap = self.write_snapshot()?;
            create_dir_exclusive(&abs_dir).map_err(|e| e.to_string())?;
            if let Some(walk) = snap
                .walks
                .iter_mut()
                .find(|w| w.spec.key == parent.root_key)
            {
                walk.folders.push(WalkedFolder {
                    abs_path: abs_dir,
                    rel_path: rel_path.clone(),
                });
            }
            snap.index = build_index(&snap.walks, facts);
            folder_node(&snap, &compute_folder_id(&parent.root_key, &rel_path))?
        };

        self.observer
            .changed(folder_change(RenamedIds::default(), Vec::new(), Vec::new()));
        Ok(node)
    }

    /// Rename the folder `folder_id` to `name`, including a case-only rename. The playing
    /// track keeps streaming: its old track ID becomes an ID alias of its new one.
    pub fn rename_folder(
        &self,
        folder_id: &str,
        name: &str,
    ) -> Result<FolderRenameOutcome, String> {
        if !is_valid_hex_id(folder_id) {
            return Err(FOLDER_NOT_FOUND.to_string());
        }
        let name = folder_name(name)?;
        self.ensure_scanned()?;

        let (outcome, change) = {
            let _index = self.lock_index()?;
            let folder = self.find_folder(folder_id)?;
            let Some((parent_rel, old_name)) = split_rel(&folder.rel_path) else {
                return Err("A library root cannot be renamed".to_string());
            };
            let new_rel = join_rel(parent_rel, &name);
            if name == old_name {
                let snap = self.read_snapshot()?;
                let folder = folder_node(&snap, &compute_folder_id(&folder.root_key, &new_rel))?;
                return Ok(FolderRenameOutcome {
                    folder,
                    folder_ids: Vec::new(),
                    track_ids: Vec::new(),
                });
            }
            let parent_abs = folder
                .abs_dir
                .parent()
                .ok_or_else(|| FOLDER_NOT_FOUND.to_string())?;
            ensure_name_free(parent_abs, &name, folder.abs_dir.file_name())
                .map_err(|e| e.to_string())?;
            let new_abs = parent_abs.join(&name);

            let facts = self.file_facts();
            let (ids, node, tracks) = {
                let mut snap = self.write_snapshot()?;
                let walk_pos = snap
                    .walks
                    .iter()
                    .position(|w| w.spec.key == folder.root_key)
                    .ok_or_else(|| FOLDER_NOT_FOUND.to_string())?;
                rename_exclusive(&folder.abs_dir, &new_abs).map_err(|e| e.to_string())?;
                let ids = move_folder_in_walk(
                    &mut snap.walks[walk_pos],
                    (&folder.rel_path, &new_rel),
                    (&folder.abs_dir, &new_abs),
                );
                snap.index = build_index(&snap.walks, facts);
                snap.aliases.record(&ids.tracks);
                snap.aliases.record(&ids.folders);
                let node = folder_node(&snap, &compute_folder_id(&folder.root_key, &new_rel))?;
                let tracks = ids
                    .tracks
                    .iter()
                    .filter_map(|c| snap.index.tracks_by_id.get(&c.new_id))
                    .map(|it| it.track.clone())
                    .collect::<Vec<_>>();
                (ids, node, tracks)
            };

            // A failed row update is not fatal: the next scan relinks the files by inode.
            if let Err(err) = self
                .db
                .rewrite_path_prefix(&nfc_path(&folder.abs_dir), &nfc_path(&new_abs))
            {
                tracing::warn!("folder rename left app database rows behind: {err}");
            }
            let cache = &self.cache_db_path;
            if let Err(err) = rekey_meta_rows(cache, &folder.root_key, &folder.rel_path, &new_rel) {
                tracing::warn!("folder rename left metadata cache rows behind: {err}");
            }
            if let Err(err) =
                rekey_waveform_rows(cache, &folder.root_key, &folder.rel_path, &new_rel)
            {
                tracing::warn!("folder rename left waveform cache rows behind: {err}");
            }

            let outcome = FolderRenameOutcome {
                folder: node,
                folder_ids: ids.folders.clone(),
                track_ids: ids.tracks.clone(),
            };
            let rename = FolderRename {
                root_key: folder.root_key,
                old_rel_path: folder.rel_path,
                new_rel_path: new_rel,
            };
            (outcome, folder_change(ids, tracks, vec![rename]))
        };

        self.observer.changed(change);
        Ok(outcome)
    }

    /// Move tracks into the folder `target_folder_id`. Each file moves with an exclusive
    /// rename, so a move never replaces a file. A track that cannot move stays put and is
    /// reported in `failed`, while the rest move. The playing track keeps streaming: its old
    /// track ID becomes an ID alias of its new one.
    pub fn move_tracks(
        &self,
        track_ids: &[String],
        target_folder_id: &str,
    ) -> Result<MoveOutcome, String> {
        if !is_valid_hex_id(target_folder_id) {
            return Err(FOLDER_NOT_FOUND.to_string());
        }
        self.ensure_scanned()?;

        let (outcome, change) = {
            let _index = self.lock_index()?;
            let target = self.find_folder(target_folder_id)?;
            let mut moved: Vec<IdChange> = Vec::new();
            let mut failed = Vec::new();
            let mut seen: HashSet<String> = HashSet::new();
            for track_id in track_ids {
                match self.move_one_track(track_id, &target, &mut seen) {
                    Ok(Some(change)) => moved.push(change),
                    Ok(None) => {}
                    Err(err) => failed.push(move_failure(track_id, err)),
                }
            }
            if moved.is_empty() {
                return Ok(MoveOutcome { moved, failed });
            }

            let facts = self.file_facts();
            let tracks = {
                let mut snap = self.write_snapshot()?;
                snap.index = build_index(&snap.walks, facts);
                snap.aliases.record(&moved);
                moved
                    .iter()
                    .filter_map(|c| snap.index.tracks_by_id.get(&c.new_id))
                    .map(|it| it.track.clone())
                    .collect()
            };
            let change = LibraryChange {
                reason: ChangeReason::Move,
                track_ids: moved.clone(),
                folder_ids: Vec::new(),
                tracks,
                folder_renames: Vec::new(),
            };
            (MoveOutcome { moved, failed }, change)
        };

        self.observer.changed(change);
        Ok(outcome)
    }

    /// Move one track's file into `target` and patch the last walk and the index entry under
    /// the snapshot write lock. Until the index is rebuilt, the old track ID resolves to the
    /// new path. None when the track is already in `target` or already moved by this batch.
    fn move_one_track(
        &self,
        track_id: &str,
        target: &FoundFolder,
        seen: &mut HashSet<String>,
    ) -> Result<Option<IdChange>, FsError> {
        if !is_valid_hex_id(track_id) {
            return Err(FsError::NotFound);
        }
        let source = {
            let snap = self.read_snapshot().map_err(FsError::Other)?;
            let it = snap.track(track_id).ok_or(FsError::NotFound)?;
            MovingFile {
                track_id: it.track.id.clone(),
                root_key: it.track.root_key.clone(),
                rel_path: it.track.rel_path.clone(),
                abs_path: it.abs_path.clone(),
                file_id: it.file_id,
            }
        };
        if !seen.insert(source.track_id.clone()) {
            return Ok(None);
        }
        let (parent_rel, name) = source
            .rel_path
            .rsplit_once('/')
            .unwrap_or(("", source.rel_path.as_str()));
        if source.root_key == target.root_key && parent_rel == target.rel_path {
            return Ok(None);
        }
        // The name as stored on disk, so a file with a non-NFC name keeps its bytes.
        let disk_name = source.abs_path.file_name().ok_or(FsError::NotFound)?;
        ensure_name_free(&target.abs_dir, name, None)?;
        let new_abs = target.abs_dir.join(disk_name);
        let new_rel = join_rel(&target.rel_path, name);

        {
            let mut snap = self.write_snapshot().map_err(FsError::Other)?;
            rename_exclusive(&source.abs_path, &new_abs)?;
            if let Some(it) = snap.index.tracks_by_id.get_mut(&source.track_id) {
                it.abs_path = new_abs.clone();
            }
            move_file_in_walks(
                &mut snap.walks,
                (&source.root_key, &source.rel_path),
                (&target.root_key, &new_rel),
                &new_abs,
            );
            // A failed row update is not fatal: the next scan relinks the file by inode.
            if let Some(file_id) = source.file_id {
                if let Err(err) = self.db.set_file_path(file_id, &nfc_path(&new_abs)) {
                    tracing::warn!("track move left its app database row behind: {err}");
                }
            }
        }

        let cache = &self.cache_db_path;
        let from = (source.root_key.as_str(), source.rel_path.as_str());
        let to = (target.root_key.as_str(), new_rel.as_str());
        if let Err(err) = rekey_meta_row(cache, from, to) {
            tracing::warn!("track move left a metadata cache row behind: {err}");
        }
        if let Err(err) = rekey_waveform_row(cache, from, to) {
            tracing::warn!("track move left a waveform cache row behind: {err}");
        }

        Ok(Some(IdChange {
            old_id: source.track_id,
            new_id: compute_track_id(&target.root_key, &new_rel),
        }))
    }

    /// Move a track's file to the macOS Trash, drop the track from the index and mark its file
    /// vanished. The file ID keeps its custom tags and analysis result, so a Put Back from the
    /// Trash relinks it on the next scan. It refuses a file whose real path, after following
    /// links, is outside the track's library root.
    pub fn delete_track(&self, track_id: &str) -> Result<(), String> {
        if !is_valid_hex_id(track_id) {
            return Err(TRACK_NOT_FOUND.to_string());
        }
        self.ensure_scanned()?;

        {
            let _index = self.lock_index()?;
            let (root_key, rel_path, abs_path, file_id, root_path) = {
                let snap = self.read_snapshot()?;
                let it = snap
                    .track(track_id)
                    .ok_or_else(|| TRACK_NOT_FOUND.to_string())?;
                let root_path = snap
                    .walks
                    .iter()
                    .find(|w| w.spec.key == it.track.root_key)
                    .map(|w| w.spec.path.clone())
                    .ok_or_else(|| TRACK_NOT_FOUND.to_string())?;
                (
                    it.track.root_key.clone(),
                    it.track.rel_path.clone(),
                    it.abs_path.clone(),
                    it.file_id,
                    root_path,
                )
            };
            ensure_inside_root(&abs_path, &root_path)?;
            let trash_dir = self
                .trash_dir
                .read()
                .map_err(|_| "trash setting lock poisoned".to_string())?
                .clone();

            let facts = self.file_facts();
            let mut snap = self.write_snapshot()?;
            match trash_dir {
                Some(dir) => {
                    let name = abs_path
                        .file_name()
                        .ok_or_else(|| TRACK_NOT_FOUND.to_string())?;
                    rename_exclusive(&abs_path, &dir.join(name)).map_err(|e| e.to_string())?;
                }
                None => {
                    move_to_trash(&abs_path).map_err(|e| e.to_string())?;
                }
            }
            if let Some(walk) = snap.walks.iter_mut().find(|w| w.spec.key == root_key) {
                walk.files.retain(|f| f.rel_path != rel_path);
            }
            snap.index = build_index(&snap.walks, facts);
            drop(snap);
            // A failed update is not fatal: the next scan marks the file vanished.
            if let Some(file_id) = file_id {
                if let Err(err) = self.db.mark_vanished(file_id) {
                    tracing::warn!("moving a track to the Trash left its file unmarked: {err}");
                }
            }
        }

        self.observer.changed(LibraryChange {
            reason: ChangeReason::Delete,
            track_ids: Vec::new(),
            folder_ids: Vec::new(),
            tracks: Vec::new(),
            folder_renames: Vec::new(),
        });
        Ok(())
    }

    /// Send tracks moved to the Trash to `dir` instead of the macOS Trash.
    #[cfg(test)]
    pub(crate) fn set_trash_dir_for_test(&self, dir: PathBuf) {
        *self.trash_dir.write().unwrap() = Some(dir);
    }

    fn find_folder(&self, folder_id: &str) -> Result<FoundFolder, String> {
        let snap = self.read_snapshot()?;
        let folders = &snap.index.folders_by_id;
        let folder = folders
            .get(folder_id)
            .or_else(|| folders.get(snap.current_id(folder_id)))
            .ok_or_else(|| FOLDER_NOT_FOUND.to_string())?;
        Ok(FoundFolder {
            root_key: folder.root_key.clone(),
            rel_path: folder.rel_path.clone(),
            abs_dir: folder.abs_dir.clone(),
        })
    }

    fn read_snapshot(&self) -> Result<std::sync::RwLockReadGuard<'_, LibrarySnapshot>, String> {
        self.snapshot
            .read()
            .map_err(|_| "library snapshot lock poisoned".to_string())
    }

    fn write_snapshot(&self) -> Result<std::sync::RwLockWriteGuard<'_, LibrarySnapshot>, String> {
        self.snapshot
            .write()
            .map_err(|_| "library snapshot lock poisoned".to_string())
    }
}

/// Fail unless `path`, with every link followed, sits inside the library root `root`.
fn ensure_inside_root(path: &Path, root: &Path) -> Result<(), String> {
    let refuse = || "The track's file is outside the library roots".to_string();
    let real = path
        .canonicalize()
        .map_err(|_| TRACK_NOT_FOUND.to_string())?;
    let root = root.canonicalize().map_err(|_| refuse())?;
    if real != root && real.starts_with(&root) {
        Ok(())
    } else {
        Err(refuse())
    }
}

/// The legacy setup's folder name rules applied to a typed name. A name with nothing left is
/// rejected rather than replaced.
fn folder_name(raw: &str) -> Result<String, String> {
    let name = sanitize_segment(raw);
    if name.is_empty() {
        Err("Folder name cannot be empty".to_string())
    } else {
        Ok(name)
    }
}

/// Fail with `NameTaken` when an entry of `dir` other than `except` has the folder key of
/// `name`. The file system's exclusive calls refuse too; this also covers a case-sensitive
/// volume.
fn ensure_name_free(dir: &Path, name: &str, except: Option<&OsStr>) -> Result<(), FsError> {
    let key = folder_key(name);
    for entry in fs::read_dir(dir)?.flatten() {
        let entry_name = entry.file_name();
        if Some(entry_name.as_os_str()) != except
            && folder_key(&entry_name.to_string_lossy()) == key
        {
            return Err(FsError::NameTaken);
        }
    }
    Ok(())
}

/// The reason and message of one track a move left where it was.
fn move_failure(track_id: &str, err: FsError) -> MoveFailure {
    let (reason, message) = match err {
        FsError::NameTaken => (
            MoveFailureReason::NameTaken,
            "A file with that name is already in the target folder".to_string(),
        ),
        FsError::CrossVolume => (
            MoveFailureReason::CrossVolume,
            "The target folder is on another volume".to_string(),
        ),
        FsError::NotFound => (
            MoveFailureReason::NotFound,
            "The track or the target folder is no longer on disk".to_string(),
        ),
        FsError::PermissionDenied => (
            MoveFailureReason::PermissionDenied,
            FsError::PermissionDenied.to_string(),
        ),
        FsError::Other(message) => (MoveFailureReason::Other, message),
    };
    MoveFailure {
        track_id: track_id.to_string(),
        reason,
        message,
    }
}

/// Patch the last walks for one file moved on disk, possibly into another library root.
fn move_file_in_walks(
    walks: &mut [RootWalk],
    (from_root, from_rel): (&str, &str),
    (to_root, to_rel): (&str, &str),
    new_abs: &Path,
) {
    let Some(from) = walks.iter().position(|w| w.spec.key == from_root) else {
        return;
    };
    let Some(pos) = walks[from]
        .files
        .iter()
        .position(|f| f.rel_path == from_rel)
    else {
        return;
    };
    let mut file = walks[from].files.remove(pos);
    file.rel_path = to_rel.to_string();
    file.abs_path = new_abs.to_path_buf();
    if let Some(to) = walks.iter_mut().find(|w| w.spec.key == to_root) {
        to.files.push(file);
    }
}

fn join_rel(parent_rel: &str, name: &str) -> String {
    if parent_rel.is_empty() {
        name.to_string()
    } else {
        format!("{parent_rel}/{name}")
    }
}

/// The parent folder and the name of a folder path relative to its library root. None for
/// the library root itself.
fn split_rel(rel_path: &str) -> Option<(&str, &str)> {
    if rel_path.is_empty() {
        return None;
    }
    Some(rel_path.rsplit_once('/').unwrap_or(("", rel_path)))
}

/// What follows `dir` in `rel_path`: "" for `dir` itself, "/..." for a path inside it.
fn rest_under<'a>(rel_path: &'a str, dir: &str) -> Option<&'a str> {
    rel_path
        .strip_prefix(dir)
        .filter(|rest| rest.is_empty() || rest.starts_with('/'))
}

fn moved_path(path: &Path, old_dir: &Path, new_dir: &Path) -> Option<PathBuf> {
    let rest = path.strip_prefix(old_dir).ok()?;
    Some(if rest.as_os_str().is_empty() {
        new_dir.to_path_buf()
    } else {
        new_dir.join(rest)
    })
}

/// Patch a root's last walk for a folder renamed on disk, and list the ID changes.
fn move_folder_in_walk(
    walk: &mut RootWalk,
    (old_rel, new_rel): (&str, &str),
    (old_abs, new_abs): (&Path, &Path),
) -> RenamedIds {
    let root_key = walk.spec.key.clone();
    let mut ids = RenamedIds::default();
    for folder in &mut walk.folders {
        let Some(rest) = rest_under(&folder.rel_path, old_rel) else {
            continue;
        };
        let rel_path = format!("{new_rel}{rest}");
        ids.folders.push(IdChange {
            old_id: compute_folder_id(&root_key, &folder.rel_path),
            new_id: compute_folder_id(&root_key, &rel_path),
        });
        if let Some(abs) = moved_path(&folder.abs_path, old_abs, new_abs) {
            folder.abs_path = abs;
        }
        folder.rel_path = rel_path;
    }
    for file in &mut walk.files {
        let Some(rest) = rest_under(&file.rel_path, old_rel) else {
            continue;
        };
        let rel_path = format!("{new_rel}{rest}");
        ids.tracks.push(IdChange {
            old_id: compute_track_id(&root_key, &file.rel_path),
            new_id: compute_track_id(&root_key, &rel_path),
        });
        if let Some(abs) = moved_path(&file.abs_path, old_abs, new_abs) {
            file.abs_path = abs;
        }
        file.rel_path = rel_path;
    }
    ids
}

fn folder_node(snap: &LibrarySnapshot, folder_id: &str) -> Result<FolderNode, String> {
    snap.index
        .folder_tree()
        .into_iter()
        .find(|node| node.id == folder_id)
        .ok_or_else(|| FOLDER_NOT_FOUND.to_string())
}

fn folder_change(
    ids: RenamedIds,
    tracks: Vec<super::Track>,
    folder_renames: Vec<FolderRename>,
) -> LibraryChange {
    LibraryChange {
        reason: ChangeReason::Folder,
        track_ids: ids.tracks,
        folder_ids: ids.folders,
        tracks,
        folder_renames,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use crate::analysis::AnalysisOutcome;
    use crate::app_db::{AppDb, AppDbError};
    use crate::events::{ChangeReason, FolderRename, IdChange, LibraryChange, LibraryObserver};
    use crate::file_ops::FsError;
    use crate::harmonic::{CamelotKey, KeyMode};
    use crate::library::meta_cache::load_root_meta_cache;
    use crate::library::{
        LibraryFolderError, LibraryRootKind, LibraryState, MoveFailure, MoveFailureReason,
        ResolvedFolderLocation, ValueSource,
    };
    use crate::track_id::{compute_folder_id, compute_track_id};
    use crate::waveform::{WaveformCacheKey, WaveformResponse, WaveformService};

    #[derive(Default)]
    struct RecordingObserver {
        heard: Mutex<Vec<LibraryChange>>,
    }

    impl LibraryObserver for RecordingObserver {
        fn changed(&self, change: LibraryChange) {
            self.heard.lock().unwrap().push(change);
        }
    }

    impl RecordingObserver {
        fn changes(&self, reason: ChangeReason) -> Vec<LibraryChange> {
            self.heard
                .lock()
                .unwrap()
                .iter()
                .filter(|c| c.reason == reason)
                .cloned()
                .collect()
        }

        fn folder_changes(&self) -> Vec<LibraryChange> {
            self.changes(ChangeReason::Folder)
        }
    }

    /// A dest root in a temp folder with copies of the golden WAV, scanned once.
    struct TestLibrary {
        _tmp: tempfile::TempDir,
        dest: PathBuf,
        cache_db: PathBuf,
        trash: PathBuf,
        state: Arc<LibraryState>,
        observer: Arc<RecordingObserver>,
    }

    const SENTINEL: &str = ".soulsync-dest";

    impl TestLibrary {
        fn new() -> Self {
            let tmp = tempfile::tempdir().expect("tempdir");
            let dest = tmp.path().join("SoulseekSync");
            let golden = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../shared/fixtures/waveform_golden.wav");
            for rel in [
                "Warmup/Artist - Opener.wav",
                "Warmup/Deep/Artist - Deeper.wav",
                "Peak/Artist - Banger.wav",
            ] {
                let path = dest.join(rel);
                fs::create_dir_all(path.parent().unwrap()).unwrap();
                fs::copy(&golden, path).unwrap();
            }
            fs::create_dir_all(dest.join("Empty")).unwrap();
            fs::write(
                dest.join(SENTINEL),
                "{\"volume_uuid\":\"mutate-test-uuid\",\"created_at\":\"2026-12-06T00:00:00Z\"}\n",
            )
            .unwrap();

            let cache_db = tmp.path().join("library_cache.db");
            let observer = Arc::new(RecordingObserver::default());
            let app_db = Arc::new(
                crate::app_db::AppDb::open(
                    &tmp.path().join("library.db"),
                    &[crate::core_migrations()],
                )
                .unwrap(),
            );
            let state = LibraryState::new(
                tmp.path().to_path_buf(),
                cache_db.clone(),
                app_db,
                observer.clone(),
            )
            .unwrap();
            state
                .set_library_root(dest.to_string_lossy().into_owned())
                .unwrap();
            let dest = dest.canonicalize().unwrap();
            // Deletes go to this folder, never to the user's Trash.
            let trash = tmp.path().join("Trash");
            fs::create_dir_all(&trash).unwrap();
            state.set_trash_dir_for_test(trash.clone());
            Self {
                _tmp: tmp,
                dest,
                cache_db,
                trash,
                state,
                observer,
            }
        }

        fn names_on_disk(&self, rel_dir: &str) -> Vec<String> {
            let mut names: Vec<String> = fs::read_dir(self.dest.join(rel_dir))
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .collect();
            names.sort();
            names
        }
    }

    fn folder_id(rel: &str) -> String {
        compute_folder_id("dest", rel)
    }

    fn track_id(rel: &str) -> String {
        compute_track_id("dest", rel)
    }

    fn id_change(old_id: String, new_id: String) -> IdChange {
        IdChange { old_id, new_id }
    }

    fn sorted(mut changes: Vec<IdChange>) -> Vec<IdChange> {
        changes.sort_by(|a, b| a.old_id.cmp(&b.old_id));
        changes
    }

    #[test]
    fn creating_a_folder_adds_an_empty_folder_and_reports_a_folder_change() {
        let lib = TestLibrary::new();

        let node = lib
            .state
            .create_folder(&folder_id(""), "  Sunday   Set. ")
            .unwrap();

        assert_eq!(node.id, folder_id("Sunday Set"));
        assert_eq!(node.name, "Sunday Set");
        assert_eq!(node.rel_path, "Sunday Set");
        assert_eq!(node.parent_id.as_deref(), Some(folder_id("").as_str()));
        assert_eq!((node.track_count, node.total_track_count), (0, 0));
        assert!(!node.is_root);
        assert!(lib.dest.join("Sunday Set").is_dir());

        let nested = lib.state.create_folder(&node.id, "B2B").unwrap();
        assert_eq!(nested.rel_path, "Sunday Set/B2B");
        assert!(lib.dest.join("Sunday Set/B2B").is_dir());

        let tree_ids: Vec<String> = lib
            .state
            .folder_tree()
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect();
        assert!(tree_ids.contains(&node.id));
        assert!(tree_ids.contains(&nested.id));

        let changes = lib.observer.folder_changes();
        assert_eq!(changes.len(), 2);
        assert!(changes
            .iter()
            .all(|c| c.track_ids.is_empty() && c.folder_ids.is_empty()));
    }

    #[test]
    fn creating_a_folder_refuses_a_taken_name_ignoring_case_and_an_empty_name() {
        let lib = TestLibrary::new();
        let root = folder_id("");
        let before = lib.names_on_disk("");

        for taken in ["Warmup", "warmup", "WARMUP", "empty"] {
            assert_eq!(
                lib.state.create_folder(&root, taken).unwrap_err(),
                FsError::NameTaken.to_string(),
                "{taken}"
            );
        }
        for empty in ["", "   ", " . . ", "..."] {
            assert_eq!(
                lib.state.create_folder(&root, empty).unwrap_err(),
                "Folder name cannot be empty".to_string(),
                "{empty:?}"
            );
        }
        assert!(lib.state.create_folder("../../etc", "x").is_err());
        assert!(lib.state.create_folder("0000000000000000", "x").is_err());

        assert_eq!(lib.names_on_disk(""), before);
        assert!(lib.observer.folder_changes().is_empty());
    }

    #[test]
    fn renaming_the_playing_tracks_folder_keeps_the_old_track_id_resolving_with_custom_tags() {
        let lib = TestLibrary::new();
        let opener = track_id("Warmup/Artist - Opener.wav");
        let deeper = track_id("Warmup/Deep/Artist - Deeper.wav");
        let file_id = lib.state.file_id(&opener).expect("file ID");
        let tag = lib.state.create_tag("Opener", None).unwrap();
        lib.state.db.tag_file_for_test(file_id, tag.id);
        assert!(lib.state.resolve_stream(&opener).is_some());

        let outcome = lib
            .state
            .rename_folder(&folder_id("Warmup"), "Early Hours")
            .unwrap();

        let new_opener = track_id("Early Hours/Artist - Opener.wav");
        let new_deeper = track_id("Early Hours/Deep/Artist - Deeper.wav");
        assert_eq!(outcome.folder.id, folder_id("Early Hours"));
        assert_eq!(outcome.folder.name, "Early Hours");
        assert_eq!(outcome.folder.rel_path, "Early Hours");
        assert_eq!(outcome.folder.total_track_count, 2);
        assert_eq!(
            sorted(outcome.folder_ids.clone()),
            sorted(vec![
                id_change(folder_id("Warmup"), folder_id("Early Hours")),
                id_change(folder_id("Warmup/Deep"), folder_id("Early Hours/Deep")),
            ])
        );
        assert_eq!(
            sorted(outcome.track_ids.clone()),
            sorted(vec![
                id_change(opener.clone(), new_opener.clone()),
                id_change(deeper.clone(), new_deeper.clone()),
            ])
        );
        assert_eq!(
            lib.names_on_disk(""),
            vec![SENTINEL, "Early Hours", "Empty", "Peak"]
        );

        // The playing track's old ID streams the same file from its new path.
        let resolved = lib.state.resolve_stream(&opener).expect("old ID resolves");
        assert_eq!(
            resolved.abs_path,
            lib.dest.join("Early Hours/Artist - Opener.wav")
        );
        assert!(resolved.abs_path.is_file());
        assert_eq!(resolved.rel_path, "Early Hours/Artist - Opener.wav");
        let track = lib
            .state
            .get_track(&opener)
            .unwrap()
            .expect("old ID finds the track");
        assert_eq!(track.id, new_opener);
        assert_eq!(track.tag_ids, vec![tag.id]);
        let playlist = lib.state.get_playlist(&folder_id("Warmup")).unwrap();
        assert_eq!(playlist.playlist.id, folder_id("Early Hours"));
        // A top-level crate holds the tracks of its subfolders too.
        assert_eq!(playlist.tracks.len(), 2);

        // The file keeps its file ID, so its custom tags stay attached, also after a scan.
        assert_eq!(lib.state.file_id(&new_opener), Some(file_id));
        assert_eq!(lib.state.db.tag_ids_for_test(file_id), vec![tag.id]);
        lib.state.rescan(None).unwrap();
        assert_eq!(lib.state.file_id(&new_opener), Some(file_id));
        assert!(lib.state.vanished_file_ids().is_empty());
        assert_eq!(lib.state.list_tags().unwrap()[0].track_count, 1);
        assert!(lib.state.resolve_stream(&opener).is_some());

        let changes = lib.observer.folder_changes();
        assert_eq!(changes.len(), 1);
        assert_eq!(
            sorted(changes[0].track_ids.clone()),
            sorted(outcome.track_ids)
        );
        assert_eq!(
            sorted(changes[0].folder_ids.clone()),
            sorted(outcome.folder_ids)
        );
        let mut fresh: Vec<String> = changes[0].tracks.iter().map(|t| t.id.clone()).collect();
        fresh.sort();
        let mut expected = vec![new_opener, new_deeper];
        expected.sort();
        assert_eq!(fresh, expected);
    }

    #[test]
    fn a_folder_rename_keeps_the_detected_key_and_bpm_of_tracks_inside() {
        let lib = TestLibrary::new();
        let opener = track_id("Warmup/Artist - Opener.wav");
        let file_id = lib.state.file_id(&opener).expect("file ID");
        let job = lib
            .state
            .analysis_backlog(usize::MAX, &HashSet::new())
            .into_iter()
            .find(|job| job.file_id == file_id)
            .expect("the untagged opener needs analysis");
        let key = CamelotKey {
            number: 8,
            mode: KeyMode::Minor,
        };
        lib.state
            .record_analysis(
                &job,
                AnalysisOutcome::Done {
                    key: Some(key),
                    bpm: Some(123.5),
                },
            )
            .unwrap();

        lib.state
            .rename_folder(&folder_id("Warmup"), "Early Hours")
            .unwrap();

        let new_opener = track_id("Early Hours/Artist - Opener.wav");
        let detected = |track: &crate::library::Track| {
            let key = track.key.as_ref().map(|k| (k.camelot.clone(), k.source));
            let bpm = track.bpm.as_ref().map(|b| (b.value, b.source));
            (key, bpm)
        };
        let expected = (
            Some(("8A".to_string(), ValueSource::Analysis)),
            Some((123.5, ValueSource::Analysis)),
        );
        let track = lib
            .state
            .get_track(&new_opener)
            .unwrap()
            .expect("renamed track");
        assert_eq!(detected(&track), expected);
        let changes = lib.observer.folder_changes();
        let reported = changes
            .last()
            .and_then(|c| c.tracks.iter().find(|t| t.id == new_opener))
            .expect("the folder change carries the renamed track");
        assert_eq!(detected(reported), expected);
    }

    #[test]
    fn a_folder_rename_keeps_both_the_custom_tags_and_the_detected_key_and_bpm_of_a_track() {
        let lib = TestLibrary::new();
        let opener = track_id("Warmup/Artist - Opener.wav");
        let file_id = lib.state.file_id(&opener).expect("file ID");
        let job = lib
            .state
            .analysis_backlog(usize::MAX, &HashSet::new())
            .into_iter()
            .find(|job| job.file_id == file_id)
            .expect("the untagged opener needs analysis");
        let key = CamelotKey {
            number: 8,
            mode: KeyMode::Minor,
        };
        lib.state
            .record_analysis(
                &job,
                AnalysisOutcome::Done {
                    key: Some(key),
                    bpm: Some(123.5),
                },
            )
            .unwrap();
        let tag = lib.state.create_tag("Opener", None).unwrap();
        let facts = |track: &crate::library::Track| {
            let key = track.key.as_ref().map(|k| (k.camelot.clone(), k.source));
            let bpm = track.bpm.as_ref().map(|b| (b.value, b.source));
            (track.tag_ids.clone(), key, bpm)
        };
        let expected = (
            vec![tag.id],
            Some(("8A".to_string(), ValueSource::Analysis)),
            Some((123.5, ValueSource::Analysis)),
        );
        let tagged = lib
            .state
            .set_track_tags(std::slice::from_ref(&opener), &[tag.id], &[])
            .unwrap();
        assert_eq!(facts(&tagged[0]), expected);

        lib.state
            .rename_folder(&folder_id("Warmup"), "Early Hours")
            .unwrap();

        let new_opener = track_id("Early Hours/Artist - Opener.wav");
        let track = lib
            .state
            .get_track(&new_opener)
            .unwrap()
            .expect("renamed track");
        assert_eq!(facts(&track), expected);
        let changes = lib.observer.folder_changes();
        let reported = changes
            .last()
            .and_then(|c| c.tracks.iter().find(|t| t.id == new_opener))
            .expect("the folder change carries the renamed track");
        assert_eq!(facts(reported), expected);
    }

    #[test]
    fn a_case_only_folder_rename_works() {
        let lib = TestLibrary::new();
        let opener = track_id("Warmup/Artist - Opener.wav");

        let outcome = lib
            .state
            .rename_folder(&folder_id("Warmup"), "WarmUp")
            .unwrap();

        assert_eq!(outcome.folder.rel_path, "WarmUp");
        assert_eq!(outcome.track_ids.len(), 2);
        assert_eq!(
            lib.names_on_disk(""),
            vec![SENTINEL, "Empty", "Peak", "WarmUp"]
        );
        let resolved = lib.state.resolve_stream(&opener).expect("old ID resolves");
        assert_eq!(resolved.rel_path, "WarmUp/Artist - Opener.wav");
    }

    #[test]
    fn a_folder_name_collision_returns_name_taken_and_leaves_both_folders() {
        let lib = TestLibrary::new();
        let before = lib.names_on_disk("");

        for (rel, name) in [
            ("Peak", "Warmup"),
            ("Peak", "warmup"),
            ("Warmup", "PEAK"),
            ("Warmup", "Empty"),
        ] {
            assert_eq!(
                lib.state.rename_folder(&folder_id(rel), name).unwrap_err(),
                FsError::NameTaken.to_string(),
                "{rel} to {name}"
            );
        }

        assert_eq!(lib.names_on_disk(""), before);
        assert_eq!(
            lib.names_on_disk("Warmup"),
            vec!["Artist - Opener.wav", "Deep"]
        );
        assert_eq!(lib.names_on_disk("Peak"), vec!["Artist - Banger.wav"]);
        assert!(lib
            .state
            .resolve_stream(&track_id("Peak/Artist - Banger.wav"))
            .is_some());
        assert!(lib.observer.folder_changes().is_empty());
    }

    #[test]
    fn a_library_root_cannot_be_renamed_and_the_dest_sentinel_stays() {
        let lib = TestLibrary::new();

        assert_eq!(
            lib.state
                .rename_folder(&folder_id(""), "Renamed")
                .unwrap_err(),
            "A library root cannot be renamed"
        );
        assert!(lib.state.rename_folder("not-a-hex-id", "x").is_err());
        assert_eq!(
            lib.state
                .rename_folder(&folder_id("Warmup"), "  ")
                .unwrap_err(),
            "Folder name cannot be empty"
        );

        lib.state
            .rename_folder(&folder_id("Warmup"), "Early Hours")
            .unwrap();
        assert!(lib.dest.join(SENTINEL).is_file());
        assert_eq!(lib.observer.folder_changes().len(), 1);
    }

    #[test]
    fn a_folder_rename_keeps_cached_waveforms_and_metadata() {
        let lib = TestLibrary::new();
        let waveforms = WaveformService::new(lib.cache_db.clone()).unwrap();
        let key_of = |track_id: &str| {
            let r = lib.state.resolve_track_path(track_id).unwrap();
            (
                WaveformCacheKey {
                    root_key: r.root_key,
                    rel_path: r.rel_path,
                    size_bytes: r.size_bytes,
                    mtime_ns: r.mtime_ns,
                },
                r.abs_path,
            )
        };
        let opener = track_id("Warmup/Artist - Opener.wav");
        let (key, abs) = key_of(&opener);
        let deadline = Instant::now() + Duration::from_secs(20);
        while !matches!(
            waveforms.get_or_enqueue(key.clone(), abs.clone()),
            WaveformResponse::Ready { .. }
        ) {
            assert!(Instant::now() < deadline, "waveform never became ready");
            std::thread::sleep(Duration::from_millis(50));
        }

        lib.state
            .rename_folder(&folder_id("Warmup"), "Early Hours")
            .unwrap();

        let (new_key, new_abs) = key_of(&track_id("Early Hours/Artist - Opener.wav"));
        assert_eq!(new_key.rel_path, "Early Hours/Artist - Opener.wav");
        assert!(matches!(
            waveforms.get_or_enqueue(new_key, new_abs),
            WaveformResponse::Ready { .. }
        ));

        let mut cached: Vec<String> = load_root_meta_cache(&lib.cache_db, "dest")
            .into_keys()
            .map(|(rel_path, _, _)| rel_path)
            .collect();
        cached.sort();
        assert_eq!(
            cached,
            vec![
                "Early Hours/Artist - Opener.wav",
                "Early Hours/Deep/Artist - Deeper.wav",
                "Peak/Artist - Banger.wav",
            ]
        );
    }

    fn playlist_track_ids(lib: &TestLibrary, rel: &str) -> Vec<String> {
        let mut ids: Vec<String> = lib
            .state
            .get_playlist(&folder_id(rel))
            .unwrap()
            .tracks
            .into_iter()
            .map(|t| t.id)
            .collect();
        ids.sort();
        ids
    }

    #[test]
    fn moving_a_track_keeps_its_file_bytes_dates_file_id_and_custom_tags_and_its_old_id_resolves() {
        use std::os::unix::fs::MetadataExt;

        let lib = TestLibrary::new();
        let opener = track_id("Warmup/Artist - Opener.wav");
        let deeper = track_id("Warmup/Deep/Artist - Deeper.wav");
        let banger = track_id("Peak/Artist - Banger.wav");
        let file_id = lib.state.file_id(&opener).expect("file ID");
        let tag = lib.state.create_tag("Opener", None).unwrap();
        lib.state
            .set_track_tags(std::slice::from_ref(&opener), &[tag.id], &[])
            .unwrap();
        let old_path = lib.dest.join("Warmup/Artist - Opener.wav");
        let bytes = fs::read(&old_path).unwrap();
        let before = fs::metadata(&old_path).unwrap();
        assert!(lib.state.resolve_stream(&opener).is_some());

        let outcome = lib
            .state
            .move_tracks(std::slice::from_ref(&opener), &folder_id("Peak"))
            .unwrap();

        let new_opener = track_id("Peak/Artist - Opener.wav");
        assert_eq!(
            outcome.moved,
            vec![id_change(opener.clone(), new_opener.clone())]
        );
        assert!(outcome.failed.is_empty());
        assert_eq!(lib.names_on_disk("Warmup"), vec!["Deep"]);
        assert_eq!(
            lib.names_on_disk("Peak"),
            vec!["Artist - Banger.wav", "Artist - Opener.wav"]
        );
        let new_path = lib.dest.join("Peak/Artist - Opener.wav");
        assert_eq!(fs::read(&new_path).unwrap(), bytes);
        let after = fs::metadata(&new_path).unwrap();
        assert_eq!(after.ino(), before.ino());
        assert_eq!(after.modified().unwrap(), before.modified().unwrap());
        assert_eq!(after.created().unwrap(), before.created().unwrap());

        // The track leaves its old playlist and joins the target folder's playlist.
        assert_eq!(playlist_track_ids(&lib, "Warmup"), vec![deeper]);
        let mut peak = vec![banger, new_opener.clone()];
        peak.sort();
        assert_eq!(playlist_track_ids(&lib, "Peak"), peak);

        // The playing track's old ID streams the same file from its new path.
        let resolved = lib.state.resolve_stream(&opener).expect("old ID resolves");
        assert_eq!(resolved.abs_path, new_path);
        assert_eq!(resolved.rel_path, "Peak/Artist - Opener.wav");
        let track = lib
            .state
            .get_track(&opener)
            .unwrap()
            .expect("old ID finds the track");
        assert_eq!(track.id, new_opener);

        // The file keeps its file ID, so its custom tags stay attached, also after a scan.
        assert_eq!(lib.state.file_id(&new_opener), Some(file_id));
        assert_eq!(track.tag_ids, vec![tag.id]);
        lib.state.rescan(None).unwrap();
        assert_eq!(lib.state.file_id(&new_opener), Some(file_id));
        assert!(lib.state.vanished_file_ids().is_empty());
        assert_eq!(
            lib.state.get_track(&new_opener).unwrap().unwrap().tag_ids,
            vec![tag.id]
        );
        assert_eq!(lib.state.list_tags().unwrap()[0].track_count, 1);
        assert!(lib.state.resolve_stream(&opener).is_some());

        let changes = lib.observer.changes(ChangeReason::Move);
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].track_ids, outcome.moved);
        assert!(changes[0].folder_ids.is_empty());
        assert_eq!(changes[0].tracks.len(), 1);
        assert_eq!(changes[0].tracks[0].id, new_opener);
        assert_eq!(changes[0].tracks[0].playlist_id, folder_id("Peak"));
        assert_eq!(changes[0].tracks[0].tag_ids, vec![tag.id]);
    }

    #[test]
    fn a_track_move_keeps_both_the_custom_tags_and_the_detected_key_and_bpm_of_the_track() {
        let lib = TestLibrary::new();
        let opener = track_id("Warmup/Artist - Opener.wav");
        let file_id = lib.state.file_id(&opener).expect("file ID");
        let job = lib
            .state
            .analysis_backlog(usize::MAX, &HashSet::new())
            .into_iter()
            .find(|job| job.file_id == file_id)
            .expect("the untagged opener needs analysis");
        let key = CamelotKey {
            number: 8,
            mode: KeyMode::Minor,
        };
        lib.state
            .record_analysis(
                &job,
                AnalysisOutcome::Done {
                    key: Some(key),
                    bpm: Some(123.5),
                },
            )
            .unwrap();
        let tag = lib.state.create_tag("Opener", None).unwrap();
        let facts = |track: &crate::library::Track| {
            let key = track.key.as_ref().map(|k| (k.camelot.clone(), k.source));
            let bpm = track.bpm.as_ref().map(|b| (b.value, b.source));
            (track.tag_ids.clone(), key, bpm)
        };
        let expected = (
            vec![tag.id],
            Some(("8A".to_string(), ValueSource::Analysis)),
            Some((123.5, ValueSource::Analysis)),
        );
        let tagged = lib
            .state
            .set_track_tags(std::slice::from_ref(&opener), &[tag.id], &[])
            .unwrap();
        assert_eq!(facts(&tagged[0]), expected);

        let outcome = lib
            .state
            .move_tracks(std::slice::from_ref(&opener), &folder_id("Peak"))
            .unwrap();

        let new_opener = track_id("Peak/Artist - Opener.wav");
        assert_eq!(outcome.moved, vec![id_change(opener, new_opener.clone())]);
        let track = lib
            .state
            .get_track(&new_opener)
            .unwrap()
            .expect("moved track");
        assert_eq!(facts(&track), expected);
        let changes = lib.observer.changes(ChangeReason::Move);
        let reported = changes
            .last()
            .and_then(|c| c.tracks.iter().find(|t| t.id == new_opener))
            .expect("the move change carries the moved track");
        assert_eq!(facts(reported), expected);
    }

    #[test]
    fn a_name_collision_returns_name_taken_leaves_both_files_and_the_rest_of_the_selection_moves() {
        let lib = TestLibrary::new();
        let golden = fs::read(lib.dest.join("Peak/Artist - Banger.wav")).unwrap();
        // "artist - opener.wav" differs from the moving file's name only by case.
        let taken = lib.dest.join("Empty/artist - opener.wav");
        fs::write(&taken, b"someone else's file").unwrap();
        lib.state.rescan(None).unwrap();
        let opener = track_id("Warmup/Artist - Opener.wav");
        let banger = track_id("Peak/Artist - Banger.wav");

        let outcome = lib
            .state
            .move_tracks(&[opener.clone(), banger.clone()], &folder_id("Empty"))
            .unwrap();

        assert_eq!(
            outcome.failed,
            vec![MoveFailure {
                track_id: opener.clone(),
                reason: MoveFailureReason::NameTaken,
                message: "A file with that name is already in the target folder".to_string(),
            }]
        );
        assert_eq!(
            outcome.moved,
            vec![id_change(banger, track_id("Empty/Artist - Banger.wav"))]
        );
        assert_eq!(fs::read(&taken).unwrap(), b"someone else's file");
        assert_eq!(
            fs::read(lib.dest.join("Warmup/Artist - Opener.wav")).unwrap(),
            golden
        );
        assert_eq!(
            lib.names_on_disk("Empty"),
            vec!["Artist - Banger.wav", "artist - opener.wav"]
        );
        assert!(lib.names_on_disk("Peak").is_empty());
        assert!(lib.state.resolve_stream(&opener).is_some());

        let changes = lib.observer.changes(ChangeReason::Move);
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].track_ids, outcome.moved);
    }

    #[test]
    fn a_move_into_the_current_folder_does_nothing_and_unknown_tracks_are_not_found() {
        let lib = TestLibrary::new();
        let opener = track_id("Warmup/Artist - Opener.wav");
        let missing = "0123456789abcdef".to_string();
        let malformed = "../../etc/passwd".to_string();

        let outcome = lib
            .state
            .move_tracks(
                &[opener.clone(), missing.clone(), malformed.clone()],
                &folder_id("Warmup"),
            )
            .unwrap();

        assert!(outcome.moved.is_empty());
        let failed: Vec<(String, MoveFailureReason)> = outcome
            .failed
            .into_iter()
            .map(|f| (f.track_id, f.reason))
            .collect();
        assert_eq!(
            failed,
            vec![
                (missing, MoveFailureReason::NotFound),
                (malformed, MoveFailureReason::NotFound),
            ]
        );
        assert_eq!(
            lib.names_on_disk("Warmup"),
            vec!["Artist - Opener.wav", "Deep"]
        );
        let opener = std::slice::from_ref(&opener);
        assert!(lib.state.move_tracks(opener, "not-a-folder").is_err());
        assert!(lib.state.move_tracks(opener, "0000000000000000").is_err());
        assert!(lib.observer.changes(ChangeReason::Move).is_empty());
    }

    #[test]
    fn a_denied_permission_reports_permission_denied_and_leaves_the_file() {
        use std::os::unix::fs::PermissionsExt;

        let lib = TestLibrary::new();
        let peak = lib.dest.join("Peak");
        fs::set_permissions(&peak, fs::Permissions::from_mode(0o555)).unwrap();
        let banger = track_id("Peak/Artist - Banger.wav");

        let outcome = lib
            .state
            .move_tracks(std::slice::from_ref(&banger), &folder_id("Empty"));

        fs::set_permissions(&peak, fs::Permissions::from_mode(0o755)).unwrap();
        let outcome = outcome.unwrap();
        assert!(outcome.moved.is_empty());
        assert_eq!(outcome.failed.len(), 1);
        assert_eq!(
            outcome.failed[0].reason,
            MoveFailureReason::PermissionDenied
        );
        assert_eq!(lib.names_on_disk("Peak"), vec!["Artist - Banger.wav"]);
        assert!(lib.names_on_disk("Empty").is_empty());
    }

    #[test]
    fn move_failures_map_exdev_to_cross_volume_and_serialize_in_snake_case() {
        let failure = super::move_failure(
            "0123456789abcdef",
            FsError::from(std::io::Error::from_raw_os_error(libc::EXDEV)),
        );

        assert_eq!(failure.reason, MoveFailureReason::CrossVolume);
        assert_eq!(
            serde_json::to_value(&failure).unwrap(),
            serde_json::json!({
                "track_id": "0123456789abcdef",
                "reason": "cross_volume",
                "message": "The target folder is on another volume",
            })
        );
        let reasons = [
            (libc::EEXIST, "name_taken"),
            (libc::ENOENT, "not_found"),
            (libc::EACCES, "permission_denied"),
            (libc::EIO, "other"),
        ];
        for (errno, reason) in reasons {
            let failure =
                super::move_failure("x", FsError::from(std::io::Error::from_raw_os_error(errno)));
            assert_eq!(serde_json::to_value(failure.reason).unwrap(), reason);
        }
    }

    #[test]
    fn a_moved_track_keeps_its_file_id_where_a_vanished_row_held_the_target_path() {
        let lib = TestLibrary::new();
        let stale_path = lib.dest.join("Peak/Artist - Opener.wav");
        fs::copy(lib.dest.join("Peak/Artist - Banger.wav"), &stale_path).unwrap();
        lib.state.rescan(None).unwrap();
        let stale = lib
            .state
            .file_id(&track_id("Peak/Artist - Opener.wav"))
            .expect("stale file ID");
        fs::remove_file(&stale_path).unwrap();
        lib.state.rescan(None).unwrap();
        assert_eq!(lib.state.vanished_file_ids(), vec![stale]);
        let opener = track_id("Warmup/Artist - Opener.wav");
        let file_id = lib.state.file_id(&opener).unwrap();

        lib.state
            .move_tracks(std::slice::from_ref(&opener), &folder_id("Peak"))
            .unwrap();
        lib.state.rescan(None).unwrap();

        assert_eq!(
            lib.state.file_id(&track_id("Peak/Artist - Opener.wav")),
            Some(file_id)
        );
        assert_eq!(lib.state.vanished_file_ids(), vec![stale]);
    }

    #[test]
    fn a_track_move_keeps_its_cached_waveform_and_metadata() {
        let lib = TestLibrary::new();
        let waveforms = WaveformService::new(lib.cache_db.clone()).unwrap();
        let key_of = |track_id: &str| {
            let r = lib.state.resolve_track_path(track_id).unwrap();
            (
                WaveformCacheKey {
                    root_key: r.root_key,
                    rel_path: r.rel_path,
                    size_bytes: r.size_bytes,
                    mtime_ns: r.mtime_ns,
                },
                r.abs_path,
            )
        };
        let opener = track_id("Warmup/Artist - Opener.wav");
        let (key, abs) = key_of(&opener);
        let deadline = Instant::now() + Duration::from_secs(20);
        while !matches!(
            waveforms.get_or_enqueue(key.clone(), abs.clone()),
            WaveformResponse::Ready { .. }
        ) {
            assert!(Instant::now() < deadline, "waveform never became ready");
            std::thread::sleep(Duration::from_millis(50));
        }

        lib.state
            .move_tracks(std::slice::from_ref(&opener), &folder_id(""))
            .unwrap();

        let (new_key, new_abs) = key_of(&track_id("Artist - Opener.wav"));
        assert_eq!(new_key.rel_path, "Artist - Opener.wav");
        assert!(matches!(
            waveforms.get_or_enqueue(new_key, new_abs),
            WaveformResponse::Ready { .. }
        ));
        let mut cached: Vec<String> = load_root_meta_cache(&lib.cache_db, "dest")
            .into_keys()
            .map(|(rel_path, _, _)| rel_path)
            .collect();
        cached.sort();
        assert_eq!(
            cached,
            vec![
                "Artist - Opener.wav",
                "Peak/Artist - Banger.wav",
                "Warmup/Deep/Artist - Deeper.wav",
            ]
        );
    }

    #[test]
    fn custom_tags_apply_through_a_track_id_that_a_move_or_folder_rename_replaced() {
        let lib = TestLibrary::new();
        let opener = track_id("Warmup/Artist - Opener.wav");
        let deeper = track_id("Warmup/Deep/Artist - Deeper.wav");
        let tag = lib.state.create_tag("Opener", None).unwrap();
        lib.state
            .move_tracks(std::slice::from_ref(&opener), &folder_id("Peak"))
            .unwrap();
        lib.state
            .rename_folder(&folder_id("Warmup"), "Early Hours")
            .unwrap();

        // Rows loaded before the move and the rename still carry the old track IDs.
        let fresh = lib
            .state
            .set_track_tags(&[opener.clone(), deeper.clone()], &[tag.id], &[])
            .unwrap();

        let new_opener = track_id("Peak/Artist - Opener.wav");
        let new_deeper = track_id("Early Hours/Deep/Artist - Deeper.wav");
        let ids_and_tags: Vec<(String, Vec<i64>)> = fresh
            .iter()
            .map(|t| (t.id.clone(), t.tag_ids.clone()))
            .collect();
        assert_eq!(
            ids_and_tags,
            vec![
                (new_opener.clone(), vec![tag.id]),
                (new_deeper.clone(), vec![tag.id])
            ]
        );
        let changes = lib.observer.changes(ChangeReason::Tags);
        assert_eq!(changes.last().unwrap().tracks, fresh);
        assert_eq!(
            lib.state.get_track(&new_opener).unwrap().unwrap().tag_ids,
            vec![tag.id]
        );
    }

    #[test]
    fn deleting_a_track_moves_its_file_to_the_trash_and_keeps_it_as_a_vanished_file() {
        let lib = TestLibrary::new();
        let opener = track_id("Warmup/Artist - Opener.wav");
        let file_id = lib.state.file_id(&opener).expect("file ID");
        let bytes = fs::read(lib.dest.join("Warmup/Artist - Opener.wav")).unwrap();
        let tag = lib.state.create_tag("Opener", None).unwrap();
        lib.state
            .set_track_tags(std::slice::from_ref(&opener), &[tag.id], &[])
            .unwrap();
        let job = lib
            .state
            .analysis_backlog(usize::MAX, &HashSet::new())
            .into_iter()
            .find(|job| job.file_id == file_id)
            .expect("the untagged opener needs analysis");
        lib.state
            .record_analysis(
                &job,
                AnalysisOutcome::Done {
                    key: None,
                    bpm: Some(122.0),
                },
            )
            .unwrap();

        lib.state.delete_track(&opener).unwrap();

        assert_eq!(lib.names_on_disk("Warmup"), vec!["Deep"]);
        assert_eq!(
            fs::read(lib.trash.join("Artist - Opener.wav")).unwrap(),
            bytes
        );
        assert!(lib.state.get_track(&opener).unwrap().is_none());
        assert_eq!(
            playlist_track_ids(&lib, "Warmup"),
            vec![track_id("Warmup/Deep/Artist - Deeper.wav")]
        );
        assert_eq!(lib.state.list_tags().unwrap()[0].track_count, 0);
        assert_eq!(lib.state.vanished_file_ids(), vec![file_id]);
        let changes = lib.observer.changes(ChangeReason::Delete);
        assert_eq!(changes.len(), 1);

        // A rescan does not bring the track back while its file sits in the Trash.
        lib.state.rescan(None).unwrap();
        assert!(lib.state.get_track(&opener).unwrap().is_none());
        assert_eq!(lib.state.list_tags().unwrap()[0].track_count, 0);
    }

    #[test]
    fn a_track_put_back_from_the_trash_relinks_with_its_custom_tags_and_analysis() {
        let lib = TestLibrary::new();
        let opener = track_id("Warmup/Artist - Opener.wav");
        let file_id = lib.state.file_id(&opener).expect("file ID");
        let tag = lib.state.create_tag("Opener", None).unwrap();
        lib.state
            .set_track_tags(std::slice::from_ref(&opener), &[tag.id], &[])
            .unwrap();
        let job = lib
            .state
            .analysis_backlog(usize::MAX, &HashSet::new())
            .into_iter()
            .find(|job| job.file_id == file_id)
            .expect("the untagged opener needs analysis");
        lib.state
            .record_analysis(
                &job,
                AnalysisOutcome::Done {
                    key: None,
                    bpm: Some(122.0),
                },
            )
            .unwrap();
        lib.state.delete_track(&opener).unwrap();

        fs::rename(
            lib.trash.join("Artist - Opener.wav"),
            lib.dest.join("Warmup/Artist - Opener.wav"),
        )
        .unwrap();
        lib.state.rescan(None).unwrap();

        assert_eq!(lib.state.file_id(&opener), Some(file_id));
        assert_eq!(
            lib.state.get_track(&opener).unwrap().unwrap().tag_ids,
            vec![tag.id]
        );
        assert_eq!(lib.state.list_tags().unwrap()[0].track_count, 1);
        assert!(lib.state.vanished_file_ids().is_empty());
        assert!(lib
            .state
            .analysis_backlog(usize::MAX, &HashSet::new())
            .iter()
            .all(|job| job.file_id != file_id));
    }

    #[test]
    fn deleting_a_track_twice_or_an_unknown_track_reports_not_found() {
        let lib = TestLibrary::new();
        let banger = track_id("Peak/Artist - Banger.wav");
        lib.state.delete_track(&banger).unwrap();

        assert!(lib.state.delete_track(&banger).is_err());
        assert!(lib.state.delete_track("../../etc/passwd").is_err());
        assert!(lib.state.delete_track(&track_id("Peak/Nope.wav")).is_err());
        assert_eq!(lib.observer.changes(ChangeReason::Delete).len(), 1);
    }

    #[test]
    fn deleting_refuses_a_track_whose_path_now_leads_outside_the_library_roots() {
        let lib = TestLibrary::new();
        let outside = lib._tmp.path().join("Outside");
        fs::create_dir_all(&outside).unwrap();
        // After the scan, the folder Peak is swapped for a link to a folder outside the root.
        fs::rename(
            lib.dest.join("Peak/Artist - Banger.wav"),
            outside.join("Artist - Banger.wav"),
        )
        .unwrap();
        fs::remove_dir(lib.dest.join("Peak")).unwrap();
        std::os::unix::fs::symlink(&outside, lib.dest.join("Peak")).unwrap();
        let banger = track_id("Peak/Artist - Banger.wav");

        let err = lib.state.delete_track(&banger).unwrap_err();

        assert!(err.contains("outside the library"), "{err}");
        assert!(outside.join("Artist - Banger.wav").is_file());
        assert_eq!(fs::read_dir(&lib.trash).unwrap().count(), 0);
        assert!(lib.observer.changes(ChangeReason::Delete).is_empty());
    }

    fn rename(root_key: &str, old_rel_path: &str, new_rel_path: &str) -> FolderRename {
        FolderRename {
            root_key: root_key.to_string(),
            old_rel_path: old_rel_path.to_string(),
            new_rel_path: new_rel_path.to_string(),
        }
    }

    #[test]
    fn a_folder_rename_reports_its_root_key_and_old_and_new_relative_paths() {
        let lib = TestLibrary::new();

        lib.state
            .rename_folder(&folder_id("Warmup"), "Early Hours")
            .unwrap();
        lib.state
            .rename_folder(&folder_id("Early Hours/Deep"), "Deeper")
            .unwrap();
        lib.state.rename_folder(&folder_id("Peak"), "PEAK").unwrap();

        let renames: Vec<Vec<FolderRename>> = lib
            .observer
            .folder_changes()
            .into_iter()
            .map(|c| c.folder_renames)
            .collect();
        assert_eq!(
            renames,
            vec![
                vec![rename("dest", "Warmup", "Early Hours")],
                vec![rename("dest", "Early Hours/Deep", "Early Hours/Deeper")],
                vec![rename("dest", "Peak", "PEAK")],
            ]
        );
    }

    #[test]
    fn only_a_folder_rename_carries_folder_renames() {
        let lib = TestLibrary::new();
        let banger = track_id("Peak/Artist - Banger.wav");
        let tag = lib.state.create_tag("Opener", None).unwrap();

        lib.state.create_folder(&folder_id(""), "Sunday").unwrap();
        lib.state
            .set_track_tags(std::slice::from_ref(&banger), &[tag.id], &[])
            .unwrap();
        lib.state
            .move_tracks(std::slice::from_ref(&banger), &folder_id("Sunday"))
            .unwrap();
        // A rename to the same name and a refused rename report nothing.
        lib.state
            .rename_folder(&folder_id("Warmup"), "Warmup")
            .unwrap();
        assert!(lib
            .state
            .rename_folder(&folder_id("Warmup"), "Peak")
            .is_err());
        lib.state
            .delete_track(&track_id("Sunday/Artist - Banger.wav"))
            .unwrap();
        lib.state.rescan(None).unwrap();

        let heard = lib.observer.heard.lock().unwrap();
        assert!(heard.len() >= 5);
        assert!(heard.iter().all(|c| c.folder_renames.is_empty()));
    }

    /// At each change, records whether the renamed folder is on disk under its new name and
    /// the `files` paths the app database holds.
    struct CommitProbe {
        app_db: Arc<AppDb>,
        new_dir: Mutex<Option<PathBuf>>,
        seen: Mutex<Vec<(bool, Vec<String>)>>,
    }

    impl LibraryObserver for CommitProbe {
        fn changed(&self, change: LibraryChange) {
            if change.folder_renames.is_empty() {
                return;
            }
            let on_disk = self
                .new_dir
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|dir| dir.is_dir());
            let paths = self
                .app_db
                .read(|conn| {
                    let mut stmt = conn.prepare("SELECT abs_path FROM files ORDER BY file_id")?;
                    let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
                    Ok::<_, AppDbError>(rows.collect::<Result<Vec<_>, _>>()?)
                })
                .unwrap();
            self.seen.lock().unwrap().push((on_disk, paths));
        }
    }

    #[test]
    fn the_folder_rename_reaches_the_observer_after_the_disk_and_the_app_database_changed() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest = tmp.path().join("SoulseekSync");
        let golden =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav");
        fs::create_dir_all(dest.join("Warmup")).unwrap();
        fs::copy(&golden, dest.join("Warmup/Artist - Opener.wav")).unwrap();
        fs::write(
            dest.join(SENTINEL),
            "{\"volume_uuid\":\"probe-uuid\",\"created_at\":\"2026-12-07T00:00:00Z\"}\n",
        )
        .unwrap();
        let app_db = Arc::new(
            AppDb::open(&tmp.path().join("library.db"), &[crate::core_migrations()]).unwrap(),
        );
        let probe = Arc::new(CommitProbe {
            app_db: Arc::clone(&app_db),
            new_dir: Mutex::new(None),
            seen: Mutex::new(Vec::new()),
        });
        let state = LibraryState::new(
            tmp.path().to_path_buf(),
            tmp.path().join("library_cache.db"),
            app_db,
            probe.clone(),
        )
        .unwrap();
        state
            .set_library_root(dest.to_string_lossy().into_owned())
            .unwrap();
        let new_dir = dest.canonicalize().unwrap().join("Early Hours");
        *probe.new_dir.lock().unwrap() = Some(new_dir.clone());

        state
            .rename_folder(&folder_id("Warmup"), "Early Hours")
            .unwrap();

        let seen = probe.seen.lock().unwrap();
        let expected_path = new_dir
            .join("Artist - Opener.wav")
            .to_string_lossy()
            .into_owned();
        assert_eq!(*seen, vec![(true, vec![expected_path])]);
    }

    #[test]
    fn folder_locations_tell_top_level_dest_folders_from_subfolders_roots_and_share_folders() {
        let lib = TestLibrary::new();
        let share = lib._tmp.path().join("Share");
        fs::create_dir_all(share.join("Balearic/Edits")).unwrap();
        lib.state
            .set_share_root(Some(share.to_string_lossy().into_owned()))
            .unwrap();
        let share = share.canonicalize().unwrap();
        let location =
            |kind, key: &str, rel: &str, top_level, abs: PathBuf| ResolvedFolderLocation {
                root_kind: kind,
                root_key: key.to_string(),
                rel_path: rel.to_string(),
                is_top_level_dest_folder: top_level,
                abs_path: abs,
            };
        let resolve = |id: String| lib.state.resolve_folder_location(&id).unwrap();

        assert_eq!(
            resolve(folder_id("Warmup")),
            location(
                LibraryRootKind::Dest,
                "dest",
                "Warmup",
                true,
                lib.dest.join("Warmup")
            )
        );
        assert_eq!(
            resolve(folder_id("Empty")),
            location(
                LibraryRootKind::Dest,
                "dest",
                "Empty",
                true,
                lib.dest.join("Empty")
            )
        );
        assert_eq!(
            resolve(folder_id("Warmup/Deep")),
            location(
                LibraryRootKind::Dest,
                "dest",
                "Warmup/Deep",
                false,
                lib.dest.join("Warmup/Deep")
            )
        );
        assert_eq!(
            resolve(folder_id("")),
            location(LibraryRootKind::Dest, "dest", "", false, lib.dest.clone())
        );
        assert_eq!(
            resolve(compute_folder_id("share", "Balearic")),
            location(
                LibraryRootKind::Share,
                "share",
                "Balearic",
                false,
                share.join("Balearic")
            )
        );
        assert_eq!(
            resolve(compute_folder_id("share", "Balearic/Edits")),
            location(
                LibraryRootKind::Share,
                "share",
                "Balearic/Edits",
                false,
                share.join("Balearic/Edits")
            )
        );
        assert_eq!(
            resolve(compute_folder_id("share", "")),
            location(LibraryRootKind::Share, "share", "", false, share.clone())
        );

        // The folder ID a rename replaced resolves to the folder's new place.
        lib.state
            .rename_folder(&folder_id("Warmup"), "Early Hours")
            .unwrap();
        assert_eq!(
            resolve(folder_id("Warmup")),
            location(
                LibraryRootKind::Dest,
                "dest",
                "Early Hours",
                true,
                lib.dest.join("Early Hours")
            )
        );
        assert_eq!(
            resolve(folder_id("Warmup/Deep")).rel_path,
            "Early Hours/Deep".to_string()
        );

        for id in [folder_id("Nope"), "../../etc".to_string(), String::new()] {
            assert_eq!(
                lib.state.resolve_folder_location(&id).unwrap_err(),
                LibraryFolderError::FolderNotFound {
                    folder_id: id.clone()
                }
            );
        }
    }

    /// Every row of every app database table, for checks that a call wrote nothing.
    fn all_rows(app_db: &AppDb) -> Vec<String> {
        app_db
            .read(|conn| {
                let tables: Vec<String> = {
                    let mut stmt = conn.prepare(
                        "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name",
                    )?;
                    let rows = stmt.query_map([], |r| r.get(0))?;
                    rows.collect::<Result<_, _>>()?
                };
                let mut out = Vec::new();
                for table in tables {
                    let mut stmt = conn.prepare(&format!("SELECT * FROM \"{table}\""))?;
                    let width = stmt.column_count();
                    let mut rows = stmt.query([])?;
                    while let Some(row) = rows.next()? {
                        let cells: Vec<String> = (0..width)
                            .map(|i| format!("{:?}", row.get_ref(i).unwrap()))
                            .collect();
                        out.push(format!("{table}: {}", cells.join("|")));
                    }
                }
                Ok::<_, AppDbError>(out)
            })
            .unwrap()
    }

    fn disk_listing(dir: &Path) -> Vec<(PathBuf, u64, std::time::SystemTime)> {
        walkdir::WalkDir::new(dir)
            .sort_by_file_name()
            .into_iter()
            .map(|e| {
                let e = e.unwrap();
                let meta = e.metadata().unwrap();
                (e.path().to_path_buf(), meta.len(), meta.modified().unwrap())
            })
            .collect()
    }

    #[test]
    fn resolving_a_folder_location_writes_nothing_and_never_scans() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest = tmp.path().join("SoulseekSync");
        let golden =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav");
        fs::create_dir_all(dest.join("Warmup")).unwrap();
        fs::copy(&golden, dest.join("Warmup/Artist - Opener.wav")).unwrap();
        fs::write(
            dest.join(SENTINEL),
            "{\"volume_uuid\":\"resolve-uuid\",\"created_at\":\"2026-12-07T00:00:00Z\"}\n",
        )
        .unwrap();
        let app_db = Arc::new(
            AppDb::open(&tmp.path().join("library.db"), &[crate::core_migrations()]).unwrap(),
        );
        let observer = Arc::new(RecordingObserver::default());
        let open_state = || {
            LibraryState::new(
                tmp.path().join("data"),
                tmp.path().join("library_cache.db"),
                Arc::clone(&app_db),
                observer.clone(),
            )
            .unwrap()
        };
        open_state()
            .set_library_root(dest.to_string_lossy().into_owned())
            .unwrap();
        // A fresh library state over the same app database has not scanned yet.
        let state = open_state();
        let heard_before = observer.heard.lock().unwrap().len();
        let rows_before = all_rows(&app_db);
        let disk_before = disk_listing(&dest);

        assert_eq!(
            state
                .resolve_folder_location(&folder_id("Warmup"))
                .unwrap_err(),
            LibraryFolderError::FolderNotFound {
                folder_id: folder_id("Warmup")
            }
        );
        assert_eq!(all_rows(&app_db), rows_before);
        assert_eq!(disk_listing(&dest), disk_before);
        assert_eq!(observer.heard.lock().unwrap().len(), heard_before);

        state.ensure_scanned().unwrap();
        let heard_scanned = observer.heard.lock().unwrap().len();
        let rows_scanned = all_rows(&app_db);
        let disk_scanned = disk_listing(&dest);
        for _ in 0..3 {
            let location = state.resolve_folder_location(&folder_id("Warmup")).unwrap();
            assert!(location.is_top_level_dest_folder);
        }
        assert_eq!(all_rows(&app_db), rows_scanned);
        assert_eq!(disk_listing(&dest), disk_scanned);
        assert_eq!(observer.heard.lock().unwrap().len(), heard_scanned);
    }
}
