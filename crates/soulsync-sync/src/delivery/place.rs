//! Choosing a final name, adopting a same-named file, and the temp sweep (ADR-0005 adoption
//! rules, `automator/delivery.py:420-476` and `840-935`).

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};

use soulsync_core::library_db::{LibraryDb, SeenFile};

use crate::songs::LibraryFileId;

use super::dest::DestRoot;
use super::naming::{is_audio_name, suffixed_name, TMP_PREFIX};
use super::safety::{nfc_path, PlacedAlbum, PlacedFile};
use super::{BatchCtx, DeliveryError};
use crate::staging::StagingIndex;

/// How many ` (n)` names delivery tries before it gives up on a folder.
const MAX_SUFFIX: u32 = 1000;

/// A track file delivery wrote, or a same-named file it adopted.
pub(super) enum TrackPlacementResult {
    Placed(PlacedFile),
    /// `incoming_size` is the byte size of the file delivery would have placed. A file adopted
    /// through its delivery record differs from it on disk.
    Adopted {
        file: PlacedFile,
        incoming_size: u64,
    },
}

impl TrackPlacementResult {
    pub(super) fn file(&self) -> &PlacedFile {
        match self {
            Self::Placed(file) | Self::Adopted { file, .. } => file,
        }
    }

    /// The size the delivery record keeps: the incoming file's size. For a placed file it is
    /// `on_disk`'s size, which the placement size check made equal to the incoming size.
    pub(super) fn delivered_size(&self, on_disk: &SeenFile) -> u64 {
        match self {
            Self::Placed(_) => on_disk.size_bytes,
            Self::Adopted { incoming_size, .. } => *incoming_size,
        }
    }

    pub(super) fn path(&self) -> &Path {
        self.file().path()
    }

    pub(super) fn is_adopted(&self) -> bool {
        matches!(self, Self::Adopted { .. })
    }

    pub(super) fn into_file(self) -> PlacedFile {
        match self {
            Self::Placed(file) | Self::Adopted { file, .. } => file,
        }
    }

    /// Undo a placement after a later step failed: remove a file this delivery wrote, keep an
    /// adopted one.
    pub(super) fn undo(self) {
        if let Self::Placed(file) = self {
            file.remove_unrecorded();
        }
    }
}

/// An album folder delivery wrote, or a same-named folder it adopted.
pub(super) enum AlbumPlacementResult {
    Placed(PlacedAlbum),
    Adopted(PathBuf),
}

impl AlbumPlacementResult {
    pub(super) fn path(&self) -> &Path {
        match self {
            Self::Placed(album) => album.path(),
            Self::Adopted(path) => path,
        }
    }

    pub(super) fn is_adopted(&self) -> bool {
        matches!(self, Self::Adopted(_))
    }

    pub(super) fn undo(self) {
        if let Self::Placed(album) = self {
            album.remove_unrecorded();
        }
    }
}

/// Create `dir` and its missing parents strictly below the existing dest root, one level at a
/// time, so an unmounted volume never gets stub folders.
pub(super) fn ensure_dir(dest: &DestRoot, dir: &Path) -> Result<(), DeliveryError> {
    let rel = dir
        .strip_prefix(dest.path())
        .map_err(|_| DeliveryError::OutsideDestRoot {
            path: dir.to_path_buf(),
        })?;
    if !dest.path().is_dir() {
        return Err(DeliveryError::DestUnavailable {
            detail: "dest root is no longer a folder".to_string(),
        });
    }
    let mut current = dest.path().to_path_buf();
    for part in rel.components() {
        let Component::Normal(name) = part else {
            return Err(DeliveryError::OutsideDestRoot {
                path: dir.to_path_buf(),
            });
        };
        current.push(name);
        match fs::create_dir(&current) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists && current.is_dir() => {}
            Err(source) => {
                return Err(DeliveryError::Io {
                    op: "create_dir",
                    path: current,
                    source,
                })
            }
        }
    }
    Ok(())
}

/// `path` relative to the dest root as a POSIX string, as `delivered_path` stores it.
pub(super) fn rel_to_dest(dest: &DestRoot, path: &Path) -> Result<String, DeliveryError> {
    let rel = path
        .strip_prefix(dest.path())
        .map_err(|_| DeliveryError::OutsideDestRoot {
            path: path.to_path_buf(),
        })?;
    let text = nfc_path(rel)?;
    Ok(text)
}

/// The first folder below the dest root that holds `path`, or `None` when `path` is outside the
/// dest root or directly in it.
pub(super) fn top_level_folder(dest: &DestRoot, path: &Path) -> Option<String> {
    let rel = path.strip_prefix(dest.path()).ok()?;
    let mut parts = rel.components();
    let first = parts.next()?;
    parts.next()?;
    match first {
        Component::Normal(name) => name.to_str().map(str::to_string),
        _ => None,
    }
}

fn stat_entry(path: &Path) -> Result<Option<fs::Metadata>, DeliveryError> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(Some(meta)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(DeliveryError::Io {
            op: "stat",
            path: path.to_path_buf(),
            source,
        }),
    }
}

/// ADR-0005 adoption of one audio file: the sizes match, or the file's live file ID has a
/// delivery record whose recorded size equals the incoming size.
fn adoptable_audio(
    ctx: &BatchCtx<'_>,
    path: &Path,
    existing_size: u64,
    incoming_size: u64,
) -> Result<bool, DeliveryError> {
    if existing_size == incoming_size {
        return Ok(true);
    }
    let abs = nfc_path(path)?;
    let live = ctx
        .deps
        .db
        .read(|conn| LibraryDb::live_file_by_path_in_tx(conn, &abs))
        .map_err(DeliveryError::Library)?;
    let Some(live) = live else {
        return Ok(false);
    };
    let file_id = LibraryFileId::new(live.file_id)?;
    Ok(ctx
        .store()
        .has_delivery_record_with_size(file_id, incoming_size)?)
}

/// Deliver `source` into `dir` as `name`: adopt a same-named file that passes the adoption
/// rules, otherwise use the first free ` (n)` name. Never replaces a file.
pub(super) fn place_track(
    ctx: &BatchCtx<'_>,
    source: &Path,
    dir: &Path,
    name: &str,
) -> Result<TrackPlacementResult, DeliveryError> {
    ensure_dir(ctx.dest, dir)?;
    let incoming = fs::metadata(source)
        .map_err(|source_err| DeliveryError::Io {
            op: "stat",
            path: source.to_path_buf(),
            source: source_err,
        })?
        .len();
    for index in 1..=MAX_SUFFIX {
        let candidate_name = if index == 1 {
            name.to_string()
        } else {
            suffixed_name(name, index, true)
        };
        let candidate = dir.join(&candidate_name);
        match stat_entry(&candidate)? {
            None => {
                return PlacedFile::place_exclusive(ctx.dest, ctx.faults, source, &candidate)
                    .map(TrackPlacementResult::Placed)
            }
            Some(meta)
                if meta.is_file() && adoptable_audio(ctx, &candidate, meta.len(), incoming)? =>
            {
                tracing::info!(path = %candidate.display(), "adopted existing matching track");
                return PlacedFile::adopt(&candidate).map(|file| TrackPlacementResult::Adopted {
                    file,
                    incoming_size: incoming,
                });
            }
            Some(_) => {}
        }
    }
    Err(DeliveryError::NameTaken {
        path: dir.join(name),
    })
}

/// Every non-hidden regular file under `dir`, as `(rel posix path, byte size)` in path order.
pub(super) fn snapshot_files(dir: &Path) -> Result<Vec<(String, u64)>, DeliveryError> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, u64>) -> Result<(), DeliveryError> {
        let entries = fs::read_dir(dir).map_err(|source| DeliveryError::Io {
            op: "read_dir",
            path: dir.to_path_buf(),
            source,
        })?;
        for entry in entries {
            let entry = entry.map_err(|source| DeliveryError::Io {
                op: "read_dir",
                path: dir.to_path_buf(),
                source,
            })?;
            let name = entry.file_name();
            if name.to_string_lossy().starts_with('.') {
                continue;
            }
            let path = entry.path();
            let Some(meta) = stat_entry(&path)? else {
                continue;
            };
            if meta.is_dir() {
                walk(root, &path, out)?;
            } else if meta.is_file() {
                let rel = path.strip_prefix(root).unwrap_or(&path);
                let rel = nfc_path(rel)?;
                out.insert(rel, meta.len());
            }
        }
        Ok(())
    }
    let mut out = BTreeMap::new();
    walk(dir, dir, &mut out)?;
    Ok(out.into_iter().collect())
}

/// Album adoption: the same set of files, audio files passing either adoption rule and other
/// files matching by byte size.
fn adoptable_album(
    ctx: &BatchCtx<'_>,
    existing_dir: &Path,
    source: &AlbumSource,
) -> Result<bool, DeliveryError> {
    let existing = snapshot_files(existing_dir)?;
    if existing.len() != source.files.len() {
        return Ok(false);
    }
    for ((existing_rel, existing_size), (rel, file)) in existing.iter().zip(&source.files) {
        if existing_rel != rel {
            return Ok(false);
        }
        let matches = if is_audio_name(rel) {
            adoptable_audio(ctx, &existing_dir.join(rel), *existing_size, file.size)?
        } else {
            *existing_size == file.size
        };
        if !matches {
            return Ok(false);
        }
    }
    Ok(true)
}

/// One file of an [`AlbumSource`]: where delivery copies it from, and its byte size.
pub(super) struct AlbumSourceFile {
    pub(super) path: PathBuf,
    pub(super) size: u64,
}

/// Exactly the files delivery copies for one album, keyed by `rel_in_album`. Delivery copies
/// these files and nothing else, so a file beside them in their folder is never copied.
pub(super) struct AlbumSource {
    files: BTreeMap<String, AlbumSourceFile>,
}

impl AlbumSource {
    /// A staged album: the files its own `album_files` rows name, built only by
    /// `album::staged_album`.
    pub(super) fn recorded(files: BTreeMap<String, AlbumSourceFile>) -> Self {
        Self { files }
    }

    /// An album folder already delivered under the dest root, for fan-out: every file in it.
    /// A folder outside the dest root, such as a staging folder, is refused.
    pub(super) fn delivered_folder(dest: &DestRoot, dir: &Path) -> Result<Self, DeliveryError> {
        if !dest.contains(dir) {
            return Err(DeliveryError::OutsideDestRoot {
                path: dir.to_path_buf(),
            });
        }
        let files = snapshot_files(dir)?
            .into_iter()
            .map(|(rel, size)| {
                let path = dir.join(&rel);
                (rel, AlbumSourceFile { path, size })
            })
            .collect();
        Ok(Self { files })
    }

    /// `(rel_in_album, file)` in path order.
    pub(super) fn files(&self) -> impl Iterator<Item = (&String, &AlbumSourceFile)> {
        self.files.iter()
    }

    pub(super) fn has_audio(&self) -> bool {
        self.files.keys().any(|rel| is_audio_name(rel))
    }
}

/// Deliver the album `source` into `parent` as `name`: adopt a same-named folder that passes
/// album adoption, otherwise use the first free ` (n)` name.
pub(super) fn place_album(
    ctx: &BatchCtx<'_>,
    source: &AlbumSource,
    parent: &Path,
    name: &str,
) -> Result<AlbumPlacementResult, DeliveryError> {
    ensure_dir(ctx.dest, parent)?;
    for index in 1..=MAX_SUFFIX {
        let candidate_name = if index == 1 {
            name.to_string()
        } else {
            suffixed_name(name, index, false)
        };
        let candidate = parent.join(&candidate_name);
        match stat_entry(&candidate)? {
            None => {
                return PlacedAlbum::place_exclusive(ctx.dest, ctx.faults, source, &candidate)
                    .map(AlbumPlacementResult::Placed)
            }
            Some(meta) if meta.is_dir() && adoptable_album(ctx, &candidate, source)? => {
                tracing::info!(path = %candidate.display(), "adopted existing matching album folder");
                return Ok(AlbumPlacementResult::Adopted(candidate));
            }
            Some(_) => {}
        }
    }
    Err(DeliveryError::NameTaken {
        path: parent.join(name),
    })
}

/// Delete every `.soulsync.tmp.*` file or folder strictly inside the dest root, never following
/// symlinks. Delivery writes temp files only beside their target in the library
/// (`safety.rs`), never in staging, so the walk never enters either staging folder, which may
/// lie under the dest root: a file there is slskd's, whatever its name. Returns how many entries
/// were removed. Failures are logged.
pub(super) fn sweep_temp_entries(dest: &DestRoot, staging: &StagingIndex) -> usize {
    fn remove(path: &Path, meta: &fs::Metadata) -> Result<(), String> {
        let result = if meta.is_dir() {
            fs::remove_dir_all(path)
        } else {
            fs::remove_file(path)
        };
        result.map_err(|err| err.to_string())
    }
    fn walk(dir: &Path, staging: &StagingIndex, removed: &mut usize) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if staging.holds(&path) {
                continue;
            }
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            let is_temp = entry.file_name().to_string_lossy().starts_with(TMP_PREFIX);
            if is_temp && !meta.file_type().is_symlink() {
                match remove(&path, &meta) {
                    Ok(()) => {
                        *removed += 1;
                        tracing::info!(path = %path.display(), "swept stale delivery temp file");
                    }
                    Err(cause) => {
                        tracing::warn!(path = %path.display(), cause = %cause, "could not remove stale delivery temp file");
                    }
                }
            } else if meta.is_dir() {
                walk(&path, staging, removed);
            }
        }
    }
    let mut removed = 0;
    walk(dest.path(), staging, &mut removed);
    removed
}
