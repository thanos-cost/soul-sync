//! The file operations in `Delivery` that can lose a user's file, each behind a type that
//! proves its precondition.
//!
//! - Placing: [`PlacedFile::place_exclusive`] copies into `<target dir>/.soulsync.tmp.<uuid>`,
//!   calls `full_fsync`, checks the copy's byte size against the source, moves it into place with
//!   `rename_exclusive` (`renamex_np(RENAME_EXCL)`), and calls `fsync_dir`. It is the only way to
//!   get a [`PlacedFile`]. On any failure it deletes only its own temp file.
//!   [`PlacedAlbum::place_exclusive`] does the same for an album folder.
//! - Deleting a replaced MP3: [`delete_replaced_file`] is the only function in the engine that
//!   deletes a delivered file. It takes a [`CommittedUpgrade`], which only
//!   [`PlacedFile::into_committed_upgrade`] builds, from the placed FLAC plus the file ID the
//!   commit transaction returned. Before deleting, it checks the FLAC is still at its path with
//!   its verified size and file ID, that the old file is inside the dest root, that no delivery
//!   record (any membership's `delivered_file_id` or any `delivered_album_files` row) points at
//!   the old file ID, and that the file at the old path is still the old file ID's file. If one
//!   does not hold, the file stays.
//! - Removing a file this operation placed, after a later step of the same delivery failed:
//!   [`PlacedFile::remove_unrecorded`] and [`PlacedAlbum::remove_unrecorded`] consume the proof,
//!   and remove the entry only while it still has the inode the placement created.
//!
//! Staging files are deleted through [`crate::staging::StagedFile`], never here.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use soulsync_core::app_db::AppDb;
use soulsync_core::file_ops::{fsync_dir, full_fsync, rename_exclusive, FsError};
use soulsync_core::library_db::{LibraryDb, SeenFile};
use unicode_normalization::UnicodeNormalization;
use uuid::Uuid;

use crate::songs::{LibraryFileId, SongStore};

use super::dest::DestRoot;
use super::faults::{DeliveryFaults, PlacementStep};
use super::naming::TMP_PREFIX;
use super::place::AlbumSource;
use super::{DeliveryError, ReplacedFileOutcome};

/// A file delivery placed under the dest root after fsync and a size check.
#[derive(Debug)]
pub(super) struct PlacedFile {
    path: PathBuf,
    size: u64,
    inode: u64,
}

/// The replaced file of an upgrade, resolved through its live `files` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct OldDeliveredFile {
    pub(super) file_id: LibraryFileId,
    pub(super) path: PathBuf,
}

/// Proof that an upgrade's FLAC is placed, verified, and committed with its delivery records.
#[derive(Debug)]
pub(super) struct CommittedUpgrade {
    new_path: PathBuf,
    new_size: u64,
    new_file_id: LibraryFileId,
    old: OldDeliveredFile,
}

/// An album folder placed under the dest root, every file fsynced and size-checked.
#[derive(Debug)]
pub(super) struct PlacedAlbum {
    path: PathBuf,
    inode: u64,
}

fn injected(op: &'static str, path: &Path) -> DeliveryError {
    DeliveryError::Io {
        op,
        path: path.to_path_buf(),
        source: io::Error::other("injected fault"),
    }
}

fn io_err<'a>(op: &'static str, path: &'a Path) -> impl FnOnce(io::Error) -> DeliveryError + 'a {
    move |source| DeliveryError::Io {
        op,
        path: path.to_path_buf(),
        source,
    }
}

fn temp_path(dir: &Path) -> PathBuf {
    dir.join(format!("{TMP_PREFIX}{}", Uuid::new_v4().simple()))
}

/// Copy one file into a new temp file, flush it with `full_fsync`, and check its byte size.
fn copy_verified(
    faults: &DeliveryFaults,
    source: &Path,
    temp: &Path,
) -> Result<u64, DeliveryError> {
    let expected = fs::metadata(source).map_err(io_err("stat", source))?.len();
    if faults.enter(PlacementStep::Copy, temp) {
        return Err(injected("copy", temp));
    }
    let mut input = File::open(source).map_err(io_err("open", source))?;
    let mut output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(temp)
        .map_err(io_err("create", temp))?;
    io::copy(&mut input, &mut output).map_err(io_err("copy", temp))?;
    if faults.enter(PlacementStep::FullFsync, temp) {
        return Err(injected("full_fsync", temp));
    }
    full_fsync(&output).map_err(io_err("full_fsync", temp))?;
    drop(output);
    let mut actual = fs::metadata(temp).map_err(io_err("stat", temp))?.len();
    if faults.enter(PlacementStep::SizeCheck, temp) {
        actual = actual.wrapping_add(1);
    }
    if actual != expected {
        return Err(DeliveryError::SizeMismatch {
            path: temp.to_path_buf(),
            expected,
            actual,
        });
    }
    Ok(actual)
}

/// Move `temp` onto `target` without replacing anything, then flush the folder entry. When the
/// folder flush fails the placed entry is removed again, while it still has `temp`'s inode.
fn rename_into_place(
    faults: &DeliveryFaults,
    temp: &Path,
    target: &Path,
) -> Result<u64, DeliveryError> {
    let inode = fs::symlink_metadata(temp)
        .map_err(io_err("stat", temp))?
        .ino();
    if faults.enter(PlacementStep::RenameExclusive, target) {
        return Err(DeliveryError::FileOps {
            op: "rename_exclusive",
            source: FsError::Other("injected fault".to_string()),
        });
    }
    match rename_exclusive(temp, target) {
        Ok(()) => {}
        Err(FsError::NameTaken) => {
            return Err(DeliveryError::NameTaken {
                path: target.to_path_buf(),
            })
        }
        Err(source) => {
            return Err(DeliveryError::FileOps {
                op: "rename_exclusive",
                source,
            })
        }
    }
    let parent = target.parent().unwrap_or(target);
    if let Err(source) = fsync_dir(parent) {
        remove_if_inode(target, inode);
        return Err(DeliveryError::Io {
            op: "fsync_dir",
            path: parent.to_path_buf(),
            source,
        });
    }
    Ok(inode)
}

/// Remove `path` only while it is the entry with `inode`. Used for entries this delivery created.
fn remove_if_inode(path: &Path, inode: u64) {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return;
    };
    if meta.ino() != inode {
        return;
    }
    let result = if meta.is_dir() {
        fs::remove_dir_all(path)
    } else {
        fs::remove_file(path)
    };
    if let Err(err) = result {
        tracing::warn!(path = %path.display(), cause = %err, "could not remove a placed file after a failed delivery");
    }
}

fn remove_temp(temp: &Path) {
    let result = match fs::symlink_metadata(temp) {
        Ok(meta) if meta.is_dir() => fs::remove_dir_all(temp),
        Ok(_) => fs::remove_file(temp),
        Err(_) => return,
    };
    if let Err(err) = result {
        tracing::warn!(path = %temp.display(), cause = %err, "could not remove a delivery temp file");
    }
}

fn check_target(dest: &DestRoot, target: &Path) -> Result<PathBuf, DeliveryError> {
    let parent = target.parent().map(Path::to_path_buf);
    match parent {
        Some(parent)
            if dest.contains(target) && (parent == dest.path() || dest.contains(&parent)) =>
        {
            Ok(parent)
        }
        _ => Err(DeliveryError::OutsideDestRoot {
            path: target.to_path_buf(),
        }),
    }
}

impl PlacedFile {
    /// Copy `source` to `target` under `dest` without ever replacing an existing file.
    pub(super) fn place_exclusive(
        dest: &DestRoot,
        faults: &DeliveryFaults,
        source: &Path,
        target: &Path,
    ) -> Result<Self, DeliveryError> {
        let parent = check_target(dest, target)?;
        let temp = temp_path(&parent);
        let placed = copy_verified(faults, source, &temp)
            .and_then(|size| rename_into_place(faults, &temp, target).map(|inode| (size, inode)));
        match placed {
            Ok((size, inode)) => Ok(Self {
                path: target.to_path_buf(),
                size,
                inode,
            }),
            Err(err) => {
                remove_temp(&temp);
                Err(err)
            }
        }
    }

    /// Take a same-named file in the target folder that passed the adoption rules as the
    /// delivered file. [`super::place::TrackPlacementResult::undo`] never removes an adopted file.
    pub(super) fn adopt(path: &Path) -> Result<Self, DeliveryError> {
        let meta = fs::metadata(path).map_err(io_err("stat", path))?;
        Ok(Self {
            path: path.to_path_buf(),
            size: meta.len(),
            inode: meta.ino(),
        })
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    /// The placed file as `register_file_in_tx` records it.
    pub(super) fn seen_file(&self) -> Result<SeenFile, DeliveryError> {
        seen_file(&self.path)
    }

    /// Remove the placed file when a later step of the same delivery failed before the commit.
    pub(super) fn remove_unrecorded(self) {
        remove_if_inode(&self.path, self.inode);
    }

    /// Call only with the file ID that the committed upgrade transaction returned for this file.
    pub(super) fn into_committed_upgrade(
        self,
        new_file_id: LibraryFileId,
        old: OldDeliveredFile,
    ) -> CommittedUpgrade {
        CommittedUpgrade {
            new_path: self.path,
            new_size: self.size,
            new_file_id,
            old,
        }
    }
}

impl PlacedAlbum {
    /// Copy every file of `source` into a temp folder beside `target`, then move the folder onto
    /// `target` without replacing anything.
    pub(super) fn place_exclusive(
        dest: &DestRoot,
        faults: &DeliveryFaults,
        source: &AlbumSource,
        target: &Path,
    ) -> Result<Self, DeliveryError> {
        let parent = check_target(dest, target)?;
        let temp = temp_path(&parent);
        let placed = fs::create_dir(&temp)
            .map_err(io_err("create_dir", &temp))
            .and_then(|()| {
                for (rel, file) in source.files() {
                    let destination = temp.join(rel);
                    if let Some(dir) = destination.parent() {
                        fs::create_dir_all(dir).map_err(io_err("create_dir", dir))?;
                    }
                    let copied = copy_verified(faults, &file.path, &destination)?;
                    if copied != file.size {
                        return Err(DeliveryError::SizeMismatch {
                            path: destination,
                            expected: file.size,
                            actual: copied,
                        });
                    }
                }
                rename_into_place(faults, &temp, target)
            });
        match placed {
            Ok(inode) => Ok(Self {
                path: target.to_path_buf(),
                inode,
            }),
            Err(err) => {
                remove_temp(&temp);
                Err(err)
            }
        }
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    /// Remove the placed album folder when a later step of the same delivery failed before the
    /// commit.
    pub(super) fn remove_unrecorded(self) {
        remove_if_inode(&self.path, self.inode);
    }
}

impl CommittedUpgrade {
    pub(super) fn old(&self) -> &OldDeliveredFile {
        &self.old
    }
}

/// `path` as an NFC absolute string, the form `files.abs_path` holds.
pub(super) fn nfc_path(path: &Path) -> Result<String, DeliveryError> {
    path.to_str()
        .map(|text| text.nfc().collect())
        .ok_or_else(|| DeliveryError::Io {
            op: "utf8",
            path: path.to_path_buf(),
            source: io::Error::new(io::ErrorKind::InvalidData, "path is not UTF-8"),
        })
}

/// The file at `path` as `register_file_in_tx` records it.
pub(super) fn seen_file(path: &Path) -> Result<SeenFile, DeliveryError> {
    let meta = fs::metadata(path).map_err(io_err("stat", path))?;
    let mtime_ns = meta
        .mtime()
        .saturating_mul(1_000_000_000)
        .saturating_add(meta.mtime_nsec());
    Ok(SeenFile {
        abs_path: nfc_path(path)?,
        inode: meta.ino(),
        size_bytes: meta.len(),
        mtime_ns,
    })
}

/// Delete an upgrade's replaced file once every check passes; otherwise keep it and say why.
pub(super) fn delete_replaced_file(
    dest: &DestRoot,
    db: &AppDb,
    store: &SongStore,
    upgrade: CommittedUpgrade,
) -> Result<ReplacedFileOutcome, DeliveryError> {
    let new_meta = fs::metadata(&upgrade.new_path).map_err(io_err("stat", &upgrade.new_path))?;
    if new_meta.len() != upgrade.new_size {
        return Err(DeliveryError::SizeMismatch {
            path: upgrade.new_path,
            expected: upgrade.new_size,
            actual: new_meta.len(),
        });
    }
    let new_abs = nfc_path(&upgrade.new_path)?;
    let new_live = db
        .read(|conn| LibraryDb::live_file_by_path_in_tx(conn, &new_abs))
        .map_err(DeliveryError::Library)?;
    if new_live.map(|live| live.file_id) != Some(upgrade.new_file_id.get()) {
        return Err(DeliveryError::NotCommitted {
            path: upgrade.new_path,
        });
    }

    let old = upgrade.old;
    if !dest.contains(&old.path) {
        return Err(DeliveryError::OutsideDestRoot { path: old.path });
    }
    let records = store.delivery_records_for_file(old.file_id)?;
    if !records.is_empty() {
        return Ok(ReplacedFileOutcome::KeptOtherRecords {
            count: records.len(),
        });
    }
    let old_abs = nfc_path(&old.path)?;
    let live = db
        .read(|conn| LibraryDb::live_file_by_path_in_tx(conn, &old_abs))
        .map_err(DeliveryError::Library)?;
    let on_disk = match fs::symlink_metadata(&old.path) {
        Ok(meta) => Some(meta),
        Err(err) if err.kind() == io::ErrorKind::NotFound => None,
        Err(source) => {
            return Err(DeliveryError::Io {
                op: "stat",
                path: old.path,
                source,
            })
        }
    };
    let Some(on_disk) = on_disk else {
        return Ok(ReplacedFileOutcome::AlreadyGone);
    };
    match live {
        Some(live)
            if live.file_id == old.file_id.get()
                && live.inode == on_disk.ino()
                && on_disk.is_file() => {}
        _ => return Ok(ReplacedFileOutcome::KeptMoved),
    }
    fs::remove_file(&old.path).map_err(io_err("remove_file", &old.path))?;
    if let Some(parent) = old.path.parent() {
        if let Err(err) = fsync_dir(parent) {
            tracing::warn!(path = %parent.display(), cause = %err, "folder flush after deleting a replaced file failed");
        }
    }
    Ok(ReplacedFileOutcome::Deleted)
}
