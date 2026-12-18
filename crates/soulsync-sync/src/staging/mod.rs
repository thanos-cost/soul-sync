//! The only way the sync engine deletes a file or folder in the two staging folders.
//!
//! slskd writes finished downloads into `downloads/` (`<data folder>/slskd/downloads` or
//! `EngineSettings::download_dir`) and keeps partial files, and complete files it could not move,
//! in `incomplete/`. [`StagingRoot`] resolves a path to a [`StagedFile`] or [`StagedFolder`] only
//! when the path sits strictly inside a canonical staging folder and is not a symlink.
//! [`StagingIndex`] maps slskd's remote paths onto both folders.
//!
//! # The staging delete rule
//!
//! A file under either staging folder is deleted only through [`StagingIndex::delete`], and only
//! when one of these holds:
//!
//! - (a) delivery copied it into the library and the commit that records the delivery
//!   succeeded: [`StagedDelete::Delivered`] carries the [`DeliveredStaging`] that only a
//!   successful delivery commit returns, the file must be one that commit recorded, and no other
//!   song in a kept status or other album's `album_files` row still records it (two songs that
//!   share one transfer share its file, so the last delivery deletes it);
//! - (b) this poll's slskd row is the transfer the engine recorded for the song (the size
//!   recorded at enqueue, `songs.selected_size` or `album_files.size`, above 0, equals the
//!   row's), the row says the transfer did not complete (cancelled, failed, or still running),
//!   the file is shorter than that size, and no other song or album record names the same
//!   remote file: [`StagedDelete::Unfinished`];
//! - (c) the file is abandoned: a staged binding names it, so the engine recorded slskd writing
//!   it for a transfer the engine enqueued; every song and album that held the binding released
//!   it; the release is at least [`crate::pacing::ABANDONED_STAGED_FILE_AGE`] old on the
//!   engine's clock; and the file still has the size the binding recorded and was last written
//!   before the binding was made and more than the stamp margin before the release:
//!   [`StagedDelete::Abandoned`]. The cleanup stage deletes at most
//!   [`crate::pacing::ABANDONED_DELETES_PER_RUN`] such files per run.
//!
//! Every other file is kept, and a file no binding names is never deleted, whatever the song
//! records say. A name never decides: the delivery temp sweep does not enter either staging
//! folder, because delivery writes no temp file there. Where a file lies, `downloads/` or
//! `incomplete/`, never decides whether it is finished. [`StagedFolder::remove_empty`] removes
//! only empty folders.

pub(crate) mod index;

pub use index::StagingIndex;
pub(crate) use index::{BoundFiles, FinishedTransfer, Located};

use std::error::Error;
use std::fmt;
use std::fs;
use std::io;
use std::num::NonZeroU64;
use std::path::{Component, Path, PathBuf};

use chrono::{DateTime, TimeDelta, Utc};

use crate::pacing::ABANDONED_STAGED_FILE_AGE;
use crate::slskd::DownloadTransfer;
use crate::songs::{DeliveredStaging, SongError, SongId, SongStore};
use crate::transfers::{TransferEnd, TransferState};

/// Typed errors of [`StagingRoot`], [`StagedFile`], and [`StagedFolder`].
#[derive(Debug)]
pub enum StagingError {
    /// The staging folder is missing or is not a folder.
    RootUnavailable { path: PathBuf, detail: String },
    /// The path resolves outside the staging folder, or to the staging folder itself.
    OutsideRoot { path: PathBuf },
    /// The path is a symlink or not of the expected kind (file or folder).
    NotRegular { path: PathBuf },
    /// A file system call failed.
    Io {
        op: &'static str,
        path: PathBuf,
        source: io::Error,
    },
    /// The song records the rule checks could not be read.
    Records(SongError),
}

impl fmt::Display for StagingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RootUnavailable { path, detail } => {
                write!(
                    f,
                    "staging folder {} is unavailable: {detail}",
                    path.display()
                )
            }
            Self::OutsideRoot { path } => {
                write!(f, "{} is not inside the staging folder", path.display())
            }
            Self::NotRegular { path } => write!(
                f,
                "{} is a symlink or not the expected kind of entry",
                path.display()
            ),
            Self::Io { op, path, source } => {
                write!(f, "{op} failed for {}: {source}", path.display())
            }
            Self::Records(err) => write!(f, "song records unavailable: {err}"),
        }
    }
}

impl Error for StagingError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            Self::Records(err) => Some(err),
            Self::RootUnavailable { .. } | Self::OutsideRoot { .. } | Self::NotRegular { .. } => {
                None
            }
        }
    }
}

/// A staging folder that exists, resolved to its canonical path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagingRoot {
    root: PathBuf,
}

impl StagingRoot {
    /// Resolve `path` to a canonical existing folder. Nothing is created.
    pub fn open(path: &Path) -> Result<Self, StagingError> {
        let root = fs::canonicalize(path).map_err(|err| StagingError::RootUnavailable {
            path: path.to_path_buf(),
            detail: err.to_string(),
        })?;
        let meta = fs::metadata(&root).map_err(|err| StagingError::RootUnavailable {
            path: root.clone(),
            detail: err.to_string(),
        })?;
        if !meta.is_dir() {
            return Err(StagingError::RootUnavailable {
                path: root,
                detail: "not a folder".to_string(),
            });
        }
        Ok(Self { root })
    }

    /// The canonical staging folder.
    pub fn path(&self) -> &Path {
        &self.root
    }

    /// Resolve `candidate` (absolute, or relative to the staging folder) to a regular file
    /// strictly inside the staging folder. `Ok(None)` when nothing exists there.
    pub(crate) fn resolve_file(
        &self,
        candidate: &Path,
    ) -> Result<Option<StagedFile>, StagingError> {
        match self.resolve_entry(candidate)? {
            None => Ok(None),
            Some((path, meta)) if meta.is_file() => Ok(Some(StagedFile { path })),
            Some((path, _)) => Err(StagingError::NotRegular { path }),
        }
    }

    /// Resolve `candidate` (absolute, or relative to the staging folder) to a folder strictly
    /// inside the staging folder, never the staging folder itself. `Ok(None)` when nothing exists
    /// there.
    pub(crate) fn resolve_folder(
        &self,
        candidate: &Path,
    ) -> Result<Option<StagedFolder>, StagingError> {
        match self.resolve_entry(candidate)? {
            None => Ok(None),
            Some((path, meta)) if meta.is_dir() => Ok(Some(StagedFolder { path })),
            Some((path, _)) => Err(StagingError::NotRegular { path }),
        }
    }

    fn resolve_entry(
        &self,
        candidate: &Path,
    ) -> Result<Option<(PathBuf, fs::Metadata)>, StagingError> {
        let joined = if candidate.is_absolute() {
            candidate.to_path_buf()
        } else {
            self.root.join(candidate)
        };
        if joined
            .components()
            .any(|part| matches!(part, Component::ParentDir | Component::CurDir))
        {
            return Err(StagingError::OutsideRoot { path: joined });
        }
        let (Some(parent), Some(name)) = (joined.parent(), joined.file_name()) else {
            return Err(StagingError::OutsideRoot { path: joined });
        };
        let canonical_parent = match fs::canonicalize(parent) {
            Ok(path) => path,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                if parent.starts_with(&self.root) {
                    return Ok(None);
                }
                return Err(StagingError::OutsideRoot { path: joined });
            }
            Err(source) => {
                return Err(StagingError::Io {
                    op: "canonicalize",
                    path: parent.to_path_buf(),
                    source,
                })
            }
        };
        if !canonical_parent.starts_with(&self.root) {
            return Err(StagingError::OutsideRoot { path: joined });
        }
        let path = canonical_parent.join(name);
        if path == self.root {
            return Err(StagingError::OutsideRoot { path });
        }
        match fs::symlink_metadata(&path) {
            Ok(meta) if meta.file_type().is_symlink() => Err(StagingError::NotRegular { path }),
            Ok(meta) => Ok(Some((path, meta))),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(source) => Err(StagingError::Io {
                op: "stat",
                path,
                source,
            }),
        }
    }
}

/// A request to delete one file under a staging folder, naming which part of the staging delete
/// rule allows it, with its evidence.
pub(crate) enum StagedDelete<'a> {
    /// Rule (a): `path` is a staged file the delivery commit behind `delivery` recorded. `store`
    /// answers whether another song still records the same file.
    Delivered {
        path: &'a Path,
        delivery: &'a DeliveredStaging,
        store: &'a SongStore,
    },
    /// Rule (b): the partial file slskd keeps in `incomplete/` for `transfer`, this poll's row,
    /// downloaded for `song`, whose transfer the engine recorded with `recorded_size`. `store`
    /// answers whether another song names the same remote file.
    Unfinished {
        transfer: &'a DownloadTransfer,
        recorded_size: Option<NonZeroU64>,
        song: &'a SongId,
        store: &'a SongStore,
    },
    /// Rule (c): the staged file at `path`, abandoned as of `now` on the engine's clock. `store`
    /// answers whether a binding names the file, whether a song still holds it, and when it was
    /// released.
    Abandoned {
        path: &'a Path,
        now: DateTime<Utc>,
        store: &'a SongStore,
    },
}

/// What [`StagingIndex::delete`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeleteOutcome {
    Deleted,
    /// Nothing was at the path.
    Absent,
    /// The rule keeps the file.
    Kept(KeptBecause),
}

/// Why the staging delete rule kept a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeptBecause {
    /// The delivery commit did not record this file.
    NotDelivered,
    /// slskd's row says the transfer completed.
    TransferCompleted,
    /// The file is as long as the whole transfer.
    FullLength,
    /// Another song or album record names the same remote file, or the same staged file.
    NamedByAnotherSong,
    /// slskd's row is not the transfer the engine recorded: another size, a size of 0, or no
    /// recorded size.
    NotThisTransfer,
    /// No staged binding names the file.
    NotBound,
    /// A song or album still holds the file's binding, or no transition released it.
    NotReleased,
    /// The binding was released less than [`crate::pacing::ABANDONED_STAGED_FILE_AGE`] ago.
    ReleasedRecently,
    /// The file no longer has the size its binding recorded.
    SizeChanged,
    /// The file was last written after the binding was made, so it is not the file the binding
    /// names: another transfer's download at a path a stale binding still names.
    WrittenAfterBinding,
    /// The file was not last written more than the stamp margin before the binding's release.
    /// The bound file stays at its path until a song lets it go, so a later download can land
    /// there only after the release, and inside the margin the two cannot be told apart.
    NotWrittenBeforeRelease,
}

impl StagingIndex {
    /// Delete one staged file when the staging delete rule allows it (module docs). The guards
    /// of [`StagingRoot`] apply: nothing outside the staging folders, no staging folder itself,
    /// no symlink. Deleting what is already gone is [`DeleteOutcome::Absent`], so a repeat is
    /// harmless.
    pub(crate) fn delete(&self, request: StagedDelete<'_>) -> Result<DeleteOutcome, StagingError> {
        match request {
            StagedDelete::Delivered {
                path,
                delivery,
                store,
            } => {
                let Some(file) = self.resolve_recorded_file(path)? else {
                    return Ok(DeleteOutcome::Absent);
                };
                let mut recorded = false;
                for staged in delivery.staged_paths() {
                    if self.resolve_recorded_file(staged).ok().flatten().as_ref() == Some(&file) {
                        recorded = true;
                        break;
                    }
                }
                let Some(song) = delivery.song_id().filter(|_| recorded) else {
                    return Ok(DeleteOutcome::Kept(KeptBecause::NotDelivered));
                };
                if store
                    .staged_file_kept_by_other_songs(song, &file.path().to_string_lossy())
                    .map_err(StagingError::Records)?
                {
                    return Ok(DeleteOutcome::Kept(KeptBecause::NamedByAnotherSong));
                }
                file.delete()?;
                Ok(DeleteOutcome::Deleted)
            }
            StagedDelete::Unfinished {
                transfer,
                recorded_size,
                song,
                store,
            } => {
                if TransferState::parse(&transfer.state)
                    == TransferState::Completed(TransferEnd::Succeeded)
                {
                    return Ok(DeleteOutcome::Kept(KeptBecause::TransferCompleted));
                }
                let Some(size) = recorded_size.filter(|size| size.get() == transfer.size) else {
                    return Ok(DeleteOutcome::Kept(KeptBecause::NotThisTransfer));
                };
                let kept_by_others = store
                    .remote_filenames_kept_by_other_songs(song)
                    .map_err(StagingError::Records)?;
                if kept_by_others.contains(transfer.filename.as_str()) {
                    return Ok(DeleteOutcome::Kept(KeptBecause::NamedByAnotherSong));
                }
                let Some(partial) =
                    self.locate_move_failed(&transfer.username, &transfer.filename, None)?
                else {
                    return Ok(DeleteOutcome::Absent);
                };
                if file_length(partial.path())? >= size.get() {
                    return Ok(DeleteOutcome::Kept(KeptBecause::FullLength));
                }
                partial.delete()?;
                Ok(DeleteOutcome::Deleted)
            }
            StagedDelete::Abandoned { path, now, store } => {
                match self.abandoned_file(path, now, store)? {
                    Ok(file) => {
                        file.delete()?;
                        Ok(DeleteOutcome::Deleted)
                    }
                    Err(outcome) => Ok(outcome),
                }
            }
        }
    }

    /// `true` when [`StagedDelete::Abandoned`] would delete the file at `path` as of `now`.
    /// Deletes nothing.
    pub(crate) fn is_abandoned(
        &self,
        path: &Path,
        now: DateTime<Utc>,
        store: &SongStore,
    ) -> Result<bool, StagingError> {
        Ok(self.abandoned_file(path, now, store)?.is_ok())
    }

    /// Rule (c) at the file: the staged file to delete, or the outcome that keeps it.
    fn abandoned_file(
        &self,
        path: &Path,
        now: DateTime<Utc>,
        store: &SongStore,
    ) -> Result<Result<StagedFile, DeleteOutcome>, StagingError> {
        let Some(file) = self.resolve_recorded_file(path)? else {
            return Ok(Err(DeleteOutcome::Absent));
        };
        let kept = |because| Ok(Err(DeleteOutcome::Kept(because)));
        let Some(binding) = store
            .staged_binding_record(&file.path().to_string_lossy())
            .map_err(StagingError::Records)?
        else {
            return kept(KeptBecause::NotBound);
        };
        let Some(release) = binding.release else {
            return kept(KeptBecause::NotReleased);
        };
        let age = TimeDelta::from_std(ABANDONED_STAGED_FILE_AGE).unwrap_or(TimeDelta::MAX);
        if now.signed_duration_since(release.at) < age {
            return kept(KeptBecause::ReleasedRecently);
        }
        if file_length(file.path())? != binding.size.get() {
            return kept(KeptBecause::SizeChanged);
        }
        let written = last_written(file.path())?;
        if written > binding.bound_at + stamp_margin() {
            return kept(KeptBecause::WrittenAfterBinding);
        }
        if written + stamp_margin() >= release.at {
            return kept(KeptBecause::NotWrittenBeforeRelease);
        }
        Ok(Ok(file))
    }

    /// `true` when `path` lies inside either staging folder.
    pub(crate) fn holds(&self, path: &Path) -> bool {
        path.starts_with(self.downloads().path())
            || self
                .incomplete()
                .is_some_and(|root| path.starts_with(root.path()))
    }
}

/// Slack for comparing a file's modification time with a time the engine stamped: stamps are
/// stored to the second, and a song's queue time is stamped just after slskd accepted the
/// enqueue.
const STAMP_MARGIN: std::time::Duration = std::time::Duration::from_secs(2);

fn stamp_margin() -> TimeDelta {
    TimeDelta::from_std(STAMP_MARGIN).unwrap_or(TimeDelta::MAX)
}

/// The modification time of `path`: when slskd last wrote it, since its `File.Move` keeps it.
fn last_written(path: &Path) -> Result<DateTime<Utc>, StagingError> {
    fs::metadata(path)
        .and_then(|meta| meta.modified())
        .map(DateTime::<Utc>::from)
        .map_err(|source| StagingError::Io {
            op: "stat",
            path: path.to_path_buf(),
            source,
        })
}

fn file_length(path: &Path) -> Result<u64, StagingError> {
    fs::metadata(path)
        .map(|meta| meta.len())
        .map_err(|source| StagingError::Io {
            op: "stat",
            path: path.to_path_buf(),
            source,
        })
}

/// A regular file strictly inside a [`StagingRoot`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StagedFile {
    path: PathBuf,
}

impl StagedFile {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Delete the file. A file that is already gone counts as deleted. Private: only
    /// [`StagingIndex::delete`] decides that a staged file may go.
    fn delete(self) -> Result<(), StagingError> {
        match fs::remove_file(&self.path) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(source) => Err(StagingError::Io {
                op: "remove_file",
                path: self.path,
                source,
            }),
        }
    }
}

/// A folder strictly inside a [`StagingRoot`], never the staging folder itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StagedFolder {
    path: PathBuf,
}

impl StagedFolder {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Remove the folder's empty subfolders, then the folder itself when it is empty. Files,
    /// symlinks and folders that still hold one stay. A folder that is already gone counts as
    /// removed.
    pub(crate) fn remove_empty(self) -> Result<(), StagingError> {
        remove_empty_dirs(&self.path)
    }
}

fn remove_empty_dirs(dir: &Path) -> Result<(), StagingError> {
    let io_error = |op: &'static str, path: &Path| {
        let path = path.to_path_buf();
        move |source| StagingError::Io { op, path, source }
    };
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(io_error("read_dir", dir)(err)),
    };
    for entry in entries {
        let entry = entry.map_err(io_error("read_dir", dir))?;
        let is_dir = entry
            .file_type()
            .map_err(io_error("stat", &entry.path()))?
            .is_dir();
        if is_dir {
            remove_empty_dirs(&entry.path())?;
        }
    }
    let still_holds_entries = fs::read_dir(dir)
        .map_err(io_error("read_dir", dir))?
        .next()
        .is_some();
    if still_holds_entries {
        return Ok(());
    }
    match fs::remove_dir(dir) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(io_error("remove_dir", dir)(err)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn staging() -> (tempfile::TempDir, StagingRoot) {
        let tmp = tempfile::tempdir().expect("tempdir");
        let downloads = tmp.path().join("downloads");
        fs::create_dir(&downloads).expect("create downloads");
        let root = StagingRoot::open(&downloads).expect("open staging root");
        (tmp, root)
    }

    #[test]
    fn open_requires_an_existing_folder_and_creates_nothing() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let missing = tmp.path().join("missing");
        assert!(matches!(
            StagingRoot::open(&missing),
            Err(StagingError::RootUnavailable { .. })
        ));
        assert!(!missing.exists());

        let file = tmp.path().join("file.txt");
        fs::write(&file, b"x").expect("write file");
        assert!(matches!(
            StagingRoot::open(&file),
            Err(StagingError::RootUnavailable { .. })
        ));
    }

    #[test]
    fn resolves_and_deletes_files_and_folders_inside_the_root_only() {
        let (tmp, root) = staging();
        let album = root.path().join("Pablo Honey");
        fs::create_dir(&album).expect("album folder");
        let track = album.join("02 - Creep.flac");
        fs::write(&track, b"flac").expect("track");

        let staged = root
            .resolve_file(Path::new("Pablo Honey/02 - Creep.flac"))
            .expect("resolve relative")
            .expect("file exists");
        assert_eq!(staged.path(), track.as_path());
        staged.delete().expect("delete staged file");
        assert!(!track.exists());
        assert_eq!(root.resolve_file(&track).expect("resolve absolute"), None);

        let folder = root
            .resolve_folder(&album)
            .expect("resolve folder")
            .expect("folder exists");
        assert_eq!(folder.path(), album.as_path());
        folder.remove_empty().expect("remove the emptied folder");
        assert!(!album.exists());
        assert!(root.path().exists());

        let sibling = tmp.path().join("sibling.flac");
        fs::write(&sibling, b"keep").expect("sibling outside staging");
        assert!(matches!(
            root.resolve_file(&sibling),
            Err(StagingError::OutsideRoot { .. })
        ));
        assert!(matches!(
            root.resolve_file(Path::new("../sibling.flac")),
            Err(StagingError::OutsideRoot { .. })
        ));
        assert!(matches!(
            root.resolve_folder(root.path()),
            Err(StagingError::OutsideRoot { .. })
        ));
        assert!(matches!(
            root.resolve_folder(Path::new("/")),
            Err(StagingError::OutsideRoot { .. })
        ));
        assert!(sibling.exists());
    }

    #[test]
    fn symlinks_are_refused_even_when_they_point_inside() {
        let (tmp, root) = staging();
        let outside = tmp.path().join("outside.flac");
        fs::write(&outside, b"keep").expect("outside file");
        let link = root.path().join("link.flac");
        std::os::unix::fs::symlink(&outside, &link).expect("symlink");
        assert!(matches!(
            root.resolve_file(&link),
            Err(StagingError::NotRegular { .. })
        ));

        let outside_dir = tmp.path().join("outside-dir");
        fs::create_dir(&outside_dir).expect("outside dir");
        fs::write(outside_dir.join("keep.flac"), b"keep").expect("file in outside dir");
        let dir_link = root.path().join("dir-link");
        std::os::unix::fs::symlink(&outside_dir, &dir_link).expect("dir symlink");
        assert!(matches!(
            root.resolve_file(&dir_link.join("keep.flac")),
            Err(StagingError::OutsideRoot { .. })
        ));
        assert!(outside.exists());
        assert!(outside_dir.join("keep.flac").exists());
    }

    /// The `Abandoned` reason checks every condition at the file itself, whatever list the
    /// caller worked from: a binding names the file, nobody holds it, the release is 7 days
    /// old on the clock it is given, the size matches, and the file was written before the
    /// binding.
    #[test]
    fn the_abandoned_reason_checks_binding_release_age_and_size_at_the_file() {
        use std::sync::Arc;

        use soulsync_core::app_db::{AppDb, AppDbError};

        let (_tmp, root) = staging();
        let index = StagingIndex::new(root.clone(), None);
        let db = Arc::new(
            AppDb::open_in_memory(&[soulsync_core::core_migrations(), crate::sync_migrations()])
                .expect("app db"),
        );
        let store = SongStore::new(Arc::clone(&db));
        let folder = root.path().join("Amber");
        fs::create_dir(&folder).expect("folder");
        let at = |text: &str| {
            DateTime::parse_from_rfc3339(text)
                .expect("time")
                .with_timezone(&Utc)
        };
        let file = |name: &str, len: usize, written: &str| {
            let path = folder.join(name);
            fs::write(&path, vec![7u8; len]).expect("file");
            fs::File::options()
                .write(true)
                .open(&path)
                .and_then(|f| f.set_modified(at(written).into()))
                .expect("modification time");
            path
        };
        let before = "2026-11-29T23:59:00Z";
        let released = file("01 - Released.flac", 100, before);
        let held = file("02 - Held.flac", 100, before);
        let grown = file("03 - Grown.flac", 150, before);
        let unbound = file("04 - Unbound.flac", 100, before);
        let newer = file("05 - Newer.flac", 100, "2026-11-30T00:00:03Z");
        let released_at = "2026-12-01T00:00:00Z";
        db.transaction(|tx| {
            for (path, released) in [
                (&released, true),
                (&held, false),
                (&grown, true),
                (&newer, true),
            ] {
                tx.execute(
                    "INSERT INTO staged_bindings (local_path, peer, remote_path, size, bound_at,
                         released_at, released_by)
                     VALUES (?1, 'peer', ?2, 100, '2026-11-30T00:00:00Z', ?3, 'tf:aaaaaaaaaaaa')",
                    rusqlite::params![
                        path.to_string_lossy(),
                        format!("@@peer\\{}", path.display()),
                        released.then_some(released_at)
                    ],
                )?;
            }
            Ok::<_, AppDbError>(())
        })
        .expect("bindings");
        let delete = |path: &Path, now: DateTime<Utc>| {
            index
                .delete(StagedDelete::Abandoned {
                    path,
                    now,
                    store: &store,
                })
                .expect("rule")
        };
        let late = at("2026-12-08T00:00:00Z");
        assert_eq!(
            delete(&released, at("2026-12-07T23:00:00Z")),
            DeleteOutcome::Kept(KeptBecause::ReleasedRecently)
        );
        assert_eq!(
            delete(&released, at("2026-11-01T00:00:00Z")),
            DeleteOutcome::Kept(KeptBecause::ReleasedRecently),
            "a clock behind the release deletes nothing"
        );
        assert_eq!(
            delete(&held, late),
            DeleteOutcome::Kept(KeptBecause::NotReleased)
        );
        assert_eq!(
            delete(&grown, late),
            DeleteOutcome::Kept(KeptBecause::SizeChanged)
        );
        assert_eq!(
            delete(&unbound, late),
            DeleteOutcome::Kept(KeptBecause::NotBound)
        );
        assert_eq!(
            delete(&newer, late),
            DeleteOutcome::Kept(KeptBecause::WrittenAfterBinding),
            "a file written 3 s after its binding is another transfer's"
        );
        assert_eq!(delete(&released, late), DeleteOutcome::Deleted);
        assert_eq!(delete(&released, late), DeleteOutcome::Absent);
        assert!(!released.exists());
        assert!(held.exists() && grown.exists() && unbound.exists() && newer.exists());
    }
}
