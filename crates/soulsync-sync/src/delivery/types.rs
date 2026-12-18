//! Results of delivery batches and source folder rename checks.

use std::path::PathBuf;

use crate::songs::{SongId, SourcePk};

/// What one [`super::DeliveryService::deliver_ready`] batch did, item by item.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeliveryBatchOutcome {
    pub items: Vec<DeliveryItemOutcome>,
    /// `true` when the batch asked [`super::LibraryRescanTrigger`] for a dest rescan, whether or
    /// not the request succeeded.
    pub rescan_requested: bool,
}

/// The result for one song and membership.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryItemOutcome {
    pub song_id: SongId,
    pub source_pk: SourcePk,
    pub outcome: DeliveryOutcome,
}

/// What happened to one membership's delivery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryOutcome {
    /// A new file was placed and committed.
    Placed { path: PathBuf },
    /// A same-named file in the target folder was taken as the delivered file.
    Adopted { path: PathBuf },
    /// An already delivered file was copied into this membership's source folder.
    FannedOut { path: PathBuf },
    /// The FLAC replaced the MP3 where the MP3 now is.
    Upgraded {
        path: PathBuf,
        replaced: ReplacedFileOutcome,
    },
    /// The FLAC went to the source folder and the MP3 stayed (MP3 vanished, outside the dest
    /// root, or in `Unsorted` or a `YYYY-MM` folder).
    UpgradedBesideOld { path: PathBuf },
    /// The membership was marked `missing`.
    Missing { reason: MissingReason },
    /// The delivery failed and left staging, old files, and records as they were.
    Failed { detail: String },
}

/// Why a membership was marked `missing`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissingReason {
    /// The delivered file's file ID has no live file.
    FileVanished,
    /// A `delivered` membership has no file ID to follow.
    NoFileId,
    /// The album's audio files no longer share one folder.
    AlbumSplit,
    /// The album's common folder is the dest root itself.
    AlbumAtDestRoot,
    /// The album's common folder is a source folder.
    AlbumInSourceFolder,
    /// The album's common folder is outside the dest root.
    AlbumOutsideDestRoot,
}

/// What [`super::DeliveryService`] did with an upgrade's replaced file after the commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplacedFileOutcome {
    /// The old file was deleted.
    Deleted,
    /// Another delivery record still points at the old file, so it stayed.
    KeptOtherRecords { count: usize },
    /// The old file was already gone.
    AlreadyGone,
    /// The file at the old path is no longer the replaced file ID's file (moved or replaced
    /// since the batch read it), so it stayed.
    KeptMoved,
    /// A check, the custom tag copy, or the delete failed; the file stayed and `engine.log`
    /// holds the cause.
    KeptAfterError,
}

/// A proposed rename of a folder directly under the dest root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DestFolderRenameRequest {
    pub old_name: String,
    pub new_name: String,
}

/// The sync engine's answer to a [`DestFolderRenameRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DestFolderRenameCheck {
    Allowed,
    Refused(DestFolderRenameRefusal),
}

/// Why a top-level dest folder rename is refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DestFolderRenameRefusal {
    /// The new name's `folder_key` equals another source's, soft-deleted sources included.
    CollidesWithSource {
        source_name: String,
        soft_deleted: bool,
    },
    /// The new name is `Unsorted` or has the `YYYY-MM` form.
    Reserved { name: String },
    /// The new name is empty or not a valid folder name.
    Invalid { reason: String },
}

/// Source folders updated after a folder rename reached `Delivery` through the library observer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FolderRenameApplied {
    pub updated_sources: Vec<SourcePk>,
}

/// Source folders repaired by the startup reconcile.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReconcileOutcome {
    /// Sources that adopted a renamed top-level folder, with the new folder name.
    pub adopted: Vec<(SourcePk, String)>,
    /// Sources whose recorded folder is gone but whose files do not point at one unambiguous,
    /// allowed top-level folder. They keep their recorded folder.
    pub unresolved: Vec<SourcePk>,
}
