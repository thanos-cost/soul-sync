//! Album folder delivery and album fan-out (`automator/delivery.py:840-1110`, with the
//! ADR-0005 file-ID rules).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use crate::songs::{
    ActiveMembership, AlbumDeliveryCommit, AlbumFilePlacement, AlbumPlacement, DeliveredMembership,
    DeliveredStaging, DeliveryCandidate, MembershipStatus,
};
use crate::sources::source_folder_key;

use super::naming::{album_artist_and_name, album_folder_name, is_audio_name};
use crate::staging::{DeleteOutcome, StagedDelete, StagedFile, StagedFolder, StagingError};

use super::place::{place_album, rel_to_dest, AlbumPlacementResult, AlbumSource, AlbumSourceFile};
use super::safety::{nfc_path, seen_file};
use super::track::{mark_missing, source_dir};
use super::{
    failed_all, BatchCtx, DeliveryError, DeliveryItemOutcome, DeliveryOutcome, MissingReason,
};

fn undo_all(placed: Vec<(crate::songs::SourcePk, AlbumPlacementResult)>) {
    for (_, placement) in placed {
        placement.undo();
    }
}

fn album_placements(
    ctx: &BatchCtx<'_>,
    placed: &[(crate::songs::SourcePk, AlbumPlacementResult)],
    source: &AlbumSource,
) -> Result<Vec<AlbumPlacement>, DeliveryError> {
    placed
        .iter()
        .map(|(source_pk, placement)| {
            let dir = placement.path();
            let audio = source
                .files()
                .filter(|(rel, _)| is_audio_name(rel))
                .map(|(rel, file)| {
                    Ok(AlbumFilePlacement {
                        rel_in_album: rel.clone(),
                        file: seen_file(&dir.join(rel))?,
                        delivered_size: file.size,
                    })
                })
                .collect::<Result<Vec<_>, DeliveryError>>()?;
            Ok(AlbumPlacement {
                source_pk: *source_pk,
                delivered_path: rel_to_dest(ctx.dest, dir)?,
                files: audio,
            })
        })
        .collect()
}

/// Place the album `source` into each membership's source folder. On a failure, remove what
/// this call placed and return the error.
fn place_into_memberships(
    ctx: &BatchCtx<'_>,
    memberships: &[&ActiveMembership],
    source: &AlbumSource,
    folder_name: &str,
) -> Result<Vec<(crate::songs::SourcePk, AlbumPlacementResult)>, DeliveryError> {
    let mut placed = Vec::with_capacity(memberships.len());
    for membership in memberships {
        let parent = source_dir_for(ctx, membership);
        match place_album(ctx, source, &parent, folder_name) {
            Ok(placement) => placed.push((membership.source_pk, placement)),
            Err(err) => {
                undo_all(placed);
                return Err(err);
            }
        }
    }
    Ok(placed)
}

fn source_dir_for(ctx: &BatchCtx<'_>, membership: &ActiveMembership) -> PathBuf {
    source_dir(ctx, &membership.folder_name)
}

fn outcomes(
    candidate: &DeliveryCandidate,
    placed: Vec<(crate::songs::SourcePk, AlbumPlacementResult)>,
    fan_out: bool,
) -> Vec<DeliveryItemOutcome> {
    placed
        .into_iter()
        .map(|(source_pk, placement)| {
            let path = placement.path().to_path_buf();
            tracing::info!(song_id = candidate.song.source_id.as_str(), path = %path.display(), fan_out, "album delivered");
            let outcome = if placement.is_adopted() {
                DeliveryOutcome::Adopted { path }
            } else if fan_out {
                DeliveryOutcome::FannedOut { path }
            } else {
                DeliveryOutcome::Placed { path }
            };
            DeliveryItemOutcome {
                song_id: candidate.song.source_id.clone(),
                source_pk,
                outcome,
            }
        })
        .collect()
}

/// First delivery of a downloaded album folder to every active membership.
pub(super) fn deliver_album(
    ctx: &mut BatchCtx<'_>,
    candidate: &DeliveryCandidate,
) -> Result<Vec<DeliveryItemOutcome>, DeliveryError> {
    let song = &candidate.song;
    let song_id = song.source_id.as_str();
    let Some(local_path) = song.local_path.as_deref() else {
        return Ok(Vec::new());
    };
    let Some(staged) = ctx
        .deps
        .staging
        .resolve_recorded_folder(Path::new(local_path))?
    else {
        tracing::warn!(
            song_id,
            "album delivery: staged folder missing, song goes back to new"
        );
        ctx.deps.lifecycle.reset_missing_staging(&song.source_id)?;
        return Ok(failed_all(candidate, "staged album folder missing"));
    };
    let staged = staged_album(ctx, candidate, staged)?;
    if staged.missing {
        tracing::warn!(
            song_id,
            "album delivery: a staged album file is missing, song goes back to new"
        );
        ctx.deps.lifecycle.reset_missing_staging(&song.source_id)?;
        return Ok(failed_all(candidate, "staged album file missing"));
    }
    if let Some((file, reason)) = staged.refused.first() {
        tracing::warn!(song_id, path = %file.path().display(), reason, "album delivery refused, staging kept");
        return Ok(failed_all(candidate, reason));
    }
    let source = staged.source();
    if !source.has_audio() {
        return Ok(failed_all(
            candidate,
            "staged album folder holds no audio file",
        ));
    }
    let (artist, album) = album_artist_and_name(&song.artist, &song.title);
    let folder_name = album_folder_name(&artist, &album);
    let memberships: Vec<&ActiveMembership> = candidate.memberships.iter().collect();
    let placed = place_into_memberships(ctx, &memberships, &source, &folder_name)?;
    let placements = match album_placements(ctx, &placed, &source) {
        Ok(placements) => placements,
        Err(err) => {
            undo_all(placed);
            return Err(err);
        }
    };
    let commit = AlbumDeliveryCommit {
        song_id: song.source_id.clone(),
        mirror_path: placements[0].delivered_path.clone(),
        placements,
    };
    let committed = match ctx.deps.lifecycle.commit_album_delivery(&commit) {
        Ok(committed) => committed,
        Err(err) => {
            undo_all(placed);
            return Err(err.into());
        }
    };
    let copied: Vec<StagedFile> = staged.files.into_values().map(|file| file.file).collect();
    if let Err(err) = delete_staged(ctx, &committed.delivered_staging, &copied, staged.folder) {
        tracing::warn!(song_id, cause = %err, "could not delete the staged album files after the commit");
    }
    Ok(outcomes(candidate, placed, false))
}

/// Delete the copied `files` the commit recorded, then the folders of `folder` left empty. A
/// file no record of the album names stays, with its folder.
fn delete_staged(
    ctx: &BatchCtx<'_>,
    delivery: &DeliveredStaging,
    files: &[StagedFile],
    folder: StagedFolder,
) -> Result<(), StagingError> {
    for file in files {
        let outcome = ctx.deps.staging.delete(StagedDelete::Delivered {
            path: file.path(),
            delivery,
            store: ctx.deps.lifecycle.store(),
        })?;
        match outcome {
            DeleteOutcome::Deleted | DeleteOutcome::Absent => {
                if let Err(err) = ctx.deps.lifecycle.unbind_staged_file(file.path()) {
                    tracing::warn!(path = %file.path().display(), cause = %err, "could not forget the deleted staged file's binding");
                }
            }
            DeleteOutcome::Kept(because) => {
                tracing::warn!(path = %file.path().display(), ?because, "kept a staged album file after the commit");
            }
        }
    }
    folder.remove_empty()
}

/// One recorded file of a staged album.
struct StagedAlbumFile {
    size: u64,
    file: StagedFile,
}

/// The files of a staged album that its own `album_files` rows name, keyed by `rel_in_album`, so
/// two files never share one entry. Another album's file in the same staging folder is in none
/// of these fields.
struct StagedAlbum {
    folder: StagedFolder,
    /// What delivery copies, and after the commit deletes.
    files: BTreeMap<String, StagedAlbumFile>,
    /// Recorded album files with no place of their own in `files`, and why.
    refused: Vec<(StagedFile, &'static str)>,
    /// A recorded album file is gone, or has no recorded staging path.
    missing: bool,
}

impl StagedAlbum {
    fn source(&self) -> AlbumSource {
        AlbumSource::recorded(
            self.files
                .iter()
                .map(|(rel, file)| {
                    let source = AlbumSourceFile {
                        path: file.file.path().to_path_buf(),
                        size: file.size,
                    };
                    (rel.clone(), source)
                })
                .collect(),
        )
    }
}

/// Collect the recorded files of the album staged in `folder`.
///
/// slskd puts every finished file at `<downloads>/<last remote folder>/<file>`, so two albums
/// whose remote folders share their last name share one staging folder. Only the files this
/// album's `album_files` rows name, each resolved through the `StagingIndex`, belong to it.
///
/// A recorded file's `rel_in_album` is where slskd's move puts it when the name is free,
/// `StagingIndex::finished_location`, relative to the folder. That drops the `_<ticks>` suffix
/// slskd adds when another album's file already holds the name (`FileService.cs:558-569` at
/// 0.26.2). A file that sits in the folder at a place its remote path does not give, as in an
/// album whose every file stayed in `incomplete/`, keeps its place in the folder. A recorded file
/// outside the folder sits in `incomplete/` because slskd could not move it; a file already in the
/// folder at its place is not this transfer's, because slskd's `FileService.MoveFile` never
/// replaces a file (SoulSync keeps `Destination.Exists` at its default `rename`,
/// `Options.cs:1047-1048`). A recorded file whose place lies outside the folder, or that another
/// recorded file already holds, is refused.
fn staged_album(
    ctx: &BatchCtx<'_>,
    candidate: &DeliveryCandidate,
    folder: StagedFolder,
) -> Result<StagedAlbum, DeliveryError> {
    let records = ctx
        .deps
        .lifecycle
        .store()
        .get_album_files(&candidate.song.source_id)?;
    let mut album = StagedAlbum {
        folder,
        files: BTreeMap::new(),
        refused: Vec::new(),
        missing: false,
    };
    for record in &records {
        let Some(path) = record.local_path.as_deref().map(Path::new) else {
            album.missing = true;
            continue;
        };
        let Some(file) = ctx.deps.staging.resolve_recorded_file(path)? else {
            album.missing = true;
            continue;
        };
        let place = ctx
            .deps
            .staging
            .finished_location(&record.filename)
            .and_then(|location| {
                location
                    .strip_prefix(album.folder.path())
                    .ok()
                    .map(Path::to_path_buf)
            })
            .or_else(|| {
                file.path()
                    .strip_prefix(album.folder.path())
                    .ok()
                    .map(Path::to_path_buf)
            });
        let Some(rel) = place.map(|rel| nfc_path(&rel)).transpose()? else {
            album.refused.push((
                file,
                "an album file slskd could not move belongs outside the album folder",
            ));
            continue;
        };
        if album.files.contains_key(&rel) {
            album
                .refused
                .push((file, "two album files share one place in the album folder"));
            continue;
        }
        let size = fs::metadata(file.path())
            .map_err(|source| DeliveryError::Io {
                op: "stat",
                path: file.path().to_path_buf(),
                source,
            })?
            .len();
        album.files.insert(rel, StagedAlbumFile { size, file });
    }
    Ok(album)
}

/// Where a delivered album is now: the one folder its audio files share once each
/// `rel_in_album` is removed, under the dest root and neither the dest root nor a source folder.
fn album_location(
    ctx: &BatchCtx<'_>,
    delivered: &DeliveredMembership,
    source_keys: &[String],
) -> Result<PathBuf, MissingReason> {
    if delivered.album_files.is_empty() {
        return Err(MissingReason::NoFileId);
    }
    let mut common: Option<PathBuf> = None;
    for file in &delivered.album_files {
        let Some(live) = file.live_abs_path.as_deref() else {
            return Err(MissingReason::FileVanished);
        };
        let path = PathBuf::from(live);
        if !path.is_file() {
            return Err(MissingReason::FileVanished);
        }
        let depth = Path::new(&file.rel_in_album).components().count();
        let mut folder = path.clone();
        for _ in 0..depth {
            if !folder.pop() {
                return Err(MissingReason::AlbumSplit);
            }
        }
        if folder.join(&file.rel_in_album) != path {
            return Err(MissingReason::AlbumSplit);
        }
        match &common {
            Some(existing) if *existing != folder => return Err(MissingReason::AlbumSplit),
            Some(_) => {}
            None => common = Some(folder),
        }
    }
    let Some(folder) = common else {
        return Err(MissingReason::NoFileId);
    };
    if folder == ctx.dest.path() {
        return Err(MissingReason::AlbumAtDestRoot);
    }
    if !ctx.dest.contains(&folder) {
        return Err(MissingReason::AlbumOutsideDestRoot);
    }
    if folder.parent() == Some(ctx.dest.path()) {
        let key = folder.file_name().map(|name| {
            source_folder_key(&name.to_string_lossy())
                .as_str()
                .to_string()
        });
        if key.is_some_and(|key| source_keys.contains(&key)) {
            return Err(MissingReason::AlbumInSourceFolder);
        }
    }
    Ok(folder)
}

/// Copy an already delivered album folder into every pending active membership's source folder.
pub(super) fn fan_out_album(
    ctx: &mut BatchCtx<'_>,
    candidate: &DeliveryCandidate,
) -> Result<Vec<DeliveryItemOutcome>, DeliveryError> {
    let song = &candidate.song;
    let pending: Vec<&ActiveMembership> = candidate
        .memberships
        .iter()
        .filter(|membership| membership.status == MembershipStatus::Pending)
        .collect();
    if pending.is_empty() {
        return Ok(Vec::new());
    }
    if candidate.delivered.is_empty() {
        tracing::info!(
            song_id = song.source_id.as_str(),
            "album fan-out: no delivered membership yet, leaving memberships pending"
        );
        return Ok(Vec::new());
    }
    let source_keys = ctx.deps.sources.source_folder_keys()?;
    let mut first_reason = None;
    let mut found = None;
    for delivered in &candidate.delivered {
        match album_location(ctx, delivered, &source_keys) {
            Ok(folder) => {
                found = Some(folder);
                break;
            }
            Err(reason) => {
                first_reason.get_or_insert(reason);
            }
        }
    }
    let Some(album_dir) = found else {
        let reason = first_reason.unwrap_or(MissingReason::NoFileId);
        return mark_missing(ctx, candidate, &pending, reason);
    };
    let (artist, album) = album_artist_and_name(&song.artist, &song.title);
    let folder_name = album_folder_name(&artist, &album);
    let source = AlbumSource::delivered_folder(ctx.dest, &album_dir)?;
    let placed = place_into_memberships(ctx, &pending, &source, &folder_name)?;
    let placements = match album_placements(ctx, &placed, &source) {
        Ok(placements) => placements,
        Err(err) => {
            undo_all(placed);
            return Err(err);
        }
    };
    if let Err(err) = ctx
        .deps
        .lifecycle
        .commit_album_fanout(&song.source_id, &placements)
    {
        undo_all(placed);
        return Err(err.into());
    }
    Ok(outcomes(candidate, placed, true))
}
