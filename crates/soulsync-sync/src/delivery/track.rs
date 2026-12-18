//! Track delivery, MP3-to-FLAC upgrades, and track fan-out (`automator/delivery.py:602-830`,
//! with the ADR-0005 file-ID rules).

use std::path::{Path, PathBuf};

use soulsync_core::library_db::LibraryDb;

use crate::songs::{
    ActiveMembership, DeliveryCandidate, LibraryFileId, MembershipStatus, SongStatus,
    TrackDeliveryCommit, TrackDeliveryKind, TrackPlacement,
};
use crate::staging::{DeleteOutcome, StagedDelete};

use super::naming::{
    build_track_filename, is_legacy_top_folder, quality_rank, source_folder_segment,
};
use super::place::{place_track, rel_to_dest, top_level_folder, TrackPlacementResult};
use super::safety::{delete_replaced_file, OldDeliveredFile, PlacedFile};
use super::{
    failed_all, BatchCtx, DeliveryError, DeliveryItemOutcome, DeliveryOutcome, MissingReason,
    ReplacedFileOutcome,
};

/// Where one membership's file goes, and for an upgrade beside the MP3, the MP3 it replaces.
struct TrackTarget {
    source_pk: crate::songs::SourcePk,
    dir: PathBuf,
    old: Option<OldDeliveredFile>,
}

fn outcome(
    candidate: &DeliveryCandidate,
    source_pk: crate::songs::SourcePk,
    outcome: DeliveryOutcome,
) -> DeliveryItemOutcome {
    DeliveryItemOutcome {
        song_id: candidate.song.source_id.clone(),
        source_pk,
        outcome,
    }
}

pub(super) fn source_dir(ctx: &BatchCtx<'_>, folder_name: &str) -> PathBuf {
    ctx.dest.path().join(source_folder_segment(folder_name))
}

/// The MP3 an upgrade replaces in place: the membership's delivered file, followed through its
/// file ID, when it is an MP3 on disk under the dest root and outside `Unsorted` and `YYYY-MM`.
fn replaceable_mp3(
    ctx: &BatchCtx<'_>,
    candidate: &DeliveryCandidate,
    membership: &ActiveMembership,
) -> Option<OldDeliveredFile> {
    let delivered = candidate
        .delivered
        .iter()
        .find(|delivered| delivered.source_pk == membership.source_pk)?;
    let file = delivered.track_file.as_ref()?;
    let path = PathBuf::from(file.live_abs_path.as_deref()?);
    let is_mp3 = path
        .extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("mp3"));
    let in_legacy = top_level_folder(ctx.dest, &path).is_some_and(|top| is_legacy_top_folder(&top));
    if !ctx.dest.contains(&path) || !path.is_file() || !is_mp3 || in_legacy {
        return None;
    }
    Some(OldDeliveredFile {
        file_id: file.file_id,
        path,
    })
}

/// The file ID whose custom tags the upgrade commit copies onto the FLAC: the first delivered
/// membership's file in an active source, else any delivered membership's file.
fn primary_replaced_file(candidate: &DeliveryCandidate) -> Option<LibraryFileId> {
    let with_file = |active: bool| {
        candidate
            .delivered
            .iter()
            .filter(|delivered| !active || delivered.source_active)
            .find_map(|delivered| delivered.track_file.as_ref().map(|file| file.file_id))
    };
    with_file(true).or_else(|| with_file(false))
}

fn undo_all(placed: Vec<(TrackTarget, TrackPlacementResult)>) {
    for (_, placement) in placed {
        placement.undo();
    }
}

fn track_placements(
    ctx: &BatchCtx<'_>,
    placed: &[(TrackTarget, TrackPlacementResult)],
) -> Result<Vec<TrackPlacement>, DeliveryError> {
    placed
        .iter()
        .map(|(target, placement)| {
            let file = placement.file().seen_file()?;
            Ok(TrackPlacement {
                source_pk: target.source_pk,
                delivered_path: rel_to_dest(ctx.dest, placement.path())?,
                delivered_size: placement.delivered_size(&file),
                file,
            })
        })
        .collect()
}

/// First delivery (`downloaded`) or upgrade delivery (`upgraded`) of one track to every active
/// membership.
pub(super) fn deliver_track(
    ctx: &mut BatchCtx<'_>,
    candidate: &DeliveryCandidate,
) -> Result<Vec<DeliveryItemOutcome>, DeliveryError> {
    let song = &candidate.song;
    let song_id = song.source_id.as_str();
    let upgrade = song.status == SongStatus::Upgraded;
    let Some(local_path) = song.local_path.as_deref() else {
        return Ok(Vec::new());
    };
    let Some(staged) = ctx
        .deps
        .staging
        .resolve_recorded_file(Path::new(local_path))?
    else {
        if upgrade && song.date_delivered.is_some() {
            tracing::warn!(
                song_id,
                "upgrade delivery: staged FLAC missing, keeping the delivered MP3"
            );
            ctx.deps
                .lifecycle
                .restore_upgrade_missing_staging(&song.source_id)?;
        } else {
            tracing::warn!(
                song_id,
                "delivery: staged file missing, song goes back to new"
            );
            ctx.deps.lifecycle.reset_missing_staging(&song.source_id)?;
        }
        return Ok(failed_all(candidate, "staged file missing"));
    };
    let original_name = staged
        .path()
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    let selected = song
        .selected_filename
        .as_ref()
        .map(|remote| remote.as_str().to_string())
        .unwrap_or_default();
    let name = build_track_filename(&original_name, &song.artist, &selected);

    let targets: Vec<TrackTarget> = candidate
        .memberships
        .iter()
        .map(|membership| {
            let old = if upgrade {
                replaceable_mp3(ctx, candidate, membership)
            } else {
                None
            };
            let dir = match &old {
                Some(old) => old
                    .path
                    .parent()
                    .map(Path::to_path_buf)
                    .unwrap_or_else(|| source_dir(ctx, &membership.folder_name)),
                None => source_dir(ctx, &membership.folder_name),
            };
            TrackTarget {
                source_pk: membership.source_pk,
                dir,
                old,
            }
        })
        .collect();

    let mut placed: Vec<(TrackTarget, TrackPlacementResult)> = Vec::with_capacity(targets.len());
    for target in targets {
        match place_track(ctx, staged.path(), &target.dir, &name) {
            Ok(placement) => placed.push((target, placement)),
            Err(err) => {
                undo_all(placed);
                return Err(err);
            }
        }
    }
    let placements = match track_placements(ctx, &placed) {
        Ok(placements) => placements,
        Err(err) => {
            undo_all(placed);
            return Err(err);
        }
    };
    let primary = if upgrade {
        primary_replaced_file(candidate)
    } else {
        None
    };
    let commit = TrackDeliveryCommit {
        song_id: song.source_id.clone(),
        kind: if upgrade {
            TrackDeliveryKind::Upgrade {
                replaced_file_id: primary,
            }
        } else {
            TrackDeliveryKind::First
        },
        mirror_path: placements[0].delivered_path.clone(),
        placements,
    };
    let committed = match ctx.deps.lifecycle.commit_track_delivery(&commit) {
        Ok(committed) => committed,
        Err(err) => {
            undo_all(placed);
            return Err(err.into());
        }
    };
    let released = ctx.deps.staging.delete(StagedDelete::Delivered {
        path: staged.path(),
        delivery: &committed.delivered_staging,
        store: ctx.deps.lifecycle.store(),
    });
    match released {
        Ok(DeleteOutcome::Deleted | DeleteOutcome::Absent) => {
            if let Err(err) = ctx.deps.lifecycle.unbind_staged_file(staged.path()) {
                tracing::warn!(song_id, cause = %err, "could not forget the deleted staged file's binding");
            }
        }
        Ok(DeleteOutcome::Kept(because)) => {
            tracing::warn!(song_id, ?because, "kept the staged file after the commit");
        }
        Err(err) => {
            tracing::warn!(song_id, cause = %err, "could not delete the staged file after the commit");
        }
    }

    let mut outcomes = Vec::with_capacity(placed.len());
    for (target, placement) in placed {
        let path = placement.path().to_path_buf();
        tracing::info!(song_id, path = %path.display(), upgrade, "track delivered");
        let result = if !upgrade {
            if placement.is_adopted() {
                DeliveryOutcome::Adopted { path }
            } else {
                DeliveryOutcome::Placed { path }
            }
        } else if let Some(old) = target.old {
            let new_file_id = committed
                .placements
                .iter()
                .find(|done| done.source_pk == target.source_pk)
                .map(|done| done.file_id);
            let replaced = replace_old_file(ctx, placement.into_file(), new_file_id, old, primary);
            DeliveryOutcome::Upgraded { path, replaced }
        } else {
            DeliveryOutcome::UpgradedBesideOld { path }
        };
        outcomes.push(outcome(candidate, target.source_pk, result));
    }
    Ok(outcomes)
}

/// After an upgrade commit: copy the old file's custom tags when the commit did not (it copies
/// only the primary replaced file's), then delete the old MP3 when no record points at it.
fn replace_old_file(
    ctx: &BatchCtx<'_>,
    flac: PlacedFile,
    new_file_id: Option<LibraryFileId>,
    old: OldDeliveredFile,
    primary: Option<LibraryFileId>,
) -> ReplacedFileOutcome {
    let Some(new_file_id) = new_file_id else {
        tracing::warn!(path = %old.path.display(), "upgrade kept the old file: no committed file ID for the FLAC");
        return ReplacedFileOutcome::KeptAfterError;
    };
    if Some(old.file_id) != primary {
        let copied = ctx.deps.db.transaction(|tx| {
            LibraryDb::copy_file_tags_in_tx(tx, old.file_id.get(), new_file_id.get())
        });
        if let Err(err) = copied {
            tracing::warn!(path = %old.path.display(), cause = %err, "upgrade kept the old file: custom tag copy failed");
            return ReplacedFileOutcome::KeptAfterError;
        }
    }
    let upgrade = flac.into_committed_upgrade(new_file_id, old);
    let old_path = upgrade.old().path.clone();
    match delete_replaced_file(ctx.dest, &ctx.deps.db, ctx.store(), upgrade) {
        Ok(result) => {
            tracing::info!(path = %old_path.display(), result = ?result, "upgrade replaced file handled");
            result
        }
        Err(err) => {
            tracing::warn!(path = %old_path.display(), cause = %err, "upgrade kept the old file");
            ReplacedFileOutcome::KeptAfterError
        }
    }
}

/// Copy an already delivered track into every pending active membership's source folder,
/// following the delivered file's file ID to where it is now.
pub(super) fn fan_out_track(
    ctx: &mut BatchCtx<'_>,
    candidate: &DeliveryCandidate,
) -> Result<Vec<DeliveryItemOutcome>, DeliveryError> {
    let song_id = &candidate.song.source_id;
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
            song_id = song_id.as_str(),
            "fan-out: no delivered membership yet, leaving memberships pending"
        );
        return Ok(Vec::new());
    }
    let files: Vec<_> = candidate
        .delivered
        .iter()
        .filter_map(|delivered| delivered.track_file.as_ref())
        .collect();
    let mut on_disk: Vec<PathBuf> = Vec::new();
    let mut live_without_file = false;
    for file in &files {
        if let Some(live) = file.live_abs_path.as_deref() {
            let path = PathBuf::from(live);
            if path.is_file() {
                on_disk.push(path);
            } else {
                live_without_file = true;
            }
        }
    }
    if on_disk.is_empty() {
        if live_without_file {
            tracing::info!(song_id = song_id.as_str(), "fan-out: the delivered file is not at its recorded place yet, waiting for a rescan");
            ctx.needs_rescan = true;
            return Ok(Vec::new());
        }
        let reason = if files.is_empty() {
            MissingReason::NoFileId
        } else {
            MissingReason::FileVanished
        };
        return mark_missing(ctx, candidate, &pending, reason);
    }
    on_disk.sort_by_key(|path| quality_rank(&path.to_string_lossy()));
    let source = on_disk.remove(0);
    let name = source
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();

    let mut placed = Vec::with_capacity(pending.len());
    for membership in &pending {
        let target = TrackTarget {
            source_pk: membership.source_pk,
            dir: source_dir(ctx, &membership.folder_name),
            old: None,
        };
        match place_track(ctx, &source, &target.dir, &name) {
            Ok(placement) => placed.push((target, placement)),
            Err(err) => {
                undo_all(placed);
                return Err(err);
            }
        }
    }
    let placements = match track_placements(ctx, &placed) {
        Ok(placements) => placements,
        Err(err) => {
            undo_all(placed);
            return Err(err);
        }
    };
    if let Err(err) = ctx.deps.lifecycle.commit_track_fanout(song_id, &placements) {
        undo_all(placed);
        return Err(err.into());
    }
    Ok(placed
        .into_iter()
        .map(|(target, placement)| {
            let path = placement.path().to_path_buf();
            tracing::info!(song_id = song_id.as_str(), path = %path.display(), "track fanned out");
            let result = if placement.is_adopted() {
                DeliveryOutcome::Adopted { path }
            } else {
                DeliveryOutcome::FannedOut { path }
            };
            outcome(candidate, target.source_pk, result)
        })
        .collect())
}

pub(super) fn mark_missing(
    ctx: &BatchCtx<'_>,
    candidate: &DeliveryCandidate,
    pending: &[&ActiveMembership],
    reason: MissingReason,
) -> Result<Vec<DeliveryItemOutcome>, DeliveryError> {
    let song_id = &candidate.song.source_id;
    let mut outcomes = Vec::with_capacity(pending.len());
    for membership in pending {
        ctx.deps
            .lifecycle
            .mark_membership_missing(song_id, membership.source_pk)?;
        tracing::warn!(
            song_id = song_id.as_str(),
            source_pk = membership.source_pk.get(),
            reason = ?reason,
            "fan-out: membership marked missing"
        );
        outcomes.push(outcome(
            candidate,
            membership.source_pk,
            DeliveryOutcome::Missing { reason },
        ));
    }
    Ok(outcomes)
}
