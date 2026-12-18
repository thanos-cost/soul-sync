//! Source folders that follow top-level dest folder renames (ADR-0005 "Source folder renames").

use std::path::Path;

use soulsync_core::events::LibraryChange;

use crate::sources::Sources;

use super::dest::DestRoot;
use super::naming::source_folder_segment;
use super::{
    DeliveryDeps, DeliveryError, DestFolderRenameCheck, DestFolderRenameRequest,
    FolderRenameApplied, ReconcileOutcome,
};

/// The library root key of the dest root in `FolderRename::root_key`.
const DEST_ROOT_KEY: &str = "dest";

/// The top-level dest folder that directly holds a delivered file (`rel_in_album` empty) or a
/// delivered album folder, or `None` when the file sits deeper, at the dest root, or outside it.
fn holding_folder(dest: &DestRoot, path: &Path, rel_in_album: &str) -> Option<String> {
    let depth = if rel_in_album.is_empty() {
        1
    } else {
        Path::new(rel_in_album).components().count() + 1
    };
    let mut holder = path;
    for _ in 0..depth {
        holder = holder.parent()?;
    }
    if holder.parent() != Some(dest.path()) {
        return None;
    }
    holder.file_name()?.to_str().map(str::to_string)
}

fn is_top_level(rel_path: &str) -> bool {
    !rel_path.is_empty() && !rel_path.contains('/')
}

pub(super) fn handle_library_change(
    sources: &Sources,
    change: &LibraryChange,
) -> Result<FolderRenameApplied, DeliveryError> {
    let mut applied = FolderRenameApplied::default();
    let mut first_error = None;
    for rename in &change.folder_renames {
        if rename.root_key != DEST_ROOT_KEY
            || !is_top_level(&rename.old_rel_path)
            || !is_top_level(&rename.new_rel_path)
        {
            continue;
        }
        match sources.update_source_folder_name(&rename.old_rel_path, &rename.new_rel_path) {
            Ok(Some(source_pk)) => {
                tracing::info!(
                    source_pk = source_pk.get(),
                    old = %rename.old_rel_path,
                    new = %rename.new_rel_path,
                    "source folder follows a dest folder rename"
                );
                applied.updated_sources.push(source_pk);
            }
            Ok(None) => {}
            Err(err) => {
                tracing::error!(
                    old = %rename.old_rel_path,
                    new = %rename.new_rel_path,
                    cause = %err,
                    "source folder update after a dest folder rename failed"
                );
                first_error.get_or_insert(err);
            }
        }
    }
    match first_error {
        Some(err) => Err(err.into()),
        None => Ok(applied),
    }
}

pub(super) fn reconcile_source_folders(
    deps: &DeliveryDeps,
    dest: &DestRoot,
) -> Result<ReconcileOutcome, DeliveryError> {
    let sources = deps.sources.source_folders()?;
    let delivered = deps
        .lifecycle
        .store()
        .get_delivered_memberships_by_source()?;
    let mut outcome = ReconcileOutcome::default();
    for source in sources.iter().filter(|source| !source.soft_deleted) {
        let recorded = dest.path().join(source_folder_segment(&source.folder_name));
        if recorded.is_dir() {
            continue;
        }
        let holders: Vec<Option<String>> = delivered
            .get(&source.id)
            .into_iter()
            .flatten()
            .flat_map(|membership| {
                let tracks = membership
                    .track_file
                    .iter()
                    .filter_map(|file| file.live_abs_path.as_deref())
                    .map(|live| holding_folder(dest, Path::new(live), ""));
                let albums = membership.album_files.iter().filter_map(|file| {
                    file.live_abs_path
                        .as_deref()
                        .map(|live| holding_folder(dest, Path::new(live), &file.rel_in_album))
                });
                tracks.chain(albums).collect::<Vec<_>>()
            })
            .collect();
        let mut names = holders.into_iter();
        let shared = match names.next() {
            Some(Some(first)) if names.all(|name| name.as_deref() == Some(first.as_str())) => {
                Some(first)
            }
            _ => None,
        };
        let Some(new_name) = shared.filter(|name| dest.path().join(name).is_dir()) else {
            outcome.unresolved.push(source.id);
            continue;
        };
        let request = DestFolderRenameRequest {
            old_name: source.folder_name.clone(),
            new_name: new_name.clone(),
        };
        if deps.sources.validate_dest_folder_rename(&request)? != DestFolderRenameCheck::Allowed {
            outcome.unresolved.push(source.id);
            continue;
        }
        match deps
            .sources
            .update_source_folder_name(&source.folder_name, &new_name)?
        {
            Some(source_pk) => {
                tracing::info!(
                    source_pk = source_pk.get(),
                    new = %new_name,
                    "startup reconcile: source adopted its renamed folder"
                );
                outcome.adopted.push((source_pk, new_name));
            }
            None => outcome.unresolved.push(source.id),
        }
    }
    Ok(outcome)
}
