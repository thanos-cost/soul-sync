//! The cleanup of abandoned staged files, run once per pipeline run after the finished transfers
//! are removed from slskd.
//!
//! Each candidate is a staged binding that no song or album holds and that was released at
//! least [`ABANDONED_STAGED_FILE_AGE`] ago. The staging delete rule's `Abandoned` reason checks
//! every condition again at the file before it deletes, so the list is only the order of work.

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use chrono::TimeDelta;

use crate::pacing::{ABANDONED_DELETES_PER_RUN, ABANDONED_STAGED_FILE_AGE};
use crate::songs::{SongId, StagedBindingRecord};
use crate::staging::{DeleteOutcome, KeptBecause, StagedDelete, StagingRoot};

use super::TransfersDeps;

/// What one cleanup did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct AbandonedCleanup {
    pub(crate) deleted: usize,
    /// Files the per-run cap left for the next run that the staging delete rule would delete.
    pub(crate) held_back: usize,
}

/// Delete up to [`ABANDONED_DELETES_PER_RUN`] abandoned staged files and forget their bindings.
/// A binding whose file is already gone is forgotten too, so a run that stopped between a
/// delete and the binding update converges here. So is a binding whose path holds a file written
/// after the binding: another transfer's download, which stays and can be bound to its own
/// transfer. The first call of a launch also logs how many staged files no binding names.
pub(crate) fn clean_abandoned(
    deps: &TransfersDeps,
    unbound_counted: &AtomicBool,
) -> AbandonedCleanup {
    let now = deps.clock.now_utc();
    let store = deps.lifecycle.store();
    let age = TimeDelta::from_std(ABANDONED_STAGED_FILE_AGE).unwrap_or(TimeDelta::MAX);
    let mut cleanup = AbandonedCleanup::default();
    let candidates = match now
        .checked_sub_signed(age)
        .map(|released_before| store.released_staged_bindings(released_before))
    {
        Some(Ok(candidates)) => candidates,
        Some(Err(err)) => {
            tracing::error!(cause = %err, "abandoned staged files not read, none deleted");
            Vec::new()
        }
        None => Vec::new(),
    };
    let mut remaining = candidates.iter();
    for binding in remaining.by_ref() {
        let path = Path::new(&binding.local_path);
        match deps
            .staging
            .delete(StagedDelete::Abandoned { path, now, store })
        {
            Ok(DeleteOutcome::Deleted) => {
                cleanup.deleted += 1;
                tracing::info!(
                    song_id = song_text(binding),
                    path = %binding.local_path,
                    "abandoned staged file deleted"
                );
                forget(deps, binding);
                remove_empty_parent(deps, path);
            }
            Ok(DeleteOutcome::Absent) => {
                tracing::info!(
                    song_id = song_text(binding),
                    path = %binding.local_path,
                    "abandoned staged file already gone, binding forgotten"
                );
                forget(deps, binding);
            }
            Ok(DeleteOutcome::Kept(KeptBecause::WrittenAfterBinding)) => {
                tracing::info!(
                    path = %binding.local_path,
                    "staged file written after its binding kept, stale binding forgotten"
                );
                forget(deps, binding);
            }
            Ok(DeleteOutcome::Kept(because)) => tracing::debug!(
                path = %binding.local_path,
                ?because,
                "kept a released staged file"
            ),
            Err(err) => tracing::warn!(
                path = %binding.local_path,
                cause = %err,
                "kept a released staged file the staging delete rule could not check"
            ),
        }
        if cleanup.deleted == ABANDONED_DELETES_PER_RUN {
            break;
        }
    }
    cleanup.held_back = remaining
        .filter(|binding| {
            let path = Path::new(&binding.local_path);
            matches!(deps.staging.is_abandoned(path, now, store), Ok(true))
        })
        .count();
    if cleanup.held_back > 0 {
        tracing::info!(
            held_back = cleanup.held_back,
            cap = ABANDONED_DELETES_PER_RUN,
            "abandoned staged files held back for the next run"
        );
    }
    if !unbound_counted.swap(true, Ordering::SeqCst) {
        log_unbound_count(deps);
    }
    cleanup
}

fn song_text(binding: &StagedBindingRecord) -> &str {
    binding
        .release
        .as_ref()
        .and_then(|release| release.by.as_ref())
        .map_or("unknown", SongId::as_str)
}

fn forget(deps: &TransfersDeps, binding: &StagedBindingRecord) {
    if let Err(err) = deps
        .lifecycle
        .unbind_staged_file(Path::new(&binding.local_path))
    {
        tracing::warn!(
            path = %binding.local_path,
            cause = %err,
            "binding of an abandoned staged file not forgotten, the next run retries"
        );
    }
}

/// Remove the deleted file's folder when it is now empty. A file directly in a staging folder
/// leaves no folder to remove.
fn remove_empty_parent(deps: &TransfersDeps, path: &Path) {
    let Some(parent) = path.parent() else {
        return;
    };
    if let Ok(Some(folder)) = deps.staging.resolve_recorded_folder(parent) {
        if let Err(err) = folder.remove_empty() {
            tracing::debug!(cause = %err, "empty staging folder not removed");
        }
    }
}

/// One `engine.log` line with the number of files in both staging folders that no binding
/// names, which the engine keeps for good, and the two folders. No file name is logged.
fn log_unbound_count(deps: &TransfersDeps) {
    let bound: HashSet<PathBuf> = match deps.lifecycle.store().staged_bindings() {
        Ok(bindings) => bindings
            .into_iter()
            .map(|binding| PathBuf::from(binding.local_path))
            .collect(),
        Err(err) => {
            tracing::warn!(cause = %err, "staged files no binding names not counted");
            return;
        }
    };
    let downloads = deps.staging.downloads();
    let incomplete = deps.staging.incomplete();
    let count =
        count_unbound(downloads, &bound) + incomplete.map_or(0, |root| count_unbound(root, &bound));
    tracing::info!(
        count,
        downloads = %downloads.path().display(),
        incomplete = %incomplete.map_or_else(String::new, |root| root.path().display().to_string()),
        "staged files no binding names, kept for the owner to clear by hand"
    );
}

fn count_unbound(root: &StagingRoot, bound: &HashSet<PathBuf>) -> usize {
    let mut count = 0;
    let mut folders = vec![root.path().to_path_buf()];
    while let Some(folder) = folders.pop() {
        for entry in fs::read_dir(&folder).into_iter().flatten().flatten() {
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            let path = entry.path();
            if kind.is_dir() {
                folders.push(path);
            } else if !bound.contains(&path) {
                count += 1;
            }
        }
    }
    count
}
