//! `Delivery`: place downloaded tracks and albums into the dest root under the file-ID rules of
//! ADR-0005, fan them out, apply upgrades, and follow source folder renames.
//!
//! # Architecture and design choice
//!
//! Two shapes were compared.
//!
//! 1. Per-case functions (`deliver_track`, `deliver_album`, `fan_out_track`, `apply_upgrade`)
//!    called by `Pipeline` and `Scheduler`, each taking a dest path. Every caller would repeat the
//!    sentinel check, the order of tracks, upgrades, albums, and fan-out, and the rescan request,
//!    and a caller could pass a raw path that skipped the check.
//! 2. One [`DeliveryService::deliver_ready`] batch that verifies the dest sentinel once, delivers
//!    every ready track, upgrade, album, and fan-out, commits each through `SongLifecycle`, and
//!    requests one rescan. File operations inside take a `DestRoot` that only a matching sentinel
//!    produces, and deleting a replaced MP3 takes a `CommittedUpgrade` proof.
//!
//! This module uses shape 2.
//!
//! # Rules every implementation keeps
//!
//! - Check the sentinel before touching any file. On mismatch: no write, set
//!   `EngineStatusStore::set_dest_unavailable`, return [`DeliveryError::DestUnavailable`], keep
//!   staging files. Never create or rewrite `.soulsync-dest`.
//! - Copy, `full_fsync`, size check, and `rename_exclusive` happen with no `AppDb` lock held. The
//!   commit (`register_file_in_tx`, custom tag copy on upgrades, delivery records) is one short
//!   `SongLifecycle` transaction (`CODING_STANDARDS.md` rule 3). Run file copies on
//!   `tokio::task::spawn_blocking` so engine runtime threads stay free.
//! - Delete staging files and replaced MP3s only after the commit. Staging files go through
//!   [`crate::staging::StagedFile`]; replaced MP3s through the private `delete_replaced_file`.
//! - After the commit: request a dest rescan, then emit `sync:changed`. Errors from either are
//!   logged, never returned, and never undo the commit.

mod album;
mod dest;
mod error;
mod faults;
mod folders;
mod naming;
mod place;
mod rescan;
mod safety;
mod track;
mod types;

use std::collections::{BTreeSet, HashSet};
use std::sync::{Arc, Mutex, PoisonError};

use soulsync_core::app_db::AppDb;
use soulsync_core::events::LibraryChange;
use soulsync_core::settings::SettingsStore;

pub use error::DeliveryError;
pub use faults::{DeliveryFaults, PlacementStep};
pub use rescan::{FakeRescanTrigger, LibraryRescanTrigger, RescanError, RescanFuture};
pub use types::{
    DeliveryBatchOutcome, DeliveryItemOutcome, DeliveryOutcome, DestFolderRenameCheck,
    DestFolderRenameRefusal, DestFolderRenameRequest, FolderRenameApplied, MissingReason,
    ReconcileOutcome, ReplacedFileOutcome,
};

use crate::cancel::CancelToken;
use crate::clock::Clock;
use crate::events::{SyncChange, SyncDomain, SyncEventObserver};
use crate::songs::{
    DeliveryCandidate, SearchMode, SongId, SongLifecycle, SongStatus, SongStore, SourceHold,
};
use crate::sources::Sources;
use crate::staging::StagingIndex;
use crate::status::EngineStatusStore;

use dest::DestRoot;

/// Everything [`DeliveryService`] depends on.
#[derive(Clone)]
pub struct DeliveryDeps {
    pub db: Arc<AppDb>,
    pub lifecycle: SongLifecycle,
    pub sources: Sources,
    /// Read for the dest root and its recorded sentinel UUID at the start of every batch.
    pub settings: SettingsStore,
    pub status: Arc<EngineStatusStore>,
    /// slskd's `downloads` folder and its `incomplete` folder, where a finished file stays when
    /// slskd could not move it. The same index `TransfersService` records staging paths with.
    pub staging: StagingIndex,
    pub rescan: Arc<dyn LibraryRescanTrigger>,
    pub events: Arc<dyn SyncEventObserver>,
    pub clock: Arc<dyn Clock>,
}

/// Deep module owning delivery, fan-out, upgrades, and source folder rename tracking.
#[derive(Clone)]
pub struct DeliveryService {
    deps: Arc<DeliveryDeps>,
    faults: DeliveryFaults,
    kept_without_source: Arc<KeptWithoutSource>,
}

/// Songs whose finished download delivery keeps while every source of the song is deleted, so
/// `engine.log` says so once per song and not once per batch.
#[derive(Default)]
struct KeptWithoutSource(Mutex<HashSet<SongId>>);

impl KeptWithoutSource {
    /// `true` the first time `song` is kept since a source last held it.
    fn first_time(&self, song: &SongId) -> bool {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(song.clone())
    }

    fn held_again(&self, song: &SongId) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(song);
    }
}

/// What the blocking part of a batch did, before the rescan request and the event.
struct BatchWork {
    items: Vec<DeliveryItemOutcome>,
    /// A live file ID's path held no file (a move no scan has seen yet).
    needs_rescan: bool,
}

/// Shared state of one batch's blocking work.
pub(super) struct BatchCtx<'a> {
    pub(super) deps: &'a DeliveryDeps,
    pub(super) dest: &'a DestRoot,
    pub(super) faults: &'a DeliveryFaults,
    pub(super) needs_rescan: bool,
    kept_without_source: &'a KeptWithoutSource,
}

impl BatchCtx<'_> {
    pub(super) fn store(&self) -> &SongStore {
        self.deps.lifecycle.store()
    }
}

impl DeliveryService {
    pub fn new(deps: DeliveryDeps) -> Self {
        Self {
            deps: Arc::new(deps),
            faults: DeliveryFaults::new(),
            kept_without_source: Arc::default(),
        }
    }

    /// Inject placement failures and hooks for tests. Production code never calls this.
    pub fn with_faults(mut self, faults: DeliveryFaults) -> Self {
        self.faults = faults;
        self
    }

    /// Verify the dest sentinel, then deliver every ready track (`downloaded`), upgrade
    /// (`upgraded`), and album, and fan out delivered songs to their pending memberships. Stops
    /// between items when `cancel` fires.
    pub async fn deliver_ready(
        &self,
        cancel: &CancelToken,
    ) -> Result<DeliveryBatchOutcome, DeliveryError> {
        let this = self.clone();
        let token = cancel.clone();
        let work = run_blocking(move || this.run_batch(&token)).await?;
        let changed_files = work.items.iter().any(|item| {
            matches!(
                item.outcome,
                DeliveryOutcome::Placed { .. }
                    | DeliveryOutcome::Adopted { .. }
                    | DeliveryOutcome::FannedOut { .. }
                    | DeliveryOutcome::Upgraded { .. }
                    | DeliveryOutcome::UpgradedBesideOld { .. }
            )
        });
        let rescan_requested = changed_files || work.needs_rescan;
        if rescan_requested {
            if let Err(err) = self.deps.rescan.request_dest_rescan().await {
                tracing::warn!(cause = %err, "dest rescan request after delivery failed");
            }
        }
        if !work.items.is_empty() {
            let sources: BTreeSet<_> = work.items.iter().map(|item| item.source_pk).collect();
            let change = SyncChange::new([
                SyncDomain::Songs,
                SyncDomain::Sources,
                SyncDomain::Downloads,
            ])
            .with_sources(sources);
            if let Err(err) = self.deps.events.sync_changed(change).await {
                tracing::warn!(cause = %err, "sync event after delivery not delivered");
            }
        }
        Ok(DeliveryBatchOutcome {
            items: work.items,
            rescan_requested,
        })
    }

    /// Remove leftover `.soulsync.tmp.*` files strictly inside a verified dest root. One inside
    /// a staging folder goes through the staging delete rule. Returns how many were deleted.
    pub async fn sweep_temp_files(&self) -> Result<usize, DeliveryError> {
        let this = self.clone();
        run_blocking(move || {
            let dest = this.verify_dest()?;
            Ok(place::sweep_temp_entries(&dest, &this.deps.staging))
        })
        .await
    }

    /// Follow `change.folder_renames` for top-level dest folders and update the matching
    /// sources' folder names. The shell calls this only while the built-in engine is on. Never
    /// panics; a failed update is logged and returned after every rename was tried.
    pub fn handle_library_change(
        &self,
        change: &LibraryChange,
    ) -> Result<FolderRenameApplied, DeliveryError> {
        folders::handle_library_change(&self.deps.sources, change)
    }

    /// Repair source folders renamed while the app was closed: a source whose recorded folder is
    /// gone adopts the one top-level dest folder its delivered files now share, when that folder
    /// passes the rename checks. Never adopts a subfolder or a folder outside the dest root.
    pub fn reconcile_source_folders(&self) -> Result<ReconcileOutcome, DeliveryError> {
        let dest = self.verify_dest()?;
        folders::reconcile_source_folders(&self.deps, &dest)
    }

    /// Check the dest sentinel and record the result in `EngineStatus`: `DestUnavailable` with
    /// the cause on a mismatch, which is also logged, and no such entry on a match. A check that
    /// an older or newer check overtakes records nothing (`EngineStatusStore::record_dest_check`).
    fn verify_dest(&self) -> Result<DestRoot, DeliveryError> {
        let roots = self.deps.settings.library_roots()?;
        let verified = self
            .deps
            .status
            .record_dest_check(|| DestRoot::verify(&roots), dest_detail)?;
        if let Err(err) = &verified {
            tracing::error!(cause = %dest_detail(err), "dest root unavailable, delivery refused");
        }
        verified
    }

    fn run_batch(&self, cancel: &CancelToken) -> Result<BatchWork, DeliveryError> {
        let dest = self.verify_dest()?;
        place::sweep_temp_entries(&dest, &self.deps.staging);
        let mut ctx = BatchCtx {
            deps: &self.deps,
            dest: &dest,
            faults: &self.faults,
            needs_rescan: false,
            kept_without_source: &self.kept_without_source,
        };
        let store = self.deps.lifecycle.store();
        let mut items = Vec::new();
        let tracks = store.get_songs_for_delivery()?;
        let albums = store.get_albums_for_delivery()?;
        for candidate in tracks.iter().chain(albums.iter()) {
            if cancel.is_cancelled() {
                tracing::info!(delivered = items.len(), "delivery batch stopped by cancel");
                break;
            }
            items.extend(deliver_candidate(&mut ctx, candidate));
        }
        Ok(BatchWork {
            items,
            needs_rescan: ctx.needs_rescan,
        })
    }
}

/// Run file and database work on the blocking pool, under the caller's tracing dispatcher so
/// its `engine.log` lines keep their subscriber.
async fn run_blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, DeliveryError> + Send + 'static,
) -> Result<T, DeliveryError> {
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    tokio::task::spawn_blocking(move || tracing::dispatcher::with_default(&dispatch, work))
        .await
        .map_err(|err| DeliveryError::BlockingTask {
            detail: err.to_string(),
        })?
}

/// Deliver, upgrade, or fan out one song. Errors become `Failed` outcomes for its memberships.
fn deliver_candidate(
    ctx: &mut BatchCtx<'_>,
    candidate: &DeliveryCandidate,
) -> Vec<DeliveryItemOutcome> {
    let song = &candidate.song;
    let finished = matches!(song.status, SongStatus::Downloaded | SongStatus::Upgraded);
    if finished && candidate.memberships.is_empty() {
        return hold_without_source(ctx, candidate).unwrap_or_else(|err| {
            tracing::error!(song_id = %song.source_id.as_str(), cause = %err, "delivery could not read the sources of a song");
            Vec::new()
        });
    }
    ctx.kept_without_source.held_again(&song.source_id);
    let result = match (song.search_mode, song.status) {
        (SearchMode::Track, SongStatus::Downloaded | SongStatus::Upgraded) => {
            track::deliver_track(ctx, candidate)
        }
        (SearchMode::Track, SongStatus::Delivered) => track::fan_out_track(ctx, candidate),
        (SearchMode::Album, SongStatus::Downloaded) => album::deliver_album(ctx, candidate),
        (SearchMode::Album, SongStatus::Delivered) => album::fan_out_album(ctx, candidate),
        _ => Ok(Vec::new()),
    };
    result.unwrap_or_else(|err| {
        tracing::error!(
            song_id = %song.source_id.as_str(),
            cause = %err,
            "delivery failed; staging, old files, and records left as they were"
        );
        failed_all(candidate, &err.to_string())
    })
}

/// No enabled, non-deleted source holds a finished download, so nothing is delivered and nothing
/// is deleted. The song keeps its status, its staged files, and its delivered MP3, and is
/// delivered once an enabled source holds it again. While a disabled source holds it, the song
/// waits for that source to be enabled. When every source is deleted, `engine.log` says once that
/// the finished download is kept.
fn hold_without_source(
    ctx: &BatchCtx<'_>,
    candidate: &DeliveryCandidate,
) -> Result<Vec<DeliveryItemOutcome>, DeliveryError> {
    let song_id = &candidate.song.source_id;
    match ctx.store().source_hold(song_id)? {
        // A source was enabled after the batch was read: the next batch delivers the song.
        SourceHold::Active => {}
        SourceHold::Disabled => {
            tracing::debug!(
                song_id = song_id.as_str(),
                "delivery waits: every source of the song is disabled"
            );
        }
        SourceHold::Deleted => {
            if ctx.kept_without_source.first_time(song_id) {
                tracing::info!(
                    song_id = song_id.as_str(),
                    "finished download kept: every source of the song is deleted"
                );
            }
        }
    }
    Ok(Vec::new())
}

/// A `Failed` outcome for each active membership of `candidate`.
pub(super) fn failed_all(candidate: &DeliveryCandidate, detail: &str) -> Vec<DeliveryItemOutcome> {
    candidate
        .memberships
        .iter()
        .map(|membership| DeliveryItemOutcome {
            song_id: candidate.song.source_id.clone(),
            source_pk: membership.source_pk,
            outcome: DeliveryOutcome::Failed {
                detail: detail.to_string(),
            },
        })
        .collect()
}

/// The `DestUnavailable` detail for a failed dest check.
fn dest_detail(err: &DeliveryError) -> String {
    match err {
        DeliveryError::DestUnavailable { detail } => detail.clone(),
        other => other.to_string(),
    }
}
