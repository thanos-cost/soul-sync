//! `Transfers`: one poll step over slskd's downloads, plus the Downloads page service.
//!
//! # Architecture and design choice
//!
//! Two shapes were compared.
//!
//! 1. A poller that exposes each step (`detect_completed`, `check_stalls`, `search_alternatives`,
//!    `recover_missing_local_paths`) for `Pipeline` and `Scheduler` to call in order. Each caller
//!    must then know the order, the stall rules, and which steps may run while slskd is logged
//!    out, and two callers can disagree.
//! 2. One [`TransfersService::run_poll_cycle`] that takes one `GET /api/v0/transfers/downloads`
//!    snapshot, reconciles every active track, upgrade, and album through `SongLifecycle`, and
//!    returns a [`PollCycleOutcome`]. `Pipeline` calls it after its search loops and every tenth
//!    album search; `Scheduler` calls it (through `PipelineRunner::poll_and_deliver`) on every
//!    active tick.
//!
//! This module uses shape 2. Recovery after restarts, alternative-peer searches, and the stall
//! counters are steps inside the cycle, private to `Transfers`.
//!
//! # Rules every implementation keeps
//!
//! - The slskd snapshot is fetched before any `AppDb` access, and no `AppDb` lock is held across
//!   an slskd call or a file system call (`CODING_STANDARDS.md` rule 3).
//! - Transfers are matched by `(username, filename)`, never by a cached `TransferId`, because an
//!   slskd restart mints new IDs.
//! - A stall counter advances only while slskd reports logged in, by the active time since the
//!   previous tick, clamped to `TransfersDeps::poll_interval`, and never by a negative delta.
//! - SoulSync records its own cancels, because a cancel during slskd's retry wait reads back as
//!   `"Completed, Errored"`.
//! - Files are deleted only through `StagingIndex::delete`, which applies the staging delete
//!   rule (`crate::staging`): a partial file goes only when this poll's slskd row says its
//!   transfer did not complete, and an abandoned staged file only when its binding was released
//!   7 days ago.

mod abandoned;
mod alternatives;
mod downloads;
mod error;
mod poll;
mod state;
mod types;
mod view;

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use crate::staging::StagingIndex;
use std::time::Duration;

pub use downloads::{DownloadsDeps, DownloadsService};
pub use error::TransferError;
pub use state::{TransferEnd, TransferState};
pub use types::{
    AttentionItem, DownloadCategory, DownloadCounts, DownloadRow, DownloadsResponse,
    PollCycleOutcome,
};

use crate::cancel::CancelToken;
use crate::clock::Clock;
use crate::events::SyncEventObserver;
use crate::slskd::{SearchGate, Slskd};
use crate::songs::SongLifecycle;

/// Everything [`TransfersService`] depends on.
#[derive(Clone)]
pub struct TransfersDeps {
    pub slskd: Arc<dyn Slskd>,
    pub lifecycle: SongLifecycle,
    pub staging: StagingIndex,
    pub clock: Arc<dyn Clock>,
    pub events: Arc<dyn SyncEventObserver>,
    /// Interval between poll ticks, and the most active time one tick adds to a stall counter.
    /// Production passes [`crate::pacing::ACTIVE_POLL_INTERVAL`].
    pub poll_interval: Duration,
    /// The engine's one shared search gate. Alternative-peer searches go through it.
    pub search_gate: SearchGate,
}

/// Deep module owning one transfer poll step and staging cleanup.
#[derive(Clone)]
pub struct TransfersService {
    deps: Arc<TransfersDeps>,
    memory: Arc<Mutex<poll::PollMemory>>,
    /// One cycle at a time across clones, so a scheduler tick and a pipeline's mid-loop poll
    /// never both act on the same failed transfer.
    cycle: Arc<tokio::sync::Mutex<()>>,
    /// Set once this launch logged how many staged files no binding names.
    unbound_counted: Arc<AtomicBool>,
}

impl TransfersService {
    pub fn new(deps: TransfersDeps) -> Self {
        Self {
            deps: Arc::new(deps),
            memory: Arc::new(Mutex::new(poll::PollMemory::default())),
            cycle: Arc::new(tokio::sync::Mutex::new(())),
            unbound_counted: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Fetch one slskd downloads snapshot and reconcile every active track, upgrade, and album:
    /// completions (including those that finished across a restart), terminal failures, stall
    /// counters, alternative peers up to [`crate::pacing::MAX_ALTERNATIVE_SOURCES`], and removal
    /// of recorded transfers from slskd. Emits `sync:changed` and `downloads:progress` after its
    /// writes commit.
    ///
    /// Returns [`TransferError::Slskd`] when slskd's transfer list cannot be read; nothing is
    /// written then. A failure on one song is logged and the cycle goes on with the next.
    /// Failures, stalls, and alternative-peer searches wait while slskd is not logged in.
    pub async fn run_poll_cycle(
        &self,
        cancel: &CancelToken,
    ) -> Result<PollCycleOutcome, TransferError> {
        let mut outcome = self.poll_before_removing(cancel).await?;
        outcome.transfers_removed += self.remove_finished_transfers().await;
        Ok(outcome)
    }

    /// [`Self::run_poll_cycle`] without removing the finished rows from slskd. A caller that
    /// delivers what the poll finished calls [`Self::remove_finished_transfers`] after the
    /// delivery, because each `DELETE` can wait for slskd's HTTP timeout.
    pub(crate) async fn poll_before_removing(
        &self,
        cancel: &CancelToken,
    ) -> Result<PollCycleOutcome, TransferError> {
        let _one_cycle = self.cycle.lock().await;
        poll::run_cycle(&self.deps, &self.memory, cancel).await
    }

    /// Remove from slskd the finished rows that earlier polls recorded. Returns how many slskd
    /// removed. A row slskd did not remove stays listed and the next poll records it again.
    pub(crate) async fn remove_finished_transfers(&self) -> u32 {
        let _one_cycle = self.cycle.lock().await;
        poll::send_finished_removes(&self.deps, &self.memory).await
    }

    /// Delete up to [`crate::pacing::ABANDONED_DELETES_PER_RUN`] abandoned staged files through
    /// the staging delete rule's `Abandoned` reason, and forget their bindings. The first call
    /// of a launch logs how many staged files no binding names. Runs inside the poll lock, so no
    /// poll binds a file while the cleanup reads the bindings.
    pub(crate) async fn clean_abandoned_staging(&self) -> usize {
        let _one_cycle = self.cycle.lock().await;
        abandoned::clean_abandoned(&self.deps, &self.unbound_counted).deleted
    }
}
