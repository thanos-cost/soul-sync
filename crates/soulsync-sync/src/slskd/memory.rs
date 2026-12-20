//! In-memory fake adapter for [`super::Slskd`] used across unit and integration tests.
//!
//! Supports programmable server state, search responses, peer browse trees, download transfer
//! lists, enqueue/removal recording, owned-search tracking, and injectable outages without
//! starting slskd or touching the network.
//!
//! # Delays and refusals
//!
//! Every port call has its own fault plan, named by [`SlskdCall`]. A test sets a delay, measured
//! on the fake's [`Clock`] so a `FakeClock` controls it, and queues refusals
//! ([`SlskdError::RateLimited`], [`SlskdError::Unavailable`], or any other variant). A delayed
//! call waits first and then refuses or answers, and every call counts. The composite calls use
//! the controls of the calls they are built from: [`Slskd::search`] runs `EnsureReady`,
//! `StartSearch`, then `FinishSearch`, [`Slskd::browse_directory`] runs `Browse`, and
//! [`Slskd::count_active_downloads`] runs `GetDownloads`.
//!
//! # Transfer driving
//!
//! [`InMemorySlskd::drive_transfer`] moves one download through the slskd 0.26.2 lifecycle in
//! slskd's order, with the JSON fields slskd writes in each state and its internal retry flashes
//! and backoff math, and
//! [`InMemorySlskd::simulate_restart`] with [`InMemorySlskd::simulate_login_after_restart`]
//! reproduces "Restart survival". [`Slskd::remove_download`] follows "Cancel and remove
//! endpoints, disk cleanup, and races": removing an active download cancels it but leaves the row
//! listed until a second remove, and a cancel during slskd's retry wait ends as
//! `"Completed, Errored"`.

#[cfg(test)]
use std::collections::VecDeque;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use chrono::{DateTime, Utc};

use super::types::{
    BrowseFile, BrowseResponse, DownloadTransfer, EnqueueFileRequest, EnqueueOutcome, PeerUsername,
    RemoteDirectory, RemotePath, SearchId, SearchOptions, SearchResponse, ServerState, SlskdError,
    StartedSearch, TransferId,
};
use super::{
    classify_transfer_state, is_active_download_state, is_terminal_state,
    normalize_browse_response, parent_remote_directory, require_logged_in, select_browse_directory,
    Slskd, SlskdFuture,
};
use crate::clock::{Clock, SystemClock};
use crate::fault::FaultPlan;
use crate::transfers::{TransferEnd, TransferState};

#[cfg(test)]
use tokio::sync::oneshot;

/// `exception` slskd writes on every unfinished download at startup
/// (`Application.cs:100`).
const APPLICATION_SHUT_DOWN: &str = "Application shut down";

/// `exception` slskd records for a download cancelled in flight.
const OPERATION_CANCELED: &str = "The operation was canceled.";

/// Recorded call to [`Slskd::enqueue`] captured by [`InMemorySlskd`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedEnqueue {
    pub username: PeerUsername,
    pub files: Vec<EnqueueFileRequest>,
}

/// Recorded call to [`Slskd::remove_download`] captured by [`InMemorySlskd`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedRemoval {
    pub username: PeerUsername,
    pub transfer_id: TransferId,
    pub remove: bool,
}

/// One [`Slskd`] port call whose delay and refusals [`InMemorySlskd`] controls.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SlskdCall {
    ServerState,
    EnsureReady,
    StartSearch,
    FinishSearch,
    DeleteSearch,
    CleanupOwnedSearches,
    Browse,
    Enqueue,
    GetDownloads,
    RemoveDownload,
}

impl SlskdCall {
    /// Every controllable call, in declaration order.
    pub const ALL: [SlskdCall; 10] = [
        SlskdCall::ServerState,
        SlskdCall::EnsureReady,
        SlskdCall::StartSearch,
        SlskdCall::FinishSearch,
        SlskdCall::DeleteSearch,
        SlskdCall::CleanupOwnedSearches,
        SlskdCall::Browse,
        SlskdCall::Enqueue,
        SlskdCall::GetDownloads,
        SlskdCall::RemoveDownload,
    ];

    const fn index(self) -> usize {
        self as usize
    }
}

/// One step of a download's slskd 0.26.2 lifecycle, applied by [`InMemorySlskd::drive_transfer`].
///
/// A retry flash is `Fail { end: TransferEnd::Errored | TransferEnd::TimedOut, .. }` followed by
/// [`TransferStep::RetryWait`], the two writes slskd makes when an attempt below `retry.attempts`
/// fails (`DownloadService.cs:1229-1236` then `Retry.cs:118-119`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransferStep {
    /// Move to `state` and set the fields slskd sets on that edge: `Requested`,
    /// `QueuedRemotely`, and `Initializing` clear the previous attempt's `startedAt`, `endedAt`
    /// and `exception`; `QueuedRemotely` and `Initializing` set `enqueuedAt`; `InProgress` sets
    /// `startedAt` once; a `Completed` state sets `endedAt` (and `startedAt` when unset);
    /// `Completed(Succeeded)` sets every byte transferred. [`TransferState::Unknown`] writes its
    /// raw string unchanged.
    State(TransferState),
    /// `"InProgress"` with `bytes_transferred` bytes read so far (capped at the file size).
    Progress { bytes_transferred: u64 },
    /// A terminal failure carrying slskd's `exception` text.
    Fail { end: TransferEnd, exception: String },
    /// slskd's `onRetry`: `attempts + 1` and back to `"Queued, Locally"`, keeping the stale
    /// `startedAt`, `endedAt` and `exception` of the failed attempt.
    RetryWait,
}

#[cfg(test)]
pub(crate) struct SearchPauseHandle {
    entered_rx: oneshot::Receiver<()>,
    release_tx: Option<oneshot::Sender<()>>,
}

#[cfg(test)]
impl SearchPauseHandle {
    pub(crate) async fn wait_entered(&mut self) {
        let _ = (&mut self.entered_rx).await;
    }

    pub(crate) fn release(mut self) {
        if let Some(tx) = self.release_tx.take() {
            let _ = tx.send(());
        }
    }
}

#[cfg(test)]
impl Drop for SearchPauseHandle {
    fn drop(&mut self) {
        if let Some(tx) = self.release_tx.take() {
            let _ = tx.send(());
        }
    }
}

#[cfg(test)]
type PauseGate = (oneshot::Sender<()>, oneshot::Receiver<()>);

#[cfg(test)]
struct ActiveStartGuard {
    state: Arc<Mutex<MemoryState>>,
}

#[cfg(test)]
impl Drop for ActiveStartGuard {
    fn drop(&mut self) {
        let mut guard = match self.state.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.active_starts = guard.active_starts.saturating_sub(1);
    }
}

struct FinishSearchGuard {
    state: Arc<Mutex<MemoryState>>,
    search_id: SearchId,
}

impl Drop for FinishSearchGuard {
    /// Stop and delete the search however `finish_search` ends, including when its future is
    /// dropped mid-wait, the way `HttpSlskd` does with `PUT` then `DELETE`.
    fn drop(&mut self) {
        let mut guard = lock_recovering(&self.state);
        guard.owned_searches.remove(&self.search_id);
        guard.stored_searches.remove(&self.search_id);
        #[cfg(test)]
        {
            guard.active_finishes = guard.active_finishes.saturating_sub(1);
        }
    }
}

fn lock_recovering(state: &Mutex<MemoryState>) -> MutexGuard<'_, MemoryState> {
    match state.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

#[derive(Debug)]
struct MemoryState {
    server_state: ServerState,
    global_error: Option<SlskdError>,
    rate_limited: Option<(Option<Duration>, String)>,
    search_responses: HashMap<String, Vec<SearchResponse>>,
    default_search_responses: Vec<SearchResponse>,
    browse_responses: HashMap<PeerUsername, Result<BrowseResponse, SlskdError>>,
    downloads: Vec<DownloadTransfer>,
    owned_searches: HashSet<SearchId>,
    stored_searches: HashSet<SearchId>,
    restart_pending: Vec<TransferId>,
    searches: Vec<String>,
    enqueues: Vec<RecordedEnqueue>,
    failing_enqueues: HashSet<(PeerUsername, RemotePath)>,
    removals: Vec<RecordedRemoval>,
    next_search_seq: u64,
    next_transfer_seq: u64,
    #[cfg(test)]
    active_starts: usize,
    #[cfg(test)]
    max_concurrent_starts: usize,
    #[cfg(test)]
    active_finishes: usize,
    #[cfg(test)]
    max_concurrent_finishes: usize,
    #[cfg(test)]
    search_start_attempts: Vec<String>,
    #[cfg(test)]
    transient_search_rate_limits: VecDeque<(Option<Duration>, String)>,
    #[cfg(test)]
    start_pauses: HashMap<String, VecDeque<PauseGate>>,
    #[cfg(test)]
    finish_pauses: HashMap<String, VecDeque<PauseGate>>,
    #[cfg(test)]
    next_search_pause: Option<PauseGate>,
}

impl Default for MemoryState {
    fn default() -> Self {
        Self {
            server_state: ServerState::logged_in(),
            global_error: None,
            rate_limited: None,
            search_responses: HashMap::new(),
            default_search_responses: Vec::new(),
            browse_responses: HashMap::new(),
            downloads: Vec::new(),
            owned_searches: HashSet::new(),
            stored_searches: HashSet::new(),
            restart_pending: Vec::new(),
            searches: Vec::new(),
            enqueues: Vec::new(),
            failing_enqueues: HashSet::new(),
            removals: Vec::new(),
            next_search_seq: 1,
            next_transfer_seq: 1,
            #[cfg(test)]
            active_starts: 0,
            #[cfg(test)]
            max_concurrent_starts: 0,
            #[cfg(test)]
            active_finishes: 0,
            #[cfg(test)]
            max_concurrent_finishes: 0,
            #[cfg(test)]
            search_start_attempts: Vec::new(),
            #[cfg(test)]
            transient_search_rate_limits: VecDeque::new(),
            #[cfg(test)]
            start_pauses: HashMap::new(),
            #[cfg(test)]
            finish_pauses: HashMap::new(),
            #[cfg(test)]
            next_search_pause: None,
        }
    }
}

impl MemoryState {
    /// Insert a fresh `"Queued, Locally"` row for `(username, filename)`, superseding any earlier
    /// non-removed completed row for the same pair (`DownloadService.cs:478-499`).
    fn insert_queued_transfer(
        &mut self,
        username: &PeerUsername,
        filename: &RemotePath,
        size: u64,
        now: DateTime<Utc>,
    ) -> Result<DownloadTransfer, SlskdError> {
        for existing in &mut self.downloads {
            if !existing.removed
                && existing.username == *username
                && existing.filename == *filename
                && is_terminal_state(&existing.state)
            {
                existing.removed = true;
            }
        }

        let seq = self.next_transfer_seq;
        self.next_transfer_seq = self.next_transfer_seq.saturating_add(1);
        let id = TransferId::new(format!("10000000-0000-4000-8000-{seq:012x}"))?;
        let mut transfer = DownloadTransfer {
            id,
            username: username.clone(),
            directory: parent_remote_directory(filename),
            filename: filename.clone(),
            size,
            state: "Queued, Locally".to_string(),
            category: classify_transfer_state("Queued, Locally"),
            requested_at: wire_local_time(now),
            enqueued_at: None,
            started_at: None,
            ended_at: None,
            bytes_transferred: 0,
            bytes_remaining: size,
            average_speed: 0.0,
            percent_complete: 0.0,
            attempts: 0,
            removed: false,
            exception: None,
            place_in_queue: None,
            elapsed_time: None,
            remaining_time: None,
        };
        refresh_derived_fields(&mut transfer);
        self.downloads.push(transfer.clone());
        Ok(transfer)
    }
}

/// `requestedAt` / `enqueuedAt` as slskd 0.26.2 writes them: seven fraction digits, no `Z`.
fn wire_local_time(now: DateTime<Utc>) -> String {
    format!(
        "{}.{:07}",
        now.format("%Y-%m-%dT%H:%M:%S"),
        now.timestamp_subsec_nanos() / 100
    )
}

/// `startedAt` / `endedAt`, stored with `DateTimeKind.Utc` and so written with `Z`.
fn wire_utc_time(now: DateTime<Utc>) -> String {
    format!("{}Z", wire_local_time(now))
}

fn transfer_state_wire(state: &TransferState) -> String {
    match state {
        TransferState::Requested => "Requested".to_string(),
        TransferState::QueuedLocally => "Queued, Locally".to_string(),
        TransferState::QueuedRemotely => "Queued, Remotely".to_string(),
        TransferState::Queued => "Queued".to_string(),
        TransferState::Initializing => "Initializing".to_string(),
        TransferState::InProgress => "InProgress".to_string(),
        TransferState::Completed(end) => match end {
            TransferEnd::Succeeded => "Completed, Succeeded".to_string(),
            TransferEnd::Cancelled => "Completed, Cancelled".to_string(),
            TransferEnd::TimedOut => "Completed, TimedOut".to_string(),
            TransferEnd::Errored => "Completed, Errored".to_string(),
            TransferEnd::Rejected => "Completed, Rejected".to_string(),
            TransferEnd::Aborted => "Completed, Aborted".to_string(),
            TransferEnd::Unspecified => "Completed".to_string(),
        },
        TransferState::Unknown(raw) => raw.clone(),
    }
}

/// Recompute `category`, `bytesRemaining`, and `percentComplete` (`Transfer.cs:167-174`).
fn refresh_derived_fields(transfer: &mut DownloadTransfer) {
    transfer.category = classify_transfer_state(&transfer.state);
    transfer.bytes_remaining = transfer.size.saturating_sub(transfer.bytes_transferred);
    transfer.percent_complete = if transfer.size == 0 {
        0.0
    } else {
        transfer.bytes_transferred as f64 / transfer.size as f64 * 100.0
    };
}

/// Clear what the previous attempt left, as a new attempt's `WithSoulseekTransfer` does.
fn begin_attempt_edge(transfer: &mut DownloadTransfer) {
    transfer.attempts = transfer.attempts.max(1);
    transfer.started_at = None;
    transfer.ended_at = None;
    transfer.exception = None;
}

/// Enter a `Completed` state: `EndTime` is set and `StartTime ??= EndTime`
/// (`TransferInternal.cs:182-196`).
fn complete_transfer(transfer: &mut DownloadTransfer, end: TransferEnd, now: DateTime<Utc>) {
    transfer.state = transfer_state_wire(&TransferState::Completed(end));
    let ended = wire_utc_time(now);
    if transfer.started_at.is_none() {
        transfer.started_at = Some(ended.clone());
    }
    transfer.ended_at = Some(ended);
}

fn apply_transfer_step(transfer: &mut DownloadTransfer, step: TransferStep, now: DateTime<Utc>) {
    match step {
        TransferStep::State(state) => match state {
            TransferState::Requested => {
                begin_attempt_edge(transfer);
                transfer.state = transfer_state_wire(&state);
            }
            TransferState::QueuedRemotely | TransferState::Initializing => {
                begin_attempt_edge(transfer);
                if transfer.enqueued_at.is_none() {
                    transfer.enqueued_at = Some(wire_local_time(now));
                }
                transfer.state = transfer_state_wire(&state);
            }
            TransferState::InProgress => start_progress(transfer, now),
            TransferState::Completed(end) => {
                complete_transfer(transfer, end, now);
                if end == TransferEnd::Succeeded {
                    transfer.bytes_transferred = transfer.size;
                    transfer.exception = None;
                }
            }
            TransferState::QueuedLocally | TransferState::Queued | TransferState::Unknown(_) => {
                transfer.state = transfer_state_wire(&state);
            }
        },
        TransferStep::Progress { bytes_transferred } => {
            start_progress(transfer, now);
            transfer.bytes_transferred = bytes_transferred.min(transfer.size);
        }
        TransferStep::Fail { end, exception } => {
            complete_transfer(transfer, end, now);
            transfer.exception = Some(exception);
        }
        TransferStep::RetryWait => {
            transfer.attempts = transfer.attempts.saturating_add(1);
            transfer.state = transfer_state_wire(&TransferState::QueuedLocally);
        }
    }
    refresh_derived_fields(transfer);
}

fn start_progress(transfer: &mut DownloadTransfer, now: DateTime<Utc>) {
    transfer.attempts = transfer.attempts.max(1);
    transfer.ended_at = None;
    transfer.exception = None;
    if transfer.enqueued_at.is_none() {
        transfer.enqueued_at = Some(wire_local_time(now));
    }
    if transfer.started_at.is_none() {
        transfer.started_at = Some(wire_utc_time(now));
    }
    transfer.state = transfer_state_wire(&TransferState::InProgress);
}

/// One delay-and-refusal plan per [`SlskdCall`].
struct CallFaults {
    plans: [FaultPlan<SlskdError>; SlskdCall::ALL.len()],
}

impl CallFaults {
    fn new() -> Self {
        Self {
            plans: std::array::from_fn(|_| FaultPlan::new()),
        }
    }

    fn plan(&self, kind: SlskdCall) -> &FaultPlan<SlskdError> {
        &self.plans[kind.index()]
    }
}

/// Programmable in-memory [`Slskd`] test double.
pub struct InMemorySlskd {
    state: Arc<Mutex<MemoryState>>,
    clock: Arc<dyn Clock>,
    faults: Arc<CallFaults>,
}

impl fmt::Debug for InMemorySlskd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InMemorySlskd")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

impl Default for InMemorySlskd {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemorySlskd {
    /// Construct a logged-in in-memory adapter with empty responses and transfers. Delays wait
    /// on the system clock; use [`Self::with_clock`] to control them.
    pub fn new() -> Self {
        Self::with_clock(Arc::new(SystemClock))
    }

    /// Construct a logged-in in-memory adapter whose delays and transfer timestamps use `clock`.
    pub fn with_clock(clock: Arc<dyn Clock>) -> Self {
        Self {
            state: Arc::new(Mutex::new(MemoryState::default())),
            clock,
            faults: Arc::new(CallFaults::new()),
        }
    }

    /// Delay every later `kind` call by `delay` on this fake's clock, or remove it with `None`.
    pub fn set_call_delay(&self, kind: SlskdCall, delay: Option<Duration>) {
        self.faults.plan(kind).set_delay(delay);
    }

    /// Refuse the next `kind` call that has no earlier queued refusal with `error`.
    pub fn refuse_next_call(&self, kind: SlskdCall, error: SlskdError) {
        self.faults.plan(kind).refuse_next(error);
    }

    /// Refuse every `kind` call (after queued refusals run out) with `error`, or stop with `None`.
    pub fn refuse_every_call(&self, kind: SlskdCall, error: Option<SlskdError>) {
        self.faults
            .plan(kind)
            .refuse_always(error.map(|error| Box::new(move || error.clone()) as Box<_>));
    }

    /// Number of `kind` calls made so far, refused or not.
    pub fn call_count(&self, kind: SlskdCall) -> usize {
        self.faults.plan(kind).calls()
    }

    async fn enter(&self, kind: SlskdCall) -> Result<(), SlskdError> {
        self.faults.plan(kind).enter(self.clock.as_ref()).await
    }

    fn lock(&self) -> Result<MutexGuard<'_, MemoryState>, SlskdError> {
        self.state.lock().map_err(|_| SlskdError::LockPoisoned)
    }

    /// Replace the simulated `GET /api/v0/server` response.
    pub fn set_server_state(&self, server_state: ServerState) -> Result<(), SlskdError> {
        self.lock()?.server_state = server_state;
        Ok(())
    }

    /// Force every port operation to fail with `error` (for example [`SlskdError::Unavailable`]).
    pub fn set_global_error(&self, error: Option<SlskdError>) -> Result<(), SlskdError> {
        self.lock()?.global_error = error;
        Ok(())
    }

    /// Tell this adapter to answer [`SlskdError::RateLimited`] on the endpoints slskd 0.26.2
    /// rate-limits (`search` and `enqueue`) while keeping `server_state` and `ensure_ready`
    /// responsive.
    pub fn set_rate_limited(
        &self,
        retry_after: Option<Duration>,
        detail: impl Into<String>,
    ) -> Result<(), SlskdError> {
        self.lock()?.rate_limited = Some((retry_after, detail.into()));
        Ok(())
    }

    /// Clear a rate-limit fault previously installed with [`Self::set_rate_limited`].
    pub fn clear_rate_limited(&self) -> Result<(), SlskdError> {
        self.lock()?.rate_limited = None;
        Ok(())
    }

    /// Register responses returned when `search` is called for exact `query`.
    pub fn set_search_responses(
        &self,
        query: impl Into<String>,
        responses: Vec<SearchResponse>,
    ) -> Result<(), SlskdError> {
        self.lock()?
            .search_responses
            .insert(query.into(), responses);
        Ok(())
    }

    /// Register fallback responses returned when no query-specific entry matches.
    pub fn set_default_search_responses(
        &self,
        responses: Vec<SearchResponse>,
    ) -> Result<(), SlskdError> {
        self.lock()?.default_search_responses = responses;
        Ok(())
    }

    /// Register a peer browse response or per-peer error for `username`.
    pub fn set_browse_result(
        &self,
        username: PeerUsername,
        result: Result<BrowseResponse, SlskdError>,
    ) -> Result<(), SlskdError> {
        self.lock()?.browse_responses.insert(username, result);
        Ok(())
    }

    /// Replace the simulated download transfer list.
    pub fn set_downloads(&self, downloads: Vec<DownloadTransfer>) -> Result<(), SlskdError> {
        self.lock()?.downloads = downloads;
        Ok(())
    }

    /// Return every [`Slskd::search`] query recorded so far.
    pub fn recorded_searches(&self) -> Result<Vec<String>, SlskdError> {
        Ok(self.lock()?.searches.clone())
    }

    /// List every later enqueue of `(username, filename)` in the answer's `failed` list, as slskd
    /// does when it cannot start the transfer (`DownloadService.cs:659-668`), without queueing it.
    pub fn fail_enqueues_of(
        &self,
        username: PeerUsername,
        filename: RemotePath,
    ) -> Result<(), SlskdError> {
        self.lock()?.failing_enqueues.insert((username, filename));
        Ok(())
    }

    /// Return every [`Slskd::enqueue`] call recorded so far.
    pub fn recorded_enqueues(&self) -> Result<Vec<RecordedEnqueue>, SlskdError> {
        Ok(self.lock()?.enqueues.clone())
    }

    /// Return every [`Slskd::remove_download`] call recorded so far.
    pub fn recorded_removals(&self) -> Result<Vec<RecordedRemoval>, SlskdError> {
        Ok(self.lock()?.removals.clone())
    }

    /// Return the currently tracked owned search IDs.
    pub fn owned_search_ids(&self) -> Result<Vec<SearchId>, SlskdError> {
        Ok(self.lock()?.owned_searches.iter().cloned().collect())
    }

    /// Return the searches the simulated slskd still stores in `search.db`: started and not yet
    /// deleted by `finish_search`, `delete_search`, or `cleanup_owned_searches`.
    pub fn stored_search_ids(&self) -> Result<Vec<SearchId>, SlskdError> {
        Ok(self.lock()?.stored_searches.iter().cloned().collect())
    }

    /// Seed an owned search ID (for example to simulate a search whose inline cleanup failed).
    /// The simulated slskd stores it until it is deleted.
    pub fn add_owned_search(&self, search_id: SearchId) -> Result<(), SlskdError> {
        let mut guard = self.lock()?;
        guard.stored_searches.insert(search_id.clone());
        guard.owned_searches.insert(search_id);
        Ok(())
    }

    /// Return the row with `transfer_id`, removed or not.
    pub fn transfer(
        &self,
        transfer_id: &TransferId,
    ) -> Result<Option<DownloadTransfer>, SlskdError> {
        Ok(self
            .lock()?
            .downloads
            .iter()
            .find(|transfer| transfer.id == *transfer_id)
            .cloned())
    }

    /// Return every non-removed transfer that is still queued or in progress.
    pub fn active_transfers(&self) -> Result<Vec<DownloadTransfer>, SlskdError> {
        Ok(self
            .lock()?
            .downloads
            .iter()
            .filter(|transfer| !transfer.removed && is_active_download_state(&transfer.state))
            .cloned()
            .collect())
    }

    /// Apply one lifecycle `step` to the row with `transfer_id` and return the updated row.
    /// Returns [`SlskdError::InvalidRequest`] when no row has that ID.
    pub fn drive_transfer(
        &self,
        transfer_id: &TransferId,
        step: TransferStep,
    ) -> Result<DownloadTransfer, SlskdError> {
        let now = self.clock.now_utc();
        let mut guard = self.lock()?;
        let transfer = guard
            .downloads
            .iter_mut()
            .find(|transfer| transfer.id == *transfer_id)
            .ok_or_else(|| {
                SlskdError::InvalidRequest(format!("no transfer with id {transfer_id}"))
            })?;
        apply_transfer_step(transfer, step, now);
        Ok(transfer.clone())
    }

    /// Simulate slskd stopping and starting again (`Application.StartAsync`,
    /// `Application.cs:339-395`): every unfinished row, removed or not, becomes
    /// `"Completed, Errored"` with `exception: "Application shut down"` and keeps its saved
    /// progress; finished rows stay as they were; slskd reports `Disconnected` until
    /// [`Self::simulate_login_after_restart`].
    pub fn simulate_restart(&self) -> Result<(), SlskdError> {
        let now = self.clock.now_utc();
        let mut guard = self.lock()?;
        let mut pending = Vec::new();
        for transfer in &mut guard.downloads {
            if transfer.ended_at.is_none() || !is_terminal_state(&transfer.state) {
                complete_transfer(transfer, TransferEnd::Errored, now);
                transfer.exception = Some(APPLICATION_SHUT_DOWN.to_string());
                refresh_derived_fields(transfer);
                pending.push(transfer.id.clone());
            }
        }
        guard.restart_pending = pending;
        guard.server_state = ServerState::disconnected();
        Ok(())
    }

    /// Simulate the first Soulseek login after [`Self::simulate_restart`] (`Client_LoggedIn`,
    /// `Application.cs:1068-1116`): rows the restart errored and SoulSync has not removed are
    /// re-enqueued with new IDs (old rows get `removed: true`), except rows of
    /// `unreachable_peers`, whose re-enqueue fails and is never retried. Later logins re-enqueue
    /// nothing. Returns the number of re-enqueued rows.
    pub fn simulate_login_after_restart(
        &self,
        unreachable_peers: &[PeerUsername],
    ) -> Result<usize, SlskdError> {
        let now = self.clock.now_utc();
        let mut guard = self.lock()?;
        guard.server_state = ServerState::logged_in();
        let pending = std::mem::take(&mut guard.restart_pending);
        let mut requeued = 0usize;
        for transfer_id in pending {
            let Some(old) = guard
                .downloads
                .iter()
                .find(|transfer| transfer.id == transfer_id && !transfer.removed)
                .cloned()
            else {
                continue;
            };
            if unreachable_peers.contains(&old.username) {
                continue;
            }
            guard.insert_queued_transfer(&old.username, &old.filename, old.size, now)?;
            requeued += 1;
        }
        Ok(requeued)
    }

    /// Pause the next [`Slskd::finish_search`] call after it enters the wait phase until the
    /// returned handle is released.
    #[cfg(test)]
    pub(crate) fn pause_next_search(&self) -> Result<SearchPauseHandle, SlskdError> {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let mut guard = self.lock()?;
        guard.next_search_pause = Some((entered_tx, release_rx));
        Ok(SearchPauseHandle {
            entered_rx,
            release_tx: Some(release_tx),
        })
    }

    /// Pause the next [`Slskd::start_search`] call for `query` while it holds the simulated
    /// start-request window.
    #[cfg(test)]
    pub(crate) fn pause_search_start(
        &self,
        query: impl Into<String>,
    ) -> Result<SearchPauseHandle, SlskdError> {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let mut guard = self.lock()?;
        guard
            .start_pauses
            .entry(query.into())
            .or_default()
            .push_back((entered_tx, release_rx));
        Ok(SearchPauseHandle {
            entered_rx,
            release_tx: Some(release_tx),
        })
    }

    /// Pause the next [`Slskd::finish_search`] call for `query` while it waits for peer results.
    #[cfg(test)]
    pub(crate) fn pause_search_finish(
        &self,
        query: impl Into<String>,
    ) -> Result<SearchPauseHandle, SlskdError> {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let mut guard = self.lock()?;
        guard
            .finish_pauses
            .entry(query.into())
            .or_default()
            .push_back((entered_tx, release_rx));
        Ok(SearchPauseHandle {
            entered_rx,
            release_tx: Some(release_tx),
        })
    }

    /// Enqueue `count` transient [`SlskdError::RateLimited`] replies returned by upcoming
    /// [`Slskd::start_search`] attempts before subsequent attempts succeed.
    #[cfg(test)]
    pub(crate) fn fail_next_search_starts_rate_limited(
        &self,
        count: usize,
        retry_after: Option<Duration>,
        detail: impl Into<String>,
    ) -> Result<(), SlskdError> {
        let detail = detail.into();
        let mut guard = self.lock()?;
        for _ in 0..count {
            guard
                .transient_search_rate_limits
                .push_back((retry_after, detail.clone()));
        }
        Ok(())
    }

    /// Maximum number of [`Slskd::start_search`] calls observed running concurrently.
    #[cfg(test)]
    pub(crate) fn max_concurrent_search_starts(&self) -> Result<usize, SlskdError> {
        let guard = self.lock()?;
        Ok(guard.max_concurrent_starts)
    }

    /// Maximum number of [`Slskd::finish_search`] waits observed running concurrently.
    #[cfg(test)]
    pub(crate) fn max_concurrent_search_finishes(&self) -> Result<usize, SlskdError> {
        let guard = self.lock()?;
        Ok(guard.max_concurrent_finishes)
    }

    /// Every query passed to [`Slskd::start_search`], including attempts rejected with HTTP 429.
    #[cfg(test)]
    pub(crate) fn search_start_attempts(&self) -> Result<Vec<String>, SlskdError> {
        let guard = self.lock()?;
        Ok(guard.search_start_attempts.clone())
    }
}

impl Slskd for InMemorySlskd {
    fn server_state(&self) -> SlskdFuture<'_, ServerState> {
        Box::pin(async move {
            self.enter(SlskdCall::ServerState).await?;
            self.read_server_state()
        })
    }

    fn ensure_ready(&self) -> SlskdFuture<'_, ServerState> {
        Box::pin(async move {
            self.enter(SlskdCall::EnsureReady).await?;
            require_logged_in(self.read_server_state()?)
        })
    }

    fn start_search<'a>(
        &'a self,
        query: &'a str,
        options: SearchOptions,
    ) -> SlskdFuture<'a, StartedSearch> {
        let query_owned = query.to_string();
        Box::pin(async move {
            self.enter(SlskdCall::StartSearch).await?;
            if query_owned.trim().is_empty() {
                return Err(SlskdError::InvalidRequest(
                    "search query must not be empty".to_string(),
                ));
            }

            #[cfg(test)]
            let (_active_start_guard, start_pause_gate) = {
                let mut guard = self.lock()?;
                guard.active_starts += 1;
                if guard.active_starts > guard.max_concurrent_starts {
                    guard.max_concurrent_starts = guard.active_starts;
                }
                guard.search_start_attempts.push(query_owned.clone());
                let gate = guard
                    .start_pauses
                    .get_mut(&query_owned)
                    .and_then(VecDeque::pop_front);
                (
                    ActiveStartGuard {
                        state: Arc::clone(&self.state),
                    },
                    gate,
                )
            };

            #[cfg(test)]
            if let Some((entered_tx, release_rx)) = start_pause_gate {
                let _ = entered_tx.send(());
                let _ = release_rx.await;
            }

            let mut guard = self.lock()?;
            if let Some(err) = &guard.global_error {
                return Err(err.clone());
            }
            // POST /api/v0/searches answers 409 while slskd is not logged in, which HttpSlskd
            // maps to Unavailable(LoggedOut).
            require_logged_in(guard.server_state.clone())?;
            #[cfg(test)]
            if let Some((retry_after, detail)) = guard.transient_search_rate_limits.pop_front() {
                return Err(SlskdError::rate_limited(retry_after, detail));
            }
            if let Some((retry_after, detail)) = &guard.rate_limited {
                return Err(SlskdError::rate_limited(*retry_after, detail.clone()));
            }

            let seq = guard.next_search_seq;
            guard.next_search_seq = guard.next_search_seq.saturating_add(1);
            let search_id = SearchId::new(format!("00000000-0000-4000-8000-{seq:012x}"))?;
            guard.searches.push(query_owned.clone());
            guard.stored_searches.insert(search_id.clone());
            if options.track_owned {
                guard.owned_searches.insert(search_id.clone());
            }
            Ok(StartedSearch::new(search_id, query_owned, false, false))
        })
    }

    fn finish_search<'a>(
        &'a self,
        started: StartedSearch,
        _options: SearchOptions,
    ) -> SlskdFuture<'a, Vec<SearchResponse>> {
        Box::pin(async move {
            let query_owned = started.query().to_string();
            // Created first, so the search is stopped and deleted however this call ends:
            // answered, refused, or dropped mid-wait.
            let _finish_guard = FinishSearchGuard {
                state: Arc::clone(&self.state),
                search_id: started.id().clone(),
            };

            #[cfg(test)]
            let pause_gate = {
                let mut guard = self.lock()?;
                guard.active_finishes += 1;
                if guard.active_finishes > guard.max_concurrent_finishes {
                    guard.max_concurrent_finishes = guard.active_finishes;
                }
                guard
                    .finish_pauses
                    .get_mut(&query_owned)
                    .and_then(VecDeque::pop_front)
                    .or_else(|| guard.next_search_pause.take())
            };

            self.enter(SlskdCall::FinishSearch).await?;

            #[cfg(test)]
            if let Some((entered_tx, release_rx)) = pause_gate {
                let _ = entered_tx.send(());
                let _ = release_rx.await;
            }

            let guard = self.lock()?;
            if let Some(err) = &guard.global_error {
                return Err(err.clone());
            }
            let responses = guard
                .search_responses
                .get(&query_owned)
                .cloned()
                .unwrap_or_else(|| guard.default_search_responses.clone());
            Ok(responses)
        })
    }

    fn search<'a>(
        &'a self,
        query: &'a str,
        options: SearchOptions,
    ) -> SlskdFuture<'a, Vec<SearchResponse>> {
        Box::pin(async move {
            self.ensure_ready().await?;
            let started = self.start_search(query, options).await?;
            self.finish_search(started, options).await
        })
    }

    fn delete_search<'a>(&'a self, search_id: &'a SearchId) -> SlskdFuture<'a, ()> {
        Box::pin(async move {
            self.enter(SlskdCall::DeleteSearch).await?;
            let mut guard = self.lock()?;
            if let Some(err) = &guard.global_error {
                return Err(err.clone());
            }
            guard.owned_searches.remove(search_id);
            guard.stored_searches.remove(search_id);
            Ok(())
        })
    }

    fn cleanup_owned_searches(&self) -> SlskdFuture<'_, usize> {
        Box::pin(async move {
            self.enter(SlskdCall::CleanupOwnedSearches).await?;
            let mut guard = self.lock()?;
            if let Some(err) = &guard.global_error {
                return Err(err.clone());
            }
            let owned: Vec<SearchId> = guard.owned_searches.drain().collect();
            for search_id in &owned {
                guard.stored_searches.remove(search_id);
            }
            Ok(owned.len())
        })
    }

    fn browse<'a>(
        &'a self,
        username: &'a PeerUsername,
        timeout: Duration,
    ) -> SlskdFuture<'a, BrowseResponse> {
        Box::pin(async move {
            self.enter(SlskdCall::Browse).await?;
            if timeout.is_zero() {
                return Err(SlskdError::InvalidRequest(
                    "browse timeout must be positive".to_string(),
                ));
            }
            let response = {
                let guard = self.lock()?;
                if let Some(err) = &guard.global_error {
                    return Err(err.clone());
                }
                require_logged_in(guard.server_state.clone())?;
                match guard.browse_responses.get(username) {
                    Some(Ok(resp)) => resp.clone(),
                    Some(Err(err)) => return Err(err.clone()),
                    None => {
                        return Err(SlskdError::PeerNotFound {
                            username: username.clone(),
                            detail: "peer not found in in-memory slskd adapter".to_string(),
                        });
                    }
                }
            };
            normalize_browse_response(response)
        })
    }

    fn browse_directory<'a>(
        &'a self,
        username: &'a PeerUsername,
        directory: &'a RemoteDirectory,
        timeout: Duration,
    ) -> SlskdFuture<'a, Vec<BrowseFile>> {
        Box::pin(async move {
            let browse = self.browse(username, timeout).await?;
            Ok(select_browse_directory(browse, directory))
        })
    }

    fn enqueue<'a>(
        &'a self,
        username: &'a PeerUsername,
        files: &'a [EnqueueFileRequest],
    ) -> SlskdFuture<'a, EnqueueOutcome> {
        Box::pin(async move {
            self.enter(SlskdCall::Enqueue).await?;
            if files.is_empty() {
                return Err(SlskdError::InvalidRequest(
                    "enqueue file list must not be empty".to_string(),
                ));
            }
            let now = self.clock.now_utc();
            let mut guard = self.lock()?;
            if let Some(err) = &guard.global_error {
                return Err(err.clone());
            }
            require_logged_in(guard.server_state.clone())?;
            if let Some((retry_after, detail)) = &guard.rate_limited {
                return Err(SlskdError::rate_limited(*retry_after, detail.clone()));
            }

            guard.enqueues.push(RecordedEnqueue {
                username: username.clone(),
                files: files.to_vec(),
            });

            let mut enqueued = Vec::new();
            let mut skipped_count = 0usize;

            for file in files {
                // An already queued or in-progress file is skipped, not re-queued
                // (DownloadService.cs:394-468).
                let already_active = guard.downloads.iter().any(|existing| {
                    !existing.removed
                        && existing.username == *username
                        && existing.filename == file.filename
                        && is_active_download_state(&existing.state)
                });
                if already_active
                    || guard
                        .failing_enqueues
                        .contains(&(username.clone(), file.filename.clone()))
                {
                    skipped_count += 1;
                    continue;
                }
                enqueued.push(guard.insert_queued_transfer(
                    username,
                    &file.filename,
                    file.size.get(),
                    now,
                )?);
            }

            Ok(EnqueueOutcome {
                enqueued,
                skipped_count,
            })
        })
    }

    fn get_downloads(&self, include_removed: bool) -> SlskdFuture<'_, Vec<DownloadTransfer>> {
        Box::pin(async move {
            self.enter(SlskdCall::GetDownloads).await?;
            let guard = self.lock()?;
            if let Some(err) = &guard.global_error {
                return Err(err.clone());
            }
            Ok(guard
                .downloads
                .iter()
                .filter(|transfer| include_removed || !transfer.removed)
                .cloned()
                .collect())
        })
    }

    fn count_active_downloads(&self) -> SlskdFuture<'_, usize> {
        Box::pin(async move {
            let downloads = self.get_downloads(false).await?;
            Ok(downloads
                .iter()
                .filter(|transfer| is_active_download_state(&transfer.state))
                .count())
        })
    }

    /// Follows `TransfersController.CancelDownloadAsync` (`TransfersController.cs:91-122`): the
    /// lookup ignores `username`, an unknown ID succeeds, `TryCancel` ends an unfinished row and
    /// `Remove` hides only rows that were already completed, so removing an active download
    /// leaves it listed as `"Completed, Cancelled"` until a second remove. A row waiting between
    /// slskd's retries (`"Queued, Locally"` with `attempts >= 2`) ends as `"Completed, Errored"`
    /// and keeps its exception.
    fn remove_download<'a>(
        &'a self,
        username: &'a PeerUsername,
        transfer_id: &'a TransferId,
        remove: bool,
    ) -> SlskdFuture<'a, ()> {
        Box::pin(async move {
            self.enter(SlskdCall::RemoveDownload).await?;
            let now = self.clock.now_utc();
            let mut guard = self.lock()?;
            if let Some(err) = &guard.global_error {
                return Err(err.clone());
            }
            guard.removals.push(RecordedRemoval {
                username: username.clone(),
                transfer_id: transfer_id.clone(),
                remove,
            });
            let Some(transfer) = guard
                .downloads
                .iter_mut()
                .find(|transfer| transfer.id == *transfer_id)
            else {
                return Ok(());
            };
            if is_terminal_state(&transfer.state) {
                if remove {
                    transfer.removed = true;
                }
                return Ok(());
            }
            let in_retry_wait = transfer.state
                == transfer_state_wire(&TransferState::QueuedLocally)
                && transfer.attempts >= 2;
            if in_retry_wait {
                complete_transfer(transfer, TransferEnd::Errored, now);
                if transfer.exception.is_none() {
                    transfer.exception = Some(OPERATION_CANCELED.to_string());
                }
            } else {
                complete_transfer(transfer, TransferEnd::Cancelled, now);
                transfer.exception = Some(OPERATION_CANCELED.to_string());
            }
            refresh_derived_fields(transfer);
            Ok(())
        })
    }
}

impl InMemorySlskd {
    fn read_server_state(&self) -> Result<ServerState, SlskdError> {
        let guard = self.lock()?;
        if let Some(err) = &guard.global_error {
            return Err(err.clone());
        }
        Ok(guard.server_state.clone())
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use super::*;
    use crate::slskd::{
        BrowseDirectory, BrowseFile, RemotePath, SearchFile, TransferCategory, UnavailableReason,
        BROWSE_TIMEOUT,
    };

    fn make_transfer(
        id: &str,
        user: &str,
        filename: &str,
        state: &str,
        removed: bool,
    ) -> DownloadTransfer {
        DownloadTransfer {
            id: TransferId::new(id).expect("transfer id"),
            username: PeerUsername::new(user).expect("user"),
            directory: Some(RemoteDirectory::new(r"@@peer1\Music\Album").expect("dir")),
            filename: RemotePath::new(filename).expect("filename"),
            size: 10_000_000,
            state: state.to_string(),
            category: crate::slskd::classify_transfer_state(state),
            requested_at: "2026-12-07T01:00:00.0000000".to_string(),
            enqueued_at: None,
            started_at: None,
            ended_at: None,
            bytes_transferred: 0,
            bytes_remaining: 10_000_000,
            average_speed: 0.0,
            percent_complete: 0.0,
            attempts: 0,
            removed,
            exception: None,
            place_in_queue: None,
            elapsed_time: None,
            remaining_time: None,
        }
    }

    #[tokio::test]
    async fn server_state_and_ensure_ready_report_logged_in_logged_out_and_outage() {
        let fake = InMemorySlskd::new();
        let port: &dyn Slskd = &fake;

        let state = port.server_state().await.expect("default server state");
        assert!(state.is_connected && state.is_logged_in);
        let ready = port.ensure_ready().await.expect("default ready");
        assert_eq!(ready, state);

        // Logged out: server_state succeeds, ensure_ready fails with Unavailable(LoggedOut).
        fake.set_server_state(ServerState::disconnected())
            .expect("set disconnected");
        let disconnected = port.server_state().await.expect("disconnected state");
        assert!(!disconnected.is_logged_in);
        let err = port
            .ensure_ready()
            .await
            .expect_err("disconnected must not be ready");
        assert!(matches!(
            err,
            SlskdError::Unavailable {
                reason: UnavailableReason::LoggedOut {
                    server_state: Some(ref s),
                },
                ..
            } if s == "Disconnected"
        ));

        // Connected without LoggedIn must also fail ensure_ready.
        fake.set_server_state(ServerState {
            address: Some("vps.slsknet.org".to_string()),
            ip_end_point: Some("208.76.170.59:2271".to_string()),
            state: "Connected, LoggingIn".to_string(),
            is_connected: true,
            is_connecting: false,
            is_logged_in: false,
            is_logging_in: true,
            is_transitioning: true,
        })
        .expect("set logging in");
        assert!(port
            .ensure_ready()
            .await
            .expect_err("logging in not ready")
            .is_unavailable());

        // Global outage fails both server_state and ensure_ready.
        fake.set_global_error(Some(SlskdError::unavailable(
            UnavailableReason::Unreachable,
            "connection refused",
        )))
        .expect("set outage");
        assert!(matches!(
            port.server_state().await,
            Err(SlskdError::Unavailable {
                reason: UnavailableReason::Unreachable,
                ..
            })
        ));
        assert!(matches!(
            port.ensure_ready().await,
            Err(SlskdError::Unavailable {
                reason: UnavailableReason::Unreachable,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn search_returns_programmed_responses_tracks_owned_searches_and_never_swallows_outages()
    {
        let fake = InMemorySlskd::new();
        let port: &dyn Slskd = &fake;

        let specific_resp = SearchResponse {
            username: PeerUsername::new("peer one").expect("user"),
            token: 42,
            has_free_upload_slot: true,
            upload_speed: 1_250_000,
            queue_length: 0,
            files: vec![SearchFile {
                filename: RemotePath::new(r"@@peer1\Music\02 - Creep.flac").expect("path"),
                size: 28_412_345,
                extension: String::new(),
                bit_rate: None,
                bit_depth: Some(16),
                sample_rate: Some(44_100),
                length: Some(238),
                is_variable_bit_rate: None,
                code: 1,
            }],
            locked_file_count: 1,
        };
        let fallback_resp = SearchResponse {
            username: PeerUsername::new("fallback_peer").expect("user"),
            token: 7,
            has_free_upload_slot: false,
            upload_speed: 250_000,
            queue_length: 3,
            files: Vec::new(),
            locked_file_count: 0,
        };

        fake.set_search_responses("Radiohead Creep", vec![specific_resp.clone()])
            .expect("set specific");
        fake.set_default_search_responses(vec![fallback_resp.clone()])
            .expect("set default");

        // Exact query hit.
        let found = port
            .search("Radiohead Creep", SearchOptions::default())
            .await
            .expect("search exact");
        assert_eq!(found, vec![specific_resp]);
        // Completed search cleans up its own search ID.
        assert!(fake.owned_search_ids().expect("owned").is_empty());

        // Fallback query hit.
        let fallback = port
            .search("Other Query", SearchOptions::default())
            .await
            .expect("search fallback");
        assert_eq!(fallback, vec![fallback_resp]);

        // Blank query is rejected with InvalidRequest.
        assert!(matches!(
            port.search("   ", SearchOptions::default()).await,
            Err(SlskdError::InvalidRequest(_))
        ));

        // Seeded owned searches are deleted by delete_search and cleanup_owned_searches.
        let id1 = SearchId::new("b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301").expect("id1");
        let id2 = SearchId::new("b7c4f210-6e8a-4d3a-9c52-8e4b7a21c302").expect("id2");
        let id3 = SearchId::new("b7c4f210-6e8a-4d3a-9c52-8e4b7a21c303").expect("id3");
        fake.add_owned_search(id1.clone()).expect("add id1");
        fake.add_owned_search(id2.clone()).expect("add id2");
        fake.add_owned_search(id3.clone()).expect("add id3");

        port.delete_search(&id1).await.expect("delete id1");
        // Deleting an unknown or already-deleted search ID is idempotent.
        port.delete_search(&id1).await.expect("delete id1 again");
        assert_eq!(fake.owned_search_ids().expect("owned").len(), 2);

        let cleaned = port.cleanup_owned_searches().await.expect("cleanup");
        assert_eq!(cleaned, 2);
        assert!(fake.owned_search_ids().expect("owned").is_empty());
        assert_eq!(
            port.cleanup_owned_searches().await.expect("cleanup again"),
            0
        );

        // Logged out -> Unavailable, NEVER an empty Vec.
        fake.set_server_state(ServerState::disconnected())
            .expect("set disconnected");
        let err = port
            .search("Radiohead Creep", SearchOptions::default())
            .await
            .expect_err("logged out search must fail");
        assert!(err.is_unavailable());

        // Global error prevents search, delete_search, and cleanup_owned_searches without losing IDs.
        fake.set_server_state(ServerState::logged_in())
            .expect("logged in");
        fake.add_owned_search(id2.clone()).expect("add id2");
        fake.set_global_error(Some(SlskdError::unavailable(
            UnavailableReason::HelperNotRunning,
            "stopped",
        )))
        .expect("set outage");
        assert!(port
            .search("Radiohead Creep", SearchOptions::default())
            .await
            .is_err());
        assert!(port.delete_search(&id2).await.is_err());
        assert!(port.cleanup_owned_searches().await.is_err());
        assert_eq!(fake.owned_search_ids().expect("owned"), vec![id2]);
    }

    #[tokio::test]
    async fn browse_normalizes_paths_matches_directory_and_propagates_errors() {
        let fake = InMemorySlskd::new();
        let port: &dyn Slskd = &fake;

        let peer = PeerUsername::new("peer one").expect("peer");
        let missing_peer = PeerUsername::new("ghost").expect("ghost");
        let browse_data = BrowseResponse {
            directories: vec![BrowseDirectory {
                name: RemoteDirectory::new(r"@@peer1\Music\Radiohead - OK Computer\\")
                    .expect("dir"),
                files: vec![
                    BrowseFile {
                        filename: RemotePath::new("01 - Airbag.flac").expect("f1"),
                        size: 31_457_280,
                        extension: String::new(),
                        bit_rate: None,
                        bit_depth: Some(16),
                        sample_rate: Some(44_100),
                        length: Some(284),
                        is_variable_bit_rate: None,
                    },
                    BrowseFile {
                        filename: RemotePath::new(
                            r"@@peer1\Music\Radiohead - OK Computer\02 - Paranoid Android.mp3",
                        )
                        .expect("f2"),
                        size: 15_320_000,
                        extension: "mp3".to_string(),
                        bit_rate: Some(320),
                        bit_depth: None,
                        sample_rate: None,
                        length: Some(383),
                        is_variable_bit_rate: None,
                    },
                ],
            }],
            locked_directory_count: 2,
        };
        fake.set_browse_result(peer.clone(), Ok(browse_data))
            .expect("set browse");

        let resp = port.browse(&peer, BROWSE_TIMEOUT).await.expect("browse");
        assert_eq!(resp.locked_directory_count, 2);
        assert_eq!(
            resp.directories[0].files[0].filename.as_str(),
            r"@@peer1\Music\Radiohead - OK Computer\01 - Airbag.flac"
        );
        assert_eq!(
            resp.directories[0].files[1].filename.as_str(),
            r"@@peer1\Music\Radiohead - OK Computer\02 - Paranoid Android.mp3"
        );

        // Case-insensitive directory match ignoring trailing backslashes.
        let target_dir =
            RemoteDirectory::new(r"@@PEER1\music\radiohead - ok computer").expect("target dir");
        let files = port
            .browse_directory(&peer, &target_dir, BROWSE_TIMEOUT)
            .await
            .expect("browse dir");
        assert_eq!(files.len(), 2);
        assert_eq!(
            files[0].filename.as_str(),
            r"@@peer1\Music\Radiohead - OK Computer\01 - Airbag.flac"
        );

        // Absent directory on existing peer yields empty Vec.
        let other_dir = RemoteDirectory::new(r"@@peer1\Music\Other").expect("other dir");
        assert!(port
            .browse_directory(&peer, &other_dir, BROWSE_TIMEOUT)
            .await
            .expect("absent dir")
            .is_empty());

        // Unconfigured peer returns PeerNotFound.
        assert!(matches!(
            port.browse(&missing_peer, BROWSE_TIMEOUT).await,
            Err(SlskdError::PeerNotFound { ref username, .. }) if username == &missing_peer
        ));

        // Zero timeout is rejected.
        assert!(matches!(
            port.browse(&peer, Duration::ZERO).await,
            Err(SlskdError::InvalidRequest(_))
        ));

        // Logged out returns Unavailable, never empty browse tree.
        fake.set_server_state(ServerState::disconnected())
            .expect("disconnected");
        assert!(port
            .browse(&peer, BROWSE_TIMEOUT)
            .await
            .expect_err("logged out browse")
            .is_unavailable());
    }

    #[tokio::test]
    async fn enqueue_downloads_counting_and_remove_match_slskd_0_26_2_behavior() {
        let fake = InMemorySlskd::new();
        let port: &dyn Slskd = &fake;

        let peer = PeerUsername::new("peer one").expect("peer");
        let req = EnqueueFileRequest {
            filename: RemotePath::new(r"@@peer1\Music\Album\01 - Track.flac").expect("path"),
            size: NonZeroU64::new(28_412_345).expect("non-zero"),
        };

        // Empty enqueue list is rejected before recording anything.
        assert!(matches!(
            port.enqueue(&peer, &[]).await,
            Err(SlskdError::InvalidRequest(_))
        ));
        assert!(fake.recorded_enqueues().expect("enqueues").is_empty());

        // Enqueue succeeds, records call, adds Queued transfer visible via get_downloads.
        let outcome = port
            .enqueue(&peer, std::slice::from_ref(&req))
            .await
            .expect("enqueue");
        assert_eq!(outcome.enqueued.len(), 1);
        assert_eq!(outcome.skipped_count, 0);
        assert_eq!(outcome.enqueued[0].state, "Queued, Locally");
        assert_eq!(outcome.enqueued[0].category, TransferCategory::Queued);
        assert_eq!(fake.recorded_enqueues().expect("enqueues").len(), 1);

        let transfer_id = outcome.enqueued[0].id.clone();
        assert_eq!(port.count_active_downloads().await.expect("count"), 1);

        // Re-enqueueing an already-queued file skips it rather than duplicating.
        let dup = port
            .enqueue(&peer, std::slice::from_ref(&req))
            .await
            .expect("dup enqueue");
        assert!(dup.enqueued.is_empty());
        assert_eq!(dup.skipped_count, 1);

        // Cancel without removing marks Completed, Cancelled (Failed) and leaves visible.
        port.remove_download(&peer, &transfer_id, false)
            .await
            .expect("cancel only");
        assert_eq!(port.count_active_downloads().await.expect("count"), 0);
        let visible = port.get_downloads(false).await.expect("visible");
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].state, "Completed, Cancelled");
        assert_eq!(visible[0].category, TransferCategory::Failed);
        assert!(!visible[0].removed);

        // Re-enqueueing after a terminal non-removed failure supersedes the older row and
        // creates a fresh Queued, Locally transfer (matching DownloadService.cs:478-499).
        let retried = port
            .enqueue(&peer, std::slice::from_ref(&req))
            .await
            .expect("re-enqueue after failure");
        assert_eq!(retried.enqueued.len(), 1);
        assert_eq!(retried.skipped_count, 0);
        assert_ne!(retried.enqueued[0].id, transfer_id);
        let visible_after_retry = port
            .get_downloads(false)
            .await
            .expect("visible after retry");
        assert_eq!(visible_after_retry.len(), 1);
        assert_eq!(visible_after_retry[0].id, retried.enqueued[0].id);
        let all_after_retry = port.get_downloads(true).await.expect("all after retry");
        assert_eq!(all_after_retry.len(), 2);
        assert!(all_after_retry
            .iter()
            .any(|t| t.id == transfer_id && t.removed));

        // Removing the queued transfer cancels it, but slskd's Remove runs before the cancel
        // lands, so it stays listed until a second remove (TransfersController.cs:109-114).
        port.remove_download(&peer, &retried.enqueued[0].id, true)
            .await
            .expect("remove");
        let still_listed = port.get_downloads(false).await.expect("still listed");
        assert_eq!(still_listed.len(), 1);
        assert_eq!(still_listed[0].state, "Completed, Cancelled");
        port.remove_download(&peer, &retried.enqueued[0].id, true)
            .await
            .expect("second remove");
        assert!(port
            .get_downloads(false)
            .await
            .expect("active list")
            .is_empty());
        let all = port.get_downloads(true).await.expect("all list");
        assert_eq!(all.len(), 2);
        assert!(all.iter().all(|t| t.removed));
        assert_eq!(fake.recorded_removals().expect("removals").len(), 3);

        // Removing an unknown ID is idempotent.
        let unknown_id = TransferId::new("99999999-9999-4999-8999-999999999999").expect("id");
        port.remove_download(&peer, &unknown_id, true)
            .await
            .expect("remove unknown");

        // Compound state counting across mixed transfers, even when disconnected from Soulseek
        // (matching slskd 0.26.2 reading transfers.db without requiring login).
        fake.set_downloads(vec![
            make_transfer(
                "11111111-1111-4111-8111-111111111111",
                "peer1",
                r"@@p\a.flac",
                "Completed, Succeeded",
                false,
            ),
            make_transfer(
                "22222222-2222-4222-8222-222222222222",
                "peer1",
                r"@@p\b.flac",
                "Completed, TimedOut",
                false,
            ),
            make_transfer(
                "33333333-3333-4333-8333-333333333333",
                "peer1",
                r"@@p\c.flac",
                "Completed, Rejected",
                false,
            ),
            make_transfer(
                "44444444-4444-4444-8444-444444444444",
                "peer1",
                r"@@p\d.flac",
                "InProgress",
                false,
            ),
            make_transfer(
                "55555555-5555-4555-8555-555555555555",
                "peer1",
                r"@@p\e.flac",
                "Queued, Remotely",
                false,
            ),
            make_transfer(
                "66666666-6666-4666-8666-666666666666",
                "peer1",
                r"@@p\f.flac",
                "Initializing",
                false,
            ),
            make_transfer(
                "77777777-7777-4777-8777-777777777777",
                "peer1",
                r"@@p\g.flac",
                "Requested",
                false,
            ),
            make_transfer(
                "88888888-8888-4888-8888-888888888888",
                "peer1",
                r"@@p\h.flac",
                "InProgress",
                true,
            ),
        ])
        .expect("set mixed downloads");
        fake.set_server_state(ServerState::disconnected())
            .expect("disconnected");
        assert_eq!(
            port.count_active_downloads()
                .await
                .expect("count while logged out"),
            4
        );
        assert_eq!(
            port.get_downloads(false).await.expect("non-removed").len(),
            7
        );
        assert_eq!(port.get_downloads(true).await.expect("all").len(), 8);

        // Enqueue while logged out fails with Unavailable.
        assert!(port
            .enqueue(&peer, std::slice::from_ref(&req))
            .await
            .expect_err("enqueue while logged out")
            .is_unavailable());

        // Global outage fails get_downloads, count_active_downloads, and remove_download.
        fake.set_global_error(Some(SlskdError::unavailable(
            UnavailableReason::TimedOut,
            "timed out",
        )))
        .expect("set outage");
        assert!(port
            .get_downloads(false)
            .await
            .expect_err("downloads outage")
            .is_unavailable());
        assert!(port
            .count_active_downloads()
            .await
            .expect_err("count outage")
            .is_unavailable());
        assert!(port
            .remove_download(&peer, &transfer_id, true)
            .await
            .expect_err("remove outage")
            .is_unavailable());
    }

    #[tokio::test]
    async fn rate_limited_mode_fails_search_and_enqueue_without_marking_slskd_unavailable() {
        let fake = InMemorySlskd::new();
        let port: &dyn Slskd = &fake;
        let peer = PeerUsername::new("peer one").expect("peer");
        let req = EnqueueFileRequest {
            filename: RemotePath::new(r"@@peer1\Music\01.flac").expect("path"),
            size: NonZeroU64::new(10_000_000).expect("size"),
        };

        fake.set_rate_limited(
            Some(Duration::from_secs(5)),
            "Only one concurrent operation is permitted.",
        )
        .expect("enable rate limit");

        // slskd remains logged in and ready while search and enqueue report RateLimited.
        assert!(port.ensure_ready().await.is_ok());

        let search_err = port
            .search("Radiohead Creep", SearchOptions::default())
            .await
            .expect_err("rate-limited search must fail");
        assert!(search_err.is_rate_limited());
        assert!(!search_err.is_unavailable());
        assert!(matches!(
            search_err,
            SlskdError::RateLimited {
                retry_after: Some(d),
                ref detail,
            } if d == Duration::from_secs(5) && detail.contains("Only one concurrent operation")
        ));
        assert!(fake.owned_search_ids().expect("owned").is_empty());

        let enqueue_err = port
            .enqueue(&peer, std::slice::from_ref(&req))
            .await
            .expect_err("rate-limited enqueue must fail");
        assert!(enqueue_err.is_rate_limited());
        assert!(!enqueue_err.is_unavailable());
        assert!(fake.recorded_enqueues().expect("enqueues").is_empty());

        // Clearing rate limit restores normal search and enqueue behavior.
        fake.clear_rate_limited().expect("clear rate limit");
        assert!(port
            .search("Radiohead Creep", SearchOptions::default())
            .await
            .is_ok());
        assert!(port
            .enqueue(&peer, std::slice::from_ref(&req))
            .await
            .is_ok());
    }

    // -----------------------------------------------------------------------------------------
    // Delays, refusals, transfer driving, restart persistence
    // -----------------------------------------------------------------------------------------

    use crate::clock::FakeClock;
    use crate::transfers::{TransferEnd, TransferState};
    use chrono::{DateTime, Utc};

    fn start_time() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-12-08T10:00:00Z")
            .expect("timestamp")
            .with_timezone(&Utc)
    }

    fn clocked() -> (Arc<InMemorySlskd>, FakeClock) {
        let clock = FakeClock::new(start_time());
        let fake = Arc::new(InMemorySlskd::with_clock(Arc::new(clock.clone())));
        (fake, clock)
    }

    fn flac_request(name: &str, size: u64) -> EnqueueFileRequest {
        EnqueueFileRequest {
            filename: RemotePath::new(format!(r"@@peer1\Music\Album\{name}")).expect("path"),
            size: NonZeroU64::new(size).expect("size"),
        }
    }

    async fn enqueue_one(fake: &InMemorySlskd, user: &str, name: &str) -> DownloadTransfer {
        let peer = PeerUsername::new(user).expect("peer");
        let outcome = fake
            .enqueue(&peer, &[flac_request(name, 1_000)])
            .await
            .expect("enqueue");
        outcome.enqueued.into_iter().next().expect("one transfer")
    }

    /// Run one call of `kind` against the fake and report whether it succeeded.
    async fn call_once(fake: &InMemorySlskd, kind: SlskdCall) -> Result<(), SlskdError> {
        let peer = PeerUsername::new("peer one").expect("peer");
        let transfer_id = TransferId::new("10000000-0000-4000-8000-000000000999").expect("id");
        let search_id = SearchId::new("00000000-0000-4000-8000-000000000999").expect("id");
        let options = SearchOptions::default();
        match kind {
            SlskdCall::ServerState => fake.server_state().await.map(|_| ()),
            SlskdCall::EnsureReady => fake.ensure_ready().await.map(|_| ()),
            SlskdCall::StartSearch => fake.start_search("query", options).await.map(|_| ()),
            SlskdCall::FinishSearch => {
                let started = StartedSearch::new(search_id, "query", false, false);
                fake.finish_search(started, options).await.map(|_| ())
            }
            SlskdCall::DeleteSearch => fake.delete_search(&search_id).await,
            SlskdCall::CleanupOwnedSearches => fake.cleanup_owned_searches().await.map(|_| ()),
            SlskdCall::Browse => {
                fake.set_browse_result(peer.clone(), Ok(BrowseResponse::default()))
                    .expect("browse result");
                fake.browse(&peer, BROWSE_TIMEOUT).await.map(|_| ())
            }
            SlskdCall::Enqueue => fake
                .enqueue(&peer, &[flac_request("delay.flac", 10)])
                .await
                .map(|_| ()),
            SlskdCall::GetDownloads => fake.get_downloads(false).await.map(|_| ()),
            SlskdCall::RemoveDownload => fake.remove_download(&peer, &transfer_id, true).await,
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn every_port_call_waits_its_delay_on_the_fake_clock_and_refuses_in_order() {
        for kind in SlskdCall::ALL {
            let (fake, clock) = clocked();
            fake.set_call_delay(kind, Some(Duration::from_secs(7)));
            let task = tokio::spawn({
                let fake = Arc::clone(&fake);
                async move { call_once(&fake, kind).await }
            });
            clock.wait_for_waiters(1).await;
            for _ in 0..5 {
                tokio::task::yield_now().await;
            }
            assert!(!task.is_finished(), "{kind:?} returned before its delay");
            clock.advance(Duration::from_secs(6));
            for _ in 0..5 {
                tokio::task::yield_now().await;
            }
            assert!(!task.is_finished(), "{kind:?} returned one second early");
            clock.advance(Duration::from_secs(1));
            assert_eq!(task.await.expect("join"), Ok(()), "{kind:?} after delay");
            fake.set_call_delay(kind, None);

            fake.refuse_next_call(kind, SlskdError::rate_limited(None, "429"));
            fake.refuse_next_call(
                kind,
                SlskdError::unavailable(UnavailableReason::HttpStatus(500), "boom"),
            );
            assert!(call_once(&fake, kind)
                .await
                .expect_err("first")
                .is_rate_limited());
            assert!(matches!(
                call_once(&fake, kind).await,
                Err(SlskdError::Unavailable {
                    reason: UnavailableReason::HttpStatus(500),
                    ..
                })
            ));
            assert_eq!(
                call_once(&fake, kind).await,
                Ok(()),
                "{kind:?} after refusals"
            );

            fake.refuse_every_call(
                kind,
                Some(SlskdError::unavailable(
                    UnavailableReason::Unreachable,
                    "down",
                )),
            );
            assert!(call_once(&fake, kind)
                .await
                .expect_err("always")
                .is_unavailable());
            assert!(call_once(&fake, kind)
                .await
                .expect_err("always")
                .is_unavailable());
            fake.refuse_every_call(kind, None);
            assert_eq!(call_once(&fake, kind).await, Ok(()));
            assert_eq!(fake.call_count(kind), 7, "{kind:?} call count");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn search_composite_goes_through_start_and_finish_controls() {
        let (fake, _clock) = clocked();
        fake.refuse_next_call(
            SlskdCall::FinishSearch,
            SlskdError::unavailable(UnavailableReason::TimedOut, "slow"),
        );
        let err = fake
            .search("Burial Archangel", SearchOptions::default())
            .await
            .expect_err("finish refused");
        assert!(err.is_unavailable());
        assert_eq!(fake.call_count(SlskdCall::StartSearch), 1);
        assert_eq!(fake.call_count(SlskdCall::FinishSearch), 1);
        // The refused finish still stops and deletes the search it started.
        assert!(fake.stored_search_ids().expect("stored").is_empty());
        assert!(fake.owned_search_ids().expect("owned").is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn transfer_driver_walks_the_remote_queue_path_to_succeeded_with_slskd_fields() {
        let (fake, clock) = clocked();
        let queued = enqueue_one(&fake, "peer one", "01 - Track.flac").await;
        assert_eq!(queued.state, "Queued, Locally");
        assert_eq!(queued.attempts, 0);
        assert_eq!(queued.enqueued_at, None);
        assert_eq!(fake.active_transfers().expect("active").len(), 1);

        let id = queued.id.clone();
        let step = |state: TransferState| TransferStep::State(state);

        let requested = fake
            .drive_transfer(&id, step(TransferState::Requested))
            .expect("requested");
        assert_eq!(requested.state, "Requested");
        assert_eq!(requested.attempts, 1);
        assert_eq!(requested.category, TransferCategory::Queued);

        clock.advance(Duration::from_secs(30));
        let remote = fake
            .drive_transfer(&id, step(TransferState::QueuedRemotely))
            .expect("queued remotely");
        assert_eq!(remote.state, "Queued, Remotely");
        assert_eq!(
            remote.enqueued_at.as_deref(),
            Some("2026-12-08T10:00:30.0000000")
        );
        assert_eq!(remote.started_at, None);

        let init = fake
            .drive_transfer(&id, step(TransferState::Initializing))
            .expect("initializing");
        assert_eq!(init.state, "Initializing");
        assert_eq!(init.category, TransferCategory::Active);

        clock.advance(Duration::from_secs(5));
        let progress = fake
            .drive_transfer(
                &id,
                TransferStep::Progress {
                    bytes_transferred: 250,
                },
            )
            .expect("progress");
        assert_eq!(progress.state, "InProgress");
        assert_eq!(progress.bytes_transferred, 250);
        assert_eq!(progress.bytes_remaining, 750);
        assert!((progress.percent_complete - 25.0).abs() < f64::EPSILON);
        assert_eq!(
            progress.started_at.as_deref(),
            Some("2026-12-08T10:00:35.0000000Z")
        );
        assert_eq!(progress.ended_at, None);

        let more = fake
            .drive_transfer(
                &id,
                TransferStep::Progress {
                    bytes_transferred: 900,
                },
            )
            .expect("more progress");
        assert_eq!(
            more.started_at, progress.started_at,
            "startedAt is set once"
        );

        clock.advance(Duration::from_secs(5));
        let done = fake
            .drive_transfer(&id, step(TransferState::Completed(TransferEnd::Succeeded)))
            .expect("succeeded");
        assert_eq!(done.state, "Completed, Succeeded");
        assert_eq!(done.category, TransferCategory::Completed);
        assert_eq!(done.bytes_transferred, 1_000);
        assert_eq!(done.bytes_remaining, 0);
        assert_eq!(
            done.ended_at.as_deref(),
            Some("2026-12-08T10:00:40.0000000Z")
        );
        assert_eq!(done.exception, None);
        assert!(fake.active_transfers().expect("active").is_empty());
        assert_eq!(fake.get_downloads(false).await.expect("listed")[0], done);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn transfer_driver_writes_every_terminal_failure_retry_flash_and_unknown_state() {
        let (fake, _clock) = clocked();
        let cases = [
            (
                TransferEnd::Cancelled,
                "Completed, Cancelled",
                "Operation cancelled",
            ),
            (
                TransferEnd::TimedOut,
                "Completed, TimedOut",
                "Inactivity timeout",
            ),
            (
                TransferEnd::Errored,
                "Completed, Errored",
                "Remote connection closed",
            ),
            (
                TransferEnd::Rejected,
                "Completed, Rejected",
                "Transfer rejected: Banned",
            ),
            (
                TransferEnd::Aborted,
                "Completed, Aborted",
                "Transfer aborted: size mismatch",
            ),
        ];
        for (index, (end, wire, exception)) in cases.into_iter().enumerate() {
            let queued = enqueue_one(&fake, "peer two", &format!("{index:02}.flac")).await;
            let failed = fake
                .drive_transfer(
                    &queued.id,
                    TransferStep::Fail {
                        end,
                        exception: exception.to_string(),
                    },
                )
                .expect("fail");
            assert_eq!(failed.state, wire);
            assert_eq!(failed.category, TransferCategory::Failed);
            assert_eq!(failed.exception.as_deref(), Some(exception));
            // A failure that never reached InProgress sets startedAt to endedAt.
            assert!(failed.ended_at.is_some());
            assert_eq!(
                failed.started_at.as_deref().map(|s| s.to_string()),
                failed.ended_at.clone()
            );
        }

        // Retry flash: the failed attempt is written, then onRetry flips the row back to
        // "Queued, Locally" with attempts + 1 and keeps the stale endedAt and exception.
        let flaky = enqueue_one(&fake, "peer three", "flaky.flac").await;
        fake.drive_transfer(&flaky.id, TransferStep::State(TransferState::Requested))
            .expect("requested");
        let flash = fake
            .drive_transfer(
                &flaky.id,
                TransferStep::Fail {
                    end: TransferEnd::Errored,
                    exception: "Remote connection closed".to_string(),
                },
            )
            .expect("flash");
        assert_eq!(
            (flash.state.as_str(), flash.attempts),
            ("Completed, Errored", 1)
        );
        let waiting = fake
            .drive_transfer(&flaky.id, TransferStep::RetryWait)
            .expect("retry wait");
        assert_eq!(waiting.state, "Queued, Locally");
        assert_eq!(waiting.attempts, 2);
        assert_eq!(waiting.category, TransferCategory::Queued);
        assert_eq!(waiting.ended_at, flash.ended_at);
        assert_eq!(waiting.exception, flash.exception);

        // A state string slskd does not define is passed through verbatim.
        let odd = enqueue_one(&fake, "peer three", "odd.flac").await;
        let unknown = fake
            .drive_transfer(
                &odd.id,
                TransferStep::State(TransferState::Unknown("Queued, Paused".to_string())),
            )
            .expect("unknown");
        assert_eq!(unknown.state, "Queued, Paused");
        assert_eq!(
            TransferState::parse(&unknown.state),
            TransferState::Unknown("Queued, Paused".to_string())
        );

        let missing = TransferId::new("10000000-0000-4000-8000-00000000ffff").expect("id");
        assert!(matches!(
            fake.drive_transfer(&missing, TransferStep::RetryWait),
            Err(SlskdError::InvalidRequest(_))
        ));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn removing_an_active_transfer_cancels_it_but_a_second_remove_is_needed_to_hide_it() {
        let (fake, _clock) = clocked();
        let peer = PeerUsername::new("peer one").expect("peer");
        let active = enqueue_one(&fake, "peer one", "active.flac").await;
        fake.drive_transfer(
            &active.id,
            TransferStep::Progress {
                bytes_transferred: 10,
            },
        )
        .expect("progress");

        // TransfersController.cs:109-114: TryCancel is asynchronous, Remove matches no row.
        fake.remove_download(&peer, &active.id, true)
            .await
            .expect("first remove");
        let listed = fake.get_downloads(false).await.expect("listed");
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].state, "Completed, Cancelled");
        assert!(!listed[0].removed);

        fake.remove_download(&peer, &active.id, true)
            .await
            .expect("second remove");
        assert!(fake.get_downloads(false).await.expect("hidden").is_empty());
        assert_eq!(fake.get_downloads(true).await.expect("kept").len(), 1);

        // A cancel during slskd's retry wait settles on "Completed, Errored" and keeps the
        // exception of the failed attempt.
        let retrying = enqueue_one(&fake, "peer one", "retrying.flac").await;
        fake.drive_transfer(&retrying.id, TransferStep::State(TransferState::Requested))
            .expect("attempt 1");
        fake.drive_transfer(
            &retrying.id,
            TransferStep::Fail {
                end: TransferEnd::TimedOut,
                exception: "Inactivity timeout".to_string(),
            },
        )
        .expect("flash");
        fake.drive_transfer(&retrying.id, TransferStep::RetryWait)
            .expect("wait");
        fake.remove_download(&peer, &retrying.id, false)
            .await
            .expect("cancel");
        let row = fake.transfer(&retrying.id).expect("lookup").expect("row");
        assert_eq!(row.state, "Completed, Errored");
        assert_eq!(row.exception.as_deref(), Some("Inactivity timeout"));
        assert!(!row.removed);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn restart_errors_unfinished_rows_and_first_login_reenqueues_only_reachable_peers() {
        let (fake, _clock) = clocked();
        let online = enqueue_one(&fake, "online peer", "a.flac").await;
        fake.drive_transfer(
            &online.id,
            TransferStep::Progress {
                bytes_transferred: 400,
            },
        )
        .expect("progress");
        let offline = enqueue_one(&fake, "offline peer", "b.flac").await;
        let finished = enqueue_one(&fake, "online peer", "c.flac").await;
        fake.drive_transfer(
            &finished.id,
            TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
        )
        .expect("succeeded");
        let removed_early = enqueue_one(&fake, "online peer", "d.flac").await;

        fake.simulate_restart().expect("restart");
        assert!(fake
            .ensure_ready()
            .await
            .expect_err("not logged in yet")
            .is_unavailable());
        for id in [&online.id, &offline.id, &removed_early.id] {
            let row = fake.transfer(id).expect("lookup").expect("row");
            assert_eq!(row.state, "Completed, Errored");
            assert_eq!(row.exception.as_deref(), Some("Application shut down"));
            assert!(row.ended_at.is_some());
        }
        let online_row = fake.transfer(&online.id).expect("lookup").expect("row");
        assert_eq!(
            online_row.bytes_transferred, 400,
            "restart keeps saved progress"
        );
        let finished_row = fake.transfer(&finished.id).expect("lookup").expect("row");
        assert_eq!(
            finished_row.state, "Completed, Succeeded",
            "finished rows survive"
        );

        // SoulSync removes one artifact before login: slskd must not re-enqueue it.
        let peer = PeerUsername::new("online peer").expect("peer");
        fake.remove_download(&peer, &removed_early.id, true)
            .await
            .expect("remove");

        let offline_peer = PeerUsername::new("offline peer").expect("peer");
        let count = fake
            .simulate_login_after_restart(&[offline_peer])
            .expect("login");
        assert_eq!(count, 1);
        assert!(fake.ensure_ready().await.is_ok());

        let listed = fake.get_downloads(false).await.expect("listed");
        let fresh: Vec<_> = listed
            .iter()
            .filter(|t| t.filename == online.filename)
            .collect();
        assert_eq!(
            fresh.len(),
            1,
            "one row per (username, filename) after re-enqueue"
        );
        assert_ne!(fresh[0].id, online.id, "re-enqueue mints a new id");
        assert_eq!(fresh[0].state, "Queued, Locally");
        assert_eq!(fresh[0].attempts, 0);
        let old = fake.transfer(&online.id).expect("lookup").expect("old row");
        assert!(old.removed);

        // The offline peer's row stays an unremoved restart artifact and is never retried.
        let stranded = fake.transfer(&offline.id).expect("lookup").expect("row");
        assert_eq!(stranded.state, "Completed, Errored");
        assert!(!stranded.removed);
        assert_eq!(
            fake.simulate_login_after_restart(&[])
                .expect("second login"),
            0,
            "a later login re-enqueues nothing"
        );
    }
}
