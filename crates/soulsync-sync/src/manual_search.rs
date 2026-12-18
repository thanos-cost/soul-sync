//! Manual Soulseek search, peer folder browsing, and download enqueueing
//! (`dashboard/routes/api_search.py`).
//!
//! # Architecture and design choice
//!
//! Two shapes were compared before committing this service.
//!
//! 1. Have `ManualSearchService` own a concrete `HttpSlskd` (or carry a generic `<S: Slskd>`
//!    parameter). Because `EngineShell` restarts the slskd helper across ephemeral loopback ports
//!    and rotated API keys, storing a fixed client forces either interior mutable client swapping
//!    inside `ManualSearchService` or rebuilding the service on every helper restart, and adds
//!    generic sprawl to Tauri command state.
//! 2. Have `ManualSearchService` hold [`SongStore`] and [`SongLifecycle`], and accept
//!    `slskd: &dyn Slskd` on each async call. `EngineShell` builds a short-lived [`crate::slskd::HttpSlskd`]
//!    from the current `ActiveSlskdEndpoint` (or fails immediately with
//!    [`SlskdError::Unavailable`] when the helper is stopped), while unit tests pass
//!    [`crate::slskd::InMemorySlskd`] directly.
//!
//! This module uses shape 2.
//!
//! # Invariants
//!
//! - Zero SQL statements live in this module: all song lookups go through [`SongStore`] and all
//!   enqueue state changes go through [`SongLifecycle::enqueue_manual_file`] and
//!   [`SongLifecycle::enqueue_manual_folder`] (`CODING_STANDARDS.md` rule 1).
//! - No [`soulsync_core::app_db::AppDb`] lock is ever held across an `.await` on [`Slskd`]
//!   (`CODING_STANDARDS.md` rule 3): read song metadata, drop the read lock, run the slskd
//!   request, then commit the status transition in one short transaction.

use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::clock::SystemClock;
use crate::search_strategy::{extract_extension, get_basename, rank_candidates, RankOptions};
use crate::slskd::{
    enqueue_track_file, EnqueueFileRequest, PeerUsername, RemoteDirectory, RemotePath, SearchGate,
    SearchOptions, SearchResponse, Slskd, SlskdError, UnavailableReason, BROWSE_TIMEOUT,
};
use crate::songs::{
    is_allowed_song_transition, ManualEnqueueFile, ManualEnqueueFolder, NewAlbumFile, SearchMode,
    SongError, SongId, SongLifecycle, SongStatus, SongStore, SourceType,
};

/// Compact song header included in [`ManualSearchResponse`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManualSearchSongSummary {
    pub song_id: SongId,
    pub artist: String,
    pub title: String,
    pub status: SongStatus,
    pub source_type: SourceType,
    pub search_mode: SearchMode,
}

/// One ranked search result serialized to match `SearchResultItem` in `webapp/src/types/sync.ts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManualSearchCandidate {
    pub username: PeerUsername,
    pub filename: RemotePath,
    pub basename: String,
    pub folder: String,
    pub directory: String,
    pub size: u64,
    pub size_display: String,
    pub format: String,
    pub bitrate: Option<u32>,
    pub tier: u8,
    pub tier_label: String,
    pub upload_speed: u64,
    pub speed_display: String,
    pub has_free_slot: bool,
}

/// Search candidates grouped by `(username, directory)` in rank order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManualSearchGroup {
    pub username: PeerUsername,
    pub directory: String,
    pub folder: String,
    pub upload_speed: u64,
    pub speed_display: String,
    pub has_free_slot: bool,
    pub best_tier: u8,
    pub files: Vec<ManualSearchCandidate>,
}

/// Full manual search payload matching `SearchResponse` in `webapp/src/types/sync.ts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManualSearchResponse {
    pub song: ManualSearchSongSummary,
    pub query: String,
    pub results: Vec<ManualSearchCandidate>,
    pub groups: Vec<ManualSearchGroup>,
    pub count: usize,
}

/// One file inside a browsed peer directory, matching `PeerFolderFile` in
/// `webapp/src/types/sync.ts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerFolderFileEntry {
    pub filename: RemotePath,
    pub basename: String,
    pub size: u64,
    pub size_display: String,
    pub extension: String,
}

/// Response from [`ManualSearchService::browse_peer_folder`], matching `PeerFolderResponse` in
/// `webapp/src/types/sync.ts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerFolderListing {
    pub song_id: SongId,
    pub username: PeerUsername,
    pub directory: RemoteDirectory,
    pub files: Vec<PeerFolderFileEntry>,
    pub count: usize,
}

/// Validated input for [`ManualSearchService::enqueue_file`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnqueueFileInput {
    pub username: PeerUsername,
    pub filename: RemotePath,
    pub size: NonZeroU64,
}

/// Confirmation returned by [`ManualSearchService::enqueue_file`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnqueueFileResult {
    pub ok: bool,
    pub song_id: SongId,
    pub message: String,
}

/// One validated file inside [`EnqueueFolderInput`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnqueueFolderFileInput {
    pub filename: RemotePath,
    pub size: NonZeroU64,
}

/// Validated input for [`ManualSearchService::enqueue_folder`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnqueueFolderInput {
    pub username: PeerUsername,
    pub files: Vec<EnqueueFolderFileInput>,
}

/// Confirmation returned by [`ManualSearchService::enqueue_folder`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnqueueFolderResult {
    pub ok: bool,
    pub song_id: SongId,
    pub count: usize,
    pub message: String,
}

/// Which manual-search operation slskd rate-limited with HTTP 429.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimitOperation {
    /// `POST /api/v0/searches` (`SearchRequestLimiter`).
    Search,
    /// `POST /api/v0/transfers/downloads/{username}` (`DownloadRequestLimiter`).
    Enqueue,
    /// Any other slskd request returning HTTP 429.
    Request,
}

/// Typed errors returned by [`ManualSearchService`].
#[derive(Debug)]
pub enum ManualSearchError {
    /// Song persistence or lifecycle failure.
    Song(SongError),
    /// slskd search, browse, or enqueue failure (including [`SlskdError::Unavailable`]).
    Slskd(SlskdError),
    /// Requested song does not exist in `songs`.
    SongNotFound(SongId),
    /// Neither `custom_query` nor the song's artist and title produced a non-empty search query.
    EmptyQuery,
    /// Caller supplied invalid input (for example an empty file list on folder enqueue).
    Validation(String),
    /// slskd rate-limited the search or enqueue request (HTTP 429) while staying logged in.
    RateLimited {
        operation: RateLimitOperation,
        retry_after: Option<Duration>,
        detail: String,
    },
}

fn map_slskd_error(err: SlskdError, operation: RateLimitOperation) -> ManualSearchError {
    match err {
        SlskdError::RateLimited {
            retry_after,
            detail,
        } => ManualSearchError::RateLimited {
            operation,
            retry_after,
            detail,
        },
        other => ManualSearchError::Slskd(other),
    }
}

impl From<SongError> for ManualSearchError {
    fn from(source: SongError) -> Self {
        match source {
            SongError::NotFound(song_id) => Self::SongNotFound(song_id),
            other => Self::Song(other),
        }
    }
}

impl From<SlskdError> for ManualSearchError {
    fn from(source: SlskdError) -> Self {
        map_slskd_error(source, RateLimitOperation::Request)
    }
}

impl fmt::Display for ManualSearchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Song(source) => write!(f, "manual search song error: {source}"),
            Self::Slskd(SlskdError::Unavailable { reason, detail }) => {
                let trimmed = detail.trim();
                match reason {
                    UnavailableReason::HelperNotRunning if !trimmed.is_empty() => {
                        write!(f, "slskd is unavailable: {trimmed}")
                    }
                    _ if trimmed.is_empty() => write!(f, "slskd is unavailable: {reason}"),
                    _ => write!(f, "slskd is unavailable: {reason} ({trimmed})"),
                }
            }
            Self::Slskd(source) => write!(f, "{source}"),
            Self::SongNotFound(song_id) => write!(f, "song not found: {song_id}"),
            Self::EmptyQuery => write!(f, "search query must not be empty"),
            Self::Validation(reason) => write!(f, "invalid manual search input: {reason}"),
            Self::RateLimited {
                operation,
                retry_after,
                ..
            } => {
                let subject = match operation {
                    RateLimitOperation::Search => "search requests",
                    RateLimitOperation::Enqueue => "download requests",
                    RateLimitOperation::Request => "requests",
                };
                match retry_after {
                    Some(wait) if !wait.is_zero() => {
                        let secs = wait.as_secs().max(1);
                        let unit = if secs == 1 { "second" } else { "seconds" };
                        write!(
                            f,
                            "Soulseek is rate limiting {subject}. Wait {secs} {unit} and try again."
                        )
                    }
                    _ => write!(
                        f,
                        "Soulseek is rate limiting {subject}. Wait a moment and try again."
                    ),
                }
            }
        }
    }
}

impl Error for ManualSearchError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Song(source) => Some(source),
            Self::Slskd(source) => Some(source),
            Self::SongNotFound(_)
            | Self::EmptyQuery
            | Self::Validation(_)
            | Self::RateLimited { .. } => None,
        }
    }
}

/// Format a byte count to match `dashboard/services.py::format_size`.
fn format_size(size_bytes: u64) -> String {
    let val = size_bytes as f64;
    if size_bytes >= 1_000_000_000 {
        format!("{:.1} GB", val / 1_000_000_000.0)
    } else if size_bytes >= 1_000_000 {
        format!("{:.1} MB", val / 1_000_000.0)
    } else if size_bytes >= 1_000 {
        format!("{:.0} KB", val / 1_000.0)
    } else {
        format!("{size_bytes} B")
    }
}

/// Format an upload speed in bytes per second to match `dashboard/routes/api_search.py`.
fn format_speed(upload_speed: u64) -> String {
    if upload_speed == 0 {
        "\u{2014}".to_string()
    } else {
        format!("{}/s", format_size(upload_speed))
    }
}

/// Split a Soulseek Windows-style path into `(directory, immediate_folder_name)`, matching
/// `dashboard/routes/api_search.py::_split_slskd_parent`.
fn split_slskd_parent(filename: &str) -> (String, String) {
    let norm = filename.replace('/', "\\");
    let Some((directory, _)) = norm.rsplit_once('\\') else {
        return (String::new(), String::new());
    };
    let folder = if directory.is_empty() {
        ""
    } else {
        directory.rsplit('\\').next().unwrap_or("")
    };
    (directory.to_string(), folder.to_string())
}

fn build_search_query(
    artist: &str,
    title: &str,
    custom_query: Option<&str>,
) -> Result<String, ManualSearchError> {
    if let Some(custom) = custom_query.map(str::trim).filter(|q| !q.is_empty()) {
        return Ok(custom.to_string());
    }
    let parts: Vec<&str> = [artist.trim(), title.trim()]
        .into_iter()
        .filter(|part| !part.is_empty())
        .collect();
    if parts.is_empty() {
        return Err(ManualSearchError::EmptyQuery);
    }
    Ok(parts.join(" "))
}

type SharedSearchOutcome = Result<Vec<SearchResponse>, SlskdError>;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FlightKey {
    song_id: SongId,
    query: String,
}

struct InFlightSearch {
    flight_id: u64,
    result_rx: watch::Receiver<Option<SharedSearchOutcome>>,
    #[cfg(test)]
    join_notify: Arc<tokio::sync::Notify>,
}

#[derive(Default)]
struct InFlightTable {
    next_flight_id: u64,
    flights: HashMap<FlightKey, InFlightSearch>,
}

/// Lock the in-flight coordination table, recovering the inner map if poisoned.
///
/// Recovery is sound because every critical section performs only short in-memory `HashMap`
/// lookups, inserts, and removals without awaiting or touching external state; recovering ensures
/// an unexpected panic cannot wedge the table or block later searches.
fn lock_in_flight(mutex: &Mutex<InFlightTable>) -> MutexGuard<'_, InFlightTable> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

struct InFlightLeaderGuard {
    state: Arc<Mutex<InFlightTable>>,
    key: FlightKey,
    flight_id: u64,
    result_tx: Option<watch::Sender<Option<SharedSearchOutcome>>>,
}

impl InFlightLeaderGuard {
    fn clear_slot(&self) {
        let mut guard = lock_in_flight(&self.state);
        let matches_self = guard
            .flights
            .get(&self.key)
            .is_some_and(|active| active.flight_id == self.flight_id);
        if matches_self {
            guard.flights.remove(&self.key);
        }
    }

    fn finish(mut self, outcome: SharedSearchOutcome) {
        // Remove the entry before waking waiters so a caller that immediately starts a follow-up
        // search never joins a completed flight.
        self.clear_slot();
        if let Some(tx) = self.result_tx.take() {
            let _ = tx.send(Some(outcome));
        }
    }
}

impl Drop for InFlightLeaderGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.result_tx.take() {
            self.clear_slot();
            let _ = tx.send(Some(Err(SlskdError::Cancelled)));
        }
    }
}

enum SearchSlot {
    Leader(InFlightLeaderGuard),
    Joined(watch::Receiver<Option<SharedSearchOutcome>>),
}

async fn wait_for_joined_search(
    rx: &mut watch::Receiver<Option<SharedSearchOutcome>>,
) -> SharedSearchOutcome {
    loop {
        if let Some(outcome) = rx.borrow_and_update().clone() {
            return outcome;
        }
        if rx.changed().await.is_err() {
            return rx.borrow().clone().unwrap_or(Err(SlskdError::Cancelled));
        }
    }
}

/// Orchestrator for interactive Soulseek search, peer folder browsing, and manual enqueueing.
///
/// Coordinates overlapping manual searches across all clones of the same service instance:
/// - Requests for the same `(song_id, resolved_query)` join the active search so React
///   `<StrictMode>` mount replay or duplicate opens start one slskd search.
/// - Every other search runs through the shared [`SearchGate`]: one search at a time across
///   manual, pipeline, album, and alternative-peer searches, two starts at least
///   [`crate::pacing::MIN_SEARCH_START_GAP`] apart, and a 429 on start retried after
///   [`crate::pacing::RATE_LIMIT_RETRY_DELAYS`] (honouring `Retry-After` up to
///   [`crate::pacing::RATE_LIMIT_MAX_RETRY_AFTER`]) before reporting
///   [`ManualSearchError::RateLimited`] (pacing contract rows 1, 2 and 10).
///   A manual search opened during a pipeline run waits for the running
///   search.
#[derive(Clone)]
pub struct ManualSearchService {
    song_store: SongStore,
    lifecycle: SongLifecycle,
    in_flight: Arc<Mutex<InFlightTable>>,
    search_gate: SearchGate,
}

impl ManualSearchService {
    /// Construct a [`ManualSearchService`] wired to [`SongStore`] and [`SongLifecycle`], with a
    /// [`SearchGate`] of its own on the system clock. Use [`Self::with_search_gate`] to share the
    /// engine's gate with `Pipeline` and `Transfers`.
    pub fn new(song_store: SongStore, lifecycle: SongLifecycle) -> Self {
        Self::with_search_gate(
            song_store,
            lifecycle,
            SearchGate::new(Arc::new(SystemClock)),
        )
    }

    /// Construct a [`ManualSearchService`] whose searches pass through `search_gate`.
    pub fn with_search_gate(
        song_store: SongStore,
        lifecycle: SongLifecycle,
        search_gate: SearchGate,
    ) -> Self {
        Self {
            song_store,
            lifecycle,
            in_flight: Arc::new(Mutex::new(InFlightTable::default())),
            search_gate,
        }
    }

    #[cfg(test)]
    fn active_join_notify_for(
        &self,
        song_id: &SongId,
        query: &str,
    ) -> Option<Arc<tokio::sync::Notify>> {
        let key = FlightKey {
            song_id: song_id.clone(),
            query: query.to_string(),
        };
        let guard = lock_in_flight(&self.in_flight);
        guard.flights.get(&key).map(|a| Arc::clone(&a.join_notify))
    }

    #[cfg(test)]
    fn in_flight_count(&self) -> usize {
        lock_in_flight(&self.in_flight).flights.len()
    }

    fn acquire_or_join_search(&self, song_id: &SongId, query: &str) -> SearchSlot {
        let mut guard = lock_in_flight(&self.in_flight);

        let key = FlightKey {
            song_id: song_id.clone(),
            query: query.to_string(),
        };

        if let Some(active) = guard.flights.get(&key) {
            let rx = active.result_rx.clone();
            #[cfg(test)]
            active.join_notify.notify_waiters();
            return SearchSlot::Joined(rx);
        }

        guard.next_flight_id = guard.next_flight_id.wrapping_add(1);
        let flight_id = guard.next_flight_id;
        let (result_tx, result_rx) = watch::channel(None);
        guard.flights.insert(
            key.clone(),
            InFlightSearch {
                flight_id,
                result_rx,
                #[cfg(test)]
                join_notify: Arc::new(tokio::sync::Notify::new()),
            },
        );
        SearchSlot::Leader(InFlightLeaderGuard {
            state: Arc::clone(&self.in_flight),
            key,
            flight_id,
            result_tx: Some(result_tx),
        })
    }

    /// Run a manual Soulseek search for `song_id` (using `custom_query` when non-empty, else
    /// `"{artist} {title}"`) and return quality-ranked and peer-grouped candidates.
    pub async fn search_song(
        &self,
        slskd: &dyn Slskd,
        song_id: &SongId,
        custom_query: Option<&str>,
    ) -> Result<ManualSearchResponse, ManualSearchError> {
        let song = self
            .song_store
            .get_song(song_id)?
            .ok_or_else(|| ManualSearchError::SongNotFound(song_id.clone()))?;

        let query = build_search_query(&song.artist, &song.title, custom_query)?;

        // DB read lock is already released before acquiring coordination state or awaiting slskd (rule 3).
        let raw_responses = match self.acquire_or_join_search(song_id, &query) {
            SearchSlot::Leader(leader) => {
                let outcome = self
                    .search_gate
                    .search(slskd, &query, SearchOptions::manual_search())
                    .await;
                leader.finish(outcome.clone());
                outcome.map_err(|err| map_slskd_error(err, RateLimitOperation::Search))?
            }
            SearchSlot::Joined(mut rx) => wait_for_joined_search(&mut rx)
                .await
                .map_err(|err| map_slskd_error(err, RateLimitOperation::Search))?,
        };
        let ranked = rank_candidates(
            &raw_responses,
            &song.artist,
            &song.title,
            RankOptions::manual_search(),
        );

        let mut results = Vec::with_capacity(ranked.len());
        let mut groups: Vec<ManualSearchGroup> = Vec::new();
        let mut group_indices: HashMap<(PeerUsername, String), usize> = HashMap::new();

        for candidate in ranked {
            let (directory, folder) = split_slskd_parent(candidate.filename.as_str());
            let basename = get_basename(candidate.filename.as_str()).to_string();
            let size_display = format_size(candidate.size);
            let speed_display = format_speed(candidate.upload_speed);
            let tier = candidate.tier.as_u8();

            let item = ManualSearchCandidate {
                username: candidate.username,
                filename: candidate.filename,
                basename,
                folder: folder.clone(),
                directory: directory.clone(),
                size: candidate.size,
                size_display,
                format: candidate.format.to_ascii_uppercase(),
                bitrate: candidate.bitrate,
                tier,
                tier_label: candidate.tier.label().to_string(),
                upload_speed: candidate.upload_speed,
                speed_display: speed_display.clone(),
                has_free_slot: candidate.has_free_slot,
            };

            let key = (item.username.clone(), directory);
            if let Some(&idx) = group_indices.get(&key) {
                groups[idx].files.push(item.clone());
            } else {
                let idx = groups.len();
                group_indices.insert(key, idx);
                groups.push(ManualSearchGroup {
                    username: item.username.clone(),
                    directory: item.directory.clone(),
                    folder,
                    upload_speed: item.upload_speed,
                    speed_display,
                    has_free_slot: item.has_free_slot,
                    best_tier: tier,
                    files: vec![item.clone()],
                });
            }
            results.push(item);
        }

        let count = results.len();
        Ok(ManualSearchResponse {
            song: ManualSearchSongSummary {
                song_id: song.source_id,
                artist: song.artist,
                title: song.title,
                status: song.status,
                source_type: song.source_type,
                search_mode: song.search_mode,
            },
            query,
            results,
            groups,
            count,
        })
    }

    /// Browse `directory` on `username` via [`Slskd::browse_directory`] with
    /// [`crate::slskd::BROWSE_TIMEOUT`] and format entries for the UI.
    pub async fn browse_peer_folder(
        &self,
        slskd: &dyn Slskd,
        song_id: &SongId,
        username: &PeerUsername,
        directory: &RemoteDirectory,
    ) -> Result<PeerFolderListing, ManualSearchError> {
        let raw_files = slskd
            .browse_directory(username, directory, BROWSE_TIMEOUT)
            .await?;

        let files: Vec<PeerFolderFileEntry> = raw_files
            .into_iter()
            .map(|file| {
                let basename = get_basename(file.filename.as_str()).to_string();
                let extension = extract_extension(file.filename.as_str(), &file.extension)
                    .trim_start_matches('.')
                    .to_string();
                let size_display = format_size(file.size);
                PeerFolderFileEntry {
                    filename: file.filename,
                    basename,
                    size: file.size,
                    size_display,
                    extension,
                }
            })
            .collect();

        let count = files.len();
        Ok(PeerFolderListing {
            song_id: song_id.clone(),
            username: username.clone(),
            directory: directory.clone(),
            files,
            count,
        })
    }

    /// Enqueue a single remote file on slskd and commit the status update via
    /// [`SongLifecycle::enqueue_manual_file`], preserving `search_mode`.
    pub async fn enqueue_file(
        &self,
        slskd: &dyn Slskd,
        song_id: &SongId,
        input: EnqueueFileInput,
    ) -> Result<EnqueueFileResult, ManualSearchError> {
        let song = self
            .song_store
            .get_song(song_id)?
            .ok_or_else(|| ManualSearchError::SongNotFound(song_id.clone()))?;

        if !is_allowed_song_transition(song.status, SongStatus::Queued) {
            return Err(ManualSearchError::Song(SongError::InvalidTransition {
                song_id: song_id.clone(),
                from: song.status,
                to: SongStatus::Queued,
            }));
        }

        // No AppDb lock is held while contacting slskd (rule 3).
        let size = enqueue_track_file(slskd, &input.username, &input.filename, input.size)
            .await
            .map_err(|err| map_slskd_error(err, RateLimitOperation::Enqueue))?;

        let ext = extract_extension(input.filename.as_str(), "");
        let format = ext
            .strip_prefix('.')
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        self.lifecycle.enqueue_manual_file(
            song_id,
            &ManualEnqueueFile {
                username: input.username,
                filename: input.filename,
                size,
                format,
            },
        )?;

        Ok(EnqueueFileResult {
            ok: true,
            song_id: song_id.clone(),
            message: format!("Queued: {} \u{2014} {}", song.artist, song.title),
        })
    }

    /// Batch-enqueue selected files from a peer folder on slskd and commit the album-mode update
    /// via [`SongLifecycle::enqueue_manual_folder`].
    pub async fn enqueue_folder(
        &self,
        slskd: &dyn Slskd,
        song_id: &SongId,
        input: EnqueueFolderInput,
    ) -> Result<EnqueueFolderResult, ManualSearchError> {
        if input.files.is_empty() {
            return Err(ManualSearchError::Validation(
                "files list must not be empty".to_string(),
            ));
        }

        let song = self
            .song_store
            .get_song(song_id)?
            .ok_or_else(|| ManualSearchError::SongNotFound(song_id.clone()))?;

        if !is_allowed_song_transition(song.status, SongStatus::Downloading) {
            return Err(ManualSearchError::Song(SongError::InvalidTransition {
                song_id: song_id.clone(),
                from: song.status,
                to: SongStatus::Downloading,
            }));
        }

        let requests: Vec<EnqueueFileRequest> = input
            .files
            .iter()
            .map(|f| EnqueueFileRequest {
                filename: f.filename.clone(),
                size: f.size,
            })
            .collect();
        // No AppDb lock is held while contacting slskd (rule 3).
        let _outcome = slskd
            .enqueue(&input.username, &requests)
            .await
            .map_err(|err| map_slskd_error(err, RateLimitOperation::Enqueue))?;

        let album_files: Vec<NewAlbumFile> = input
            .files
            .into_iter()
            .map(|f| {
                let ext = extract_extension(f.filename.as_str(), "")
                    .trim_start_matches('.')
                    .to_string();
                NewAlbumFile {
                    filename: f.filename,
                    size: f.size,
                    extension: ext,
                }
            })
            .collect();

        let count = self.lifecycle.enqueue_manual_folder(
            song_id,
            &ManualEnqueueFolder {
                username: input.username.clone(),
                files: album_files,
            },
        )?;

        Ok(EnqueueFolderResult {
            ok: true,
            song_id: song_id.clone(),
            count,
            message: format!("Queued {count} files from {}", input.username),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;
    use std::sync::Arc;
    use std::time::Duration;

    use rusqlite::params;
    use soulsync_core::app_db::{AppDb, AppDbError};
    use soulsync_core::core_migrations;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::{oneshot, watch};

    use super::*;
    use crate::clock::Clock;
    use crate::migrations::sync_migrations;
    use crate::settings::SlskdApiKey;
    use crate::slskd::{
        BrowseDirectory, BrowseFile, BrowseResponse, EnqueueFileRequest, EnqueueOutcome, HttpSlskd,
        HttpSlskdConfig, InMemorySlskd, SearchFile, SearchOptions, SearchResponse, ServerState,
        SlskdFuture, UnavailableReason,
    };
    use crate::songs::{
        AlbumFileStatus, DeliveryCommitTarget, LibraryFileId, NewSong, QueueTrackSelection,
        SourcePk, StallProgressUpdate,
    };

    struct TestEnv {
        db: Arc<AppDb>,
        store: SongStore,
        lifecycle: SongLifecycle,
        service: ManualSearchService,
        source_pk: SourcePk,
        clock: crate::clock::FakeClock,
    }

    /// A clock whose sleeps move its [`crate::clock::FakeClock`] to the deadline and return at
    /// once, so back-to-back searches through the [`SearchGate`] keep their 2 s start gap in
    /// recorded time without waiting in real time.
    struct SkippingClock(crate::clock::FakeClock);

    impl crate::clock::Clock for SkippingClock {
        fn now_utc(&self) -> chrono::DateTime<chrono::Utc> {
            self.0.now_utc()
        }

        fn sleep_until(
            &self,
            deadline: chrono::DateTime<chrono::Utc>,
        ) -> crate::clock::ClockSleep<'_> {
            self.0.set(deadline);
            Box::pin(async {})
        }
    }

    fn setup_env() -> TestEnv {
        let db = Arc::new(
            AppDb::open_in_memory(&[core_migrations(), sync_migrations()])
                .expect("open in-memory app db"),
        );
        db.transaction(|tx| {
            tx.execute(
                "INSERT INTO sources (id, type, name, folder_name, folder_key, config_json, enabled, date_added)
                 VALUES (1, 'textfile', 'Crate', 'Crate', 'crate', '{\"mode\":\"track\"}', 1, '2026-12-07T00:00:00Z')",
                [],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("seed source");
        let store = SongStore::new(Arc::clone(&db));
        let lifecycle = SongLifecycle::new(store.clone());
        let clock = crate::clock::FakeClock::new(
            chrono::DateTime::parse_from_rfc3339("2026-12-08T10:00:00Z")
                .expect("timestamp")
                .with_timezone(&chrono::Utc),
        );
        let gate = SearchGate::new(Arc::new(SkippingClock(clock.clone())));
        let service = ManualSearchService::with_search_gate(store.clone(), lifecycle.clone(), gate);
        TestEnv {
            db,
            store,
            lifecycle,
            service,
            source_pk: SourcePk::new(1).expect("source pk"),
            clock,
        }
    }

    fn seed_song(
        env: &TestEnv,
        id: &str,
        artist: &str,
        title: &str,
        search_mode: SearchMode,
    ) -> SongId {
        let sid = SongId::new(id).expect("song id");
        env.store
            .add_songs(
                &[NewSong {
                    source_id: sid.clone(),
                    source_type: SourceType::Textfile,
                    search_mode,
                    raw_title: format!("{artist} - {title}"),
                    artist: artist.to_string(),
                    title: title.to_string(),
                    version: None,
                    source_table_id: Some(env.source_pk),
                }],
                Some(env.source_pk),
            )
            .expect("seed song");
        sid
    }

    fn seed_file(db: &AppDb, file_id: i64, abs_path: &str, size_bytes: i64) -> LibraryFileId {
        db.transaction(|tx| {
            tx.execute(
                "INSERT INTO files (file_id, abs_path, inode, size_bytes, mtime_ns, last_seen_at)
                 VALUES (?1, ?2, ?1, ?3, 1, '2026-12-07T00:00:00Z')",
                params![file_id, abs_path, size_bytes],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("seed file");
        LibraryFileId::new(file_id).expect("file id")
    }

    #[tokio::test]
    async fn search_song_ranks_candidates_formats_display_fields_and_groups_by_peer_and_directory()
    {
        let env = setup_env();
        let sid = seed_song(
            &env,
            "tf:radiohead-creep",
            "Radiohead",
            "Creep",
            SearchMode::Track,
        );

        let slskd = InMemorySlskd::new();
        let responses = vec![
            SearchResponse {
                username: PeerUsername::new("mp3_peer").expect("user"),
                token: 1,
                has_free_upload_slot: true,
                upload_speed: 500_000,
                queue_length: 0,
                files: vec![
                    SearchFile {
                        filename: RemotePath::new(r"@@mp3_peer\Mixes\Radiohead - Creep.mp3")
                            .expect("path"),
                        size: 9_600_000,
                        extension: "mp3".to_string(),
                        bit_rate: Some(320),
                        bit_depth: None,
                        sample_rate: Some(44_100),
                        length: Some(238),
                        is_variable_bit_rate: Some(false),
                        code: 1,
                    },
                    // Too small (< 1 MB) -> filtered out by SearchStrategy.
                    SearchFile {
                        filename: RemotePath::new(r"@@mp3_peer\Mixes\preview.mp3").expect("path"),
                        size: 250_000,
                        extension: "mp3".to_string(),
                        bit_rate: Some(320),
                        bit_depth: None,
                        sample_rate: None,
                        length: Some(10),
                        is_variable_bit_rate: None,
                        code: 1,
                    },
                ],
                locked_file_count: 0,
            },
            SearchResponse {
                username: PeerUsername::new("flac_peer").expect("user"),
                token: 2,
                has_free_upload_slot: true,
                upload_speed: 1_250_000,
                queue_length: 0,
                files: vec![
                    // Does not contain artist/title words, but manual search uses require_match=false.
                    SearchFile {
                        filename: RemotePath::new(
                            r"@@flac_peer\Music\Pablo Honey\02 - Bonus Track.flac",
                        )
                        .expect("path"),
                        size: 28_400_000,
                        extension: String::new(),
                        bit_rate: None,
                        bit_depth: Some(16),
                        sample_rate: Some(44_100),
                        length: Some(238),
                        is_variable_bit_rate: None,
                        code: 1,
                    },
                    SearchFile {
                        filename: RemotePath::new(r"@@flac_peer\Music\Pablo Honey\01 - You.wav")
                            .expect("path"),
                        size: 42_000_000,
                        extension: "wav".to_string(),
                        bit_rate: None,
                        bit_depth: Some(16),
                        sample_rate: Some(44_100),
                        length: Some(210),
                        is_variable_bit_rate: None,
                        code: 1,
                    },
                ],
                locked_file_count: 0,
            },
            SearchResponse {
                username: PeerUsername::new("zero_speed_peer").expect("user"),
                token: 3,
                has_free_upload_slot: false,
                upload_speed: 0,
                queue_length: 4,
                files: vec![SearchFile {
                    filename: RemotePath::new("standalone_track.mp3").expect("path"),
                    size: 5_000_000,
                    extension: String::new(),
                    bit_rate: Some(192),
                    bit_depth: None,
                    sample_rate: None,
                    length: Some(200),
                    is_variable_bit_rate: None,
                    code: 1,
                }],
                locked_file_count: 0,
            },
        ];
        slskd
            .set_search_responses("Radiohead Creep", responses)
            .expect("program search");

        let resp = env
            .service
            .search_song(&slskd, &sid, None)
            .await
            .expect("manual search succeeds");

        assert_eq!(resp.query, "Radiohead Creep");
        assert_eq!(resp.song.song_id, sid);
        assert_eq!(resp.song.artist, "Radiohead");
        assert_eq!(resp.song.title, "Creep");
        assert_eq!(resp.song.status, SongStatus::New);
        assert_eq!(resp.song.source_type, SourceType::Textfile);
        assert_eq!(resp.song.search_mode, SearchMode::Track);
        assert_eq!(resp.count, 4);
        assert_eq!(resp.results.len(), 4);

        // Rank order: FLAC (0) -> WAV/Lossless (1) -> MP3 320 (2) -> MP3 192 (3).
        assert_eq!(resp.results[0].format, "FLAC");
        assert_eq!(resp.results[0].tier, 0);
        assert_eq!(resp.results[0].tier_label, "FLAC");
        assert_eq!(resp.results[0].basename, "02 - Bonus Track.flac");
        assert_eq!(resp.results[0].folder, "Pablo Honey");
        assert_eq!(resp.results[0].directory, r"@@flac_peer\Music\Pablo Honey");
        assert_eq!(resp.results[0].size_display, "28.4 MB");
        assert_eq!(resp.results[0].speed_display, "1.2 MB/s");

        assert_eq!(resp.results[1].format, "WAV");
        assert_eq!(resp.results[1].tier, 1);
        assert_eq!(resp.results[1].tier_label, "Lossless");

        assert_eq!(resp.results[2].format, "MP3");
        assert_eq!(resp.results[2].tier, 2);
        assert_eq!(resp.results[2].tier_label, "MP3 320");
        assert_eq!(resp.results[2].speed_display, "500 KB/s");

        assert_eq!(resp.results[3].format, "MP3");
        assert_eq!(resp.results[3].tier, 3);
        assert_eq!(resp.results[3].directory, "");
        assert_eq!(resp.results[3].folder, "");
        assert_eq!(resp.results[3].speed_display, "\u{2014}");

        // Peer groups preserve rank order and merge files sharing (username, directory).
        assert_eq!(resp.groups.len(), 3);
        assert_eq!(resp.groups[0].username.as_str(), "flac_peer");
        assert_eq!(resp.groups[0].directory, r"@@flac_peer\Music\Pablo Honey");
        assert_eq!(resp.groups[0].folder, "Pablo Honey");
        assert_eq!(resp.groups[0].best_tier, 0);
        assert_eq!(resp.groups[0].files.len(), 2);
        assert_eq!(resp.groups[1].username.as_str(), "mp3_peer");
        assert_eq!(resp.groups[1].best_tier, 2);
        assert_eq!(resp.groups[2].username.as_str(), "zero_speed_peer");
        assert_eq!(resp.groups[2].best_tier, 3);

        // Custom query overrides default "{artist} {title}".
        slskd
            .set_search_responses("Pablo Honey FLAC", Vec::new())
            .expect("program custom query");
        let custom_resp = env
            .service
            .search_song(&slskd, &sid, Some("  Pablo Honey FLAC  "))
            .await
            .expect("custom query search");
        assert_eq!(custom_resp.query, "Pablo Honey FLAC");
        assert_eq!(custom_resp.count, 0);
        assert!(custom_resp.results.is_empty());

        // Whitespace-only custom query falls back to "{artist} {title}".
        let fallback_resp = env
            .service
            .search_song(&slskd, &sid, Some("   "))
            .await
            .expect("whitespace custom query falls back");
        assert_eq!(fallback_resp.query, "Radiohead Creep");
        assert_eq!(fallback_resp.count, 4);
    }

    #[tokio::test]
    async fn search_song_returns_unavailable_error_when_slskd_logged_out_or_unreachable_and_validates_inputs(
    ) {
        let env = setup_env();
        let sid = seed_song(&env, "tf:burial", "Burial", "Archangel", SearchMode::Track);

        // Logged out -> typed Unavailable error, never empty list.
        let slskd = InMemorySlskd::new();
        slskd
            .set_server_state(ServerState::disconnected())
            .expect("set disconnected");
        let err = env
            .service
            .search_song(&slskd, &sid, None)
            .await
            .expect_err("logged out slskd must error");
        assert!(matches!(
            err,
            ManualSearchError::Slskd(SlskdError::Unavailable {
                reason: UnavailableReason::LoggedOut { .. },
                ..
            })
        ));

        // Unreachable -> typed Unavailable error, never empty list.
        slskd
            .set_global_error(Some(SlskdError::unavailable(
                UnavailableReason::Unreachable,
                "connection refused",
            )))
            .expect("set outage");
        let err = env
            .service
            .search_song(&slskd, &sid, None)
            .await
            .expect_err("unreachable slskd must error");
        assert!(matches!(
            err,
            ManualSearchError::Slskd(SlskdError::Unavailable {
                reason: UnavailableReason::Unreachable,
                ..
            })
        ));

        // Unknown song -> SongNotFound.
        slskd.set_global_error(None).expect("clear outage");
        slskd
            .set_server_state(ServerState::logged_in())
            .expect("logged in");
        let missing = SongId::new("tf:does-not-exist").expect("id");
        let err = env
            .service
            .search_song(&slskd, &missing, None)
            .await
            .expect_err("unknown song must fail");
        assert!(matches!(err, ManualSearchError::SongNotFound(ref id) if id == &missing));

        // Song with empty artist and title (bypassing add_songs guard via custom query test:
        // seed with whitespace title via direct test check using empty artist & whitespace title).
        let empty_id = SongId::new("tf:blank-meta").expect("id");
        env.db
            .transaction(|tx| {
                tx.execute(
                    "INSERT INTO songs (source_id, source_type, search_mode, raw_title, artist, title, status, date_added, source_table_id)
                     VALUES (?1, 'textfile', 'track', '', '', '', 'new', '2026-12-07T00:00:00Z', 1)",
                    [empty_id.as_str()],
                )?;
                Ok::<_, AppDbError>(())
            })
            .expect("insert blank song");
        let err = env
            .service
            .search_song(&slskd, &empty_id, None)
            .await
            .expect_err("blank query must fail");
        assert!(matches!(err, ManualSearchError::EmptyQuery));
    }

    #[tokio::test]
    async fn browse_peer_folder_formats_entries_and_propagates_unavailable_and_peer_errors() {
        let env = setup_env();
        let sid = seed_song(&env, "tf:browse", "Four Tet", "Baby", SearchMode::Track);
        let peer = PeerUsername::new("crate_peer").expect("peer");
        let dir =
            RemoteDirectory::new(r"@@crate_peer\Music\Four Tet - Sixteen Oceans").expect("dir");

        let slskd = InMemorySlskd::new();
        slskd
            .set_browse_result(
                peer.clone(),
                Ok(BrowseResponse {
                    directories: vec![BrowseDirectory {
                        name: dir.clone(),
                        files: vec![
                            BrowseFile {
                                filename: RemotePath::new("01 - School.flac").expect("f1"),
                                size: 31_400_000,
                                extension: String::new(),
                                bit_rate: None,
                                bit_depth: Some(16),
                                sample_rate: Some(44_100),
                                length: Some(250),
                                is_variable_bit_rate: None,
                            },
                            BrowseFile {
                                filename: RemotePath::new("cover.jpg").expect("f2"),
                                size: 42_500,
                                extension: ".JPG".to_string(),
                                bit_rate: None,
                                bit_depth: None,
                                sample_rate: None,
                                length: None,
                                is_variable_bit_rate: None,
                            },
                        ],
                    }],
                    locked_directory_count: 0,
                }),
            )
            .expect("set browse");

        let listing = env
            .service
            .browse_peer_folder(&slskd, &sid, &peer, &dir)
            .await
            .expect("browse succeeds");
        assert_eq!(listing.song_id, sid);
        assert_eq!(listing.username, peer);
        assert_eq!(listing.directory, dir);
        assert_eq!(listing.count, 2);
        assert_eq!(
            listing.files[0].filename.as_str(),
            r"@@crate_peer\Music\Four Tet - Sixteen Oceans\01 - School.flac"
        );
        assert_eq!(listing.files[0].basename, "01 - School.flac");
        assert_eq!(listing.files[0].size, 31_400_000);
        assert_eq!(listing.files[0].size_display, "31.4 MB");
        assert_eq!(listing.files[0].extension, "flac");
        assert_eq!(listing.files[1].basename, "cover.jpg");
        assert_eq!(listing.files[1].size_display, "42 KB");
        assert_eq!(listing.files[1].extension, "jpg");

        // Offline peer returns PeerNotFound.
        let ghost = PeerUsername::new("offline_peer").expect("ghost");
        let err = env
            .service
            .browse_peer_folder(&slskd, &sid, &ghost, &dir)
            .await
            .expect_err("offline peer must fail");
        assert!(matches!(
            err,
            ManualSearchError::Slskd(SlskdError::PeerNotFound { .. })
        ));

        // Disconnected slskd returns Unavailable.
        slskd
            .set_server_state(ServerState::disconnected())
            .expect("set disconnected");
        let err = env
            .service
            .browse_peer_folder(&slskd, &sid, &peer, &dir)
            .await
            .expect_err("disconnected slskd must fail");
        assert!(matches!(
            err,
            ManualSearchError::Slskd(SlskdError::Unavailable { .. })
        ));
    }

    #[tokio::test]
    async fn enqueue_file_moves_song_through_lifecycle_preserves_search_mode_and_delivery_records()
    {
        let env = setup_env();
        let track_id = seed_song(&env, "tf:track-1", "Burial", "Archangel", SearchMode::Track);
        let fid = seed_file(&env.db, 42, "/dest/Crate/Burial - Archangel.mp3", 9_000_000);

        // Drive track to Delivered with stale stall metadata so we verify delivery records stay
        // intact while stale local_path/stall fields clear.
        env.lifecycle.begin_search(&track_id).expect("begin");
        env.lifecycle
            .mark_queued_from_search(
                &track_id,
                &QueueTrackSelection {
                    username: PeerUsername::new("old_peer").expect("peer"),
                    filename: RemotePath::new(r"@@old_peer\Archangel.mp3").expect("path"),
                    size: std::num::NonZeroU64::new(1_000).expect("size"),
                    format: Some("mp3".to_string()),
                    bitrate: Some(320),
                },
            )
            .expect("queue");
        env.store
            .record_stall_progress(
                &track_id,
                &StallProgressUpdate {
                    stall_check_bytes: Some(1234),
                    stall_check_time: Some("2026-12-07T00:10:00Z".to_string()),
                    stall_active_secs: 600,
                },
            )
            .expect("stall");
        env.lifecycle
            .mark_downloaded(&track_id, Some("/staging/Archangel.mp3"))
            .expect("downloaded");
        let target = DeliveryCommitTarget {
            source_pk: env.source_pk,
            delivered_path: "Crate/Burial - Archangel.mp3".to_string(),
            delivered_file_id: Some(fid),
            delivered_size: Some(9_000_000),
        };
        env.lifecycle
            .mark_delivered(
                &track_id,
                &target.delivered_path,
                std::slice::from_ref(&target),
            )
            .expect("delivered");

        let slskd = InMemorySlskd::new();
        let peer = PeerUsername::new("lossless_peer").expect("peer");
        let filename =
            RemotePath::new(r"@@lossless_peer\Music\Burial - Archangel.flac").expect("path");
        let size = NonZeroU64::new(32_500_000).expect("size");

        let result = env
            .service
            .enqueue_file(
                &slskd,
                &track_id,
                EnqueueFileInput {
                    username: peer.clone(),
                    filename: filename.clone(),
                    size,
                },
            )
            .await
            .expect("enqueue_file succeeds");

        assert!(result.ok);
        assert_eq!(result.song_id, track_id);
        assert_eq!(result.message, "Queued: Burial \u{2014} Archangel");

        let recorded = slskd.recorded_enqueues().expect("enqueues");
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].username, peer);
        assert_eq!(recorded[0].files.len(), 1);
        assert_eq!(recorded[0].files[0].filename, filename);
        assert_eq!(recorded[0].files[0].size, size);

        let updated = env.store.get_song(&track_id).expect("get").expect("exists");
        assert_eq!(updated.status, SongStatus::Queued);
        assert_eq!(updated.search_mode, SearchMode::Track);
        assert_eq!(updated.slsk_username, Some(peer.clone()));
        assert_eq!(updated.selected_filename, Some(filename));
        assert_eq!(updated.selected_format.as_deref(), Some("flac"));
        assert!(updated.date_queued.is_some());
        assert_eq!(updated.date_delivered, None);
        assert_eq!(updated.local_path, None);
        assert_eq!(updated.stall_check_bytes, None);
        assert_eq!(updated.stall_check_time, None);
        assert_eq!(updated.stall_active_secs, 0);
        // Existing delivery records preserved for ADR-0005 file-ID adoption.
        assert_eq!(
            updated.delivered_path.as_deref(),
            Some("Crate/Burial - Archangel.mp3")
        );
        let mems = env.store.get_memberships(&track_id).expect("mems");
        assert_eq!(mems[0].delivered_file_id, Some(fid));
        assert_eq!(mems[0].delivered_size, Some(9_000_000));
        assert!(env.store.get_album_files(&track_id).expect("af").is_empty());

        // Single-file enqueue on an Album song preserves Album mode and appends an album_files row.
        let album_id = seed_song(&env, "tf:album-1", "Burial", "Untrue", SearchMode::Album);
        let album_file =
            RemotePath::new(r"@@lossless_peer\Untrue\01 - Untitled.flac").expect("album path");
        env.service
            .enqueue_file(
                &slskd,
                &album_id,
                EnqueueFileInput {
                    username: peer.clone(),
                    filename: album_file.clone(),
                    size: NonZeroU64::new(12_000_000).expect("size"),
                },
            )
            .await
            .expect("enqueue_file on album");
        let album_song = env.store.get_song(&album_id).expect("get").expect("exists");
        assert_eq!(album_song.status, SongStatus::Queued);
        assert_eq!(album_song.search_mode, SearchMode::Album);
        let album_files = env.store.get_album_files(&album_id).expect("album_files");
        assert_eq!(album_files.len(), 1);
        assert_eq!(album_files[0].filename, album_file);
        assert_eq!(album_files[0].extension, "flac");
        assert_eq!(album_files[0].status, AlbumFileStatus::Queued);
    }

    #[tokio::test]
    async fn enqueue_folder_replaces_album_files_sets_downloading_album_and_validates_inputs() {
        let env = setup_env();
        let sid = seed_song(
            &env,
            "tf:folder-1",
            "Radiohead",
            "OK Computer",
            SearchMode::Track,
        );

        let slskd = InMemorySlskd::new();
        let peer = PeerUsername::new("album_peer").expect("peer");

        // Empty files list fails validation before touching slskd or DB.
        let empty_err = env
            .service
            .enqueue_folder(
                &slskd,
                &sid,
                EnqueueFolderInput {
                    username: peer.clone(),
                    files: Vec::new(),
                },
            )
            .await
            .expect_err("empty files must fail");
        assert!(matches!(empty_err, ManualSearchError::Validation(_)));
        assert!(slskd.recorded_enqueues().expect("enqueues").is_empty());

        // First enqueue converts Track -> Album and transitions New -> Downloading.
        let stale_peer = PeerUsername::new("stale_peer").expect("stale");
        let stale_res = env
            .service
            .enqueue_folder(
                &slskd,
                &sid,
                EnqueueFolderInput {
                    username: stale_peer,
                    files: vec![EnqueueFolderFileInput {
                        filename: RemotePath::new(r"@@stale_peer\Old\00.mp3").expect("stale path"),
                        size: NonZeroU64::new(5_000_000).expect("size"),
                    }],
                },
            )
            .await
            .expect("initial enqueue_folder succeeds");
        assert_eq!(stale_res.count, 1);
        assert_eq!(env.store.get_album_files(&sid).expect("stale af").len(), 1);

        let f1 = RemotePath::new(r"@@album_peer\OK Computer\01 - Airbag.flac").expect("f1");
        let f2 =
            RemotePath::new(r"@@album_peer\OK Computer\02 - Paranoid Android.flac").expect("f2");
        let res = env
            .service
            .enqueue_folder(
                &slskd,
                &sid,
                EnqueueFolderInput {
                    username: peer.clone(),
                    files: vec![
                        EnqueueFolderFileInput {
                            filename: f1.clone(),
                            size: NonZeroU64::new(31_000_000).expect("s1"),
                        },
                        EnqueueFolderFileInput {
                            filename: f2.clone(),
                            size: NonZeroU64::new(45_000_000).expect("s2"),
                        },
                    ],
                },
            )
            .await
            .expect("enqueue_folder replaces stale album_files");

        assert!(res.ok);
        assert_eq!(res.song_id, sid);
        assert_eq!(res.count, 2);
        assert_eq!(res.message, "Queued 2 files from album_peer");

        let recorded = slskd.recorded_enqueues().expect("enqueues");
        assert_eq!(recorded.len(), 2);
        assert_eq!(recorded[1].username, peer);
        assert_eq!(recorded[1].files.len(), 2);

        let song = env.store.get_song(&sid).expect("get").expect("exists");
        assert_eq!(song.status, SongStatus::Downloading);
        assert_eq!(song.search_mode, SearchMode::Album);
        assert_eq!(song.slsk_username, Some(peer.clone()));
        assert_eq!(song.selected_filename, Some(f1.clone()));
        assert!(song.date_queued.is_some());

        let album_files = env.store.get_album_files(&sid).expect("album_files");
        assert_eq!(album_files.len(), 2);
        assert_eq!(album_files[0].filename, f1);
        assert_eq!(album_files[0].extension, "flac");
        assert_eq!(album_files[0].status, AlbumFileStatus::Queued);
        assert_eq!(album_files[1].filename, f2);
        assert_eq!(album_files[1].extension, "flac");
    }

    #[tokio::test]
    async fn slskd_rejection_or_unavailability_on_enqueue_leaves_db_rows_untouched() {
        let env = setup_env();
        let sid = seed_song(&env, "tf:reject-1", "Bicep", "Glue", SearchMode::Track);
        let before = env.store.get_song(&sid).expect("before").expect("exists");

        let slskd = InMemorySlskd::new();
        slskd
            .set_global_error(Some(SlskdError::Rejected {
                status: Some(400),
                detail: "invalid remote path".to_string(),
            }))
            .expect("set rejected");

        let err = env
            .service
            .enqueue_file(
                &slskd,
                &sid,
                EnqueueFileInput {
                    username: PeerUsername::new("peer").expect("peer"),
                    filename: RemotePath::new(r"@@peer\Bicep - Glue.flac").expect("path"),
                    size: NonZeroU64::new(20_000_000).expect("size"),
                },
            )
            .await
            .expect_err("slskd rejection must fail");
        assert!(matches!(
            err,
            ManualSearchError::Slskd(SlskdError::Rejected {
                status: Some(400),
                ..
            })
        ));
        assert_eq!(
            env.store.get_song(&sid).expect("after").expect("exists"),
            before
        );

        slskd
            .set_global_error(Some(SlskdError::unavailable(
                UnavailableReason::HelperNotRunning,
                "stopped",
            )))
            .expect("set unavailable");
        let folder_err = env
            .service
            .enqueue_folder(
                &slskd,
                &sid,
                EnqueueFolderInput {
                    username: PeerUsername::new("peer").expect("peer"),
                    files: vec![EnqueueFolderFileInput {
                        filename: RemotePath::new(r"@@peer\Bicep\01.flac").expect("path"),
                        size: NonZeroU64::new(20_000_000).expect("size"),
                    }],
                },
            )
            .await
            .expect_err("unavailable slskd must fail folder enqueue");
        assert!(matches!(
            folder_err,
            ManualSearchError::Slskd(SlskdError::Unavailable { .. })
        ));
        assert_eq!(
            env.store
                .get_song(&sid)
                .expect("after folder")
                .expect("exists"),
            before
        );
        assert!(env.store.get_album_files(&sid).expect("af").is_empty());

        // Unknown song must not call slskd.enqueue at all.
        slskd.set_global_error(None).expect("clear");
        let unknown = SongId::new("tf:missing-enqueue").expect("id");
        let err = env
            .service
            .enqueue_file(
                &slskd,
                &unknown,
                EnqueueFileInput {
                    username: PeerUsername::new("peer").expect("peer"),
                    filename: RemotePath::new(r"@@peer\track.flac").expect("path"),
                    size: NonZeroU64::new(10_000_000).expect("size"),
                },
            )
            .await
            .expect_err("unknown song must fail");
        assert!(matches!(err, ManualSearchError::SongNotFound(ref id) if id == &unknown));
        assert!(slskd.recorded_enqueues().expect("enqueues").is_empty());

        // Disallowed lifecycle transition (UpgradeQueued -> Queued/Downloading) must fail
        // before calling slskd.enqueue and leave the row untouched.
        let upg_id = seed_song(&env, "tf:upgrade-1", "Bicep", "Apricots", SearchMode::Track);
        env.lifecycle.begin_search(&upg_id).expect("begin");
        env.lifecycle
            .mark_queued_from_search(
                &upg_id,
                &QueueTrackSelection {
                    username: PeerUsername::new("mp3_peer").expect("peer"),
                    filename: RemotePath::new(r"@@mp3_peer\Apricots.mp3").expect("path"),
                    size: std::num::NonZeroU64::new(1_000).expect("size"),
                    format: Some("mp3".to_string()),
                    bitrate: Some(320),
                },
            )
            .expect("queue");
        env.lifecycle
            .mark_downloaded(&upg_id, Some("/staging/Apricots.mp3"))
            .expect("downloaded");
        env.lifecycle
            .queue_upgrade(
                &upg_id,
                &QueueTrackSelection {
                    username: PeerUsername::new("flac_peer").expect("peer"),
                    filename: RemotePath::new(r"@@flac_peer\Apricots.flac").expect("path"),
                    size: std::num::NonZeroU64::new(1_000).expect("size"),
                    format: Some("flac".to_string()),
                    bitrate: None,
                },
            )
            .expect("upgrade_queued");
        let before_upg = env.store.get_song(&upg_id).expect("get").expect("exists");

        let file_disallowed = env
            .service
            .enqueue_file(
                &slskd,
                &upg_id,
                EnqueueFileInput {
                    username: PeerUsername::new("peer").expect("peer"),
                    filename: RemotePath::new(r"@@peer\Apricots.flac").expect("path"),
                    size: NonZeroU64::new(20_000_000).expect("size"),
                },
            )
            .await
            .expect_err("UpgradeQueued -> Queued must be rejected");
        assert!(matches!(
            file_disallowed,
            ManualSearchError::Song(SongError::InvalidTransition {
                from: SongStatus::UpgradeQueued,
                to: SongStatus::Queued,
                ..
            })
        ));
        let folder_disallowed = env
            .service
            .enqueue_folder(
                &slskd,
                &upg_id,
                EnqueueFolderInput {
                    username: PeerUsername::new("peer").expect("peer"),
                    files: vec![EnqueueFolderFileInput {
                        filename: RemotePath::new(r"@@peer\Apricots.flac").expect("path"),
                        size: NonZeroU64::new(20_000_000).expect("size"),
                    }],
                },
            )
            .await
            .expect_err("UpgradeQueued -> Downloading must be rejected");
        assert!(matches!(
            folder_disallowed,
            ManualSearchError::Song(SongError::InvalidTransition {
                from: SongStatus::UpgradeQueued,
                to: SongStatus::Downloading,
                ..
            })
        ));
        assert!(slskd.recorded_enqueues().expect("enqueues").is_empty());
        assert_eq!(
            env.store.get_song(&upg_id).expect("after").expect("exists"),
            before_upg
        );
    }

    #[tokio::test]
    async fn search_song_cancels_cleanly_when_shutdown_watch_fires_mid_search() {
        let env = setup_env();
        let sid = seed_song(&env, "tf:cancel-1", "Four Tet", "Baby", SearchMode::Track);

        // Minimal loopback mock slskd server that accepts POST /api/v0/searches and holds the
        // polling response until cancelled so we exercise real HttpSlskd cancellation through
        // ManualSearchService.
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        let (started_tx, started_rx) = oneshot::channel::<()>();
        let started_slot = Arc::new(std::sync::Mutex::new(Some(started_tx)));

        let server_task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let started_slot = Arc::clone(&started_slot);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if req.starts_with("GET /api/v0/server ") {
                        let body = r#"{"address":"vps.slsknet.org","ipEndPoint":"208.76.170.59:2271","state":"Connected, LoggedIn","isConnected":true,"isConnecting":false,"isLoggedIn":true,"isLoggingIn":false,"isTransitioning":false}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                    } else if req.starts_with("POST /api/v0/searches ") {
                        let body = r#"{"id":"b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301","searchText":"Four Tet Baby","token":1,"startedAt":"2026-12-07T01:00:00Z","state":"InProgress","isComplete":false,"fileCount":0,"lockedFileCount":0,"responseCount":0,"responses":[]}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                        if let Some(tx) = started_slot.lock().expect("started lock").take() {
                            let _ = tx.send(());
                        }
                    } else if req.starts_with("PUT /api/v0/searches/") {
                        let _ = socket
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .await;
                    } else if req.starts_with("DELETE /api/v0/searches/") {
                        let _ = socket
                            .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .await;
                    } else {
                        let body = r#"{"id":"b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301","searchText":"Four Tet Baby","token":1,"startedAt":"2026-12-07T01:00:00Z","state":"InProgress","isComplete":false,"fileCount":0,"lockedFileCount":0,"responseCount":0,"responses":[]}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                    }
                });
            }
        });

        let (cancel_tx, cancel_rx) = watch::channel(false);
        let api_key =
            SlskdApiKey::new("test-slskd-api-key-0123456789abcdef").expect("valid api key");
        let http = HttpSlskd::new(HttpSlskdConfig::new(
            format!("http://{addr}"),
            api_key,
            cancel_rx,
        ))
        .expect("build HttpSlskd");

        let service = env.service.clone();
        let search_sid = sid.clone();
        let search_task =
            tokio::spawn(async move { service.search_song(&http, &search_sid, None).await });

        tokio::time::timeout(Duration::from_secs(5), started_rx)
            .await
            .expect("search started before timeout")
            .expect("started_tx not dropped");

        // Trigger shutdown cancellation while search is waiting on initial_wait / polling.
        cancel_tx.send(true).expect("send cancel");

        let outcome = tokio::time::timeout(Duration::from_secs(5), search_task)
            .await
            .expect("search must abort promptly on cancellation")
            .expect("search task joined");
        assert!(matches!(
            outcome,
            Err(ManualSearchError::Slskd(SlskdError::Cancelled))
        ));

        server_task.abort();
    }

    #[tokio::test]
    async fn app_db_locks_are_never_held_across_slskd_calls() {
        struct LockCheckingSlskd {
            db: Arc<AppDb>,
        }

        impl Slskd for LockCheckingSlskd {
            fn server_state(&self) -> SlskdFuture<'_, ServerState> {
                Box::pin(async { Ok(ServerState::logged_in()) })
            }
            fn ensure_ready(&self) -> SlskdFuture<'_, ServerState> {
                Box::pin(async { Ok(ServerState::logged_in()) })
            }
            fn start_search<'a>(
                &'a self,
                query: &'a str,
                _options: SearchOptions,
            ) -> SlskdFuture<'a, crate::slskd::StartedSearch> {
                let db = Arc::clone(&self.db);
                let query_owned = query.to_string();
                Box::pin(async move {
                    let count: i64 = db
                        .read(|conn| {
                            Ok::<_, AppDbError>(conn.query_row(
                                "SELECT COUNT(*) FROM settings",
                                [],
                                |r| r.get(0),
                            )?)
                        })
                        .expect("read lock must be free during slskd.start_search");
                    assert!(count >= 0);
                    db.transaction(|tx| {
                        tx.execute(
                            "INSERT OR IGNORE INTO settings (key, value) VALUES ('_lock_start_probe', '1')",
                            [],
                        )?;
                        Ok::<_, AppDbError>(())
                    })
                    .expect("writer lock must be free during slskd.start_search");
                    let id = crate::slskd::SearchId::new("00000000-0000-4000-8000-000000000001")?;
                    Ok(crate::slskd::StartedSearch::new(
                        id,
                        query_owned,
                        true,
                        true,
                    ))
                })
            }
            fn finish_search<'a>(
                &'a self,
                _started: crate::slskd::StartedSearch,
                _options: SearchOptions,
            ) -> SlskdFuture<'a, Vec<SearchResponse>> {
                let db = Arc::clone(&self.db);
                Box::pin(async move {
                    let count: i64 = db
                        .read(|conn| {
                            Ok::<_, AppDbError>(conn.query_row(
                                "SELECT COUNT(*) FROM settings",
                                [],
                                |r| r.get(0),
                            )?)
                        })
                        .expect("read lock must be free during slskd.finish_search");
                    assert!(count >= 0);
                    db.transaction(|tx| {
                        tx.execute(
                            "INSERT OR IGNORE INTO settings (key, value) VALUES ('_lock_finish_probe', '1')",
                            [],
                        )?;
                        Ok::<_, AppDbError>(())
                    })
                    .expect("writer lock must be free during slskd.finish_search");
                    Ok(Vec::new())
                })
            }
            fn search<'a>(
                &'a self,
                query: &'a str,
                options: SearchOptions,
            ) -> SlskdFuture<'a, Vec<SearchResponse>> {
                Box::pin(async move {
                    let started = self.start_search(query, options).await?;
                    self.finish_search(started, options).await
                })
            }
            fn delete_search<'a>(
                &'a self,
                _search_id: &'a crate::slskd::SearchId,
            ) -> SlskdFuture<'a, ()> {
                Box::pin(async { Ok(()) })
            }
            fn cleanup_owned_searches(&self) -> SlskdFuture<'_, usize> {
                Box::pin(async { Ok(0) })
            }
            fn browse<'a>(
                &'a self,
                _username: &'a PeerUsername,
                _timeout: Duration,
            ) -> SlskdFuture<'a, BrowseResponse> {
                Box::pin(async { Ok(BrowseResponse::default()) })
            }
            fn browse_directory<'a>(
                &'a self,
                _username: &'a PeerUsername,
                _directory: &'a RemoteDirectory,
                _timeout: Duration,
            ) -> SlskdFuture<'a, Vec<BrowseFile>> {
                let db = Arc::clone(&self.db);
                Box::pin(async move {
                    db.transaction(|tx| {
                        tx.execute(
                            "INSERT OR IGNORE INTO settings (key, value) VALUES ('_browse_probe', '1')",
                            [],
                        )?;
                        Ok::<_, AppDbError>(())
                    })
                    .expect("writer lock must be free during slskd.browse_directory");
                    Ok(Vec::new())
                })
            }
            fn enqueue<'a>(
                &'a self,
                _username: &'a PeerUsername,
                _files: &'a [EnqueueFileRequest],
            ) -> SlskdFuture<'a, EnqueueOutcome> {
                let db = Arc::clone(&self.db);
                Box::pin(async move {
                    db.transaction(|tx| {
                        tx.execute(
                            "INSERT OR IGNORE INTO settings (key, value) VALUES ('_enqueue_probe', '1')",
                            [],
                        )?;
                        Ok::<_, AppDbError>(())
                    })
                    .expect("writer lock must be free during slskd.enqueue");
                    Ok(EnqueueOutcome::default())
                })
            }
            fn get_downloads(
                &self,
                _include_removed: bool,
            ) -> SlskdFuture<'_, Vec<crate::slskd::DownloadTransfer>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn count_active_downloads(&self) -> SlskdFuture<'_, usize> {
                Box::pin(async { Ok(0) })
            }
            fn remove_download<'a>(
                &'a self,
                _username: &'a PeerUsername,
                _transfer_id: &'a crate::slskd::TransferId,
                _remove: bool,
            ) -> SlskdFuture<'a, ()> {
                Box::pin(async { Ok(()) })
            }
        }

        let env = setup_env();
        let sid = seed_song(&env, "tf:lock-1", "Artist", "Title", SearchMode::Track);
        let slskd = LockCheckingSlskd {
            db: Arc::clone(&env.db),
        };

        env.service
            .search_song(&slskd, &sid, None)
            .await
            .expect("search without holding db lock");
        env.service
            .browse_peer_folder(
                &slskd,
                &sid,
                &PeerUsername::new("p").expect("p"),
                &RemoteDirectory::new(r"@@p\dir").expect("d"),
            )
            .await
            .expect("browse without holding db lock");
        env.service
            .enqueue_file(
                &slskd,
                &sid,
                EnqueueFileInput {
                    username: PeerUsername::new("p").expect("p"),
                    filename: RemotePath::new(r"@@p\dir\track.flac").expect("f"),
                    size: NonZeroU64::new(10_000_000).expect("s"),
                },
            )
            .await
            .expect("enqueue_file without holding db lock");
        env.service
            .enqueue_folder(
                &slskd,
                &sid,
                EnqueueFolderInput {
                    username: PeerUsername::new("p").expect("p"),
                    files: vec![EnqueueFolderFileInput {
                        filename: RemotePath::new(r"@@p\dir\01.flac").expect("f"),
                        size: NonZeroU64::new(10_000_000).expect("s"),
                    }],
                },
            )
            .await
            .expect("enqueue_folder without holding db lock");
    }

    fn make_single_file_response(peer: &str, filename: &str, size: u64) -> Vec<SearchResponse> {
        vec![SearchResponse {
            username: PeerUsername::new(peer).expect("peer"),
            token: 11,
            has_free_upload_slot: true,
            upload_speed: 1_500_000,
            queue_length: 0,
            files: vec![SearchFile {
                filename: RemotePath::new(filename).expect("path"),
                size,
                extension: "flac".to_string(),
                bit_rate: None,
                bit_depth: Some(16),
                sample_rate: Some(44_100),
                length: Some(238),
                is_variable_bit_rate: None,
                code: 1,
            }],
            locked_file_count: 0,
        }]
    }

    #[tokio::test]
    async fn overlapping_searches_join_the_same_request_and_queue_other_searches_behind_it() {
        let env = setup_env();
        let song_a = seed_song(
            &env,
            "tf:overlap-a",
            "Radiohead",
            "Creep",
            SearchMode::Track,
        );
        let song_b = seed_song(
            &env,
            "tf:overlap-b",
            "Burial",
            "Archangel",
            SearchMode::Track,
        );
        let song_c = seed_song(
            &env,
            "tf:overlap-c",
            "Radiohead",
            "Creep",
            SearchMode::Track,
        );

        let slskd = Arc::new(InMemorySlskd::new());
        slskd
            .set_search_responses(
                "Radiohead Creep",
                make_single_file_response(
                    "vinyl_peer",
                    r"@@vinyl_peer\Pablo Honey\02 - Creep.flac",
                    28_000_000,
                ),
            )
            .expect("program song a");
        slskd
            .set_search_responses(
                "Radiohead Creep FLAC",
                make_single_file_response(
                    "flac_peer",
                    r"@@flac_peer\Pablo Honey\02 - Creep (24bit).flac",
                    48_000_000,
                ),
            )
            .expect("program song a custom query");
        slskd
            .set_search_responses(
                "Burial Archangel",
                make_single_file_response(
                    "dub_peer",
                    r"@@dub_peer\Untrue\02 - Archangel.flac",
                    29_000_000,
                ),
            )
            .expect("program song b");

        let mut finish_a = slskd
            .pause_search_finish("Radiohead Creep")
            .expect("install finish gate a");

        let service_leader = env.service.clone();
        let slskd_leader = Arc::clone(&slskd);
        let song_a_leader = song_a.clone();
        let leader_task = tokio::spawn(async move {
            service_leader
                .search_song(slskd_leader.as_ref(), &song_a_leader, None)
                .await
        });

        finish_a.wait_entered().await;
        let join_notify = env
            .service
            .active_join_notify_for(&song_a, "Radiohead Creep")
            .expect("active flight present");
        let joined = join_notify.notified();
        tokio::pin!(joined);
        joined.as_mut().enable();

        // 1. Overlapping request for the SAME song and resolved query joins the in-flight search.
        let service_joiner = env.service.clone();
        let slskd_joiner = Arc::clone(&slskd);
        let song_a_joiner = song_a.clone();
        let joiner_task = tokio::spawn(async move {
            service_joiner
                .search_song(
                    slskd_joiner.as_ref(),
                    &song_a_joiner,
                    Some(" Radiohead Creep "),
                )
                .await
        });

        tokio::time::timeout(Duration::from_secs(5), joined)
            .await
            .expect("joiner subscribed to active search");

        // 2. A different song, the same song with a different custom query, and a different
        //    SongId with the same query text each start their own search, and each waits for
        //    Song A's search to finish first (pacing row 1).
        let spawn_search = |song: SongId, custom: Option<&'static str>| {
            let service = env.service.clone();
            let slskd = Arc::clone(&slskd);
            tokio::spawn(async move { service.search_song(slskd.as_ref(), &song, custom).await })
        };
        let song_b_task = spawn_search(song_b.clone(), None);
        let diff_query_task = spawn_search(song_a.clone(), Some("Radiohead Creep FLAC"));
        let song_c_task = spawn_search(song_c.clone(), None);
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            slskd.search_start_attempts().expect("attempts"),
            vec!["Radiohead Creep".to_string()],
            "no other search may start while Song A is in flight"
        );
        assert_eq!(env.service.in_flight_count(), 4);

        // Release Song A -> leader and joiner receive identical Song A results.
        finish_a.release();

        let leader_res = tokio::time::timeout(Duration::from_secs(5), leader_task)
            .await
            .expect("leader finishes")
            .expect("leader task joined")
            .expect("leader search succeeds");
        let joiner_res = tokio::time::timeout(Duration::from_secs(5), joiner_task)
            .await
            .expect("joiner finishes")
            .expect("joiner task joined")
            .expect("joiner search succeeds");

        assert_eq!(leader_res, joiner_res);
        assert_eq!(leader_res.song.song_id, song_a);
        assert_eq!(leader_res.count, 1);
        assert_eq!(leader_res.results[0].basename, "02 - Creep.flac");

        let song_b_res = tokio::time::timeout(Duration::from_secs(5), song_b_task)
            .await
            .expect("song b finishes")
            .expect("song b joined")
            .expect("song b succeeds");
        assert_eq!(song_b_res.song.song_id, song_b);
        assert_eq!(song_b_res.query, "Burial Archangel");
        assert_eq!(song_b_res.count, 1);
        assert_eq!(song_b_res.results[0].basename, "02 - Archangel.flac");

        // The custom query never gets Song A's default-query results.
        let diff_query_res = tokio::time::timeout(Duration::from_secs(5), diff_query_task)
            .await
            .expect("custom query finishes")
            .expect("custom query joined")
            .expect("custom query succeeds");
        assert_eq!(diff_query_res.song.song_id, song_a);
        assert_eq!(diff_query_res.query, "Radiohead Creep FLAC");
        assert_eq!(diff_query_res.count, 1);
        assert_eq!(
            diff_query_res.results[0].basename,
            "02 - Creep (24bit).flac"
        );

        // A different SongId with the same query text does NOT join Song A's flight.
        let song_c_res = tokio::time::timeout(Duration::from_secs(5), song_c_task)
            .await
            .expect("song c finishes")
            .expect("song c joined")
            .expect("song c succeeds");
        assert_eq!(song_c_res.song.song_id, song_c);
        assert_eq!(song_c_res.query, "Radiohead Creep");

        assert_eq!(
            slskd.recorded_searches().expect("recorded searches").len(),
            4
        );
        assert_eq!(slskd.max_concurrent_search_finishes().expect("finishes"), 1);
        assert_eq!(env.service.in_flight_count(), 0);
    }

    #[tokio::test]
    async fn searches_for_different_songs_run_one_at_a_time() {
        let env = setup_env();
        let song_a = seed_song(&env, "tf:ser-a", "Radiohead", "Creep", SearchMode::Track);
        let song_b = seed_song(&env, "tf:ser-b", "Burial", "Archangel", SearchMode::Track);
        let song_c = seed_song(
            &env,
            "tf:ser-c",
            "Portishead",
            "Glory Box",
            SearchMode::Track,
        );

        let slskd = Arc::new(InMemorySlskd::new());
        slskd
            .set_search_responses(
                "Radiohead Creep",
                make_single_file_response("peer_a", r"@@peer_a\01 - Creep.flac", 28_000_000),
            )
            .expect("program a");
        slskd
            .set_search_responses(
                "Burial Archangel",
                make_single_file_response("peer_b", r"@@peer_b\02 - Archangel.flac", 29_000_000),
            )
            .expect("program b");
        slskd
            .set_search_responses(
                "Portishead Glory Box",
                make_single_file_response("peer_c", r"@@peer_c\11 - Glory Box.flac", 31_000_000),
            )
            .expect("program c");

        let mut start_a = slskd
            .pause_search_start("Radiohead Creep")
            .expect("pause start a");
        let mut finish_a = slskd
            .pause_search_finish("Radiohead Creep")
            .expect("pause finish a");
        let mut finish_b = slskd
            .pause_search_finish("Burial Archangel")
            .expect("pause finish b");
        let mut finish_c = slskd
            .pause_search_finish("Portishead Glory Box")
            .expect("pause finish c");

        let task_a = {
            let service = env.service.clone();
            let slskd = Arc::clone(&slskd);
            let sid = song_a.clone();
            tokio::spawn(async move { service.search_song(slskd.as_ref(), &sid, None).await })
        };
        tokio::time::timeout(Duration::from_secs(5), start_a.wait_entered())
            .await
            .expect("song a entered start_search");

        // Launch B and C while A is still inside start_search.
        let task_b = {
            let service = env.service.clone();
            let slskd = Arc::clone(&slskd);
            let sid = song_b.clone();
            tokio::spawn(async move { service.search_song(slskd.as_ref(), &sid, None).await })
        };
        let task_c = {
            let service = env.service.clone();
            let slskd = Arc::clone(&slskd);
            let sid = song_c.clone();
            tokio::spawn(async move { service.search_song(slskd.as_ref(), &sid, None).await })
        };

        // Give B and C a chance to race against A's start request: neither may enter start_search.
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            slskd
                .max_concurrent_search_starts()
                .expect("max concurrent starts"),
            1
        );
        assert_eq!(
            slskd.search_start_attempts().expect("attempts"),
            vec!["Radiohead Creep".to_string()]
        );

        // Release A's start -> A waits for results while B and C still wait for the gate.
        start_a.release();
        tokio::time::timeout(Duration::from_secs(5), finish_a.wait_entered())
            .await
            .expect("a entered finish");
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(slskd.search_start_attempts().expect("attempts").len(), 1);
        assert_eq!(env.service.in_flight_count(), 3);

        finish_a.release();
        let res_a = tokio::time::timeout(Duration::from_secs(5), task_a)
            .await
            .expect("a finishes")
            .expect("a joined")
            .expect("a ok");
        assert_eq!(res_a.song.song_id, song_a);
        assert_eq!(res_a.results[0].basename, "01 - Creep.flac");

        // Exactly one of B and C runs next; the other waits until it finishes.
        let first_is_b = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                () = finish_b.wait_entered() => true,
                () = finish_c.wait_entered() => false,
            }
        })
        .await
        .expect("b or c entered finish");
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(slskd.search_start_attempts().expect("attempts").len(), 2);
        let b = (song_b.clone(), "02 - Archangel.flac");
        let c = (song_c.clone(), "11 - Glory Box.flac");
        let (first, first_song, second_song, mut second_finish, first_task, second_task) =
            if first_is_b {
                (finish_b, b, c, finish_c, task_b, task_c)
            } else {
                (finish_c, c, b, finish_b, task_c, task_b)
            };
        first.release();
        let res_first = tokio::time::timeout(Duration::from_secs(5), first_task)
            .await
            .expect("first of b and c finishes")
            .expect("joined")
            .expect("ok");
        assert_eq!(res_first.song.song_id, first_song.0);
        assert_eq!(res_first.results[0].basename, first_song.1);
        tokio::time::timeout(Duration::from_secs(5), second_finish.wait_entered())
            .await
            .expect("second of b and c entered finish");
        second_finish.release();
        let res_second = tokio::time::timeout(Duration::from_secs(5), second_task)
            .await
            .expect("second of b and c finishes")
            .expect("joined")
            .expect("ok");
        assert_eq!(res_second.song.song_id, second_song.0);
        assert_eq!(res_second.results[0].basename, second_song.1);

        assert_eq!(
            slskd
                .max_concurrent_search_starts()
                .expect("max concurrent starts"),
            1
        );
        assert_eq!(
            slskd
                .max_concurrent_search_finishes()
                .expect("max concurrent finishes"),
            1
        );
        assert_eq!(env.service.in_flight_count(), 0);
    }

    #[tokio::test]
    async fn start_rate_limit_retries_bounded_honours_retry_after_and_reports_persistent_429() {
        let env = setup_env();
        let song_a = seed_song(&env, "tf:retry-a", "Radiohead", "Creep", SearchMode::Track);

        // 1. Transient 429 without Retry-After retries and succeeds.
        let slskd = InMemorySlskd::new();
        slskd
            .set_search_responses(
                "Radiohead Creep",
                make_single_file_response("peer_a", r"@@peer_a\01 - Creep.flac", 28_000_000),
            )
            .expect("program");
        slskd
            .fail_next_search_starts_rate_limited(
                2,
                None,
                "Only one concurrent operation is permitted.",
            )
            .expect("queue transient 429s");

        let res = env
            .service
            .search_song(&slskd, &song_a, None)
            .await
            .expect("transient 429 succeeds after bounded retry");
        assert_eq!(res.count, 1);
        assert_eq!(slskd.search_start_attempts().expect("attempts").len(), 3);
        assert_eq!(slskd.recorded_searches().expect("recorded").len(), 1);
        assert_eq!(env.service.in_flight_count(), 0);

        // 2. Transient 429 WITH a short Retry-After honours the wait and succeeds.
        let slskd_hint = InMemorySlskd::new();
        slskd_hint
            .set_search_responses(
                "Radiohead Creep",
                make_single_file_response("peer_a", r"@@peer_a\01 - Creep.flac", 28_000_000),
            )
            .expect("program");
        slskd_hint
            .fail_next_search_starts_rate_limited(
                1,
                Some(Duration::from_millis(40)),
                "Only one concurrent operation is permitted.",
            )
            .expect("queue hinted 429");
        // The first search started at 10:00:00.200 after two retries (50 ms, 150 ms). This one
        // waits for the 2 s start gap, gets a 429 with Retry-After 40 ms, and starts 40 ms later.
        let res_hint = env
            .service
            .search_song(&slskd_hint, &song_a, None)
            .await
            .expect("hinted 429 succeeds after waiting Retry-After");
        assert_eq!(res_hint.count, 1);
        assert_eq!(
            env.clock.now_utc(),
            chrono::DateTime::parse_from_rfc3339("2026-12-08T10:00:02.240Z")
                .expect("timestamp")
                .with_timezone(&chrono::Utc),
            "expected the start gap and then the Retry-After wait on the gate's clock"
        );
        assert_eq!(
            slskd_hint.search_start_attempts().expect("attempts").len(),
            2
        );
        assert_eq!(env.service.in_flight_count(), 0);

        // 3. Persistent 429 without Retry-After stops after bounded retries and returns RateLimited.
        let slskd_persist = InMemorySlskd::new();
        slskd_persist
            .set_rate_limited(None, "Only one concurrent operation is permitted.")
            .expect("set persistent 429");
        let err = env
            .service
            .search_song(&slskd_persist, &song_a, None)
            .await
            .expect_err("persistent 429 must report RateLimited");
        assert!(matches!(
            err,
            ManualSearchError::RateLimited {
                retry_after: None,
                ..
            }
        ));
        // 4. Long Retry-After (> 2s) does not retry early and surfaces RateLimited with the hint.
        let slskd_long_hint = InMemorySlskd::new();
        slskd_long_hint
            .set_rate_limited(
                Some(Duration::from_secs(5)),
                "Only one concurrent operation is permitted.",
            )
            .expect("set long Retry-After 429");
        let long_err = env
            .service
            .search_song(&slskd_long_hint, &song_a, None)
            .await
            .expect_err("long Retry-After must surface RateLimited immediately");
        assert!(matches!(
            long_err,
            ManualSearchError::RateLimited {
                retry_after: Some(d),
                ..
            } if d == Duration::from_secs(5)
        ));
        assert_eq!(
            slskd_long_hint
                .search_start_attempts()
                .expect("attempts")
                .len(),
            1
        );
        assert_eq!(env.service.in_flight_count(), 0);
    }

    #[tokio::test]
    async fn join_arriving_at_leader_completion_never_hangs_or_leaks_entries() {
        let env = setup_env();
        let song_a = seed_song(&env, "tf:race-a", "Radiohead", "Creep", SearchMode::Track);
        let slskd = Arc::new(InMemorySlskd::new());
        slskd
            .set_search_responses(
                "Radiohead Creep",
                make_single_file_response("peer_a", r"@@peer_a\01 - Creep.flac", 28_000_000),
            )
            .expect("program");

        for _ in 0..30 {
            let mut finish = slskd
                .pause_search_finish("Radiohead Creep")
                .expect("pause finish");
            let t1 = {
                let service = env.service.clone();
                let slskd = Arc::clone(&slskd);
                let sid = song_a.clone();
                tokio::spawn(async move { service.search_song(slskd.as_ref(), &sid, None).await })
            };
            finish.wait_entered().await;
            // Release leader right as the second caller arrives to exercise the boundary race.
            let t2 = {
                let service = env.service.clone();
                let slskd = Arc::clone(&slskd);
                let sid = song_a.clone();
                tokio::spawn(async move { service.search_song(slskd.as_ref(), &sid, None).await })
            };
            finish.release();

            let r1 = tokio::time::timeout(Duration::from_secs(5), t1)
                .await
                .expect("t1 finishes")
                .expect("t1 joined")
                .expect("t1 ok");
            let r2 = tokio::time::timeout(Duration::from_secs(5), t2)
                .await
                .expect("t2 finishes")
                .expect("t2 joined")
                .expect("t2 ok");
            assert_eq!(r1.song.song_id, song_a);
            assert_eq!(r2.song.song_id, song_a);
            assert_eq!(r1.results[0].basename, "01 - Creep.flac");
            assert_eq!(r2.results[0].basename, "01 - Creep.flac");
        }
        assert_eq!(env.service.in_flight_count(), 0);
    }

    #[tokio::test]
    async fn every_search_end_clears_in_flight_entry_for_cancellation_start_error_and_drops() {
        let env = setup_env();
        let song_a = seed_song(&env, "tf:end-a", "Radiohead", "Creep", SearchMode::Track);
        let song_b = seed_song(&env, "tf:end-b", "Burial", "Archangel", SearchMode::Track);

        // 1. Cancellation during finish_search clears entry and unblocks later searches.
        let slskd = Arc::new(InMemorySlskd::new());
        let mut finish_a = slskd
            .pause_search_finish("Radiohead Creep")
            .expect("pause finish");
        let task = {
            let service = env.service.clone();
            let slskd = Arc::clone(&slskd);
            let sid = song_a.clone();
            tokio::spawn(async move { service.search_song(slskd.as_ref(), &sid, None).await })
        };
        finish_a.wait_entered().await;
        slskd
            .set_global_error(Some(SlskdError::Cancelled))
            .expect("inject cancel");
        finish_a.release();
        let cancel_err = task
            .await
            .expect("joined")
            .expect_err("cancelled search errors");
        assert!(matches!(
            cancel_err,
            ManualSearchError::Slskd(SlskdError::Cancelled)
        ));
        assert_eq!(env.service.in_flight_count(), 0);
        slskd.set_global_error(None).expect("clear cancel");

        // 2. Start failure clears entry immediately.
        slskd
            .set_global_error(Some(SlskdError::Rejected {
                status: Some(400),
                detail: "bad query".to_string(),
            }))
            .expect("inject start error");
        let start_err = env
            .service
            .search_song(slskd.as_ref(), &song_a, None)
            .await
            .expect_err("start error");
        assert!(matches!(
            start_err,
            ManualSearchError::Slskd(SlskdError::Rejected { .. })
        ));
        assert_eq!(env.service.in_flight_count(), 0);
        slskd.set_global_error(None).expect("clear start error");

        // 3. Leader dropped while inside start_search frees the SearchGate, clears entry, wakes joiner.
        let mut start_a = slskd
            .pause_search_start("Radiohead Creep")
            .expect("pause start");
        let leader = {
            let service = env.service.clone();
            let slskd = Arc::clone(&slskd);
            let sid = song_a.clone();
            tokio::spawn(async move { service.search_song(slskd.as_ref(), &sid, None).await })
        };
        start_a.wait_entered().await;
        let join_notify = env
            .service
            .active_join_notify_for(&song_a, "Radiohead Creep")
            .expect("active flight present");
        let joined = join_notify.notified();
        tokio::pin!(joined);
        joined.as_mut().enable();
        let joiner = {
            let service = env.service.clone();
            let slskd = Arc::clone(&slskd);
            let sid = song_a.clone();
            tokio::spawn(async move { service.search_song(slskd.as_ref(), &sid, None).await })
        };
        tokio::time::timeout(Duration::from_secs(5), joined)
            .await
            .expect("joiner subscribed");

        leader.abort();
        let _ = leader.await;
        start_a.release();

        let joiner_res = tokio::time::timeout(Duration::from_secs(5), joiner)
            .await
            .expect("joiner wakes on start abort")
            .expect("joiner task joined");
        assert!(matches!(
            joiner_res,
            Err(ManualSearchError::Slskd(SlskdError::Cancelled))
        ));
        assert_eq!(env.service.in_flight_count(), 0);

        // The search gate and the table are both clear, so Song B succeeds at once.
        let b_ok = env
            .service
            .search_song(slskd.as_ref(), &song_b, None)
            .await
            .expect("song b succeeds after aborted start");
        assert_eq!(b_ok.query, "Burial Archangel");
        assert_eq!(env.service.in_flight_count(), 0);

        // 4. Leader dropped while waiting on the SearchGate behind Song A clears its own entry, wakes
        // its joiner with Cancelled, never reaches start_search, and leaves Song A unaffected.
        let mut start_a2 = slskd
            .pause_search_start("Radiohead Creep")
            .expect("pause start a2");
        let task_a = {
            let service = env.service.clone();
            let slskd = Arc::clone(&slskd);
            let sid = song_a.clone();
            tokio::spawn(async move { service.search_song(slskd.as_ref(), &sid, None).await })
        };
        start_a2.wait_entered().await;

        let task_b = {
            let service = env.service.clone();
            let slskd = Arc::clone(&slskd);
            let sid = song_b.clone();
            tokio::spawn(async move { service.search_song(slskd.as_ref(), &sid, None).await })
        };
        // Wait until Song B has registered in the in-flight map (blocked on the SearchGate).
        let b_join_notify = loop {
            if let Some(notify) = env
                .service
                .active_join_notify_for(&song_b, "Burial Archangel")
            {
                break notify;
            }
            tokio::task::yield_now().await;
        };
        let b_joined = b_join_notify.notified();
        tokio::pin!(b_joined);
        b_joined.as_mut().enable();
        let task_b_joiner = {
            let service = env.service.clone();
            let slskd = Arc::clone(&slskd);
            let sid = song_b.clone();
            tokio::spawn(async move { service.search_song(slskd.as_ref(), &sid, None).await })
        };
        tokio::time::timeout(Duration::from_secs(5), b_joined)
            .await
            .expect("song b joiner subscribed");

        let attempts_before_abort = slskd.search_start_attempts().expect("attempts").len();
        task_b.abort();
        let _ = task_b.await;

        let b_joiner_res = tokio::time::timeout(Duration::from_secs(5), task_b_joiner)
            .await
            .expect("song b joiner wakes")
            .expect("song b joiner joined");
        assert!(matches!(
            b_joiner_res,
            Err(ManualSearchError::Slskd(SlskdError::Cancelled))
        ));
        assert_eq!(env.service.in_flight_count(), 1);

        start_a2.release();
        let a_ok = tokio::time::timeout(Duration::from_secs(5), task_a)
            .await
            .expect("song a finishes")
            .expect("song a joined")
            .expect("song a ok");
        assert_eq!(a_ok.query, "Radiohead Creep");
        assert_eq!(
            slskd.search_start_attempts().expect("attempts").len(),
            attempts_before_abort
        );
        assert_eq!(env.service.in_flight_count(), 0);
    }

    #[tokio::test]
    async fn dropped_leader_releases_single_flight_slot_and_unblocks_joined_waiter() {
        let env = setup_env();
        let song_a = seed_song(&env, "tf:drop-a", "Radiohead", "Creep", SearchMode::Track);
        let song_b = seed_song(&env, "tf:drop-b", "Burial", "Archangel", SearchMode::Track);

        let slskd = Arc::new(InMemorySlskd::new());
        let mut gate = slskd.pause_next_search().expect("install pause gate");

        let service_leader = env.service.clone();
        let slskd_leader = Arc::clone(&slskd);
        let song_a_leader = song_a.clone();
        let leader_task = tokio::spawn(async move {
            service_leader
                .search_song(slskd_leader.as_ref(), &song_a_leader, None)
                .await
        });
        gate.wait_entered().await;
        let join_notify = env
            .service
            .active_join_notify_for(&song_a, "Radiohead Creep")
            .expect("active flight present");
        let joined = join_notify.notified();
        tokio::pin!(joined);
        joined.as_mut().enable();

        let service_joiner = env.service.clone();
        let slskd_joiner = Arc::clone(&slskd);
        let song_a_joiner = song_a.clone();
        let joiner_task = tokio::spawn(async move {
            service_joiner
                .search_song(slskd_joiner.as_ref(), &song_a_joiner, None)
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), joined)
            .await
            .expect("joiner subscribed before leader abort");

        // Abort the leader mid-flight; its drop guard must release the slot and unblock the joiner.
        leader_task.abort();
        let _ = leader_task.await;
        gate.release();

        let joiner_outcome = tokio::time::timeout(Duration::from_secs(5), joiner_task)
            .await
            .expect("joiner must not hang when leader aborts")
            .expect("joiner task joined");
        assert!(matches!(
            joiner_outcome,
            Err(ManualSearchError::Slskd(SlskdError::Cancelled))
        ));

        // Slot must not be wedged: a follow-up search for Song B succeeds.
        let follow_up = env
            .service
            .search_song(slskd.as_ref(), &song_b, None)
            .await
            .expect("follow-up search succeeds after dropped leader");
        assert_eq!(follow_up.query, "Burial Archangel");
    }

    #[tokio::test]
    async fn failed_leader_propagates_error_to_joined_waiter_and_releases_slot() {
        let env = setup_env();
        let song_a = seed_song(&env, "tf:fail-a", "Radiohead", "Creep", SearchMode::Track);

        let slskd = Arc::new(InMemorySlskd::new());
        let mut gate = slskd.pause_next_search().expect("install pause gate");

        let service_leader = env.service.clone();
        let slskd_leader = Arc::clone(&slskd);
        let song_a_leader = song_a.clone();
        let leader_task = tokio::spawn(async move {
            service_leader
                .search_song(slskd_leader.as_ref(), &song_a_leader, None)
                .await
        });
        gate.wait_entered().await;
        let join_notify = env
            .service
            .active_join_notify_for(&song_a, "Radiohead Creep")
            .expect("active flight present");
        let joined = join_notify.notified();
        tokio::pin!(joined);
        joined.as_mut().enable();

        let service_joiner = env.service.clone();
        let slskd_joiner = Arc::clone(&slskd);
        let song_a_joiner = song_a.clone();
        let joiner_task = tokio::spawn(async move {
            service_joiner
                .search_song(slskd_joiner.as_ref(), &song_a_joiner, None)
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), joined)
            .await
            .expect("joiner subscribed before leader error");

        // Inject an outage before releasing the paused search.
        slskd
            .set_global_error(Some(SlskdError::unavailable(
                UnavailableReason::Unreachable,
                "connection reset",
            )))
            .expect("inject outage");
        gate.release();

        let leader_err = leader_task
            .await
            .expect("leader joined")
            .expect_err("leader fails");
        let joiner_err = joiner_task
            .await
            .expect("joiner joined")
            .expect_err("joiner receives same error");
        assert!(matches!(
            leader_err,
            ManualSearchError::Slskd(SlskdError::Unavailable {
                reason: UnavailableReason::Unreachable,
                ..
            })
        ));
        assert!(matches!(
            joiner_err,
            ManualSearchError::Slskd(SlskdError::Unavailable {
                reason: UnavailableReason::Unreachable,
                ..
            })
        ));

        // Slot is released: clearing the outage allows the next search to succeed.
        slskd.set_global_error(None).expect("clear outage");
        let recovered = env
            .service
            .search_song(slskd.as_ref(), &song_a, None)
            .await
            .expect("search succeeds after leader error");
        assert_eq!(recovered.query, "Radiohead Creep");
    }

    #[tokio::test]
    async fn overlapping_http_searches_across_separate_clients_run_one_at_a_time_without_429() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        let env = setup_env();
        let song_a = seed_song(&env, "tf:http-a", "Radiohead", "Creep", SearchMode::Track);
        let song_b = seed_song(&env, "tf:http-b", "Burial", "Archangel", SearchMode::Track);

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");

        // Mirror slskd 0.26.2 SearchesController.cs:67,94-129: SearchRequestLimiter is held ONLY
        // across POST /api/v0/searches and released before polling begins.
        let post_count = Arc::new(AtomicUsize::new(0));
        let active_posts = Arc::new(AtomicUsize::new(0));
        let saw_429 = Arc::new(AtomicBool::new(false));
        let song_a_ready = Arc::new(AtomicBool::new(false));

        let post_count_srv = Arc::clone(&post_count);
        let active_posts_srv = Arc::clone(&active_posts);
        let saw_429_srv = Arc::clone(&saw_429);
        let song_a_ready_srv = Arc::clone(&song_a_ready);
        let (post_a_entered_tx, post_a_entered_rx) = oneshot::channel::<()>();
        let post_a_entered_slot = Arc::new(Mutex::new(Some(post_a_entered_tx)));
        let release_post_a = Arc::new(tokio::sync::Notify::new());
        let release_post_a_srv = Arc::clone(&release_post_a);

        let server_task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let post_count = Arc::clone(&post_count_srv);
                let active_posts = Arc::clone(&active_posts_srv);
                let saw_429 = Arc::clone(&saw_429_srv);
                let song_a_ready = Arc::clone(&song_a_ready_srv);
                let post_a_entered_slot = Arc::clone(&post_a_entered_slot);
                let release_post_a = Arc::clone(&release_post_a_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if req.starts_with("GET /api/v0/server ") {
                        let body = r#"{"address":"vps.slsknet.org","ipEndPoint":"208.76.170.59:2271","state":"Connected, LoggedIn","isConnected":true,"isConnecting":false,"isLoggedIn":true,"isLoggingIn":false,"isTransitioning":false}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                    } else if req.starts_with("POST /api/v0/searches ") {
                        if active_posts.fetch_add(1, Ordering::SeqCst) > 0 {
                            active_posts.fetch_sub(1, Ordering::SeqCst);
                            saw_429.store(true, Ordering::SeqCst);
                            let body = r#""Only one concurrent operation is permitted. Wait until the previous request completes""#;
                            let resp = format!(
                                "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            );
                            let _ = socket.write_all(resp.as_bytes()).await;
                            return;
                        }
                        post_count.fetch_add(1, Ordering::SeqCst);
                        let is_song_a = req.contains("Radiohead Creep");
                        let body = if is_song_a {
                            if let Some(tx) = post_a_entered_slot.lock().expect("entered lock").take() {
                                let _ = tx.send(());
                            }
                            release_post_a.notified().await;
                            // Song A starts as InProgress so it stays polling while Song B runs.
                            r#"{"id":"b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301","searchText":"Radiohead Creep","token":1,"startedAt":"2026-12-07T01:00:00Z","state":"InProgress","isComplete":false,"fileCount":0,"lockedFileCount":0,"responseCount":0,"responses":[]}"#
                        } else {
                            // Song B finalizes immediately so it finishes before Song A.
                            r#"{"id":"b7c4f210-6e8a-4d3a-9c52-8e4b7a21c302","searchText":"Burial Archangel","token":2,"startedAt":"2026-12-07T01:00:00Z","endedAt":"2026-12-07T01:00:01Z","state":"Completed, TimedOut","isComplete":true,"fileCount":1,"lockedFileCount":0,"responseCount":1,"responses":[]}"#
                        };
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                        active_posts.fetch_sub(1, Ordering::SeqCst);
                    } else if req.starts_with("GET /api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301?includeResponses=false") {
                        let body = if song_a_ready.load(Ordering::SeqCst) {
                            r#"{"id":"b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301","searchText":"Radiohead Creep","token":1,"startedAt":"2026-12-07T01:00:00Z","endedAt":"2026-12-07T01:00:02Z","state":"Completed, TimedOut","isComplete":true,"fileCount":1,"lockedFileCount":0,"responseCount":1,"responses":[]}"#
                        } else {
                            r#"{"id":"b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301","searchText":"Radiohead Creep","token":1,"startedAt":"2026-12-07T01:00:00Z","state":"InProgress","isComplete":false,"fileCount":0,"lockedFileCount":0,"responseCount":0,"responses":[]}"#
                        };
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                    } else if req.starts_with("GET /api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301/responses") {
                        let body = r#"[{"username":"vinyl_peer","token":1,"hasFreeUploadSlot":true,"uploadSpeed":1250000,"queueLength":0,"lockedFileCount":0,"files":[{"filename":"@@vinyl_peer\\Music\\02 - Creep.flac","size":28000000,"extension":"flac","bitDepth":16,"sampleRate":44100,"length":238,"code":1,"isLocked":false}]}]"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                    } else if req.starts_with("GET /api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c302/responses") {
                        let body = r#"[{"username":"dub_peer","token":2,"hasFreeUploadSlot":true,"uploadSpeed":1500000,"queueLength":0,"lockedFileCount":0,"files":[{"filename":"@@dub_peer\\Untrue\\02 - Archangel.flac","size":29000000,"extension":"flac","bitDepth":16,"sampleRate":44100,"length":238,"code":1,"isLocked":false}]}]"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                    } else if req.starts_with("DELETE /api/v0/searches/") {
                        let _ = socket
                            .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .await;
                    }
                });
            }
        });

        let make_http = || {
            let (_tx, rx) = watch::channel(false);
            let api_key =
                SlskdApiKey::new("test-slskd-api-key-0123456789abcdef").expect("valid key");
            HttpSlskd::new(HttpSlskdConfig::new(format!("http://{addr}"), api_key, rx))
                .expect("build HttpSlskd")
        };

        let http_1 = make_http();
        let http_2 = make_http();
        let http_3 = make_http();

        let service_1 = env.service.clone();
        let song_a_1 = song_a.clone();
        let leader =
            tokio::spawn(async move { service_1.search_song(&http_1, &song_a_1, None).await });

        tokio::time::timeout(Duration::from_secs(5), post_a_entered_rx)
            .await
            .expect("first POST /searches reached server")
            .expect("entered_tx open");

        let join_notify = env
            .service
            .active_join_notify_for(&song_a, "Radiohead Creep")
            .expect("active flight present");
        let joined = join_notify.notified();
        tokio::pin!(joined);
        joined.as_mut().enable();

        // Separate HttpSlskd client for Song A joins the in-flight search.
        let service_2 = env.service.clone();
        let song_a_2 = song_a.clone();
        let joiner =
            tokio::spawn(async move { service_2.search_song(&http_2, &song_a_2, None).await });
        tokio::time::timeout(Duration::from_secs(5), joined)
            .await
            .expect("second client joined active flight");

        // Third client for Song B waits for the whole Song A search (pacing row 1: one search in
        // flight through the SearchGate), so it never overlaps Song A's POST or its polling.
        let service_3 = env.service.clone();
        let song_b_3 = song_b.clone();
        let song_b_task =
            tokio::spawn(async move { service_3.search_song(&http_3, &song_b_3, None).await });

        tokio::time::sleep(Duration::from_millis(20)).await;
        release_post_a.notify_one();
        // Song A is now polling; Song B must still not have sent its POST.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            post_count.load(Ordering::SeqCst),
            1,
            "Song B must wait for Song A's search to finish"
        );
        assert!(!song_b_task.is_finished());

        // Let Song A complete; Song B runs after it.
        song_a_ready.store(true, Ordering::SeqCst);

        let r3 = tokio::time::timeout(Duration::from_secs(10), song_b_task)
            .await
            .expect("song b completes after song a")
            .expect("song b task joined")
            .expect("song b succeeds");
        assert_eq!(r3.song.song_id, song_b);
        assert_eq!(r3.count, 1);
        assert_eq!(r3.results[0].basename, "02 - Archangel.flac");

        let r1 = tokio::time::timeout(Duration::from_secs(10), leader)
            .await
            .expect("leader finishes")
            .expect("leader join")
            .expect("leader ok");
        let r2 = tokio::time::timeout(Duration::from_secs(10), joiner)
            .await
            .expect("joiner finishes")
            .expect("joiner join")
            .expect("joiner ok");
        assert_eq!(r1, r2);
        assert_eq!(r1.count, 1);
        assert_eq!(r1.results[0].basename, "02 - Creep.flac");
        assert!(!saw_429.load(Ordering::SeqCst));
        assert_eq!(post_count.load(Ordering::SeqCst), 2);
        assert_eq!(env.service.in_flight_count(), 0);

        server_task.abort();
    }

    #[tokio::test]
    async fn rate_limited_slskd_surfaces_manual_search_rate_limited_error_never_unavailable() {
        let env = setup_env();
        let sid = seed_song(&env, "tf:rl-1", "Radiohead", "Creep", SearchMode::Track);
        let before = env.store.get_song(&sid).expect("before").expect("exists");

        let slskd = InMemorySlskd::new();
        slskd
            .set_rate_limited(
                Some(Duration::from_secs(5)),
                "Only one concurrent operation is permitted. Wait until the previous request completes",
            )
            .expect("enable rate limit");

        // 1. search_song carries retry_after and formats a plain message without "unavailable".
        let search_err = env
            .service
            .search_song(&slskd, &sid, None)
            .await
            .expect_err("rate-limited search must error");
        assert!(matches!(
            search_err,
            ManualSearchError::RateLimited {
                operation: RateLimitOperation::Search,
                retry_after: Some(d),
                ref detail,
            } if d == Duration::from_secs(5) && detail.contains("Only one concurrent operation")
        ));
        let search_msg = search_err.to_string();
        assert!(
            search_msg.contains("search requests") && search_msg.contains("Wait 5 seconds"),
            "unexpected rate-limit display: {search_msg}"
        );
        assert!(
            !search_msg.to_ascii_lowercase().contains("unavailable")
                && !search_msg.to_ascii_lowercase().contains("already running"),
            "rate-limit display must never say unavailable or already running: {search_msg}"
        );

        // 2. Without Retry-After hint -> enqueue message names download requests, never search or unavailable.
        slskd
            .set_rate_limited(None, "Only two concurrent operations are permitted.")
            .expect("set rate limit without hint");
        let enqueue_file_err = env
            .service
            .enqueue_file(
                &slskd,
                &sid,
                EnqueueFileInput {
                    username: PeerUsername::new("peer").expect("peer"),
                    filename: RemotePath::new(r"@@peer\Creep.flac").expect("path"),
                    size: NonZeroU64::new(20_000_000).expect("size"),
                },
            )
            .await
            .expect_err("rate-limited enqueue_file must error");
        assert!(matches!(
            enqueue_file_err,
            ManualSearchError::RateLimited {
                operation: RateLimitOperation::Enqueue,
                retry_after: None,
                ..
            }
        ));
        let enqueue_msg = enqueue_file_err.to_string();
        assert!(
            enqueue_msg.contains("download requests") && enqueue_msg.contains("Wait a moment"),
            "unexpected enqueue rate-limit display: {enqueue_msg}"
        );
        assert!(
            !enqueue_msg.to_ascii_lowercase().contains("search"),
            "enqueue rate-limit message must not mention a running search: {enqueue_msg}"
        );
        assert!(
            !enqueue_msg.to_ascii_lowercase().contains("unavailable")
                && !enqueue_msg.to_ascii_lowercase().contains("already running"),
            "enqueue rate-limit message must not say unavailable or already running: {enqueue_msg}"
        );

        // 3. enqueue_folder also returns RateLimited with download-request wording and leaves DB untouched.
        let enqueue_folder_err = env
            .service
            .enqueue_folder(
                &slskd,
                &sid,
                EnqueueFolderInput {
                    username: PeerUsername::new("peer").expect("peer"),
                    files: vec![EnqueueFolderFileInput {
                        filename: RemotePath::new(r"@@peer\Album\01.flac").expect("path"),
                        size: NonZeroU64::new(20_000_000).expect("size"),
                    }],
                },
            )
            .await
            .expect_err("rate-limited enqueue_folder must error");
        assert!(matches!(
            enqueue_folder_err,
            ManualSearchError::RateLimited {
                operation: RateLimitOperation::Enqueue,
                ..
            }
        ));
        let folder_msg = enqueue_folder_err.to_string();
        assert!(
            folder_msg.contains("download requests")
                && !folder_msg.to_ascii_lowercase().contains("search"),
            "folder enqueue rate-limit message must name download requests, not search: {folder_msg}"
        );
        assert_eq!(
            env.store.get_song(&sid).expect("after").expect("exists"),
            before
        );
        assert!(env.store.get_album_files(&sid).expect("af").is_empty());

        // 4. Clearing rate limit allows search to succeed immediately.
        slskd.clear_rate_limited().expect("clear rate limit");
        let ok = env
            .service
            .search_song(&slskd, &sid, None)
            .await
            .expect("search recovers after clearing rate limit");
        assert_eq!(ok.query, "Radiohead Creep");
    }

    #[tokio::test]
    async fn poisoned_in_flight_lock_recovers_clears_slot_and_allows_later_searches() {
        let env = setup_env();
        let song_a = seed_song(&env, "tf:poison-a", "Radiohead", "Creep", SearchMode::Track);
        let song_b = seed_song(
            &env,
            "tf:poison-b",
            "Burial",
            "Archangel",
            SearchMode::Track,
        );

        let slskd = Arc::new(InMemorySlskd::new());
        let mut finish_a = slskd
            .pause_search_finish("Radiohead Creep")
            .expect("pause finish a");

        let task_a = {
            let service = env.service.clone();
            let slskd = Arc::clone(&slskd);
            let sid = song_a.clone();
            tokio::spawn(async move { service.search_song(slskd.as_ref(), &sid, None).await })
        };
        finish_a.wait_entered().await;

        // Deliberately poison the internal coordination mutex from another thread.
        let lock_clone = Arc::clone(&env.service.in_flight);
        let _ = std::thread::spawn(move || {
            let _guard = lock_clone.lock();
            panic!("intentional test panic to poison mutex");
        })
        .join();
        assert!(env.service.in_flight.is_poisoned());

        // Finishing Song A must recover from the poisoned lock and clear its entry.
        finish_a.release();
        let a_res = tokio::time::timeout(Duration::from_secs(5), task_a)
            .await
            .expect("song a finishes")
            .expect("song a joined")
            .expect("song a succeeds despite poisoned lock");
        assert_eq!(a_res.query, "Radiohead Creep");
        assert_eq!(env.service.in_flight_count(), 0);

        // Subsequent searches must continue working instead of failing with LockPoisoned.
        let b_res = env
            .service
            .search_song(slskd.as_ref(), &song_b, None)
            .await
            .expect("song b succeeds after poisoned lock recovery");
        assert_eq!(b_res.query, "Burial Archangel");
        assert_eq!(env.service.in_flight_count(), 0);
    }
}
