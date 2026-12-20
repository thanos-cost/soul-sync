//! Deep port for the supervised slskd 0.26.2 helper (`Slskd`, `InMemorySlskd`, `HttpSlskd`).
//!
//! # Architecture and design choice
//!
//! Two shapes were compared before committing this port.
//!
//! 1. Mirror slskd's raw HTTP JSON directly in public types (`UserResponse -> DirectoryResponse ->
//!    Transfer`, untyped `serde_json::Value`, raw `&str` usernames and paths, and `Vec::new()` on
//!    outages). That shape leaks slskd nesting into `SearchStrategy`, `ManualSearch`, `Transfers`,
//!    and `DownloadsPage`, allows callers to confuse peer usernames with remote paths, and lets
//!    outages look like missing tracks.
//! 2. Keep all slskd 0.26.2 wire structs private inside [`http`] (`CODING_STANDARDS.md` rule 6),
//!    brand [`PeerUsername`], [`RemotePath`], [`RemoteDirectory`], [`SearchId`], and
//!    [`TransferId`], flatten download transfers into `Vec<DownloadTransfer>` at the adapter, and
//!    return [`SlskdError::Unavailable`] with a typed [`UnavailableReason`] whenever slskd is
//!    unreachable, stopped, logged out, timed out, or returns 409 (on search start) / 5xx, and
//!    [`SlskdError::RateLimited`] on HTTP 429.
//!
//! This module uses shape 2.
//!
//! # Server state endpoint
//!
//! [`Slskd::server_state`] and [`Slskd::ensure_ready`] query `GET /api/v0/server`, which returns
//! `slskd.ServerState` (`isConnected`, `isLoggedIn`, `isTransitioning`, `state`). `isConnected && isLoggedIn`
//! distinguishes a logged-in slskd from any connecting, logging-in, or retrying state, while the
//! desktop `SlskdSupervisor` polls `GET /api/v0/application` to read `connectionWatchdog` and
//! separate active reconnect backoff from a permanently stopped watchdog.

mod gate;
mod http;
mod login;
mod memory;
mod types;

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

pub use gate::SearchGate;
pub use http::{HttpSlskd, HttpSlskdConfig};
pub(crate) use login::{wait_for_login, LoginChecks};
pub use memory::{InMemorySlskd, RecordedEnqueue, RecordedRemoval, SlskdCall, TransferStep};
pub use types::{
    BrowseDirectory, BrowseFile, BrowseResponse, DownloadTransfer, EnqueueFileRequest,
    EnqueueOutcome, PeerUsername, RemoteDirectory, RemotePath, SearchFile, SearchId, SearchOptions,
    SearchResponse, ServerState, SlskdError, StartedSearch, TransferCategory, TransferId,
    UnavailableReason, BROWSE_TIMEOUT, DEFAULT_INITIAL_WAIT, DEFAULT_MAX_PEER_QUEUE,
    DEFAULT_POLL_INTERVAL, DEFAULT_TIMEOUT,
};

/// Object-safe boxed future returned by [`Slskd`] trait methods.
pub type SlskdFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, SlskdError>> + Send + 'a>>;

/// Port covering every slskd 0.26.2 operation used by the sync engine.
///
/// Object-safe (`&dyn Slskd`) so `SearchStrategy`, `ManualSearch`, and future `Pipeline` and
/// `Transfers` modules accept either [`HttpSlskd`] or [`InMemorySlskd`] without generic sprawl.
pub trait Slskd: Send + Sync {
    /// Fetch `GET /api/v0/server`.
    fn server_state(&self) -> SlskdFuture<'_, ServerState>;

    /// Confirm slskd is reachable and logged in to Soulseek, else return
    /// [`SlskdError::Unavailable`].
    fn ensure_ready(&self) -> SlskdFuture<'_, ServerState>;

    /// Start a search (`POST /api/v0/searches`), returning as soon as slskd accepts the search
    /// and releases its `SearchRequestLimiter`. Sends no readiness check: [`SearchGate`] calls
    /// [`Self::ensure_ready`] before it enters the gate, and slskd answers `409` while logged out
    /// ([`SlskdError::Unavailable`] with [`UnavailableReason::LoggedOut`]). The search ID stays in
    /// this adapter's owned-search registry until a `DELETE` for it succeeds.
    fn start_search<'a>(
        &'a self,
        query: &'a str,
        options: SearchOptions,
    ) -> SlskdFuture<'a, StartedSearch>;

    /// Poll a search started by [`Self::start_search`] to completion (or deadline/cancellation),
    /// fetch its responses, and always clean up the search on slskd (`PUT` if incomplete, then
    /// `DELETE`). When the returned future is dropped before it finishes (engine shutdown, a
    /// cancelled run, sleep), the adapter still stops and deletes the search in the background;
    /// if that fails, the ID stays recorded for [`Self::cleanup_owned_searches`].
    fn finish_search<'a>(
        &'a self,
        started: StartedSearch,
        options: SearchOptions,
    ) -> SlskdFuture<'a, Vec<SearchResponse>>;

    /// Check readiness, then run a search to completion (or deadline/cancellation) and always
    /// clean up the search on slskd (`PUT` if incomplete, then `DELETE`). Engine code searches
    /// through [`SearchGate::search`] instead, which paces every search.
    fn search<'a>(
        &'a self,
        query: &'a str,
        options: SearchOptions,
    ) -> SlskdFuture<'a, Vec<SearchResponse>>;

    /// Delete a single search by ID (`404` tolerated) and remove it from owned tracking.
    fn delete_search<'a>(&'a self, search_id: &'a SearchId) -> SlskdFuture<'a, ()>;

    /// Stop and delete every search this adapter started and has not deleted yet (`PUT` then
    /// `DELETE` each), even after the shutdown signal fired. Returns the number deleted, or the
    /// first error after trying every ID; IDs that failed stay recorded for the next sweep.
    fn cleanup_owned_searches(&self) -> SlskdFuture<'_, usize>;

    /// Browse a peer's public share tree (`GET /api/v0/users/{username}/browse`) and normalize
    /// file paths with [`join_slskd_path`].
    fn browse<'a>(
        &'a self,
        username: &'a PeerUsername,
        timeout: Duration,
    ) -> SlskdFuture<'a, BrowseResponse>;

    /// Browse a peer and return normalized files inside `directory` (matched case-insensitively
    /// without trailing backslashes).
    fn browse_directory<'a>(
        &'a self,
        username: &'a PeerUsername,
        directory: &'a RemoteDirectory,
        timeout: Duration,
    ) -> SlskdFuture<'a, Vec<BrowseFile>>;

    /// Enqueue one or more files from `username` (`POST /api/v0/transfers/downloads/{username}`).
    fn enqueue<'a>(
        &'a self,
        username: &'a PeerUsername,
        files: &'a [EnqueueFileRequest],
    ) -> SlskdFuture<'a, EnqueueOutcome>;

    /// Fetch current download transfers (`GET /api/v0/transfers/downloads?includeRemoved=...`).
    fn get_downloads(&self, include_removed: bool) -> SlskdFuture<'_, Vec<DownloadTransfer>>;

    /// Count non-terminal (`Active` or `Queued`) download transfers.
    fn count_active_downloads(&self) -> SlskdFuture<'_, usize>;

    /// Cancel and optionally remove a download (`DELETE /api/v0/transfers/downloads/{username}/{id}`).
    fn remove_download<'a>(
        &'a self,
        username: &'a PeerUsername,
        transfer_id: &'a TransferId,
        remove: bool,
    ) -> SlskdFuture<'a, ()>;
}

/// Join a Windows-style Soulseek directory and filename without duplicating prefixes or slashes.
///
/// Matches `shared/soulsync_core/slskd_gateway.py::join_slskd_path` exactly:
/// - Returns `filename` unchanged when `directory` is empty.
/// - Strips trailing `\` from `directory` and returns it when `filename` is empty.
/// - Returns `filename` unchanged when it already equals or starts with `<norm_dir>\`
///   (case-insensitively).
/// - Returns `filename` unchanged when `filename` (after stripping leading `\`) already contains
///   an internal `\`.
/// - Otherwise returns `<norm_dir>\<filename without leading \>`.
pub fn join_slskd_path(directory: &str, filename: &str) -> String {
    if directory.is_empty() {
        return filename.to_string();
    }
    let norm_dir = directory.trim_end_matches('\\');
    if filename.is_empty() {
        return norm_dir.to_string();
    }

    let fn_lower = filename.to_lowercase();
    let dir_lower = norm_dir.to_lowercase();
    if fn_lower == dir_lower
        || (fn_lower.starts_with(&dir_lower)
            && fn_lower.as_bytes().get(dir_lower.len()) == Some(&b'\\'))
    {
        return filename.to_string();
    }

    let stripped = filename.trim_start_matches('\\');
    if stripped.contains('\\') {
        return filename.to_string();
    }

    format!("{norm_dir}\\{stripped}")
}

const FAILURE_STATE_KEYWORDS: &[&str] = &[
    "timedout",
    "timed out",
    "rejected",
    "errored",
    "cancelled",
    "canceled",
    "aborted",
    "failed",
];

/// Classify a slskd compound `TransferStates` string into [`TransferCategory`].
///
/// Checks failure keywords (`TimedOut`, `Rejected`, `Errored`, `Cancelled`, `Aborted`, and legacy
/// synonyms) before `Completed` so compound states like `"Completed, TimedOut"` or
/// `"Completed, Rejected"` classify as [`TransferCategory::Failed`], matching slskd 0.26.2
/// and `shared/soulsync_core/slskd_gateway.py`.
pub fn classify_transfer_state(state: &str) -> TransferCategory {
    let normalized = state.trim().to_ascii_lowercase();
    if normalized.is_empty() {
        return TransferCategory::Unknown;
    }
    if FAILURE_STATE_KEYWORDS
        .iter()
        .any(|keyword| normalized.contains(keyword))
    {
        return TransferCategory::Failed;
    }
    if normalized.contains("succeeded") {
        return TransferCategory::Completed;
    }
    if normalized.contains("inprogress")
        || normalized.contains("in progress")
        || normalized.contains("initializing")
    {
        return TransferCategory::Active;
    }
    if normalized.contains("queued") || normalized.contains("requested") || normalized == "none" {
        return TransferCategory::Queued;
    }
    if normalized.contains("completed") {
        return TransferCategory::Completed;
    }
    TransferCategory::Unknown
}

/// Return `true` when `state` classifies as terminal (`Completed` or `Failed`).
pub fn is_terminal_state(state: &str) -> bool {
    classify_transfer_state(state).is_terminal()
}

/// Return `true` when `state` classifies as non-terminal (`Active` or `Queued`).
pub fn is_active_download_state(state: &str) -> bool {
    classify_transfer_state(state).is_active_download()
}

/// Enqueue one track file from `username` and return the size of the transfer the song now
/// waits on.
///
/// slskd answers with the transfer it queued, or skips a file the same peer already has in
/// progress (`"Skipped: Already in progress"`, `DownloadService.cs:401-403`, `:450-455`). A
/// queued file is the song's own transfer, of the size slskd lists for it. A skipped file means
/// the song shares the in-progress transfer: its size is read from slskd's listed row for
/// `(username, filename)`. When slskd lists no such row, or the list cannot be read, the
/// requested size stands.
pub(crate) async fn enqueue_track_file(
    slskd: &dyn Slskd,
    username: &PeerUsername,
    filename: &RemotePath,
    size: std::num::NonZeroU64,
) -> Result<std::num::NonZeroU64, SlskdError> {
    let request = [EnqueueFileRequest {
        filename: filename.clone(),
        size,
    }];
    let outcome = slskd.enqueue(username, &request).await?;
    if let Some(queued) = outcome
        .enqueued
        .iter()
        .find(|row| row.filename == *filename)
    {
        return Ok(std::num::NonZeroU64::new(queued.size).unwrap_or(size));
    }
    if outcome.skipped_count == 0 {
        return Ok(size);
    }
    let shared = match in_progress_download(slskd, username, filename).await {
        Ok(shared) => shared,
        Err(err) => {
            tracing::debug!(peer = %username, cause = %err, "could not read the transfer an enqueue shares");
            return Ok(size);
        }
    };
    Ok(shared
        .and_then(|row| std::num::NonZeroU64::new(row.size))
        .unwrap_or(size))
}

/// The queued or in-progress transfer slskd lists for `(username, filename)`, if any.
pub(crate) async fn in_progress_download(
    slskd: &dyn Slskd,
    username: &PeerUsername,
    filename: &RemotePath,
) -> Result<Option<DownloadTransfer>, SlskdError> {
    Ok(slskd.get_downloads(false).await?.into_iter().find(|row| {
        !row.removed
            && row.username == *username
            && row.filename == *filename
            && is_active_download_state(&row.state)
    }))
}

/// Normalize every file path in a peer browse response with [`join_slskd_path`].
pub(super) fn normalize_browse_response(
    mut browse: BrowseResponse,
) -> Result<BrowseResponse, SlskdError> {
    for directory in &mut browse.directories {
        let dir_name = directory.name.as_str();
        for file in &mut directory.files {
            let joined = join_slskd_path(dir_name, file.filename.as_str());
            file.filename = RemotePath::new(joined)?;
        }
    }
    Ok(browse)
}

/// Find the files inside `directory` in a normalized [`BrowseResponse`], matching case-insensitively
/// without trailing backslashes (matching `slskd_gateway.py::browse_directory`).
pub(super) fn select_browse_directory(
    browse: BrowseResponse,
    directory: &RemoteDirectory,
) -> Vec<BrowseFile> {
    let target = directory.as_str().trim_end_matches('\\').to_lowercase();
    for entry in browse.directories {
        if entry.name.as_str().trim_end_matches('\\').to_lowercase() == target {
            return entry.files;
        }
    }
    Vec::new()
}

/// Validate that a `ServerState` is connected and logged in to Soulseek.
pub(super) fn require_logged_in(state: ServerState) -> Result<ServerState, SlskdError> {
    if state.is_connected && state.is_logged_in {
        Ok(state)
    } else {
        let server_state = state.state;
        Err(SlskdError::unavailable(
            UnavailableReason::LoggedOut {
                server_state: Some(server_state),
            },
            "slskd is not connected and logged in to Soulseek",
        ))
    }
}

/// Derive a parent [`RemoteDirectory`] from a full remote file path when present.
pub(super) fn parent_remote_directory(filename: &RemotePath) -> Option<RemoteDirectory> {
    let (parent, _) = filename.as_str().rsplit_once(['\\', '/'])?;
    let trimmed = parent.trim_end_matches(['\\', '/']);
    if trimmed.is_empty() {
        return None;
    }
    RemoteDirectory::new(trimmed).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn join_slskd_path_matches_python_gateway_cases() {
        assert_eq!(
            join_slskd_path(r"@@peer1\Music\Album", "01 - Track.flac"),
            r"@@peer1\Music\Album\01 - Track.flac"
        );
        assert_eq!(
            join_slskd_path(r"@@peer1\Music\Album\\", r"\01 - Track.flac"),
            r"@@peer1\Music\Album\01 - Track.flac"
        );
        assert_eq!(
            join_slskd_path(
                r"@@peer1\Music\Album",
                r"@@peer1\Music\Album\01 - Track.flac"
            ),
            r"@@peer1\Music\Album\01 - Track.flac"
        );
        // Case-insensitive prefix check preserves original filename casing.
        assert_eq!(
            join_slskd_path(
                r"@@PEER1\MUSIC\ALBUM",
                r"@@peer1\music\album\01 - Track.flac"
            ),
            r"@@peer1\music\album\01 - Track.flac"
        );
        assert_eq!(
            join_slskd_path(r"@@peer1\Music\Album", r"@@peer1\Music\Album"),
            r"@@peer1\Music\Album"
        );
        // Already contains internal backslash (e.g. peer returned a full or nested path).
        assert_eq!(
            join_slskd_path(r"@@peer1\Music\Album", r"CD1\01 - Track.flac"),
            r"CD1\01 - Track.flac"
        );
        assert_eq!(
            join_slskd_path(r"@@peer1\Music\Album", r"\other\path\track.mp3"),
            r"\other\path\track.mp3"
        );
        // Empty inputs.
        assert_eq!(join_slskd_path("", "01 - Track.flac"), "01 - Track.flac");
        assert_eq!(
            join_slskd_path(r"@@peer1\Music\Album\\", ""),
            r"@@peer1\Music\Album"
        );
        assert_eq!(join_slskd_path("", ""), "");
        // Directory prefix that is only a partial segment name must still join.
        assert_eq!(
            join_slskd_path(r"@@peer1\Music\Alb", "Album - 01.flac"),
            r"@@peer1\Music\Alb\Album - 01.flac"
        );
    }

    #[test]
    fn classify_transfer_state_matches_slskd_0_26_2_and_python_gateway() {
        let cases = [
            // Failure keywords MUST win over "Completed".
            ("Completed, TimedOut", TransferCategory::Failed, true, false),
            (
                "Completed, Timed Out",
                TransferCategory::Failed,
                true,
                false,
            ),
            ("Completed, Rejected", TransferCategory::Failed, true, false),
            ("Completed, Errored", TransferCategory::Failed, true, false),
            (
                "Completed, Cancelled",
                TransferCategory::Failed,
                true,
                false,
            ),
            ("Completed, Canceled", TransferCategory::Failed, true, false),
            ("Completed, Aborted", TransferCategory::Failed, true, false),
            ("Failed", TransferCategory::Failed, true, false),
            // Case-insensitivity and surrounding whitespace.
            (
                "  COMPLETED, TIMEDOUT  ",
                TransferCategory::Failed,
                true,
                false,
            ),
            // Completed states.
            (
                "Completed, Succeeded",
                TransferCategory::Completed,
                true,
                false,
            ),
            ("Completed", TransferCategory::Completed, true, false),
            // Active states.
            ("InProgress", TransferCategory::Active, false, true),
            ("In Progress", TransferCategory::Active, false, true),
            ("Initializing", TransferCategory::Active, false, true),
            // Queued states.
            ("Queued, Remotely", TransferCategory::Queued, false, true),
            ("Queued, Locally", TransferCategory::Queued, false, true),
            ("Queued", TransferCategory::Queued, false, true),
            ("Requested", TransferCategory::Queued, false, true),
            ("None", TransferCategory::Queued, false, true),
            // Empty / unrecognized states.
            ("", TransferCategory::Unknown, false, false),
            ("   ", TransferCategory::Unknown, false, false),
            ("SomethingElse", TransferCategory::Unknown, false, false),
            // "None" only matches exact "none", not substrings like "unknown_none".
            ("unknown_none", TransferCategory::Unknown, false, false),
        ];

        for (raw, expected, terminal, active) in cases {
            assert_eq!(classify_transfer_state(raw), expected, "state={raw:?}");
            assert_eq!(is_terminal_state(raw), terminal, "terminal state={raw:?}");
            assert_eq!(
                is_active_download_state(raw),
                active,
                "active state={raw:?}"
            );
        }
    }

    #[test]
    fn slskd_trait_is_object_safe_for_dyn_callers() {
        fn assert_object_safe(_client: &dyn Slskd) {}
        let fake = InMemorySlskd::new();
        assert_object_safe(&fake);
    }
}
