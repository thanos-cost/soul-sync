//! Domain types, branded primitives, and typed errors for the [`super::Slskd`] port.

use std::error::Error;
use std::fmt;
use std::num::NonZeroU64;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::pacing;

/// Default HTTP timeout for one slskd request (`15s`, matching `slskd_gateway.py`). This is the
/// HTTP client timeout, not a search's `searchTimeout`.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(15);

/// HTTP timeout for peer browse requests: pacing row 6, [`pacing::ALBUM_BROWSE_TIMEOUT`].
pub const BROWSE_TIMEOUT: Duration = pacing::ALBUM_BROWSE_TIMEOUT;

/// Search status polling interval: pacing row 9, [`pacing::SEARCH_POLL_INTERVAL`].
pub const DEFAULT_POLL_INTERVAL: Duration = pacing::SEARCH_POLL_INTERVAL;

/// Wait after `POST /api/v0/searches` before the first poll: pacing row 9,
/// [`pacing::SEARCH_FIRST_POLL_DELAY`].
pub const DEFAULT_INITIAL_WAIT: Duration = pacing::SEARCH_FIRST_POLL_DELAY;

/// `maximumPeerQueueLength` requested on search: pacing row 8,
/// [`pacing::SEARCH_MAX_PEER_QUEUE_LENGTH`].
pub const DEFAULT_MAX_PEER_QUEUE: u32 = pacing::SEARCH_MAX_PEER_QUEUE_LENGTH;

/// Validated non-empty Soulseek peer username.
///
/// Preserves internal spaces (for example `"peer one"`), trims outer whitespace, and rejects
/// empty strings or NUL bytes so peer usernames cannot be confused with file paths or song IDs.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PeerUsername(String);

impl PeerUsername {
    /// Validate and wrap a Soulseek peer username.
    pub fn new(raw: impl Into<String>) -> Result<Self, SlskdError> {
        let value = raw.into();
        let trimmed = value.trim();
        if trimmed.is_empty() {
            return Err(SlskdError::InvalidRequest(
                "peer username must not be empty".to_string(),
            ));
        }
        if trimmed.contains('\0') {
            return Err(SlskdError::InvalidRequest(
                "peer username must not contain NUL bytes".to_string(),
            ));
        }
        Ok(Self(trimmed.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for PeerUsername {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Validated non-empty full remote Soulseek file path (typically Windows backslash-separated).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RemotePath(String);

impl RemotePath {
    /// Validate and wrap a full remote file path without stripping significant path characters.
    pub fn new(raw: impl Into<String>) -> Result<Self, SlskdError> {
        let value = raw.into();
        if value.trim().is_empty() {
            return Err(SlskdError::InvalidRequest(
                "remote file path must not be empty".to_string(),
            ));
        }
        if value.contains('\0') {
            return Err(SlskdError::InvalidRequest(
                "remote file path must not contain NUL bytes".to_string(),
            ));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RemotePath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Validated non-empty remote Soulseek directory path.
///
/// Separate from [`RemotePath`] so directory browse arguments cannot be mixed with file paths.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RemoteDirectory(String);

impl RemoteDirectory {
    /// Validate and wrap a remote peer directory path.
    pub fn new(raw: impl Into<String>) -> Result<Self, SlskdError> {
        let value = raw.into();
        if value.trim().is_empty() {
            return Err(SlskdError::InvalidRequest(
                "remote directory path must not be empty".to_string(),
            ));
        }
        if value.contains('\0') {
            return Err(SlskdError::InvalidRequest(
                "remote directory path must not contain NUL bytes".to_string(),
            ));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RemoteDirectory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Validated non-empty slskd search identifier (GUID string returned by `POST /api/v0/searches`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SearchId(String);

impl SearchId {
    pub fn new(raw: impl Into<String>) -> Result<Self, SlskdError> {
        let value = raw.into();
        let trimmed = value.trim();
        if trimmed.is_empty() {
            return Err(SlskdError::InvalidRequest(
                "search ID must not be empty".to_string(),
            ));
        }
        Ok(Self(trimmed.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SearchId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Handle for a slskd search started via [`super::Slskd::start_search`] and waiting to finish via
/// [`super::Slskd::finish_search`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartedSearch {
    id: SearchId,
    query: String,
    is_complete: bool,
    is_finalized: bool,
}

impl StartedSearch {
    /// Construct a started-search handle for [`super::Slskd`] adapter implementations.
    pub fn new(
        id: SearchId,
        query: impl Into<String>,
        is_complete: bool,
        is_finalized: bool,
    ) -> Self {
        Self {
            id,
            query: query.into(),
            is_complete,
            is_finalized,
        }
    }

    /// Return the slskd search identifier.
    pub fn id(&self) -> &SearchId {
        &self.id
    }

    /// Return the query text submitted when starting this search.
    pub fn query(&self) -> &str {
        &self.query
    }

    /// Return `true` when slskd already reported `isComplete == true` on start.
    pub const fn is_complete(&self) -> bool {
        self.is_complete
    }

    /// Return `true` when slskd already reported `endedAt != null` on start.
    pub const fn is_finalized(&self) -> bool {
        self.is_finalized
    }
}

/// Validated non-empty slskd download transfer identifier (GUID string).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TransferId(String);

impl TransferId {
    pub fn new(raw: impl Into<String>) -> Result<Self, SlskdError> {
        let value = raw.into();
        let trimmed = value.trim();
        if trimmed.is_empty() {
            return Err(SlskdError::InvalidRequest(
                "transfer ID must not be empty".to_string(),
            ));
        }
        Ok(Self(trimmed.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TransferId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Specific cause behind [`SlskdError::Unavailable`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnavailableReason {
    /// Built-in engine is disabled or the slskd helper has no active loopback endpoint.
    HelperNotRunning,
    /// Loopback HTTP connection to slskd failed (refused, reset, or socket error).
    Unreachable,
    /// slskd answered, but is not connected and logged in to Soulseek (`isLoggedIn == false` or
    /// HTTP 409 on search start).
    LoggedOut { server_state: Option<String> },
    /// slskd returned HTTP 5xx (which 0.26.2 emits for logged-out browse/enqueue as well as peer
    /// failures).
    HttpStatus(u16),
    /// The HTTP request timed out before slskd responded.
    TimedOut,
}

impl fmt::Display for UnavailableReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::HelperNotRunning => write!(f, "slskd helper is not running"),
            Self::Unreachable => write!(f, "slskd is unreachable"),
            Self::LoggedOut {
                server_state: Some(state),
            } => write!(f, "slskd is not logged in to Soulseek (state: {state})"),
            Self::LoggedOut { server_state: None } => {
                write!(f, "slskd is not logged in to Soulseek")
            }
            Self::HttpStatus(code) => write!(f, "slskd returned HTTP {code}"),
            Self::TimedOut => write!(f, "slskd request timed out"),
        }
    }
}

/// Typed errors returned by [`super::Slskd`] adapters.
///
/// Neither `Display` nor `Debug` ever emits an `X-API-Key` value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlskdError {
    /// slskd is unavailable, not logged in, timed out, or returned 409 (on search start) / 5xx.
    ///
    /// Outages always surface as `Unavailable` and never collapse into empty search results.
    Unavailable {
        reason: UnavailableReason,
        detail: String,
    },
    /// slskd rejected the request with HTTP 429 Too Many Requests while remaining reachable and
    /// logged in (for example concurrent `POST /api/v0/searches` or
    /// `POST /api/v0/transfers/downloads/{username}` calls).
    RateLimited {
        retry_after: Option<Duration>,
        detail: String,
    },
    /// slskd rejected the request with a non-availability client error (HTTP 400, 401, 403, etc.).
    Rejected { status: Option<u16>, detail: String },
    /// A peer was offline or blacklisted (`GET /api/v0/users/{username}/browse` returned 404).
    PeerNotFound {
        username: PeerUsername,
        detail: String,
    },
    /// The operation stopped because the supervisor shutdown signal fired.
    Cancelled,
    /// Caller supplied invalid input before any HTTP request was sent.
    InvalidRequest(String),
    /// slskd returned a response body that did not match the slskd 0.26.2 JSON schema.
    Protocol {
        endpoint: &'static str,
        detail: String,
    },
    /// Constructing the underlying `reqwest::Client` failed.
    ClientInit(String),
    /// An internal adapter mutex was poisoned.
    LockPoisoned,
}

impl SlskdError {
    /// Build a [`SlskdError::Unavailable`] with a concrete [`UnavailableReason`].
    pub fn unavailable(reason: UnavailableReason, detail: impl Into<String>) -> Self {
        Self::Unavailable {
            reason,
            detail: detail.into(),
        }
    }

    /// Build a [`SlskdError::RateLimited`] with an optional `Retry-After` hint.
    pub fn rate_limited(retry_after: Option<Duration>, detail: impl Into<String>) -> Self {
        Self::RateLimited {
            retry_after,
            detail: detail.into(),
        }
    }

    /// Return `true` when this error indicates an unavailable, logged-out, or timed-out slskd.
    pub const fn is_unavailable(&self) -> bool {
        matches!(self, Self::Unavailable { .. })
    }

    /// Return `true` when this error indicates HTTP 429 rate limiting from slskd.
    pub const fn is_rate_limited(&self) -> bool {
        matches!(self, Self::RateLimited { .. })
    }
}

impl fmt::Display for SlskdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable { reason, detail } => {
                if detail.trim().is_empty() {
                    write!(f, "{reason}")
                } else {
                    write!(f, "{reason}: {detail}")
                }
            }
            Self::RateLimited {
                retry_after,
                detail,
            } => {
                let trimmed = detail.trim();
                match (retry_after, trimmed.is_empty()) {
                    (Some(wait), true) => write!(
                        f,
                        "slskd rate limited request (retry after {}s)",
                        wait.as_secs()
                    ),
                    (Some(wait), false) => write!(
                        f,
                        "slskd rate limited request (retry after {}s): {trimmed}",
                        wait.as_secs()
                    ),
                    (None, true) => write!(f, "slskd rate limited request"),
                    (None, false) => write!(f, "slskd rate limited request: {trimmed}"),
                }
            }
            Self::Rejected {
                status: Some(code),
                detail,
            } => write!(f, "slskd rejected request (HTTP {code}): {detail}"),
            Self::Rejected {
                status: None,
                detail,
            } => write!(f, "slskd rejected request: {detail}"),
            Self::PeerNotFound { username, detail } => {
                if detail.trim().is_empty() {
                    write!(f, "peer \"{username}\" is offline or unavailable")
                } else {
                    write!(f, "peer \"{username}\" is offline or unavailable: {detail}")
                }
            }
            Self::Cancelled => write!(f, "slskd request cancelled"),
            Self::InvalidRequest(reason) => write!(f, "invalid slskd request: {reason}"),
            Self::Protocol { endpoint, detail } => {
                write!(f, "unexpected slskd response from {endpoint}: {detail}")
            }
            Self::ClientInit(detail) => {
                write!(f, "failed to initialize slskd HTTP client: {detail}")
            }
            Self::LockPoisoned => write!(f, "slskd adapter lock poisoned"),
        }
    }
}

impl Error for SlskdError {}

/// Parsed `GET /api/v0/server` response matching `slskd.ServerState` in 0.26.2.
///
/// `address` and `ip_end_point` are omitted by slskd when disconnected. `username` is absent
/// from `/api/v0/server` in 0.26.2 and lives only on `/api/v0/application`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerState {
    pub address: Option<String>,
    pub ip_end_point: Option<String>,
    pub state: String,
    pub is_connected: bool,
    pub is_connecting: bool,
    pub is_logged_in: bool,
    pub is_logging_in: bool,
    pub is_transitioning: bool,
}

impl ServerState {
    /// Construct a logged-in server state for tests and defaults.
    pub fn logged_in() -> Self {
        Self {
            address: Some("vps.slsknet.org".to_string()),
            ip_end_point: Some("208.76.170.59:2271".to_string()),
            state: "Connected, LoggedIn".to_string(),
            is_connected: true,
            is_connecting: false,
            is_logged_in: true,
            is_logging_in: false,
            is_transitioning: false,
        }
    }

    /// Construct a disconnected server state for tests.
    pub fn disconnected() -> Self {
        Self {
            address: None,
            ip_end_point: None,
            state: "Disconnected".to_string(),
            is_connected: false,
            is_connecting: false,
            is_logged_in: false,
            is_logging_in: false,
            is_transitioning: false,
        }
    }
}

/// Options controlling a [`super::Slskd::search`] request.
///
/// `timeout` is transmitted to slskd as `searchTimeout` in milliseconds (an inactivity timer in
/// Soulseek.NET 10.0.2 that resets on each accepted peer response).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchOptions {
    pub timeout: Duration,
    pub track_owned: bool,
    pub filter_responses: bool,
    pub max_peer_queue: u32,
    pub min_peer_speed: u32,
    pub initial_wait: Duration,
    pub poll_interval: Duration,
}

impl Default for SearchOptions {
    /// The same as [`SearchOptions::track_search`].
    fn default() -> Self {
        Self::track_search()
    }
}

impl SearchOptions {
    /// Track, upgrade, and alternative-peer searches: pacing rows 7 to 9 with
    /// [`pacing::TRACK_SEARCH_TIMEOUT`].
    pub fn track_search() -> Self {
        Self {
            timeout: pacing::TRACK_SEARCH_TIMEOUT,
            track_owned: true,
            filter_responses: pacing::SEARCH_FILTER_RESPONSES,
            max_peer_queue: pacing::SEARCH_MAX_PEER_QUEUE_LENGTH,
            min_peer_speed: pacing::SEARCH_MIN_PEER_UPLOAD_SPEED,
            initial_wait: pacing::SEARCH_FIRST_POLL_DELAY,
            poll_interval: pacing::SEARCH_POLL_INTERVAL,
        }
    }

    /// Album searches: [`Self::track_search`] with [`pacing::ALBUM_SEARCH_TIMEOUT`].
    pub fn album_search() -> Self {
        Self {
            timeout: pacing::ALBUM_SEARCH_TIMEOUT,
            ..Self::track_search()
        }
    }

    /// Interactive manual searches: [`Self::track_search`] with
    /// [`pacing::MANUAL_SEARCH_TIMEOUT`].
    pub fn manual_search() -> Self {
        Self {
            timeout: pacing::MANUAL_SEARCH_TIMEOUT,
            ..Self::track_search()
        }
    }
}

/// One unlocked file returned inside a peer search response (`slskd.Search.File` in 0.26.2).
///
/// `extension` is frequently empty (`""`) on Soulseek, so ranking falls back to `filename`.
/// `isLocked` is omitted because slskd 0.26.2 always emits `false` even inside `lockedFiles`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchFile {
    pub filename: RemotePath,
    pub size: u64,
    pub extension: String,
    pub bit_rate: Option<u32>,
    pub bit_depth: Option<u32>,
    pub sample_rate: Option<u32>,
    pub length: Option<u32>,
    pub is_variable_bit_rate: Option<bool>,
    pub code: i32,
}

/// One peer response from `GET /api/v0/searches/{id}/responses` (`slskd.Search.Response` in 0.26.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchResponse {
    pub username: PeerUsername,
    pub token: i32,
    pub has_free_upload_slot: bool,
    pub upload_speed: u64,
    pub queue_length: u64,
    pub files: Vec<SearchFile>,
    pub locked_file_count: u32,
}

/// One file returned by `GET /api/v0/users/{username}/browse` (`Soulseek.File` in 0.26.2).
///
/// `filename` is normalized to a full remote path via [`super::join_slskd_path`] by the adapter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrowseFile {
    pub filename: RemotePath,
    pub size: u64,
    pub extension: String,
    pub bit_rate: Option<u32>,
    pub bit_depth: Option<u32>,
    pub sample_rate: Option<u32>,
    pub length: Option<u32>,
    pub is_variable_bit_rate: Option<bool>,
}

/// One public directory inside a peer's share tree (`Soulseek.Directory` in 0.26.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrowseDirectory {
    pub name: RemoteDirectory,
    pub files: Vec<BrowseFile>,
}

/// Parsed response from `GET /api/v0/users/{username}/browse` (`Soulseek.BrowseResponse` in 0.26.2).
///
/// Locked directories are counted in `locked_directory_count` and never queued by SoulSync.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrowseResponse {
    pub directories: Vec<BrowseDirectory>,
    pub locked_directory_count: u32,
}

/// One file item sent to `POST /api/v0/transfers/downloads/{username}`.
///
/// `size` is strictly positive (`NonZeroU64`) because slskd 0.26.2 forwards `0` to Soulseek.NET
/// and aborts the transfer with `TransferSizeMismatchException` (`"Completed, Aborted"`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnqueueFileRequest {
    pub filename: RemotePath,
    pub size: NonZeroU64,
}

/// Result of `POST /api/v0/transfers/downloads/{username}` (`201 Created` in 0.26.2).
///
/// Already-queued files are skipped in `failed` as empty JSON objects `{}` under .NET 10's
/// default `IncludeFields = false`; `skipped_count` records how many entries slskd reported in
/// `failed` without inventing nonexistent error messages.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct EnqueueOutcome {
    pub enqueued: Vec<DownloadTransfer>,
    pub skipped_count: usize,
}

/// High-level classification of a slskd compound `TransferStates` string.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferCategory {
    /// `Initializing` or `InProgress`.
    Active,
    /// `None`, `Requested`, `Queued`, `Queued, Locally`, or `Queued, Remotely`.
    Queued,
    /// `Completed, Succeeded` or bare `Completed`.
    Completed,
    /// Any compound state carrying `TimedOut`, `Rejected`, `Errored`, `Cancelled`, or `Aborted`.
    Failed,
    /// Unrecognized or empty state string.
    Unknown,
}

impl TransferCategory {
    /// Return `true` when the transfer reached a terminal outcome (`Completed` or `Failed`).
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed)
    }

    /// Return `true` when the transfer is still occupying a queue or active slot.
    pub const fn is_active_download(self) -> bool {
        matches!(self, Self::Active | Self::Queued)
    }
}

/// Flattened download transfer entry parsed from `GET /api/v0/transfers/downloads` in 0.26.2.
///
/// Timestamps remain strings because `TransfersDbContext` in slskd 0.26.2 omits the trailing
/// `"Z"` on `requestedAt` and `enqueuedAt` while emitting `"Z"` on `startedAt` and `endedAt`.
/// `stateDescription` is ignored because slskd marks it `[JsonIgnore]`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DownloadTransfer {
    pub id: TransferId,
    pub username: PeerUsername,
    pub directory: Option<RemoteDirectory>,
    pub filename: RemotePath,
    pub size: u64,
    pub state: String,
    pub category: TransferCategory,
    pub requested_at: String,
    pub enqueued_at: Option<String>,
    pub started_at: Option<String>,
    pub ended_at: Option<String>,
    pub bytes_transferred: u64,
    pub bytes_remaining: u64,
    pub average_speed: f64,
    pub percent_complete: f64,
    pub attempts: u32,
    pub removed: bool,
    pub exception: Option<String>,
    pub place_in_queue: Option<u32>,
    pub elapsed_time: Option<String>,
    pub remaining_time: Option<String>,
}
