//! Domain types, constants, and typed errors for [`super`].

use std::error::Error;
use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::settings::EngineSettingsError;
use crate::songs::{SongError, SongId};

/// Default Discogs API v2.0 base URL.
pub const DEFAULT_DISCOGS_BASE_URL: &str = "https://api.discogs.com";

/// Required non-generic RFC 1945 `User-Agent` matching `automator/sources/discogs.py:95` and
/// `dashboard/routes/api_sources.py:664`.
pub const DISCOGS_USER_AGENT: &str = "SoulSync/2.0";

/// Maximum Discogs page size requested by [`super::HttpDiscogsClient`].
pub const DISCOGS_PAGE_SIZE: u32 = 100;

/// Single release fetch timeout matching `dashboard/routes/api_sources.py:666` (10s).
pub const DISCOGS_RELEASE_TIMEOUT: Duration = Duration::from_secs(10);

/// Timeout for collection and wantlist pagination requests.
pub const DISCOGS_LIST_TIMEOUT: Duration = Duration::from_secs(30);

/// Pagination summary returned on Discogs collection and wantlist responses.
///
/// Pagination terminates when `page >= pages`, rather than relying solely on `pagination.urls.next`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiscogsPagination {
    pub page: u32,
    pub pages: u32,
    pub per_page: u32,
    pub items: u64,
}

/// One artist entry on a Discogs release (`basic_information.artists[]`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscogsArtist {
    pub name: String,
}

/// Release summary (`basic_information`) carried on each collection or wantlist entry.
///
/// `unavailable` and `locked` are optional because primary Discogs docs do not confirm them, while
/// `automator/sources/discogs.py`
/// checks both defensively.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiscogsBasicInformation {
    pub id: Option<u64>,
    pub title: Option<String>,
    pub artists: Vec<DiscogsArtist>,
    pub status: Option<String>,
    pub unavailable: Option<bool>,
    pub locked: Option<bool>,
}

/// One item in a Discogs collection (`releases[]`) or wantlist (`wants[]`) page.
///
/// `unavailable`, `locked`, and `status` are optional on both the outer item and
/// `basic_information` so standard Discogs payloads and defensive Python test fixtures parse
/// identically.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiscogsReleaseItem {
    pub id: Option<u64>,
    pub status: Option<String>,
    pub unavailable: Option<bool>,
    pub locked: Option<bool>,
    pub basic_information: Option<DiscogsBasicInformation>,
}

/// One decoded page of Discogs collection or wantlist releases.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiscogsReleasePage {
    pub pagination: DiscogsPagination,
    pub items: Vec<DiscogsReleaseItem>,
    /// Number of per-item JSON entries skipped as malformed at the HTTP adapter boundary so one
    /// bad item never aborts the rest of the page.
    pub malformed_items: usize,
}

/// One raw entry in `GET /releases/{release_id}` `tracklist[]` prior to `type_ == "track"`
/// filtering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscogsReleaseTrackEntry {
    pub position: String,
    pub title: String,
    pub duration: String,
    /// Discogs `type_` discriminator (`"track"`, `"heading"`, `"index"`, or `None`).
    pub track_type: Option<String>,
}

/// Typed subset of `GET /releases/{release_id}` needed by [`super::DiscogsTracklistService`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscogsReleaseDetails {
    pub id: u64,
    pub title: String,
    pub tracklist: Vec<DiscogsReleaseTrackEntry>,
}

/// One filtered Discogs track cached in `songs.tracklist_json` and returned to the frontend
/// (`DiscogsTrack` in `webapp/src/types/sync.ts`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscogsTrack {
    pub position: String,
    pub title: String,
    pub duration: String,
}

/// Cached or freshly fetched Discogs release tracklist matching `TracklistResponse` in
/// `webapp/src/types/sync.ts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TracklistResponse {
    pub artist: String,
    pub tracks: Vec<DiscogsTrack>,
}

/// Typed errors returned by [`super::DiscogsClient`] and [`super::DiscogsTracklistService`].
///
/// Neither `Display` nor `Debug` ever emits a Discogs personal access token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiscogsError {
    /// No Discogs personal access token is configured in [`crate::settings::EngineSettings`].
    MissingCredentials,
    /// Reading `discogs_token` from [`crate::settings::EngineSettings`] failed.
    Settings(String),
    /// Reading or updating the song row via [`crate::songs::SongStore`] failed.
    Song(String),
    /// The requested song does not exist in `songs`.
    SongNotFound(SongId),
    /// The requested song is not a Discogs release (`source_type != Discogs` or missing `"dc:"` prefix).
    NotDiscogsSong(SongId),
    /// Constructing the `reqwest::Client` failed.
    HttpClientBuild(String),
    /// Request to Discogs timed out (sanitized, zero tokens).
    Timeout(String),
    /// Network failure while calling Discogs (sanitized, zero tokens).
    Transport(String),
    /// Discogs rejected the personal access token (HTTP 401, non-retryable).
    Unauthorized { message: String },
    /// Collection or wantlist is private or access was forbidden (HTTP 403, non-retryable).
    Forbidden { message: String },
    /// Username, folder, or release ID was not found (HTTP 404, non-retryable).
    NotFound { message: String },
    /// Discogs rejected an invalid query or parameter (HTTP 422, non-retryable).
    InvalidRequest { message: String },
    /// Discogs 60-second moving window rate limit persisted after retries (HTTP 429).
    RateLimited {
        retry_after_secs: Option<u64>,
        message: String,
    },
    /// Other non-success Discogs HTTP error.
    ApiError { status: u16, message: String },
    /// Discogs response JSON failed typed deserialization.
    InvalidResponse { detail: String },
    /// An internal fake client mutex was poisoned.
    LockPoisoned,
}

impl From<EngineSettingsError> for DiscogsError {
    fn from(source: EngineSettingsError) -> Self {
        Self::Settings(source.to_string())
    }
}

impl From<SongError> for DiscogsError {
    fn from(source: SongError) -> Self {
        Self::Song(source.to_string())
    }
}

impl fmt::Display for DiscogsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingCredentials => {
                write!(
                    f,
                    "Discogs personal access token is not configured in Settings"
                )
            }
            Self::Settings(detail) => write!(f, "Discogs settings error: {detail}"),
            Self::Song(detail) => write!(f, "Discogs song store error: {detail}"),
            Self::SongNotFound(song_id) => write!(f, "song not found: {song_id}"),
            Self::NotDiscogsSong(song_id) => {
                write!(
                    f,
                    "tracklist is only available for Discogs albums: {song_id}"
                )
            }
            Self::HttpClientBuild(detail) => {
                write!(f, "failed to build Discogs HTTP client: {detail}")
            }
            Self::Timeout(detail) => write!(f, "Discogs request timed out: {detail}"),
            Self::Transport(detail) => write!(f, "Discogs request failed: {detail}"),
            Self::Unauthorized { message } => {
                write!(f, "Discogs authentication failed: {message}")
            }
            Self::Forbidden { message } => write!(f, "Discogs access forbidden: {message}"),
            Self::NotFound { message } => write!(f, "Discogs resource not found: {message}"),
            Self::InvalidRequest { message } => write!(f, "invalid Discogs request: {message}"),
            Self::RateLimited { message, .. } => {
                write!(f, "Discogs rate limit exceeded: {message}")
            }
            Self::ApiError { status, message } => {
                write!(f, "Discogs API error (HTTP {status}): {message}")
            }
            Self::InvalidResponse { detail } => {
                write!(f, "invalid Discogs API response: {detail}")
            }
            Self::LockPoisoned => write!(f, "Discogs client lock poisoned"),
        }
    }
}

impl Error for DiscogsError {}
