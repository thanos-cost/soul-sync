//! Domain types, constants, and typed errors for [`super`].

use std::error::Error;
use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use soulsync_core::secrets::SecretValue;

use crate::settings::EngineSettingsError;

/// Exact loopback redirect URI matching `automator/sources/spotify.py:36` and Spotify's explicit
/// loopback IP rule.
pub const SPOTIFY_REDIRECT_URI: &str = "http://127.0.0.1:8888/callback";

/// Default loopback socket address bound during interactive Spotify authorization.
pub const SPOTIFY_LOOPBACK_BIND_ADDR: &str = "127.0.0.1:8888";

/// Space-separated OAuth scopes requested for private and collaborative playlists.
pub const SPOTIFY_OAUTH_SCOPES: &str = "playlist-read-private playlist-read-collaborative";

/// Default Spotify Accounts base URL for `/authorize` and `/api/token`.
pub const DEFAULT_SPOTIFY_ACCOUNTS_BASE_URL: &str = "https://accounts.spotify.com";

/// Default Spotify Web API base URL.
pub const DEFAULT_SPOTIFY_API_BASE_URL: &str = "https://api.spotify.com";

/// Verified February 2026 playlist items subresource path segment (`GET /v1/playlists/{id}/items`).
pub const SPOTIFY_PLAYLIST_ITEMS_PATH_SUFFIX: &str = "items";

/// Verified maximum page size on `GET /v1/playlists/{id}/items` (capped at 50, NOT 100).
pub const SPOTIFY_PLAYLIST_PAGE_LIMIT: u32 = 50;

/// Default HTTP timeout for Spotify Accounts and Web API requests.
pub const DEFAULT_SPOTIFY_HTTP_TIMEOUT: Duration = Duration::from_secs(30);

/// Seconds before access-token expiry when [`super::SpotifyAuth`] refreshes proactively.
pub const DEFAULT_SPOTIFY_ACCESS_TOKEN_REFRESH_MARGIN_SECS: u64 = 60;

/// Validated 22-character base62 Spotify playlist identifier (`[A-Za-z0-9]{22}`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SpotifyPlaylistId(String);

impl SpotifyPlaylistId {
    /// Validate a bare 22-character ASCII alphanumeric Spotify playlist ID.
    pub fn new(raw: impl Into<String>) -> Result<Self, SpotifyError> {
        let value = raw.into();
        if value.len() == 22 && value.bytes().all(|b| b.is_ascii_alphanumeric()) {
            Ok(Self(value))
        } else {
            Err(SpotifyError::InvalidPlaylistId(value))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SpotifyPlaylistId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// One normalized catalog track extracted from `GET /v1/playlists/{id}/items`.
///
/// Local files, podcast episodes, null entries, and entries with blank IDs or titles are filtered
/// at the adapter boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpotifyTrack {
    pub id: String,
    pub name: String,
    pub artists: Vec<String>,
}

/// Decoded `POST /api/token` response from [`super::SpotifyTokenEndpoint`].
///
/// Redacts `access_token` and `refresh_token` in [`fmt::Debug`] and intentionally omits `Display`,
/// `Serialize`, and `Deserialize`.
#[derive(Clone, PartialEq, Eq)]
pub struct SpotifyTokenResponse {
    pub access_token: SecretValue,
    pub token_type: String,
    pub scope: Option<String>,
    pub expires_in_secs: u64,
    /// Present on `authorization_code` exchange and on `refresh_token` grants only when Spotify
    /// rotates the refresh token.
    pub refresh_token: Option<SecretValue>,
}

impl fmt::Debug for SpotifyTokenResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpotifyTokenResponse")
            .field("access_token", &self.access_token)
            .field("token_type", &self.token_type)
            .field("scope", &self.scope)
            .field("expires_in_secs", &self.expires_in_secs)
            .field("refresh_token", &self.refresh_token)
            .finish()
    }
}

/// Short-lived bearer token returned by [`super::SpotifyAuth`] alongside a non-secret flag
/// reporting whether this call persisted a rotated refresh token.
///
/// Redacts the token in [`fmt::Debug`] and intentionally omits `Display`, `Serialize`, and
/// `Deserialize`.
#[derive(Clone, PartialEq, Eq)]
pub struct SpotifyAccessToken {
    token: SecretValue,
    refresh_token_rotated: bool,
}

impl SpotifyAccessToken {
    /// Construct a bearer token outcome.
    pub fn new(token: SecretValue, refresh_token_rotated: bool) -> Self {
        Self {
            token,
            refresh_token_rotated,
        }
    }

    /// Expose the raw bearer token at the HTTP `Authorization: Bearer ...` seam only.
    pub fn expose(&self) -> &str {
        self.token.expose()
    }

    /// Return `true` when the refresh call received and atomically persisted a rotated
    /// `spotify_refresh_token` in the secret store.
    pub const fn refresh_token_rotated(&self) -> bool {
        self.refresh_token_rotated
    }
}

impl fmt::Debug for SpotifyAccessToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpotifyAccessToken")
            .field("token", &self.token)
            .field("refresh_token_rotated", &self.refresh_token_rotated)
            .finish()
    }
}

/// UI-safe summary returned when starting the Spotify Authorization Code flow.
///
/// Serializes to match `StartSpotifyAuthResponse` in `webapp/src/types/engine.ts`. Never contains
/// `client_secret`, `access_token`, or `refresh_token`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartSpotifyAuthResult {
    pub authorize_url: String,
    pub redirect_uri: String,
    pub loopback_listening: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub loopback_warning: Option<String>,
}

/// Typed errors returned by [`super::SpotifyAuth`], [`super::SpotifyTokenEndpoint`], and
/// [`super::SpotifyClient`].
///
/// Neither `Display` nor `Debug` ever emits a client secret, access token, or refresh token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpotifyError {
    /// Reading or updating secrets via [`crate::settings::EngineSettings`] failed.
    Settings(String),
    /// Spotify returned a rotated refresh token and the secret store failed to save it. The
    /// rotated token stays in memory for later refreshes, and the next token request retries the
    /// save. `detail` comes from the secret store error and never holds the token.
    RotatedRefreshTokenNotSaved { detail: String },
    /// Spotify Client ID or Client Secret is missing from the secret store.
    MissingAppCredentials,
    /// Spotify OAuth sign-in has not been completed (`spotify_refresh_token` absent).
    NotConnected,
    /// Spotify rejected the refresh token with `invalid_grant` (expired after 6 months, revoked,
    /// or rotated away). Non-retryable. [`super::SpotifyAuth`] clears the stored refresh token, and
    /// the user must reconnect Spotify in Settings.
    ReauthorizationRequired { detail: String },
    /// Input could not be parsed as a valid 22-character Spotify playlist ID.
    InvalidPlaylistId(String),
    /// Redirect URL pasted by the user or received on loopback was malformed or missing `code`.
    InvalidRedirectUrl(String),
    /// OAuth `state` parameter did not match the pending CSRF token.
    CsrfStateMismatch,
    /// Manual redirect completion was called with no pending Spotify authorization session.
    NoPendingAuthorization,
    /// Spotify redirected back with an `error` query parameter (such as `"access_denied"`).
    AuthorizationDenied {
        error: String,
        description: Option<String>,
    },
    /// Loopback callback listener timed out waiting for the browser redirect.
    CallbackTimeout,
    /// Loopback callback listener was cancelled (disconnect or app shutdown).
    CallbackCancelled,
    /// Loopback TCP listener bind or HTTP read/write failed.
    LoopbackIo(String),
    /// Constructing the `reqwest::Client` failed.
    HttpClientBuild(String),
    /// Network or timeout failure while contacting Spotify Accounts or Web API.
    Transport(String),
    /// Spotify Web API returned HTTP 401 even after forced token refresh.
    Unauthorized { message: String },
    /// Spotify Web API returned HTTP 403 (Development Mode owned/collaborative playlist limit,
    /// allowlist, or Premium requirement).
    PlaylistForbidden { message: String },
    /// Playlist ID was not found or is private to another user (HTTP 404).
    PlaylistNotFound { playlist_id: String },
    /// HTTP 429 rate limit or per-account Development Mode `QUOTA_EXCEEDED` persisted after retries.
    RateLimited {
        retry_after_secs: Option<u64>,
        quota_exceeded: bool,
        message: String,
    },
    /// Other non-success Spotify Web API error.
    ApiError { status: u16, message: String },
    /// Non-success RFC 6749 error from `POST /api/token`.
    TokenEndpointError {
        status: u16,
        error: String,
        description: Option<String>,
    },
    /// Spotify JSON payload failed typed deserialization.
    InvalidResponse { detail: String },
    /// Operating system RNG failed while generating CSRF `state`.
    RandomGenerationFailed(String),
    /// An internal fake adapter mutex was poisoned.
    LockPoisoned,
}

impl From<EngineSettingsError> for SpotifyError {
    fn from(source: EngineSettingsError) -> Self {
        Self::Settings(source.to_string())
    }
}

impl fmt::Display for SpotifyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Settings(detail) => write!(f, "Spotify settings error: {detail}"),
            Self::RotatedRefreshTokenNotSaved { detail } => write!(
                f,
                "Spotify returned a new refresh token that could not be saved; it is kept until SoulSync quits and the save is retried: {detail}"
            ),
            Self::MissingAppCredentials => write!(
                f,
                "Spotify Client ID and Client Secret are not configured in Settings"
            ),
            Self::NotConnected => {
                write!(f, "Spotify account is not connected; connect Spotify in Settings")
            }
            Self::ReauthorizationRequired { detail } => write!(
                f,
                "Spotify session expired or was revoked ({detail}); reconnect Spotify in Settings"
            ),
            Self::InvalidPlaylistId(raw) => {
                write!(f, "invalid Spotify playlist URL or ID: {raw:?}")
            }
            Self::InvalidRedirectUrl(detail) => {
                write!(f, "invalid Spotify callback redirect URL: {detail}")
            }
            Self::CsrfStateMismatch => {
                write!(f, "Spotify OAuth state mismatch; authorization aborted")
            }
            Self::NoPendingAuthorization => {
                write!(f, "no Spotify authorization flow is currently in progress")
            }
            Self::AuthorizationDenied {
                error,
                description: Some(desc),
            } => write!(f, "Spotify authorization denied ({error}): {desc}"),
            Self::AuthorizationDenied {
                error,
                description: None,
            } => write!(f, "Spotify authorization denied: {error}"),
            Self::CallbackTimeout => {
                write!(f, "timed out waiting for Spotify OAuth callback on loopback")
            }
            Self::CallbackCancelled => write!(f, "Spotify OAuth callback listener was cancelled"),
            Self::LoopbackIo(detail) => write!(f, "Spotify loopback callback error: {detail}"),
            Self::HttpClientBuild(detail) => {
                write!(f, "failed to build Spotify HTTP client: {detail}")
            }
            Self::Transport(detail) => write!(f, "Spotify request failed: {detail}"),
            Self::Unauthorized { message } => {
                write!(f, "Spotify rejected the access token: {message}")
            }
            Self::PlaylistForbidden { message } => write!(
                f,
                "Spotify denied access to this playlist ({message}). In Spotify Development Mode, only playlists you own or collaborate on can list tracks."
            ),
            Self::PlaylistNotFound { playlist_id } => {
                write!(f, "Spotify playlist not found: {playlist_id}")
            }
            Self::RateLimited {
                quota_exceeded: true,
                message,
                ..
            } => write!(f, "Spotify Development Mode quota exceeded: {message}"),
            Self::RateLimited {
                quota_exceeded: false,
                message,
                ..
            } => write!(f, "Spotify rate limit exceeded: {message}"),
            Self::ApiError { status, message } => {
                write!(f, "Spotify Web API error (HTTP {status}): {message}")
            }
            Self::TokenEndpointError {
                status,
                error,
                description: Some(desc),
            } => write!(
                f,
                "Spotify token request failed (HTTP {status}, {error}): {desc}"
            ),
            Self::TokenEndpointError {
                status,
                error,
                description: None,
            } => write!(f, "Spotify token request failed (HTTP {status}): {error}"),
            Self::InvalidResponse { detail } => {
                write!(f, "invalid Spotify API response: {detail}")
            }
            Self::RandomGenerationFailed(detail) => {
                write!(f, "failed to generate Spotify OAuth state: {detail}")
            }
            Self::LockPoisoned => write!(f, "Spotify client lock poisoned"),
        }
    }
}

impl Error for SpotifyError {}
