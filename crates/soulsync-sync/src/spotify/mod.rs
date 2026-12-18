//! Spotify OAuth Authorization Code flow (`SpotifyAuth`), token refresh with rotation
//! persistence, and Development Mode Web API playlist client (`SpotifyClient`).
//!
//! # Verified Spotify 2026 Web API contract
//!
//! - Authorization endpoint: `GET https://accounts.spotify.com/authorize` with redirect URI
//!   `http://127.0.0.1:8888/callback`, scopes `playlist-read-private playlist-read-collaborative`,
//!   and a 32-byte cryptographic random hex `state` (no PKCE in personal-use Phase 4).
//! - Token endpoint: `POST https://accounts.spotify.com/api/token` with HTTP `Basic` auth
//!   (`base64(client_id:client_secret)`) and `application/x-www-form-urlencoded` body.
//! - Refresh token rotation and 6-month expiry: when Spotify returns a non-empty rotated
//!   `refresh_token`, persist it atomically via [`crate::settings::EngineSettings::set_spotify_refresh_token`]
//!   (`SecretStore::update`, preserving all sibling secrets) and expose a non-secret rotation flag
//!   on [`SpotifyAccessToken`]. Treat HTTP 400 `invalid_grant` as non-retryable
//!   [`SpotifyError::ReauthorizationRequired`] and clear the rejected refresh token from the
//!   secret store, so Settings shows that Spotify must be connected again. Production code never
//!   touches `data/.spotify_cache`.
//! - Playlist listing endpoint: `GET /v1/playlists/{playlist_id}/items?additional_types=track&limit=50`
//!   (NOT deprecated `/tracks`, NOT `limit=100`), following `next` verbatim, preferring `item`
//!   over deprecated `track`, tolerating boolean or null `track`, and skipping local files,
//!   non-track episodes, null items, missing IDs, or blank titles.
//! - HTTP 403 maps to [`SpotifyError::PlaylistForbidden`] stating Spotify's February 2026
//!   Development Mode owned/collaborative playlist limit.
//!
//! # Architecture and design choice
//!
//! Two shapes were compared before committing this skeleton.
//!
//! 1. Keep OAuth loopback socket handling in `webapp/src-tauri` and pass raw access tokens into
//!    `HttpSpotifyClient`. That mixes OAuth CSRF state, refresh locking, and rotation persistence
//!    across two crates and makes loopback + rotation tests require Tauri.
//! 2. Own the entire Authorization Code flow, CSRF `state`, loopback listener, serialized
//!    `tokio::sync::Mutex` access-token cache/refresh, and `SecretStore::update` rotation inside
//!    [`SpotifyAuth`] in `soulsync-sync`, backed by an object-safe [`SpotifyTokenEndpoint`] port,
//!    with [`HttpSpotifyClient`] holding `Arc<SpotifyAuth>` behind the object-safe
//!    [`SpotifyClient`] port.
//!
//! This module uses shape 2.

mod auth;
mod fake;
mod http;
mod types;

use std::future::Future;
use std::pin::Pin;

use soulsync_core::secrets::SecretValue;

pub use auth::{SpotifyAuth, SpotifyAuthConfig, SpotifyLoopbackListener};
pub use fake::{FakeSpotifyClient, FakeSpotifyTokenEndpoint};
pub use http::{HttpSpotifyClient, HttpSpotifyConfig, HttpSpotifyTokenEndpoint};
pub use types::{
    SpotifyAccessToken, SpotifyError, SpotifyPlaylistId, SpotifyTokenResponse, SpotifyTrack,
    StartSpotifyAuthResult, DEFAULT_SPOTIFY_ACCESS_TOKEN_REFRESH_MARGIN_SECS,
    DEFAULT_SPOTIFY_ACCOUNTS_BASE_URL, DEFAULT_SPOTIFY_API_BASE_URL, DEFAULT_SPOTIFY_HTTP_TIMEOUT,
    SPOTIFY_LOOPBACK_BIND_ADDR, SPOTIFY_OAUTH_SCOPES, SPOTIFY_PLAYLIST_ITEMS_PATH_SUFFIX,
    SPOTIFY_PLAYLIST_PAGE_LIMIT, SPOTIFY_REDIRECT_URI,
};

/// Object-safe boxed future returned by [`SpotifyTokenEndpoint`] and [`SpotifyClient`] methods.
pub type SpotifyFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, SpotifyError>> + Send + 'a>>;

/// Object-safe port for Spotify's OAuth token endpoint (`POST /api/token`).
///
/// Production code uses [`HttpSpotifyTokenEndpoint`]; unit tests use [`FakeSpotifyTokenEndpoint`].
pub trait SpotifyTokenEndpoint: Send + Sync {
    /// Exchange an authorization `code` for an access token and initial refresh token
    /// (`grant_type=authorization_code`, HTTP Basic auth).
    fn exchange_code<'a>(
        &'a self,
        client_id: &'a SecretValue,
        client_secret: &'a SecretValue,
        code: &'a str,
        redirect_uri: &'a str,
    ) -> SpotifyFuture<'a, SpotifyTokenResponse>;

    /// Refresh an access token using `refresh_token` (`grant_type=refresh_token`, HTTP Basic auth).
    fn refresh_access_token<'a>(
        &'a self,
        client_id: &'a SecretValue,
        client_secret: &'a SecretValue,
        refresh_token: &'a SecretValue,
    ) -> SpotifyFuture<'a, SpotifyTokenResponse>;
}

/// Object-safe port for Spotify Web API playlist item retrieval.
///
/// Production code uses [`HttpSpotifyClient`]; automated tests use [`FakeSpotifyClient`].
pub trait SpotifyClient: Send + Sync {
    /// Fetch all available tracks from `playlist_id` across all pages.
    fn get_playlist_tracks<'a>(
        &'a self,
        playlist_id: &'a SpotifyPlaylistId,
    ) -> SpotifyFuture<'a, Vec<SpotifyTrack>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spotify_playlist_id_validates_22_char_base62_and_secret_types_redact_debug() {
        let valid = SpotifyPlaylistId::new("37i9dQZF1DXcBWIGoYBM5M").expect("valid 22-char id");
        assert_eq!(valid.as_str(), "37i9dQZF1DXcBWIGoYBM5M");

        for bad in [
            "",
            "short",
            "37i9dQZF1DXcBWIGoYBM5M!",
            "37i9dQZF1DXcBWIGoYBM5M9",
        ] {
            assert!(
                matches!(
                    SpotifyPlaylistId::new(bad),
                    Err(SpotifyError::InvalidPlaylistId(_))
                ),
                "expected InvalidPlaylistId for {bad:?}"
            );
        }

        let token_resp = SpotifyTokenResponse {
            access_token: SecretValue::new("secret-access-token-771").expect("non-blank"),
            token_type: "Bearer".to_string(),
            scope: Some(SPOTIFY_OAUTH_SCOPES.to_string()),
            expires_in_secs: 3600,
            refresh_token: Some(SecretValue::new("secret-refresh-token-882").expect("non-blank")),
        };
        let resp_dbg = format!("{token_resp:?}");
        assert!(!resp_dbg.contains("secret-access-token-771"));
        assert!(!resp_dbg.contains("secret-refresh-token-882"));
        assert!(resp_dbg.contains("[REDACTED]"));

        let access = SpotifyAccessToken::new(
            SecretValue::new("secret-access-token-993").expect("non-blank"),
            true,
        );
        assert!(access.refresh_token_rotated());
        let access_dbg = format!("{access:?}");
        assert!(!access_dbg.contains("secret-access-token-993"));
        assert!(access_dbg.contains("[REDACTED]"));
    }

    #[test]
    fn spotify_ports_are_object_safe_for_dyn_callers() {
        fn assert_token_endpoint(_e: &dyn SpotifyTokenEndpoint) {}
        fn assert_client(_c: &dyn SpotifyClient) {}

        let endpoint = FakeSpotifyTokenEndpoint::new();
        let client = FakeSpotifyClient::new();
        assert_token_endpoint(&endpoint);
        assert_client(&client);
    }
}
