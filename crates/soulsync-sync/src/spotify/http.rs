//! HTTP adapters for [`super::SpotifyTokenEndpoint`] and [`super::SpotifyClient`] over `reqwest`
//! (`rustls`, zero OpenSSL).
//!
//! # Verified Spotify wire contracts
//!
//! - `POST {accounts_base_url}/api/token`: HTTP `Basic` header with
//!   `base64(client_id:client_secret)` and `application/x-www-form-urlencoded` body. Sends only
//!   documented fields (`grant_type`, `code`, `redirect_uri` for code exchange; `grant_type`,
//!   `refresh_token` for refresh). Maps HTTP 400 `{"error": "invalid_grant"}` to
//!   [`SpotifyError::ReauthorizationRequired`].
//! - `GET {api_base_url}/v1/playlists/{playlist_id}/items?additional_types=track&limit=50`
//!   (never `/tracks`, never `limit=100`, never `fields=`), following `next` verbatim with origin
//!   pinning and cycle detection.
//! - Each `items[]` entry prefers `item` when it is an object and falls back to `track` only when
//!   `track` is an object (tolerating live responses where `track` is a boolean or `null` via
//!   private [`WireMaybeTrackObject`], with zero `serde_json::Value` crossing the seam per
//!   `CODING_STANDARDS.md` rule 6). Skips local files (`is_local == true`), non-`"track"` items
//!   such as episodes, null objects, missing/blank `id`, or blank `name`.
//! - On HTTP 401, calls `auth.force_refresh_if_token_matches(...)` and retries once.
//! - On HTTP 403, does not retry; returns [`SpotifyError::PlaylistForbidden`].
//! - On HTTP 429, honors integer `Retry-After` up to `MAX_RETRY_AFTER_SECS` and `max_retries`,
//!   detecting `reason == "QUOTA_EXCEEDED"`.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use reqwest::header::{
    HeaderMap, HeaderName, HeaderValue, ACCEPT, AUTHORIZATION, RETRY_AFTER, USER_AGENT,
};
use reqwest::StatusCode;
use serde::{de, Deserialize};
use soulsync_core::secrets::SecretValue;
use url::{Host, Url};

use super::auth::SpotifyAuth;
use super::types::{
    SpotifyError, SpotifyPlaylistId, SpotifyTokenResponse, SpotifyTrack,
    DEFAULT_SPOTIFY_ACCOUNTS_BASE_URL, DEFAULT_SPOTIFY_API_BASE_URL, DEFAULT_SPOTIFY_HTTP_TIMEOUT,
    SPOTIFY_PLAYLIST_ITEMS_PATH_SUFFIX, SPOTIFY_PLAYLIST_PAGE_LIMIT,
};
use super::{SpotifyClient, SpotifyFuture, SpotifyTokenEndpoint};

const SPOTIFY_USER_AGENT: &str = "SoulSync/2.0";
const MAX_ERROR_MESSAGE_CHARS: usize = 256;
const MAX_RETRY_AFTER_SECS: u64 = 60;
const MAX_PLAYLIST_PAGES: usize = 500;

/// Configuration for [`HttpSpotifyTokenEndpoint`] and [`HttpSpotifyClient`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpSpotifyConfig {
    /// Spotify Accounts base URL (`https://accounts.spotify.com`, injectable for loopback tests).
    pub accounts_base_url: String,
    /// Spotify Web API base URL (`https://api.spotify.com`, injectable for loopback tests).
    pub api_base_url: String,
    /// Per-request HTTP timeout (30s).
    pub timeout: Duration,
    /// Maximum retries on HTTP 429 / 5xx responses.
    pub max_retries: u32,
}

impl Default for HttpSpotifyConfig {
    fn default() -> Self {
        Self {
            accounts_base_url: DEFAULT_SPOTIFY_ACCOUNTS_BASE_URL.to_string(),
            api_base_url: DEFAULT_SPOTIFY_API_BASE_URL.to_string(),
            timeout: DEFAULT_SPOTIFY_HTTP_TIMEOUT,
            max_retries: 3,
        }
    }
}

#[derive(Deserialize)]
struct WireSpotifyTokenResponse {
    access_token: String,
    token_type: String,
    #[serde(default)]
    scope: Option<String>,
    expires_in: u64,
    #[serde(default)]
    refresh_token: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WireSpotifyTokenError {
    error: String,
    #[serde(default)]
    error_description: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WireSpotifyApiErrorEnvelope {
    error: WireSpotifyApiErrorBody,
}

#[derive(Debug, Deserialize)]
struct WireSpotifyApiErrorBody {
    #[serde(default)]
    #[allow(dead_code)] // Part of Spotify's documented Web API error envelope.
    status: u16,
    #[serde(default)]
    message: String,
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WireSpotifyArtist {
    #[serde(default)]
    name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WireSpotifyTrackObject {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(rename = "type", default)]
    item_type: Option<String>,
    #[serde(default)]
    is_local: Option<bool>,
    #[serde(default)]
    artists: Vec<WireSpotifyArtist>,
}

/// Private tolerant wrapper for Spotify's `items[].item` and deprecated `items[].track` fields.
///
/// Accepts a JSON track object while silently discarding `null` or boolean values (observed live
/// on `track: true` in `automator/sources/spotify.py:169-174`).
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum WireMaybeTrackObject {
    Track(Box<WireSpotifyTrackObject>),
    NonObject(de::IgnoredAny),
}

impl WireMaybeTrackObject {
    fn into_track(self) -> Option<WireSpotifyTrackObject> {
        match self {
            Self::Track(track) => Some(*track),
            Self::NonObject(_) => None,
        }
    }
}

#[derive(Debug, Deserialize)]
struct WirePlaylistEntry {
    #[serde(default)]
    is_local: Option<bool>,
    #[serde(default)]
    item: Option<WireMaybeTrackObject>,
    #[serde(default)]
    track: Option<WireMaybeTrackObject>,
}

#[derive(Debug, Deserialize)]
struct WirePlaylistItemsPage {
    #[serde(default)]
    items: Vec<WirePlaylistEntry>,
    #[serde(default)]
    next: Option<String>,
}

fn validate_base_url(raw: &str, label: &str) -> Result<(String, Url), SpotifyError> {
    let trimmed = raw.trim().trim_end_matches('/').to_string();
    if trimmed.is_empty() {
        return Err(SpotifyError::HttpClientBuild(format!(
            "{label} base URL must not be empty"
        )));
    }
    let parsed = Url::parse(&trimmed).map_err(|_| {
        SpotifyError::HttpClientBuild(format!("{label} base URL is not a valid URL"))
    })?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host().is_none() {
        return Err(SpotifyError::HttpClientBuild(format!(
            "{label} base URL must use http or https with a host"
        )));
    }
    Ok((trimmed, parsed))
}

fn is_loopback_url(url: &Url) -> bool {
    match url.host() {
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        Some(Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

fn build_http_client(base_url: &Url, timeout: Duration) -> Result<reqwest::Client, SpotifyError> {
    if timeout.is_zero() {
        return Err(SpotifyError::HttpClientBuild(
            "Spotify HTTP timeout must be positive".to_string(),
        ));
    }
    let mut headers = HeaderMap::new();
    headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
    headers.insert(USER_AGENT, HeaderValue::from_static(SPOTIFY_USER_AGENT));

    let mut builder = reqwest::Client::builder()
        .default_headers(headers)
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none());
    if is_loopback_url(base_url) {
        builder = builder.no_proxy();
    }
    builder
        .build()
        .map_err(|err| SpotifyError::HttpClientBuild(sanitize_reqwest_error(&err)))
}

fn describe_json_error(err: &serde_json::Error) -> String {
    let kind = match err.classify() {
        serde_json::error::Category::Io => "I/O error while reading JSON",
        serde_json::error::Category::Syntax => "invalid JSON syntax",
        serde_json::error::Category::Data => "invalid JSON structure or field type",
        serde_json::error::Category::Eof => "unexpected end of JSON input",
    };
    format!("{kind} at line {}, column {}", err.line(), err.column())
}

fn sanitize_reqwest_error(err: &reqwest::Error) -> String {
    if err.is_timeout() {
        return "request timed out".to_string();
    }
    if err.is_connect() {
        return "connection failed".to_string();
    }
    let mut msg = err.to_string();
    if let Some(url) = err.url() {
        msg = msg.replace(url.as_str(), "<redacted-url>");
    }
    redact_and_sanitize_message(&msg, &[])
}

fn redact_and_sanitize_message(raw: &str, secrets: &[&str]) -> String {
    let mut cleaned = raw.to_string();
    for secret in secrets {
        if !secret.is_empty() {
            cleaned = cleaned.replace(secret, "[REDACTED]");
        }
    }
    cleaned
        .chars()
        .filter(|ch| !ch.is_control())
        .take(MAX_ERROR_MESSAGE_CHARS)
        .collect::<String>()
        .trim()
        .to_string()
}

fn encode_basic_auth_header(
    client_id: &SecretValue,
    client_secret: &SecretValue,
) -> Result<HeaderValue, SpotifyError> {
    let encoded =
        BASE64_STANDARD.encode(format!("{}:{}", client_id.expose(), client_secret.expose()));
    let mut header = HeaderValue::from_str(&format!("Basic {encoded}")).map_err(|_| {
        SpotifyError::HttpClientBuild(
            "Spotify client credentials could not form a valid Basic Authorization header"
                .to_string(),
        )
    })?;
    header.set_sensitive(true);
    Ok(header)
}

fn encode_bearer_auth_header(access_token: &str) -> Result<HeaderValue, SpotifyError> {
    let mut header = HeaderValue::from_str(&format!("Bearer {access_token}")).map_err(|_| {
        SpotifyError::HttpClientBuild(
            "Spotify access token could not form a valid Bearer Authorization header".to_string(),
        )
    })?;
    header.set_sensitive(true);
    Ok(header)
}

fn parse_retry_after_secs(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
}

fn same_origin(a: &Url, b: &Url) -> bool {
    a.scheme() == b.scheme()
        && a.host() == b.host()
        && a.port_or_known_default() == b.port_or_known_default()
}

fn parse_api_error_body(
    status: StatusCode,
    body: &[u8],
    secrets_to_redact: &[&str],
) -> (String, bool) {
    if let Ok(envelope) = serde_json::from_slice::<WireSpotifyApiErrorEnvelope>(body) {
        let message = redact_and_sanitize_message(&envelope.error.message, secrets_to_redact);
        let message = if message.is_empty() {
            format!("HTTP {}", status.as_u16())
        } else {
            message
        };
        let quota_exceeded = envelope.error.reason.as_deref() == Some("QUOTA_EXCEEDED");
        return (message, quota_exceeded);
    }
    (format!("HTTP {}", status.as_u16()), false)
}

fn decode_token_response(
    status: StatusCode,
    body: &[u8],
    secrets_to_redact: &[&str],
) -> Result<SpotifyTokenResponse, SpotifyError> {
    if status.is_success() {
        let wire: WireSpotifyTokenResponse =
            serde_json::from_slice(body).map_err(|err| SpotifyError::InvalidResponse {
                detail: describe_json_error(&err),
            })?;
        let access_token = SecretValue::new(wire.access_token.trim()).ok_or_else(|| {
            SpotifyError::InvalidResponse {
                detail: "Spotify token response contained blank access_token".to_string(),
            }
        })?;
        let refresh_token = wire
            .refresh_token
            .and_then(|raw| SecretValue::new(raw.trim()));
        return Ok(SpotifyTokenResponse {
            access_token,
            token_type: wire.token_type,
            scope: wire.scope,
            expires_in_secs: wire.expires_in,
            refresh_token,
        });
    }

    if let Ok(wire_err) = serde_json::from_slice::<WireSpotifyTokenError>(body) {
        let error = redact_and_sanitize_message(&wire_err.error, secrets_to_redact);
        let error = if error.is_empty() {
            format!("http_{}", status.as_u16())
        } else {
            error
        };
        let description = wire_err
            .error_description
            .map(|desc| redact_and_sanitize_message(&desc, secrets_to_redact))
            .filter(|desc| !desc.is_empty());

        if status == StatusCode::BAD_REQUEST && error == "invalid_grant" {
            return Err(SpotifyError::ReauthorizationRequired {
                detail: description.unwrap_or_else(|| "invalid_grant".to_string()),
            });
        }
        return Err(SpotifyError::TokenEndpointError {
            status: status.as_u16(),
            error,
            description,
        });
    }

    Err(SpotifyError::TokenEndpointError {
        status: status.as_u16(),
        error: format!("http_{}", status.as_u16()),
        description: None,
    })
}

fn extract_tracks_from_entries(entries: Vec<WirePlaylistEntry>, out: &mut Vec<SpotifyTrack>) {
    for entry in entries {
        if entry.is_local == Some(true) {
            continue;
        }
        let track = entry
            .item
            .and_then(WireMaybeTrackObject::into_track)
            .or_else(|| entry.track.and_then(WireMaybeTrackObject::into_track));
        let Some(track) = track else {
            continue;
        };
        if track.is_local == Some(true) {
            continue;
        }
        if matches!(track.item_type.as_deref(), Some(kind) if kind != "track") {
            continue;
        }
        let Some(id) = track
            .id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.contains('\0'))
        else {
            continue;
        };
        let Some(name) = track
            .name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let artists = track
            .artists
            .into_iter()
            .filter_map(|artist| {
                artist
                    .name
                    .map(|n| n.trim().to_string())
                    .filter(|n| !n.is_empty())
            })
            .collect();
        out.push(SpotifyTrack {
            id: id.to_string(),
            name: name.to_string(),
            artists,
        });
    }
}

/// Production [`SpotifyTokenEndpoint`] over `reqwest::Client` (`rustls`).
#[derive(Debug, Clone)]
pub struct HttpSpotifyTokenEndpoint {
    config: HttpSpotifyConfig,
    client: reqwest::Client,
    token_url: String,
}

impl HttpSpotifyTokenEndpoint {
    /// Construct a Spotify token endpoint client from `config`.
    pub fn new(mut config: HttpSpotifyConfig) -> Result<Self, SpotifyError> {
        let (trimmed, parsed) = validate_base_url(&config.accounts_base_url, "Spotify Accounts")?;
        let client = build_http_client(&parsed, config.timeout)?;
        let token_url = format!("{trimmed}/api/token");
        config.accounts_base_url = trimmed;
        Ok(Self {
            config,
            client,
            token_url,
        })
    }

    /// Construct a token endpoint client with default production settings.
    pub fn default_client() -> Result<Self, SpotifyError> {
        Self::new(HttpSpotifyConfig::default())
    }

    /// Configured Spotify Accounts base URL.
    pub fn accounts_base_url(&self) -> &str {
        &self.config.accounts_base_url
    }

    async fn post_token_form(
        &self,
        client_id: &SecretValue,
        client_secret: &SecretValue,
        form: &[(&str, &str)],
        secrets_to_redact: &[&str],
    ) -> Result<SpotifyTokenResponse, SpotifyError> {
        let auth_header = encode_basic_auth_header(client_id, client_secret)?;
        let resp = self
            .client
            .post(&self.token_url)
            .header(AUTHORIZATION, auth_header)
            .form(form)
            .send()
            .await
            .map_err(|err| SpotifyError::Transport(sanitize_reqwest_error(&err)))?;

        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|err| SpotifyError::Transport(sanitize_reqwest_error(&err)))?;
        decode_token_response(status, &body, secrets_to_redact)
    }
}

impl SpotifyTokenEndpoint for HttpSpotifyTokenEndpoint {
    fn exchange_code<'a>(
        &'a self,
        client_id: &'a SecretValue,
        client_secret: &'a SecretValue,
        code: &'a str,
        redirect_uri: &'a str,
    ) -> SpotifyFuture<'a, SpotifyTokenResponse> {
        Box::pin(async move {
            let form = [
                ("grant_type", "authorization_code"),
                ("code", code),
                ("redirect_uri", redirect_uri),
            ];
            let redact = [client_secret.expose(), code];
            self.post_token_form(client_id, client_secret, &form, &redact)
                .await
        })
    }

    fn refresh_access_token<'a>(
        &'a self,
        client_id: &'a SecretValue,
        client_secret: &'a SecretValue,
        refresh_token: &'a SecretValue,
    ) -> SpotifyFuture<'a, SpotifyTokenResponse> {
        Box::pin(async move {
            let form = [
                ("grant_type", "refresh_token"),
                ("refresh_token", refresh_token.expose()),
            ];
            let redact = [client_secret.expose(), refresh_token.expose()];
            self.post_token_form(client_id, client_secret, &form, &redact)
                .await
        })
    }
}

/// Production [`SpotifyClient`] over `reqwest::Client` (`rustls`) and [`SpotifyAuth`].
#[derive(Debug, Clone)]
pub struct HttpSpotifyClient {
    config: HttpSpotifyConfig,
    api_origin: Url,
    client: reqwest::Client,
    auth: Arc<SpotifyAuth>,
}

impl HttpSpotifyClient {
    /// Construct an HTTP Spotify playlist client backed by `auth`.
    pub fn new(
        mut config: HttpSpotifyConfig,
        auth: Arc<SpotifyAuth>,
    ) -> Result<Self, SpotifyError> {
        let (trimmed, parsed) = validate_base_url(&config.api_base_url, "Spotify Web API")?;
        let client = build_http_client(&parsed, config.timeout)?;
        config.api_base_url = trimmed;
        Ok(Self {
            config,
            api_origin: parsed,
            client,
            auth,
        })
    }

    /// Construct an HTTP Spotify playlist client with default production settings.
    pub fn default_client(auth: Arc<SpotifyAuth>) -> Result<Self, SpotifyError> {
        Self::new(HttpSpotifyConfig::default(), auth)
    }

    /// Configured Spotify Web API base URL.
    pub fn api_base_url(&self) -> &str {
        &self.config.api_base_url
    }

    async fn fetch_playlist_page(
        &self,
        playlist_id: &SpotifyPlaylistId,
        page_url: &str,
    ) -> Result<WirePlaylistItemsPage, SpotifyError> {
        let mut refreshed_for_401 = false;
        let mut retry_count = 0u32;
        let mut current_token = self.auth.access_token().await?;

        loop {
            let auth_header = encode_bearer_auth_header(current_token.expose())?;
            let resp = self
                .client
                .get(page_url)
                .header(HeaderName::from_static("authorization"), auth_header)
                .send()
                .await
                .map_err(|err| SpotifyError::Transport(sanitize_reqwest_error(&err)))?;

            let status = resp.status();
            let retry_after = parse_retry_after_secs(resp.headers());
            let body = resp
                .bytes()
                .await
                .map_err(|err| SpotifyError::Transport(sanitize_reqwest_error(&err)))?;

            if status.is_success() {
                let page: WirePlaylistItemsPage =
                    serde_json::from_slice(&body).map_err(|err| SpotifyError::InvalidResponse {
                        detail: describe_json_error(&err),
                    })?;
                return Ok(page);
            }

            let redact = [current_token.expose()];
            let (message, quota_exceeded) = parse_api_error_body(status, &body, &redact);

            match status {
                StatusCode::UNAUTHORIZED => {
                    if !refreshed_for_401 {
                        refreshed_for_401 = true;
                        current_token = self
                            .auth
                            .force_refresh_if_token_matches(current_token.expose())
                            .await?;
                        continue;
                    }
                    return Err(SpotifyError::Unauthorized { message });
                }
                StatusCode::FORBIDDEN => {
                    return Err(SpotifyError::PlaylistForbidden { message });
                }
                StatusCode::NOT_FOUND => {
                    return Err(SpotifyError::PlaylistNotFound {
                        playlist_id: playlist_id.as_str().to_string(),
                    });
                }
                StatusCode::TOO_MANY_REQUESTS => {
                    if retry_count >= self.config.max_retries
                        || retry_after.is_some_and(|secs| secs > MAX_RETRY_AFTER_SECS)
                    {
                        return Err(SpotifyError::RateLimited {
                            retry_after_secs: retry_after,
                            quota_exceeded,
                            message,
                        });
                    }
                    let delay = match retry_after {
                        Some(secs) => Duration::from_secs(secs),
                        None => Duration::from_millis(200 * (1u64 << retry_count.min(4))),
                    };
                    retry_count += 1;
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                }
                s if s.is_server_error() => {
                    if retry_count >= self.config.max_retries {
                        return Err(SpotifyError::ApiError {
                            status: s.as_u16(),
                            message,
                        });
                    }
                    let delay = Duration::from_millis(100 * (1u64 << retry_count.min(4)));
                    retry_count += 1;
                    tokio::time::sleep(delay).await;
                }
                other => {
                    return Err(SpotifyError::ApiError {
                        status: other.as_u16(),
                        message,
                    });
                }
            }
        }
    }
}

impl SpotifyClient for HttpSpotifyClient {
    fn get_playlist_tracks<'a>(
        &'a self,
        playlist_id: &'a SpotifyPlaylistId,
    ) -> SpotifyFuture<'a, Vec<SpotifyTrack>> {
        Box::pin(async move {
            let initial_url_raw = format!(
                "{}/v1/playlists/{}/{SPOTIFY_PLAYLIST_ITEMS_PATH_SUFFIX}?additional_types=track&limit={SPOTIFY_PLAYLIST_PAGE_LIMIT}",
                self.config.api_base_url,
                playlist_id.as_str()
            );
            let initial_parsed = Url::parse(&initial_url_raw).map_err(|_| {
                SpotifyError::HttpClientBuild(
                    "failed to construct Spotify playlist items URL".to_string(),
                )
            })?;
            let initial_url = initial_parsed.as_str().to_string();

            let mut visited_urls = HashSet::new();
            visited_urls.insert(initial_url.clone());

            let mut next_page_url = Some(initial_url);
            let mut pages_fetched = 0usize;
            let mut tracks = Vec::new();

            while let Some(page_url) = next_page_url.take() {
                if pages_fetched >= MAX_PLAYLIST_PAGES {
                    return Err(SpotifyError::InvalidResponse {
                        detail: "Spotify playlist pagination exceeded maximum page limit"
                            .to_string(),
                    });
                }
                let page = self.fetch_playlist_page(playlist_id, &page_url).await?;
                pages_fetched += 1;
                extract_tracks_from_entries(page.items, &mut tracks);

                if let Some(raw_next) = page.next {
                    let trimmed = raw_next.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let next_parsed =
                        Url::parse(trimmed).map_err(|_| SpotifyError::InvalidResponse {
                            detail: "Spotify pagination next URL is not a valid URL".to_string(),
                        })?;
                    if !same_origin(&next_parsed, &self.api_origin) {
                        return Err(SpotifyError::InvalidResponse {
                            detail: "Spotify pagination next URL changed origin".to_string(),
                        });
                    }
                    let canonical = next_parsed.as_str().to_string();
                    if !visited_urls.insert(canonical.clone()) {
                        return Err(SpotifyError::InvalidResponse {
                            detail:
                                "Spotify playlist pagination repeated a previously visited page URL"
                                    .to_string(),
                        });
                    }
                    next_page_url = Some(canonical);
                }
            }

            Ok(tracks)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_playlist_items_page_handles_item_object_boolean_track_legacy_track_local_and_null() {
        let payload = r#"{
            "href": "https://api.spotify.com/v1/playlists/0000000000000000000001/items?offset=0&limit=50",
            "limit": 50,
            "next": null,
            "offset": 0,
            "previous": null,
            "total": 4,
            "items": [
                {
                    "is_local": false,
                    "track": true,
                    "item": {
                        "id": "1111111111111111111111",
                        "name": "Current Item Track",
                        "type": "track",
                        "is_local": false,
                        "artists": [{ "name": "Artist A" }, { "name": "Artist B" }]
                    }
                },
                {
                    "is_local": false,
                    "track": {
                        "id": "1111111111111111111112",
                        "name": "Legacy Track Shape",
                        "type": "track",
                        "is_local": false,
                        "artists": [{ "name": "Legacy Artist" }]
                    }
                },
                {
                    "is_local": true,
                    "item": {
                        "id": null,
                        "name": "Local File",
                        "type": "track",
                        "is_local": true,
                        "artists": [{ "name": "Local Artist" }]
                    }
                },
                {
                    "is_local": false,
                    "item": null
                }
            ]
        }"#;

        let page: WirePlaylistItemsPage =
            serde_json::from_str(payload).expect("parse mixed Spotify playlist page");
        assert_eq!(page.items.len(), 4);

        // Entry 0: `track: true` ignored, `item` object preserved.
        let mut iter = page.items.into_iter();
        let e0 = iter.next().expect("entry 0");
        assert!(e0
            .track
            .and_then(WireMaybeTrackObject::into_track)
            .is_none());
        let t0 = e0
            .item
            .and_then(WireMaybeTrackObject::into_track)
            .expect("entry 0 item object");
        assert_eq!(t0.id.as_deref(), Some("1111111111111111111111"));
        assert_eq!(t0.name.as_deref(), Some("Current Item Track"));

        // Entry 1: legacy `track` object preserved when `item` is absent.
        let e1 = iter.next().expect("entry 1");
        assert!(e1.item.is_none());
        let t1 = e1
            .track
            .and_then(WireMaybeTrackObject::into_track)
            .expect("entry 1 legacy track");
        assert_eq!(t1.id.as_deref(), Some("1111111111111111111112"));

        // Entry 2: local file decoded cleanly with null id and is_local=true.
        let e2 = iter.next().expect("entry 2");
        assert_eq!(e2.is_local, Some(true));
        let t2 = e2
            .item
            .and_then(WireMaybeTrackObject::into_track)
            .expect("entry 2 local object");
        assert_eq!(t2.id, None);

        // Entry 3: null item decoded cleanly as None.
        let e3 = iter.next().expect("entry 3");
        assert!(e3.item.and_then(WireMaybeTrackObject::into_track).is_none());
    }

    #[test]
    fn http_constructors_validate_base_urls_and_positive_timeout() {
        let bad_url = HttpSpotifyConfig {
            accounts_base_url: "not-a-url".to_string(),
            ..HttpSpotifyConfig::default()
        };
        assert!(matches!(
            HttpSpotifyTokenEndpoint::new(bad_url),
            Err(SpotifyError::HttpClientBuild(_))
        ));

        let zero_timeout = HttpSpotifyConfig {
            timeout: Duration::ZERO,
            ..HttpSpotifyConfig::default()
        };
        assert!(matches!(
            HttpSpotifyTokenEndpoint::new(zero_timeout),
            Err(SpotifyError::HttpClientBuild(_))
        ));
    }
}
