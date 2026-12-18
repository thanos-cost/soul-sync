//! HTTP adapter for [`super::DiscogsClient`] over `reqwest` (`rustls`, zero OpenSSL).
//!
//! # Verified Discogs API v2.0 contract
//!
//! - Auth header: `Authorization: Discogs token=<token>` (exposed from `&SecretValue` only when
//!   building the request header, marked sensitive; NEVER sent as `?token=` in the URL, and NEVER
//!   logged or echoed in `Debug`, `Display`, or errors).
//! - Required header: `User-Agent: SoulSync/2.0`.
//! - Endpoints (RFC 3986 path-segment percent-encoded `{username}` and `{release_id}`):
//!   - Collection folder 0: `GET {base_url}/users/{username}/collection/folders/0/releases?page={page}&per_page=100`
//!   - Wantlist: `GET {base_url}/users/{username}/wants?page={page}&per_page=100`
//!   - Single release: `GET {base_url}/releases/{release_id}` (10-second timeout)
//! - Rate limits: 60 authenticated requests per 60-second moving window. Paces proactively when
//!   `X-Discogs-Ratelimit-Remaining <= 1`, honors integer `Retry-After` on HTTP 429 when present
//!   (up to the bounded wait cap), and falls back to bounded exponential backoff when `Retry-After`
//!   is absent.
//! - Unconfirmed fields (`unavailable`, `locked`): [`WireDiscogsItem`] and
//!   [`WireBasicInformation`] deserialize `unavailable` and `locked` with a tolerant helper
//!   accepting absent, `null`, or boolean values (and ignoring non-boolean values without failing
//!   deserialization), and [`WireMaybeDiscogsItem`] isolates malformed array elements so one bad
//!   entry never crashes the page (`CODING_STANDARDS.md` rule 6: zero `serde_json::Value` crosses
//!   the module seam).

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, RETRY_AFTER, USER_AGENT};
use reqwest::{StatusCode, Url};
use serde::{de, Deserialize, Deserializer};
use soulsync_core::secrets::SecretValue;
use tokio::time::Instant;
use tracing::{debug, warn};

use super::types::{
    DiscogsArtist, DiscogsBasicInformation, DiscogsError, DiscogsPagination, DiscogsReleaseDetails,
    DiscogsReleaseItem, DiscogsReleasePage, DiscogsReleaseTrackEntry, DEFAULT_DISCOGS_BASE_URL,
    DISCOGS_LIST_TIMEOUT, DISCOGS_PAGE_SIZE, DISCOGS_RELEASE_TIMEOUT, DISCOGS_USER_AGENT,
};
use super::{DiscogsClient, DiscogsFuture};

/// RFC 3986 unreserved characters kept unencoded inside a single path segment.
///
/// Matches Python's `urllib.parse.quote(s, safe="")` (`dashboard/routes/api_sources.py:661`).
const PATH_SEGMENT_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

const MAX_ERROR_DETAIL_CHARS: usize = 512;
const DEFAULT_RETRY_BASE_BACKOFF: Duration = Duration::from_secs(1);
const DEFAULT_MAX_RETRY_WAIT: Duration = Duration::from_secs(60);
const DEFAULT_LOW_REMAINING_PACE: Duration = Duration::from_secs(1);
const DEFAULT_ZERO_REMAINING_PACE: Duration = Duration::from_secs(2);

/// Configuration for [`HttpDiscogsClient`].
///
/// Holds zero secrets; personal access tokens are supplied per call from
/// [`crate::settings::EngineSettings`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpDiscogsConfig {
    /// Discogs API base URL (injectable for loopback HTTP tests).
    pub base_url: String,
    /// Non-generic RFC 1945 `User-Agent` header (`"SoulSync/2.0"`).
    pub user_agent: String,
    /// Timeout for paginated collection and wantlist requests (30s).
    pub list_timeout: Duration,
    /// Timeout for single-release tracklist requests (10s).
    pub release_timeout: Duration,
    /// Maximum retry attempts on HTTP 429 / 5xx responses.
    pub max_retries: u32,
}

impl Default for HttpDiscogsConfig {
    fn default() -> Self {
        Self {
            base_url: DEFAULT_DISCOGS_BASE_URL.to_string(),
            user_agent: DISCOGS_USER_AGENT.to_string(),
            list_timeout: DISCOGS_LIST_TIMEOUT,
            release_timeout: DISCOGS_RELEASE_TIMEOUT,
            max_retries: 3,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct RateLimitPolicy {
    base_backoff: Duration,
    max_retry_wait: Duration,
    low_remaining_pace: Duration,
    zero_remaining_pace: Duration,
}

impl Default for RateLimitPolicy {
    fn default() -> Self {
        Self {
            base_backoff: DEFAULT_RETRY_BASE_BACKOFF,
            max_retry_wait: DEFAULT_MAX_RETRY_WAIT,
            low_remaining_pace: DEFAULT_LOW_REMAINING_PACE,
            zero_remaining_pace: DEFAULT_ZERO_REMAINING_PACE,
        }
    }
}

#[derive(Debug, Default)]
struct RateLimitState {
    next_allowed_at: Option<Instant>,
}

/// Deserialize an optional boolean field defensively: accepts `true`, `false`, `null`, missing, or
/// unexpected scalar/container types (yielding `None` instead of failing the whole page).
fn deserialize_optional_bool_lenient<'de, D>(deserializer: D) -> Result<Option<bool>, D::Error>
where
    D: Deserializer<'de>,
{
    struct LenientBoolVisitor;

    impl<'de> de::Visitor<'de> for LenientBoolVisitor {
        type Value = Option<bool>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("an optional boolean")
        }

        fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
            Ok(Some(value))
        }

        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D2>(self, deserializer: D2) -> Result<Self::Value, D2::Error>
        where
            D2: Deserializer<'de>,
        {
            deserializer.deserialize_any(self)
        }

        fn visit_str<E>(self, _v: &str) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_i64<E>(self, _v: i64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_u64<E>(self, _v: u64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_f64<E>(self, _v: f64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: de::SeqAccess<'de>,
        {
            while seq.next_element::<de::IgnoredAny>()?.is_some() {}
            Ok(None)
        }

        fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
        where
            A: de::MapAccess<'de>,
        {
            while map
                .next_entry::<de::IgnoredAny, de::IgnoredAny>()?
                .is_some()
            {}
            Ok(None)
        }
    }

    deserializer.deserialize_option(LenientBoolVisitor)
}

/// Deserialize an optional string field defensively: accepts strings, `null`, missing, or
/// unexpected JSON types (yielding `None` instead of failing the whole item/page).
fn deserialize_optional_string_lenient<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    struct LenientStringVisitor;

    impl<'de> de::Visitor<'de> for LenientStringVisitor {
        type Value = Option<String>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("an optional string")
        }

        fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
            Ok(Some(value.to_string()))
        }

        fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
            Ok(Some(value))
        }

        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D2>(self, deserializer: D2) -> Result<Self::Value, D2::Error>
        where
            D2: Deserializer<'de>,
        {
            deserializer.deserialize_any(self)
        }

        fn visit_bool<E>(self, _v: bool) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_i64<E>(self, _v: i64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_u64<E>(self, _v: u64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_f64<E>(self, _v: f64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: de::SeqAccess<'de>,
        {
            while seq.next_element::<de::IgnoredAny>()?.is_some() {}
            Ok(None)
        }

        fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
        where
            A: de::MapAccess<'de>,
        {
            while map
                .next_entry::<de::IgnoredAny, de::IgnoredAny>()?
                .is_some()
            {}
            Ok(None)
        }
    }

    deserializer.deserialize_option(LenientStringVisitor)
}

/// Deserialize an optional numeric release ID that may arrive as a JSON integer or numeric string.
fn deserialize_optional_u64_lenient<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum IdWire {
        Int(u64),
        Text(String),
        Other(de::IgnoredAny),
    }

    let wire = Option::<IdWire>::deserialize(deserializer)?;
    Ok(match wire {
        Some(IdWire::Int(n)) => Some(n),
        Some(IdWire::Text(s)) => s.trim().parse::<u64>().ok(),
        Some(IdWire::Other(_)) | None => None,
    })
}

/// Private wire struct for `basic_information.artists[]`.
#[derive(Debug, Deserialize)]
struct WireDiscogsArtist {
    #[serde(default, deserialize_with = "deserialize_optional_string_lenient")]
    name: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum WireMaybeDiscogsArtist {
    Artist(WireDiscogsArtist),
    Malformed(de::IgnoredAny),
}

fn deserialize_artists_lenient<'de, D>(deserializer: D) -> Result<Vec<WireDiscogsArtist>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum ArtistsWire {
        List(Vec<WireMaybeDiscogsArtist>),
        Other(de::IgnoredAny),
    }

    let wire = Option::<ArtistsWire>::deserialize(deserializer)?;
    Ok(match wire {
        Some(ArtistsWire::List(entries)) => entries
            .into_iter()
            .filter_map(|entry| match entry {
                WireMaybeDiscogsArtist::Artist(artist) => Some(artist),
                WireMaybeDiscogsArtist::Malformed(_) => None,
            })
            .collect(),
        Some(ArtistsWire::Other(_)) | None => Vec::new(),
    })
}

/// Private wire struct for Discogs `pagination`.
#[derive(Debug, Deserialize)]
struct WireDiscogsPagination {
    page: u32,
    pages: u32,
    #[serde(default)]
    per_page: u32,
    #[serde(default)]
    items: u64,
}

impl From<WireDiscogsPagination> for DiscogsPagination {
    fn from(wire: WireDiscogsPagination) -> Self {
        Self {
            page: wire.page,
            pages: wire.pages,
            per_page: wire.per_page,
            items: wire.items,
        }
    }
}

/// Private wire struct for `basic_information` (handles both confirmed and unconfirmed fields).
#[derive(Debug, Default, Deserialize)]
struct WireBasicInformation {
    #[serde(default, deserialize_with = "deserialize_optional_u64_lenient")]
    id: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_optional_string_lenient")]
    title: Option<String>,
    #[serde(default, deserialize_with = "deserialize_artists_lenient")]
    artists: Vec<WireDiscogsArtist>,
    #[serde(default, deserialize_with = "deserialize_optional_string_lenient")]
    status: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_bool_lenient")]
    unavailable: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_optional_bool_lenient")]
    locked: Option<bool>,
}

impl From<WireBasicInformation> for DiscogsBasicInformation {
    fn from(wire: WireBasicInformation) -> Self {
        Self {
            id: wire.id,
            title: wire.title,
            artists: wire
                .artists
                .into_iter()
                .filter_map(|artist| {
                    artist
                        .name
                        .filter(|name| !name.trim().is_empty())
                        .map(|name| DiscogsArtist { name })
                })
                .collect(),
            status: wire.status,
            unavailable: wire.unavailable,
            locked: wire.locked,
        }
    }
}

/// Private wire struct for one element in `releases[]` or `wants[]`.
#[derive(Debug, Default, Deserialize)]
struct WireDiscogsItem {
    #[serde(default, deserialize_with = "deserialize_optional_u64_lenient")]
    id: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_optional_string_lenient")]
    status: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_bool_lenient")]
    unavailable: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_optional_bool_lenient")]
    locked: Option<bool>,
    #[serde(default)]
    basic_information: Option<WireBasicInformation>,
}

impl From<WireDiscogsItem> for DiscogsReleaseItem {
    fn from(wire: WireDiscogsItem) -> Self {
        Self {
            id: wire.id,
            status: wire.status,
            unavailable: wire.unavailable,
            locked: wire.locked,
            basic_information: wire.basic_information.map(Into::into),
        }
    }
}

/// Private tolerant wrapper for array elements in `releases[]` / `wants[]` so a `null` or
/// malformed item skips cleanly without poisoning the rest of the page.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum WireMaybeDiscogsItem {
    Item(Box<WireDiscogsItem>),
    Malformed(de::IgnoredAny),
}

#[derive(Debug, Deserialize)]
struct WireCollectionPage {
    pagination: WireDiscogsPagination,
    releases: Vec<WireMaybeDiscogsItem>,
}

#[derive(Debug, Deserialize)]
struct WireWantlistPage {
    pagination: WireDiscogsPagination,
    wants: Vec<WireMaybeDiscogsItem>,
}

#[derive(Debug, Deserialize)]
struct WireReleaseTrack {
    #[serde(default, deserialize_with = "deserialize_optional_string_lenient")]
    position: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_string_lenient")]
    title: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_string_lenient")]
    duration: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_string_lenient")]
    type_: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum WireMaybeReleaseTrack {
    Track(WireReleaseTrack),
    Malformed(de::IgnoredAny),
}

fn deserialize_release_tracklist_lenient<'de, D>(
    deserializer: D,
) -> Result<Vec<WireReleaseTrack>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum TracklistWire {
        List(Vec<WireMaybeReleaseTrack>),
        Other(de::IgnoredAny),
    }

    let wire = Option::<TracklistWire>::deserialize(deserializer)?;
    Ok(match wire {
        Some(TracklistWire::List(entries)) => entries
            .into_iter()
            .filter_map(|entry| match entry {
                WireMaybeReleaseTrack::Track(track) => Some(track),
                WireMaybeReleaseTrack::Malformed(_) => None,
            })
            .collect(),
        Some(TracklistWire::Other(_)) | None => Vec::new(),
    })
}

#[derive(Debug, Deserialize)]
struct WireReleaseDetails {
    id: u64,
    #[serde(default, deserialize_with = "deserialize_optional_string_lenient")]
    title: Option<String>,
    #[serde(default, deserialize_with = "deserialize_release_tracklist_lenient")]
    tracklist: Vec<WireReleaseTrack>,
}

#[derive(Debug, Deserialize)]
struct WireDiscogsErrorBody {
    #[serde(default, deserialize_with = "deserialize_optional_string_lenient")]
    message: Option<String>,
}

/// Production [`DiscogsClient`] backed by `reqwest::Client` (`rustls`).
#[derive(Clone)]
pub struct HttpDiscogsClient {
    config: HttpDiscogsConfig,
    client: reqwest::Client,
    rate_limit: Arc<Mutex<RateLimitState>>,
    policy: RateLimitPolicy,
}

impl fmt::Debug for HttpDiscogsClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpDiscogsClient")
            .field("config", &self.config)
            .finish()
    }
}

impl HttpDiscogsClient {
    /// Construct an HTTP Discogs client from `config`.
    pub fn new(mut config: HttpDiscogsConfig) -> Result<Self, DiscogsError> {
        let trimmed_base = config.base_url.trim().trim_end_matches('/').to_string();
        if trimmed_base.is_empty() {
            return Err(DiscogsError::HttpClientBuild(
                "Discogs base URL must not be empty".to_string(),
            ));
        }
        let parsed = Url::parse(&trimmed_base).map_err(|err| {
            DiscogsError::HttpClientBuild(format!("invalid Discogs base URL: {err}"))
        })?;
        if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
            return Err(DiscogsError::HttpClientBuild(
                "Discogs base URL must use http or https with a host".to_string(),
            ));
        }
        let trimmed_ua = config.user_agent.trim().to_string();
        if trimmed_ua.is_empty() {
            return Err(DiscogsError::HttpClientBuild(
                "Discogs User-Agent must not be empty".to_string(),
            ));
        }
        let ua_header = HeaderValue::from_str(&trimmed_ua).map_err(|_| {
            DiscogsError::HttpClientBuild(
                "Discogs User-Agent contains invalid HTTP header characters".to_string(),
            )
        })?;
        if config.list_timeout.is_zero() || config.release_timeout.is_zero() {
            return Err(DiscogsError::HttpClientBuild(
                "Discogs HTTP timeouts must be positive".to_string(),
            ));
        }

        config.base_url = trimmed_base;
        config.user_agent = trimmed_ua;

        let mut default_headers = HeaderMap::new();
        default_headers.insert(USER_AGENT, ua_header);
        default_headers.insert(ACCEPT, HeaderValue::from_static("application/json"));

        // Follow no redirect, so the Discogs token never reaches another host. A 3xx answer
        // becomes `DiscogsError::ApiError` with its status.
        let mut builder = reqwest::Client::builder()
            .default_headers(default_headers)
            .redirect(reqwest::redirect::Policy::none());
        if is_loopback_host(parsed.host_str()) {
            builder = builder.no_proxy();
        }
        let client = builder
            .build()
            .map_err(|err| DiscogsError::HttpClientBuild(err.to_string()))?;

        Ok(Self {
            config,
            client,
            rate_limit: Arc::new(Mutex::new(RateLimitState::default())),
            policy: RateLimitPolicy::default(),
        })
    }

    /// Construct an HTTP Discogs client with default production settings.
    pub fn default_client() -> Result<Self, DiscogsError> {
        Self::new(HttpDiscogsConfig::default())
    }

    /// Configured Discogs API base URL.
    pub fn base_url(&self) -> &str {
        &self.config.base_url
    }

    async fn wait_for_rate_limit_slot(&self) {
        let deadline = self
            .rate_limit
            .lock()
            .ok()
            .and_then(|guard| guard.next_allowed_at);
        if let Some(target) = deadline {
            let now = Instant::now();
            if target > now {
                tokio::time::sleep_until(target).await;
            }
        }
    }

    fn advance_rate_limit_deadline(&self, delay: Duration) {
        if delay.is_zero() {
            return;
        }
        let candidate = Instant::now() + delay;
        if let Ok(mut guard) = self.rate_limit.lock() {
            guard.next_allowed_at = Some(match guard.next_allowed_at {
                Some(existing) if existing > candidate => existing,
                _ => candidate,
            });
        }
    }

    fn record_rate_limit_headers(&self, headers: &HeaderMap) {
        let limit = parse_u32_header(headers, "x-discogs-ratelimit");
        let used = parse_u32_header(headers, "x-discogs-ratelimit-used");
        let remaining = parse_u32_header(headers, "x-discogs-ratelimit-remaining");

        if let Some(rem) = remaining {
            if rem <= 1 {
                let delay = if rem == 0 {
                    self.policy.zero_remaining_pace
                } else {
                    self.policy.low_remaining_pace
                };
                debug!(
                    ratelimit = ?limit,
                    ratelimit_used = ?used,
                    ratelimit_remaining = rem,
                    wait_ms = delay.as_millis() as u64,
                    "pacing subsequent Discogs requests near rate limit"
                );
                self.advance_rate_limit_deadline(delay);
            }
        }
    }

    fn backoff_delay(&self, attempt: u32) -> Duration {
        compute_backoff_delay(self.policy, attempt)
    }

    async fn get_json_text(
        &self,
        url: &str,
        query: &[(&str, String)],
        token: &SecretValue,
        timeout: Duration,
    ) -> Result<String, DiscogsError> {
        let raw_token = token.expose().trim();
        if raw_token.is_empty() {
            return Err(DiscogsError::MissingCredentials);
        }
        let mut auth_header = HeaderValue::from_str(&format!("Discogs token={raw_token}"))
            .map_err(|_| DiscogsError::InvalidRequest {
                message: "Discogs token contains invalid HTTP header characters".to_string(),
            })?;
        auth_header.set_sensitive(true);

        let mut attempt: u32 = 0;
        loop {
            self.wait_for_rate_limit_slot().await;

            let mut request = self
                .client
                .get(url)
                .header(AUTHORIZATION, auth_header.clone())
                .timeout(timeout);
            if !query.is_empty() {
                request = request.query(query);
            }

            let response = request
                .send()
                .await
                .map_err(|err| map_reqwest_error(err, raw_token))?;
            let status = response.status();
            let headers = response.headers().clone();
            let body = response
                .text()
                .await
                .map_err(|err| map_reqwest_error(err, raw_token))?;

            if status.is_success() {
                self.record_rate_limit_headers(&headers);
                return Ok(body);
            }

            if status == StatusCode::TOO_MANY_REQUESTS {
                let retry_after_secs = parse_retry_after_secs(&headers);
                let message = extract_error_message(&body, status, raw_token);

                if attempt >= self.config.max_retries {
                    return Err(DiscogsError::RateLimited {
                        retry_after_secs,
                        message,
                    });
                }

                let delay = match retry_after_secs {
                    Some(secs) => {
                        let requested = Duration::from_secs(secs);
                        if requested > self.policy.max_retry_wait {
                            return Err(DiscogsError::RateLimited {
                                retry_after_secs: Some(secs),
                                message,
                            });
                        }
                        requested
                    }
                    None => self.backoff_delay(attempt),
                };

                self.advance_rate_limit_deadline(delay);
                warn!(
                    attempt = attempt + 1,
                    max_retries = self.config.max_retries,
                    retry_after_secs = ?retry_after_secs,
                    wait_ms = delay.as_millis() as u64,
                    "Discogs returned HTTP 429; waiting before retry"
                );
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                attempt = attempt.saturating_add(1);
                continue;
            }

            if status.is_server_error() {
                let message = extract_error_message(&body, status, raw_token);
                if attempt >= self.config.max_retries {
                    return Err(DiscogsError::ApiError {
                        status: status.as_u16(),
                        message,
                    });
                }
                let delay = self.backoff_delay(attempt);
                warn!(
                    status = status.as_u16(),
                    attempt = attempt + 1,
                    max_retries = self.config.max_retries,
                    wait_ms = delay.as_millis() as u64,
                    "Discogs returned transient server error; waiting before retry"
                );
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                attempt = attempt.saturating_add(1);
                continue;
            }

            let message = extract_error_message(&body, status, raw_token);
            return Err(match status {
                StatusCode::UNAUTHORIZED => DiscogsError::Unauthorized { message },
                StatusCode::FORBIDDEN => DiscogsError::Forbidden { message },
                StatusCode::NOT_FOUND => DiscogsError::NotFound { message },
                StatusCode::UNPROCESSABLE_ENTITY => DiscogsError::InvalidRequest { message },
                other => DiscogsError::ApiError {
                    status: other.as_u16(),
                    message,
                },
            });
        }
    }
}

impl DiscogsClient for HttpDiscogsClient {
    fn get_collection_releases_page<'a>(
        &'a self,
        token: &'a SecretValue,
        username: &'a str,
        page: u32,
    ) -> DiscogsFuture<'a, DiscogsReleasePage> {
        Box::pin(async move {
            let username = username.trim();
            if username.is_empty() {
                return Err(DiscogsError::InvalidRequest {
                    message: "Discogs username must not be empty".to_string(),
                });
            }
            if page == 0 {
                return Err(DiscogsError::InvalidRequest {
                    message: "Discogs page number must be at least 1".to_string(),
                });
            }

            let encoded_user = encode_path_segment(username);
            let url = format!(
                "{}/users/{encoded_user}/collection/folders/0/releases",
                self.config.base_url
            );
            let query = [
                ("page", page.to_string()),
                ("per_page", DISCOGS_PAGE_SIZE.to_string()),
            ];
            let body = self
                .get_json_text(&url, &query, token, self.config.list_timeout)
                .await?;
            let wire: WireCollectionPage =
                serde_json::from_str(&body).map_err(|err| DiscogsError::InvalidResponse {
                    detail: redact_secret(&err.to_string(), token.expose().trim()),
                })?;
            Ok(decode_release_page(wire.pagination, wire.releases))
        })
    }

    fn get_wantlist_releases_page<'a>(
        &'a self,
        token: &'a SecretValue,
        username: &'a str,
        page: u32,
    ) -> DiscogsFuture<'a, DiscogsReleasePage> {
        Box::pin(async move {
            let username = username.trim();
            if username.is_empty() {
                return Err(DiscogsError::InvalidRequest {
                    message: "Discogs username must not be empty".to_string(),
                });
            }
            if page == 0 {
                return Err(DiscogsError::InvalidRequest {
                    message: "Discogs page number must be at least 1".to_string(),
                });
            }

            let encoded_user = encode_path_segment(username);
            let url = format!("{}/users/{encoded_user}/wants", self.config.base_url);
            let query = [
                ("page", page.to_string()),
                ("per_page", DISCOGS_PAGE_SIZE.to_string()),
            ];
            let body = self
                .get_json_text(&url, &query, token, self.config.list_timeout)
                .await?;
            let wire: WireWantlistPage =
                serde_json::from_str(&body).map_err(|err| DiscogsError::InvalidResponse {
                    detail: redact_secret(&err.to_string(), token.expose().trim()),
                })?;
            Ok(decode_release_page(wire.pagination, wire.wants))
        })
    }

    fn get_release<'a>(
        &'a self,
        token: &'a SecretValue,
        release_id: &'a str,
    ) -> DiscogsFuture<'a, DiscogsReleaseDetails> {
        Box::pin(async move {
            let release_id = release_id.trim();
            if release_id.is_empty() {
                return Err(DiscogsError::InvalidRequest {
                    message: "Discogs release ID must not be empty".to_string(),
                });
            }

            let encoded_id = encode_path_segment(release_id);
            let url = format!("{}/releases/{encoded_id}", self.config.base_url);
            let body = self
                .get_json_text(&url, &[], token, self.config.release_timeout)
                .await?;
            let wire: WireReleaseDetails =
                serde_json::from_str(&body).map_err(|err| DiscogsError::InvalidResponse {
                    detail: redact_secret(&err.to_string(), token.expose().trim()),
                })?;
            Ok(DiscogsReleaseDetails {
                id: wire.id,
                title: wire.title.unwrap_or_default(),
                tracklist: wire
                    .tracklist
                    .into_iter()
                    .map(|track| DiscogsReleaseTrackEntry {
                        position: track.position.unwrap_or_default(),
                        title: track.title.unwrap_or_default(),
                        duration: track.duration.unwrap_or_default(),
                        track_type: track.type_,
                    })
                    .collect(),
            })
        })
    }
}

fn decode_release_page(
    pagination: WireDiscogsPagination,
    raw_items: Vec<WireMaybeDiscogsItem>,
) -> DiscogsReleasePage {
    let mut items = Vec::with_capacity(raw_items.len());
    let mut malformed_items = 0;
    for raw in raw_items {
        match raw {
            WireMaybeDiscogsItem::Item(item) => items.push(DiscogsReleaseItem::from(*item)),
            WireMaybeDiscogsItem::Malformed(_) => malformed_items += 1,
        }
    }
    DiscogsReleasePage {
        pagination: DiscogsPagination::from(pagination),
        items,
        malformed_items,
    }
}

fn encode_path_segment(value: &str) -> String {
    utf8_percent_encode(value, PATH_SEGMENT_ENCODE_SET).to_string()
}

fn is_loopback_host(host: Option<&str>) -> bool {
    matches!(host, Some("127.0.0.1" | "localhost" | "::1" | "[::1]"))
}

fn parse_u32_header(headers: &HeaderMap, name: &'static str) -> Option<u32> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .and_then(|text| text.trim().parse::<u32>().ok())
}

fn parse_retry_after_secs(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|text| text.trim().parse::<u64>().ok())
}

fn compute_backoff_delay(policy: RateLimitPolicy, attempt: u32) -> Duration {
    let shift = attempt.min(10);
    let factor = 1u32 << shift;
    policy
        .base_backoff
        .saturating_mul(factor)
        .min(policy.max_retry_wait)
}

fn redact_secret(text: &str, secret: &str) -> String {
    if secret.is_empty() || !text.contains(secret) {
        text.to_string()
    } else {
        text.replace(secret, "[REDACTED]")
    }
}

fn map_reqwest_error(err: reqwest::Error, raw_token: &str) -> DiscogsError {
    let is_timeout = err.is_timeout();
    let sanitized = redact_secret(&err.without_url().to_string(), raw_token);
    if is_timeout {
        DiscogsError::Timeout(sanitized)
    } else {
        DiscogsError::Transport(sanitized)
    }
}

fn extract_error_message(body: &str, status: StatusCode, raw_token: &str) -> String {
    let raw_message = serde_json::from_str::<WireDiscogsErrorBody>(body)
        .ok()
        .and_then(|wire| wire.message)
        .map(|msg| msg.trim().to_string())
        .filter(|msg| !msg.is_empty())
        .unwrap_or_else(|| {
            let trimmed = body.trim();
            if trimmed.is_empty() {
                status
                    .canonical_reason()
                    .unwrap_or("unexpected HTTP status")
                    .to_string()
            } else {
                trimmed.to_string()
            }
        });

    let sanitized = redact_secret(&raw_message, raw_token);
    if sanitized.chars().count() > MAX_ERROR_DETAIL_CHARS {
        let truncated: String = sanitized.chars().take(MAX_ERROR_DETAIL_CHARS).collect();
        format!("{truncated}...")
    } else {
        sanitized
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_collection_page_parses_confirmed_and_unconfirmed_unavailable_locked_shapes() {
        let payload = r#"{
            "pagination": { "page": 1, "pages": 2, "per_page": 100, "items": 6, "urls": {} },
            "releases": [
                {
                    "id": 100001,
                    "basic_information": {
                        "id": 100001,
                        "title": "Standard Discogs Release Without Unconfirmed Keys",
                        "status": "Accepted",
                        "artists": [{ "name": "Example Producer (2)" }]
                    }
                },
                {
                    "id": 100002,
                    "status": "Deleted",
                    "locked": true,
                    "unavailable": false,
                    "basic_information": {
                        "id": "100002",
                        "title": "[Deleted]",
                        "unavailable": true,
                        "locked": null
                    }
                },
                {
                    "id": 100003,
                    "unavailable": "true",
                    "locked": 1,
                    "basic_information": {
                        "id": 100003,
                        "title": "String And Numeric Unconfirmed Keys",
                        "unavailable": 0.5,
                        "locked": ["yes"],
                        "artists": null
                    }
                },
                {
                    "id": 100004,
                    "unavailable": { "reason": "moderation" },
                    "locked": [],
                    "basic_information": {
                        "id": 100004,
                        "title": "Object And Array Unconfirmed Keys",
                        "unavailable": { "flag": true },
                        "locked": "false",
                        "status": 403,
                        "artists": [null, "bad", { "name": "Survivor (5)" }]
                    }
                },
                null,
                "malformed-entry"
            ]
        }"#;

        let parsed: WireCollectionPage =
            serde_json::from_str(payload).expect("parse mixed Discogs collection page");
        let page = decode_release_page(parsed.pagination, parsed.releases);
        assert_eq!(page.pagination.page, 1);
        assert_eq!(page.pagination.pages, 2);
        assert_eq!(page.items.len(), 4);
        assert_eq!(page.malformed_items, 2);

        // Item 0: absent unconfirmed keys parse as None.
        assert_eq!(page.items[0].unavailable, None);
        assert_eq!(page.items[0].locked, None);
        assert_eq!(
            page.items[0]
                .basic_information
                .as_ref()
                .and_then(|bi| bi.title.as_deref()),
            Some("Standard Discogs Release Without Unconfirmed Keys")
        );

        // Item 1: present boolean and null keys parse cleanly on both levels.
        assert_eq!(page.items[1].locked, Some(true));
        assert_eq!(page.items[1].unavailable, Some(false));
        assert_eq!(
            page.items[1]
                .basic_information
                .as_ref()
                .and_then(|bi| bi.unavailable),
            Some(true)
        );
        assert_eq!(
            page.items[1]
                .basic_information
                .as_ref()
                .and_then(|bi| bi.locked),
            None
        );
        assert_eq!(
            page.items[1]
                .basic_information
                .as_ref()
                .and_then(|bi| bi.id),
            Some(100002)
        );

        // Item 2 & 3: string/number/array/object types on unconfirmed keys parse as None without
        // failing the page, and null/mixed artists parse cleanly.
        assert_eq!(page.items[2].unavailable, None);
        assert_eq!(page.items[2].locked, None);
        assert_eq!(
            page.items[2]
                .basic_information
                .as_ref()
                .expect("info")
                .artists
                .len(),
            0
        );
        assert_eq!(page.items[3].unavailable, None);
        assert_eq!(page.items[3].locked, None);
        assert_eq!(
            page.items[3]
                .basic_information
                .as_ref()
                .expect("info")
                .artists,
            vec![DiscogsArtist {
                name: "Survivor (5)".to_string()
            }]
        );
    }

    #[test]
    fn http_config_validation_rejects_invalid_inputs() {
        assert!(matches!(
            HttpDiscogsClient::new(HttpDiscogsConfig {
                base_url: "   ".to_string(),
                ..HttpDiscogsConfig::default()
            }),
            Err(DiscogsError::HttpClientBuild(_))
        ));
        assert!(matches!(
            HttpDiscogsClient::new(HttpDiscogsConfig {
                base_url: "ftp://api.discogs.com".to_string(),
                ..HttpDiscogsConfig::default()
            }),
            Err(DiscogsError::HttpClientBuild(_))
        ));
        assert!(matches!(
            HttpDiscogsClient::new(HttpDiscogsConfig {
                user_agent: "   ".to_string(),
                ..HttpDiscogsConfig::default()
            }),
            Err(DiscogsError::HttpClientBuild(_))
        ));
        assert!(matches!(
            HttpDiscogsClient::new(HttpDiscogsConfig {
                release_timeout: Duration::ZERO,
                ..HttpDiscogsConfig::default()
            }),
            Err(DiscogsError::HttpClientBuild(_))
        ));
    }

    #[test]
    fn backoff_is_exponential_bounded_and_overflow_safe() {
        let policy = RateLimitPolicy::default();
        assert_eq!(compute_backoff_delay(policy, 0), Duration::from_secs(1));
        assert_eq!(compute_backoff_delay(policy, 1), Duration::from_secs(2));
        assert_eq!(compute_backoff_delay(policy, 2), Duration::from_secs(4));
        assert_eq!(compute_backoff_delay(policy, 3), Duration::from_secs(8));
        assert_eq!(compute_backoff_delay(policy, 6), Duration::from_secs(60));
        assert_eq!(
            compute_backoff_delay(policy, u32::MAX),
            Duration::from_secs(60)
        );
    }

    #[test]
    fn secret_redaction_scrubs_every_occurrence() {
        let token = "SECRET_DISCOGS_TOKEN_123";
        let message = format!("failed auth for {token} and {token}");
        let redacted = redact_secret(&message, token);
        assert!(!redacted.contains(token));
        assert_eq!(redacted, "failed auth for [REDACTED] and [REDACTED]");
    }
}
