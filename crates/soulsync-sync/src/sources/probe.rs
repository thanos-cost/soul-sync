//! Source probing (`POST /api/sources/probe`) and shared YouTube/Spotify oEmbed port.
//!
//! # Architecture and design choice
//!
//! Under Phase 4 Branch B, both [`SourceProbe`] (playlist
//! title lookup for YouTube and Spotify) and [`super::YoutubeSource`] (incomplete-title
//! enrichment reading `author_name` with an empty description) query public oEmbed endpoints with
//! `User-Agent: SoulSync/2.0`. Putting [`OEmbedClient`] here gives both callers one object-safe
//! port, one [`HttpOEmbedClient`] (`reqwest` + `rustls`, 5-second timeout, private wire struct per
//! `CODING_STANDARDS.md` rule 6), and one [`FakeOEmbedClient`] for automated tests.

use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, USER_AGENT};
use serde::{Deserialize, Serialize};
use url::{Host, Url};

use crate::songs::SourceType;

use super::types::DiscogsListType;

/// Default YouTube oEmbed endpoint.
pub const DEFAULT_YOUTUBE_OEMBED_URL: &str = "https://www.youtube.com/oembed";

/// Default Spotify oEmbed endpoint.
pub const DEFAULT_SPOTIFY_OEMBED_URL: &str = "https://open.spotify.com/oembed";

/// `User-Agent` sent on oEmbed requests matching `dashboard/routes/api_sources.py:352`.
pub const OEMBED_USER_AGENT: &str = "SoulSync/2.0";

/// Default timeout for source probing and oEmbed lookups matching `dashboard/routes/api_sources.py:353` (5s).
pub const DEFAULT_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum response body accepted from an oEmbed endpoint (256 KiB).
const MAX_OEMBED_RESPONSE_BYTES: usize = 256 * 1024;

/// Provider targeted by an [`OEmbedClient`] lookup.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OEmbedProvider {
    Youtube,
    Spotify,
}

/// Typed subset of an oEmbed 1.0 JSON response (`title` for [`SourceProbe`], `author_name` for
/// Branch B YouTube enrichment).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OEmbedMetadata {
    pub title: Option<String>,
    pub author_name: Option<String>,
}

/// Typed input for [`SourceProbe::probe`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProbeSourceInput {
    Youtube {
        playlist_url: String,
    },
    Spotify {
        playlist_url: String,
    },
    Discogs {
        username: String,
        list_type: DiscogsListType,
    },
    Textfile,
}

/// Successful probe output matching `ProbeSourceResponse` in `webapp/src/types/sync.ts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeSourceResult {
    pub name: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub track_count: Option<usize>,
}

/// Typed errors returned by [`OEmbedClient`] and [`SourceProbe`].
///
/// Neither `Display` nor `Debug` ever emits raw query strings, tokens, keys, or upstream error
/// response bodies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProbeError {
    /// Probing is not supported for this source type (such as `Textfile`).
    UnsupportedSourceType(SourceType),
    /// Required probe parameter (`playlist_url` or `username`) was missing or blank.
    Validation(String),
    /// Constructing the `reqwest::Client` failed.
    HttpClientBuild(String),
    /// Network or timeout failure reaching the oEmbed endpoint.
    Transport(String),
    /// Upstream oEmbed endpoint returned a non-success HTTP status (400, 401, 404, 5xx).
    UpstreamHttp { status: u16, detail: String },
    /// oEmbed response body was not valid JSON matching the typed wire struct.
    InvalidResponse(String),
    /// oEmbed succeeded with HTTP 200 but omitted or returned a blank `title`.
    TitleNotFound,
    /// An internal fake oEmbed mutex was poisoned.
    LockPoisoned,
}

impl fmt::Display for ProbeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedSourceType(source_type) => write!(
                f,
                "probe is only supported for youtube, spotify, or discogs (got {source_type})"
            ),
            Self::Validation(detail) => write!(f, "invalid probe input: {detail}"),
            Self::HttpClientBuild(detail) => {
                write!(f, "failed to build probe HTTP client: {detail}")
            }
            Self::Transport(detail) => write!(f, "probe request failed: {detail}"),
            Self::UpstreamHttp { status, detail } => {
                write!(f, "probe endpoint returned HTTP {status}: {detail}")
            }
            Self::InvalidResponse(detail) => write!(f, "invalid probe response: {detail}"),
            Self::TitleNotFound => write!(f, "could not detect playlist title"),
            Self::LockPoisoned => write!(f, "probe client lock poisoned"),
        }
    }
}

impl Error for ProbeError {}

/// Object-safe boxed future returned by [`OEmbedClient`] methods.
pub type OEmbedFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, ProbeError>> + Send + 'a>>;

/// Object-safe port for unauthenticated YouTube and Spotify oEmbed lookups.
pub trait OEmbedClient: Send + Sync {
    /// Query `provider`'s oEmbed endpoint for `target_url` and decode typed metadata.
    fn fetch_oembed<'a>(
        &'a self,
        provider: OEmbedProvider,
        target_url: &'a str,
    ) -> OEmbedFuture<'a, OEmbedMetadata>;
}

/// Configuration for [`HttpOEmbedClient`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpOEmbedConfig {
    /// YouTube oEmbed endpoint URL (injectable for loopback HTTP tests).
    pub youtube_oembed_url: String,
    /// Spotify oEmbed endpoint URL (injectable for loopback HTTP tests).
    pub spotify_oembed_url: String,
    /// `User-Agent` header (`"SoulSync/2.0"`).
    pub user_agent: String,
    /// Per-request timeout (5 seconds).
    pub timeout: Duration,
}

impl Default for HttpOEmbedConfig {
    fn default() -> Self {
        Self {
            youtube_oembed_url: DEFAULT_YOUTUBE_OEMBED_URL.to_string(),
            spotify_oembed_url: DEFAULT_SPOTIFY_OEMBED_URL.to_string(),
            user_agent: OEMBED_USER_AGENT.to_string(),
            timeout: DEFAULT_PROBE_TIMEOUT,
        }
    }
}

/// Private wire struct for YouTube and Spotify oEmbed JSON responses (`CODING_STANDARDS.md` rule 6).
///
/// Uses a custom map-only `Deserialize` implementation so non-object JSON values such as arrays
/// (`["a", "b"]`) are rejected as invalid oEmbed payloads instead of deserializing positionally.
#[derive(Debug, Default)]
struct WireOEmbedResponse {
    title: Option<String>,
    author_name: Option<String>,
}

impl<'de> Deserialize<'de> for WireOEmbedResponse {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct WireOEmbedVisitor;

        impl<'de> serde::de::Visitor<'de> for WireOEmbedVisitor {
            type Value = WireOEmbedResponse;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an oEmbed JSON object")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut out = WireOEmbedResponse::default();
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "title" => {
                            out.title = map.next_value::<Option<String>>()?;
                        }
                        "author_name" => {
                            out.author_name = map.next_value::<Option<String>>()?;
                        }
                        _ => {
                            let _ = map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(out)
            }
        }

        deserializer.deserialize_map(WireOEmbedVisitor)
    }
}

fn validate_endpoint_url(raw: &str, label: &str) -> Result<Url, ProbeError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ProbeError::HttpClientBuild(format!(
            "{label} oEmbed URL must not be empty"
        )));
    }
    let parsed = Url::parse(trimmed).map_err(|_| {
        ProbeError::HttpClientBuild(format!("{label} oEmbed URL is not a valid URL"))
    })?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host().is_none() {
        return Err(ProbeError::HttpClientBuild(format!(
            "{label} oEmbed URL must use http or https with a host"
        )));
    }
    Ok(parsed)
}

fn is_loopback_url(url: &Url) -> bool {
    match url.host() {
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        Some(Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

fn sanitize_reqwest_error(err: &reqwest::Error) -> String {
    if err.is_timeout() {
        "request timed out".to_string()
    } else if err.is_connect() {
        "connection failed".to_string()
    } else if err.is_redirect() {
        "redirect limit exceeded".to_string()
    } else if err.is_body() {
        "failed to read response body".to_string()
    } else if err.is_decode() {
        "failed to decode response body".to_string()
    } else if err.is_request() {
        "HTTP request error".to_string()
    } else {
        "network transport error".to_string()
    }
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

fn trim_non_empty(raw: Option<String>) -> Option<String> {
    raw.map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

/// Production [`OEmbedClient`] backed by `reqwest::Client` (`rustls`).
#[derive(Debug, Clone)]
pub struct HttpOEmbedClient {
    config: HttpOEmbedConfig,
    client: reqwest::Client,
    youtube_url: Url,
    spotify_url: Url,
}

impl HttpOEmbedClient {
    /// Construct an HTTP oEmbed client from `config`.
    pub fn new(config: HttpOEmbedConfig) -> Result<Self, ProbeError> {
        if config.timeout.is_zero() {
            return Err(ProbeError::HttpClientBuild(
                "probe timeout must be positive".to_string(),
            ));
        }

        let youtube_url = validate_endpoint_url(&config.youtube_oembed_url, "YouTube")?;
        let spotify_url = validate_endpoint_url(&config.spotify_oembed_url, "Spotify")?;

        let user_agent = config.user_agent.trim();
        if user_agent.is_empty() {
            return Err(ProbeError::HttpClientBuild(
                "probe User-Agent must not be empty".to_string(),
            ));
        }
        let user_agent_header = HeaderValue::from_str(user_agent).map_err(|_| {
            ProbeError::HttpClientBuild(
                "probe User-Agent contains invalid header characters".to_string(),
            )
        })?;

        let mut headers = HeaderMap::new();
        headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
        headers.insert(USER_AGENT, user_agent_header);

        let mut builder = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(config.timeout)
            .redirect(reqwest::redirect::Policy::limited(5));
        if is_loopback_url(&youtube_url) || is_loopback_url(&spotify_url) {
            builder = builder.no_proxy();
        }
        let client = builder
            .build()
            .map_err(|err| ProbeError::HttpClientBuild(sanitize_reqwest_error(&err)))?;

        Ok(Self {
            config,
            client,
            youtube_url,
            spotify_url,
        })
    }

    /// Construct an HTTP oEmbed client with default production URLs and 5-second timeout.
    pub fn default_client() -> Result<Self, ProbeError> {
        Self::new(HttpOEmbedConfig::default())
    }

    /// Configured YouTube oEmbed endpoint URL.
    pub fn youtube_oembed_url(&self) -> &str {
        &self.config.youtube_oembed_url
    }

    /// Configured Spotify oEmbed endpoint URL.
    pub fn spotify_oembed_url(&self) -> &str {
        &self.config.spotify_oembed_url
    }

    fn build_request_url(&self, provider: OEmbedProvider, target_url: &str) -> Url {
        let mut url = match provider {
            OEmbedProvider::Youtube => self.youtube_url.clone(),
            OEmbedProvider::Spotify => self.spotify_url.clone(),
        };
        {
            let mut pairs = url.query_pairs_mut();
            pairs.append_pair("url", target_url);
            if provider == OEmbedProvider::Youtube {
                pairs.append_pair("format", "json");
            }
        }
        url
    }
}

impl OEmbedClient for HttpOEmbedClient {
    fn fetch_oembed<'a>(
        &'a self,
        provider: OEmbedProvider,
        target_url: &'a str,
    ) -> OEmbedFuture<'a, OEmbedMetadata> {
        Box::pin(async move {
            let trimmed = target_url.trim();
            if trimmed.is_empty() {
                return Err(ProbeError::Validation(
                    "playlist_url is required".to_string(),
                ));
            }

            let request_url = self.build_request_url(provider, trimmed);
            let mut response = self
                .client
                .get(request_url)
                .send()
                .await
                .map_err(|err| ProbeError::Transport(sanitize_reqwest_error(&err)))?;

            let status = response.status();
            if !status.is_success() {
                let detail = status
                    .canonical_reason()
                    .unwrap_or("request failed")
                    .to_ascii_lowercase();
                return Err(ProbeError::UpstreamHttp {
                    status: status.as_u16(),
                    detail,
                });
            }

            if let Some(len) = response.content_length() {
                if len > MAX_OEMBED_RESPONSE_BYTES as u64 {
                    return Err(ProbeError::InvalidResponse(
                        "oEmbed response body exceeded size limit".to_string(),
                    ));
                }
            }

            let mut body = Vec::new();
            while let Some(chunk) = response
                .chunk()
                .await
                .map_err(|err| ProbeError::Transport(sanitize_reqwest_error(&err)))?
            {
                if body.len().saturating_add(chunk.len()) > MAX_OEMBED_RESPONSE_BYTES {
                    return Err(ProbeError::InvalidResponse(
                        "oEmbed response body exceeded size limit".to_string(),
                    ));
                }
                body.extend_from_slice(&chunk);
            }

            let wire: WireOEmbedResponse = serde_json::from_slice(&body)
                .map_err(|err| ProbeError::InvalidResponse(describe_json_error(&err)))?;

            Ok(OEmbedMetadata {
                title: trim_non_empty(wire.title),
                author_name: trim_non_empty(wire.author_name),
            })
        })
    }
}

#[derive(Debug, Default)]
struct FakeOEmbedState {
    responses: HashMap<(OEmbedProvider, String), Result<OEmbedMetadata, ProbeError>>,
    error: Option<ProbeError>,
    recorded_calls: Vec<(OEmbedProvider, String)>,
}

/// Programmable in-memory fake [`OEmbedClient`] for [`SourceProbe`] and [`super::YoutubeSource`]
/// tests.
#[derive(Debug, Default)]
pub struct FakeOEmbedClient {
    state: Mutex<FakeOEmbedState>,
}

impl FakeOEmbedClient {
    /// Construct an empty fake oEmbed client.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a canned [`OEmbedMetadata`] result for `(provider, target_url)`.
    pub fn set_response(
        &self,
        provider: OEmbedProvider,
        target_url: impl Into<String>,
        metadata: Result<OEmbedMetadata, ProbeError>,
    ) -> Result<(), ProbeError> {
        let mut guard = self.state.lock().map_err(|_| ProbeError::LockPoisoned)?;
        guard
            .responses
            .insert((provider, target_url.into()), metadata);
        Ok(())
    }

    /// Force every `fetch_oembed` call to fail with `error`.
    pub fn set_error(&self, error: Option<ProbeError>) -> Result<(), ProbeError> {
        let mut guard = self.state.lock().map_err(|_| ProbeError::LockPoisoned)?;
        guard.error = error;
        Ok(())
    }

    /// Return all `(provider, target_url)` lookups recorded in call order.
    pub fn recorded_calls(&self) -> Result<Vec<(OEmbedProvider, String)>, ProbeError> {
        let guard = self.state.lock().map_err(|_| ProbeError::LockPoisoned)?;
        Ok(guard.recorded_calls.clone())
    }
}

impl OEmbedClient for FakeOEmbedClient {
    fn fetch_oembed<'a>(
        &'a self,
        provider: OEmbedProvider,
        target_url: &'a str,
    ) -> OEmbedFuture<'a, OEmbedMetadata> {
        let result = (|| {
            let mut guard = self.state.lock().map_err(|_| ProbeError::LockPoisoned)?;
            guard
                .recorded_calls
                .push((provider, target_url.to_string()));
            if let Some(err) = &guard.error {
                return Err(err.clone());
            }
            match guard.responses.get(&(provider, target_url.to_string())) {
                Some(entry) => entry.clone(),
                None => Err(ProbeError::UpstreamHttp {
                    status: 404,
                    detail: "not found".to_string(),
                }),
            }
        })();
        Box::pin(async move { result })
    }
}

/// Service implementing `POST /api/sources/probe` (`dashboard/routes/api_sources.py:321-366`).
#[derive(Clone)]
pub struct SourceProbe {
    oembed: Arc<dyn OEmbedClient>,
    timeout: Duration,
}

impl SourceProbe {
    /// Construct a [`SourceProbe`] backed by `oembed` with the default 5-second timeout.
    pub fn new(oembed: Arc<dyn OEmbedClient>) -> Self {
        Self {
            oembed,
            timeout: DEFAULT_PROBE_TIMEOUT,
        }
    }

    #[cfg(test)]
    fn with_timeout(oembed: Arc<dyn OEmbedClient>, timeout: Duration) -> Self {
        Self { oembed, timeout }
    }

    /// Probe a source configuration to suggest a playlist/list display name without saving
    /// anything.
    ///
    /// - `Discogs`: formats `Discogs <username> (<list_type>)` locally with zero network calls.
    /// - `Youtube` / `Spotify`: queries [`OEmbedClient`] under a bounded timeout and extracts
    ///   `title`.
    /// - `Textfile`: returns [`ProbeError::UnsupportedSourceType`].
    pub async fn probe(&self, input: &ProbeSourceInput) -> Result<ProbeSourceResult, ProbeError> {
        match input {
            ProbeSourceInput::Textfile => {
                Err(ProbeError::UnsupportedSourceType(SourceType::Textfile))
            }
            ProbeSourceInput::Discogs {
                username,
                list_type,
            } => {
                let trimmed = username.trim();
                if trimmed.is_empty() {
                    return Err(ProbeError::Validation("username is required".to_string()));
                }
                let title = format!("Discogs {trimmed} ({list_type})");
                Ok(ProbeSourceResult {
                    name: title.clone(),
                    title,
                    track_count: None,
                })
            }
            ProbeSourceInput::Youtube { playlist_url } => {
                self.probe_oembed(OEmbedProvider::Youtube, playlist_url)
                    .await
            }
            ProbeSourceInput::Spotify { playlist_url } => {
                self.probe_oembed(OEmbedProvider::Spotify, playlist_url)
                    .await
            }
        }
    }

    async fn probe_oembed(
        &self,
        provider: OEmbedProvider,
        playlist_url: &str,
    ) -> Result<ProbeSourceResult, ProbeError> {
        let trimmed = playlist_url.trim();
        if trimmed.is_empty() {
            return Err(ProbeError::Validation(
                "playlist_url is required".to_string(),
            ));
        }

        let metadata =
            tokio::time::timeout(self.timeout, self.oembed.fetch_oembed(provider, trimmed))
                .await
                .map_err(|_| ProbeError::Transport("probe request timed out".to_string()))??;

        let title = metadata
            .title
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or(ProbeError::TitleNotFound)?
            .to_string();

        Ok(ProbeSourceResult {
            name: title.clone(),
            title,
            track_count: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::watch;

    use super::*;

    struct HangingOEmbedClient {
        release: watch::Sender<bool>,
    }

    impl OEmbedClient for HangingOEmbedClient {
        fn fetch_oembed<'a>(
            &'a self,
            _provider: OEmbedProvider,
            _target_url: &'a str,
        ) -> OEmbedFuture<'a, OEmbedMetadata> {
            let mut rx = self.release.subscribe();
            Box::pin(async move {
                let _ = rx.wait_for(|&fired| fired).await;
                Ok(OEmbedMetadata {
                    title: Some("Too Late".to_string()),
                    author_name: None,
                })
            })
        }
    }

    #[test]
    fn oembed_client_is_object_safe_and_probe_result_matches_frontend_shape() {
        fn assert_object_safe(_client: &dyn OEmbedClient) {}
        let fake = FakeOEmbedClient::new();
        assert_object_safe(&fake);

        let result = ProbeSourceResult {
            name: "Late Night".to_string(),
            title: "Late Night".to_string(),
            track_count: None,
        };
        assert_eq!(
            serde_json::to_value(&result).expect("serialize probe result"),
            serde_json::json!({ "name": "Late Night", "title": "Late Night" })
        );
    }

    #[tokio::test]
    async fn source_probe_handles_all_providers_and_errors_over_fake_oembed() {
        let fake = Arc::new(FakeOEmbedClient::new());
        let yt_url = "https://www.youtube.com/playlist?list=PL95";
        let sp_url = "https://open.spotify.com/playlist/0000000000000000000001";

        fake.set_response(
            OEmbedProvider::Youtube,
            yt_url,
            Ok(OEmbedMetadata {
                title: Some("  Balearic Sunset Mix  ".to_string()),
                author_name: Some("DJ Example".to_string()),
            }),
        )
        .expect("set youtube response");
        fake.set_response(
            OEmbedProvider::Spotify,
            sp_url,
            Ok(OEmbedMetadata {
                title: Some("Deep Crate Selects".to_string()),
                author_name: None,
            }),
        )
        .expect("set spotify response");

        let probe = SourceProbe::new(fake.clone());

        assert_eq!(
            probe
                .probe(&ProbeSourceInput::Youtube {
                    playlist_url: format!(" {yt_url} "),
                })
                .await
                .expect("youtube probe"),
            ProbeSourceResult {
                name: "Balearic Sunset Mix".to_string(),
                title: "Balearic Sunset Mix".to_string(),
                track_count: None,
            }
        );

        assert_eq!(
            probe
                .probe(&ProbeSourceInput::Spotify {
                    playlist_url: sp_url.to_string(),
                })
                .await
                .expect("spotify probe"),
            ProbeSourceResult {
                name: "Deep Crate Selects".to_string(),
                title: "Deep Crate Selects".to_string(),
                track_count: None,
            }
        );

        assert_eq!(
            probe
                .probe(&ProbeSourceInput::Discogs {
                    username: "selector".to_string(),
                    list_type: DiscogsListType::Collection,
                })
                .await
                .expect("discogs collection probe"),
            ProbeSourceResult {
                name: "Discogs selector (collection)".to_string(),
                title: "Discogs selector (collection)".to_string(),
                track_count: None,
            }
        );
        assert_eq!(
            probe
                .probe(&ProbeSourceInput::Discogs {
                    username: "selector".to_string(),
                    list_type: DiscogsListType::Wantlist,
                })
                .await
                .expect("discogs wantlist probe"),
            ProbeSourceResult {
                name: "Discogs selector (wantlist)".to_string(),
                title: "Discogs selector (wantlist)".to_string(),
                track_count: None,
            }
        );

        assert_eq!(
            probe.probe(&ProbeSourceInput::Textfile).await,
            Err(ProbeError::UnsupportedSourceType(SourceType::Textfile))
        );

        // Only the two oEmbed probes hit the fake client; Discogs and Textfile made zero calls.
        assert_eq!(
            fake.recorded_calls().expect("recorded calls"),
            vec![
                (OEmbedProvider::Youtube, yt_url.to_string()),
                (OEmbedProvider::Spotify, sp_url.to_string()),
            ]
        );

        // Blank title returns TitleNotFound.
        fake.set_response(
            OEmbedProvider::Youtube,
            yt_url,
            Ok(OEmbedMetadata {
                title: Some("   ".to_string()),
                author_name: Some("Channel".to_string()),
            }),
        )
        .expect("set blank title");
        assert_eq!(
            probe
                .probe(&ProbeSourceInput::Youtube {
                    playlist_url: yt_url.to_string(),
                })
                .await,
            Err(ProbeError::TitleNotFound)
        );

        // Forced provider error surfaces cleanly.
        fake.set_error(Some(ProbeError::UpstreamHttp {
            status: 404,
            detail: "not found".to_string(),
        }))
        .expect("set error");
        assert_eq!(
            probe
                .probe(&ProbeSourceInput::Spotify {
                    playlist_url: sp_url.to_string(),
                })
                .await,
            Err(ProbeError::UpstreamHttp {
                status: 404,
                detail: "not found".to_string(),
            })
        );
    }

    #[tokio::test]
    async fn source_probe_enforces_timeout_even_when_oembed_client_stalls() {
        let (release, _rx) = watch::channel(false);
        let hanging = Arc::new(HangingOEmbedClient {
            release: release.clone(),
        });
        let probe = SourceProbe::with_timeout(hanging, Duration::from_millis(40));

        let err = probe
            .probe(&ProbeSourceInput::Youtube {
                playlist_url: "https://www.youtube.com/playlist?list=PLhang&token=SECRET_HANG_95"
                    .to_string(),
            })
            .await
            .expect_err("stalled client must time out");

        release.send_replace(true);
        assert_eq!(
            err,
            ProbeError::Transport("probe request timed out".to_string())
        );
        assert!(!err.to_string().contains("SECRET_HANG_95"));
    }
}
