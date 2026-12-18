//! HTTP adapter for [`super::AnthropicClient`] over `reqwest` (`rustls`, zero OpenSSL).
//!
//! # Verified Anthropic Messages API contract
//!
//! - Endpoint: `POST {base_url}/v1/messages`.
//! - Headers: `x-api-key` (exposed from `&SecretValue` only when building the request header,
//!   marked sensitive, and never logged or echoed in `Debug`, `Display`, or errors),
//!   `anthropic-version: 2026-10-21`, and `content-type: application/json`. No `anthropic-beta`
//!   header is sent.
//! - Request body uses `model` ([`ANTHROPIC_TITLE_PARSER_MODEL`], `"claude-haiku-5-5"`),
//!   `max_tokens: 128`, `"thinking": {"type": "disabled"}` (required because `claude-haiku-5-5`
//!   enables adaptive thinking by default and thinking tokens count against `max_tokens`),
//!   exact system prompts ported from `automator/parser.py` and `automator/sources/textfile.py`,
//!   `messages: [{"role": "user", "content": ...}]` (truncating `description` to
//!   [`CONTEXT_DESCRIPTION_MAX_CHARS`] = 500 characters on context calls), and GA structured
//!   outputs via `output_config.format` (`type: "json_schema"`, `additionalProperties: false`,
//!   `required: ["artist", "title", "version"]`).
//! - Omits `temperature`, `top_p`, and `top_k` (rejected with HTTP 400 in API version
//!   `2026-10-21`).
//! - Selects the response block where `type == "text"` (never blindly `content[0]`) and requires
//!   `stop_reason == Some("end_turn")`.
//! - Retry policy: treats 429 `enforced_spend_limit_reached` as non-retryable, honors
//!   `x-should-retry` next, then retries transport/timeout errors and statuses `408`, `409`,
//!   `429`, and `>= 500` (including `500`, `504`, `529`), honoring `retry-after` when present up
//!   to `max_retries` (default 3).
//! - All JSON wire structs stay private inside this module (`CODING_STANDARDS.md` rule 6).

use std::time::Duration;

use rand::Rng;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{StatusCode, Url};
use serde::{Deserialize, Serialize};
use soulsync_core::secrets::SecretValue;

use super::types::{
    ParsedTitle, TitleParseInput, TitleParserError, ANTHROPIC_API_VERSION,
    ANTHROPIC_TITLE_PARSER_MAX_TOKENS, ANTHROPIC_TITLE_PARSER_MODEL, CONTEXT_DESCRIPTION_MAX_CHARS,
    DEFAULT_ANTHROPIC_BASE_URL, DEFAULT_ANTHROPIC_MAX_RETRIES, DEFAULT_ANTHROPIC_TIMEOUT,
};
use super::{AnthropicClient, AnthropicFuture};

/// Maximum `retry-after` delay honored before failing fast.
///
/// A longer `retry-after`, such as 60 s, ends the call at once with
/// [`TitleParserError::RateLimited`], which switches Anthropic off for the rest of the sync, instead
/// of sleeping through the sync's wait budget.
const MAX_RETRY_AFTER_SECS: u64 = 10;

/// Initial exponential backoff base delay when `retry-after` is absent (matches Anthropic SDK).
const BACKOFF_INITIAL_MS: u64 = 500;

/// Maximum exponential backoff delay before jitter (matches Anthropic SDK).
const BACKOFF_MAX_MS: u64 = 8_000;

/// Cap on sanitized error snippets stored inside [`TitleParserError`].
const MAX_ERROR_DETAIL_CHARS: usize = 512;

/// Exact YouTube title system prompt ported from `automator/parser.py:32-53`.
const YOUTUBE_SYSTEM_PROMPT: &str = "\
You are a music metadata extractor. Given a YouTube video title, extract the artist,
song title, and version qualifier.

Rules:
- Most titles follow \"Artist - Title\" format. Parse accordingly.
- Also handle \"Title by Artist\" format.
- Strip noise words from the title: \"Official Video\", \"Official Audio\", \"Music Video\",
  \"Official Lyric Video\", \"Lyrics\", \"Lyric Video\", \"(HD)\", \"(HQ)\", \"(4K)\",
  year tags like \"(2024)\" or \"[2024]\", and similar boilerplate.
- Version qualifiers like \"Remix\", \"DJ Snake Remix\", \"Live at [venue]\", \"Acoustic\",
  \"Remastered\", \"Radio Edit\" belong in the `version` field, NOT in the `title` field.
  The `title` field should contain only the clean song title without these qualifiers.
  Examples:
    \"Flume - Say It (Illenium Remix)\" -> artist=\"Flume\", title=\"Say It\", version=\"Illenium Remix\"
    \"Radiohead - Creep (Live at Glastonbury 2003)\" -> artist=\"Radiohead\", title=\"Creep\", version=\"Live at Glastonbury 2003\"
    \"Arctic Monkeys - Do I Wanna Know?\" -> artist=\"Arctic Monkeys\", title=\"Do I Wanna Know?\", version=\"\"
- Featured artists: normalize \"ft.\", \"feat.\", \"featuring\" all to \"feat.\" and keep
  in the title field (not the artist field). E.g. \"Get Lucky feat. Pharrell Williams\".
- If the artist cannot be determined from the title alone, use an empty string.
- If there is no version qualifier, use an empty string for `version`.
";

/// Exact YouTube context-enrichment system prompt ported from `automator/parser.py:55-79`.
const YOUTUBE_CONTEXT_SYSTEM_PROMPT: &str = "\
You are a music metadata extractor. Given a YouTube video title plus additional context
(channel name and video description), extract the artist, song title, and version qualifier.

Use the channel name and description to help identify the artist and title when the video
title alone is ambiguous or incomplete.

Rules:
- Most titles follow \"Artist - Title\" format. Parse accordingly.
- Also handle \"Title by Artist\" format.
- Strip noise words from the title: \"Official Video\", \"Official Audio\", \"Music Video\",
  \"Official Lyric Video\", \"Lyrics\", \"Lyric Video\", \"(HD)\", \"(HQ)\", \"(4K)\",
  year tags like \"(2024)\" or \"[2024]\", and similar boilerplate.
- Version qualifiers like \"Remix\", \"DJ Snake Remix\", \"Live at [venue]\", \"Acoustic\",
  \"Remastered\", \"Radio Edit\" belong in the `version` field, NOT in the `title` field.
  The `title` field should contain only the clean song title without these qualifiers.
  Examples:
    \"Flume - Say It (Illenium Remix)\" -> artist=\"Flume\", title=\"Say It\", version=\"Illenium Remix\"
    \"Radiohead - Creep (Live at Glastonbury 2003)\" -> artist=\"Radiohead\", title=\"Creep\", version=\"Live at Glastonbury 2003\"
    \"Arctic Monkeys - Do I Wanna Know?\" -> artist=\"Arctic Monkeys\", title=\"Do I Wanna Know?\", version=\"\"
- Featured artists: normalize \"ft.\", \"feat.\", \"featuring\" all to \"feat.\" and keep
  in the title field (not the artist field). E.g. \"Get Lucky feat. Pharrell Williams\".
- If the artist cannot be determined even with the extra context, use an empty string.
- If there is no version qualifier, use an empty string for `version`.
";

/// Exact malformed textfile line system prompt ported from `automator/sources/textfile.py:38-56`.
const TEXTFILE_SYSTEM_PROMPT: &str = "\
You are a music metadata extractor. Given a text line that is supposed to represent
a song, extract the artist name, song title, and any version qualifier (remix, live, etc.).

The line may be malformed — it might be missing the \" - \" separator, use unusual dashes,
have extra parentheses, or contain noise like track numbers.

Rules:
- Strip leading track numbers (e.g. \"1.\", \"01.\", \"Track 1 -\") from the beginning.
- Most entries follow \"Artist - Title\" format. Parse accordingly.
- Also handle \"Title by Artist\" format.
- Strip noise: extra parentheses content that is not meaningful, unusual punctuation.
- Version qualifiers like \"Remix\", \"Live\", \"Acoustic\", \"Remastered\", \"Radio Edit\"
  belong in the `version` field, NOT in the `title` field.
- Featured artists: normalize \"ft.\", \"feat.\", \"featuring\" to \"feat.\" and keep in title.
- If the artist cannot be determined, use an empty string.
- If there is no version qualifier, use an empty string for `version`.
- apostrophe variants (', `, ') should be normalized to standard apostrophe.
";

/// Configuration for [`HttpAnthropicClient`].
///
/// Holds zero secrets; API keys are supplied per call from [`crate::settings::EngineSettings`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpAnthropicConfig {
    /// Messages API base URL (injectable for loopback HTTP tests).
    pub base_url: String,
    /// Model ID sent in `model` (defaults to [`ANTHROPIC_TITLE_PARSER_MODEL`]).
    pub model: String,
    /// Value sent in the `anthropic-version` header (defaults to [`ANTHROPIC_API_VERSION`]).
    pub api_version: String,
    /// `max_tokens` sent in each request (defaults to [`ANTHROPIC_TITLE_PARSER_MAX_TOKENS`]).
    pub max_tokens: u32,
    /// Per-request timeout (defaults to [`DEFAULT_ANTHROPIC_TIMEOUT`], 30s).
    pub timeout: Duration,
    /// Maximum retry attempts on retryable errors (defaults to [`DEFAULT_ANTHROPIC_MAX_RETRIES`], 3).
    pub max_retries: u32,
}

impl Default for HttpAnthropicConfig {
    fn default() -> Self {
        Self {
            base_url: DEFAULT_ANTHROPIC_BASE_URL.to_string(),
            model: ANTHROPIC_TITLE_PARSER_MODEL.to_string(),
            api_version: ANTHROPIC_API_VERSION.to_string(),
            max_tokens: ANTHROPIC_TITLE_PARSER_MAX_TOKENS,
            timeout: DEFAULT_ANTHROPIC_TIMEOUT,
            max_retries: DEFAULT_ANTHROPIC_MAX_RETRIES,
        }
    }
}

#[derive(Debug, Serialize)]
struct WireMessagesRequest<'a> {
    model: &'a str,
    max_tokens: u32,
    thinking: WireThinkingDisabled,
    system: &'a str,
    messages: [WireMessageParam<'a>; 1],
    output_config: WireOutputConfig,
}

#[derive(Debug, Serialize)]
struct WireThinkingDisabled {
    #[serde(rename = "type")]
    kind: &'static str,
}

#[derive(Debug, Serialize)]
struct WireMessageParam<'a> {
    role: &'static str,
    content: &'a str,
}

#[derive(Debug, Serialize)]
struct WireOutputConfig {
    format: WireOutputFormat,
}

#[derive(Debug, Serialize)]
struct WireOutputFormat {
    #[serde(rename = "type")]
    kind: &'static str,
    schema: WireSongParseSchema,
}

#[derive(Debug, Serialize)]
struct WireSongParseSchema {
    #[serde(rename = "type")]
    kind: &'static str,
    properties: WireSongParseSchemaProperties,
    required: [&'static str; 3],
    #[serde(rename = "additionalProperties")]
    additional_properties: bool,
}

#[derive(Debug, Serialize)]
struct WireSongParseSchemaProperties {
    artist: WireStringProperty,
    title: WireStringProperty,
    version: WireStringProperty,
}

#[derive(Debug, Serialize)]
struct WireStringProperty {
    #[serde(rename = "type")]
    kind: &'static str,
}

#[derive(Debug, Deserialize)]
struct WireMessagesResponse {
    #[serde(default)]
    content: Vec<WireContentBlock>,
    #[serde(default)]
    stop_reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WireContentBlock {
    #[serde(rename = "type")]
    block_type: String,
    #[serde(default)]
    text: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WireSongParseOutput {
    artist: String,
    title: String,
    version: String,
}

#[derive(Debug, Deserialize)]
struct WireAnthropicErrorEnvelope {
    #[serde(default)]
    error: Option<WireAnthropicErrorBody>,
    #[serde(default)]
    request_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WireAnthropicErrorBody {
    #[serde(rename = "type", default)]
    error_type: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    details: Option<WireAnthropicErrorDetails>,
}

#[derive(Debug, Deserialize)]
struct WireAnthropicErrorDetails {
    #[serde(default)]
    error_code: Option<String>,
}

/// Production [`AnthropicClient`] backed by `reqwest::Client` (`rustls`).
#[derive(Debug, Clone)]
pub struct HttpAnthropicClient {
    config: HttpAnthropicConfig,
    client: reqwest::Client,
}

impl HttpAnthropicClient {
    /// Construct an HTTP Anthropic client from `config`.
    pub fn new(mut config: HttpAnthropicConfig) -> Result<Self, TitleParserError> {
        let trimmed_base = config.base_url.trim().trim_end_matches('/').to_string();
        if trimmed_base.is_empty() {
            return Err(TitleParserError::HttpClientBuild(
                "Anthropic base URL must not be empty".to_string(),
            ));
        }
        let parsed_url = Url::parse(&trimmed_base).map_err(|err| {
            TitleParserError::HttpClientBuild(format!("invalid Anthropic base URL: {err}"))
        })?;
        if !matches!(parsed_url.scheme(), "http" | "https") || parsed_url.host_str().is_none() {
            return Err(TitleParserError::HttpClientBuild(
                "Anthropic base URL must use http or https with a host".to_string(),
            ));
        }
        if config.model.trim().is_empty() {
            return Err(TitleParserError::HttpClientBuild(
                "Anthropic model ID must not be empty".to_string(),
            ));
        }
        let trimmed_version = config.api_version.trim().to_string();
        if trimmed_version.is_empty() {
            return Err(TitleParserError::HttpClientBuild(
                "Anthropic API version must not be empty".to_string(),
            ));
        }
        HeaderValue::from_str(&trimmed_version).map_err(|_| {
            TitleParserError::HttpClientBuild(
                "Anthropic API version is not a valid HTTP header value".to_string(),
            )
        })?;
        if config.max_tokens == 0 {
            return Err(TitleParserError::HttpClientBuild(
                "Anthropic max_tokens must be positive".to_string(),
            ));
        }
        if config.timeout.is_zero() {
            return Err(TitleParserError::HttpClientBuild(
                "Anthropic timeout must be positive".to_string(),
            ));
        }

        config.base_url = trimmed_base;
        config.model = config.model.trim().to_string();
        config.api_version = trimmed_version;

        // Follow no redirect: reqwest would resend the custom `x-api-key` header to the new host.
        // A 3xx answer becomes `TitleParserError::ApiError` with its status.
        let mut builder = reqwest::Client::builder()
            .timeout(config.timeout)
            .redirect(reqwest::redirect::Policy::none());
        if is_loopback_url(&parsed_url) {
            builder = builder.no_proxy();
        }
        let client = builder
            .build()
            .map_err(|err| TitleParserError::HttpClientBuild(err.to_string()))?;

        Ok(Self { config, client })
    }

    /// Construct an HTTP Anthropic client with default production settings.
    pub fn default_client() -> Result<Self, TitleParserError> {
        Self::new(HttpAnthropicConfig::default())
    }

    /// Configured Messages API base URL.
    pub fn base_url(&self) -> &str {
        &self.config.base_url
    }

    async fn send_parse_request(
        &self,
        api_key: &SecretValue,
        input: &TitleParseInput,
    ) -> Result<ParsedTitle, TitleParserError> {
        let mut api_key_header = HeaderValue::from_str(api_key.expose()).map_err(|_| {
            TitleParserError::Unauthorized {
                request_id: None,
                message: "Anthropic API key contains invalid HTTP header characters".to_string(),
            }
        })?;
        api_key_header.set_sensitive(true);

        let version_header = HeaderValue::from_str(&self.config.api_version).map_err(|_| {
            TitleParserError::HttpClientBuild(
                "Anthropic API version is not a valid HTTP header value".to_string(),
            )
        })?;

        let (system_prompt, user_content) = build_prompt_pair(input);
        let wire_request = WireMessagesRequest {
            model: &self.config.model,
            max_tokens: self.config.max_tokens,
            thinking: WireThinkingDisabled { kind: "disabled" },
            system: system_prompt,
            messages: [WireMessageParam {
                role: "user",
                content: &user_content,
            }],
            output_config: WireOutputConfig {
                format: WireOutputFormat {
                    kind: "json_schema",
                    schema: WireSongParseSchema {
                        kind: "object",
                        properties: WireSongParseSchemaProperties {
                            artist: WireStringProperty { kind: "string" },
                            title: WireStringProperty { kind: "string" },
                            version: WireStringProperty { kind: "string" },
                        },
                        required: ["artist", "title", "version"],
                        additional_properties: false,
                    },
                },
            },
        };

        let endpoint = format!("{}/v1/messages", self.config.base_url);

        for attempt in 0..=self.config.max_retries {
            let response = match self
                .client
                .post(&endpoint)
                .header(HeaderName::from_static("x-api-key"), api_key_header.clone())
                .header(
                    HeaderName::from_static("anthropic-version"),
                    version_header.clone(),
                )
                .json(&wire_request)
                .send()
                .await
            {
                Ok(resp) => resp,
                Err(err) => {
                    if attempt < self.config.max_retries {
                        tokio::time::sleep(compute_backoff(attempt)).await;
                        continue;
                    }
                    return Err(TitleParserError::Transport(sanitize_reqwest_error(
                        err, api_key,
                    )));
                }
            };

            let status = response.status();
            let headers = response.headers().clone();
            let header_request_id = parse_header_str(&headers, "request-id");
            let x_should_retry = parse_x_should_retry(&headers);
            let retry_after_secs = parse_retry_after_secs(&headers);

            let body = match response.text().await {
                Ok(text) => text,
                Err(err) => {
                    if attempt < self.config.max_retries {
                        tokio::time::sleep(compute_backoff(attempt)).await;
                        continue;
                    }
                    return Err(TitleParserError::Transport(sanitize_reqwest_error(
                        err, api_key,
                    )));
                }
            };

            if status.is_success() {
                return decode_success_body(&body, header_request_id, api_key);
            }

            let mapped = classify_error_response(
                status,
                &body,
                header_request_id,
                x_should_retry,
                retry_after_secs,
                api_key,
            );

            if mapped.should_retry
                && attempt < self.config.max_retries
                && !mapped
                    .retry_after_secs
                    .is_some_and(|secs| secs > MAX_RETRY_AFTER_SECS)
            {
                let delay = mapped
                    .retry_after_secs
                    .map(Duration::from_secs)
                    .unwrap_or_else(|| compute_backoff(attempt));
                tokio::time::sleep(delay).await;
                continue;
            }

            return Err(mapped.error);
        }

        Err(TitleParserError::Transport(
            "Anthropic request failed after exhausting retries".to_string(),
        ))
    }
}

impl AnthropicClient for HttpAnthropicClient {
    fn parse_title<'a>(
        &'a self,
        api_key: &'a SecretValue,
        input: &'a TitleParseInput,
    ) -> AnthropicFuture<'a, ParsedTitle> {
        Box::pin(async move { self.send_parse_request(api_key, input).await })
    }

    fn model_id(&self) -> &str {
        &self.config.model
    }
}

fn is_loopback_url(url: &Url) -> bool {
    matches!(
        url.host_str(),
        Some("127.0.0.1" | "localhost" | "::1" | "[::1]")
    )
}

fn build_prompt_pair(input: &TitleParseInput) -> (&'static str, String) {
    match input {
        TitleParseInput::YoutubeTitle { raw_title } => (YOUTUBE_SYSTEM_PROMPT, raw_title.clone()),
        TitleParseInput::YoutubeTitleWithContext {
            raw_title,
            channel_name,
            description,
        } => {
            let desc = if description.is_empty() {
                "(none)".to_string()
            } else {
                description
                    .chars()
                    .take(CONTEXT_DESCRIPTION_MAX_CHARS)
                    .collect()
            };
            let content = format!(
                "Video title: {raw_title}\nChannel name: {channel_name}\nDescription: {desc}"
            );
            (YOUTUBE_CONTEXT_SYSTEM_PROMPT, content)
        }
        TitleParseInput::TextfileLine { raw_line } => (TEXTFILE_SYSTEM_PROMPT, raw_line.clone()),
    }
}

fn decode_success_body(
    body: &str,
    header_request_id: Option<String>,
    api_key: &SecretValue,
) -> Result<ParsedTitle, TitleParserError> {
    let envelope: WireMessagesResponse =
        serde_json::from_str(body).map_err(|err| TitleParserError::InvalidResponse {
            detail: sanitize_error_text(
                &format!("failed to decode Messages response: {err}"),
                api_key,
            ),
        })?;

    let safe_request_id = header_request_id.map(|id| sanitize_error_text(&id, api_key));

    match envelope.stop_reason.as_deref() {
        Some("end_turn") => {}
        Some(other) => {
            return Err(TitleParserError::UnexpectedStopReason {
                stop_reason: sanitize_error_text(other, api_key),
                request_id: safe_request_id,
            });
        }
        None => {
            return Err(TitleParserError::UnexpectedStopReason {
                stop_reason: "missing".to_string(),
                request_id: safe_request_id,
            });
        }
    }

    let text_block = envelope
        .content
        .iter()
        .find(|block| block.block_type == "text")
        .and_then(|block| block.text.as_deref())
        .ok_or_else(|| TitleParserError::InvalidResponse {
            detail: "Anthropic response contained no text content block".to_string(),
        })?;

    let parsed: WireSongParseOutput =
        serde_json::from_str(text_block).map_err(|err| TitleParserError::InvalidResponse {
            detail: sanitize_error_text(
                &format!("failed to decode structured song JSON: {err}"),
                api_key,
            ),
        })?;

    Ok(ParsedTitle::normalized(
        parsed.artist,
        parsed.title,
        Some(parsed.version),
    ))
}

struct ClassifiedError {
    error: TitleParserError,
    should_retry: bool,
    retry_after_secs: Option<u64>,
}

fn classify_error_response(
    status: StatusCode,
    body: &str,
    header_request_id: Option<String>,
    x_should_retry: Option<bool>,
    retry_after_secs: Option<u64>,
    api_key: &SecretValue,
) -> ClassifiedError {
    let status_u16 = status.as_u16();
    let parsed = serde_json::from_str::<WireAnthropicErrorEnvelope>(body).ok();

    let request_id = parsed
        .as_ref()
        .and_then(|env| env.request_id.clone())
        .filter(|id| !id.trim().is_empty())
        .or(header_request_id)
        .map(|id| sanitize_error_text(&id, api_key));

    let error_type = parsed
        .as_ref()
        .and_then(|env| env.error.as_ref())
        .and_then(|err| err.error_type.as_deref())
        .map(|ty| sanitize_error_text(ty, api_key));

    let error_code = parsed
        .as_ref()
        .and_then(|env| env.error.as_ref())
        .and_then(|err| err.details.as_ref())
        .and_then(|details| details.error_code.as_deref())
        .map(|code| sanitize_error_text(code, api_key));

    let raw_message = parsed
        .as_ref()
        .and_then(|env| env.error.as_ref())
        .and_then(|err| err.message.as_deref())
        .filter(|msg| !msg.trim().is_empty())
        .unwrap_or_else(|| {
            let trimmed = body.trim();
            if trimmed.is_empty() {
                status.canonical_reason().unwrap_or("HTTP error")
            } else {
                trimmed
            }
        });
    let message = sanitize_error_text(raw_message, api_key);

    let is_spend_limit =
        status_u16 == 429 && error_code.as_deref() == Some("enforced_spend_limit_reached");

    let should_retry = if is_spend_limit {
        false
    } else if let Some(directive) = x_should_retry {
        directive
    } else {
        matches!(status_u16, 408 | 409 | 429) || status_u16 >= 500
    };

    let error = if status_u16 == 401 || status_u16 == 403 {
        TitleParserError::Unauthorized {
            request_id,
            message,
        }
    } else if status_u16 == 402 || is_spend_limit {
        TitleParserError::BillingOrSpendLimit {
            status: status_u16,
            error_code,
            request_id,
            message,
        }
    } else if status_u16 == 429 {
        TitleParserError::RateLimited {
            retry_after_secs,
            request_id,
            message,
        }
    } else if status_u16 == 529 {
        TitleParserError::Overloaded {
            request_id,
            message,
        }
    } else {
        TitleParserError::ApiError {
            status: status_u16,
            error_type,
            request_id,
            message,
        }
    };

    ClassifiedError {
        error,
        should_retry,
        retry_after_secs,
    }
}

fn parse_header_str(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|val| val.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn parse_x_should_retry(headers: &HeaderMap) -> Option<bool> {
    let raw = parse_header_str(headers, "x-should-retry")?;
    if raw.eq_ignore_ascii_case("true") {
        Some(true)
    } else if raw.eq_ignore_ascii_case("false") {
        Some(false)
    } else {
        None
    }
}

fn parse_retry_after_secs(headers: &HeaderMap) -> Option<u64> {
    let raw = parse_header_str(headers, "retry-after")?;
    if let Ok(secs) = raw.parse::<u64>() {
        return Some(secs);
    }
    if let Ok(secs) = raw.parse::<f64>() {
        if secs.is_finite() && secs >= 0.0 {
            return Some(secs.ceil() as u64);
        }
    }
    None
}

fn compute_backoff(attempt: u32) -> Duration {
    let shift = attempt.min(4);
    let base_ms = BACKOFF_INITIAL_MS
        .saturating_mul(1u64 << shift)
        .min(BACKOFF_MAX_MS);
    let jitter: f64 = rand::thread_rng().gen_range(0.75..=1.0);
    Duration::from_millis(((base_ms as f64) * jitter).round() as u64)
}

fn sanitize_reqwest_error(err: reqwest::Error, api_key: &SecretValue) -> String {
    let kind = if err.is_timeout() {
        "request timed out"
    } else if err.is_connect() {
        "connection failed"
    } else if err.is_body() {
        "response body read failed"
    } else {
        "HTTP transport error"
    };
    let detail = sanitize_error_text(&err.without_url().to_string(), api_key);
    if detail.is_empty() {
        kind.to_string()
    } else {
        format!("{kind}: {detail}")
    }
}

fn sanitize_error_text(raw: &str, api_key: &SecretValue) -> String {
    let secret = api_key.expose();
    let scrubbed = if secret.is_empty() {
        raw.trim().to_string()
    } else {
        raw.trim().replace(secret, "[REDACTED]")
    };
    let mut out: String = scrubbed.chars().take(MAX_ERROR_DETAIL_CHARS).collect();
    if scrubbed.chars().count() > MAX_ERROR_DETAIL_CHARS {
        out.push_str("...");
    }
    out
}
