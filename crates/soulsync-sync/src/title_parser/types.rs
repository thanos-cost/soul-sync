//! Domain types, constants, and typed errors for [`super`].

use std::error::Error;
use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::settings::EngineSettingsError;

/// Single source of truth for the Anthropic model ID used by [`super::TitleParser`].
///
/// Verified against Anthropic's Models overview on 2026-12-07: `claude-haiku-5-5` replaces legacy
/// `claude-haiku-4-5-20251001` at one tenth the token cost. Updating the model is a one-line edit
/// here.
pub const ANTHROPIC_TITLE_PARSER_MODEL: &str = "claude-haiku-5-5";

/// Verified Anthropic `anthropic-version` header. Rejects legacy `temperature`, `top_p`, and `top_k` sampling fields.
pub const ANTHROPIC_API_VERSION: &str = "2026-10-21";

/// Default Anthropic Messages API base URL.
pub const DEFAULT_ANTHROPIC_BASE_URL: &str = "https://api.anthropic.com";

/// Maximum output tokens per title parse call (safe when `"thinking": {"type": "disabled"}`).
pub const ANTHROPIC_TITLE_PARSER_MAX_TOKENS: u32 = 128;

/// Default HTTP request timeout matching `automator/parser.py:28`.
pub const DEFAULT_ANTHROPIC_TIMEOUT: Duration = Duration::from_secs(30);

/// Default maximum retries on retryable Anthropic failures matching `automator/parser.py:28`.
pub const DEFAULT_ANTHROPIC_MAX_RETRIES: u32 = 3;

/// Maximum characters of video description sent in context-enrichment prompts
/// (`automator/parser.py:106`).
pub const CONTEXT_DESCRIPTION_MAX_CHARS: usize = 500;

/// Prompt and heuristic category for one title-parsing request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TitleParseKind {
    /// First-pass YouTube playlist video title.
    YoutubeTitle,
    /// Second-pass YouTube video title with channel name and optional description context.
    YoutubeTitleWithContext,
    /// Malformed textfile track line lacking a standard `" - "` separator.
    TextfileLine,
}

/// Typed input accepted by [`super::TitleParser::parse`] and [`super::parse_heuristic`].
///
/// Modeled as a discriminated enum so textfile inputs cannot carry YouTube channel metadata and
/// context inputs always supply channel and description strings.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TitleParseInput {
    YoutubeTitle {
        raw_title: String,
    },
    YoutubeTitleWithContext {
        raw_title: String,
        channel_name: String,
        description: String,
    },
    TextfileLine {
        raw_line: String,
    },
}

impl TitleParseInput {
    /// Build a first-pass YouTube title input.
    pub fn youtube_title(raw_title: impl Into<String>) -> Self {
        Self::YoutubeTitle {
            raw_title: raw_title.into(),
        }
    }

    /// Build a second-pass YouTube enrichment input (under Branch B, `description` is `""`).
    pub fn youtube_title_with_context(
        raw_title: impl Into<String>,
        channel_name: impl Into<String>,
        description: impl Into<String>,
    ) -> Self {
        Self::YoutubeTitleWithContext {
            raw_title: raw_title.into(),
            channel_name: channel_name.into(),
            description: description.into(),
        }
    }

    /// Build a malformed textfile line input.
    pub fn textfile_line(raw_line: impl Into<String>) -> Self {
        Self::TextfileLine {
            raw_line: raw_line.into(),
        }
    }

    /// Discriminant category of this parse input.
    pub const fn kind(&self) -> TitleParseKind {
        match self {
            Self::YoutubeTitle { .. } => TitleParseKind::YoutubeTitle,
            Self::YoutubeTitleWithContext { .. } => TitleParseKind::YoutubeTitleWithContext,
            Self::TextfileLine { .. } => TitleParseKind::TextfileLine,
        }
    }

    /// Underlying raw title or textfile line.
    pub fn raw_title(&self) -> &str {
        match self {
            Self::YoutubeTitle { raw_title } | Self::YoutubeTitleWithContext { raw_title, .. } => {
                raw_title
            }
            Self::TextfileLine { raw_line } => raw_line,
        }
    }
}

/// Normalized structured output of [`super::TitleParser::parse`] and [`super::parse_heuristic`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParsedTitle {
    /// Extracted artist name, or `""` when the artist could not be determined.
    pub artist: String,
    /// Cleaned song title (retaining normalized `feat.` credits, excluding version qualifiers).
    pub title: String,
    /// Optional remix, live, acoustic, edit, or remaster qualifier (`None` when absent/empty).
    pub version: Option<String>,
}

impl ParsedTitle {
    /// Trim every field and normalize blank `version` strings to `None`.
    pub fn normalized(
        artist: impl Into<String>,
        title: impl Into<String>,
        version: Option<String>,
    ) -> Self {
        let clean_version = version
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
        Self {
            artist: artist.into().trim().to_string(),
            title: title.into().trim().to_string(),
            version: clean_version,
        }
    }

    /// Return `true` when either `artist` or `title` is empty (triggering two-pass enrichment).
    pub fn is_incomplete(&self) -> bool {
        self.artist.trim().is_empty() || self.title.trim().is_empty()
    }
}

/// Typed errors returned by [`super::AnthropicClient`] and [`super::TitleParser`].
///
/// Neither `Display` nor `Debug` ever emits an Anthropic API key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TitleParserError {
    /// Reading `anthropic_api_key` from [`crate::settings::EngineSettings`] failed.
    Settings(String),
    /// Constructing the `reqwest::Client` failed.
    HttpClientBuild(String),
    /// Network or timeout failure while calling Anthropic (sanitized, zero secrets).
    Transport(String),
    /// Invalid, revoked, or unauthorized `x-api-key` (HTTP 401 or 403, non-retryable).
    Unauthorized {
        request_id: Option<String>,
        message: String,
    },
    /// Billing error (HTTP 402) or monthly spend cap (`429` with
    /// `error.details.error_code == "enforced_spend_limit_reached"`, non-retryable).
    BillingOrSpendLimit {
        status: u16,
        error_code: Option<String>,
        request_id: Option<String>,
        message: String,
    },
    /// Retryable HTTP 429 rate limit persisted after exhausting retries.
    RateLimited {
        retry_after_secs: Option<u64>,
        request_id: Option<String>,
        message: String,
    },
    /// Retryable HTTP 529 overloaded error persisted after exhausting retries.
    Overloaded {
        request_id: Option<String>,
        message: String,
    },
    /// Non-success Anthropic API error response.
    ApiError {
        status: u16,
        error_type: Option<String>,
        request_id: Option<String>,
        message: String,
    },
    /// Anthropic returned HTTP 200 with a `stop_reason` other than `"end_turn"` (for example
    /// `"refusal"` or `"max_tokens"`).
    UnexpectedStopReason {
        stop_reason: String,
        request_id: Option<String>,
    },
    /// Response lacked a `"text"` content block or contained invalid structured JSON.
    InvalidResponse { detail: String },
    /// An internal fake client mutex was poisoned.
    LockPoisoned,
}

impl TitleParserError {
    /// Return `true` when this error reflects a provider, auth, billing, network, or persistent
    /// server failure that will not recover within the current sync.
    ///
    /// Per-title failures (`UnexpectedStopReason` such as refusal or `max_tokens`,
    /// `InvalidResponse` malformed JSON, or HTTP 413 payload too large) return `false` so only the
    /// affected title falls back to [`super::parse_heuristic`].
    pub(crate) fn is_sync_wide_failure(&self) -> bool {
        match self {
            Self::Transport(_)
            | Self::Unauthorized { .. }
            | Self::BillingOrSpendLimit { .. }
            | Self::RateLimited { .. }
            | Self::Overloaded { .. }
            | Self::HttpClientBuild(_)
            | Self::LockPoisoned => true,
            Self::ApiError { status, .. } => *status != 413,
            Self::UnexpectedStopReason { .. }
            | Self::InvalidResponse { .. }
            | Self::Settings(_) => false,
        }
    }
}

impl From<EngineSettingsError> for TitleParserError {
    fn from(source: EngineSettingsError) -> Self {
        Self::Settings(source.to_string())
    }
}

impl fmt::Display for TitleParserError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Settings(detail) => write!(f, "title parser settings error: {detail}"),
            Self::HttpClientBuild(detail) => {
                write!(f, "failed to build Anthropic HTTP client: {detail}")
            }
            Self::Transport(detail) => write!(f, "Anthropic request transport failed: {detail}"),
            Self::Unauthorized { message, .. } => {
                write!(f, "Anthropic API key rejected: {message}")
            }
            Self::BillingOrSpendLimit {
                status, message, ..
            } => write!(
                f,
                "Anthropic billing or spend limit reached (HTTP {status}): {message}"
            ),
            Self::RateLimited { message, .. } => {
                write!(f, "Anthropic rate limit exceeded: {message}")
            }
            Self::Overloaded { message, .. } => write!(f, "Anthropic API overloaded: {message}"),
            Self::ApiError {
                status, message, ..
            } => write!(f, "Anthropic API error (HTTP {status}): {message}"),
            Self::UnexpectedStopReason { stop_reason, .. } => {
                write!(
                    f,
                    "Anthropic returned unexpected stop_reason {stop_reason:?} instead of end_turn"
                )
            }
            Self::InvalidResponse { detail } => {
                write!(f, "invalid Anthropic structured response: {detail}")
            }
            Self::LockPoisoned => write!(f, "title parser lock poisoned"),
        }
    }
}

impl Error for TitleParserError {}
