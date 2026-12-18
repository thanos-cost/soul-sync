//! Music title parsing facade (`TitleParser`), Anthropic Messages API port, and deterministic
//! heuristic fallback.
//!
//! # Architecture and design choice
//!
//! Two shapes were compared before committing this skeleton.
//!
//! 1. Bake the Anthropic API key into `HttpAnthropicClient` at startup and return `Err` when no
//!    key is configured, forcing `YoutubeSource` and `TextFileSource` to branch between Anthropic
//!    and `parse_heuristic`. That breaks immediate Settings updates (saving or clearing a key
//!    would require rebuilding clients) and duplicates fallback logic across callers.
//! 2. Pass `&SecretValue` per call into the object-safe [`AnthropicClient`] port, keep
//!    [`HttpAnthropicClient`] stateless with respect to credentials, and put key lookup, API call
//!    counting, and heuristic fallback behind one deep [`TitleParser`] facade. Saving or clearing
//!    the Anthropic key in Settings takes effect on the very next parse without restarting.
//!
//! This module uses shape 2.

mod anthropic;
mod fake;
mod heuristic;
mod types;
#[cfg(test)]
mod vectors;

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use soulsync_core::secrets::SecretValue;
use tracing::{info, warn};

use crate::settings::EngineSettings;

pub use anthropic::{HttpAnthropicClient, HttpAnthropicConfig};
pub use fake::FakeAnthropicClient;
pub use heuristic::parse_heuristic;
pub use types::{
    ParsedTitle, TitleParseInput, TitleParseKind, TitleParserError, ANTHROPIC_API_VERSION,
    ANTHROPIC_TITLE_PARSER_MAX_TOKENS, ANTHROPIC_TITLE_PARSER_MODEL, CONTEXT_DESCRIPTION_MAX_CHARS,
    DEFAULT_ANTHROPIC_BASE_URL, DEFAULT_ANTHROPIC_MAX_RETRIES, DEFAULT_ANTHROPIC_TIMEOUT,
};

/// Object-safe boxed future returned by [`AnthropicClient`] methods.
pub type AnthropicFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, TitleParserError>> + Send + 'a>>;

/// Object-safe port for calling Anthropic's Messages API with structured JSON output.
///
/// Production code uses [`HttpAnthropicClient`]; automated tests use [`FakeAnthropicClient`].
pub trait AnthropicClient: Send + Sync {
    /// Parse `input` through the Messages API using `api_key`.
    ///
    /// Implementations must never log or include `api_key` in `Debug`, `Display`, or errors.
    fn parse_title<'a>(
        &'a self,
        api_key: &'a SecretValue,
        input: &'a TitleParseInput,
    ) -> AnthropicFuture<'a, ParsedTitle>;

    /// Model identifier configured on this client for non-secret telemetry logs.
    fn model_id(&self) -> &str {
        ANTHROPIC_TITLE_PARSER_MODEL
    }
}

/// Deep title-parsing facade combining [`EngineSettings`], [`AnthropicClient`], and
/// [`parse_heuristic`].
#[derive(Clone)]
pub struct TitleParser {
    settings: EngineSettings,
    client: Arc<dyn AnthropicClient>,
    anthropic_calls: Arc<AtomicU64>,
}

impl fmt::Debug for TitleParser {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TitleParser")
            .field("model_id", &self.client.model_id())
            .field("anthropic_calls", &self.anthropic_call_count())
            .finish()
    }
}

impl TitleParser {
    /// Construct a [`TitleParser`] reading optional Anthropic keys from `settings` at parse time.
    pub fn new(settings: EngineSettings, client: Arc<dyn AnthropicClient>) -> Self {
        Self {
            settings,
            client,
            anthropic_calls: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Start the title-parsing state for one source sync.
    ///
    /// The state lives in the returned [`TitleParseSession`], which the source's fetch owns for
    /// that one sync. It is never stored on [`TitleParser`] or persisted, so two syncs running at
    /// once do not switch each other off, and the next sync tries Anthropic again.
    pub(crate) fn begin_sync(&self) -> TitleParseSession<'_> {
        TitleParseSession {
            parser: self,
            charged: Duration::ZERO,
            anthropic_disabled: false,
        }
    }

    /// Model identifier sent when Anthropic parsing is active.
    pub fn model_id(&self) -> &str {
        self.client.model_id()
    }

    /// Total number of Anthropic API parse attempts executed by this facade instance.
    pub fn anthropic_call_count(&self) -> u64 {
        self.anthropic_calls.load(Ordering::Relaxed)
    }

    /// Parse `input` using Anthropic when `anthropic_api_key` is stored in [`EngineSettings`],
    /// falling back to [`parse_heuristic`] when no key is configured or when Anthropic fails.
    ///
    /// Returns [`TitleParserError`] only if reading the secret store itself fails (for example a
    /// corrupt `secrets.json`), never dropping tracks on network or API errors. Holds no database
    /// lock across the Anthropic HTTP call (`CODING_STANDARDS.md` rule 3).
    pub async fn parse(&self, input: &TitleParseInput) -> Result<ParsedTitle, TitleParserError> {
        let mut session = self.begin_sync();
        session.parse(input).await
    }
}

/// Most time one source sync may be charged for Anthropic calls before it stops calling
/// Anthropic and parses its remaining titles with [`parse_heuristic`].
///
/// A call that gives no usable answer (an error, a timeout, an empty answer) is charged its whole
/// duration. A call that gives a usable answer is charged only the part beyond
/// [`ANTHROPIC_FAST_ANSWER_ALLOWANCE`]. Each call is cut off when it would pass the time left, so
/// a sync with Anthropic offline, refusing or slow waits at most this long in total.
pub(crate) const SYNC_ANTHROPIC_WAIT_BUDGET: Duration = Duration::from_secs(15);

/// Part of a successful Anthropic call that is not charged to [`SYNC_ANTHROPIC_WAIT_BUDGET`], so a
/// working Anthropic still parses every title of a large playlist.
pub(crate) const ANTHROPIC_FAST_ANSWER_ALLOWANCE: Duration = Duration::from_secs(5);

/// Title-parsing state for one source sync: the time charged against
/// [`SYNC_ANTHROPIC_WAIT_BUDGET`] and whether Anthropic is switched off for the rest of the sync.
pub(crate) struct TitleParseSession<'a> {
    parser: &'a TitleParser,
    charged: Duration,
    anthropic_disabled: bool,
}

impl TitleParseSession<'_> {
    /// Return `true` when the next [`Self::parse`] would call Anthropic: an Anthropic key is
    /// stored and this sync has not switched Anthropic off after a lasting failure or a used-up
    /// wait budget. Without that call, a parse is [`parse_heuristic`], which ignores context.
    ///
    /// Returns [`TitleParserError::Settings`] when reading the secret store fails.
    pub(crate) fn will_call_anthropic(&self) -> Result<bool, TitleParserError> {
        if self.anthropic_disabled {
            return Ok(false);
        }
        Ok(self.parser.settings.anthropic_api_key()?.is_some())
    }

    fn disable_for_budget(&mut self, call_number: u64, kind: TitleParseKind) {
        self.anthropic_disabled = true;
        warn!(
            model = %self.parser.client.model_id(),
            anthropic_calls = call_number,
            kind = ?kind,
            budget_secs = SYNC_ANTHROPIC_WAIT_BUDGET.as_secs(),
            "Anthropic wait budget used up; Anthropic switched off for the rest of this sync; using heuristic parser"
        );
    }

    /// Parse `input` like [`TitleParser::parse`], within this sync's wait budget.
    ///
    /// Returns [`TitleParserError`] only when reading the secret store fails.
    pub(crate) async fn parse(
        &mut self,
        input: &TitleParseInput,
    ) -> Result<ParsedTitle, TitleParserError> {
        let Some(api_key) = self.parser.settings.anthropic_api_key()? else {
            return Ok(parse_heuristic(input));
        };
        if self.anthropic_disabled {
            return Ok(parse_heuristic(input));
        }

        let remaining = SYNC_ANTHROPIC_WAIT_BUDGET.saturating_sub(self.charged);
        let call_number = self.parser.anthropic_calls.fetch_add(1, Ordering::Relaxed) + 1;
        let model = self.parser.client.model_id();
        let kind = input.kind();

        let started = tokio::time::Instant::now();
        let outcome =
            tokio::time::timeout(remaining, self.parser.client.parse_title(&api_key, input)).await;
        let took = started.elapsed();

        let usable = match outcome {
            Err(_) => {
                self.charged = SYNC_ANTHROPIC_WAIT_BUDGET;
                self.disable_for_budget(call_number, kind);
                return Ok(parse_heuristic(input));
            }
            Ok(Err(err)) => {
                self.charged = self.charged.saturating_add(took);
                if err.is_sync_wide_failure() {
                    self.anthropic_disabled = true;
                    warn!(
                        model = %model,
                        anthropic_calls = call_number,
                        kind = ?kind,
                        error = %err,
                        budget_secs = SYNC_ANTHROPIC_WAIT_BUDGET.as_secs(),
                        "Anthropic title parse failed; Anthropic switched off for the rest of this sync; using heuristic parser"
                    );
                } else {
                    warn!(
                        model = %model,
                        anthropic_calls = call_number,
                        kind = ?kind,
                        error = %err,
                        "Anthropic title parse failed; falling back to heuristic parser"
                    );
                }
                None
            }
            Ok(Ok(parsed)) => {
                let normalized =
                    ParsedTitle::normalized(parsed.artist, parsed.title, parsed.version);
                if normalized.artist.is_empty()
                    && normalized.title.is_empty()
                    && !input.raw_title().trim().is_empty()
                {
                    self.charged = self.charged.saturating_add(took);
                    warn!(
                        model = %model,
                        anthropic_calls = call_number,
                        kind = ?kind,
                        "Anthropic returned empty artist and title; falling back to heuristic parser"
                    );
                    None
                } else {
                    self.charged = self
                        .charged
                        .saturating_add(took.saturating_sub(ANTHROPIC_FAST_ANSWER_ALLOWANCE));
                    info!(
                        model = %model,
                        anthropic_calls = call_number,
                        kind = ?kind,
                        "parsed title via Anthropic"
                    );
                    Some(normalized)
                }
            }
        };

        if !self.anthropic_disabled && self.charged >= SYNC_ANTHROPIC_WAIT_BUDGET {
            self.disable_for_budget(call_number, kind);
        }
        Ok(usable.unwrap_or_else(|| parse_heuristic(input)))
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use soulsync_core::app_db::AppDb;
    use soulsync_core::secrets::{InMemorySecretStore, SecretStore, SecretStoreError, Secrets};
    use soulsync_core::settings::SettingsStore;

    use super::*;

    fn test_engine_settings() -> EngineSettings {
        let db = Arc::new(
            AppDb::open_in_memory(&[soulsync_core::core_migrations()])
                .expect("open in-memory app db"),
        );
        let settings = SettingsStore::new(db);
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::new());
        EngineSettings::new(settings, secrets)
    }

    struct FailingSecretStore;

    impl SecretStore for FailingSecretStore {
        fn load(&self) -> Result<Secrets, SecretStoreError> {
            Err(SecretStoreError::Corrupt {
                path: PathBuf::from("secrets.json"),
                reason: "corrupt secrets file".to_string(),
            })
        }

        fn save(&self, _secrets: &Secrets) -> Result<(), SecretStoreError> {
            Err(SecretStoreError::Corrupt {
                path: PathBuf::from("secrets.json"),
                reason: "corrupt secrets file".to_string(),
            })
        }

        fn update(
            &self,
            _mutate: &mut dyn FnMut(&mut Secrets),
        ) -> Result<Secrets, SecretStoreError> {
            Err(SecretStoreError::Corrupt {
                path: PathBuf::from("secrets.json"),
                reason: "corrupt secrets file".to_string(),
            })
        }
    }

    #[test]
    fn title_parse_input_variants_preserve_kind_and_raw_title() {
        let yt = TitleParseInput::youtube_title("Flume - Say It (Illenium Remix)");
        assert_eq!(yt.kind(), TitleParseKind::YoutubeTitle);
        assert_eq!(yt.raw_title(), "Flume - Say It (Illenium Remix)");

        let ctx =
            TitleParseInput::youtube_title_with_context("Back Around", "half·alive - Topic", "");
        assert_eq!(ctx.kind(), TitleParseKind::YoutubeTitleWithContext);
        assert_eq!(ctx.raw_title(), "Back Around");

        let tf = TitleParseInput::textfile_line("01. Burial Archangel");
        assert_eq!(tf.kind(), TitleParseKind::TextfileLine);
        assert_eq!(tf.raw_title(), "01. Burial Archangel");
    }

    #[test]
    fn parsed_title_normalized_trims_and_detects_incomplete_results() {
        let complete = ParsedTitle::normalized(
            "  Flume ",
            " Say It ",
            Some("  Illenium Remix ".to_string()),
        );
        assert_eq!(complete.artist, "Flume");
        assert_eq!(complete.title, "Say It");
        assert_eq!(complete.version.as_deref(), Some("Illenium Remix"));
        assert!(!complete.is_incomplete());

        let blank_version = ParsedTitle::normalized("Artist", "Title", Some("   ".to_string()));
        assert_eq!(blank_version.version, None);
        assert!(!blank_version.is_incomplete());

        let missing_artist = ParsedTitle::normalized("", "Raw Cut", None);
        assert!(missing_artist.is_incomplete());
    }

    #[test]
    fn anthropic_client_trait_is_object_safe() {
        fn assert_object_safe(_client: &dyn AnthropicClient) {}
        let fake = FakeAnthropicClient::new();
        assert_object_safe(&fake);
        assert_eq!(fake.model_id(), ANTHROPIC_TITLE_PARSER_MODEL);
    }

    #[tokio::test]
    async fn missing_api_key_uses_heuristic_with_zero_anthropic_calls() {
        let settings = test_engine_settings();
        let fake = Arc::new(FakeAnthropicClient::new());
        let parser = TitleParser::new(settings, fake.clone());

        let input =
            TitleParseInput::youtube_title("Flume - Say It (Illenium Remix) [Official Audio]");
        let parsed = parser.parse(&input).await.expect("parse without key");

        assert_eq!(
            parsed,
            ParsedTitle {
                artist: "Flume".to_string(),
                title: "Say It".to_string(),
                version: Some("Illenium Remix".to_string()),
            }
        );
        assert_eq!(parser.anthropic_call_count(), 0);
        assert_eq!(fake.call_count().expect("fake count"), 0);
    }

    #[tokio::test]
    async fn configured_key_calls_anthropic_once_per_parse_and_normalizes_output() {
        let secret = "sk-ant-test-never-leak-key-001";
        let settings = test_engine_settings();
        settings
            .set_anthropic_api_key(Some(secret))
            .expect("store key");

        let fake = Arc::new(FakeAnthropicClient::new());
        let yt_input = TitleParseInput::youtube_title("back around (official video)");
        let ctx_input =
            TitleParseInput::youtube_title_with_context("Back Around", "half·alive - Topic", "");
        let tf_input = TitleParseInput::textfile_line("01. Burial Archangel");

        fake.set_response(
            yt_input.clone(),
            ParsedTitle {
                artist: "  ".to_string(),
                title: " Back Around ".to_string(),
                version: Some("   ".to_string()),
            },
        )
        .expect("set yt response");
        fake.set_response(
            ctx_input.clone(),
            ParsedTitle {
                artist: " half·alive ".to_string(),
                title: " Back Around ".to_string(),
                version: None,
            },
        )
        .expect("set ctx response");
        fake.set_response(
            tf_input.clone(),
            ParsedTitle {
                artist: "Burial".to_string(),
                title: "Archangel".to_string(),
                version: Some("Original Mix".to_string()),
            },
        )
        .expect("set tf response");

        let parser = TitleParser::new(settings, fake.clone());

        // Incomplete first-pass response (empty artist, non-empty title) must stay intact for
        // two-pass enrichment rather than getting overwritten by heuristic fallback.
        let r1 = parser.parse(&yt_input).await.expect("parse yt");
        assert_eq!(
            r1,
            ParsedTitle {
                artist: String::new(),
                title: "Back Around".to_string(),
                version: None,
            }
        );
        assert!(r1.is_incomplete());
        assert_eq!(parser.anthropic_call_count(), 1);
        assert_eq!(fake.call_count().expect("count after 1"), 1);

        let r2 = parser.parse(&ctx_input).await.expect("parse ctx");
        assert_eq!(
            r2,
            ParsedTitle {
                artist: "half·alive".to_string(),
                title: "Back Around".to_string(),
                version: None,
            }
        );
        assert_eq!(parser.anthropic_call_count(), 2);

        let r3 = parser.parse(&tf_input).await.expect("parse tf");
        assert_eq!(
            r3,
            ParsedTitle {
                artist: "Burial".to_string(),
                title: "Archangel".to_string(),
                version: Some("Original Mix".to_string()),
            }
        );
        assert_eq!(parser.anthropic_call_count(), 3);
        assert_eq!(
            fake.recorded_inputs().expect("recorded inputs"),
            vec![yt_input, ctx_input, tf_input]
        );

        let fake_debug = format!("{fake:?}");
        assert!(!fake_debug.contains(secret), "fake Debug leaked secret");
        let parser_debug = format!("{parser:?}");
        assert!(!parser_debug.contains(secret), "parser Debug leaked secret");
    }

    #[tokio::test]
    async fn saving_and_clearing_key_takes_effect_immediately_without_rebuilding_parser() {
        let settings = test_engine_settings();
        let fake = Arc::new(FakeAnthropicClient::new());
        let input = TitleParseInput::youtube_title("Radiohead - Creep (Live at Glastonbury 2003)");
        fake.set_response(
            input.clone(),
            ParsedTitle::normalized("Anthropic Artist", "Anthropic Title", None),
        )
        .expect("program fake");

        let parser = TitleParser::new(settings.clone(), fake.clone());

        // 1. Key absent -> heuristic, 0 calls.
        let before = parser.parse(&input).await.expect("parse before key");
        assert_eq!(before.artist, "Radiohead");
        assert_eq!(before.version.as_deref(), Some("Live at Glastonbury 2003"));
        assert_eq!(parser.anthropic_call_count(), 0);
        assert_eq!(fake.call_count().expect("count"), 0);

        // 2. Save key -> Anthropic used on next call, count becomes 1.
        settings
            .set_anthropic_api_key(Some("sk-ant-test-live-toggle-002"))
            .expect("save key");
        let during = parser.parse(&input).await.expect("parse with key");
        assert_eq!(during.artist, "Anthropic Artist");
        assert_eq!(during.title, "Anthropic Title");
        assert_eq!(parser.anthropic_call_count(), 1);
        assert_eq!(fake.call_count().expect("count"), 1);

        // 3. Clear key -> heuristic again, count stays 1.
        settings.set_anthropic_api_key(None).expect("clear key");
        let after = parser.parse(&input).await.expect("parse after clear");
        assert_eq!(after.artist, "Radiohead");
        assert_eq!(parser.anthropic_call_count(), 1);
        assert_eq!(fake.call_count().expect("count"), 1);
    }

    #[tokio::test]
    async fn provider_errors_timeouts_refusals_and_malformed_answers_fall_back_to_heuristic() {
        let settings = test_engine_settings();
        settings
            .set_anthropic_api_key(Some("sk-ant-test-fallback-key-003"))
            .expect("save key");

        let fake = Arc::new(FakeAnthropicClient::new());
        let parser = TitleParser::new(settings, fake.clone());
        let input =
            TitleParseInput::youtube_title("Flume - Say It (Illenium Remix) [Official Video]");
        let expected_fallback = parse_heuristic(&input);

        let failures = vec![
            TitleParserError::Transport("request timed out after 30s".to_string()),
            TitleParserError::RateLimited {
                retry_after_secs: Some(2),
                request_id: Some("req_rate".to_string()),
                message: "rate limited".to_string(),
            },
            TitleParserError::Overloaded {
                request_id: Some("req_529".to_string()),
                message: "overloaded".to_string(),
            },
            TitleParserError::Unauthorized {
                request_id: Some("req_401".to_string()),
                message: "invalid x-api-key".to_string(),
            },
            TitleParserError::BillingOrSpendLimit {
                status: 429,
                error_code: Some("enforced_spend_limit_reached".to_string()),
                request_id: Some("req_spend".to_string()),
                message: "spend limit reached".to_string(),
            },
            TitleParserError::ApiError {
                status: 500,
                error_type: Some("api_error".to_string()),
                request_id: Some("req_500".to_string()),
                message: "internal error".to_string(),
            },
            TitleParserError::UnexpectedStopReason {
                stop_reason: "refusal".to_string(),
                request_id: Some("req_refusal".to_string()),
            },
            TitleParserError::UnexpectedStopReason {
                stop_reason: "max_tokens".to_string(),
                request_id: Some("req_max".to_string()),
            },
            TitleParserError::InvalidResponse {
                detail: "malformed JSON in text block".to_string(),
            },
        ];

        for (idx, err) in failures.into_iter().enumerate() {
            fake.set_error(Some(err)).expect("set fake error");
            let parsed = parser.parse(&input).await.expect("fallback must succeed");
            assert_eq!(parsed, expected_fallback, "mismatch on failure index {idx}");
            assert_eq!(parser.anthropic_call_count(), (idx + 1) as u64);
            assert_eq!(fake.call_count().expect("fake count"), idx + 1);
        }

        // Completely empty Anthropic answer on non-empty input also falls back cleanly.
        fake.set_error(None).expect("clear fake error");
        fake.set_response(input.clone(), ParsedTitle::default())
            .expect("program empty answer");
        let parsed = parser.parse(&input).await.expect("empty answer falls back");
        assert_eq!(parsed, expected_fallback);
        assert_eq!(parser.anthropic_call_count(), 10);
        assert_eq!(fake.call_count().expect("fake count"), 10);
    }

    #[tokio::test]
    async fn secret_store_failure_propagates_typed_settings_error_without_calling_anthropic() {
        let db = Arc::new(
            AppDb::open_in_memory(&[soulsync_core::core_migrations()])
                .expect("open in-memory app db"),
        );
        let settings = EngineSettings::new(SettingsStore::new(db), Arc::new(FailingSecretStore));
        let fake = Arc::new(FakeAnthropicClient::new());
        let parser = TitleParser::new(settings, fake.clone());

        let err = parser
            .parse(&TitleParseInput::youtube_title("Flume - Say It"))
            .await
            .expect_err("secret store failure must propagate");
        assert!(matches!(err, TitleParserError::Settings(_)));
        assert_eq!(parser.anthropic_call_count(), 0);
        assert_eq!(fake.call_count().expect("fake count"), 0);
    }

    #[tokio::test]
    async fn fake_client_supports_default_response_and_per_input_error() {
        let fake = FakeAnthropicClient::new();
        let api_key = SecretValue::new("sk-ant-test-fake-unit-004").expect("non-blank key");
        let known = TitleParseInput::youtube_title("Known - Track");
        let failing = TitleParseInput::youtube_title("Failing - Track");
        let fallback = TitleParseInput::youtube_title("Fallback - Track");

        fake.set_response(
            known.clone(),
            ParsedTitle::normalized("Known", "Track", None),
        )
        .expect("set known");
        fake.set_input_error(
            failing.clone(),
            TitleParserError::UnexpectedStopReason {
                stop_reason: "refusal".to_string(),
                request_id: None,
            },
        )
        .expect("set failing");
        fake.set_default_response(Some(ParsedTitle::normalized("Default", "Song", None)))
            .expect("set default");

        assert_eq!(
            fake.parse_title(&api_key, &known).await.expect("known"),
            ParsedTitle::normalized("Known", "Track", None)
        );
        assert!(matches!(
            fake.parse_title(&api_key, &failing).await,
            Err(TitleParserError::UnexpectedStopReason { .. })
        ));
        assert_eq!(
            fake.parse_title(&api_key, &fallback)
                .await
                .expect("default"),
            ParsedTitle::normalized("Default", "Song", None)
        );

        fake.set_default_response(None).expect("clear default");
        assert!(matches!(
            fake.parse_title(&api_key, &fallback).await,
            Err(TitleParserError::InvalidResponse { .. })
        ));
        assert_eq!(fake.call_count().expect("count"), 4);
    }
}
