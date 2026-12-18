//! Programmable in-memory fake [`super::AnthropicClient`] for deterministic automated tests.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use soulsync_core::secrets::SecretValue;

use super::types::{ParsedTitle, TitleParseInput, TitleParserError, ANTHROPIC_TITLE_PARSER_MODEL};
use super::{AnthropicClient, AnthropicFuture};

#[derive(Debug, Default)]
struct FakeAnthropicState {
    responses: HashMap<TitleParseInput, Result<ParsedTitle, TitleParserError>>,
    default_response: Option<ParsedTitle>,
    global_error: Option<TitleParserError>,
    call_delay: Duration,
    recorded_inputs: Vec<TitleParseInput>,
}

/// Thread-safe programmable test double for [`AnthropicClient`].
///
/// Never stores or logs `api_key` values passed to [`AnthropicClient::parse_title`].
#[derive(Debug, Default)]
pub struct FakeAnthropicClient {
    state: Mutex<FakeAnthropicState>,
}

impl FakeAnthropicClient {
    /// Construct an empty fake Anthropic client using [`ANTHROPIC_TITLE_PARSER_MODEL`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Program a canned [`ParsedTitle`] returned for exact `input`.
    pub fn set_response(
        &self,
        input: TitleParseInput,
        parsed: ParsedTitle,
    ) -> Result<(), TitleParserError> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| TitleParserError::LockPoisoned)?;
        guard.responses.insert(input, Ok(parsed));
        Ok(())
    }

    /// Program an error returned for exact `input`.
    pub fn set_input_error(
        &self,
        input: TitleParseInput,
        error: TitleParserError,
    ) -> Result<(), TitleParserError> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| TitleParserError::LockPoisoned)?;
        guard.responses.insert(input, Err(error));
        Ok(())
    }

    /// Program a fallback [`ParsedTitle`] returned for any input without a dedicated entry.
    pub fn set_default_response(
        &self,
        parsed: Option<ParsedTitle>,
    ) -> Result<(), TitleParserError> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| TitleParserError::LockPoisoned)?;
        guard.default_response = parsed;
        Ok(())
    }

    /// Force every `parse_title` call to fail with `error`.
    pub fn set_error(&self, error: Option<TitleParserError>) -> Result<(), TitleParserError> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| TitleParserError::LockPoisoned)?;
        guard.global_error = error;
        Ok(())
    }

    /// Program an async delay awaited by every [`AnthropicClient::parse_title`] call.
    ///
    /// Designed for `#[tokio::test(start_paused = true)]` tests that verify time budgets with
    /// Tokio's virtual clock instead of real sleeps.
    pub fn set_call_delay(&self, delay: Duration) -> Result<(), TitleParserError> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| TitleParserError::LockPoisoned)?;
        guard.call_delay = delay;
        Ok(())
    }

    /// Return all inputs passed to [`AnthropicClient::parse_title`] in call order.
    pub fn recorded_inputs(&self) -> Result<Vec<TitleParseInput>, TitleParserError> {
        let guard = self
            .state
            .lock()
            .map_err(|_| TitleParserError::LockPoisoned)?;
        Ok(guard.recorded_inputs.clone())
    }

    /// Return the total number of calls received by [`AnthropicClient::parse_title`].
    pub fn call_count(&self) -> Result<usize, TitleParserError> {
        let guard = self
            .state
            .lock()
            .map_err(|_| TitleParserError::LockPoisoned)?;
        Ok(guard.recorded_inputs.len())
    }
}

impl AnthropicClient for FakeAnthropicClient {
    fn parse_title<'a>(
        &'a self,
        _api_key: &'a SecretValue,
        input: &'a TitleParseInput,
    ) -> AnthropicFuture<'a, ParsedTitle> {
        let (delay, outcome) = match self.state.lock() {
            Ok(mut guard) => {
                guard.recorded_inputs.push(input.clone());
                let delay = guard.call_delay;
                let outcome = if let Some(ref err) = guard.global_error {
                    Err(err.clone())
                } else if let Some(entry) = guard.responses.get(input) {
                    entry.clone()
                } else if let Some(ref default_parsed) = guard.default_response {
                    Ok(default_parsed.clone())
                } else {
                    Err(TitleParserError::InvalidResponse {
                        detail: "no fake Anthropic response configured for input".to_string(),
                    })
                };
                (delay, outcome)
            }
            Err(_) => (Duration::ZERO, Err(TitleParserError::LockPoisoned)),
        };
        Box::pin(async move {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            outcome
        })
    }

    fn model_id(&self) -> &str {
        ANTHROPIC_TITLE_PARSER_MODEL
    }
}
