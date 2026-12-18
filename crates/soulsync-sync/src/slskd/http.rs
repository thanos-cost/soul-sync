//! Loopback HTTP adapter for [`super::Slskd`] targeting slskd 0.26.2 over `reqwest` (`rustls`).
//!
//! # Verified slskd 0.26.2 wire contracts
//!
//! - Every request sends `X-API-Key` from [`SlskdApiKey::expose`] marked sensitive in `reqwest`
//!   headers and never logged or exposed in `Debug`, `Display`, or errors. `POST` requests send
//!   `Content-Type: application/json`; `GET`, `PUT`, and `DELETE` send no `Content-Type` header.
//! - Route parameters `{username}`, `{id}` are percent-encoded once as RFC 3986 path segments
//!   (`%20` for spaces, never `+`, plus `%2F`, `%23`, `%3F`, `%25`, and UTF-8 bytes) to match
//!   slskd's `UrlEncodingModelBinder`.
//! - `GET /api/v0/server` returns `slskd.ServerState`. `isConnected && isLoggedIn` distinguishes a
//!   logged-in slskd from any connecting, logging-in, or retrying state.
//!   Distinguishing active reconnect backoff from a stopped watchdog belongs to
//!   the desktop supervisor's `GET /api/v0/application` probe.
//! - `POST /api/v0/searches` sends `searchTimeout` in milliseconds (inactivity timer in
//!   Soulseek.NET 10.0.2, validated `[Range(5, int.MaxValue)]`). Poll
//!   `GET /api/v0/searches/{id}?includeResponses=false` until both `isComplete == true` and
//!   `endedAt.is_some()` before reading `/responses` so the SQLite finalization race never yields
//!   an empty `[]`. On a client deadline, error, or cancellation while incomplete, call
//!   `PUT /api/v0/searches/{id}` before `DELETE /api/v0/searches/{id}` to release slskd's
//!   `SearchSemaphore` slot immediately.
//! - Only `POST /api/v0/searches` returns `409 Conflict` when logged out; `browse` and `enqueue`
//!   return `500 Internal Server Error` both when logged out and on peer failures, while
//!   database-backed reads and deletes return `200`/`204`/`404` even while disconnected.
//! - `GET /api/v0/users/{username}/browse` returns `Soulseek.BrowseResponse`, where `files` carry
//!   peer `attributes` whose undefined integer codes can serialize as JSON numbers. The private
//!   `WireBrowseFile` struct omits `attributes` so unknown codes never break deserialization.
//! - `POST /api/v0/transfers/downloads/{username}` returns `201 Created` with
//!   `{"enqueued": [...], "failed": [{}...]}` where each skipped item is `{}` because .NET 10
//!   leaves `IncludeFields = false`. `WireEnqueueResponse.failed` uses `serde::de::IgnoredAny` so
//!   both `{}` and populated objects are tolerated.
//! - `Transfer.stateDescription` is `[JsonIgnore]` in 0.26.2 and never appears in JSON.
//!   `requestedAt` and `enqueuedAt` lack trailing `"Z"` on `GET /api/v0/transfers/downloads`, so
//!   transfer timestamps stay strings.
//! - All JSON deserialization happens into private typed wire structs in this module
//!   (`CODING_STANDARDS.md` rule 6). No `serde_json::Value` crosses the [`super::Slskd`] seam.

use std::collections::HashSet;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, RETRY_AFTER};
use reqwest::{StatusCode, Url};
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::pacing;
use crate::settings::SlskdApiKey;

use super::types::{
    BrowseDirectory, BrowseFile, BrowseResponse, DownloadTransfer, EnqueueFileRequest,
    EnqueueOutcome, PeerUsername, RemoteDirectory, RemotePath, SearchFile, SearchId, SearchOptions,
    SearchResponse, ServerState, SlskdError, StartedSearch, TransferId, UnavailableReason,
    BROWSE_TIMEOUT, DEFAULT_TIMEOUT,
};
use super::{
    classify_transfer_state, is_active_download_state, join_slskd_path, require_logged_in,
    select_browse_directory, Slskd, SlskdFuture,
};

/// RFC 3986 unreserved characters kept unencoded inside a single path segment.
///
/// Matches Python's `urllib.parse.quote(s, safe="")` and slskd 0.26.2 `UrlEncodingModelBinder`
/// (`Uri.UnescapeDataString`), encoding space as `%20` (never `+`), `/` as `%2F`, `#` as `%23`,
/// `?` as `%3F`, `%` as `%25`, and UTF-8 bytes.
const PATH_SEGMENT_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// Upper bound on best-effort `PUT`/`DELETE` search cleanup timeout after cancellation or failure.
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum brief polls waiting for `endedAt` after sending `PUT /api/v0/searches/{id}` on deadline.
const FINALIZE_POLL_ATTEMPTS: usize = 5;

/// Cap on error body snippets stored in [`SlskdError`] detail strings.
const MAX_ERROR_DETAIL_CHARS: usize = 512;

/// Configuration for [`HttpSlskd`].
///
/// Redacts `api_key` in [`fmt::Debug`] and intentionally omits `Display`, `Serialize`, and
/// `Deserialize`.
#[derive(Clone)]
pub struct HttpSlskdConfig {
    /// Loopback base URL (for example `"http://127.0.0.1:54321"`).
    pub base_url: String,
    /// Generated `X-API-Key` secret for the supervised slskd helper.
    pub api_key: SlskdApiKey,
    /// Shutdown receiver set to `true` when the supervised slskd helper stops or restarts.
    pub cancel_rx: watch::Receiver<bool>,
    /// Default HTTP timeout (`15s`).
    pub default_timeout: Duration,
    /// Peer browse HTTP timeout (`45s`).
    pub browse_timeout: Duration,
}

impl HttpSlskdConfig {
    /// Build a loopback configuration with SoulSync's standard `15s` / `45s` timeouts.
    pub fn new(
        base_url: impl Into<String>,
        api_key: SlskdApiKey,
        cancel_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            base_url: base_url.into(),
            api_key,
            cancel_rx,
            default_timeout: DEFAULT_TIMEOUT,
            browse_timeout: BROWSE_TIMEOUT,
        }
    }
}

impl fmt::Debug for HttpSlskdConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpSlskdConfig")
            .field("base_url", &self.base_url)
            .field("api_key", &self.api_key)
            .field("cancelled", &*self.cancel_rx.borrow())
            .field("default_timeout", &self.default_timeout)
            .field("browse_timeout", &self.browse_timeout)
            .finish()
    }
}

/// Loopback HTTP adapter speaking to slskd 0.26.2 over `reqwest` with `rustls`.
pub struct HttpSlskd {
    config: HttpSlskdConfig,
    client: reqwest::Client,
    owned_searches: Arc<Mutex<HashSet<SearchId>>>,
}

/// What a search cleanup needs, cloneable so a dropped `finish_search` can hand it to a task.
///
/// Its requests ignore the shutdown signal on purpose: stopping and deleting searches is what
/// shutdown, sleep, and cancellation must still do (`PUT` frees the `SearchSemaphore` slot, `DELETE` removes the `search.db`
/// row, and both answer `404` for an unknown ID, so repeating them is harmless).
#[derive(Clone)]
struct SearchCleanup {
    client: reqwest::Client,
    base_url: String,
    owned_searches: Arc<Mutex<HashSet<SearchId>>>,
    timeout: Duration,
}

impl SearchCleanup {
    /// `PUT` then `DELETE` one search, and stop tracking it once `DELETE` succeeded. A failed
    /// `PUT` is logged and the `DELETE` still runs; a failed `DELETE` keeps the ID tracked for
    /// [`Slskd::cleanup_owned_searches`].
    async fn stop_and_delete(&self, search_id: &SearchId) -> Result<(), SlskdError> {
        let url = format!(
            "{}/api/v0/searches/{}",
            self.base_url,
            encode_path_segment(search_id.as_str())
        );
        match send_and_read_text(self.client.put(&url).timeout(self.timeout)).await {
            Ok(resp) if resp.status.is_success() || resp.status == StatusCode::NOT_FOUND => {}
            Ok(resp) => tracing::debug!(
                search_id = %search_id,
                error = %map_http_status_error(&resp, false),
                "PUT /api/v0/searches/{{id}} failed during search cleanup"
            ),
            Err(err) => tracing::debug!(
                search_id = %search_id,
                error = %map_reqwest_error(err),
                "PUT /api/v0/searches/{{id}} failed during search cleanup"
            ),
        }
        let resp = send_and_read_text(self.client.delete(&url).timeout(self.timeout))
            .await
            .map_err(map_reqwest_error)?;
        if resp.status.is_success() || resp.status == StatusCode::NOT_FOUND {
            self.owned_searches
                .lock()
                .map_err(|_| SlskdError::LockPoisoned)?
                .remove(search_id);
            Ok(())
        } else {
            Err(map_http_status_error(&resp, false))
        }
    }
}

/// Stops and deletes a search when the `finish_search` future that owns it is dropped before
/// its own cleanup ran (engine shutdown, a cancelled run, sleep). The ID stays in the
/// owned-search registry until the `DELETE` succeeds, so the sweep catches a failed attempt.
struct AbandonedSearchGuard {
    cleanup: Option<SearchCleanup>,
    search_id: SearchId,
}

impl AbandonedSearchGuard {
    fn disarm(&mut self) {
        self.cleanup = None;
    }
}

impl Drop for AbandonedSearchGuard {
    fn drop(&mut self) {
        let Some(cleanup) = self.cleanup.take() else {
            return;
        };
        let search_id = self.search_id.clone();
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(async move {
                    if let Err(err) = cleanup.stop_and_delete(&search_id).await {
                        tracing::warn!(
                            search_id = %search_id,
                            error = %err,
                            "could not delete an abandoned slskd search; the owned-search sweep will retry"
                        );
                    }
                });
            }
            Err(_) => tracing::warn!(
                search_id = %search_id,
                "no runtime to delete an abandoned slskd search; the owned-search sweep will retry"
            ),
        }
    }
}

impl fmt::Debug for HttpSlskd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let owned_count = self
            .owned_searches
            .lock()
            .map(|guard| guard.len())
            .unwrap_or(0);
        f.debug_struct("HttpSlskd")
            .field("config", &self.config)
            .field("owned_search_count", &owned_count)
            .finish()
    }
}

impl HttpSlskd {
    /// Construct a new loopback slskd HTTP adapter using `reqwest` with `rustls`.
    pub fn new(mut config: HttpSlskdConfig) -> Result<Self, SlskdError> {
        let trimmed_base = config.base_url.trim().trim_end_matches('/').to_string();
        if trimmed_base.is_empty() {
            return Err(SlskdError::InvalidRequest(
                "slskd base URL must not be empty".to_string(),
            ));
        }
        let parsed = Url::parse(&trimmed_base)
            .map_err(|err| SlskdError::InvalidRequest(format!("invalid slskd base URL: {err}")))?;
        if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
            return Err(SlskdError::InvalidRequest(
                "slskd base URL must use http or https with a host".to_string(),
            ));
        }
        if config.default_timeout.is_zero() || config.browse_timeout.is_zero() {
            return Err(SlskdError::InvalidRequest(
                "slskd HTTP timeouts must be positive".to_string(),
            ));
        }
        config.base_url = trimmed_base;

        let mut headers = HeaderMap::new();
        let mut api_key_header = HeaderValue::from_str(config.api_key.expose()).map_err(|_| {
            SlskdError::ClientInit("X-API-Key is not a valid HTTP header value".to_string())
        })?;
        api_key_header.set_sensitive(true);
        headers.insert(HeaderName::from_static("x-api-key"), api_key_header);
        headers.insert(
            HeaderName::from_static("accept"),
            HeaderValue::from_static("application/json"),
        );

        // Disable system proxies so loopback calls to 127.0.0.1 never route through a host proxy.
        let client = reqwest::Client::builder()
            .default_headers(headers)
            .no_proxy()
            .build()
            .map_err(|err| SlskdError::ClientInit(err.to_string()))?;

        Ok(Self {
            config,
            client,
            owned_searches: Arc::new(Mutex::new(HashSet::new())),
        })
    }

    /// Return the configured loopback base URL.
    pub fn base_url(&self) -> &str {
        &self.config.base_url
    }

    fn endpoint_url(&self, path: &str) -> String {
        format!("{}{path}", self.config.base_url)
    }

    fn is_cancelled(&self) -> bool {
        *self.config.cancel_rx.borrow()
    }

    fn track_owned_search(&self, search_id: SearchId) -> Result<(), SlskdError> {
        let mut guard = self
            .owned_searches
            .lock()
            .map_err(|_| SlskdError::LockPoisoned)?;
        guard.insert(search_id);
        Ok(())
    }

    fn search_cleanup(&self) -> SearchCleanup {
        SearchCleanup {
            client: self.client.clone(),
            base_url: self.config.base_url.clone(),
            owned_searches: Arc::clone(&self.owned_searches),
            timeout: self.config.default_timeout.min(CLEANUP_TIMEOUT),
        }
    }

    fn untrack_owned_search(&self, search_id: &SearchId) -> Result<(), SlskdError> {
        let mut guard = self
            .owned_searches
            .lock()
            .map_err(|_| SlskdError::LockPoisoned)?;
        guard.remove(search_id);
        Ok(())
    }

    fn snapshot_owned_searches(&self) -> Result<Vec<SearchId>, SlskdError> {
        let guard = self
            .owned_searches
            .lock()
            .map_err(|_| SlskdError::LockPoisoned)?;
        Ok(guard.iter().cloned().collect())
    }

    async fn sleep_cancellable(&self, duration: Duration) -> Result<(), SlskdError> {
        if duration.is_zero() {
            return if self.is_cancelled() {
                Err(SlskdError::Cancelled)
            } else {
                Ok(())
            };
        }
        let mut cancel_rx = self.config.cancel_rx.clone();
        if *cancel_rx.borrow() {
            return Err(SlskdError::Cancelled);
        }
        tokio::select! {
            biased;
            () = wait_for_cancel(&mut cancel_rx) => Err(SlskdError::Cancelled),
            () = tokio::time::sleep(duration) => Ok(()),
        }
    }

    async fn execute_request(
        &self,
        builder: reqwest::RequestBuilder,
        timeout: Duration,
        respect_cancel: bool,
    ) -> Result<HttpResponse, SlskdError> {
        let builder = builder.timeout(timeout);
        let response_res = if respect_cancel {
            let mut cancel_rx = self.config.cancel_rx.clone();
            if *cancel_rx.borrow() {
                return Err(SlskdError::Cancelled);
            }
            tokio::select! {
                biased;
                () = wait_for_cancel(&mut cancel_rx) => return Err(SlskdError::Cancelled),
                res = send_and_read_text(builder) => res,
            }
        } else {
            send_and_read_text(builder).await
        };

        response_res.map_err(map_reqwest_error)
    }

    async fn get_search_state(&self, search_id: &SearchId) -> Result<WireSearchState, SlskdError> {
        let encoded_id = encode_path_segment(search_id.as_str());
        let url = self.endpoint_url(&format!("/api/v0/searches/{encoded_id}"));
        let builder = self.client.get(url).query(&[("includeResponses", "false")]);
        let resp = self
            .execute_request(builder, self.config.default_timeout, true)
            .await?;
        if !resp.status.is_success() {
            return Err(map_http_status_error(&resp, false));
        }
        serde_json::from_str::<WireSearchState>(&resp.body).map_err(|err| SlskdError::Protocol {
            endpoint: "GET /api/v0/searches/{id}",
            detail: err.to_string(),
        })
    }

    async fn cancel_search_http(
        &self,
        search_id: &SearchId,
        timeout: Duration,
        respect_cancel: bool,
    ) -> Result<(), SlskdError> {
        let encoded_id = encode_path_segment(search_id.as_str());
        let url = self.endpoint_url(&format!("/api/v0/searches/{encoded_id}"));
        let builder = self.client.put(url);
        let resp = self
            .execute_request(builder, timeout, respect_cancel)
            .await?;
        if resp.status.is_success() || resp.status == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(map_http_status_error(&resp, false))
        }
    }

    async fn delete_search_http(
        &self,
        search_id: &SearchId,
        timeout: Duration,
        respect_cancel: bool,
    ) -> Result<(), SlskdError> {
        let encoded_id = encode_path_segment(search_id.as_str());
        let url = self.endpoint_url(&format!("/api/v0/searches/{encoded_id}"));
        let builder = self.client.delete(url);
        let resp = self
            .execute_request(builder, timeout, respect_cancel)
            .await?;
        // DELETE /api/v0/searches/{id} returns 204 No Content or 404 Not Found.
        if resp.status.is_success() || resp.status == StatusCode::NOT_FOUND {
            self.untrack_owned_search(search_id)?;
            Ok(())
        } else {
            Err(map_http_status_error(&resp, false))
        }
    }

    /// Best-effort cleanup after a search starts: cancel via `PUT` when incomplete to free
    /// slskd's `SearchSemaphore` slot, then `DELETE` the search row regardless of cancellation.
    async fn cleanup_search_best_effort(&self, search_id: &SearchId, cancel_active: bool) {
        let cleanup_timeout = self.config.default_timeout.min(CLEANUP_TIMEOUT);
        if cancel_active {
            if let Err(err) = self
                .cancel_search_http(search_id, cleanup_timeout, false)
                .await
            {
                tracing::debug!(
                    search_id = %search_id,
                    error = %err,
                    "best-effort PUT /api/v0/searches/{{id}} failed during cleanup"
                );
            }
        }
        if let Err(err) = self
            .delete_search_http(search_id, cleanup_timeout, false)
            .await
        {
            tracing::debug!(
                search_id = %search_id,
                error = %err,
                "best-effort DELETE /api/v0/searches/{{id}} failed during cleanup"
            );
        }
    }

    async fn poll_and_fetch_search(
        &self,
        search_id: &SearchId,
        already_finalized: bool,
        options: SearchOptions,
        needs_cancel_put: &mut bool,
    ) -> Result<Vec<SearchResponse>, SlskdError> {
        // Tolerates any initial `state` value from POST /api/v0/searches
        // ("Requested", "Queued", "InProgress", or already finalized).
        if !already_finalized {
            // Pacing row 9: client deadline `timeout + min(10 s, timeout)`.
            let deadline = Instant::now() + pacing::search_deadline(options.timeout);

            let initial_wait = options.initial_wait.min(options.timeout);
            if !initial_wait.is_zero() {
                self.sleep_cancellable(initial_wait).await?;
            }

            let poll_step = options.poll_interval.max(Duration::from_millis(1));
            loop {
                let state = self.get_search_state(search_id).await?;
                tracing::debug!(
                    search_id = %search_id,
                    state = %state.state,
                    is_complete = state.is_complete,
                    has_ended_at = state.ended_at.is_some(),
                    "polled slskd search state"
                );
                if state.is_complete {
                    *needs_cancel_put = false;
                }
                // Wait for both `isComplete == true` and `endedAt.is_some()` so we do not read
                // `[]` during slskd's SearchService.cs:278-285 SQLite finalization race. If a
                // server omits `endedAt`, the safety deadline still breaks and fetches responses.
                if state.is_complete && state.ended_at.is_some() {
                    break;
                }

                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    if !state.is_complete {
                        // Stop the running search on slskd so it commits partial responses to
                        // search.db and releases its SearchSemaphore slot.
                        if let Err(err) = self
                            .cancel_search_http(search_id, self.config.default_timeout, true)
                            .await
                        {
                            if matches!(err, SlskdError::Cancelled) {
                                return Err(err);
                            }
                            tracing::debug!(
                                search_id = %search_id,
                                error = %err,
                                "PUT /api/v0/searches/{{id}} failed on deadline; attempting responses read"
                            );
                        } else {
                            *needs_cancel_put = false;
                        }

                        // Poll briefly for `endedAt` after PUT so SearchService finishes writing
                        // ResponsesJson before GET /responses.
                        let finalize_sleep =
                            poll_step.clamp(Duration::from_millis(5), Duration::from_millis(100));
                        for attempt in 0..FINALIZE_POLL_ATTEMPTS {
                            let finalized = self.get_search_state(search_id).await?;
                            if finalized.is_complete {
                                *needs_cancel_put = false;
                            }
                            if finalized.is_complete && finalized.ended_at.is_some() {
                                break;
                            }
                            if attempt + 1 < FINALIZE_POLL_ATTEMPTS {
                                self.sleep_cancellable(finalize_sleep).await?;
                            }
                        }
                    }
                    break;
                }

                self.sleep_cancellable(poll_step.min(remaining)).await?;
            }
        }

        let encoded_id = encode_path_segment(search_id.as_str());
        let responses_url = self.endpoint_url(&format!("/api/v0/searches/{encoded_id}/responses"));
        let resp = self
            .execute_request(
                self.client.get(responses_url),
                self.config.default_timeout,
                true,
            )
            .await?;
        if !resp.status.is_success() {
            return Err(map_http_status_error(&resp, false));
        }

        let wire_responses =
            serde_json::from_str::<Vec<WireSearchResponse>>(&resp.body).map_err(|err| {
                SlskdError::Protocol {
                    endpoint: "GET /api/v0/searches/{id}/responses",
                    detail: err.to_string(),
                }
            })?;
        wire_responses
            .into_iter()
            .map(convert_wire_search_response)
            .collect()
    }
}

impl Slskd for HttpSlskd {
    fn server_state(&self) -> SlskdFuture<'_, ServerState> {
        Box::pin(async move {
            let url = self.endpoint_url("/api/v0/server");
            let resp = self
                .execute_request(self.client.get(url), self.config.default_timeout, true)
                .await?;
            if !resp.status.is_success() {
                return Err(map_http_status_error(&resp, false));
            }
            let wire = serde_json::from_str::<WireServerState>(&resp.body).map_err(|err| {
                SlskdError::Protocol {
                    endpoint: "GET /api/v0/server",
                    detail: err.to_string(),
                }
            })?;
            Ok(ServerState {
                address: wire.address,
                ip_end_point: wire.ip_end_point,
                state: wire.state,
                is_connected: wire.is_connected,
                is_connecting: wire.is_connecting,
                is_logged_in: wire.is_logged_in,
                is_logging_in: wire.is_logging_in,
                is_transitioning: wire.is_transitioning,
            })
        })
    }

    fn ensure_ready(&self) -> SlskdFuture<'_, ServerState> {
        Box::pin(async move {
            let state = self.server_state().await?;
            require_logged_in(state)
        })
    }

    fn start_search<'a>(
        &'a self,
        query: &'a str,
        options: SearchOptions,
    ) -> SlskdFuture<'a, StartedSearch> {
        Box::pin(async move {
            if query.trim().is_empty() {
                return Err(SlskdError::InvalidRequest(
                    "search query must not be empty".to_string(),
                ));
            }
            if self.is_cancelled() {
                return Err(SlskdError::Cancelled);
            }

            // No readiness check here: `SearchGate` runs `ensure_ready` before it enters the
            // gate, and `POST /api/v0/searches` itself answers 409 when slskd is logged out
            // (mapped to Unavailable(LoggedOut) below).

            // slskd stores the request's optional `id` as the search's primary key
            // (`id`, `Guid?`,
            // `SearchesController.cs:101`). Choosing it here lets the ID be recorded as owned
            // before the POST, so a POST dropped in flight still leaves a search to delete.
            let requested_id = SearchId::new(uuid::Uuid::new_v4().to_string())?;
            if options.track_owned {
                self.track_owned_search(requested_id.clone())?;
            }
            let mut abandoned = AbandonedSearchGuard {
                cleanup: options.track_owned.then(|| self.search_cleanup()),
                search_id: requested_id.clone(),
            };

            // Soulseek.NET SearchRequest validates searchTimeout in [5, int.MaxValue] ms.
            let search_timeout_ms = options.timeout.as_millis().clamp(5, i32::MAX as u128) as u32;
            let payload = WireSearchRequest {
                id: requested_id.as_str(),
                search_text: query,
                search_timeout: search_timeout_ms,
                filter_responses: options.filter_responses,
                maximum_peer_queue_length: options.max_peer_queue,
                minimum_peer_upload_speed: options.min_peer_speed,
            };

            let url = self.endpoint_url("/api/v0/searches");
            // A transport error or the shutdown signal leaves it unknown whether slskd stored
            // the search, so the armed guard stops and deletes it (404 is tolerated).
            let resp = self
                .execute_request(
                    self.client.post(url).json(&payload),
                    self.config.default_timeout,
                    true,
                )
                .await?;
            if !resp.status.is_success() {
                // slskd answers 200 only once the search is stored in search.db; every other
                // status means no search exists.
                abandoned.disarm();
                self.untrack_owned_search(&requested_id)?;
                // Only POST /api/v0/searches returns 409 Conflict when slskd is not logged in.
                return Err(map_http_status_error(&resp, true));
            }

            let created = serde_json::from_str::<WireSearchState>(&resp.body).map_err(|err| {
                SlskdError::Protocol {
                    endpoint: "POST /api/v0/searches",
                    detail: err.to_string(),
                }
            })?;
            let search_id =
                SearchId::new(created.id.clone()).map_err(|err| SlskdError::Protocol {
                    endpoint: "POST /api/v0/searches",
                    detail: format!("invalid search id: {err}"),
                })?;
            if options.track_owned && search_id != requested_id {
                // Not expected from slskd 0.26.2; track the ID it reports so the sweep finds it.
                self.track_owned_search(search_id.clone())?;
                self.untrack_owned_search(&requested_id)?;
            }
            abandoned.disarm();

            Ok(StartedSearch::new(
                search_id,
                query,
                created.is_complete,
                created.ended_at.is_some(),
            ))
        })
    }

    fn finish_search<'a>(
        &'a self,
        started: StartedSearch,
        options: SearchOptions,
    ) -> SlskdFuture<'a, Vec<SearchResponse>> {
        Box::pin(async move {
            let mut abandoned = AbandonedSearchGuard {
                cleanup: Some(self.search_cleanup()),
                search_id: started.id().clone(),
            };
            let mut needs_cancel_put = !started.is_complete();
            let already_finalized = started.is_complete() && started.is_finalized();
            let result = self
                .poll_and_fetch_search(
                    started.id(),
                    already_finalized,
                    options,
                    &mut needs_cancel_put,
                )
                .await;

            // From here the future may still be dropped mid-cleanup; the guard stays armed
            // until the inline cleanup has finished.
            self.cleanup_search_best_effort(started.id(), needs_cancel_put)
                .await;
            abandoned.disarm();
            result
        })
    }

    fn search<'a>(
        &'a self,
        query: &'a str,
        options: SearchOptions,
    ) -> SlskdFuture<'a, Vec<SearchResponse>> {
        Box::pin(async move {
            self.ensure_ready().await?;
            let started = self.start_search(query, options).await?;
            self.finish_search(started, options).await
        })
    }

    fn delete_search<'a>(&'a self, search_id: &'a SearchId) -> SlskdFuture<'a, ()> {
        Box::pin(async move {
            self.delete_search_http(search_id, self.config.default_timeout, true)
                .await
        })
    }

    /// Sweep every search this adapter started and has not deleted yet: `PUT` then `DELETE`
    /// each one, ignoring the shutdown signal, so a run that was cancelled, a search whose
    /// `finish_search` was dropped, and a search whose inline `DELETE` failed all end deleted.
    /// Returns the number deleted, or the first error after trying every ID.
    fn cleanup_owned_searches(&self) -> SlskdFuture<'_, usize> {
        Box::pin(async move {
            let owned = self.snapshot_owned_searches()?;
            let cleanup = SearchCleanup {
                timeout: self.config.default_timeout,
                ..self.search_cleanup()
            };
            let mut deleted = 0usize;
            let mut first_error: Option<SlskdError> = None;
            for search_id in owned {
                match cleanup.stop_and_delete(&search_id).await {
                    Ok(()) => deleted += 1,
                    Err(err) => {
                        tracing::debug!(
                            search_id = %search_id,
                            error = %err,
                            "owned-search sweep could not delete a search"
                        );
                        first_error.get_or_insert(err);
                    }
                }
            }
            match first_error {
                Some(err) => Err(err),
                None => Ok(deleted),
            }
        })
    }

    fn browse<'a>(
        &'a self,
        username: &'a PeerUsername,
        timeout: Duration,
    ) -> SlskdFuture<'a, BrowseResponse> {
        Box::pin(async move {
            if timeout.is_zero() {
                return Err(SlskdError::InvalidRequest(
                    "browse timeout must be positive".to_string(),
                ));
            }
            let effective_timeout = timeout.min(self.config.browse_timeout);
            let encoded_user = encode_path_segment(username.as_str());
            let url = self.endpoint_url(&format!("/api/v0/users/{encoded_user}/browse"));
            let resp = self
                .execute_request(self.client.get(url), effective_timeout, true)
                .await?;

            // GET /api/v0/users/{username}/browse returns 404 when the peer is offline or
            // blacklisted, and 500 both when slskd is logged out and when a peer connection fails
            // or times out.
            if resp.status == StatusCode::NOT_FOUND {
                return Err(SlskdError::PeerNotFound {
                    username: username.clone(),
                    detail: extract_error_detail(&resp.body),
                });
            }
            if !resp.status.is_success() {
                return Err(map_http_status_error(&resp, false));
            }

            let wire = serde_json::from_str::<WireBrowseResponse>(&resp.body).map_err(|err| {
                SlskdError::Protocol {
                    endpoint: "GET /api/v0/users/{username}/browse",
                    detail: err.to_string(),
                }
            })?;
            convert_wire_browse_response(wire)
        })
    }

    fn browse_directory<'a>(
        &'a self,
        username: &'a PeerUsername,
        directory: &'a RemoteDirectory,
        timeout: Duration,
    ) -> SlskdFuture<'a, Vec<BrowseFile>> {
        Box::pin(async move {
            let browse = self.browse(username, timeout).await?;
            Ok(select_browse_directory(browse, directory))
        })
    }

    fn enqueue<'a>(
        &'a self,
        username: &'a PeerUsername,
        files: &'a [EnqueueFileRequest],
    ) -> SlskdFuture<'a, EnqueueOutcome> {
        Box::pin(async move {
            if files.is_empty() {
                return Err(SlskdError::InvalidRequest(
                    "enqueue file list must not be empty".to_string(),
                ));
            }
            let encoded_user = encode_path_segment(username.as_str());
            let url = self.endpoint_url(&format!("/api/v0/transfers/downloads/{encoded_user}"));
            let payload: Vec<WireQueueDownloadRequest<'_>> = files
                .iter()
                .map(|file| WireQueueDownloadRequest {
                    filename: file.filename.as_str(),
                    size: file.size.get(),
                })
                .collect();

            let resp = self
                .execute_request(
                    self.client.post(url).json(&payload),
                    self.config.default_timeout,
                    true,
                )
                .await?;
            if !resp.status.is_success() {
                return Err(map_http_status_error(&resp, false));
            }

            if resp.body.trim().is_empty() {
                return Ok(EnqueueOutcome::default());
            }

            let wire = serde_json::from_str::<WireEnqueueResponse>(&resp.body).map_err(|err| {
                SlskdError::Protocol {
                    endpoint: "POST /api/v0/transfers/downloads/{username}",
                    detail: err.to_string(),
                }
            })?;
            let enqueued = wire
                .enqueued
                .into_iter()
                .map(|transfer| {
                    convert_wire_transfer(
                        transfer,
                        Some(username.as_str()),
                        None,
                        "POST /api/v0/transfers/downloads/{username}",
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(EnqueueOutcome {
                enqueued,
                skipped_count: wire.failed.len(),
            })
        })
    }

    fn get_downloads(&self, include_removed: bool) -> SlskdFuture<'_, Vec<DownloadTransfer>> {
        Box::pin(async move {
            let url = self.endpoint_url("/api/v0/transfers/downloads");
            let flag = if include_removed { "true" } else { "false" };
            let resp = self
                .execute_request(
                    self.client.get(url).query(&[("includeRemoved", flag)]),
                    self.config.default_timeout,
                    true,
                )
                .await?;
            if !resp.status.is_success() {
                return Err(map_http_status_error(&resp, false));
            }

            let wire_users =
                serde_json::from_str::<Vec<WireUserDownloads>>(&resp.body).map_err(|err| {
                    SlskdError::Protocol {
                        endpoint: "GET /api/v0/transfers/downloads",
                        detail: err.to_string(),
                    }
                })?;

            let mut flattened = Vec::new();
            for user in wire_users {
                for dir in user.directories {
                    for file in dir.files {
                        flattened.push(convert_wire_transfer(
                            file,
                            Some(user.username.as_str()),
                            Some(dir.directory.as_str()),
                            "GET /api/v0/transfers/downloads",
                        )?);
                    }
                }
            }
            Ok(flattened)
        })
    }

    fn count_active_downloads(&self) -> SlskdFuture<'_, usize> {
        Box::pin(async move {
            let downloads = self.get_downloads(false).await?;
            Ok(downloads
                .iter()
                .filter(|transfer| is_active_download_state(&transfer.state))
                .count())
        })
    }

    fn remove_download<'a>(
        &'a self,
        username: &'a PeerUsername,
        transfer_id: &'a TransferId,
        remove: bool,
    ) -> SlskdFuture<'a, ()> {
        Box::pin(async move {
            let encoded_user = encode_path_segment(username.as_str());
            let encoded_id = encode_path_segment(transfer_id.as_str());
            let url = self.endpoint_url(&format!(
                "/api/v0/transfers/downloads/{encoded_user}/{encoded_id}"
            ));
            let flag = if remove { "true" } else { "false" };
            let resp = self
                .execute_request(
                    self.client.delete(url).query(&[("remove", flag)]),
                    self.config.default_timeout,
                    true,
                )
                .await?;
            // slskd 0.26.2 returns 204 No Content on success and for unknown valid GUIDs
            // (NotFoundException is unreachable), and 400 Bad Request for non-GUID IDs.
            // Tolerating both 204 and 404 keeps retries idempotent across the TryCancel/Remove
            // race.
            if resp.status.is_success() || resp.status == StatusCode::NOT_FOUND {
                Ok(())
            } else {
                Err(map_http_status_error(&resp, false))
            }
        })
    }
}

// ---------------------------------------------------------------------------
// Private HTTP, encoding, cancellation, and conversion helpers
// ---------------------------------------------------------------------------

struct HttpResponse {
    status: StatusCode,
    retry_after: Option<Duration>,
    body: String,
}

fn encode_path_segment(value: &str) -> String {
    utf8_percent_encode(value, PATH_SEGMENT_ENCODE_SET).to_string()
}

fn parse_retry_after_at(value: &str, now: DateTime<Utc>) -> Option<Duration> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(seconds) = trimmed.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let parsed_date = DateTime::parse_from_rfc2822(trimmed)
        .ok()?
        .with_timezone(&Utc);
    let delta = parsed_date.signed_duration_since(now);
    Some(delta.to_std().unwrap_or(Duration::ZERO))
}

fn parse_retry_after_header(headers: &HeaderMap) -> Option<Duration> {
    let raw = headers.get(RETRY_AFTER)?.to_str().ok()?;
    parse_retry_after_at(raw, Utc::now())
}

async fn send_and_read_text(
    builder: reqwest::RequestBuilder,
) -> Result<HttpResponse, reqwest::Error> {
    let response = builder.send().await?;
    let status = response.status();
    let retry_after = parse_retry_after_header(response.headers());
    let body = response.text().await?;
    Ok(HttpResponse {
        status,
        retry_after,
        body,
    })
}

async fn wait_for_cancel(cancel_rx: &mut watch::Receiver<bool>) {
    if *cancel_rx.borrow() {
        return;
    }
    loop {
        if cancel_rx.changed().await.is_err() {
            // If the sender was dropped without setting `true`, do not spuriously cancel.
            std::future::pending::<()>().await;
        }
        if *cancel_rx.borrow() {
            return;
        }
    }
}

fn map_reqwest_error(err: reqwest::Error) -> SlskdError {
    if err.is_timeout() {
        SlskdError::unavailable(UnavailableReason::TimedOut, err.to_string())
    } else {
        SlskdError::unavailable(UnavailableReason::Unreachable, err.to_string())
    }
}

fn map_http_status_error(resp: &HttpResponse, conflict_means_logged_out: bool) -> SlskdError {
    let code = resp.status.as_u16();
    let detail = extract_error_detail(&resp.body);
    if resp.status == StatusCode::TOO_MANY_REQUESTS {
        return SlskdError::rate_limited(resp.retry_after, detail);
    }
    if conflict_means_logged_out && resp.status == StatusCode::CONFLICT {
        return SlskdError::unavailable(
            UnavailableReason::LoggedOut { server_state: None },
            detail,
        );
    }
    if resp.status.is_server_error() {
        return SlskdError::unavailable(UnavailableReason::HttpStatus(code), detail);
    }
    SlskdError::Rejected {
        status: Some(code),
        detail,
    }
}

fn extract_error_detail(body: &str) -> String {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    // slskd 0.26.2 controllers return plain JSON strings on 4xx/500.
    let decoded = serde_json::from_str::<String>(trimmed).unwrap_or_else(|_| trimmed.to_string());
    if decoded.chars().count() > MAX_ERROR_DETAIL_CHARS {
        let truncated: String = decoded.chars().take(MAX_ERROR_DETAIL_CHARS).collect();
        format!("{truncated}...")
    } else {
        decoded
    }
}

fn convert_wire_search_response(wire: WireSearchResponse) -> Result<SearchResponse, SlskdError> {
    let username = PeerUsername::new(wire.username).map_err(|err| SlskdError::Protocol {
        endpoint: "GET /api/v0/searches/{id}/responses",
        detail: format!("invalid peer username: {err}"),
    })?;
    let files = wire
        .files
        .into_iter()
        .map(|file| {
            let filename = RemotePath::new(file.filename).map_err(|err| SlskdError::Protocol {
                endpoint: "GET /api/v0/searches/{id}/responses",
                detail: format!("invalid file path: {err}"),
            })?;
            Ok(SearchFile {
                filename,
                size: file.size.max(0) as u64,
                extension: file.extension.unwrap_or_default(),
                bit_rate: file.bit_rate,
                bit_depth: file.bit_depth,
                sample_rate: file.sample_rate,
                length: file.length,
                is_variable_bit_rate: file.is_variable_bit_rate,
                code: file.code,
            })
        })
        .collect::<Result<Vec<_>, SlskdError>>()?;

    Ok(SearchResponse {
        username,
        token: wire.token,
        has_free_upload_slot: wire.has_free_upload_slot,
        upload_speed: wire.upload_speed.max(0) as u64,
        queue_length: wire.queue_length.max(0) as u64,
        files,
        locked_file_count: wire.locked_file_count,
    })
}

fn convert_wire_browse_response(wire: WireBrowseResponse) -> Result<BrowseResponse, SlskdError> {
    let mut directories = Vec::with_capacity(wire.directories.len());
    for dir in wire.directories {
        let dir_name = RemoteDirectory::new(dir.name).map_err(|err| SlskdError::Protocol {
            endpoint: "GET /api/v0/users/{username}/browse",
            detail: format!("invalid browse directory name: {err}"),
        })?;
        let mut files = Vec::with_capacity(dir.files.len());
        for file in dir.files {
            let joined = join_slskd_path(dir_name.as_str(), &file.filename);
            let filename = RemotePath::new(joined).map_err(|err| SlskdError::Protocol {
                endpoint: "GET /api/v0/users/{username}/browse",
                detail: format!("invalid browse filename: {err}"),
            })?;
            files.push(BrowseFile {
                filename,
                size: file.size.max(0) as u64,
                extension: file.extension.unwrap_or_default(),
                bit_rate: file.bit_rate,
                bit_depth: file.bit_depth,
                sample_rate: file.sample_rate,
                length: file.length,
                is_variable_bit_rate: file.is_variable_bit_rate,
            });
        }
        directories.push(BrowseDirectory {
            name: dir_name,
            files,
        });
    }
    Ok(BrowseResponse {
        directories,
        locked_directory_count: wire.locked_directory_count,
    })
}

fn convert_wire_transfer(
    wire: WireTransfer,
    outer_username: Option<&str>,
    outer_directory: Option<&str>,
    endpoint: &'static str,
) -> Result<DownloadTransfer, SlskdError> {
    let id = TransferId::new(wire.id).map_err(|err| SlskdError::Protocol {
        endpoint,
        detail: format!("invalid transfer id: {err}"),
    })?;
    let raw_username = if wire.username.trim().is_empty() {
        outer_username.unwrap_or_default().to_string()
    } else {
        wire.username
    };
    let username = PeerUsername::new(raw_username).map_err(|err| SlskdError::Protocol {
        endpoint,
        detail: format!("invalid transfer username: {err}"),
    })?;
    let directory =
        match outer_directory {
            Some(raw) if !raw.trim().is_empty() => Some(RemoteDirectory::new(raw).map_err(
                |err| SlskdError::Protocol {
                    endpoint,
                    detail: format!("invalid transfer directory: {err}"),
                },
            )?),
            _ => None,
        };
    let filename = RemotePath::new(wire.filename).map_err(|err| SlskdError::Protocol {
        endpoint,
        detail: format!("invalid transfer filename: {err}"),
    })?;
    let category = classify_transfer_state(&wire.state);

    Ok(DownloadTransfer {
        id,
        username,
        directory,
        filename,
        size: wire.size.max(0) as u64,
        state: wire.state,
        category,
        requested_at: wire.requested_at,
        enqueued_at: wire.enqueued_at,
        started_at: wire.started_at,
        ended_at: wire.ended_at,
        bytes_transferred: wire.bytes_transferred.max(0) as u64,
        bytes_remaining: wire.bytes_remaining.max(0) as u64,
        average_speed: wire.average_speed,
        percent_complete: wire.percent_complete,
        attempts: wire.attempts,
        removed: wire.removed,
        exception: wire.exception,
        place_in_queue: wire.place_in_queue,
        elapsed_time: wire.elapsed_time,
        remaining_time: wire.remaining_time,
    })
}

// ---------------------------------------------------------------------------
// Private slskd 0.26.2 wire DTOs
//
// Unknown fields are ignored by serde default across all wire structs so live
// 0.26.2 responses with additional fields never fail deserialization.
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireServerState {
    #[serde(default)]
    address: Option<String>,
    #[serde(default)]
    ip_end_point: Option<String>,
    state: String,
    is_connected: bool,
    is_connecting: bool,
    is_logged_in: bool,
    is_logging_in: bool,
    is_transitioning: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WireSearchRequest<'a> {
    id: &'a str,
    search_text: &'a str,
    search_timeout: u32,
    filter_responses: bool,
    maximum_peer_queue_length: u32,
    minimum_peer_upload_speed: u32,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireSearchState {
    id: String,
    #[serde(default)]
    ended_at: Option<String>,
    #[serde(default)]
    state: String,
    #[serde(default)]
    is_complete: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireSearchFile {
    #[serde(default)]
    bit_depth: Option<u32>,
    #[serde(default)]
    bit_rate: Option<u32>,
    #[serde(default)]
    code: i32,
    #[serde(default)]
    extension: Option<String>,
    filename: String,
    #[serde(default)]
    is_variable_bit_rate: Option<bool>,
    #[serde(default)]
    length: Option<u32>,
    #[serde(default)]
    sample_rate: Option<u32>,
    #[serde(default)]
    size: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireSearchResponse {
    #[serde(default)]
    files: Vec<WireSearchFile>,
    #[serde(default)]
    has_free_upload_slot: bool,
    #[serde(default)]
    locked_file_count: u32,
    #[serde(default)]
    queue_length: i64,
    #[serde(default)]
    token: i32,
    #[serde(default)]
    upload_speed: i64,
    username: String,
}

/// Private wire representation of `Soulseek.File` from `GET /api/v0/users/{username}/browse`.
///
/// Intentionally omits `attributes` and `attributeCount` because peers may emit undefined
/// numeric `FileAttributeType` codes.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireBrowseFile {
    #[serde(default)]
    bit_depth: Option<u32>,
    #[serde(default)]
    bit_rate: Option<u32>,
    #[serde(default)]
    extension: Option<String>,
    filename: String,
    #[serde(default)]
    is_variable_bit_rate: Option<bool>,
    #[serde(default)]
    length: Option<u32>,
    #[serde(default)]
    sample_rate: Option<u32>,
    #[serde(default)]
    size: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireBrowseDirectory {
    name: String,
    #[serde(default)]
    files: Vec<WireBrowseFile>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireBrowseResponse {
    #[serde(default)]
    directories: Vec<WireBrowseDirectory>,
    #[serde(default)]
    locked_directory_count: u32,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WireQueueDownloadRequest<'a> {
    filename: &'a str,
    size: u64,
}

/// Wire response for `POST /api/v0/transfers/downloads/{username}` (`201 Created`).
///
/// `failed` uses [`IgnoredAny`] so both `{}` (the .NET 10 `ValueTuple` shape with
/// `IncludeFields = false`) and populated failure objects or strings are tolerated.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireEnqueueResponse {
    #[serde(default)]
    enqueued: Vec<WireTransfer>,
    #[serde(default)]
    failed: Vec<IgnoredAny>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireUserDownloads {
    username: String,
    #[serde(default)]
    directories: Vec<WireDirectoryDownloads>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireDirectoryDownloads {
    #[serde(default)]
    directory: String,
    #[serde(default)]
    files: Vec<WireTransfer>,
}

/// Wire representation of `slskd.Transfers.Transfer`.
///
/// Timestamps stay `String` / `Option<String>` because `TransfersDbContext` omits `"Z"` on
/// `requestedAt` and `enqueuedAt` when reading from SQLite while preserving `"Z"` on `startedAt`
/// and `endedAt`.
/// `stateDescription` is omitted because slskd marks it `[JsonIgnore]`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireTransfer {
    id: String,
    #[serde(default)]
    username: String,
    filename: String,
    #[serde(default)]
    size: i64,
    state: String,
    #[serde(default)]
    requested_at: String,
    #[serde(default)]
    enqueued_at: Option<String>,
    #[serde(default)]
    started_at: Option<String>,
    #[serde(default)]
    ended_at: Option<String>,
    #[serde(default)]
    bytes_transferred: i64,
    #[serde(default)]
    average_speed: f64,
    #[serde(default)]
    place_in_queue: Option<u32>,
    #[serde(default)]
    exception: Option<String>,
    #[serde(default)]
    attempts: u32,
    #[serde(default)]
    removed: bool,
    #[serde(default)]
    bytes_remaining: i64,
    #[serde(default)]
    elapsed_time: Option<String>,
    #[serde(default)]
    percent_complete: f64,
    #[serde(default)]
    remaining_time: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_dtos_deserialize_slskd_0_26_2_payload_shapes() {
        let server_logged_in: WireServerState = serde_json::from_str(
            r#"{
                "address": "vps.slsknet.org",
                "ipEndPoint": "208.76.170.59:2271",
                "state": "Connected, LoggedIn",
                "isConnected": true,
                "isConnecting": false,
                "isLoggedIn": true,
                "isLoggingIn": false,
                "isTransitioning": false
            }"#,
        )
        .expect("parse logged-in ServerState");
        assert!(server_logged_in.is_logged_in);
        assert_eq!(
            server_logged_in.ip_end_point.as_deref(),
            Some("208.76.170.59:2271")
        );

        let server_disconnected: WireServerState = serde_json::from_str(
            r#"{
                "state": "Disconnected",
                "isConnected": false,
                "isConnecting": false,
                "isLoggedIn": false,
                "isLoggingIn": false,
                "isTransitioning": false
            }"#,
        )
        .expect("parse disconnected ServerState with omitted null fields");
        assert!(server_disconnected.address.is_none());
        assert!(server_disconnected.ip_end_point.is_none());

        let search_state: WireSearchState = serde_json::from_str(
            r#"{
                "endedAt": "2026-12-07T01:00:15.6543210Z",
                "fileCount": 3,
                "id": "b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301",
                "isComplete": true,
                "lockedFileCount": 1,
                "responseCount": 1,
                "responses": [],
                "searchText": "Radiohead Creep",
                "startedAt": "2026-12-07T01:00:00.1234567Z",
                "state": "Completed, TimedOut",
                "token": 42
            }"#,
        )
        .expect("parse finalized SearchState");
        assert!(search_state.is_complete);
        assert!(search_state.ended_at.is_some());

        let responses: Vec<WireSearchResponse> = serde_json::from_str(
            r#"[{
                "fileCount": 1,
                "files": [{
                    "bitDepth": 16,
                    "code": 1,
                    "extension": "",
                    "filename": "@@peer1\\Music\\02 - Creep.flac",
                    "length": 238,
                    "sampleRate": 44100,
                    "size": 28412345,
                    "isLocked": false
                }],
                "hasFreeUploadSlot": true,
                "lockedFileCount": 1,
                "lockedFiles": [{"code": 1, "extension": "flac", "filename": "x.flac", "size": 1, "isLocked": false}],
                "queueLength": 0,
                "token": 42,
                "uploadSpeed": 1250000,
                "username": "peer one"
            }]"#,
        )
        .expect("parse SearchResponse list");
        assert_eq!(responses.len(), 1);
        assert_eq!(responses[0].files[0].bit_depth, Some(16));

        // Undefined numeric FileAttributeType in browse attributes must not break parsing.
        let browse: WireBrowseResponse = serde_json::from_str(
            r#"{
                "directories": [{
                    "name": "@@peer1\\Music\\Album",
                    "fileCount": 1,
                    "files": [{
                        "attributeCount": 2,
                        "attributes": [
                            { "type": "BitRate", "value": 320 },
                            { "type": 99, "value": 1 }
                        ],
                        "bitRate": 320,
                        "code": 1,
                        "extension": "",
                        "filename": "01 - Track.mp3",
                        "size": 9543210
                    }]
                }],
                "directoryCount": 1,
                "lockedDirectories": [],
                "lockedDirectoryCount": 0
            }"#,
        )
        .expect("parse BrowseResponse with non-standard attribute code");
        assert_eq!(browse.directories.len(), 1);
        assert_eq!(browse.directories[0].files[0].bit_rate, Some(320));

        let skipped: WireEnqueueResponse =
            serde_json::from_str(r#"{ "enqueued": [], "failed": [{}] }"#)
                .expect("parse 201 enqueue response with empty ValueTuple failed entries");
        assert_eq!(skipped.failed.len(), 1);

        let downloads: Vec<WireUserDownloads> = serde_json::from_str(
            r#"[{
                "username": "peer one",
                "directories": [{
                    "directory": "@@peer1\\Music\\Album",
                    "fileCount": 1,
                    "files": [{
                        "id": "22222222-3333-4444-8555-666666666666",
                        "username": "peer one",
                        "direction": "Download",
                        "filename": "@@peer1\\Music\\Album\\03.flac",
                        "size": 19500000,
                        "state": "Completed, TimedOut",
                        "requestedAt": "2026-12-07T00:55:00.0000000",
                        "enqueuedAt": "2026-12-07T00:55:01.0000000",
                        "endedAt": "2026-12-07T00:58:01.0000000Z",
                        "bytesTransferred": 0,
                        "averageSpeed": 0,
                        "exception": "The operation timed out.",
                        "attempts": 3,
                        "removed": false,
                        "bytesRemaining": 19500000,
                        "percentComplete": 0
                    }]
                }]
            }]"#,
        )
        .expect("parse GET /transfers/downloads without trailing Z on requestedAt");
        assert_eq!(downloads[0].directories[0].files[0].attempts, 3);
    }

    #[test]
    fn http_config_and_client_debug_redact_api_key_and_validate_config() {
        let key = SlskdApiKey::new("super-secret-slskd-api-key-0123456789").expect("valid key");
        let (_tx, rx) = watch::channel(false);
        let cfg = HttpSlskdConfig::new("http://127.0.0.1:50300/", key.clone(), rx.clone());
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("super-secret-slskd-api-key"));
        assert!(dbg.contains("[REDACTED]"));

        let client = HttpSlskd::new(cfg).expect("valid config");
        assert_eq!(client.base_url(), "http://127.0.0.1:50300");
        let client_dbg = format!("{client:?}");
        assert!(!client_dbg.contains("super-secret-slskd-api-key"));
        assert!(client_dbg.contains("[REDACTED]"));

        // Invalid URL and zero timeout are rejected without leaking the key.
        let bad_url = HttpSlskdConfig::new("ftp://127.0.0.1:50300", key.clone(), rx.clone());
        let err = HttpSlskd::new(bad_url).expect_err("non-http scheme must fail");
        assert!(matches!(err, SlskdError::InvalidRequest(_)));
        assert!(!err.to_string().contains("super-secret-slskd-api-key"));

        let mut zero_timeout = HttpSlskdConfig::new("http://127.0.0.1:50300", key, rx);
        zero_timeout.default_timeout = Duration::ZERO;
        assert!(matches!(
            HttpSlskd::new(zero_timeout),
            Err(SlskdError::InvalidRequest(_))
        ));
    }

    #[test]
    fn encode_path_segment_matches_slskd_url_encoding_model_binder() {
        assert_eq!(
            encode_path_segment("peer one/#?%+é"),
            "peer%20one%2F%23%3F%25%2B%C3%A9"
        );
        // Unreserved RFC 3986 characters stay intact, including UUID hyphens.
        assert_eq!(
            encode_path_segment("b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301"),
            "b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301"
        );
    }

    #[test]
    fn parse_retry_after_handles_delay_seconds_http_dates_and_invalid_values() {
        let now = DateTime::parse_from_rfc3339("2026-12-07T06:00:00Z")
            .expect("fixed now")
            .with_timezone(&Utc);
        assert_eq!(parse_retry_after_at("5", now), Some(Duration::from_secs(5)));
        assert_eq!(
            parse_retry_after_at("  0  ", now),
            Some(Duration::from_secs(0))
        );
        assert_eq!(
            parse_retry_after_at("Mon, 07 Dec 2026 06:00:30 GMT", now),
            Some(Duration::from_secs(30))
        );
        assert_eq!(
            parse_retry_after_at("Mon, 07 Dec 2026 05:59:50 GMT", now),
            Some(Duration::ZERO)
        );
        assert_eq!(parse_retry_after_at("", now), None);
        assert_eq!(parse_retry_after_at("-5", now), None);
        assert_eq!(parse_retry_after_at("not-a-date", now), None);
    }
}
