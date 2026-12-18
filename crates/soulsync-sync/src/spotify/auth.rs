//! Spotify Authorization Code flow coordinator, loopback callback capture, and serialized
//! access-token refresh with atomic refresh-token rotation persistence.

use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rand::rngs::OsRng;
use rand::RngCore;
use sha2::{Digest, Sha256};
use soulsync_core::secrets::SecretValue;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Mutex};
use url::{Host, Url};

use crate::settings::{EngineSettings, ProviderCredentialsStatus};

use super::types::{
    SpotifyAccessToken, SpotifyError, StartSpotifyAuthResult,
    DEFAULT_SPOTIFY_ACCESS_TOKEN_REFRESH_MARGIN_SECS, DEFAULT_SPOTIFY_ACCOUNTS_BASE_URL,
    SPOTIFY_LOOPBACK_BIND_ADDR, SPOTIFY_OAUTH_SCOPES, SPOTIFY_REDIRECT_URI,
};
use super::SpotifyTokenEndpoint;

const CSRF_STATE_RANDOM_BYTES: usize = 32;
const MAX_USED_STATES: usize = 128;
const MAX_LOOPBACK_REQUEST_BYTES: usize = 8192;
const LOOPBACK_READ_TIMEOUT: Duration = Duration::from_secs(5);
const LOOPBACK_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const PRIOR_LISTENER_CLOSE_WAIT: Duration = Duration::from_millis(250);
const MAX_TOKEN_EXPIRY_SECS: u64 = 365 * 24 * 3600;

/// Configuration for [`SpotifyAuth`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpotifyAuthConfig {
    /// Spotify Accounts base URL for `/authorize` (injectable in tests).
    pub accounts_base_url: String,
    /// Exact registered OAuth `redirect_uri` (`http://127.0.0.1:8888/callback`).
    pub redirect_uri: String,
    /// Local socket address bound by the temporary loopback callback listener (`127.0.0.1:8888`
    /// in production; `127.0.0.1:0` in tests).
    pub loopback_bind_addr: String,
    /// Space-separated OAuth scopes (`playlist-read-private playlist-read-collaborative`).
    pub scopes: String,
    /// Seconds before expiry to refresh the cached access token proactively.
    pub refresh_margin: Duration,
}

impl Default for SpotifyAuthConfig {
    fn default() -> Self {
        Self {
            accounts_base_url: DEFAULT_SPOTIFY_ACCOUNTS_BASE_URL.to_string(),
            redirect_uri: SPOTIFY_REDIRECT_URI.to_string(),
            loopback_bind_addr: SPOTIFY_LOOPBACK_BIND_ADDR.to_string(),
            scopes: SPOTIFY_OAUTH_SCOPES.to_string(),
            refresh_margin: Duration::from_secs(DEFAULT_SPOTIFY_ACCESS_TOKEN_REFRESH_MARGIN_SECS),
        }
    }
}

#[derive(Clone)]
struct CachedAccessToken {
    access_token: SecretValue,
    expires_at: Instant,
    credential_digest: [u8; 32],
}

impl CachedAccessToken {
    fn is_fresh(&self, refresh_margin: Duration) -> bool {
        self.expires_at.saturating_duration_since(Instant::now()) > refresh_margin
    }
}

/// A rotated refresh token that Spotify returned but the secret store failed to save.
///
/// It is kept in memory so later refreshes send it and later refreshes retry the save.
/// `replaces` is the credential digest of the stored refresh token it replaced, so a disconnect
/// or a new sign-in, which change the stored token, make it stale.
struct UnsavedRefreshToken {
    token: SecretValue,
    replaces: [u8; 32],
}

struct LoopbackClosedGuard(watch::Sender<bool>);

impl Drop for LoopbackClosedGuard {
    fn drop(&mut self) {
        let _ = self.0.send(true);
    }
}

struct PendingSpotifyAuth {
    state: String,
    cancel_tx: Option<watch::Sender<bool>>,
    closed_rx: Option<watch::Receiver<bool>>,
}

#[derive(Default)]
struct PendingAuthState {
    active: Option<PendingSpotifyAuth>,
    used_states: VecDeque<String>,
}

impl PendingAuthState {
    fn is_used(&self, state: &str) -> bool {
        self.used_states
            .iter()
            .any(|used| constant_time_eq(used.as_bytes(), state.as_bytes()))
    }

    fn mark_used(&mut self, state: String) {
        if !self.is_used(&state) {
            if self.used_states.len() >= MAX_USED_STATES {
                self.used_states.pop_front();
            }
            self.used_states.push_back(state);
        }
    }
}

type RefreshResult = Result<SpotifyAccessToken, SpotifyError>;

struct InFlightRefreshSlot {
    flight_id: u64,
    rx: watch::Receiver<Option<RefreshResult>>,
    followers: Arc<AtomicUsize>,
}

struct InFlightLeaderGuard<'a> {
    slot: &'a std::sync::Mutex<Option<InFlightRefreshSlot>>,
    flight_id: u64,
    tx: Option<watch::Sender<Option<RefreshResult>>>,
}

impl InFlightLeaderGuard<'_> {
    fn finish(mut self, result: RefreshResult) {
        if let Ok(mut guard) = self.slot.lock() {
            if guard
                .as_ref()
                .is_some_and(|entry| entry.flight_id == self.flight_id)
            {
                *guard = None;
            }
        }
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(result));
        }
    }
}

impl Drop for InFlightLeaderGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.slot.lock() {
            if guard
                .as_ref()
                .is_some_and(|entry| entry.flight_id == self.flight_id)
            {
                *guard = None;
            }
        }
    }
}

#[derive(Clone, Copy)]
enum RefreshMode<'a> {
    IfNeeded,
    Force,
    ForceIfTokenMatches(&'a str),
}

enum CallbackOutcome {
    Code(String),
    Denied {
        error: String,
        description: Option<String>,
    },
}

enum LoopbackReadOutcome {
    RequestLine { method: String, target: String },
    BadRequest,
    EmptyOrClosed,
    Cancelled,
    TimedOut,
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&lhs, &rhs) in a.iter().zip(b.iter()) {
        diff |= lhs ^ rhs;
    }
    std::hint::black_box(diff) == 0
}

fn credential_digest(
    client_id: &SecretValue,
    client_secret: &SecretValue,
    refresh_token: &SecretValue,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    for piece in [
        client_id.expose().as_bytes(),
        client_secret.expose().as_bytes(),
        refresh_token.expose().as_bytes(),
    ] {
        hasher.update((piece.len() as u64).to_be_bytes());
        hasher.update(piece);
    }
    hasher.finalize().into()
}

fn compute_expires_at(expires_in_secs: u64) -> Instant {
    let bounded = expires_in_secs.min(MAX_TOKEN_EXPIRY_SECS);
    Instant::now()
        .checked_add(Duration::from_secs(bounded))
        .unwrap_or_else(Instant::now)
}

fn sanitize_public_text(raw: &str, max_chars: usize) -> String {
    raw.chars()
        .filter(|ch| !ch.is_control())
        .take(max_chars)
        .collect::<String>()
        .trim()
        .to_string()
}

fn validate_redirect_uri(raw: &str) -> Result<Url, SpotifyError> {
    let parsed = Url::parse(raw.trim()).map_err(|_| {
        SpotifyError::InvalidRedirectUrl("configured redirect URI is not a valid URL".to_string())
    })?;
    match parsed.scheme() {
        "https" => {
            if parsed.host().is_none() {
                return Err(SpotifyError::InvalidRedirectUrl(
                    "redirect URI must include a host".to_string(),
                ));
            }
        }
        "http" => {
            let is_loopback_literal = match parsed.host() {
                Some(Host::Ipv4(ip)) => ip.is_loopback(),
                Some(Host::Ipv6(ip)) => ip.is_loopback(),
                _ => false,
            };
            if !is_loopback_literal {
                return Err(SpotifyError::InvalidRedirectUrl(
                    "HTTP redirect URI must use an explicit loopback IP literal (127.0.0.1 or ::1)"
                        .to_string(),
                ));
            }
        }
        _ => {
            return Err(SpotifyError::InvalidRedirectUrl(
                "redirect URI must use http on loopback or https".to_string(),
            ));
        }
    }
    if parsed.path().is_empty() {
        return Err(SpotifyError::InvalidRedirectUrl(
            "redirect URI must include a callback path".to_string(),
        ));
    }
    Ok(parsed)
}

fn validate_loopback_bind_addr(raw: &str) -> Result<SocketAddr, SpotifyError> {
    let addr = raw.trim().parse::<SocketAddr>().map_err(|_| {
        SpotifyError::LoopbackIo(
            "loopback bind address must be an explicit loopback IP:port literal (127.0.0.1 or ::1)"
                .to_string(),
        )
    })?;
    if !addr.ip().is_loopback() {
        return Err(SpotifyError::LoopbackIo(
            "loopback bind address must use a loopback IP (127.0.0.1 or ::1)".to_string(),
        ));
    }
    Ok(addr)
}

fn parse_callback_query(url: &Url, expected_state: &str) -> Result<CallbackOutcome, SpotifyError> {
    if expected_state.trim().is_empty() {
        return Err(SpotifyError::CsrfStateMismatch);
    }

    let mut state: Option<String> = None;
    let mut code: Option<String> = None;
    let mut error: Option<String> = None;
    let mut error_description: Option<String> = None;

    for (key, value) in url.query_pairs() {
        match key.as_ref() {
            "state" => {
                if state.is_some() {
                    return Err(SpotifyError::CsrfStateMismatch);
                }
                state = Some(value.into_owned());
            }
            "code" => {
                if code.is_some() {
                    return Err(SpotifyError::InvalidRedirectUrl(
                        "callback contained duplicate code parameters".to_string(),
                    ));
                }
                code = Some(value.into_owned());
            }
            "error" => {
                if error.is_some() {
                    return Err(SpotifyError::InvalidRedirectUrl(
                        "callback contained duplicate error parameters".to_string(),
                    ));
                }
                error = Some(value.into_owned());
            }
            "error_description" if error_description.is_none() => {
                error_description = Some(value.into_owned());
            }
            _ => {}
        }
    }

    let received_state = state.ok_or(SpotifyError::CsrfStateMismatch)?;
    if !constant_time_eq(received_state.as_bytes(), expected_state.as_bytes()) {
        return Err(SpotifyError::CsrfStateMismatch);
    }

    if let Some(raw_err) = error {
        let cleaned_err = sanitize_public_text(&raw_err, 128);
        if !cleaned_err.is_empty() {
            let cleaned_desc = error_description
                .map(|d| sanitize_public_text(&d, 256))
                .filter(|d| !d.is_empty());
            return Ok(CallbackOutcome::Denied {
                error: cleaned_err,
                description: cleaned_desc,
            });
        }
    }

    let code_val = code
        .map(|c| c.trim().to_string())
        .filter(|c| !c.is_empty())
        .ok_or_else(|| {
            SpotifyError::InvalidRedirectUrl("callback is missing authorization code".to_string())
        })?;
    if code_val.contains('\0') || code_val.contains('\r') || code_val.contains('\n') {
        return Err(SpotifyError::InvalidRedirectUrl(
            "callback authorization code contains invalid control characters".to_string(),
        ));
    }

    Ok(CallbackOutcome::Code(code_val))
}

async fn read_loopback_http_request(
    stream: &mut TcpStream,
    overall_deadline: tokio::time::Instant,
    cancel_rx: &mut watch::Receiver<bool>,
) -> LoopbackReadOutcome {
    let now = tokio::time::Instant::now();
    if now >= overall_deadline {
        return LoopbackReadOutcome::TimedOut;
    }
    let read_deadline = (now + LOOPBACK_READ_TIMEOUT).min(overall_deadline);

    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];

    loop {
        if *cancel_rx.borrow() {
            return LoopbackReadOutcome::Cancelled;
        }
        let read_res = tokio::select! {
            biased;
            changed = cancel_rx.changed() => {
                if changed.is_err() || *cancel_rx.borrow() {
                    return LoopbackReadOutcome::Cancelled;
                }
                continue;
            }
            _ = tokio::time::sleep_until(read_deadline) => {
                return if tokio::time::Instant::now() >= overall_deadline {
                    LoopbackReadOutcome::TimedOut
                } else {
                    LoopbackReadOutcome::BadRequest
                };
            }
            res = stream.read(&mut chunk) => res,
        };

        match read_res {
            Ok(0) => break,
            Ok(n) => {
                if buf.len().saturating_add(n) > MAX_LOOPBACK_REQUEST_BYTES {
                    return LoopbackReadOutcome::BadRequest;
                }
                buf.extend_from_slice(&chunk[..n]);
                if buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.windows(2).any(|w| w == b"\n\n")
                {
                    break;
                }
            }
            Err(_) => return LoopbackReadOutcome::EmptyOrClosed,
        }
    }

    if buf.is_empty() {
        return LoopbackReadOutcome::EmptyOrClosed;
    }

    let Ok(text) = std::str::from_utf8(&buf) else {
        return LoopbackReadOutcome::BadRequest;
    };
    let Some(first_line) = text.lines().next() else {
        return LoopbackReadOutcome::BadRequest;
    };
    let mut parts = first_line.split_whitespace();
    let (Some(method), Some(target), Some(version), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return LoopbackReadOutcome::BadRequest;
    };
    if !version.starts_with("HTTP/1.") {
        return LoopbackReadOutcome::BadRequest;
    }

    LoopbackReadOutcome::RequestLine {
        method: method.to_string(),
        target: target.to_string(),
    }
}

async fn write_loopback_html_response(
    stream: &mut TcpStream,
    status_line: &str,
    extra_header: Option<&str>,
    heading: &str,
    message: &str,
) {
    let body = format!(
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><title>SoulSync</title></head><body><h1>{heading}</h1><p>{message}</p></body></html>"
    );
    let extra = extra_header.unwrap_or("");
    let response = format!(
        "HTTP/1.1 {status_line}\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\n{extra}Connection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = tokio::time::timeout(LOOPBACK_WRITE_TIMEOUT, async {
        let _ = stream.write_all(response.as_bytes()).await;
        let _ = stream.flush().await;
        let _ = stream.shutdown().await;
    })
    .await;
}

async fn cancel_and_await_listener_close(prior: Option<PendingSpotifyAuth>) {
    if let Some(prior) = prior {
        if let Some(cancel_tx) = prior.cancel_tx {
            let _ = cancel_tx.send(true);
        }
        if let Some(mut closed_rx) = prior.closed_rx {
            let _ = tokio::time::timeout(
                PRIOR_LISTENER_CLOSE_WAIT,
                closed_rx.wait_for(|&closed| closed),
            )
            .await;
        }
    }
}

/// Bound temporary loopback listener awaiting one Spotify OAuth redirect on `/callback`.
///
/// Returned by [`SpotifyAuth::begin_authorization`] when the configured loopback port is free,
/// and passed into [`SpotifyAuth::wait_for_loopback_callback`] on [`crate::runtime::EngineRuntime`].
pub struct SpotifyLoopbackListener {
    listener: TcpListener,
    expected_state: String,
    cancel_rx: watch::Receiver<bool>,
    _closed_guard: LoopbackClosedGuard,
}

impl SpotifyLoopbackListener {
    /// Local bound socket address (enables loopback tests bound to `127.0.0.1:0` to discover the
    /// ephemeral port).
    pub fn local_addr(&self) -> Result<SocketAddr, SpotifyError> {
        self.listener
            .local_addr()
            .map_err(|err| SpotifyError::LoopbackIo(err.to_string()))
    }
}

impl fmt::Debug for SpotifyLoopbackListener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpotifyLoopbackListener")
            .field("local_addr", &self.listener.local_addr().ok())
            .finish()
    }
}

/// Coordinator owning Spotify OAuth authorization, loopback callback capture, serialized token
/// refresh, and atomic `SecretStore::update` refresh-token rotation persistence.
pub struct SpotifyAuth {
    settings: EngineSettings,
    token_endpoint: Arc<dyn SpotifyTokenEndpoint>,
    config: SpotifyAuthConfig,
    access_token_cache: Mutex<Option<CachedAccessToken>>,
    unsaved_refresh_token: std::sync::Mutex<Option<UnsavedRefreshToken>>,
    in_flight_refresh: std::sync::Mutex<Option<InFlightRefreshSlot>>,
    next_flight_id: AtomicU64,
    pending_auth: Mutex<PendingAuthState>,
    begin_auth_lock: Mutex<()>,
}

impl fmt::Debug for SpotifyAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpotifyAuth")
            .field("config", &self.config)
            .field("access_token_cache", &"[REDACTED]")
            .finish()
    }
}

impl SpotifyAuth {
    /// Construct a [`SpotifyAuth`] coordinator with default production configuration.
    pub fn new(settings: EngineSettings, token_endpoint: Arc<dyn SpotifyTokenEndpoint>) -> Self {
        Self::with_config(settings, token_endpoint, SpotifyAuthConfig::default())
    }

    /// Construct a [`SpotifyAuth`] coordinator with explicit test or custom configuration.
    pub fn with_config(
        settings: EngineSettings,
        token_endpoint: Arc<dyn SpotifyTokenEndpoint>,
        config: SpotifyAuthConfig,
    ) -> Self {
        Self {
            settings,
            token_endpoint,
            config,
            access_token_cache: Mutex::new(None),
            unsaved_refresh_token: std::sync::Mutex::new(None),
            in_flight_refresh: std::sync::Mutex::new(None),
            next_flight_id: AtomicU64::new(1),
            pending_auth: Mutex::new(PendingAuthState::default()),
            begin_auth_lock: Mutex::new(()),
        }
    }

    /// Configured OAuth redirect URI (`http://127.0.0.1:8888/callback`).
    pub fn redirect_uri(&self) -> &str {
        &self.config.redirect_uri
    }

    /// Generate a 32-byte cryptographic random hex CSRF `state` token using `OsRng`.
    pub fn generate_csrf_state() -> Result<String, SpotifyError> {
        let mut bytes = [0u8; CSRF_STATE_RANDOM_BYTES];
        OsRng
            .try_fill_bytes(&mut bytes)
            .map_err(|err| SpotifyError::RandomGenerationFailed(err.to_string()))?;
        Ok(hex::encode(bytes))
    }

    /// Build the `GET /authorize` URL containing `client_id`, `response_type=code`,
    /// `redirect_uri`, `scope`, and `state`.
    pub fn build_authorize_url(
        &self,
        client_id: &SecretValue,
        state: &str,
    ) -> Result<String, SpotifyError> {
        if state.trim().is_empty()
            || state.contains('\0')
            || state.contains('\r')
            || state.contains('\n')
        {
            return Err(SpotifyError::InvalidRedirectUrl(
                "OAuth state must be non-empty without control characters".to_string(),
            ));
        }

        let _validated_redirect = validate_redirect_uri(&self.config.redirect_uri)?;

        let trimmed_base = self.config.accounts_base_url.trim().trim_end_matches('/');
        let mut url = Url::parse(&format!("{trimmed_base}/authorize")).map_err(|_| {
            SpotifyError::InvalidRedirectUrl(
                "configured Spotify Accounts base URL is invalid".to_string(),
            )
        })?;
        if !matches!(url.scheme(), "http" | "https") || url.host().is_none() {
            return Err(SpotifyError::InvalidRedirectUrl(
                "configured Spotify Accounts base URL must use http or https with a host"
                    .to_string(),
            ));
        }

        {
            let mut query = url.query_pairs_mut();
            query.append_pair("client_id", client_id.expose());
            query.append_pair("response_type", "code");
            query.append_pair("redirect_uri", &self.config.redirect_uri);
            let scopes = self.config.scopes.trim();
            if !scopes.is_empty() {
                query.append_pair("scope", scopes);
            }
            query.append_pair("state", state);
        }

        Ok(url.into())
    }

    /// Start an interactive Spotify authorization flow: verify Client ID/Secret exist, generate a
    /// fresh CSRF `state`, store it as the active pending session (cancelling any prior listener),
    /// and attempt to bind the loopback TCP listener.
    ///
    /// When the loopback port is already in use, returns `loopback_listening = false`, a non-empty
    /// `loopback_warning`, and `None` for the listener while still returning a valid
    /// `authorize_url` so the user can complete authorization via manual redirect-URL paste.
    pub async fn begin_authorization(
        &self,
    ) -> Result<(StartSpotifyAuthResult, Option<SpotifyLoopbackListener>), SpotifyError> {
        let _begin_guard = self.begin_auth_lock.lock().await;

        let creds = self
            .settings
            .spotify_credentials()?
            .ok_or(SpotifyError::MissingAppCredentials)?;
        let bind_addr = validate_loopback_bind_addr(&self.config.loopback_bind_addr)?;
        let state = Self::generate_csrf_state()?;
        let authorize_url = self.build_authorize_url(creds.client_id(), &state)?;

        // Cancel any previously pending authorization and wait briefly for its loopback socket to
        // close so rebinding the same fixed port succeeds cleanly.
        self.cancel_active_pending_unlocked().await;

        match TcpListener::bind(bind_addr).await {
            Ok(tcp_listener) => {
                let (cancel_tx, cancel_rx) = watch::channel(false);
                let (closed_tx, closed_rx) = watch::channel(false);
                {
                    let mut pending = self.pending_auth.lock().await;
                    pending.active = Some(PendingSpotifyAuth {
                        state: state.clone(),
                        cancel_tx: Some(cancel_tx),
                        closed_rx: Some(closed_rx),
                    });
                }
                let loopback = SpotifyLoopbackListener {
                    listener: tcp_listener,
                    expected_state: state,
                    cancel_rx,
                    _closed_guard: LoopbackClosedGuard(closed_tx),
                };
                Ok((
                    StartSpotifyAuthResult {
                        authorize_url,
                        redirect_uri: self.config.redirect_uri.clone(),
                        loopback_listening: true,
                        loopback_warning: None,
                    },
                    Some(loopback),
                ))
            }
            Err(err) if err.kind() == io::ErrorKind::AddrInUse => {
                {
                    let mut pending = self.pending_auth.lock().await;
                    pending.active = Some(PendingSpotifyAuth {
                        state,
                        cancel_tx: None,
                        closed_rx: None,
                    });
                }
                Ok((
                    StartSpotifyAuthResult {
                        authorize_url,
                        redirect_uri: self.config.redirect_uri.clone(),
                        loopback_listening: false,
                        loopback_warning: Some(format!(
                            "Loopback port {} is already in use; complete Spotify sign-in by pasting the redirect URL.",
                            bind_addr.port()
                        )),
                    },
                    None,
                ))
            }
            Err(err) => Err(SpotifyError::LoopbackIo(err.to_string())),
        }
    }

    /// Wait for one HTTP callback request on `listener` (bounded by `timeout` and cancellation),
    /// verify CSRF `state`, respond with a minimal plain HTML confirmation or error page, exchange
    /// `code`, and persist `spotify_refresh_token` atomically via [`EngineSettings`].
    pub async fn wait_for_loopback_callback(
        &self,
        listener: SpotifyLoopbackListener,
        timeout: Duration,
    ) -> Result<ProviderCredentialsStatus, SpotifyError> {
        let SpotifyLoopbackListener {
            listener,
            expected_state,
            mut cancel_rx,
            _closed_guard,
        } = listener;

        let expected_uri = validate_redirect_uri(&self.config.redirect_uri)?;
        let expected_path = expected_uri.path().to_string();
        let deadline = tokio::time::Instant::now() + timeout;

        if *cancel_rx.borrow() {
            drop(listener);
            drop(_closed_guard);
            return Err(SpotifyError::CallbackCancelled);
        }

        loop {
            let mut stream = tokio::select! {
                biased;
                changed = cancel_rx.changed() => {
                    if changed.is_err() || *cancel_rx.borrow() {
                        drop(listener);
                        drop(_closed_guard);
                        return Err(SpotifyError::CallbackCancelled);
                    }
                    continue;
                }
                _ = tokio::time::sleep_until(deadline) => {
                    drop(listener);
                    drop(_closed_guard);
                    self.clear_matching_pending(&expected_state).await;
                    return Err(SpotifyError::CallbackTimeout);
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _peer)) => stream,
                        Err(err) => {
                            drop(listener);
                            drop(_closed_guard);
                            self.clear_matching_pending(&expected_state).await;
                            return Err(SpotifyError::LoopbackIo(err.to_string()));
                        }
                    }
                }
            };

            let (method, target) =
                match read_loopback_http_request(&mut stream, deadline, &mut cancel_rx).await {
                    LoopbackReadOutcome::RequestLine { method, target } => (method, target),
                    LoopbackReadOutcome::Cancelled => {
                        drop(stream);
                        drop(listener);
                        drop(_closed_guard);
                        return Err(SpotifyError::CallbackCancelled);
                    }
                    LoopbackReadOutcome::TimedOut => {
                        drop(stream);
                        drop(listener);
                        drop(_closed_guard);
                        self.clear_matching_pending(&expected_state).await;
                        return Err(SpotifyError::CallbackTimeout);
                    }
                    LoopbackReadOutcome::EmptyOrClosed => {
                        drop(stream);
                        continue;
                    }
                    LoopbackReadOutcome::BadRequest => {
                        write_loopback_html_response(
                            &mut stream,
                            "400 Bad Request",
                            None,
                            "Bad request",
                            "Malformed HTTP request.",
                        )
                        .await;
                        drop(stream);
                        continue;
                    }
                };

            let parsed_target = if target.starts_with('/') {
                Url::parse(&format!("http://127.0.0.1{target}")).ok()
            } else {
                Url::parse(&target).ok()
            };

            let Some(request_url) = parsed_target else {
                write_loopback_html_response(
                    &mut stream,
                    "400 Bad Request",
                    None,
                    "Bad request",
                    "Malformed callback target.",
                )
                .await;
                drop(stream);
                continue;
            };

            if request_url.path() != expected_path {
                write_loopback_html_response(
                    &mut stream,
                    "404 Not Found",
                    None,
                    "Not found",
                    "Waiting for the Spotify callback.",
                )
                .await;
                drop(stream);
                continue;
            }

            if method != "GET" {
                write_loopback_html_response(
                    &mut stream,
                    "405 Method Not Allowed",
                    Some("Allow: GET\r\n"),
                    "Method not allowed",
                    "Spotify callback requires HTTP GET.",
                )
                .await;
                drop(stream);
                continue;
            }

            let parsed = parse_callback_query(&request_url, &expected_state);

            // A request with a wrong or missing `state` is not from this sign-in, for example a
            // stale tab from an earlier attempt or a local web page. Refuse it and keep waiting.
            if matches!(parsed, Err(SpotifyError::CsrfStateMismatch)) {
                write_loopback_html_response(
                    &mut stream,
                    "400 Bad Request",
                    None,
                    "Not this sign-in",
                    "This page does not belong to the current Spotify sign-in. SoulSync is still waiting for Spotify.",
                )
                .await;
                drop(stream);
                continue;
            }

            // Close the listening socket as soon as a callback for this sign-in reaches `/callback`.
            drop(listener);
            drop(_closed_guard);

            let outcome = match parsed {
                Ok(outcome) => outcome,
                Err(err) => {
                    self.clear_matching_pending(&expected_state).await;
                    write_loopback_html_response(
                        &mut stream,
                        "400 Bad Request",
                        None,
                        "Spotify authorization failed",
                        "Invalid callback parameters. You can close this tab and try again in SoulSync.",
                    )
                    .await;
                    return Err(err);
                }
            };

            // Atomically claim the single-use pending state before any token request.
            if !self.claim_pending_state(&expected_state).await {
                write_loopback_html_response(
                    &mut stream,
                    "400 Bad Request",
                    None,
                    "Spotify authorization cancelled",
                    "This authorization session is no longer active. You can close this tab.",
                )
                .await;
                return Err(SpotifyError::CallbackCancelled);
            }

            match outcome {
                CallbackOutcome::Denied { error, description } => {
                    write_loopback_html_response(
                        &mut stream,
                        "400 Bad Request",
                        None,
                        "Spotify authorization cancelled",
                        "Spotify did not grant access. You can close this tab and return to SoulSync.",
                    )
                    .await;
                    return Err(SpotifyError::AuthorizationDenied { error, description });
                }
                CallbackOutcome::Code(code) => match self.exchange_and_persist_code(&code).await {
                    Ok(status) => {
                        write_loopback_html_response(
                            &mut stream,
                            "200 OK",
                            None,
                            "Spotify connected",
                            "You can close this tab and return to SoulSync.",
                        )
                        .await;
                        return Ok(status);
                    }
                    Err(err) => {
                        write_loopback_html_response(
                                &mut stream,
                                "502 Bad Gateway",
                                None,
                                "Spotify authorization failed",
                                "SoulSync could not finish connecting to Spotify. Return to SoulSync and try again.",
                            )
                            .await;
                        return Err(err);
                    }
                },
            }
        }
    }

    /// Complete the currently pending authorization flow from a user-pasted redirect URL,
    /// cancelling any active loopback listener.
    ///
    /// This is the only way to finish a sign-in besides the loopback listener. The only `state`
    /// it accepts is the one [`Self::begin_authorization`] generated for the pending sign-in, and
    /// that state works once. With no pending sign-in it returns
    /// [`SpotifyError::NoPendingAuthorization`] before any token request.
    pub async fn complete_pending_redirect_url(
        &self,
        redirect_url: &str,
    ) -> Result<ProviderCredentialsStatus, SpotifyError> {
        let expected_state = {
            let pending = self.pending_auth.lock().await;
            pending
                .active
                .as_ref()
                .map(|active| active.state.clone())
                .ok_or(SpotifyError::NoPendingAuthorization)?
        };

        let outcome = self.parse_manual_redirect_url(&expected_state, redirect_url)?;

        // Atomically consume the single-use pending session and cancel any loopback listener
        // before exchanging the code.
        let claimed = {
            let mut pending = self.pending_auth.lock().await;
            let matches_active = pending.active.as_ref().is_some_and(|active| {
                constant_time_eq(active.state.as_bytes(), expected_state.as_bytes())
            });
            if !matches_active || pending.is_used(&expected_state) {
                return Err(SpotifyError::NoPendingAuthorization);
            }
            let active = pending.active.take();
            pending.mark_used(expected_state);
            active
        };
        cancel_and_await_listener_close(claimed).await;

        match outcome {
            CallbackOutcome::Denied { error, description } => {
                Err(SpotifyError::AuthorizationDenied { error, description })
            }
            CallbackOutcome::Code(code) => self.exchange_and_persist_code(&code).await,
        }
    }

    /// Cancel any in-flight loopback callback listener and clear the pending CSRF state.
    pub async fn cancel_pending_authorization(&self) -> Result<(), SpotifyError> {
        let _begin_guard = self.begin_auth_lock.lock().await;
        self.cancel_active_pending_unlocked().await;
        Ok(())
    }

    /// Cancel any pending authorization, clear the in-memory access-token cache, and remove
    /// `spotify_refresh_token` via [`EngineSettings::disconnect_spotify`].
    pub async fn disconnect(&self) -> Result<ProviderCredentialsStatus, SpotifyError> {
        self.cancel_pending_authorization().await?;
        let mut cache = self.access_token_cache.lock().await;
        *cache = None;
        *self
            .unsaved_refresh_token
            .lock()
            .map_err(|_| SpotifyError::LockPoisoned)? = None;
        let status = self.settings.disconnect_spotify()?;
        Ok(status)
    }

    /// Return a valid short-lived access token, refreshing behind the internal `tokio::sync::Mutex`
    /// when absent or near expiry and atomically persisting any rotated `refresh_token`.
    pub async fn access_token(&self) -> Result<SpotifyAccessToken, SpotifyError> {
        if let Ok(mut cache) = self.access_token_cache.try_lock() {
            if let Some(cached) = cache.as_ref() {
                let creds = match self.settings.spotify_credentials()? {
                    Some(creds) => creds,
                    None => {
                        *cache = None;
                        return Err(SpotifyError::MissingAppCredentials);
                    }
                };
                let refresh_token = match creds.refresh_token() {
                    Some(rt) => rt,
                    None => {
                        *cache = None;
                        return Err(SpotifyError::NotConnected);
                    }
                };
                let digest =
                    credential_digest(creds.client_id(), creds.client_secret(), refresh_token);
                if cached.credential_digest == digest && cached.is_fresh(self.config.refresh_margin)
                {
                    return Ok(SpotifyAccessToken::new(cached.access_token.clone(), false));
                }
            }
        }
        self.refresh_single_flight(RefreshMode::IfNeeded).await
    }

    /// Force one serialized access-token refresh (used after HTTP 401 from Spotify Web API),
    /// atomically persisting any rotated `refresh_token` via [`EngineSettings`].
    pub async fn force_refresh_access_token(&self) -> Result<SpotifyAccessToken, SpotifyError> {
        self.refresh_single_flight(RefreshMode::Force).await
    }

    /// Force one serialized access-token refresh unless a sibling task already refreshed the
    /// rejected bearer token to a newer valid access token.
    pub(crate) async fn force_refresh_if_token_matches(
        &self,
        rejected_token: &str,
    ) -> Result<SpotifyAccessToken, SpotifyError> {
        self.refresh_single_flight(RefreshMode::ForceIfTokenMatches(rejected_token))
            .await
    }

    fn parse_manual_redirect_url(
        &self,
        expected_state: &str,
        redirect_url: &str,
    ) -> Result<CallbackOutcome, SpotifyError> {
        let expected_uri = validate_redirect_uri(&self.config.redirect_uri)?;
        let parsed = Url::parse(redirect_url.trim()).map_err(|_| {
            SpotifyError::InvalidRedirectUrl("redirect URL could not be parsed".to_string())
        })?;
        if parsed.scheme() != expected_uri.scheme()
            || parsed.host() != expected_uri.host()
            || parsed.port_or_known_default() != expected_uri.port_or_known_default()
            || parsed.path() != expected_uri.path()
        {
            return Err(SpotifyError::InvalidRedirectUrl(
                "redirect URL does not match the configured Spotify callback URI".to_string(),
            ));
        }
        parse_callback_query(&parsed, expected_state)
    }

    async fn cancel_active_pending_unlocked(&self) {
        let prior = {
            let mut pending = self.pending_auth.lock().await;
            pending.active.take()
        };
        cancel_and_await_listener_close(prior).await;
    }

    async fn clear_matching_pending(&self, expected_state: &str) {
        let mut pending = self.pending_auth.lock().await;
        if pending.active.as_ref().is_some_and(|active| {
            constant_time_eq(active.state.as_bytes(), expected_state.as_bytes())
        }) {
            pending.active = None;
        }
    }

    async fn claim_pending_state(&self, expected_state: &str) -> bool {
        let mut pending = self.pending_auth.lock().await;
        if pending.is_used(expected_state) {
            return false;
        }
        let matches = pending.active.as_ref().is_some_and(|active| {
            constant_time_eq(active.state.as_bytes(), expected_state.as_bytes())
        });
        if !matches {
            return false;
        }
        pending.active = None;
        pending.mark_used(expected_state.to_string());
        true
    }

    async fn exchange_and_persist_code(
        &self,
        code: &str,
    ) -> Result<ProviderCredentialsStatus, SpotifyError> {
        let creds = self
            .settings
            .spotify_credentials()?
            .ok_or(SpotifyError::MissingAppCredentials)?;
        let token_resp = self
            .token_endpoint
            .exchange_code(
                creds.client_id(),
                creds.client_secret(),
                code,
                &self.config.redirect_uri,
            )
            .await?;

        let refresh_token = token_resp
            .refresh_token
            .and_then(|rt| SecretValue::new(rt.expose().trim()))
            .ok_or_else(|| SpotifyError::InvalidResponse {
                detail: "Spotify authorization_code response omitted refresh_token".to_string(),
            })?;

        let mut cache = self.access_token_cache.lock().await;
        let status = self
            .settings
            .set_spotify_refresh_token(refresh_token.expose())?;
        let digest = credential_digest(creds.client_id(), creds.client_secret(), &refresh_token);
        *cache = Some(CachedAccessToken {
            access_token: token_resp.access_token,
            expires_at: compute_expires_at(token_resp.expires_in_secs),
            credential_digest: digest,
        });
        Ok(status)
    }

    async fn refresh_single_flight(
        &self,
        mode: RefreshMode<'_>,
    ) -> Result<SpotifyAccessToken, SpotifyError> {
        loop {
            let leader_or_waiter = {
                let mut guard = self
                    .in_flight_refresh
                    .lock()
                    .map_err(|_| SpotifyError::LockPoisoned)?;
                if let Some(existing) = guard.as_ref() {
                    existing.followers.fetch_add(1, Ordering::SeqCst);
                    Err(existing.rx.clone())
                } else {
                    let flight_id = self.next_flight_id.fetch_add(1, Ordering::SeqCst);
                    let (tx, rx) = watch::channel(None);
                    let followers = Arc::new(AtomicUsize::new(0));
                    *guard = Some(InFlightRefreshSlot {
                        flight_id,
                        rx,
                        followers,
                    });
                    Ok(InFlightLeaderGuard {
                        slot: &self.in_flight_refresh,
                        flight_id,
                        tx: Some(tx),
                    })
                }
            };

            match leader_or_waiter {
                Ok(leader_guard) => {
                    let result = self.execute_refresh_as_leader(mode).await;
                    leader_guard.finish(result.clone());
                    return result;
                }
                Err(mut rx) => match rx.wait_for(|opt| opt.is_some()).await {
                    Ok(val) => {
                        if let Some(res) = val.clone() {
                            return res;
                        }
                    }
                    Err(_) => {
                        // Leader was dropped before finishing; retry to elect a new leader.
                        continue;
                    }
                },
            }
        }
    }

    async fn execute_refresh_as_leader(
        &self,
        mode: RefreshMode<'_>,
    ) -> Result<SpotifyAccessToken, SpotifyError> {
        let mut cache = self.access_token_cache.lock().await;
        let creds = match self.settings.spotify_credentials()? {
            Some(creds) => creds,
            None => {
                *cache = None;
                return Err(SpotifyError::MissingAppCredentials);
            }
        };
        let stored_refresh_token = match creds.refresh_token() {
            Some(rt) => rt.clone(),
            None => {
                *cache = None;
                return Err(SpotifyError::NotConnected);
            }
        };
        let stored_digest = credential_digest(
            creds.client_id(),
            creds.client_secret(),
            &stored_refresh_token,
        );
        let old_refresh_token =
            self.retry_unsaved_refresh_token(stored_refresh_token.clone(), stored_digest)?;
        let current_digest =
            credential_digest(creds.client_id(), creds.client_secret(), &old_refresh_token);

        if let Some(cached) = cache.as_ref() {
            if cached.credential_digest == current_digest
                && cached.is_fresh(self.config.refresh_margin)
            {
                match mode {
                    RefreshMode::IfNeeded => {
                        return Ok(SpotifyAccessToken::new(cached.access_token.clone(), false));
                    }
                    RefreshMode::ForceIfTokenMatches(rejected)
                        if !constant_time_eq(
                            cached.access_token.expose().as_bytes(),
                            rejected.as_bytes(),
                        ) =>
                    {
                        return Ok(SpotifyAccessToken::new(cached.access_token.clone(), false));
                    }
                    RefreshMode::Force | RefreshMode::ForceIfTokenMatches(_) => {}
                }
            }
        }

        let token_resp = match self
            .token_endpoint
            .refresh_access_token(creds.client_id(), creds.client_secret(), &old_refresh_token)
            .await
        {
            Ok(resp) => resp,
            Err(err) => {
                if matches!(err, SpotifyError::ReauthorizationRequired { .. }) {
                    *cache = None;
                    self.discard_rejected_refresh_token(&stored_refresh_token)?;
                }
                return Err(err);
            }
        };

        // Persist any rotated refresh token atomically via SecretStore::update before returning
        // the new access token. When the save fails, keep the rotated token in memory so it is
        // never dropped while the process lives, and report the failure.
        let normalized_new_rt = token_resp
            .refresh_token
            .and_then(|rt| SecretValue::new(rt.expose().trim()));
        let mut save_error = None;
        let (rotated, effective_refresh_token) = match normalized_new_rt {
            Some(new_rt)
                if !constant_time_eq(
                    new_rt.expose().as_bytes(),
                    old_refresh_token.expose().as_bytes(),
                ) =>
            {
                let mut unsaved = self
                    .unsaved_refresh_token
                    .lock()
                    .map_err(|_| SpotifyError::LockPoisoned)?;
                match self.settings.set_spotify_refresh_token(new_rt.expose()) {
                    Ok(_) => {
                        *unsaved = None;
                        tracing::info!(
                            "spotify refresh token rotated and persisted to secret store"
                        );
                    }
                    Err(err) => {
                        let detail = err.to_string();
                        tracing::error!(
                            error = %detail,
                            "spotify rotated refresh token could not be saved; keeping it in memory and retrying the save on the next token request"
                        );
                        *unsaved = Some(UnsavedRefreshToken {
                            token: new_rt.clone(),
                            replaces: stored_digest,
                        });
                        save_error = Some(SpotifyError::RotatedRefreshTokenNotSaved { detail });
                    }
                }
                (true, new_rt)
            }
            _ => (false, old_refresh_token),
        };

        let new_digest = credential_digest(
            creds.client_id(),
            creds.client_secret(),
            &effective_refresh_token,
        );
        *cache = Some(CachedAccessToken {
            access_token: token_resp.access_token.clone(),
            expires_at: compute_expires_at(token_resp.expires_in_secs),
            credential_digest: new_digest,
        });

        if let Some(err) = save_error {
            return Err(err);
        }
        Ok(SpotifyAccessToken::new(token_resp.access_token, rotated))
    }

    /// Discard the refresh token Spotify answered with `invalid_grant`, as Spotify's "Refreshing
    /// tokens" page asks: drop any unsaved rotated token and clear `stored` from the secret store
    /// unless a new sign-in replaced it meanwhile. Only `invalid_grant` reaches here, so a network
    /// error, a timeout or a 5xx never clears the token. A failed clear is logged, and the caller
    /// still returns `ReauthorizationRequired`.
    fn discard_rejected_refresh_token(&self, stored: &SecretValue) -> Result<(), SpotifyError> {
        *self
            .unsaved_refresh_token
            .lock()
            .map_err(|_| SpotifyError::LockPoisoned)? = None;
        match self.settings.clear_spotify_refresh_token_if_stored(stored) {
            Ok(_) => tracing::warn!(
                "spotify rejected the refresh token with invalid_grant; cleared it, reconnect Spotify in Settings"
            ),
            Err(err) => tracing::error!(
                error = %err,
                "spotify rejected the refresh token with invalid_grant and it could not be cleared"
            ),
        }
        Ok(())
    }

    /// Return the refresh token to send: the unsaved rotated token when one is held for the stored
    /// token it replaced, otherwise the stored token. Retries saving an unsaved token first, and
    /// drops one that a disconnect or a new sign-in made stale. A failed retry is logged and the
    /// unsaved token stays in memory.
    fn retry_unsaved_refresh_token(
        &self,
        stored_refresh_token: SecretValue,
        stored_digest: [u8; 32],
    ) -> Result<SecretValue, SpotifyError> {
        let mut unsaved = self
            .unsaved_refresh_token
            .lock()
            .map_err(|_| SpotifyError::LockPoisoned)?;
        let Some(pending) = unsaved.as_ref() else {
            return Ok(stored_refresh_token);
        };
        if pending.replaces != stored_digest {
            *unsaved = None;
            return Ok(stored_refresh_token);
        }
        let token = pending.token.clone();
        match self.settings.set_spotify_refresh_token(token.expose()) {
            Ok(_) => {
                *unsaved = None;
                tracing::info!("spotify rotated refresh token saved to secret store on retry");
            }
            Err(err) => {
                tracing::error!(
                    error = %err,
                    "spotify rotated refresh token still could not be saved; keeping it in memory"
                );
            }
        }
        Ok(token)
    }

    #[cfg(test)]
    fn in_flight_follower_count(&self) -> usize {
        self.in_flight_refresh
            .lock()
            .ok()
            .and_then(|guard| {
                guard
                    .as_ref()
                    .map(|slot| slot.followers.load(Ordering::SeqCst))
            })
            .unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, VecDeque};
    use std::io;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use soulsync_test_support::{capture_tracing_async, fixed_loopback_test_port};

    use soulsync_core::app_db::AppDb;
    use soulsync_core::core_migrations;
    use soulsync_core::secrets::{
        InMemorySecretStore, SecretStore, SecretStoreError, SecretValue, Secrets,
    };
    use soulsync_core::settings::SettingsStore;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio::sync::Notify;
    use url::Url;

    use crate::spotify::{
        FakeSpotifyTokenEndpoint, SpotifyFuture, SpotifyTokenResponse, SPOTIFY_OAUTH_SCOPES,
        SPOTIFY_REDIRECT_URI,
    };

    use super::*;

    const TEST_CLIENT_ID: &str = "test-spotify-client-id-001";
    const TEST_CLIENT_SECRET: &str = "SUPER-SECRET-CLIENT-SECRET-999";
    const TEST_AUTH_CODE: &str = "SUPER-SECRET-AUTH-CODE-888";
    const TEST_ACCESS_1: &str = "SUPER-SECRET-ACCESS-TOKEN-111";
    const TEST_ACCESS_2: &str = "SUPER-SECRET-ACCESS-TOKEN-222";
    const TEST_REFRESH_1: &str = "SUPER-SECRET-REFRESH-TOKEN-111";
    const TEST_REFRESH_2: &str = "SUPER-SECRET-REFRESH-TOKEN-222";

    fn seeded_secrets() -> Secrets {
        Secrets {
            slsk_username: SecretValue::new("slsk-user"),
            slsk_password: SecretValue::new("slsk-pass"),
            slskd_api_key: SecretValue::new("0123456789abcdef0123456789abcdef"),
            anthropic_api_key: SecretValue::new("anth-key"),
            discogs_token: SecretValue::new("discogs-tok"),
            spotify_client_id: SecretValue::new(TEST_CLIENT_ID),
            spotify_client_secret: SecretValue::new(TEST_CLIENT_SECRET),
            spotify_refresh_token: None,
        }
    }

    fn make_settings(secrets: Arc<dyn SecretStore>) -> EngineSettings {
        let db =
            Arc::new(AppDb::open_in_memory(&[core_migrations()]).expect("open in-memory app db"));
        EngineSettings::new(SettingsStore::new(db), secrets)
    }

    fn test_auth_config(bind_addr: &str) -> SpotifyAuthConfig {
        SpotifyAuthConfig {
            loopback_bind_addr: bind_addr.to_string(),
            ..SpotifyAuthConfig::default()
        }
    }

    fn extract_query_param(raw_url: &str, key: &str) -> Option<String> {
        let parsed = Url::parse(raw_url).expect("valid URL");
        parsed
            .query_pairs()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.into_owned())
    }

    async fn send_raw_http_request(addr: SocketAddr, request: &str) -> String {
        let mut stream = TcpStream::connect(addr).await.expect("connect to loopback");
        stream
            .write_all(request.as_bytes())
            .await
            .expect("write request");
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await.expect("read response");
        String::from_utf8_lossy(&buf).into_owned()
    }

    fn assert_no_secrets_leaked(text: &str) {
        for secret in [
            TEST_CLIENT_SECRET,
            TEST_AUTH_CODE,
            TEST_ACCESS_1,
            TEST_ACCESS_2,
            TEST_REFRESH_1,
            TEST_REFRESH_2,
        ] {
            assert!(
                !text.contains(secret),
                "leaked secret {secret:?} in {text:?}"
            );
        }
    }

    #[test]
    fn generate_csrf_state_is_64_lowercase_hex_and_random() {
        let a = SpotifyAuth::generate_csrf_state().expect("generate state a");
        let b = SpotifyAuth::generate_csrf_state().expect("generate state b");
        assert_eq!(a.len(), 64);
        assert_eq!(b.len(), 64);
        assert!(a.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f')));
        assert_ne!(a, b);
    }

    #[test]
    fn build_authorize_url_sets_required_params_and_rejects_localhost_redirect() {
        let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets()));
        let endpoint = Arc::new(FakeSpotifyTokenEndpoint::new());
        let auth = SpotifyAuth::new(make_settings(store.clone()), endpoint.clone());

        let state = SpotifyAuth::generate_csrf_state().expect("state");
        let client_id = SecretValue::new(TEST_CLIENT_ID).expect("non-blank");
        let url_str = auth
            .build_authorize_url(&client_id, &state)
            .expect("build authorize URL");
        let parsed = Url::parse(&url_str).expect("parse authorize URL");
        assert_eq!(parsed.scheme(), "https");
        assert_eq!(parsed.host_str(), Some("accounts.spotify.com"));
        assert_eq!(parsed.path(), "/authorize");
        let params: HashMap<String, String> = parsed.query_pairs().into_owned().collect();
        assert_eq!(
            params.get("client_id").map(String::as_str),
            Some(TEST_CLIENT_ID)
        );
        assert_eq!(
            params.get("response_type").map(String::as_str),
            Some("code")
        );
        assert_eq!(
            params.get("redirect_uri").map(String::as_str),
            Some(SPOTIFY_REDIRECT_URI)
        );
        assert_eq!(
            params.get("scope").map(String::as_str),
            Some(SPOTIFY_OAUTH_SCOPES)
        );
        assert_eq!(
            params.get("state").map(String::as_str),
            Some(state.as_str())
        );
        assert!(!params.contains_key("code_challenge"));
        assert!(!params.contains_key("client_secret"));
        assert_no_secrets_leaked(&url_str);

        // `localhost` is disallowed by Spotify's redirect URI rules.
        let bad_auth = SpotifyAuth::with_config(
            make_settings(store),
            endpoint,
            SpotifyAuthConfig {
                redirect_uri: "http://localhost:8888/callback".to_string(),
                ..SpotifyAuthConfig::default()
            },
        );
        assert!(matches!(
            bad_auth.build_authorize_url(&client_id, &state),
            Err(SpotifyError::InvalidRedirectUrl(_))
        ));
    }

    #[tokio::test]
    async fn begin_authorization_rejects_non_loopback_bind_and_missing_credentials() {
        let empty_store = Arc::new(InMemorySecretStore::new());
        let endpoint = Arc::new(FakeSpotifyTokenEndpoint::new());
        let auth_missing = SpotifyAuth::with_config(
            make_settings(empty_store),
            endpoint.clone(),
            test_auth_config("127.0.0.1:0"),
        );
        assert!(matches!(
            auth_missing.begin_authorization().await,
            Err(SpotifyError::MissingAppCredentials)
        ));

        let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets()));
        for bad_bind in ["0.0.0.0:0", "localhost:8888", "192.0.2.1:8888"] {
            let auth_bad_bind = SpotifyAuth::with_config(
                make_settings(store.clone()),
                endpoint.clone(),
                test_auth_config(bad_bind),
            );
            assert!(
                matches!(
                    auth_bad_bind.begin_authorization().await,
                    Err(SpotifyError::LoopbackIo(_))
                ),
                "expected LoopbackIo rejection for non-loopback bind {bad_bind:?}"
            );
        }
    }

    #[tokio::test]
    async fn loopback_callback_ignores_wrong_path_captures_valid_code_and_closes_socket() {
        let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets()));
        let endpoint = Arc::new(FakeSpotifyTokenEndpoint::new());
        endpoint
            .push_exchange_response(Ok(SpotifyTokenResponse {
                access_token: SecretValue::new(TEST_ACCESS_1).expect("non-blank"),
                token_type: "Bearer".to_string(),
                scope: Some(SPOTIFY_OAUTH_SCOPES.to_string()),
                expires_in_secs: 3600,
                refresh_token: Some(SecretValue::new(TEST_REFRESH_1).expect("non-blank")),
            }))
            .expect("queue exchange");

        let auth = Arc::new(SpotifyAuth::with_config(
            make_settings(store.clone()),
            endpoint.clone(),
            test_auth_config("127.0.0.1:0"),
        ));
        let (started, listener) = auth.begin_authorization().await.expect("begin auth");
        assert!(started.loopback_listening);
        assert_eq!(started.loopback_warning, None);
        let listener = listener.expect("loopback listener");
        let addr = listener.local_addr().expect("local addr");
        assert!(addr.ip().is_loopback());
        let state = extract_query_param(&started.authorize_url, "state").expect("state param");

        let auth_task = {
            let auth = Arc::clone(&auth);
            tokio::spawn(async move {
                auth.wait_for_loopback_callback(listener, Duration::from_secs(5))
                    .await
            })
        };

        // Wrong path gets 404 and listener stays alive for /callback.
        let wrong_path_resp =
            send_raw_http_request(addr, "GET /favicon.ico HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
                .await;
        assert!(wrong_path_resp.starts_with("HTTP/1.1 404"));
        assert_no_secrets_leaked(&wrong_path_resp);

        // Valid callback completes exchange and responds with plain 200 HTML.
        let valid_resp = send_raw_http_request(
            addr,
            &format!(
                "GET /callback?code={TEST_AUTH_CODE}&state={state} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"
            ),
        )
        .await;
        assert!(valid_resp.starts_with("HTTP/1.1 200"));
        assert!(valid_resp.contains("text/html"));
        assert!(!valid_resp.contains(&state));
        assert_no_secrets_leaked(&valid_resp);

        let status = auth_task.await.expect("join").expect("callback succeeds");
        assert!(status.spotify_connected);
        assert_eq!(endpoint.exchange_call_count().expect("count"), 1);

        // Refresh token persisted while all 7 sibling secrets stay intact.
        let saved = store.load().expect("load secrets");
        assert_eq!(
            saved
                .spotify_refresh_token
                .as_ref()
                .map(SecretValue::expose),
            Some(TEST_REFRESH_1)
        );
        assert_eq!(
            saved.slsk_username.as_ref().map(SecretValue::expose),
            Some("slsk-user")
        );
        assert_eq!(
            saved.anthropic_api_key.as_ref().map(SecretValue::expose),
            Some("anth-key")
        );
        assert_eq!(
            saved.discogs_token.as_ref().map(SecretValue::expose),
            Some("discogs-tok")
        );

        // Listener is closed after one valid callback.
        assert!(
            TcpStream::connect(addr).await.is_err(),
            "loopback socket must be closed after valid callback"
        );

        // State is single-use: replaying via manual URL makes zero extra token calls.
        let replay_url = format!("{SPOTIFY_REDIRECT_URI}?code={TEST_AUTH_CODE}&state={state}");
        assert!(matches!(
            auth.complete_pending_redirect_url(&replay_url).await,
            Err(SpotifyError::NoPendingAuthorization)
        ));
        assert_eq!(endpoint.exchange_call_count().expect("count"), 1);
    }

    #[tokio::test]
    async fn loopback_callback_ends_on_denied_or_missing_code_for_this_state() {
        for (query, expected_kind) in [
            ("error=access_denied&state={STATE}".to_string(), "denied"),
            ("state={STATE}".to_string(), "missing_code"),
        ] {
            let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets()));
            let endpoint = Arc::new(FakeSpotifyTokenEndpoint::new());
            let auth = Arc::new(SpotifyAuth::with_config(
                make_settings(store),
                endpoint.clone(),
                test_auth_config("127.0.0.1:0"),
            ));
            let (started, listener) = auth.begin_authorization().await.expect("begin auth");
            let listener = listener.expect("listener");
            let addr = listener.local_addr().expect("addr");
            let state = extract_query_param(&started.authorize_url, "state").expect("state");
            let resolved_query = query.replace("{STATE}", &state);

            let task = {
                let auth = Arc::clone(&auth);
                tokio::spawn(async move {
                    auth.wait_for_loopback_callback(listener, Duration::from_secs(5))
                        .await
                })
            };

            let resp = send_raw_http_request(
                addr,
                &format!("GET /callback?{resolved_query} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"),
            )
            .await;
            assert!(resp.starts_with("HTTP/1.1 400"), "resp: {resp}");
            assert_no_secrets_leaked(&resp);

            let err = task.await.expect("join").expect_err("callback must fail");
            assert_no_secrets_leaked(&format!("{err} {err:?}"));
            match expected_kind {
                "denied" => assert!(
                    matches!(err, SpotifyError::AuthorizationDenied { ref error, .. } if error == "access_denied"),
                    "{err:?}"
                ),
                "missing_code" => {
                    assert!(
                        matches!(err, SpotifyError::InvalidRedirectUrl(_)),
                        "{err:?}"
                    )
                }
                _ => unreachable!(),
            }
            assert_eq!(endpoint.exchange_call_count().expect("count"), 0);
            assert!(TcpStream::connect(addr).await.is_err());
        }
    }

    #[tokio::test]
    async fn loopback_callback_closes_on_timeout_cancel_and_second_authorization() {
        // Timeout closes listener.
        let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets()));
        let endpoint = Arc::new(FakeSpotifyTokenEndpoint::new());
        let auth = Arc::new(SpotifyAuth::with_config(
            make_settings(store.clone()),
            endpoint.clone(),
            test_auth_config("127.0.0.1:0"),
        ));
        let (_started, listener) = auth.begin_authorization().await.expect("begin");
        let listener = listener.expect("listener");
        let addr = listener.local_addr().expect("addr");
        let err = auth
            .wait_for_loopback_callback(listener, Duration::from_millis(40))
            .await
            .expect_err("must timeout");
        assert!(matches!(err, SpotifyError::CallbackTimeout));
        assert!(TcpStream::connect(addr).await.is_err());

        // Second authorization on the SAME fixed port cancels the first listener and rebinds cleanly.
        let fixed_port = fixed_loopback_test_port();

        let fixed_auth = Arc::new(SpotifyAuth::with_config(
            make_settings(store),
            endpoint.clone(),
            test_auth_config(&format!("127.0.0.1:{fixed_port}")),
        ));
        let (first_started, first_listener) =
            fixed_auth.begin_authorization().await.expect("first begin");
        let first_state = extract_query_param(&first_started.authorize_url, "state").expect("s1");
        let first_listener = first_listener.expect("first listener");
        let first_task = {
            let fixed_auth = Arc::clone(&fixed_auth);
            tokio::spawn(async move {
                fixed_auth
                    .wait_for_loopback_callback(first_listener, Duration::from_secs(5))
                    .await
            })
        };

        let (second_started, second_listener) = fixed_auth
            .begin_authorization()
            .await
            .expect("second begin");
        assert!(second_started.loopback_listening);
        let second_state = extract_query_param(&second_started.authorize_url, "state").expect("s2");
        assert_ne!(first_state, second_state);
        let first_err = first_task
            .await
            .expect("join first")
            .expect_err("first cancelled");
        assert!(matches!(first_err, SpotifyError::CallbackCancelled));

        // First state is rejected after second authorization replaced it.
        assert!(matches!(
            fixed_auth
                .complete_pending_redirect_url(&format!(
                    "{SPOTIFY_REDIRECT_URI}?code={TEST_AUTH_CODE}&state={first_state}"
                ))
                .await,
            Err(SpotifyError::CsrfStateMismatch)
        ));

        // Explicit cancel closes the second listener cleanly.
        let second_listener = second_listener.expect("second listener");
        let second_addr = second_listener.local_addr().expect("second addr");
        let second_task = {
            let fixed_auth = Arc::clone(&fixed_auth);
            tokio::spawn(async move {
                fixed_auth
                    .wait_for_loopback_callback(second_listener, Duration::from_secs(5))
                    .await
            })
        };
        fixed_auth
            .cancel_pending_authorization()
            .await
            .expect("cancel");
        let second_err = second_task
            .await
            .expect("join second")
            .expect_err("second cancelled");
        assert!(matches!(second_err, SpotifyError::CallbackCancelled));
        assert!(TcpStream::connect(second_addr).await.is_err());
        assert_eq!(endpoint.exchange_call_count().expect("count"), 0);
    }

    #[tokio::test]
    async fn port_in_use_falls_back_to_manual_redirect_completion() {
        let busy = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("occupy port");
        let busy_addr = busy.local_addr().expect("busy addr");

        let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets()));
        let endpoint = Arc::new(FakeSpotifyTokenEndpoint::new());
        endpoint
            .push_exchange_response(Ok(SpotifyTokenResponse {
                access_token: SecretValue::new(TEST_ACCESS_1).expect("non-blank"),
                token_type: "Bearer".to_string(),
                scope: Some(SPOTIFY_OAUTH_SCOPES.to_string()),
                expires_in_secs: 3600,
                refresh_token: Some(SecretValue::new(TEST_REFRESH_1).expect("non-blank")),
            }))
            .expect("queue exchange");

        let auth = SpotifyAuth::with_config(
            make_settings(store.clone()),
            endpoint.clone(),
            test_auth_config(&busy_addr.to_string()),
        );
        let (started, listener) = auth.begin_authorization().await.expect("begin auth");
        assert!(!started.loopback_listening);
        assert!(started.loopback_warning.is_some());
        assert!(listener.is_none());

        let state = extract_query_param(&started.authorize_url, "state").expect("state");
        let redirect = format!("{SPOTIFY_REDIRECT_URI}?code={TEST_AUTH_CODE}&state={state}");
        let status = auth
            .complete_pending_redirect_url(&redirect)
            .await
            .expect("manual completion succeeds");
        assert!(status.spotify_connected);
        assert_eq!(
            store
                .load()
                .expect("load")
                .spotify_refresh_token
                .as_ref()
                .map(SecretValue::expose),
            Some(TEST_REFRESH_1)
        );
        drop(busy);
    }

    #[tokio::test]
    async fn refresh_rotation_persists_new_token_keeps_old_when_omitted_and_handles_invalid_grant()
    {
        let mut initial = seeded_secrets();
        initial.spotify_refresh_token = SecretValue::new(TEST_REFRESH_1);
        let store = Arc::new(InMemorySecretStore::with_secrets(initial));
        let endpoint = Arc::new(FakeSpotifyTokenEndpoint::new());
        let auth = SpotifyAuth::new(make_settings(store.clone()), endpoint.clone());

        // 1. Refresh without rotated refresh_token keeps old token.
        endpoint
            .push_refresh_response(Ok(SpotifyTokenResponse {
                access_token: SecretValue::new(TEST_ACCESS_1).expect("non-blank"),
                token_type: "Bearer".to_string(),
                scope: Some(SPOTIFY_OAUTH_SCOPES.to_string()),
                expires_in_secs: 3600,
                refresh_token: None,
            }))
            .expect("queue refresh 1");
        let tok1 = auth.access_token().await.expect("first refresh");
        assert_eq!(tok1.expose(), TEST_ACCESS_1);
        assert!(!tok1.refresh_token_rotated());
        assert_eq!(
            store
                .load()
                .expect("load")
                .spotify_refresh_token
                .as_ref()
                .map(SecretValue::expose),
            Some(TEST_REFRESH_1)
        );

        // Cached token is reused without another refresh call.
        let cached = auth.access_token().await.expect("cached token");
        assert_eq!(cached.expose(), TEST_ACCESS_1);
        assert_eq!(endpoint.refresh_call_count().expect("count"), 1);

        // 2. Forced refresh WITH rotated refresh_token persists atomically and preserves siblings.
        endpoint
            .push_refresh_response(Ok(SpotifyTokenResponse {
                access_token: SecretValue::new(TEST_ACCESS_2).expect("non-blank"),
                token_type: "Bearer".to_string(),
                scope: Some(SPOTIFY_OAUTH_SCOPES.to_string()),
                expires_in_secs: 3600,
                refresh_token: Some(SecretValue::new(TEST_REFRESH_2).expect("non-blank")),
            }))
            .expect("queue refresh 2");
        let tok2 = auth
            .force_refresh_access_token()
            .await
            .expect("rotated refresh");
        assert_eq!(tok2.expose(), TEST_ACCESS_2);
        assert!(tok2.refresh_token_rotated());
        let after_rotate = store.load().expect("load after rotate");
        assert_eq!(
            after_rotate
                .spotify_refresh_token
                .as_ref()
                .map(SecretValue::expose),
            Some(TEST_REFRESH_2)
        );
        assert_eq!(
            after_rotate.slsk_password.as_ref().map(SecretValue::expose),
            Some("slsk-pass")
        );

        // 3. invalid_grant is NOT retried and clears the stored refresh token, so Settings shows
        // that Spotify must be connected again.
        endpoint
            .push_refresh_response(Err(SpotifyError::ReauthorizationRequired {
                detail: "Refresh token revoked".to_string(),
            }))
            .expect("queue invalid_grant");
        let err = auth
            .force_refresh_access_token()
            .await
            .expect_err("must return ReauthorizationRequired");
        assert!(matches!(err, SpotifyError::ReauthorizationRequired { .. }));
        assert_eq!(endpoint.refresh_call_count().expect("count"), 3);
        assert_eq!(
            store
                .load()
                .expect("load after invalid_grant")
                .spotify_refresh_token
                .as_ref()
                .map(SecretValue::expose),
            None,
            "invalid_grant clears spotify_refresh_token"
        );
    }

    #[tokio::test]
    async fn invalid_grant_clears_the_stored_refresh_token_and_other_refresh_failures_keep_it() {
        let mut initial = seeded_secrets();
        initial.spotify_refresh_token = SecretValue::new(TEST_REFRESH_1);
        let store = Arc::new(InMemorySecretStore::with_secrets(initial));
        let endpoint = Arc::new(FakeSpotifyTokenEndpoint::new());
        let settings = make_settings(store.clone());
        let auth = SpotifyAuth::new(settings.clone(), endpoint.clone());

        // A network failure, a timeout and a 5xx from the token endpoint keep the token.
        let kept_failures = [
            SpotifyError::Transport("connection refused".to_string()),
            SpotifyError::Transport("operation timed out".to_string()),
            SpotifyError::TokenEndpointError {
                status: 503,
                error: "http_503".to_string(),
                description: None,
            },
            SpotifyError::TokenEndpointError {
                status: 500,
                error: "server_error".to_string(),
                description: None,
            },
            SpotifyError::TokenEndpointError {
                status: 400,
                error: "invalid_client".to_string(),
                description: None,
            },
        ];
        for failure in kept_failures {
            endpoint
                .push_refresh_response(Err(failure.clone()))
                .expect("queue failure");
            let err = auth
                .force_refresh_access_token()
                .await
                .expect_err("refresh fails");
            assert_eq!(err, failure);
            assert_eq!(
                stored_refresh_token(store.as_ref()).as_deref(),
                Some(TEST_REFRESH_1),
                "{failure} must keep the refresh token"
            );
            assert!(
                settings
                    .provider_credentials_status()
                    .expect("status")
                    .spotify_connected
            );
        }

        // invalid_grant clears it, keeps every sibling secret and logs no token.
        endpoint
            .push_refresh_response(Err(SpotifyError::ReauthorizationRequired {
                detail: "Refresh token revoked".to_string(),
            }))
            .expect("queue invalid_grant");
        let (err, events) = capture_tracing_async(async {
            auth.access_token()
                .await
                .expect_err("invalid_grant is reported")
        })
        .await;
        assert!(matches!(err, SpotifyError::ReauthorizationRequired { .. }));
        let after = store.load().expect("load after invalid_grant");
        assert!(after.spotify_refresh_token.is_none());
        assert_eq!(
            after.spotify_client_id.as_ref().map(SecretValue::expose),
            Some(TEST_CLIENT_ID)
        );
        assert_eq!(
            after
                .spotify_client_secret
                .as_ref()
                .map(SecretValue::expose),
            Some(TEST_CLIENT_SECRET)
        );
        assert_eq!(
            after.slsk_password.as_ref().map(SecretValue::expose),
            Some("slsk-pass")
        );
        let status = settings.provider_credentials_status().expect("status");
        assert!(!status.spotify_connected);
        assert!(status.spotify_app_configured());
        assert!(
            events
                .iter()
                .any(|line| line.starts_with("WARN ") && line.contains("invalid_grant")),
            "expected a warning line: {events:?}"
        );
        for line in &events {
            assert_no_secrets_leaked(line);
        }

        // With the token gone the next request makes no refresh call.
        let calls = endpoint.refresh_call_count().expect("count");
        assert!(matches!(
            auth.access_token().await,
            Err(SpotifyError::NotConnected)
        ));
        assert_eq!(endpoint.refresh_call_count().expect("count"), calls);
    }

    #[tokio::test]
    async fn invalid_grant_for_an_unsaved_rotated_token_clears_it_and_the_stored_token() {
        let mut initial = seeded_secrets();
        initial.spotify_refresh_token = SecretValue::new(TEST_REFRESH_1);
        // The first two writes fail, so the rotated token stays in memory only through the second
        // refresh. Later writes succeed.
        let store = Arc::new(FlakyWriteSecretStore::new(initial, 2));
        let endpoint = Arc::new(FakeSpotifyTokenEndpoint::new());
        endpoint
            .push_refresh_response(Ok(SpotifyTokenResponse {
                access_token: SecretValue::new(TEST_ACCESS_1).expect("non-blank"),
                token_type: "Bearer".to_string(),
                scope: None,
                expires_in_secs: 3600,
                refresh_token: SecretValue::new(TEST_REFRESH_2),
            }))
            .expect("queue rotation");
        endpoint
            .push_refresh_response(Err(SpotifyError::ReauthorizationRequired {
                detail: "Refresh token revoked".to_string(),
            }))
            .expect("queue invalid_grant");
        let auth = SpotifyAuth::new(make_settings(store.clone()), endpoint.clone());

        assert!(matches!(
            auth.access_token().await,
            Err(SpotifyError::RotatedRefreshTokenNotSaved { .. })
        ));
        assert!(matches!(
            auth.force_refresh_access_token().await,
            Err(SpotifyError::ReauthorizationRequired { .. })
        ));
        assert_eq!(stored_refresh_token(store.as_ref()), None);
        assert!(matches!(
            auth.access_token().await,
            Err(SpotifyError::NotConnected)
        ));
        assert_eq!(endpoint.refresh_call_count().expect("count"), 2);
    }

    /// Secret store whose writes fail `failures_left` more times, then succeed.
    struct FlakyWriteSecretStore {
        inner: InMemorySecretStore,
        failures_left: AtomicUsize,
    }

    impl FlakyWriteSecretStore {
        fn new(initial: Secrets, failures: usize) -> Self {
            Self {
                inner: InMemorySecretStore::with_secrets(initial),
                failures_left: AtomicUsize::new(failures),
            }
        }

        fn take_failure(&self) -> Result<(), SecretStoreError> {
            let failed = self
                .failures_left
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok();
            if failed {
                return Err(SecretStoreError::Io {
                    path: std::path::PathBuf::from("secrets.json"),
                    source: io::Error::other("simulated disk failure during rotation"),
                });
            }
            Ok(())
        }
    }

    impl SecretStore for FlakyWriteSecretStore {
        fn load(&self) -> Result<Secrets, SecretStoreError> {
            self.inner.load()
        }

        fn save(&self, secrets: &Secrets) -> Result<(), SecretStoreError> {
            self.take_failure()?;
            self.inner.save(secrets)
        }

        fn update(
            &self,
            mutate: &mut dyn FnMut(&mut Secrets),
        ) -> Result<Secrets, SecretStoreError> {
            self.take_failure()?;
            self.inner.update(mutate)
        }
    }

    /// Token endpoint that records the refresh token each refresh request sends and answers
    /// from a queue.
    #[derive(Default)]
    struct RecordingTokenEndpoint {
        sent_refresh_tokens: std::sync::Mutex<Vec<String>>,
        responses: std::sync::Mutex<VecDeque<SpotifyTokenResponse>>,
    }

    impl RecordingTokenEndpoint {
        fn push(&self, access: &str, rotated: Option<&str>) {
            self.responses
                .lock()
                .expect("responses lock")
                .push_back(SpotifyTokenResponse {
                    access_token: SecretValue::new(access).expect("non-blank"),
                    token_type: "Bearer".to_string(),
                    scope: Some(SPOTIFY_OAUTH_SCOPES.to_string()),
                    expires_in_secs: 3600,
                    refresh_token: rotated.map(|rt| SecretValue::new(rt).expect("non-blank")),
                });
        }

        fn sent(&self) -> Vec<String> {
            self.sent_refresh_tokens.lock().expect("sent lock").clone()
        }
    }

    impl SpotifyTokenEndpoint for RecordingTokenEndpoint {
        fn exchange_code<'a>(
            &'a self,
            _client_id: &'a SecretValue,
            _client_secret: &'a SecretValue,
            _code: &'a str,
            _redirect_uri: &'a str,
        ) -> SpotifyFuture<'a, SpotifyTokenResponse> {
            Box::pin(async {
                Err(SpotifyError::InvalidResponse {
                    detail: "unexpected exchange_code".to_string(),
                })
            })
        }

        fn refresh_access_token<'a>(
            &'a self,
            _client_id: &'a SecretValue,
            _client_secret: &'a SecretValue,
            refresh_token: &'a SecretValue,
        ) -> SpotifyFuture<'a, SpotifyTokenResponse> {
            self.sent_refresh_tokens
                .lock()
                .expect("sent lock")
                .push(refresh_token.expose().to_string());
            let next = self.responses.lock().expect("responses lock").pop_front();
            Box::pin(async move {
                next.ok_or_else(|| SpotifyError::InvalidResponse {
                    detail: "no queued refresh response".to_string(),
                })
            })
        }
    }

    fn stored_refresh_token(store: &dyn SecretStore) -> Option<String> {
        store
            .load()
            .expect("load")
            .spotify_refresh_token
            .as_ref()
            .map(|rt| rt.expose().to_string())
    }

    #[tokio::test]
    async fn rotated_refresh_token_save_failing_once_is_kept_in_memory_and_saved_on_retry() {
        let mut initial = seeded_secrets();
        initial.spotify_refresh_token = SecretValue::new(TEST_REFRESH_1);
        let store = Arc::new(FlakyWriteSecretStore::new(initial, 1));
        let endpoint = Arc::new(RecordingTokenEndpoint::default());
        endpoint.push(TEST_ACCESS_1, Some(TEST_REFRESH_2));
        endpoint.push(TEST_ACCESS_2, None);
        let auth = SpotifyAuth::new(make_settings(store.clone()), endpoint.clone());

        let (err, events) = capture_tracing_async(async {
            auth.access_token()
                .await
                .expect_err("failed save is reported")
        })
        .await;
        assert!(matches!(
            err,
            SpotifyError::RotatedRefreshTokenNotSaved { .. }
        ));
        assert_no_secrets_leaked(&format!("{err} {err:?}"));
        assert!(
            events
                .iter()
                .any(|line| line.starts_with("ERROR ") && line.contains("could not be saved")),
            "expected an error log line: {events:?}"
        );
        for line in &events {
            assert_no_secrets_leaked(line);
        }
        assert_eq!(
            stored_refresh_token(store.as_ref()).as_deref(),
            Some(TEST_REFRESH_1)
        );

        // The next token request retries the save, which now succeeds, and reuses the cached
        // access token without another refresh.
        let token = auth.access_token().await.expect("retry succeeds");
        assert_eq!(token.expose(), TEST_ACCESS_1);
        assert_eq!(
            stored_refresh_token(store.as_ref()).as_deref(),
            Some(TEST_REFRESH_2)
        );
        assert_eq!(endpoint.sent(), vec![TEST_REFRESH_1.to_string()]);

        // A later refresh sends the rotated token.
        let forced = auth
            .force_refresh_access_token()
            .await
            .expect("forced refresh");
        assert_eq!(forced.expose(), TEST_ACCESS_2);
        assert_eq!(
            endpoint.sent(),
            vec![TEST_REFRESH_1.to_string(), TEST_REFRESH_2.to_string()]
        );
    }

    #[tokio::test]
    async fn rotated_refresh_token_save_always_failing_keeps_token_in_memory_for_later_refreshes() {
        let mut initial = seeded_secrets();
        initial.spotify_refresh_token = SecretValue::new(TEST_REFRESH_1);
        let store = Arc::new(FlakyWriteSecretStore::new(initial, usize::MAX));
        let endpoint = Arc::new(RecordingTokenEndpoint::default());
        endpoint.push(TEST_ACCESS_1, Some(TEST_REFRESH_2));
        endpoint.push(TEST_ACCESS_2, None);
        let auth = SpotifyAuth::new(make_settings(store.clone()), endpoint.clone());

        let err = auth
            .access_token()
            .await
            .expect_err("failed save is reported");
        assert!(matches!(
            err,
            SpotifyError::RotatedRefreshTokenNotSaved { .. }
        ));
        assert_no_secrets_leaked(&format!("{err} {err:?}"));

        // A failed retry is logged and the cached access token stays usable.
        let (token, events) =
            capture_tracing_async(async { auth.access_token().await.expect("cached token") }).await;
        assert_eq!(token.expose(), TEST_ACCESS_1);
        assert!(
            events
                .iter()
                .any(|line| line.starts_with("ERROR ") && line.contains("still could not be saved")),
            "expected a retry error log line: {events:?}"
        );
        for line in &events {
            assert_no_secrets_leaked(line);
        }

        // A later refresh sends the in-memory rotated token, never the stale stored one.
        let forced = auth
            .force_refresh_access_token()
            .await
            .expect("forced refresh");
        assert_eq!(forced.expose(), TEST_ACCESS_2);
        assert_eq!(
            endpoint.sent(),
            vec![TEST_REFRESH_1.to_string(), TEST_REFRESH_2.to_string()]
        );
        assert_eq!(
            stored_refresh_token(store.as_ref()).as_deref(),
            Some(TEST_REFRESH_1)
        );
        assert_no_secrets_leaked(&format!("{auth:?}"));
    }

    #[tokio::test]
    async fn unsaved_rotated_refresh_token_is_dropped_after_disconnect() {
        let mut initial = seeded_secrets();
        initial.spotify_refresh_token = SecretValue::new(TEST_REFRESH_1);
        let store = Arc::new(FlakyWriteSecretStore::new(initial, 1));
        let endpoint = Arc::new(RecordingTokenEndpoint::default());
        endpoint.push(TEST_ACCESS_1, Some(TEST_REFRESH_2));
        let auth = SpotifyAuth::new(make_settings(store.clone()), endpoint.clone());

        auth.access_token()
            .await
            .expect_err("failed save is reported");
        auth.disconnect().await.expect("disconnect");

        assert!(matches!(
            auth.access_token().await,
            Err(SpotifyError::NotConnected)
        ));
        assert_eq!(stored_refresh_token(store.as_ref()), None);
        assert_eq!(endpoint.sent(), vec![TEST_REFRESH_1.to_string()]);
    }

    struct GatedTokenEndpoint {
        calls: AtomicUsize,
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    impl SpotifyTokenEndpoint for GatedTokenEndpoint {
        fn exchange_code<'a>(
            &'a self,
            _client_id: &'a SecretValue,
            _client_secret: &'a SecretValue,
            _code: &'a str,
            _redirect_uri: &'a str,
        ) -> SpotifyFuture<'a, SpotifyTokenResponse> {
            Box::pin(async {
                Err(SpotifyError::InvalidResponse {
                    detail: "unexpected exchange_code".to_string(),
                })
            })
        }

        fn refresh_access_token<'a>(
            &'a self,
            _client_id: &'a SecretValue,
            _client_secret: &'a SecretValue,
            _refresh_token: &'a SecretValue,
        ) -> SpotifyFuture<'a, SpotifyTokenResponse> {
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                self.entered.notify_one();
                self.release.notified().await;
                Ok(SpotifyTokenResponse {
                    access_token: SecretValue::new(TEST_ACCESS_2).expect("non-blank"),
                    token_type: "Bearer".to_string(),
                    scope: Some(SPOTIFY_OAUTH_SCOPES.to_string()),
                    expires_in_secs: 3600,
                    refresh_token: Some(SecretValue::new(TEST_REFRESH_2).expect("non-blank")),
                })
            })
        }
    }

    #[tokio::test]
    async fn concurrent_refreshes_coalesce_into_single_flight_request() {
        let mut initial = seeded_secrets();
        initial.spotify_refresh_token = SecretValue::new(TEST_REFRESH_1);
        let store = Arc::new(InMemorySecretStore::with_secrets(initial));
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let endpoint = Arc::new(GatedTokenEndpoint {
            calls: AtomicUsize::new(0),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        });
        let auth = Arc::new(SpotifyAuth::new(
            make_settings(store.clone()),
            endpoint.clone(),
        ));

        // Spawn two concurrent access_token() calls.
        let t1 = {
            let auth = Arc::clone(&auth);
            tokio::spawn(async move { auth.access_token().await })
        };
        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .expect("leader entered endpoint");
        let t2 = {
            let auth = Arc::clone(&auth);
            tokio::spawn(async move { auth.access_token().await })
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            while auth.in_flight_follower_count() < 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("follower joined access_token single flight");
        release.notify_one();

        let (r1, r2) = tokio::join!(t1, t2);
        let tok1 = r1.expect("join t1").expect("t1 ok");
        let tok2 = r2.expect("join t2").expect("t2 ok");
        assert_eq!(tok1.expose(), TEST_ACCESS_2);
        assert_eq!(tok2.expose(), TEST_ACCESS_2);
        assert_eq!(endpoint.calls.load(Ordering::SeqCst), 1);

        // Two concurrent force_refresh_access_token() calls also coalesce into one request.
        let f1 = {
            let auth = Arc::clone(&auth);
            tokio::spawn(async move { auth.force_refresh_access_token().await })
        };
        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .expect("leader entered endpoint for force refresh");
        let f2 = {
            let auth = Arc::clone(&auth);
            tokio::spawn(async move { auth.force_refresh_access_token().await })
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            while auth.in_flight_follower_count() < 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("follower joined force_refresh single flight");
        release.notify_one();

        let (fr1, fr2) = tokio::join!(f1, f2);
        assert_eq!(
            fr1.expect("join f1").expect("f1 ok").expose(),
            TEST_ACCESS_2
        );
        assert_eq!(
            fr2.expect("join f2").expect("f2 ok").expose(),
            TEST_ACCESS_2
        );
        assert_eq!(endpoint.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn disconnect_clears_refresh_token_cache_and_cancels_pending_listener() {
        let mut initial = seeded_secrets();
        initial.spotify_refresh_token = SecretValue::new(TEST_REFRESH_1);
        let store = Arc::new(InMemorySecretStore::with_secrets(initial));
        let endpoint = Arc::new(FakeSpotifyTokenEndpoint::new());
        endpoint
            .push_refresh_response(Ok(SpotifyTokenResponse {
                access_token: SecretValue::new(TEST_ACCESS_1).expect("non-blank"),
                token_type: "Bearer".to_string(),
                scope: Some(SPOTIFY_OAUTH_SCOPES.to_string()),
                expires_in_secs: 3600,
                refresh_token: None,
            }))
            .expect("queue refresh");

        let auth = Arc::new(SpotifyAuth::with_config(
            make_settings(store.clone()),
            endpoint,
            test_auth_config("127.0.0.1:0"),
        ));
        let _ = auth.access_token().await.expect("warm cache");

        let (_started, listener) = auth.begin_authorization().await.expect("begin");
        let listener = listener.expect("listener");
        let task = {
            let auth = Arc::clone(&auth);
            tokio::spawn(async move {
                auth.wait_for_loopback_callback(listener, Duration::from_secs(5))
                    .await
            })
        };

        let status = auth.disconnect().await.expect("disconnect");
        assert!(!status.spotify_connected);
        assert!(status.spotify_client_id_configured);
        assert!(status.spotify_client_secret_configured);
        assert!(matches!(
            task.await.expect("join"),
            Err(SpotifyError::CallbackCancelled)
        ));
        assert!(matches!(
            auth.access_token().await,
            Err(SpotifyError::NotConnected)
        ));
    }

    #[tokio::test]
    async fn manual_completion_without_pending_authorization_makes_no_token_request() {
        let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets()));
        let endpoint = Arc::new(FakeSpotifyTokenEndpoint::new());
        let auth = SpotifyAuth::with_config(
            make_settings(store),
            endpoint.clone(),
            test_auth_config("127.0.0.1:0"),
        );

        let crafted = format!("{SPOTIFY_REDIRECT_URI}?code={TEST_AUTH_CODE}&state=attacker-state");
        assert!(matches!(
            auth.complete_pending_redirect_url(&crafted).await,
            Err(SpotifyError::NoPendingAuthorization)
        ));
        assert_eq!(endpoint.exchange_call_count().expect("count"), 0);
    }

    #[tokio::test]
    async fn manual_completion_with_wrong_state_makes_no_token_request() {
        let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets()));
        let endpoint = Arc::new(FakeSpotifyTokenEndpoint::new());
        let auth = SpotifyAuth::with_config(
            make_settings(store),
            endpoint.clone(),
            test_auth_config("127.0.0.1:0"),
        );
        let (_started, listener) = auth.begin_authorization().await.expect("begin auth");

        let crafted = format!("{SPOTIFY_REDIRECT_URI}?code={TEST_AUTH_CODE}&state=attacker-state");
        assert!(matches!(
            auth.complete_pending_redirect_url(&crafted).await,
            Err(SpotifyError::CsrfStateMismatch)
        ));
        assert_eq!(endpoint.exchange_call_count().expect("count"), 0);
        drop(listener);
    }

    #[tokio::test]
    async fn manual_completion_replaying_a_used_state_makes_no_second_token_request() {
        let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets()));
        let endpoint = Arc::new(FakeSpotifyTokenEndpoint::new());
        endpoint
            .push_exchange_response(Ok(SpotifyTokenResponse {
                access_token: SecretValue::new(TEST_ACCESS_1).expect("non-blank"),
                token_type: "Bearer".to_string(),
                scope: Some(SPOTIFY_OAUTH_SCOPES.to_string()),
                expires_in_secs: 3600,
                refresh_token: Some(SecretValue::new(TEST_REFRESH_1).expect("non-blank")),
            }))
            .expect("queue exchange");
        let auth = SpotifyAuth::with_config(
            make_settings(store),
            endpoint.clone(),
            test_auth_config("127.0.0.1:0"),
        );
        let (started, _listener) = auth.begin_authorization().await.expect("begin auth");
        let state = extract_query_param(&started.authorize_url, "state").expect("state");
        let redirect = format!("{SPOTIFY_REDIRECT_URI}?code={TEST_AUTH_CODE}&state={state}");

        auth.complete_pending_redirect_url(&redirect)
            .await
            .expect("first completion succeeds");
        assert_eq!(endpoint.exchange_call_count().expect("count"), 1);

        assert!(matches!(
            auth.complete_pending_redirect_url(&redirect).await,
            Err(SpotifyError::NoPendingAuthorization)
        ));
        assert_eq!(endpoint.exchange_call_count().expect("count"), 1);
    }

    #[tokio::test]
    async fn loopback_callback_refuses_wrong_or_missing_state_and_keeps_waiting() {
        let mut secrets = seeded_secrets();
        secrets.spotify_refresh_token = None;
        let store = Arc::new(InMemorySecretStore::with_secrets(secrets));
        let endpoint = Arc::new(FakeSpotifyTokenEndpoint::new());
        endpoint
            .push_exchange_response(Ok(SpotifyTokenResponse {
                access_token: SecretValue::new(TEST_ACCESS_1).expect("non-blank"),
                token_type: "Bearer".to_string(),
                scope: Some(SPOTIFY_OAUTH_SCOPES.to_string()),
                expires_in_secs: 3600,
                refresh_token: Some(SecretValue::new(TEST_REFRESH_1).expect("non-blank")),
            }))
            .expect("queue exchange");
        let auth = Arc::new(SpotifyAuth::with_config(
            make_settings(store),
            endpoint.clone(),
            test_auth_config("127.0.0.1:0"),
        ));
        let (started, listener) = auth.begin_authorization().await.expect("begin auth");
        let listener = listener.expect("listener");
        let addr = listener.local_addr().expect("addr");
        let state = extract_query_param(&started.authorize_url, "state").expect("state");

        let task = {
            let auth = Arc::clone(&auth);
            tokio::spawn(async move {
                auth.wait_for_loopback_callback(listener, Duration::from_secs(5))
                    .await
            })
        };

        for query in [
            format!("code={TEST_AUTH_CODE}&state=stale-tab-state"),
            format!("code={TEST_AUTH_CODE}"),
            format!("code={TEST_AUTH_CODE}&state={state}&state={state}"),
        ] {
            let resp = send_raw_http_request(
                addr,
                &format!("GET /callback?{query} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"),
            )
            .await;
            assert!(resp.starts_with("HTTP/1.1 400"), "resp: {resp}");
            assert_no_secrets_leaked(&resp);
            assert!(
                !task.is_finished(),
                "listener must keep waiting after {query}"
            );
        }
        assert_eq!(endpoint.exchange_call_count().expect("count"), 0);

        // The pending sign-in and its paste fallback stay usable: the real callback completes.
        let resp = send_raw_http_request(
            addr,
            &format!(
                "GET /callback?code={TEST_AUTH_CODE}&state={state} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"
            ),
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 200"), "resp: {resp}");
        let status = task.await.expect("join").expect("callback succeeds");
        assert!(status.spotify_connected);
        assert_eq!(endpoint.exchange_call_count().expect("count"), 1);
    }
}
