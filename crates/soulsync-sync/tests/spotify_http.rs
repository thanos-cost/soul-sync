//! Recorded-response loopback HTTP test suite for `SpotifyAuth`, `HttpSpotifyTokenEndpoint`,
//! `HttpSpotifyClient`, and `SpotifySource` against scrubbed Spotify 2026 OAuth and Development
//! Mode payloads derived from the documented Spotify API.
//!
//! Every test binds an in-process HTTP/1.1 mock server on `127.0.0.1:0` only. No test opens a
//! browser, contacts Spotify, or reads real credentials.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use soulsync_core::app_db::AppDb;
use soulsync_core::core_migrations;
use soulsync_core::secrets::{InMemorySecretStore, SecretStore, SecretValue, Secrets};
use soulsync_core::settings::SettingsStore;
use soulsync_sync::settings::EngineSettings;
use soulsync_sync::songs::{SearchMode, SongId, SourceType};
use soulsync_sync::sources::{FetchContext, SourceError, SpotifySource};
use soulsync_sync::spotify::{
    HttpSpotifyClient, HttpSpotifyConfig, HttpSpotifyTokenEndpoint, SpotifyAuth, SpotifyAuthConfig,
    SpotifyClient, SpotifyError, SpotifyPlaylistId, SpotifyTokenEndpoint, SPOTIFY_OAUTH_SCOPES,
    SPOTIFY_REDIRECT_URI,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Notify};
use url::Url;

const TEST_CLIENT_ID: &str = "test-spotify-client-id-001";
const TEST_CLIENT_SECRET: &str = "TEST-SPOTIFY-CLIENT-SECRET-DO-NOT-LEAK";
const TEST_AUTH_CODE: &str = "TEST-SPOTIFY-AUTH-CODE-DO-NOT-LEAK";
const TEST_ACCESS_1: &str = "TEST_SPOTIFY_ACCESS_TOKEN_001";
const TEST_ACCESS_2: &str = "TEST_SPOTIFY_ACCESS_TOKEN_002";
const TEST_ACCESS_3: &str = "TEST_SPOTIFY_ACCESS_TOKEN_003";
const TEST_REFRESH_1: &str = "TEST_SPOTIFY_REFRESH_TOKEN_001";
const TEST_REFRESH_ROTATED: &str = "TEST_SPOTIFY_REFRESH_TOKEN_ROTATED_002";
const TEST_PLAYLIST_ID: &str = "0000000000000000000001";

// ---------------------------------------------------------------------------
// Recorded scrubbed payloads from the documented Spotify API
// ---------------------------------------------------------------------------

const TOKEN_EXCHANGE_JSON: &str = r#"{
  "access_token": "TEST_SPOTIFY_ACCESS_TOKEN_001",
  "token_type": "Bearer",
  "scope": "playlist-read-private playlist-read-collaborative",
  "expires_in": 3600,
  "refresh_token": "TEST_SPOTIFY_REFRESH_TOKEN_001"
}"#;

const TOKEN_REFRESH_NO_ROTATION_JSON: &str = r#"{
  "access_token": "TEST_SPOTIFY_ACCESS_TOKEN_002",
  "token_type": "Bearer",
  "scope": "playlist-read-private playlist-read-collaborative",
  "expires_in": 3600
}"#;

const TOKEN_REFRESH_WITH_ROTATION_JSON: &str = r#"{
  "access_token": "TEST_SPOTIFY_ACCESS_TOKEN_003",
  "token_type": "Bearer",
  "scope": "playlist-read-private playlist-read-collaborative",
  "expires_in": 3600,
  "refresh_token": "TEST_SPOTIFY_REFRESH_TOKEN_ROTATED_002"
}"#;

const TOKEN_INVALID_GRANT_JSON: &str = r#"{
  "error": "invalid_grant",
  "error_description": "Refresh token revoked"
}"#;

const API_401_JSON: &str = r#"{
  "error": {
    "status": 401,
    "message": "The access token expired"
  }
}"#;

const API_403_JSON: &str = r#"{
  "error": {
    "status": 403,
    "message": "Forbidden"
  }
}"#;

const API_404_JSON: &str = r#"{
  "error": {
    "status": 404,
    "message": "Resource not found"
  }
}"#;

const API_429_RATE_LIMIT_JSON: &str = r#"{
  "error": {
    "status": 429,
    "message": "Too many requests"
  }
}"#;

const API_429_QUOTA_EXCEEDED_JSON: &str = r#"{
  "error": {
    "status": 429,
    "message": "Too many requests",
    "reason": "QUOTA_EXCEEDED"
  }
}"#;

fn playlist_page_1_json(next_url: Option<&str>) -> String {
    let next_json = match next_url {
        Some(url) => serde_json::to_string(url).expect("encode next url"),
        None => "null".to_string(),
    };
    format!(
        r#"{{
  "href": "http://127.0.0.1/v1/playlists/{TEST_PLAYLIST_ID}/items?offset=0&limit=50&additional_types=track",
  "limit": 50,
  "next": {next_json},
  "offset": 0,
  "previous": null,
  "total": 7,
  "items": [
    {{
      "added_at": "2026-01-15T12:00:00Z",
      "is_local": false,
      "track": true,
      "item": {{
        "id": "1111111111111111111111",
        "name": "Example Track One",
        "type": "track",
        "uri": "spotify:track:1111111111111111111111",
        "is_local": false,
        "artists": [
          {{ "id": "2222222222222222222221", "name": "Example Artist A", "type": "artist" }},
          {{ "id": "2222222222222222222222", "name": "Example Artist B", "type": "artist" }}
        ]
      }}
    }},
    {{
      "added_at": "2026-01-16T12:00:00Z",
      "is_local": false,
      "track": {{
        "id": "1111111111111111111112",
        "name": "Legacy Shape Track",
        "type": "track",
        "uri": "spotify:track:1111111111111111111112",
        "is_local": false,
        "artists": [
          {{ "id": "2222222222222222222223", "name": "Legacy Artist", "type": "artist" }}
        ]
      }}
    }},
    {{
      "added_at": "2026-01-17T12:00:00Z",
      "is_local": true,
      "item": {{
        "id": null,
        "name": "Local Unmatched File",
        "type": "track",
        "uri": "spotify:local:Example+Artist:Example+Album:Local+Unmatched+File:180",
        "is_local": true,
        "artists": [
          {{ "id": null, "name": "Example Artist", "type": "artist" }}
        ]
      }}
    }},
    {{
      "added_at": "2026-01-18T12:00:00Z",
      "is_local": false,
      "item": null
    }},
    {{
      "added_at": "2026-01-19T12:00:00Z",
      "is_local": false,
      "item": {{
        "id": "3333333333333333333333",
        "name": "Podcast Episode Should Skip",
        "type": "episode",
        "is_local": false,
        "artists": []
      }}
    }},
    {{
      "added_at": "2026-01-20T12:00:00Z",
      "is_local": false,
      "item": {{
        "id": "4444444444444444444444",
        "name": "   ",
        "type": "track",
        "is_local": false,
        "artists": [{{ "name": "Blank Name Artist" }}]
      }}
    }}
  ]
}}"#
    )
}

const PLAYLIST_PAGE_2_JSON: &str = r#"{
  "href": "http://127.0.0.1/v1/playlists/0000000000000000000001/items?offset=50&limit=50&additional_types=track",
  "limit": 50,
  "next": null,
  "offset": 50,
  "previous": "http://127.0.0.1/v1/playlists/0000000000000000000001/items?offset=0&limit=50&additional_types=track",
  "total": 7,
  "items": [
    {
      "added_at": "2026-01-21T12:00:00Z",
      "is_local": false,
      "item": {
        "id": "1111111111111111111113",
        "name": "Page Two Solo Track",
        "type": "track",
        "is_local": false,
        "artists": []
      }
    }
  ]
}"#;

// ---------------------------------------------------------------------------
// Minimal in-process loopback HTTP/1.1 mock server (`127.0.0.1:0` only)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    target: String,
    headers: HashMap<String, String>,
    body: String,
}

#[derive(Debug, Clone)]
struct MockResponse {
    status: u16,
    reason: &'static str,
    headers: Vec<(String, String)>,
    body: String,
}

impl MockResponse {
    fn json(status: u16, reason: &'static str, body: impl Into<String>) -> Self {
        Self {
            status,
            reason,
            headers: vec![("Content-Type".to_string(), "application/json".to_string())],
            body: body.into(),
        }
    }

    fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

type MockHandler = Arc<
    dyn Fn(RecordedRequest) -> Pin<Box<dyn Future<Output = MockResponse> + Send>> + Send + Sync,
>;

struct LoopbackServer {
    addr: SocketAddr,
    recorded: Arc<Mutex<Vec<RecordedRequest>>>,
    shutdown_tx: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl LoopbackServer {
    async fn start_with_handler(handler: MockHandler) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback mock server");
        let addr = listener.local_addr().expect("mock server local_addr");
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let recorded_bg = Arc::clone(&recorded);
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { break; };
                        let handler = Arc::clone(&handler);
                        let recorded = Arc::clone(&recorded_bg);
                        tokio::spawn(async move {
                            handle_mock_connection(stream, handler, recorded).await;
                        });
                    }
                }
            }
        });

        Self {
            addr,
            recorded,
            shutdown_tx,
            task,
        }
    }

    async fn start_scripted(responses: Vec<MockResponse>) -> Self {
        let queue = Arc::new(Mutex::new(VecDeque::from(responses)));
        Self::start_with_handler(Arc::new(move |_req| {
            let queue = Arc::clone(&queue);
            Box::pin(async move {
                queue
                    .lock()
                    .expect("queue lock")
                    .pop_front()
                    .unwrap_or_else(|| {
                        MockResponse::json(
                            500,
                            "Internal Server Error",
                            r#"{"error":"empty queue"}"#,
                        )
                    })
            })
        }))
        .await
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn requests(&self) -> Vec<RecordedRequest> {
        self.recorded.lock().expect("recorded lock").clone()
    }

    async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.task.await;
    }
}

async fn read_http_request(stream: &mut TcpStream) -> Option<RecordedRequest> {
    let mut buf = Vec::with_capacity(2048);
    let mut tmp = [0u8; 1024];
    let header_end;
    loop {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = pos + 4;
            break;
        }
    }

    let head = std::str::from_utf8(&buf[..header_end]).ok()?;
    let mut lines = head.split("\r\n");
    let first_line = lines.next()?;
    let mut parts = first_line.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?.to_string();

    let mut headers = HashMap::new();
    for line in lines {
        if line.is_empty() {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }

    let content_len: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    while buf.len() < header_end + content_len {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }

    let body = String::from_utf8_lossy(&buf[header_end..header_end + content_len]).into_owned();
    Some(RecordedRequest {
        method,
        target,
        headers,
        body,
    })
}

async fn handle_mock_connection(
    mut stream: TcpStream,
    handler: MockHandler,
    recorded: Arc<Mutex<Vec<RecordedRequest>>>,
) {
    let Some(req) = read_http_request(&mut stream).await else {
        return;
    };
    recorded.lock().expect("recorded lock").push(req.clone());
    let resp = handler(req).await;

    let mut raw = format!(
        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
        resp.status,
        resp.reason,
        resp.body.len()
    );
    for (k, v) in resp.headers {
        raw.push_str(&format!("{k}: {v}\r\n"));
    }
    raw.push_str("\r\n");
    raw.push_str(&resp.body);
    let _ = stream.write_all(raw.as_bytes()).await;
    let _ = stream.flush().await;
    let _ = stream.shutdown().await;
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn seeded_secrets(refresh_token: Option<&str>) -> Secrets {
    Secrets {
        slsk_username: SecretValue::new("slsk-user"),
        slsk_password: SecretValue::new("slsk-pass"),
        slskd_api_key: SecretValue::new("0123456789abcdef0123456789abcdef"),
        anthropic_api_key: SecretValue::new("anth-key"),
        discogs_token: SecretValue::new("discogs-tok"),
        spotify_client_id: SecretValue::new(TEST_CLIENT_ID),
        spotify_client_secret: SecretValue::new(TEST_CLIENT_SECRET),
        spotify_refresh_token: refresh_token.and_then(SecretValue::new),
    }
}

fn make_settings(secrets: Arc<dyn SecretStore>) -> EngineSettings {
    let db = Arc::new(AppDb::open_in_memory(&[core_migrations()]).expect("open in-memory app db"));
    EngineSettings::new(SettingsStore::new(db), secrets)
}

fn expected_basic_auth() -> String {
    format!(
        "Basic {}",
        BASE64_STANDARD.encode(format!("{TEST_CLIENT_ID}:{TEST_CLIENT_SECRET}"))
    )
}

fn parse_form_pairs(body: &str) -> HashMap<String, String> {
    url::form_urlencoded::parse(body.as_bytes())
        .into_owned()
        .collect()
}

fn extract_query_param(raw_url: &str, key: &str) -> Option<String> {
    let parsed = Url::parse(raw_url).expect("parse url");
    parsed
        .query_pairs()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.into_owned())
}

async fn send_raw_http_request(addr: SocketAddr, request: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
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
        TEST_ACCESS_3,
        TEST_REFRESH_1,
        TEST_REFRESH_ROTATED,
    ] {
        assert!(
            !text.contains(secret),
            "secret {secret:?} leaked into output: {text:?}"
        );
    }
}

fn make_auth_and_client(
    store: Arc<InMemorySecretStore>,
    accounts_base: &str,
    api_base: &str,
    max_retries: u32,
) -> (Arc<SpotifyAuth>, Arc<HttpSpotifyClient>) {
    let http_cfg = HttpSpotifyConfig {
        accounts_base_url: accounts_base.to_string(),
        api_base_url: api_base.to_string(),
        timeout: Duration::from_secs(10),
        max_retries,
    };
    let endpoint =
        Arc::new(HttpSpotifyTokenEndpoint::new(http_cfg.clone()).expect("build token endpoint"));
    let auth_cfg = SpotifyAuthConfig {
        accounts_base_url: accounts_base.to_string(),
        loopback_bind_addr: "127.0.0.1:0".to_string(),
        ..SpotifyAuthConfig::default()
    };
    let auth = Arc::new(SpotifyAuth::with_config(
        make_settings(store),
        endpoint,
        auth_cfg,
    ));
    let client =
        Arc::new(HttpSpotifyClient::new(http_cfg, Arc::clone(&auth)).expect("build api client"));
    (auth, client)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn oauth_loopback_capture_code_exchange_and_state_mismatch_rejection() {
    let accounts =
        LoopbackServer::start_scripted(vec![MockResponse::json(200, "OK", TOKEN_EXCHANGE_JSON)])
            .await;
    let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets(None)));
    let (auth, _client) = make_auth_and_client(
        Arc::clone(&store),
        &accounts.base_url(),
        &accounts.base_url(),
        2,
    );

    let (started, listener) = auth.begin_authorization().await.expect("begin auth");
    assert!(started.loopback_listening);
    assert_eq!(started.redirect_uri, SPOTIFY_REDIRECT_URI);
    let parsed_auth_url = Url::parse(&started.authorize_url).expect("parse authorize url");
    let auth_params: HashMap<String, String> = parsed_auth_url.query_pairs().into_owned().collect();
    assert_eq!(
        auth_params.get("redirect_uri").map(String::as_str),
        Some(SPOTIFY_REDIRECT_URI)
    );
    assert_eq!(
        auth_params.get("scope").map(String::as_str),
        Some(SPOTIFY_OAUTH_SCOPES)
    );
    assert_eq!(
        auth_params.get("response_type").map(String::as_str),
        Some("code")
    );
    let state = auth_params.get("state").expect("state param").clone();
    assert_eq!(state.len(), 64);
    assert_no_secrets_leaked(&started.authorize_url);

    let listener = listener.expect("loopback listener");
    let loopback_addr = listener.local_addr().expect("loopback addr");
    assert!(loopback_addr.ip().is_loopback());

    let task = {
        let auth = Arc::clone(&auth);
        tokio::spawn(async move {
            auth.wait_for_loopback_callback(listener, Duration::from_secs(5))
                .await
        })
    };

    let browser_resp = send_raw_http_request(
        loopback_addr,
        &format!(
            "GET /callback?code={TEST_AUTH_CODE}&state={state} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"
        ),
    )
    .await;
    assert!(browser_resp.starts_with("HTTP/1.1 200"));
    assert!(browser_resp.contains("text/html"));
    assert_no_secrets_leaked(&browser_resp);

    let status = task.await.expect("join").expect("callback succeeds");
    assert!(status.spotify_connected);

    // Verify exact POST /api/token request headers and form fields.
    let reqs = accounts.requests();
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].method, "POST");
    assert_eq!(reqs[0].target, "/api/token");
    assert_eq!(
        reqs[0].headers.get("authorization").map(String::as_str),
        Some(expected_basic_auth().as_str())
    );
    assert!(reqs[0]
        .headers
        .get("content-type")
        .is_some_and(|v| v.starts_with("application/x-www-form-urlencoded")));
    let form = parse_form_pairs(&reqs[0].body);
    assert_eq!(form.len(), 3);
    assert_eq!(
        form.get("grant_type").map(String::as_str),
        Some("authorization_code")
    );
    assert_eq!(form.get("code").map(String::as_str), Some(TEST_AUTH_CODE));
    assert_eq!(
        form.get("redirect_uri").map(String::as_str),
        Some(SPOTIFY_REDIRECT_URI)
    );

    // Verify refresh token stored and all 7 sibling secrets preserved.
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

    // Verify state-mismatch rejection over loopback makes ZERO /api/token requests.
    let (_started2, listener2) = auth.begin_authorization().await.expect("begin auth 2");
    let listener2 = listener2.expect("listener 2");
    let addr2 = listener2.local_addr().expect("addr 2");
    let task2 = {
        let auth = Arc::clone(&auth);
        tokio::spawn(async move {
            auth.wait_for_loopback_callback(listener2, Duration::from_secs(5))
                .await
        })
    };
    let bad_resp = send_raw_http_request(
        addr2,
        &format!(
            "GET /callback?code={TEST_AUTH_CODE}&state=wrong-csrf-state HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"
        ),
    )
    .await;
    assert!(bad_resp.starts_with("HTTP/1.1 400"));
    // The listener keeps waiting for this sign-in's own callback until it is cancelled.
    assert!(!task2.is_finished());
    auth.cancel_pending_authorization()
        .await
        .expect("cancel pending sign-in");
    assert!(matches!(
        task2.await.expect("join 2"),
        Err(SpotifyError::CallbackCancelled)
    ));
    assert_eq!(accounts.requests().len(), 1);

    accounts.shutdown().await;
}

#[tokio::test]
async fn oauth_manual_redirect_completion_exchanges_code_and_cancels_loopback() {
    let accounts =
        LoopbackServer::start_scripted(vec![MockResponse::json(200, "OK", TOKEN_EXCHANGE_JSON)])
            .await;
    let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets(None)));
    let (auth, _client) = make_auth_and_client(
        Arc::clone(&store),
        &accounts.base_url(),
        &accounts.base_url(),
        2,
    );

    let (started, listener) = auth.begin_authorization().await.expect("begin auth");
    let state = extract_query_param(&started.authorize_url, "state").expect("state");
    let listener = listener.expect("listener");
    let listener_addr = listener.local_addr().expect("addr");
    let task = {
        let auth = Arc::clone(&auth);
        tokio::spawn(async move {
            auth.wait_for_loopback_callback(listener, Duration::from_secs(5))
                .await
        })
    };

    let pasted = format!("{SPOTIFY_REDIRECT_URI}?code={TEST_AUTH_CODE}&state={state}");
    let status = auth
        .complete_pending_redirect_url(&pasted)
        .await
        .expect("manual completion succeeds");
    assert!(status.spotify_connected);
    assert!(matches!(
        task.await.expect("join loopback"),
        Err(SpotifyError::CallbackCancelled)
    ));
    assert!(TcpStream::connect(listener_addr).await.is_err());
    assert_eq!(accounts.requests().len(), 1);
    assert_eq!(
        store
            .load()
            .expect("load")
            .spotify_refresh_token
            .as_ref()
            .map(SecretValue::expose),
        Some(TEST_REFRESH_1)
    );

    accounts.shutdown().await;
}

#[tokio::test]
async fn token_refresh_without_rotation_with_rotation_and_invalid_grant() {
    let accounts = LoopbackServer::start_scripted(vec![
        MockResponse::json(200, "OK", TOKEN_REFRESH_NO_ROTATION_JSON),
        MockResponse::json(200, "OK", TOKEN_REFRESH_WITH_ROTATION_JSON),
        MockResponse::json(400, "Bad Request", TOKEN_INVALID_GRANT_JSON),
    ])
    .await;
    let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets(Some(
        TEST_REFRESH_1,
    ))));
    let (auth, _client) = make_auth_and_client(
        Arc::clone(&store),
        &accounts.base_url(),
        &accounts.base_url(),
        2,
    );

    // 1. Refresh without rotation preserves existing refresh token.
    let tok1 = auth.access_token().await.expect("first refresh");
    assert_eq!(tok1.expose(), TEST_ACCESS_2);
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

    // 2. Refresh WITH rotation persists new refresh token atomically while preserving siblings.
    let tok2 = auth
        .force_refresh_access_token()
        .await
        .expect("rotated refresh");
    assert_eq!(tok2.expose(), TEST_ACCESS_3);
    assert!(tok2.refresh_token_rotated());
    let after_rotate = store.load().expect("load after rotate");
    assert_eq!(
        after_rotate
            .spotify_refresh_token
            .as_ref()
            .map(SecretValue::expose),
        Some(TEST_REFRESH_ROTATED)
    );
    assert_eq!(
        after_rotate.slsk_username.as_ref().map(SecretValue::expose),
        Some("slsk-user")
    );
    assert_eq!(
        after_rotate.discogs_token.as_ref().map(SecretValue::expose),
        Some("discogs-tok")
    );

    // 3. Subsequent refresh sends the NEW rotated refresh token; 400 invalid_grant is non-retryable
    // and clears the stored refresh token.
    let err = auth
        .force_refresh_access_token()
        .await
        .expect_err("invalid_grant must error");
    assert!(matches!(err, SpotifyError::ReauthorizationRequired { .. }));
    assert_no_secrets_leaked(&format!("{err} {err:?}"));
    assert_eq!(
        store
            .load()
            .expect("load after invalid_grant")
            .spotify_refresh_token
            .as_ref()
            .map(SecretValue::expose),
        None
    );

    let reqs = accounts.requests();
    assert_eq!(reqs.len(), 3);
    for req in &reqs {
        assert_eq!(req.method, "POST");
        assert_eq!(req.target, "/api/token");
        assert_eq!(
            req.headers.get("authorization").map(String::as_str),
            Some(expected_basic_auth().as_str())
        );
        let form = parse_form_pairs(&req.body);
        assert_eq!(form.len(), 2);
        assert_eq!(
            form.get("grant_type").map(String::as_str),
            Some("refresh_token")
        );
        assert!(!form.contains_key("client_id"));
    }
    assert_eq!(
        parse_form_pairs(&reqs[0].body)
            .get("refresh_token")
            .map(String::as_str),
        Some(TEST_REFRESH_1)
    );
    assert_eq!(
        parse_form_pairs(&reqs[1].body)
            .get("refresh_token")
            .map(String::as_str),
        Some(TEST_REFRESH_1)
    );
    assert_eq!(
        parse_form_pairs(&reqs[2].body)
            .get("refresh_token")
            .map(String::as_str),
        Some(TEST_REFRESH_ROTATED)
    );

    accounts.shutdown().await;
}

#[tokio::test]
async fn refresh_keeps_the_token_on_5xx_timeout_and_refused_connection_and_clears_it_on_invalid_grant(
) {
    let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets(Some(
        TEST_REFRESH_1,
    ))));
    let settings = make_settings(store.clone());
    let auth_for = |accounts_base: String, timeout: Duration| {
        let endpoint = Arc::new(
            HttpSpotifyTokenEndpoint::new(HttpSpotifyConfig {
                accounts_base_url: accounts_base.clone(),
                api_base_url: accounts_base.clone(),
                timeout,
                max_retries: 1,
            })
            .expect("build token endpoint"),
        );
        SpotifyAuth::with_config(
            settings.clone(),
            endpoint,
            SpotifyAuthConfig {
                accounts_base_url: accounts_base,
                loopback_bind_addr: "127.0.0.1:0".to_string(),
                ..SpotifyAuthConfig::default()
            },
        )
    };
    let assert_kept = |label: &str| {
        assert_eq!(
            store
                .load()
                .expect("load")
                .spotify_refresh_token
                .as_ref()
                .map(SecretValue::expose),
            Some(TEST_REFRESH_1),
            "{label} must keep the refresh token"
        );
        assert!(
            settings
                .provider_credentials_status()
                .expect("status")
                .spotify_connected
        );
    };

    // 5xx on every attempt.
    let failing = LoopbackServer::start_scripted(vec![
        MockResponse::json(500, "Internal Server Error", r#"{"error":"server_error"}"#),
        MockResponse::json(503, "Service Unavailable", "{}"),
        MockResponse::json(502, "Bad Gateway", "{}"),
    ])
    .await;
    let err = auth_for(failing.base_url(), Duration::from_secs(5))
        .force_refresh_access_token()
        .await
        .expect_err("5xx fails");
    assert!(
        !matches!(err, SpotifyError::ReauthorizationRequired { .. }),
        "{err}"
    );
    assert_no_secrets_leaked(&format!("{err} {err:?}"));
    assert_kept("a 5xx");
    failing.shutdown().await;

    // A token endpoint slower than the client timeout.
    let slow = LoopbackServer::start_with_handler(Arc::new(|_req| {
        Box::pin(async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            MockResponse::json(400, "Bad Request", TOKEN_INVALID_GRANT_JSON)
        })
    }))
    .await;
    let err = auth_for(slow.base_url(), Duration::from_millis(200))
        .force_refresh_access_token()
        .await
        .expect_err("timeout fails");
    assert!(matches!(err, SpotifyError::Transport(_)), "{err}");
    assert_kept("a timeout");
    slow.shutdown().await;

    // A refused connection: the listener closes before the request.
    let closed = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let closed_base = format!("http://{}", closed.local_addr().expect("addr"));
    drop(closed);
    let err = auth_for(closed_base, Duration::from_secs(5))
        .force_refresh_access_token()
        .await
        .expect_err("refused connection fails");
    assert!(
        !matches!(err, SpotifyError::ReauthorizationRequired { .. }),
        "{err}"
    );
    assert_kept("a refused connection");

    // Only Spotify's invalid_grant clears the token, and the app credentials stay.
    let revoked = LoopbackServer::start_scripted(vec![MockResponse::json(
        400,
        "Bad Request",
        TOKEN_INVALID_GRANT_JSON,
    )])
    .await;
    let err = auth_for(revoked.base_url(), Duration::from_secs(5))
        .force_refresh_access_token()
        .await
        .expect_err("invalid_grant fails");
    assert!(matches!(err, SpotifyError::ReauthorizationRequired { .. }));
    assert_no_secrets_leaked(&format!("{err} {err:?}"));
    assert!(store
        .load()
        .expect("load after invalid_grant")
        .spotify_refresh_token
        .is_none());
    let status = settings.provider_credentials_status().expect("status");
    assert!(!status.spotify_connected);
    assert!(status.spotify_app_configured());
    revoked.shutdown().await;
}

#[tokio::test]
async fn single_flight_concurrent_refresh_over_http_sends_one_token_request() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let accounts = LoopbackServer::start_with_handler(Arc::new({
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        move |_req| {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            Box::pin(async move {
                entered.notify_one();
                release.notified().await;
                MockResponse::json(200, "OK", TOKEN_REFRESH_WITH_ROTATION_JSON)
            })
        }
    }))
    .await;

    let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets(Some(
        TEST_REFRESH_1,
    ))));
    let (auth, _client) = make_auth_and_client(
        Arc::clone(&store),
        &accounts.base_url(),
        &accounts.base_url(),
        2,
    );

    let mut handles = Vec::new();
    handles.push(tokio::spawn({
        let auth = Arc::clone(&auth);
        async move { auth.access_token().await }
    }));
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("leader hit /api/token");
    for _ in 0..5 {
        handles.push(tokio::spawn({
            let auth = Arc::clone(&auth);
            async move { auth.access_token().await }
        }));
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    release.notify_one();

    for handle in handles {
        let tok = handle.await.expect("join").expect("token ok");
        assert_eq!(tok.expose(), TEST_ACCESS_3);
    }
    assert_eq!(accounts.requests().len(), 1);
    assert_eq!(
        store
            .load()
            .expect("load")
            .spotify_refresh_token
            .as_ref()
            .map(SecretValue::expose),
        Some(TEST_REFRESH_ROTATED)
    );

    accounts.shutdown().await;
}

#[tokio::test]
async fn playlist_pagination_mixed_shapes_filtering_and_source_fetch() {
    let accounts = LoopbackServer::start_scripted(vec![MockResponse::json(
        200,
        "OK",
        TOKEN_REFRESH_NO_ROTATION_JSON,
    )])
    .await;

    let page2_path =
        format!("/v1/playlists/{TEST_PLAYLIST_ID}/items?offset=50&limit=50&additional_types=track");
    let page2_path_for_handler = page2_path.clone();
    let api_base_holder: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let api_base_for_handler = Arc::clone(&api_base_holder);

    let api = LoopbackServer::start_with_handler(Arc::new(move |req| {
        let page2_path = page2_path_for_handler.clone();
        let api_base = api_base_for_handler.lock().expect("base lock").clone();
        Box::pin(async move {
            if req.target == page2_path {
                MockResponse::json(200, "OK", PLAYLIST_PAGE_2_JSON)
            } else {
                let next_url = format!("{api_base}{page2_path}");
                MockResponse::json(200, "OK", playlist_page_1_json(Some(&next_url)))
            }
        })
    }))
    .await;
    *api_base_holder.lock().expect("base lock") = api.base_url();

    let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets(Some(
        TEST_REFRESH_1,
    ))));
    let (_auth, client) =
        make_auth_and_client(Arc::clone(&store), &accounts.base_url(), &api.base_url(), 2);

    let source = SpotifySource::new(make_settings(store.clone()), client);
    let mut known_ids = HashSet::new();
    known_ids.insert(SongId::new("sp:1111111111111111111111").expect("song id"));
    let ctx = FetchContext {
        known_ids,
        ..FetchContext::default()
    };

    let entries = source
        .fetch(
            &format!("https://open.spotify.com/playlist/{TEST_PLAYLIST_ID}?si=test"),
            &ctx,
        )
        .await
        .expect("fetch succeeds");

    // Local file, null item, podcast episode, and blank track name skipped; 3 catalog tracks emitted
    // (including the already-known track so multi-playlist memberships are recorded).
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0].source_id.as_str(), "sp:1111111111111111111111");
    assert_eq!(entries[0].source_type, SourceType::Spotify);
    assert_eq!(entries[0].search_mode, SearchMode::Track);
    assert_eq!(entries[0].artist, "Example Artist A, Example Artist B");
    assert_eq!(entries[0].title, "Example Track One");
    assert_eq!(
        entries[0].raw_title,
        "Example Artist A, Example Artist B - Example Track One"
    );
    assert_eq!(entries[0].version, None);

    assert_eq!(entries[1].source_id.as_str(), "sp:1111111111111111111112");
    assert_eq!(entries[1].artist, "Legacy Artist");
    assert_eq!(entries[1].title, "Legacy Shape Track");

    assert_eq!(entries[2].source_id.as_str(), "sp:1111111111111111111113");
    assert_eq!(entries[2].artist, "");
    assert_eq!(entries[2].title, "Page Two Solo Track");
    assert_eq!(entries[2].raw_title, "Page Two Solo Track");

    let api_reqs = api.requests();
    assert_eq!(api_reqs.len(), 2);
    assert_eq!(api_reqs[0].method, "GET");
    assert!(api_reqs[0]
        .target
        .starts_with(&format!("/v1/playlists/{TEST_PLAYLIST_ID}/items?")));
    assert!(!api_reqs[0].target.contains("/tracks"));
    assert!(!api_reqs[0].target.contains("fields="));
    assert!(api_reqs[0].target.contains("additional_types=track"));
    assert!(api_reqs[0].target.contains("limit=50"));
    assert_eq!(
        api_reqs[0].headers.get("authorization").map(String::as_str),
        Some(format!("Bearer {TEST_ACCESS_2}").as_str())
    );
    assert_eq!(api_reqs[1].target, page2_path);

    api.shutdown().await;
    accounts.shutdown().await;
}

#[tokio::test]
async fn playlist_repeating_or_cross_origin_next_url_terminates_with_error() {
    let accounts = LoopbackServer::start_scripted(vec![MockResponse::json(
        200,
        "OK",
        TOKEN_REFRESH_NO_ROTATION_JSON,
    )])
    .await;

    // 1. Self-repeating next URL (cannot loop forever).
    let loop_base: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let loop_api = LoopbackServer::start_with_handler(Arc::new({
        let loop_base = Arc::clone(&loop_base);
        move |req| {
            let base = loop_base.lock().expect("lock").clone();
            Box::pin(async move {
                let same_url = format!("{base}{}", req.target);
                MockResponse::json(200, "OK", playlist_page_1_json(Some(&same_url)))
            })
        }
    }))
    .await;
    *loop_base.lock().expect("lock") = loop_api.base_url();

    let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets(Some(
        TEST_REFRESH_1,
    ))));
    let (_auth, client) = make_auth_and_client(
        Arc::clone(&store),
        &accounts.base_url(),
        &loop_api.base_url(),
        2,
    );
    let playlist_id = SpotifyPlaylistId::new(TEST_PLAYLIST_ID).expect("valid id");
    let err = client
        .get_playlist_tracks(&playlist_id)
        .await
        .expect_err("repeating next link must fail instead of looping forever");
    assert!(matches!(err, SpotifyError::InvalidResponse { .. }));
    assert_eq!(loop_api.requests().len(), 1);
    loop_api.shutdown().await;

    // 2. Two-page pagination cycle (page 1 -> page 2 -> page 1) also terminates with error.
    let cycle_base: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let cycle_api = LoopbackServer::start_with_handler(Arc::new({
        let cycle_base = Arc::clone(&cycle_base);
        move |req| {
            let base = cycle_base.lock().expect("lock").clone();
            Box::pin(async move {
                if req.target.contains("offset=50") {
                    let back_to_page1 = format!(
                        "{base}/v1/playlists/{TEST_PLAYLIST_ID}/items?additional_types=track&limit=50"
                    );
                    MockResponse::json(200, "OK", playlist_page_1_json(Some(&back_to_page1)))
                } else {
                    let to_page2 = format!(
                        "{base}/v1/playlists/{TEST_PLAYLIST_ID}/items?offset=50&limit=50&additional_types=track"
                    );
                    MockResponse::json(200, "OK", playlist_page_1_json(Some(&to_page2)))
                }
            })
        }
    }))
    .await;
    *cycle_base.lock().expect("lock") = cycle_api.base_url();
    let accounts_cycle = LoopbackServer::start_scripted(vec![MockResponse::json(
        200,
        "OK",
        TOKEN_REFRESH_NO_ROTATION_JSON,
    )])
    .await;
    let (_auth_cycle, client_cycle) = make_auth_and_client(
        Arc::clone(&store),
        &accounts_cycle.base_url(),
        &cycle_api.base_url(),
        2,
    );
    let err_cycle = client_cycle
        .get_playlist_tracks(&playlist_id)
        .await
        .expect_err("2-page pagination cycle must terminate with error");
    assert!(matches!(err_cycle, SpotifyError::InvalidResponse { .. }));
    assert_eq!(cycle_api.requests().len(), 2);
    cycle_api.shutdown().await;
    accounts_cycle.shutdown().await;

    // 3. Cross-origin next URL is refused before leaking Bearer token.
    let cross_api = LoopbackServer::start_scripted(vec![MockResponse::json(
        200,
        "OK",
        playlist_page_1_json(Some(
            "https://evil.example/v1/playlists/0000000000000000000001/items?offset=50",
        )),
    )])
    .await;
    let accounts2 = LoopbackServer::start_scripted(vec![MockResponse::json(
        200,
        "OK",
        TOKEN_REFRESH_NO_ROTATION_JSON,
    )])
    .await;
    let (_auth3, client3) = make_auth_and_client(
        Arc::clone(&store),
        &accounts2.base_url(),
        &cross_api.base_url(),
        2,
    );
    let err = client3
        .get_playlist_tracks(&playlist_id)
        .await
        .expect_err("cross-origin next URL must be rejected");
    assert!(matches!(err, SpotifyError::InvalidResponse { .. }));
    assert_eq!(cross_api.requests().len(), 1);

    cross_api.shutdown().await;
    accounts2.shutdown().await;
    accounts.shutdown().await;
}

#[tokio::test]
async fn playlist_401_forces_one_refresh_and_one_retry_then_returns_unauthorized() {
    // Success path: 401 -> one forced refresh -> retry succeeds.
    let accounts = LoopbackServer::start_scripted(vec![
        MockResponse::json(200, "OK", TOKEN_REFRESH_NO_ROTATION_JSON),
        MockResponse::json(200, "OK", TOKEN_REFRESH_WITH_ROTATION_JSON),
    ])
    .await;
    let api = LoopbackServer::start_scripted(vec![
        MockResponse::json(401, "Unauthorized", API_401_JSON),
        MockResponse::json(200, "OK", PLAYLIST_PAGE_2_JSON),
    ])
    .await;
    let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets(Some(
        TEST_REFRESH_1,
    ))));
    let (_auth, client) =
        make_auth_and_client(Arc::clone(&store), &accounts.base_url(), &api.base_url(), 2);

    let playlist_id = SpotifyPlaylistId::new(TEST_PLAYLIST_ID).expect("valid id");
    let tracks = client
        .get_playlist_tracks(&playlist_id)
        .await
        .expect("401 refresh and retry succeeds");
    assert_eq!(tracks.len(), 1);
    assert_eq!(tracks[0].id, "1111111111111111111113");
    assert_eq!(accounts.requests().len(), 2);
    let api_reqs = api.requests();
    assert_eq!(api_reqs.len(), 2);
    assert_eq!(
        api_reqs[0].headers.get("authorization").map(String::as_str),
        Some(format!("Bearer {TEST_ACCESS_2}").as_str())
    );
    assert_eq!(
        api_reqs[1].headers.get("authorization").map(String::as_str),
        Some(format!("Bearer {TEST_ACCESS_3}").as_str())
    );
    // Rotated refresh token from the forced refresh was persisted.
    assert_eq!(
        store
            .load()
            .expect("load")
            .spotify_refresh_token
            .as_ref()
            .map(SecretValue::expose),
        Some(TEST_REFRESH_ROTATED)
    );
    api.shutdown().await;
    accounts.shutdown().await;

    // Persistent 401: forces ONLY one refresh and ONE retry, then returns Unauthorized.
    let accounts_fail = LoopbackServer::start_scripted(vec![
        MockResponse::json(200, "OK", TOKEN_REFRESH_NO_ROTATION_JSON),
        MockResponse::json(200, "OK", TOKEN_REFRESH_NO_ROTATION_JSON),
    ])
    .await;
    let api_fail = LoopbackServer::start_scripted(vec![
        MockResponse::json(401, "Unauthorized", API_401_JSON),
        MockResponse::json(401, "Unauthorized", API_401_JSON),
        MockResponse::json(200, "OK", PLAYLIST_PAGE_2_JSON),
    ])
    .await;
    let store_fail = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets(Some(
        TEST_REFRESH_1,
    ))));
    let (_auth_fail, client_fail) = make_auth_and_client(
        store_fail,
        &accounts_fail.base_url(),
        &api_fail.base_url(),
        2,
    );
    let err = client_fail
        .get_playlist_tracks(&playlist_id)
        .await
        .expect_err("persistent 401 must fail after one retry");
    assert!(matches!(err, SpotifyError::Unauthorized { .. }));
    assert_eq!(api_fail.requests().len(), 2);
    assert_eq!(accounts_fail.requests().len(), 2);
    api_fail.shutdown().await;
    accounts_fail.shutdown().await;
}

#[tokio::test]
async fn playlist_403_404_and_bounded_429_retry_after() {
    let playlist_id = SpotifyPlaylistId::new(TEST_PLAYLIST_ID).expect("valid id");

    // 403 Forbidden: clear Development Mode owned/collaborative message, no retry.
    let accounts = LoopbackServer::start_scripted(vec![MockResponse::json(
        200,
        "OK",
        TOKEN_REFRESH_NO_ROTATION_JSON,
    )])
    .await;
    let api_403 =
        LoopbackServer::start_scripted(vec![MockResponse::json(403, "Forbidden", API_403_JSON)])
            .await;
    let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets(Some(
        TEST_REFRESH_1,
    ))));
    let (_auth, client_403) = make_auth_and_client(
        Arc::clone(&store),
        &accounts.base_url(),
        &api_403.base_url(),
        2,
    );
    let err_403 = client_403
        .get_playlist_tracks(&playlist_id)
        .await
        .expect_err("403 must fail");
    assert!(matches!(err_403, SpotifyError::PlaylistForbidden { .. }));
    let msg_403 = err_403.to_string();
    assert!(msg_403.contains("Development Mode"));
    assert!(msg_403.contains("own or collaborate"));
    assert_eq!(api_403.requests().len(), 1);
    api_403.shutdown().await;

    // 404 Not Found: typed PlaylistNotFound, no retry.
    let api_404 =
        LoopbackServer::start_scripted(vec![MockResponse::json(404, "Not Found", API_404_JSON)])
            .await;
    let accounts_404 = LoopbackServer::start_scripted(vec![MockResponse::json(
        200,
        "OK",
        TOKEN_REFRESH_NO_ROTATION_JSON,
    )])
    .await;
    let (_auth, client_404) = make_auth_and_client(
        Arc::clone(&store),
        &accounts_404.base_url(),
        &api_404.base_url(),
        2,
    );
    let err_404 = client_404
        .get_playlist_tracks(&playlist_id)
        .await
        .expect_err("404 must fail");
    assert!(matches!(
        err_404,
        SpotifyError::PlaylistNotFound { ref playlist_id } if playlist_id == TEST_PLAYLIST_ID
    ));
    assert_eq!(api_404.requests().len(), 1);
    api_404.shutdown().await;
    accounts_404.shutdown().await;

    // 429 with Retry-After: 0 retries and succeeds.
    let api_429_ok = LoopbackServer::start_scripted(vec![
        MockResponse::json(429, "Too Many Requests", API_429_RATE_LIMIT_JSON)
            .with_header("Retry-After", "0"),
        MockResponse::json(200, "OK", PLAYLIST_PAGE_2_JSON),
    ])
    .await;
    let accounts_429_ok = LoopbackServer::start_scripted(vec![MockResponse::json(
        200,
        "OK",
        TOKEN_REFRESH_NO_ROTATION_JSON,
    )])
    .await;
    let (_auth, client_429_ok) = make_auth_and_client(
        Arc::clone(&store),
        &accounts_429_ok.base_url(),
        &api_429_ok.base_url(),
        2,
    );
    let tracks = client_429_ok
        .get_playlist_tracks(&playlist_id)
        .await
        .expect("429 retry should succeed");
    assert_eq!(tracks.len(), 1);
    assert_eq!(api_429_ok.requests().len(), 2);
    api_429_ok.shutdown().await;
    accounts_429_ok.shutdown().await;

    // 429 persistent with Retry-After: 0 stops after max_retries and returns RateLimited.
    let api_429_exhaust = LoopbackServer::start_scripted(vec![
        MockResponse::json(429, "Too Many Requests", API_429_RATE_LIMIT_JSON)
            .with_header("Retry-After", "0"),
        MockResponse::json(429, "Too Many Requests", API_429_RATE_LIMIT_JSON)
            .with_header("Retry-After", "0"),
        MockResponse::json(429, "Too Many Requests", API_429_RATE_LIMIT_JSON)
            .with_header("Retry-After", "0"),
    ])
    .await;
    let accounts_429_exhaust = LoopbackServer::start_scripted(vec![MockResponse::json(
        200,
        "OK",
        TOKEN_REFRESH_NO_ROTATION_JSON,
    )])
    .await;
    let (_auth, client_429_exhaust) = make_auth_and_client(
        Arc::clone(&store),
        &accounts_429_exhaust.base_url(),
        &api_429_exhaust.base_url(),
        2,
    );
    let err_exhaust = client_429_exhaust
        .get_playlist_tracks(&playlist_id)
        .await
        .expect_err("persistent 429 must fail after max_retries");
    assert!(matches!(
        err_exhaust,
        SpotifyError::RateLimited {
            retry_after_secs: Some(0),
            quota_exceeded: false,
            ..
        }
    ));
    assert_eq!(api_429_exhaust.requests().len(), 3);
    api_429_exhaust.shutdown().await;
    accounts_429_exhaust.shutdown().await;

    // 429 with huge Retry-After and QUOTA_EXCEEDED fails immediately without sleeping 3600s.
    let api_429_huge = LoopbackServer::start_scripted(vec![MockResponse::json(
        429,
        "Too Many Requests",
        API_429_QUOTA_EXCEEDED_JSON,
    )
    .with_header("Retry-After", "3600")])
    .await;
    let accounts_429_huge = LoopbackServer::start_scripted(vec![MockResponse::json(
        200,
        "OK",
        TOKEN_REFRESH_NO_ROTATION_JSON,
    )])
    .await;
    let (_auth, client_429_huge) = make_auth_and_client(
        Arc::clone(&store),
        &accounts_429_huge.base_url(),
        &api_429_huge.base_url(),
        3,
    );
    let started = Instant::now();
    let err_429 = client_429_huge
        .get_playlist_tracks(&playlist_id)
        .await
        .expect_err("huge Retry-After must fail fast");
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(matches!(
        err_429,
        SpotifyError::RateLimited {
            retry_after_secs: Some(3600),
            quota_exceeded: true,
            ..
        }
    ));
    assert_eq!(api_429_huge.requests().len(), 1);
    api_429_huge.shutdown().await;
    accounts_429_huge.shutdown().await;

    accounts.shutdown().await;
}

#[tokio::test]
async fn zero_token_or_secret_leakage_across_debug_display_and_errors() {
    // Echoing server attempts to reflect secrets in error_description, malformed JSON, and API errors.
    let accounts = LoopbackServer::start_scripted(vec![
        MockResponse::json(
            400,
            "Bad Request",
            format!(
                r#"{{"error":"invalid_client","error_description":"echo {TEST_CLIENT_SECRET} {TEST_AUTH_CODE}"}}"#
            ),
        ),
        MockResponse::json(
            400,
            "Bad Request",
            format!(
                r#"{{"error":"invalid_grant","error_description":"echo {TEST_CLIENT_SECRET} {TEST_REFRESH_1}"}}"#
            ),
        ),
        MockResponse::json(
            200,
            "OK",
            format!(
                r#"{{"access_token":"{TEST_ACCESS_1}","refresh_token":"{TEST_REFRESH_ROTATED}","expires_in":"not-a-number"}}"#
            ),
        ),
        MockResponse::json(200, "OK", TOKEN_REFRESH_NO_ROTATION_JSON),
    ])
    .await;
    let api = LoopbackServer::start_scripted(vec![MockResponse::json(
        403,
        "Forbidden",
        format!(r#"{{"error":{{"status":403,"message":"denied {TEST_ACCESS_2}"}}}}"#),
    )])
    .await;
    let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets(Some(
        TEST_REFRESH_1,
    ))));
    let (auth, client) =
        make_auth_and_client(Arc::clone(&store), &accounts.base_url(), &api.base_url(), 1);

    assert_no_secrets_leaked(&format!("{auth:?}"));
    assert_no_secrets_leaked(&format!("{client:?}"));

    let endpoint = HttpSpotifyTokenEndpoint::new(HttpSpotifyConfig {
        accounts_base_url: accounts.base_url(),
        api_base_url: api.base_url(),
        timeout: Duration::from_secs(5),
        max_retries: 1,
    })
    .expect("endpoint");
    assert_no_secrets_leaked(&format!("{endpoint:?}"));

    let cid = SecretValue::new(TEST_CLIENT_ID).expect("cid");
    let csec = SecretValue::new(TEST_CLIENT_SECRET).expect("csec");
    let rt = SecretValue::new(TEST_REFRESH_1).expect("rt");

    let err1 = endpoint
        .exchange_code(&cid, &csec, TEST_AUTH_CODE, SPOTIFY_REDIRECT_URI)
        .await
        .expect_err("token endpoint error");
    assert!(matches!(
        err1,
        SpotifyError::TokenEndpointError { status: 400, .. }
    ));
    assert_no_secrets_leaked(&format!("{err1} {err1:?}"));

    let err_refresh = endpoint
        .refresh_access_token(&cid, &csec, &rt)
        .await
        .expect_err("invalid_grant error");
    assert!(matches!(
        err_refresh,
        SpotifyError::ReauthorizationRequired { .. }
    ));
    assert_no_secrets_leaked(&format!("{err_refresh} {err_refresh:?}"));

    let err2 = endpoint
        .refresh_access_token(&cid, &csec, &rt)
        .await
        .expect_err("malformed json error");
    assert!(matches!(err2, SpotifyError::InvalidResponse { .. }));
    assert_no_secrets_leaked(&format!("{err2} {err2:?}"));

    // Web API error echoing bearer token must redact it before surfacing.
    let playlist_id = SpotifyPlaylistId::new(TEST_PLAYLIST_ID).expect("playlist id");
    let err_api = client
        .get_playlist_tracks(&playlist_id)
        .await
        .expect_err("403 error");
    assert!(matches!(err_api, SpotifyError::PlaylistForbidden { .. }));
    assert_no_secrets_leaked(&format!("{err_api} {err_api:?}"));

    // Invalid redirect URL containing an auth code must never echo the code in error text.
    let (_started, _listener) = auth.begin_authorization().await.expect("begin auth");
    let err3 = auth
        .complete_pending_redirect_url(&format!("not-a-url?code={TEST_AUTH_CODE}"))
        .await
        .expect_err("invalid url");
    assert!(matches!(err3, SpotifyError::InvalidRedirectUrl(_)));
    assert_no_secrets_leaked(&format!("{err3} {err3:?}"));

    // SourceError wrapping SpotifyError also preserves redaction.
    let source = SpotifySource::new(make_settings(store), client);
    let err4 = source
        .fetch("not-a-playlist", &FetchContext::default())
        .await
        .expect_err("validation");
    assert!(matches!(err4, SourceError::Validation(_)));
    assert_no_secrets_leaked(&format!("{err4} {err4:?}"));

    api.shutdown().await;
    accounts.shutdown().await;
}

#[tokio::test]
async fn concurrent_401_playlist_fetches_trigger_single_forced_refresh_and_hold_no_db_lock() {
    let accounts = LoopbackServer::start_scripted(vec![
        MockResponse::json(200, "OK", TOKEN_REFRESH_NO_ROTATION_JSON),
        MockResponse::json(200, "OK", TOKEN_REFRESH_WITH_ROTATION_JSON),
    ])
    .await;

    let entered_api = Arc::new(Notify::new());
    let release_api = Arc::new(Notify::new());
    let api_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let api = LoopbackServer::start_with_handler(Arc::new({
        let entered_api = Arc::clone(&entered_api);
        let release_api = Arc::clone(&release_api);
        let api_calls = Arc::clone(&api_calls);
        move |req| {
            let entered_api = Arc::clone(&entered_api);
            let release_api = Arc::clone(&release_api);
            let api_calls = Arc::clone(&api_calls);
            Box::pin(async move {
                let auth_header = req
                    .headers
                    .get("authorization")
                    .cloned()
                    .unwrap_or_default();
                let call_idx = api_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if call_idx == 0 {
                    entered_api.notify_one();
                    release_api.notified().await;
                }
                if auth_header == format!("Bearer {TEST_ACCESS_2}") {
                    MockResponse::json(401, "Unauthorized", API_401_JSON)
                } else {
                    MockResponse::json(200, "OK", PLAYLIST_PAGE_2_JSON)
                }
            })
        }
    }))
    .await;

    let db = Arc::new(AppDb::open_in_memory(&[core_migrations()]).expect("open in-memory app db"));
    let settings_store = SettingsStore::new(Arc::clone(&db));
    let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets(Some(
        TEST_REFRESH_1,
    ))));
    let settings = EngineSettings::new(settings_store, store.clone());

    let http_cfg = HttpSpotifyConfig {
        accounts_base_url: accounts.base_url(),
        api_base_url: api.base_url(),
        timeout: Duration::from_secs(10),
        max_retries: 2,
    };
    let endpoint = Arc::new(HttpSpotifyTokenEndpoint::new(http_cfg.clone()).expect("endpoint"));
    let auth = Arc::new(SpotifyAuth::new(settings.clone(), endpoint));
    // Warm the access token cache with TEST_ACCESS_2 so both tasks start with the same token.
    let initial = auth.access_token().await.expect("warm token");
    assert_eq!(initial.expose(), TEST_ACCESS_2);

    let client = Arc::new(HttpSpotifyClient::new(http_cfg, Arc::clone(&auth)).expect("client"));
    let source = SpotifySource::new(settings, client);

    let s1 = source.clone();
    let t1 =
        tokio::spawn(async move { s1.fetch(TEST_PLAYLIST_ID, &FetchContext::default()).await });
    tokio::time::timeout(Duration::from_secs(5), entered_api.notified())
        .await
        .expect("first fetch entered HTTP call");

    // Prove no AppDb lock is held while the Spotify HTTP call is suspended in flight.
    db.transaction(|conn| {
        let count: i64 = conn.query_row("SELECT COUNT(*) FROM settings", [], |row| row.get(0))?;
        assert!(count >= 0);
        Ok::<(), soulsync_core::app_db::AppDbError>(())
    })
    .expect("AppDb transaction must succeed immediately while HTTP call is in flight");

    let s2 = source.clone();
    let t2 =
        tokio::spawn(async move { s2.fetch(TEST_PLAYLIST_ID, &FetchContext::default()).await });
    release_api.notify_one();

    let (r1, r2) = tokio::join!(t1, t2);
    assert_eq!(r1.expect("join 1").expect("fetch 1").len(), 1);
    assert_eq!(r2.expect("join 2").expect("fetch 2").len(), 1);

    // 1 initial token refresh + exactly 1 forced refresh shared by both 401 recoveries.
    assert_eq!(accounts.requests().len(), 2);

    api.shutdown().await;
    accounts.shutdown().await;
}

#[tokio::test]
async fn token_endpoint_redirect_to_another_origin_is_not_followed_and_never_receives_credentials()
{
    let target = LoopbackServer::start_scripted(vec![MockResponse::json(
        200,
        "OK",
        TOKEN_REFRESH_NO_ROTATION_JSON,
    )])
    .await;
    let accounts =
        LoopbackServer::start_scripted(vec![MockResponse::json(307, "Temporary Redirect", "{}")
            .with_header("Location", format!("{}/api/token", target.base_url()))])
        .await;
    let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets(Some(
        TEST_REFRESH_1,
    ))));
    let (auth, _client) = make_auth_and_client(
        Arc::clone(&store),
        &accounts.base_url(),
        &accounts.base_url(),
        1,
    );

    let err = auth
        .access_token()
        .await
        .expect_err("a redirect answer is an error");

    assert!(
        matches!(err, SpotifyError::TokenEndpointError { status: 307, .. }),
        "{err:?}"
    );
    assert_no_secrets_leaked(&format!("{err} {err:?}"));
    assert_eq!(accounts.requests().len(), 1);
    assert!(
        target.requests().is_empty(),
        "redirect target must receive no request"
    );
    accounts.shutdown().await;
    target.shutdown().await;
}

#[tokio::test]
async fn web_api_redirect_to_another_origin_is_not_followed_and_never_receives_the_bearer_token() {
    let accounts = LoopbackServer::start_scripted(vec![MockResponse::json(
        200,
        "OK",
        TOKEN_REFRESH_NO_ROTATION_JSON,
    )])
    .await;
    let target = LoopbackServer::start_scripted(vec![MockResponse::json(
        200,
        "OK",
        playlist_page_1_json(None),
    )])
    .await;
    let api = LoopbackServer::start_scripted(vec![MockResponse::json(302, "Found", "{}")
        .with_header(
            "Location",
            format!(
                "{}/v1/playlists/{TEST_PLAYLIST_ID}/items",
                target.base_url()
            ),
        )])
    .await;
    let store = Arc::new(InMemorySecretStore::with_secrets(seeded_secrets(Some(
        TEST_REFRESH_1,
    ))));
    let (_auth, client) =
        make_auth_and_client(Arc::clone(&store), &accounts.base_url(), &api.base_url(), 1);
    let playlist_id = SpotifyPlaylistId::new(TEST_PLAYLIST_ID).expect("valid id");

    let err = client
        .get_playlist_tracks(&playlist_id)
        .await
        .expect_err("a redirect answer is an error");

    assert!(
        matches!(err, SpotifyError::ApiError { status: 302, .. }),
        "{err:?}"
    );
    assert_no_secrets_leaked(&format!("{err} {err:?}"));
    assert_eq!(api.requests().len(), 1);
    assert!(
        target.requests().is_empty(),
        "redirect target must receive no request"
    );
    accounts.shutdown().await;
    api.shutdown().await;
    target.shutdown().await;
}
