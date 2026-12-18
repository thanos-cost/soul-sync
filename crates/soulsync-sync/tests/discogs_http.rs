//! Recorded-response loopback HTTP and SQLite tracklist cache test suite for Discogs.
//!
//! Every test binds an in-process HTTP/1.1 mock server on `127.0.0.1:0` (ephemeral free port) and
//! serves synthetic scrubbed payloads derived from the
//! documented Discogs API. Zero live Discogs requests are made and zero real tokens are used.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use soulsync_core::app_db::AppDb;
use soulsync_core::core_migrations;
use soulsync_core::secrets::{InMemorySecretStore, SecretValue};
use soulsync_core::settings::SettingsStore;
use soulsync_sync::discogs::{
    DiscogsClient, DiscogsError, DiscogsTrack, DiscogsTracklistService, HttpDiscogsClient,
    HttpDiscogsConfig, DISCOGS_USER_AGENT,
};
use soulsync_sync::migrations::sync_migrations;
use soulsync_sync::settings::EngineSettings;
use soulsync_sync::songs::{NewSong, SearchMode, SongId, SongStore, SourceType};
use soulsync_sync::sources::{DiscogsListType, DiscogsSource, FetchContext};
use soulsync_test_support::capture_tracing_async;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

const TEST_TOKEN: &str = "TEST_DISCOGS_PERSONAL_TOKEN_DO_NOT_LEAK_93";

// ---------------------------------------------------------------------------
// Recorded scrubbed Discogs v2.0 JSON fixtures
// ---------------------------------------------------------------------------

const COLLECTION_PAGE_1_JSON: &str = r#"{
  "pagination": {
    "page": 1,
    "pages": 2,
    "per_page": 100,
    "items": 3,
    "urls": {
      "next": "https://api.discogs.com/users/sample_collector/collection/folders/0/releases?page=2&per_page=100",
      "last": "https://api.discogs.com/users/sample_collector/collection/folders/0/releases?page=2&per_page=100"
    }
  },
  "releases": [
    {
      "id": 100001,
      "instance_id": 500001,
      "folder_id": 1,
      "rating": 0,
      "date_added": "2026-01-10T10:00:00-08:00",
      "basic_information": {
        "id": 100001,
        "title": "Sample Ambient Works",
        "year": 2024,
        "status": "Accepted",
        "artists": [
          { "id": 1001, "name": "Example Producer (2)", "join": "&" },
          { "id": 1002, "name": "Collaborator (14)", "join": "" }
        ]
      }
    },
    {
      "id": 100002,
      "instance_id": 500002,
      "folder_id": 1,
      "status": "Deleted",
      "locked": true,
      "basic_information": {
        "id": 100002,
        "title": "[Deleted]",
        "artists": [
          { "id": 1003, "name": "Removed Artist" }
        ]
      }
    }
  ]
}"#;

const COLLECTION_PAGE_2_JSON: &str = r#"{
  "pagination": {
    "page": 2,
    "pages": 2,
    "per_page": 100,
    "items": 3,
    "urls": {}
  },
  "releases": [
    {
      "id": 100003,
      "instance_id": 500003,
      "folder_id": 1,
      "basic_information": {
        "id": 100003,
        "title": "Music Has The Right To Children",
        "year": 1998,
        "status": "Accepted",
        "artists": [
          { "id": 1004, "name": "Boards of Canada*" }
        ]
      }
    }
  ]
}"#;

const WANTLIST_PAGE_1_JSON: &str = r#"{
  "pagination": {
    "page": 1,
    "pages": 1,
    "per_page": 100,
    "items": 1,
    "urls": {}
  },
  "wants": [
    {
      "id": 200001,
      "rating": 4,
      "notes": "",
      "notes_public": false,
      "resource_url": "https://api.discogs.com/users/sample_collector/wants/200001",
      "basic_information": {
        "id": 200001,
        "title": "Sample Wantlist LP",
        "year": 2025,
        "artists": [
          { "id": 2001, "name": "Sample Duo (3)" }
        ]
      }
    }
  ]
}"#;

const RELEASE_100001_JSON: &str = r#"{
  "id": 100001,
  "status": "Accepted",
  "title": "Sample Ambient Works",
  "year": 2024,
  "artists": [
    { "id": 1001, "name": "Example Producer (2)" }
  ],
  "tracklist": [
    {
      "position": "",
      "type_": "heading",
      "title": "Side A",
      "duration": ""
    },
    {
      "position": "A1",
      "type_": "track",
      "title": "Opening Pulse",
      "duration": "4:32"
    },
    {
      "position": "A2",
      "type_": "track",
      "title": "Night Drift",
      "duration": "5:18"
    },
    {
      "position": "",
      "type_": "index",
      "title": "Closing Suite",
      "duration": "8:10",
      "sub_tracks": [
        {
          "position": "B1a",
          "type_": "track",
          "title": "Part I",
          "duration": "4:00"
        },
        {
          "position": "B1b",
          "type_": "track",
          "title": "Part II",
          "duration": "4:10"
        }
      ]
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
    received_at: Instant,
}

#[derive(Clone)]
struct MockResponse {
    status: u16,
    reason: &'static str,
    headers: Vec<(String, String)>,
    body: String,
    delay: Duration,
    gate: Option<(Arc<Notify>, Arc<Notify>)>,
}

impl MockResponse {
    fn json(status: u16, body: impl Into<String>) -> Self {
        let reason = match status {
            200 => "OK",
            401 => "Unauthorized",
            403 => "Forbidden",
            404 => "Not Found",
            422 => "Unprocessable Entity",
            429 => "Too Many Requests",
            500 => "Internal Server Error",
            503 => "Service Unavailable",
            _ => "Status",
        };
        Self {
            status,
            reason,
            headers: vec![("Content-Type".to_string(), "application/json".to_string())],
            body: body.into(),
            delay: Duration::ZERO,
            gate: None,
        }
    }

    fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    fn with_delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    fn with_gate(mut self, entered: Arc<Notify>, release: Arc<Notify>) -> Self {
        self.gate = Some((entered, release));
        self
    }
}

type ResponseFn = Arc<
    dyn Fn(&RecordedRequest) -> Pin<Box<dyn Future<Output = MockResponse> + Send>> + Send + Sync,
>;

struct LoopbackServer {
    base_url: String,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    handle: tokio::task::JoinHandle<()>,
}

impl LoopbackServer {
    async fn start_queue(responses: Vec<MockResponse>) -> Self {
        let queue = Arc::new(Mutex::new(VecDeque::from(responses)));
        Self::start_handler(Arc::new(move |_req| {
            let queue = Arc::clone(&queue);
            Box::pin(async move {
                let next = queue.lock().expect("queue lock").pop_front();
                next.unwrap_or_else(|| {
                    MockResponse::json(500, r#"{"message":"unexpected extra request"}"#)
                })
            })
        }))
        .await
    }

    async fn start_handler(handler: ResponseFn) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback 127.0.0.1:0");
        let addr = listener.local_addr().expect("local addr");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let requests_clone = Arc::clone(&requests);

        let handle = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let handler = Arc::clone(&handler);
                let requests = Arc::clone(&requests_clone);
                tokio::spawn(async move {
                    handle_connection(stream, handler, requests).await;
                });
            }
        });

        Self {
            base_url: format!("http://127.0.0.1:{}", addr.port()),
            requests,
            handle,
        }
    }

    fn recorded_requests(&self) -> Vec<RecordedRequest> {
        self.requests.lock().expect("requests lock").clone()
    }
}

impl Drop for LoopbackServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn handle_connection(
    mut stream: TcpStream,
    handler: ResponseFn,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
) {
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 2048];
    let header_end = loop {
        match stream.read(&mut chunk).await {
            Ok(0) => return,
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = find_header_end(&buf) {
                    break pos;
                }
            }
            Err(_) => return,
        }
    };

    let header_text = String::from_utf8_lossy(&buf[..header_end]);
    let mut lines = header_text.split("\r\n");
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let target = parts.next().unwrap_or("").to_string();
    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }

    let recorded = RecordedRequest {
        method,
        target,
        headers,
        received_at: Instant::now(),
    };
    requests
        .lock()
        .expect("requests lock")
        .push(recorded.clone());

    let response = handler(&recorded).await;
    if let Some((entered, release)) = response.gate {
        entered.notify_one();
        release.notified().await;
    }
    if !response.delay.is_zero() {
        tokio::time::sleep(response.delay).await;
    }

    let mut raw = format!(
        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
        response.status,
        response.reason,
        response.body.len()
    );
    for (name, value) in &response.headers {
        raw.push_str(&format!("{name}: {value}\r\n"));
    }
    raw.push_str("\r\n");
    raw.push_str(&response.body);

    let _ = stream.write_all(raw.as_bytes()).await;
    let _ = stream.shutdown().await;
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn make_settings(
    token: Option<&str>,
) -> (tempfile::TempDir, Arc<AppDb>, SongStore, EngineSettings) {
    let dir = tempdir().expect("temp dir");
    let db_path = dir.path().join("app.db");
    let db = Arc::new(
        AppDb::open(&db_path, &[core_migrations(), sync_migrations()]).expect("open temp AppDb"),
    );
    let song_store = SongStore::new(Arc::clone(&db));
    let settings_store = SettingsStore::new(Arc::clone(&db));
    let secrets = Arc::new(InMemorySecretStore::new());
    let settings = EngineSettings::new(settings_store, secrets);
    if let Some(raw) = token {
        settings
            .set_discogs_token(Some(raw))
            .expect("store discogs token");
    }
    (dir, db, song_store, settings)
}

fn make_client(base_url: &str) -> HttpDiscogsClient {
    HttpDiscogsClient::new(HttpDiscogsConfig {
        base_url: base_url.to_string(),
        ..HttpDiscogsConfig::default()
    })
    .expect("build HttpDiscogsClient")
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn collection_and_wantlist_pagination_headers_filtering_and_artist_cleaning() {
    let server = LoopbackServer::start_queue(vec![
        MockResponse::json(200, COLLECTION_PAGE_1_JSON)
            .with_header("X-Discogs-Ratelimit", "60")
            .with_header("X-Discogs-Ratelimit-Used", "1")
            .with_header("X-Discogs-Ratelimit-Remaining", "59"),
        MockResponse::json(200, COLLECTION_PAGE_2_JSON)
            .with_header("X-Discogs-Ratelimit", "60")
            .with_header("X-Discogs-Ratelimit-Used", "2")
            .with_header("X-Discogs-Ratelimit-Remaining", "58"),
        MockResponse::json(200, WANTLIST_PAGE_1_JSON)
            .with_header("X-Discogs-Ratelimit", "60")
            .with_header("X-Discogs-Ratelimit-Used", "3")
            .with_header("X-Discogs-Ratelimit-Remaining", "57"),
    ])
    .await;

    let (_dir, _db, _song_store, settings) = make_settings(Some(TEST_TOKEN));
    let client = Arc::new(make_client(&server.base_url));
    let source = DiscogsSource::new(settings, Arc::clone(&client) as Arc<dyn DiscogsClient>);

    let collection_entries = source
        .fetch(
            "sample_collector",
            DiscogsListType::Collection,
            &FetchContext::default(),
        )
        .await
        .expect("fetch collection");

    assert_eq!(collection_entries.len(), 2);
    assert_eq!(collection_entries[0].source_id.as_str(), "dc:100001");
    assert_eq!(collection_entries[0].source_type, SourceType::Discogs);
    assert_eq!(collection_entries[0].search_mode, SearchMode::Album);
    assert_eq!(
        collection_entries[0].artist,
        "Example Producer, Collaborator"
    );
    assert_eq!(collection_entries[0].title, "Sample Ambient Works");
    assert_eq!(
        collection_entries[0].raw_title,
        "Example Producer, Collaborator - Sample Ambient Works"
    );
    assert_eq!(collection_entries[0].version, None);

    assert_eq!(collection_entries[1].source_id.as_str(), "dc:100003");
    assert_eq!(collection_entries[1].artist, "Boards of Canada*");
    assert_eq!(
        collection_entries[1].title,
        "Music Has The Right To Children"
    );

    let wantlist_entries = source
        .fetch(
            "sample_collector",
            DiscogsListType::Wantlist,
            &FetchContext::default(),
        )
        .await
        .expect("fetch wantlist");

    assert_eq!(wantlist_entries.len(), 1);
    assert_eq!(wantlist_entries[0].source_id.as_str(), "dc:200001");
    assert_eq!(wantlist_entries[0].artist, "Sample Duo");
    assert_eq!(wantlist_entries[0].title, "Sample Wantlist LP");

    let recorded = server.recorded_requests();
    assert_eq!(recorded.len(), 3);
    assert_eq!(
        recorded[0].target,
        "/users/sample_collector/collection/folders/0/releases?page=1&per_page=100"
    );
    assert_eq!(
        recorded[1].target,
        "/users/sample_collector/collection/folders/0/releases?page=2&per_page=100"
    );
    assert_eq!(
        recorded[2].target,
        "/users/sample_collector/wants?page=1&per_page=100"
    );

    let expected_auth = format!("Discogs token={TEST_TOKEN}");
    for req in &recorded {
        assert_eq!(req.method, "GET");
        assert_eq!(
            req.headers.get("authorization").map(String::as_str),
            Some(expected_auth.as_str())
        );
        assert_eq!(
            req.headers.get("user-agent").map(String::as_str),
            Some(DISCOGS_USER_AGENT)
        );
        assert!(
            !req.target.contains(TEST_TOKEN) && !req.target.contains("token="),
            "Discogs token must never appear in request URL: {}",
            req.target
        );
    }

    let client_debug = format!("{client:?}");
    assert!(!client_debug.contains(TEST_TOKEN));
}

#[tokio::test]
async fn path_segments_are_rfc3986_percent_encoded() {
    let server = LoopbackServer::start_queue(vec![
        MockResponse::json(200, WANTLIST_PAGE_1_JSON),
        MockResponse::json(200, RELEASE_100001_JSON),
    ])
    .await;

    let token = SecretValue::new(TEST_TOKEN).expect("token");
    let client = make_client(&server.base_url);

    let _ = client
        .get_wantlist_releases_page(&token, "crate digger/a?b#c%20", 1)
        .await
        .expect("encoded wantlist request");
    let _ = client
        .get_release(&token, "100001/../admin?x=1")
        .await
        .expect("encoded release request");

    let recorded = server.recorded_requests();
    assert_eq!(recorded.len(), 2);
    assert_eq!(
        recorded[0].target,
        "/users/crate%20digger%2Fa%3Fb%23c%2520/wants?page=1&per_page=100"
    );
    assert_eq!(recorded[1].target, "/releases/100001%2F..%2Fadmin%3Fx%3D1");
}

#[tokio::test]
async fn tolerant_parsing_of_unconfirmed_unavailable_and_locked_shapes_and_python_filter_cases() {
    let mixed_payload = r#"{
      "pagination": { "page": 1, "pages": 1, "per_page": 100, "items": 12, "urls": {} },
      "wants": [
        {
          "id": 101,
          "basic_information": {
            "id": 101,
            "title": "Selected Ambient Works 85-92",
            "artists": [{ "name": "Aphex Twin (2)" }],
            "status": "Accepted"
          }
        },
        {
          "id": 102,
          "status": "Deleted",
          "basic_information": {
            "id": 102,
            "title": "Ghost Release",
            "artists": [{ "name": "Someone" }]
          }
        },
        {
          "id": 103,
          "locked": true,
          "basic_information": {
            "id": 103,
            "title": "Locked Release",
            "artists": [{ "name": "Locked" }]
          }
        },
        {
          "id": 104,
          "basic_information": {
            "id": 104,
            "title": "[Deleted]",
            "artists": [{ "name": "Unknown" }]
          }
        },
        {
          "id": 105,
          "unavailable": "true",
          "locked": 1,
          "basic_information": {
            "id": 105,
            "title": "Non-Bool Unconfirmed Keys Survive",
            "unavailable": ["yes"],
            "locked": { "flag": true },
            "artists": [null, "bad-artist", { "name": "Resilient Artist (4)" }]
          }
        },
        {
          "id": 106,
          "unavailable": false,
          "locked": null,
          "basic_information": {
            "id": 106,
            "title": "Explicit False And Null Survive",
            "unavailable": null,
            "locked": false,
            "artists": [{ "name": "Valid Artist" }]
          }
        },
        {
          "id": 107,
          "basic_information": {
            "id": 107,
            "title": "Inner Unavailable Flag Skipped",
            "unavailable": true,
            "artists": [{ "name": "Hidden" }]
          }
        },
        {
          "id": 108,
          "basic_information": {
            "id": 108,
            "title": "Inner Locked Flag Skipped",
            "locked": true,
            "artists": [{ "name": "Hidden" }]
          }
        },
        null,
        "broken-item-string",
        { "id": 109, "basic_information": "not-an-object" },
        { "id": 110, "basic_information": null }
      ]
    }"#;

    let server = LoopbackServer::start_queue(vec![MockResponse::json(200, mixed_payload)]).await;
    let (_dir, _db, _song_store, settings) = make_settings(Some(TEST_TOKEN));
    let client = Arc::new(make_client(&server.base_url));
    let source = DiscogsSource::new(settings, client);

    let entries = source
        .fetch(
            "crate_digger",
            DiscogsListType::Wantlist,
            &FetchContext::default(),
        )
        .await
        .expect("tolerant wantlist fetch");

    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0].source_id.as_str(), "dc:101");
    assert_eq!(entries[0].artist, "Aphex Twin");
    assert_eq!(entries[0].title, "Selected Ambient Works 85-92");
    assert_eq!(entries[0].search_mode, SearchMode::Album);

    assert_eq!(entries[1].source_id.as_str(), "dc:105");
    assert_eq!(entries[1].artist, "Resilient Artist");
    assert_eq!(entries[1].title, "Non-Bool Unconfirmed Keys Survive");

    assert_eq!(entries[2].source_id.as_str(), "dc:106");
    assert_eq!(entries[2].artist, "Valid Artist");
    assert_eq!(entries[2].title, "Explicit False And Null Survive");
}

#[tokio::test]
async fn rate_limit_429_retry_after_and_proactive_remaining_pacing_and_bounded_exhaustion() {
    // 1. 429 with Retry-After: 1 followed by 200 OK succeeds after bounded wait.
    let retry_server = LoopbackServer::start_queue(vec![
        MockResponse::json(429, r#"{"message":"You are making requests too quickly."}"#)
            .with_header("Retry-After", "1")
            .with_header("X-Discogs-Ratelimit", "60")
            .with_header("X-Discogs-Ratelimit-Used", "60")
            .with_header("X-Discogs-Ratelimit-Remaining", "0"),
        MockResponse::json(200, RELEASE_100001_JSON)
            .with_header("X-Discogs-Ratelimit", "60")
            .with_header("X-Discogs-Ratelimit-Used", "59")
            .with_header("X-Discogs-Ratelimit-Remaining", "1"),
        MockResponse::json(200, RELEASE_100001_JSON)
            .with_header("X-Discogs-Ratelimit", "60")
            .with_header("X-Discogs-Ratelimit-Used", "58")
            .with_header("X-Discogs-Ratelimit-Remaining", "2"),
    ])
    .await;

    let token = SecretValue::new(TEST_TOKEN).expect("token");
    let client = HttpDiscogsClient::new(HttpDiscogsConfig {
        base_url: retry_server.base_url.clone(),
        max_retries: 2,
        ..HttpDiscogsConfig::default()
    })
    .expect("client");

    let first_start = Instant::now();
    let release = client
        .get_release(&token, "100001")
        .await
        .expect("429 retry succeeds");
    assert_eq!(release.id, 100001);
    assert!(
        first_start.elapsed() >= Duration::from_millis(850),
        "expected Retry-After wait of ~1s, got {:?}",
        first_start.elapsed()
    );

    // Second request observes proactive pacing from X-Discogs-Ratelimit-Remaining: 1.
    let pace_start = Instant::now();
    let _ = client
        .get_release(&token, "100001")
        .await
        .expect("paced follow-up succeeds");
    assert!(
        pace_start.elapsed() >= Duration::from_millis(850),
        "expected proactive pacing when remaining <= 1, got {:?}",
        pace_start.elapsed()
    );
    let retry_requests = retry_server.recorded_requests();
    assert_eq!(retry_requests.len(), 3);
    assert!(
        retry_requests[2]
            .received_at
            .duration_since(retry_requests[1].received_at)
            >= Duration::from_millis(850),
        "server should observe paced interval after remaining=1"
    );

    // 2. Persistent 429 with Retry-After: 0 stops after 1 + max_retries (never endless retry).
    let exhaust_server = LoopbackServer::start_queue(vec![
        MockResponse::json(429, r#"{"message":"Still rate limited"}"#)
            .with_header("Retry-After", "0"),
        MockResponse::json(429, r#"{"message":"Still rate limited"}"#)
            .with_header("Retry-After", "0"),
        MockResponse::json(429, r#"{"message":"Still rate limited"}"#)
            .with_header("Retry-After", "0"),
    ])
    .await;
    let exhaust_client = HttpDiscogsClient::new(HttpDiscogsConfig {
        base_url: exhaust_server.base_url.clone(),
        max_retries: 2,
        ..HttpDiscogsConfig::default()
    })
    .expect("client");
    let err = exhaust_client
        .get_release(&token, "100001")
        .await
        .expect_err("exhausted 429 must return RateLimited");
    assert_eq!(exhaust_server.recorded_requests().len(), 3);
    assert!(matches!(
        err,
        DiscogsError::RateLimited {
            retry_after_secs: Some(0),
            ..
        }
    ));

    // 3. 429 with excessive Retry-After (> max bound) fails fast with typed RateLimited error.
    let huge_retry_server = LoopbackServer::start_queue(vec![MockResponse::json(
        429,
        r#"{"message":"Try tomorrow"}"#,
    )
    .with_header("Retry-After", "3600")])
    .await;
    let huge_client = make_client(&huge_retry_server.base_url);
    let fast_start = Instant::now();
    let err = huge_client
        .get_release(&token, "100001")
        .await
        .expect_err("oversized Retry-After fails bounded");
    assert!(fast_start.elapsed() < Duration::from_secs(2));
    assert_eq!(huge_retry_server.recorded_requests().len(), 1);
    assert!(matches!(
        err,
        DiscogsError::RateLimited {
            retry_after_secs: Some(3600),
            ..
        }
    ));

    // 4. 429 with non-integer Retry-After falls back to bounded exponential backoff and stops
    //    after max_retries; transient 503 recovers on retry.
    let no_retry_after_server = LoopbackServer::start_queue(vec![
        MockResponse::json(429, r#"{"message":"No integer retry-after header"}"#)
            .with_header("Retry-After", "Wed, 21 Oct 2026 07:28:00 GMT"),
        MockResponse::json(429, r#"{"message":"Still rate limited"}"#),
        MockResponse::json(503, r#"{"message":"Transient upstream error"}"#),
        MockResponse::json(200, RELEASE_100001_JSON),
    ])
    .await;
    let backoff_client = HttpDiscogsClient::new(HttpDiscogsConfig {
        base_url: no_retry_after_server.base_url.clone(),
        max_retries: 1,
        ..HttpDiscogsConfig::default()
    })
    .expect("client");
    let backoff_start = Instant::now();
    let err = backoff_client
        .get_release(&token, "100001")
        .await
        .expect_err("429 without integer Retry-After exhausts");
    assert!(backoff_start.elapsed() >= Duration::from_millis(850));
    assert!(matches!(
        err,
        DiscogsError::RateLimited {
            retry_after_secs: None,
            ..
        }
    ));

    let recovered = backoff_client
        .get_release(&token, "100001")
        .await
        .expect("transient 503 recovers on retry");
    assert_eq!(recovered.id, 100001);
    assert_eq!(no_retry_after_server.recorded_requests().len(), 4);
}

#[tokio::test]
async fn timeout_401_403_404_422_500_and_malformed_json_map_to_typed_errors_with_zero_token_leakage(
) {
    let token = SecretValue::new(TEST_TOKEN).expect("token");

    let ((), captured_logs) = capture_tracing_async(async {
        // Timeout
        let timeout_server =
            LoopbackServer::start_queue(vec![
                MockResponse::json(200, RELEASE_100001_JSON).with_delay(Duration::from_millis(500))
            ])
            .await;
        let timeout_client = HttpDiscogsClient::new(HttpDiscogsConfig {
            base_url: timeout_server.base_url.clone(),
            release_timeout: Duration::from_millis(120),
            max_retries: 2,
            ..HttpDiscogsConfig::default()
        })
        .expect("timeout client");
        let timeout_err = timeout_client
            .get_release(&token, "100001")
            .await
            .expect_err("slow response times out");
        assert!(
            matches!(timeout_err, DiscogsError::Timeout(_)),
            "expected Timeout, got {timeout_err:?}"
        );
        assert_no_token(&timeout_err);

        // 401 Unauthorized (server even tries echoing token in error body -> must be redacted!)
        let auth_body = format!(r#"{{"message":"Rejected token {TEST_TOKEN}"}}"#);
        let status_server = LoopbackServer::start_queue(vec![
            MockResponse::json(401, auth_body),
            MockResponse::json(403, r#"{"message":"Private collection"}"#),
            MockResponse::json(404, r#"{"message":"Release not found."}"#),
            MockResponse::json(422, r#"{"message":"Invalid parameter"}"#),
            MockResponse::json(200, "{not valid json"),
            MockResponse::json(200, r#"{}"#),
            MockResponse::json(500, r#"{"message":"Upstream outage"}"#),
        ])
        .await;
        let client = HttpDiscogsClient::new(HttpDiscogsConfig {
            base_url: status_server.base_url.clone(),
            max_retries: 0,
            ..HttpDiscogsConfig::default()
        })
        .expect("client");

        let err_401 = client.get_release(&token, "100001").await.expect_err("401");
        assert!(matches!(err_401, DiscogsError::Unauthorized { .. }));
        assert_no_token(&err_401);

        let err_403 = client
            .get_collection_releases_page(&token, "private_user", 1)
            .await
            .expect_err("403");
        assert!(matches!(err_403, DiscogsError::Forbidden { .. }));
        assert_no_token(&err_403);

        let err_404 = client.get_release(&token, "999999").await.expect_err("404");
        assert!(matches!(err_404, DiscogsError::NotFound { .. }));
        assert_no_token(&err_404);

        let err_422 = client
            .get_wantlist_releases_page(&token, "user", 1)
            .await
            .expect_err("422");
        assert!(matches!(err_422, DiscogsError::InvalidRequest { .. }));
        assert_no_token(&err_422);

        let err_bad_json = client
            .get_release(&token, "100001")
            .await
            .expect_err("malformed json");
        assert!(matches!(err_bad_json, DiscogsError::InvalidResponse { .. }));
        assert_no_token(&err_bad_json);

        let err_missing_fields = client
            .get_collection_releases_page(&token, "user", 1)
            .await
            .expect_err("missing required fields");
        assert!(matches!(
            err_missing_fields,
            DiscogsError::InvalidResponse { .. }
        ));
        assert_no_token(&err_missing_fields);

        let err_500 = client.get_release(&token, "100001").await.expect_err("500");
        assert!(matches!(
            err_500,
            DiscogsError::ApiError { status: 500, .. }
        ));
        assert_no_token(&err_500);

        // Non-retryable 401/403/404/422 and 200 parse errors each executed exactly once.
        assert_eq!(status_server.recorded_requests().len(), 7);
    })
    .await;

    // Verify events were actually captured (not dropped by Interest::never() poisoning) and
    // that no captured tracing log line leaked the token.
    assert!(
        !captured_logs.is_empty(),
        "expected tracing events to be captured during Discogs HTTP error test"
    );
    for line in &captured_logs {
        assert!(
            !line.contains(TEST_TOKEN),
            "tracing log line leaked Discogs token: {line}"
        );
    }
}

#[tokio::test]
async fn loopback_pagination_terminates_when_server_repeats_page_with_wrong_pages_count() {
    let repeating_payload = r#"{
      "pagination": { "page": 1, "pages": 500, "per_page": 100, "items": 50000, "urls": {} },
      "releases": [
        {
          "id": 300001,
          "basic_information": {
            "id": 300001,
            "title": "Repeating Page Album",
            "artists": [{ "name": "Loop Artist (2)" }]
          }
        }
      ]
    }"#;

    let server = LoopbackServer::start_handler(Arc::new(move |_req| {
        Box::pin(async move { MockResponse::json(200, repeating_payload) })
    }))
    .await;

    let (_dir, _db, _song_store, settings) = make_settings(Some(TEST_TOKEN));
    let client = Arc::new(make_client(&server.base_url));
    let source = DiscogsSource::new(settings, client);

    let entries = source
        .fetch(
            "loop_user",
            DiscogsListType::Collection,
            &FetchContext::default(),
        )
        .await
        .expect("repeating page terminates cleanly");

    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].source_id.as_str(), "dc:300001");
    assert_eq!(entries[0].artist, "Loop Artist");
    assert_eq!(server.recorded_requests().len(), 2);
}

#[tokio::test]
async fn tracklist_service_over_loopback_http_caches_in_appdb_without_holding_locks_and_survives_failure(
) {
    let entered = Arc::new(Notify::new());
    let release_gate = Arc::new(Notify::new());
    let server = LoopbackServer::start_queue(vec![
        // First attempt fails with 500 -> must NOT cache empty tracklist.
        MockResponse::json(500, r#"{"message":"Temporary Discogs failure"}"#),
        // Second attempt pauses in-flight so we can prove AppDb is unlocked, then returns tracklist.
        MockResponse::json(200, RELEASE_100001_JSON)
            .with_gate(Arc::clone(&entered), Arc::clone(&release_gate)),
    ])
    .await;

    let (_dir, _db, song_store, settings) = make_settings(Some(TEST_TOKEN));
    let song_id = SongId::new("dc:100001").expect("song id");
    song_store
        .add_songs(
            &[NewSong {
                source_id: song_id.clone(),
                source_type: SourceType::Discogs,
                search_mode: SearchMode::Album,
                raw_title: "Example Producer - Sample Ambient Works".to_string(),
                artist: "Example Producer".to_string(),
                title: "Sample Ambient Works".to_string(),
                version: None,
                source_table_id: None,
            }],
            None,
        )
        .expect("insert discogs song");

    let client = Arc::new(
        HttpDiscogsClient::new(HttpDiscogsConfig {
            base_url: server.base_url.clone(),
            max_retries: 0,
            ..HttpDiscogsConfig::default()
        })
        .expect("client"),
    );
    let service = DiscogsTracklistService::new(song_store.clone(), settings, client);

    // First call hits HTTP 500 and must leave tracklist_json unset.
    let first_err = service
        .get_tracklist(&song_id)
        .await
        .expect_err("first call fails on HTTP 500");
    assert!(matches!(
        first_err,
        DiscogsError::ApiError { status: 500, .. }
    ));
    assert_eq!(
        song_store
            .get_song(&song_id)
            .expect("read song")
            .expect("song exists")
            .tracklist_json,
        None
    );

    // Second call suspends inside HTTP GET /releases/100001; prove AppDb read + write succeed
    // concurrently while the network call is in flight.
    let fetch_task = {
        let service = service.clone();
        let song_id = song_id.clone();
        tokio::spawn(async move { service.get_tracklist(&song_id).await })
    };

    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .expect("HTTP request reached loopback server");

    let store_bg = song_store.clone();
    let song_id_bg = song_id.clone();
    tokio::time::timeout(
        Duration::from_millis(500),
        tokio::task::spawn_blocking(move || {
            store_bg
                .add_songs(
                    &[NewSong {
                        source_id: SongId::new("dc:999001").expect("sibling id"),
                        source_type: SourceType::Discogs,
                        search_mode: SearchMode::Album,
                        raw_title: "Sibling - Record".to_string(),
                        artist: "Sibling".to_string(),
                        title: "Record".to_string(),
                        version: None,
                        source_table_id: None,
                    }],
                    None,
                )
                .expect("AppDb write succeeds while HTTP call is in flight");
            assert!(store_bg
                .get_song(&song_id_bg)
                .expect("AppDb read succeeds while HTTP call is in flight")
                .is_some());
        }),
    )
    .await
    .expect("AppDb was not locked during HTTP request")
    .expect("blocking task joined");

    release_gate.notify_one();
    let fetched = fetch_task
        .await
        .expect("task joined")
        .expect("second call succeeds");

    assert_eq!(fetched.artist, "Example Producer");
    assert_eq!(
        fetched.tracks,
        vec![
            DiscogsTrack {
                position: "A1".to_string(),
                title: "Opening Pulse".to_string(),
                duration: "4:32".to_string(),
            },
            DiscogsTrack {
                position: "A2".to_string(),
                title: "Night Drift".to_string(),
                duration: "5:18".to_string(),
            },
        ]
    );
    assert_eq!(server.recorded_requests().len(), 2);

    // Third call hits SQLite cache and makes ZERO HTTP requests.
    let cached = service
        .get_tracklist(&song_id)
        .await
        .expect("cached tracklist");
    assert_eq!(cached, fetched);
    assert_eq!(server.recorded_requests().len(), 2);
}

fn assert_no_token(err: &DiscogsError) {
    let display = err.to_string();
    let debug = format!("{err:?}");
    assert!(
        !display.contains(TEST_TOKEN),
        "DiscogsError Display leaked token: {display}"
    );
    assert!(
        !debug.contains(TEST_TOKEN),
        "DiscogsError Debug leaked token: {debug}"
    );
}

#[tokio::test]
async fn redirect_to_another_origin_is_not_followed_and_never_receives_the_token() {
    let target =
        LoopbackServer::start_queue(vec![MockResponse::json(200, COLLECTION_PAGE_1_JSON)]).await;
    let origin = LoopbackServer::start_queue(vec![MockResponse::json(302, "{}").with_header(
        "Location",
        format!(
            "{}/users/sample_collector/collection/folders/0/releases",
            target.base_url
        ),
    )])
    .await;

    let client = make_client(&origin.base_url);
    let token = SecretValue::new(TEST_TOKEN).expect("non-blank token");
    let err = client
        .get_collection_releases_page(&token, "sample_collector", 1)
        .await
        .expect_err("a redirect answer is an error");

    assert!(
        matches!(err, DiscogsError::ApiError { status: 302, .. }),
        "{err:?}"
    );
    assert_no_token(&err);
    assert_eq!(origin.recorded_requests().len(), 1);
    assert!(
        target.recorded_requests().is_empty(),
        "redirect target must receive no request"
    );
}
