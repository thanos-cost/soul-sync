//! Recorded-response loopback HTTP test suite for `HttpSlskd` against slskd 0.26.2 payloads.
//!
//! Every test binds an in-process HTTP/1.1 mock server on `127.0.0.1:0` (ephemeral free port).
//! No test starts slskd, contacts Soulseek, or touches port 5030.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::num::NonZeroU64;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use soulsync_sync::settings::SlskdApiKey;
use soulsync_sync::slskd::{
    EnqueueFileRequest, HttpSlskd, HttpSlskdConfig, PeerUsername, RemoteDirectory, RemotePath,
    SearchId, SearchOptions, Slskd, SlskdError, TransferCategory, TransferId, UnavailableReason,
    BROWSE_TIMEOUT,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Notify};

const TEST_API_KEY: &str = "test-slskd-api-key-0123456789abcdef0123456789";

// ---------------------------------------------------------------------------
// Recorded 0.26.2 JSON fixtures
// ---------------------------------------------------------------------------

const SERVER_LOGGED_IN_JSON: &str = r#"{
  "address": "vps.slsknet.org",
  "ipEndPoint": "208.76.170.59:2271",
  "state": "Connected, LoggedIn",
  "isConnected": true,
  "isConnecting": false,
  "isLoggedIn": true,
  "isLoggingIn": false,
  "isTransitioning": false
}"#;

const SERVER_DISCONNECTED_JSON: &str = r#"{
  "state": "Disconnected",
  "isConnected": false,
  "isConnecting": false,
  "isLoggedIn": false,
  "isLoggingIn": false,
  "isTransitioning": false
}"#;

const SEARCH_CREATED_JSON: &str = r#"{
  "fileCount": 0,
  "id": "b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301",
  "isComplete": false,
  "lockedFileCount": 0,
  "responseCount": 0,
  "responses": [],
  "searchText": "Radiohead Creep",
  "startedAt": "2026-12-07T01:00:00.1234567Z",
  "state": "Queued",
  "token": 42
}"#;

const SEARCH_IN_PROGRESS_JSON: &str = r#"{
  "fileCount": 3,
  "id": "b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301",
  "isComplete": false,
  "lockedFileCount": 1,
  "responseCount": 1,
  "responses": [],
  "searchText": "Radiohead Creep",
  "startedAt": "2026-12-07T01:00:00.1234567Z",
  "state": "InProgress",
  "token": 42
}"#;

/// Simulates the slskd 0.26.2 `SearchService.cs:278-285` finalization race window where
/// `isComplete` is already `true` while `endedAt` and `ResponsesJson` are not committed yet.
const SEARCH_COMPLETE_WITHOUT_ENDED_AT_JSON: &str = r#"{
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
}"#;

const SEARCH_FINALIZED_JSON: &str = r#"{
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
}"#;

const SEARCH_CANCELLED_FINALIZED_JSON: &str = r#"{
  "endedAt": "2026-12-07T01:00:05.0000000Z",
  "fileCount": 2,
  "id": "b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301",
  "isComplete": true,
  "lockedFileCount": 0,
  "responseCount": 1,
  "responses": [],
  "searchText": "Radiohead Creep",
  "startedAt": "2026-12-07T01:00:00.1234567Z",
  "state": "Completed, Cancelled",
  "token": 42
}"#;

const SEARCH_RESPONSES_JSON: &str = r#"[
  {
    "fileCount": 2,
    "files": [
      {
        "bitDepth": 16,
        "code": 1,
        "extension": "",
        "filename": "@@peer1\\Music\\Radiohead\\Pablo Honey\\02 - Creep.flac",
        "length": 238,
        "sampleRate": 44100,
        "size": 28412345,
        "isLocked": false
      },
      {
        "bitRate": 320,
        "code": 1,
        "extension": "mp3",
        "filename": "@@peer1\\Music\\Radiohead\\Pablo Honey\\02 - Creep.mp3",
        "isVariableBitRate": false,
        "length": 238,
        "size": 9543210,
        "isLocked": false
      }
    ],
    "hasFreeUploadSlot": true,
    "lockedFileCount": 1,
    "lockedFiles": [
      {
        "code": 1,
        "extension": "flac",
        "filename": "@@peer1\\Private\\Radiohead - Creep (Live).flac",
        "size": 31200000,
        "isLocked": false
      }
    ],
    "queueLength": 0,
    "token": 42,
    "uploadSpeed": 1250000,
    "username": "peer one"
  }
]"#;

const BROWSE_RESPONSE_JSON: &str = r#"{
  "directories": [
    {
      "name": "@@peer1\\Music\\Radiohead - OK Computer",
      "fileCount": 2,
      "files": [
        {
          "attributeCount": 4,
          "attributes": [
            { "type": "Length", "value": 284 },
            { "type": "SampleRate", "value": 44100 },
            { "type": "BitDepth", "value": 16 },
            { "type": 99, "value": 1 }
          ],
          "bitDepth": 16,
          "code": 1,
          "extension": "",
          "filename": "01 - Airbag.flac",
          "length": 284,
          "sampleRate": 44100,
          "size": 31457280
        },
        {
          "attributeCount": 2,
          "attributes": [
            { "type": "BitRate", "value": 320 },
            { "type": "Length", "value": 383 }
          ],
          "bitRate": 320,
          "code": 1,
          "extension": "mp3",
          "filename": "@@peer1\\Music\\Radiohead - OK Computer\\02 - Paranoid Android.mp3",
          "length": 383,
          "size": 15320000
        }
      ]
    }
  ],
  "directoryCount": 1,
  "lockedDirectories": [],
  "lockedDirectoryCount": 0
}"#;

const ENQUEUE_CREATED_JSON: &str = r#"{
  "enqueued": [
    {
      "id": "e1a2b3c4-5d6e-4f70-8a9b-0c1d2e3f4a5b",
      "username": "peer one",
      "direction": "Download",
      "filename": "@@peer1\\Music\\Radiohead\\Pablo Honey\\02 - Creep.flac",
      "size": 28412345,
      "state": "Queued, Locally",
      "requestedAt": "2026-12-07T01:01:00.0000000Z",
      "bytesTransferred": 0,
      "averageSpeed": 0,
      "attempts": 0,
      "removed": false,
      "bytesRemaining": 28412345,
      "percentComplete": 0
    }
  ],
  "failed": []
}"#;

const ENQUEUE_SKIPPED_EMPTY_TUPLE_JSON: &str = r#"{
  "enqueued": [],
  "failed": [
    {}
  ]
}"#;

const ENQUEUE_SKIPPED_NAMED_OBJECT_JSON: &str = r#"{
  "enqueued": [],
  "failed": [
    { "filename": "@@peer1\\Music\\a.flac", "message": "Skipped: Already in progress" }
  ]
}"#;

const DOWNLOADS_LIST_JSON: &str = r#"[
  {
    "username": "peer one",
    "directories": [
      {
        "directory": "@@peer1\\Music\\Radiohead\\Pablo Honey",
        "fileCount": 5,
        "files": [
          {
            "id": "e1a2b3c4-5d6e-4f70-8a9b-0c1d2e3f4a5b",
            "username": "peer one",
            "direction": "Download",
            "filename": "@@peer1\\Music\\Radiohead\\Pablo Honey\\02 - Creep.flac",
            "size": 28412345,
            "state": "InProgress",
            "requestedAt": "2026-12-07T01:01:00.0000000",
            "enqueuedAt": "2026-12-07T01:01:01.2000000",
            "startedAt": "2026-12-07T01:01:03.5000000Z",
            "bytesTransferred": 14206172,
            "averageSpeed": 1420617.2,
            "attempts": 1,
            "removed": false,
            "bytesRemaining": 14206173,
            "elapsedTime": "00:00:10.0000000",
            "percentComplete": 49.99999824019982,
            "remainingTime": "00:00:10.0000007"
          },
          {
            "id": "00000000-1111-4222-8333-444444444444",
            "username": "peer one",
            "direction": "Download",
            "filename": "@@peer1\\Music\\Radiohead\\Pablo Honey\\05 - Thinking About You.flac",
            "size": 18000000,
            "state": "Queued, Remotely",
            "requestedAt": "2026-12-07T01:01:05.0000000",
            "enqueuedAt": "2026-12-07T01:01:06.0000000",
            "bytesTransferred": 0,
            "averageSpeed": 0,
            "attempts": 1,
            "removed": false,
            "bytesRemaining": 18000000,
            "percentComplete": 0
          },
          {
            "id": "11111111-2222-4333-8444-555555555555",
            "username": "peer one",
            "direction": "Download",
            "filename": "@@peer1\\Music\\Radiohead\\Pablo Honey\\01 - You.flac",
            "size": 22000000,
            "state": "Completed, Succeeded",
            "requestedAt": "2026-12-07T01:00:10.0000000",
            "enqueuedAt": "2026-12-07T01:00:11.0000000",
            "startedAt": "2026-12-07T01:00:12.0000000Z",
            "endedAt": "2026-12-07T01:00:32.0000000Z",
            "bytesTransferred": 22000000,
            "averageSpeed": 1100000,
            "attempts": 1,
            "removed": false,
            "bytesRemaining": 0,
            "elapsedTime": "00:00:20",
            "percentComplete": 100,
            "remainingTime": "00:00:00"
          },
          {
            "id": "22222222-3333-4444-8555-666666666666",
            "username": "peer one",
            "direction": "Download",
            "filename": "@@peer1\\Music\\Radiohead\\Pablo Honey\\03 - How Do You.flac",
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
          },
          {
            "id": "33333333-4444-4555-8666-777777777777",
            "username": "peer one",
            "direction": "Download",
            "filename": "@@peer1\\Music\\Radiohead\\Pablo Honey\\04 - Stop Whispering.flac",
            "size": 31000000,
            "state": "Completed, Rejected",
            "requestedAt": "2026-12-07T00:56:00.0000000",
            "endedAt": "2026-12-07T00:56:02.0000000Z",
            "bytesTransferred": 0,
            "averageSpeed": 0,
            "exception": "Transfer rejected: File not shared.",
            "attempts": 1,
            "removed": false,
            "bytesRemaining": 31000000,
            "percentComplete": 0
          }
        ]
      }
    ]
  }
]"#;

// ---------------------------------------------------------------------------
// In-process loopback HTTP/1.1 mock server
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct CapturedRequest {
    method: String,
    raw_target: String,
    headers: HashMap<String, String>,
    body: String,
}

#[derive(Debug, Clone)]
struct MockResponse {
    status: u16,
    reason: &'static str,
    content_type: Option<&'static str>,
    headers: Vec<(&'static str, String)>,
    body: String,
}

impl MockResponse {
    fn json(status: u16, body: impl Into<String>) -> Self {
        Self {
            status,
            reason: status_reason(status),
            content_type: Some("application/json; charset=utf-8"),
            headers: Vec::new(),
            body: body.into(),
        }
    }

    fn empty(status: u16) -> Self {
        Self {
            status,
            reason: status_reason(status),
            content_type: None,
            headers: Vec::new(),
            body: String::new(),
        }
    }

    fn with_header(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.headers.push((name, value.into()));
        self
    }
}

fn status_reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        409 => "Conflict",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Status",
    }
}

type AsyncHandler = Box<
    dyn FnOnce(CapturedRequest) -> Pin<Box<dyn Future<Output = Option<MockResponse>> + Send>>
        + Send,
>;

fn immediate(resp: MockResponse) -> AsyncHandler {
    Box::new(move |_req| Box::pin(async move { Some(resp) }))
}

struct MockSlskdServer {
    base_url: String,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockSlskdServer {
    async fn start(handlers: Vec<AsyncHandler>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback port");
        let addr = listener.local_addr().expect("local addr");
        let queue = Arc::new(Mutex::new(VecDeque::from(handlers)));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let requests_bg = Arc::clone(&requests);

        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let queue_conn = Arc::clone(&queue);
                let requests_conn = Arc::clone(&requests_bg);
                tokio::spawn(async move {
                    handle_connection(stream, queue_conn, requests_conn).await;
                });
            }
        });

        Self {
            base_url: format!("http://{addr}"),
            requests,
            task,
        }
    }

    async fn start_router<F>(router: F) -> Self
    where
        F: Fn(CapturedRequest) -> Pin<Box<dyn Future<Output = Option<MockResponse>> + Send>>
            + Send
            + Sync
            + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback port");
        let addr = listener.local_addr().expect("local addr");
        let router = Arc::new(router);
        let requests = Arc::new(Mutex::new(Vec::new()));
        let requests_bg = Arc::clone(&requests);

        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let router_conn = Arc::clone(&router);
                let requests_conn = Arc::clone(&requests_bg);
                tokio::spawn(async move {
                    handle_routed_connection(stream, router_conn, requests_conn).await;
                });
            }
        });

        Self {
            base_url: format!("http://{addr}"),
            requests,
            task,
        }
    }

    fn captured_requests(&self) -> Vec<CapturedRequest> {
        self.requests.lock().expect("lock requests").clone()
    }
}

impl Drop for MockSlskdServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn handle_connection(
    mut stream: TcpStream,
    queue: Arc<Mutex<VecDeque<AsyncHandler>>>,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
) {
    let Some(req) = read_http_request(&mut stream).await else {
        return;
    };
    requests.lock().expect("lock requests").push(req.clone());

    let handler = queue.lock().expect("lock queue").pop_front();
    let response = match handler {
        Some(h) => h(req).await,
        None => Some(MockResponse::json(
            500,
            r#""unexpected extra HTTP request in mock server""#,
        )),
    };

    if let Some(resp) = response {
        write_http_response(&mut stream, &resp).await;
    }
}

async fn handle_routed_connection<F>(
    mut stream: TcpStream,
    router: Arc<F>,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
) where
    F: Fn(CapturedRequest) -> Pin<Box<dyn Future<Output = Option<MockResponse>> + Send>>
        + Send
        + Sync
        + 'static,
{
    let Some(req) = read_http_request(&mut stream).await else {
        return;
    };
    requests.lock().expect("lock requests").push(req.clone());
    if let Some(resp) = router(req).await {
        write_http_response(&mut stream, &resp).await;
    }
}

async fn write_http_response(stream: &mut TcpStream, resp: &MockResponse) {
    let mut wire = format!(
        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
        resp.status,
        resp.reason,
        resp.body.len()
    );
    if let Some(ct) = resp.content_type {
        wire.push_str(&format!("Content-Type: {ct}\r\n"));
    }
    for (name, value) in &resp.headers {
        wire.push_str(&format!("{name}: {value}\r\n"));
    }
    wire.push_str("\r\n");
    let _ = stream.write_all(wire.as_bytes()).await;
    if !resp.body.is_empty() {
        let _ = stream.write_all(resp.body.as_bytes()).await;
    }
    let _ = stream.flush().await;
}

async fn read_http_request(stream: &mut TcpStream) -> Option<CapturedRequest> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
    };

    let header_text = std::str::from_utf8(&buf[..header_end]).ok()?;
    let mut lines = header_text.split("\r\n");
    let request_line = lines.next()?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next()?.to_string();
    let raw_target = parts.next()?.to_string();

    let mut headers = HashMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }

    let content_length = headers
        .get("content-length")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);

    let body_start = header_end + 4;
    while buf.len() - body_start < content_length {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let body_end = (body_start + content_length).min(buf.len());
    let body = String::from_utf8_lossy(&buf[body_start..body_end]).into_owned();

    Some(CapturedRequest {
        method,
        raw_target,
        headers,
        body,
    })
}

fn make_client(base_url: &str) -> (HttpSlskd, watch::Sender<bool>) {
    make_client_with_timeouts(base_url, Duration::from_secs(5), BROWSE_TIMEOUT)
}

fn make_client_with_timeouts(
    base_url: &str,
    default_timeout: Duration,
    browse_timeout: Duration,
) -> (HttpSlskd, watch::Sender<bool>) {
    let key = SlskdApiKey::new(TEST_API_KEY).expect("valid key");
    let (tx, rx) = watch::channel(false);
    let mut cfg = HttpSlskdConfig::new(base_url, key, rx);
    cfg.default_timeout = default_timeout;
    cfg.browse_timeout = browse_timeout;
    let client = HttpSlskd::new(cfg).expect("build HttpSlskd");
    (client, tx)
}

fn fast_search_options() -> SearchOptions {
    SearchOptions {
        timeout: Duration::from_secs(5),
        track_owned: true,
        filter_responses: true,
        max_peer_queue: 50,
        min_peer_speed: 0,
        initial_wait: Duration::ZERO,
        poll_interval: Duration::from_millis(5),
    }
}

fn assert_key_not_leaked(err: &SlskdError) {
    assert!(!err.to_string().contains(TEST_API_KEY));
    assert!(!format!("{err:?}").contains(TEST_API_KEY));
}

// ---------------------------------------------------------------------------
// Recorded-response tests covering every slskd 0.26.2 endpoint & error mode
// ---------------------------------------------------------------------------

#[tokio::test]
async fn server_state_and_ensure_ready_verify_api_key_and_logged_out_error() {
    let server = MockSlskdServer::start(vec![
        immediate(MockResponse::json(200, SERVER_LOGGED_IN_JSON)),
        immediate(MockResponse::json(200, SERVER_DISCONNECTED_JSON)),
        immediate(MockResponse::json(200, SERVER_DISCONNECTED_JSON)),
    ])
    .await;
    let (client, _tx) = make_client(&server.base_url);
    assert!(!format!("{client:?}").contains(TEST_API_KEY));

    let ready = client.ensure_ready().await.expect("logged in");
    assert!(ready.is_connected);
    assert!(ready.is_logged_in);
    assert_eq!(ready.address.as_deref(), Some("vps.slsknet.org"));
    assert_eq!(ready.ip_end_point.as_deref(), Some("208.76.170.59:2271"));
    assert_eq!(ready.state, "Connected, LoggedIn");

    let disconnected = client.server_state().await.expect("disconnected state");
    assert!(!disconnected.is_logged_in);
    assert_eq!(disconnected.address, None);
    assert_eq!(disconnected.ip_end_point, None);

    let err = client
        .ensure_ready()
        .await
        .expect_err("logged out must fail ensure_ready");
    assert_key_not_leaked(&err);
    assert!(matches!(
        err,
        SlskdError::Unavailable {
            reason: UnavailableReason::LoggedOut {
                server_state: Some(ref s),
            },
            ..
        } if s == "Disconnected"
    ));

    let reqs = server.captured_requests();
    assert_eq!(reqs.len(), 3);
    for req in &reqs {
        assert_eq!(req.method, "GET");
        assert_eq!(req.raw_target, "/api/v0/server");
        assert_eq!(
            req.headers.get("x-api-key").map(String::as_str),
            Some(TEST_API_KEY)
        );
    }
}

#[tokio::test]
async fn search_waits_for_ended_at_finalization_parses_responses_and_deletes_search() {
    let server = MockSlskdServer::start(vec![
        immediate(MockResponse::json(200, SERVER_LOGGED_IN_JSON)),
        immediate(MockResponse::json(200, SEARCH_CREATED_JSON)),
        immediate(MockResponse::json(200, SEARCH_IN_PROGRESS_JSON)),
        // Finalization race: isComplete=true before endedAt is persisted to search.db.
        immediate(MockResponse::json(
            200,
            SEARCH_COMPLETE_WITHOUT_ENDED_AT_JSON,
        )),
        immediate(MockResponse::json(200, SEARCH_FINALIZED_JSON)),
        immediate(MockResponse::json(200, SEARCH_RESPONSES_JSON)),
        immediate(MockResponse::empty(204)),
    ])
    .await;
    let (client, _tx) = make_client(&server.base_url);

    let responses = client
        .search("Radiohead Creep", fast_search_options())
        .await
        .expect("search responses");
    assert_eq!(responses.len(), 1);
    let peer = &responses[0];
    assert_eq!(peer.username.as_str(), "peer one");
    assert!(peer.has_free_upload_slot);
    assert_eq!(peer.upload_speed, 1_250_000);
    assert_eq!(peer.queue_length, 0);
    assert_eq!(peer.locked_file_count, 1);
    assert_eq!(peer.files.len(), 2);
    assert_eq!(peer.files[0].extension, "");
    assert_eq!(peer.files[0].bit_depth, Some(16));
    assert_eq!(peer.files[0].sample_rate, Some(44_100));
    assert_eq!(peer.files[1].extension, "mp3");
    assert_eq!(peer.files[1].bit_rate, Some(320));
    assert_eq!(peer.files[1].is_variable_bit_rate, Some(false));

    let reqs = server.captured_requests();
    let seq: Vec<(&str, &str)> = reqs
        .iter()
        .map(|r| (r.method.as_str(), r.raw_target.as_str()))
        .collect();
    assert_eq!(
        seq,
        vec![
            ("GET", "/api/v0/server"),
            ("POST", "/api/v0/searches"),
            (
                "GET",
                "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301?includeResponses=false"
            ),
            (
                "GET",
                "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301?includeResponses=false"
            ),
            (
                "GET",
                "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301?includeResponses=false"
            ),
            (
                "GET",
                "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301/responses"
            ),
            (
                "DELETE",
                "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301"
            ),
        ]
    );
    // Verify searchTimeout is sent in milliseconds and Content-Type is application/json.
    assert!(reqs[1]
        .headers
        .get("content-type")
        .is_some_and(|v| v.starts_with("application/json")));
    let post_body: serde_json::Value =
        serde_json::from_str(&reqs[1].body).expect("parse search request body");
    assert_eq!(post_body["searchText"], "Radiohead Creep");
    assert_eq!(post_body["searchTimeout"], 5000);
    assert_eq!(post_body["filterResponses"], true);
    assert_eq!(post_body["maximumPeerQueueLength"], 50);
    assert_eq!(post_body["minimumPeerUploadSpeed"], 0);
}

#[tokio::test]
async fn search_deadline_sends_put_before_fetching_partial_responses_and_deleting() {
    // Load-proof stateful router: stays InProgress and returns [] on /responses until the client
    // sends PUT /api/v0/searches/{id}, mirroring slskd 0.26.2 SearchService.cs:337-361.
    let put_received = Arc::new(AtomicBool::new(false));
    let put_flag = Arc::clone(&put_received);
    let server = MockSlskdServer::start_router(move |req| {
        let put_flag = Arc::clone(&put_flag);
        Box::pin(async move {
            match (req.method.as_str(), req.raw_target.as_str()) {
                ("GET", "/api/v0/server") => Some(MockResponse::json(200, SERVER_LOGGED_IN_JSON)),
                ("POST", "/api/v0/searches") => Some(MockResponse::json(200, SEARCH_CREATED_JSON)),
                (
                    "GET",
                    "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301?includeResponses=false",
                ) => {
                    if put_flag.load(Ordering::SeqCst) {
                        Some(MockResponse::json(200, SEARCH_CANCELLED_FINALIZED_JSON))
                    } else {
                        Some(MockResponse::json(200, SEARCH_IN_PROGRESS_JSON))
                    }
                }
                ("PUT", "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301") => {
                    put_flag.store(true, Ordering::SeqCst);
                    Some(MockResponse::empty(200))
                }
                ("GET", "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301/responses") => {
                    if put_flag.load(Ordering::SeqCst) {
                        Some(MockResponse::json(200, SEARCH_RESPONSES_JSON))
                    } else {
                        Some(MockResponse::json(200, "[]"))
                    }
                }
                ("DELETE", "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301") => {
                    Some(MockResponse::empty(204))
                }
                _ => Some(MockResponse::json(500, r#""unexpected route""#)),
            }
        })
    })
    .await;
    let (client, _tx) = make_client(&server.base_url);

    let opts = SearchOptions {
        timeout: Duration::from_millis(20),
        initial_wait: Duration::ZERO,
        poll_interval: Duration::from_millis(10),
        ..fast_search_options()
    };
    let responses = client
        .search("Radiohead Creep", opts)
        .await
        .expect("partial search responses after PUT");
    assert_eq!(responses.len(), 1);
    assert!(put_received.load(Ordering::SeqCst));

    let reqs = server.captured_requests();
    let put_idx = reqs
        .iter()
        .position(|r| {
            r.method == "PUT"
                && r.raw_target == "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301"
        })
        .expect("PUT /api/v0/searches/{id} must run on deadline");
    let responses_idx = reqs
        .iter()
        .position(|r| r.method == "GET" && r.raw_target.ends_with("/responses"))
        .expect("GET /responses must run after PUT");
    let delete_idx = reqs
        .iter()
        .position(|r| {
            r.method == "DELETE"
                && r.raw_target == "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301"
        })
        .expect("DELETE must run at end");
    assert!(put_idx < responses_idx);
    assert!(responses_idx < delete_idx);
}

#[tokio::test]
async fn search_cancellation_aborts_in_flight_poll_and_sends_put_then_delete() {
    let poll_arrived = Arc::new(Notify::new());
    let poll_arrived_srv = Arc::clone(&poll_arrived);
    let release_stalled_poll = Arc::new(Notify::new());
    let release_stalled_poll_srv = Arc::clone(&release_stalled_poll);

    let server = MockSlskdServer::start(vec![
        immediate(MockResponse::json(200, SERVER_LOGGED_IN_JSON)),
        immediate(MockResponse::json(200, SEARCH_CREATED_JSON)),
        Box::new(move |_req| {
            Box::pin(async move {
                poll_arrived_srv.notify_one();
                // Hold the poll response open until the test cancels the client.
                release_stalled_poll_srv.notified().await;
                Some(MockResponse::json(200, SEARCH_IN_PROGRESS_JSON))
            })
        }),
        immediate(MockResponse::empty(200)), // PUT /api/v0/searches/{id}
        immediate(MockResponse::empty(204)), // DELETE /api/v0/searches/{id}
    ])
    .await;
    let (client, cancel_tx) = make_client(&server.base_url);

    let search_fut = client.search("Radiohead Creep", fast_search_options());
    tokio::pin!(search_fut);

    let result = tokio::select! {
        res = &mut search_fut => res,
        () = poll_arrived.notified() => {
            cancel_tx.send(true).expect("send cancel");
            search_fut.await
        }
    };
    release_stalled_poll.notify_one();

    assert!(matches!(result, Err(SlskdError::Cancelled)));

    let reqs = server.captured_requests();
    let seq: Vec<(&str, &str)> = reqs
        .iter()
        .map(|r| (r.method.as_str(), r.raw_target.as_str()))
        .collect();
    assert_eq!(
        seq,
        vec![
            ("GET", "/api/v0/server"),
            ("POST", "/api/v0/searches"),
            (
                "GET",
                "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301?includeResponses=false"
            ),
            (
                "PUT",
                "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301"
            ),
            (
                "DELETE",
                "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301"
            ),
        ]
    );
}

#[tokio::test]
async fn search_error_cleans_up_and_cleanup_owned_searches_retries_only_tracked_ids() {
    let owned_created = SEARCH_CREATED_JSON;
    let untracked_created = SEARCH_CREATED_JSON.replace(
        "b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301",
        "c8d5e321-7f9b-4e4b-ad63-9f5c8b32d402",
    );
    let untracked_finalized = SEARCH_FINALIZED_JSON.replace(
        "b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301",
        "c8d5e321-7f9b-4e4b-ad63-9f5c8b32d402",
    );

    let server = MockSlskdServer::start(vec![
        // Search 1 (track_owned=true): poll fails with 500; PUT succeeds, DELETE fails with 500 so ID stays owned.
        immediate(MockResponse::json(200, SERVER_LOGGED_IN_JSON)),
        immediate(MockResponse::json(200, owned_created)),
        immediate(MockResponse::json(500, r#""database busy""#)),
        immediate(MockResponse::empty(200)),
        immediate(MockResponse::json(500, r#""delete failed""#)),
        // Search 2 (track_owned=false): succeeds, DELETE fails with 500, must NOT be tracked.
        immediate(MockResponse::json(200, SERVER_LOGGED_IN_JSON)),
        immediate(MockResponse::json(200, untracked_created)),
        immediate(MockResponse::json(200, untracked_finalized)),
        immediate(MockResponse::json(200, "[]")),
        immediate(MockResponse::json(500, r#""delete failed""#)),
        // cleanup_owned_searches(): deletes ONLY search 1 (PUT + DELETE, tolerating 404).
        immediate(MockResponse::empty(404)),
        immediate(MockResponse::empty(404)),
    ])
    .await;
    let (client, _tx) = make_client(&server.base_url);

    let err = client
        .search("Radiohead Creep", fast_search_options())
        .await
        .expect_err("poll 500 must return Unavailable");
    assert!(matches!(
        err,
        SlskdError::Unavailable {
            reason: UnavailableReason::HttpStatus(500),
            ..
        }
    ));

    let untracked = client
        .search(
            "Radiohead Creep",
            SearchOptions {
                track_owned: false,
                ..fast_search_options()
            },
        )
        .await
        .expect("search 2 succeeds despite inline delete failure");
    assert!(untracked.is_empty());

    let deleted = client
        .cleanup_owned_searches()
        .await
        .expect("cleanup tracked owned searches");
    assert_eq!(deleted, 1);
    assert_eq!(
        client
            .cleanup_owned_searches()
            .await
            .expect("second cleanup is no-op"),
        0
    );

    // Direct delete_search also tolerates 404.
    let server_404 = MockSlskdServer::start(vec![immediate(MockResponse::empty(404))]).await;
    let (client_404, _tx2) = make_client(&server_404.base_url);
    let sid = SearchId::new("b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301").expect("sid");
    client_404
        .delete_search(&sid)
        .await
        .expect("404 on delete_search is success");

    let reqs = server.captured_requests();
    let cleanup_reqs: Vec<(&str, &str)> = reqs[10..]
        .iter()
        .map(|r| (r.method.as_str(), r.raw_target.as_str()))
        .collect();
    assert_eq!(
        cleanup_reqs,
        vec![
            (
                "PUT",
                "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301"
            ),
            (
                "DELETE",
                "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301"
            ),
        ]
    );
}

#[tokio::test]
async fn browse_percent_encodes_username_normalizes_paths_and_maps_404_and_500() {
    let server = MockSlskdServer::start(vec![
        immediate(MockResponse::json(200, BROWSE_RESPONSE_JSON)),
        immediate(MockResponse::json(200, BROWSE_RESPONSE_JSON)),
        immediate(MockResponse::json(404, r#""User is offline""#)),
        immediate(MockResponse::json(
            500,
            r#""The server connection must be connected and logged in""#,
        )),
    ])
    .await;
    let (client, _tx) = make_client(&server.base_url);

    // Includes space, /, #, ?, %, +, and non-ASCII UTF-8 to verify RFC 3986 single-encoding.
    let tricky_user = PeerUsername::new("peer one/#?%+é").expect("username");
    let browse = client
        .browse(&tricky_user, BROWSE_TIMEOUT)
        .await
        .expect("browse response");
    assert_eq!(browse.directories.len(), 1);
    assert_eq!(browse.locked_directory_count, 0);
    assert_eq!(
        browse.directories[0].files[0].filename.as_str(),
        r"@@peer1\Music\Radiohead - OK Computer\01 - Airbag.flac"
    );
    assert_eq!(
        browse.directories[0].files[1].filename.as_str(),
        r"@@peer1\Music\Radiohead - OK Computer\02 - Paranoid Android.mp3"
    );

    let dir = RemoteDirectory::new(r"@@PEER1\music\radiohead - ok computer\\").expect("dir");
    let dir_files = client
        .browse_directory(&tricky_user, &dir, BROWSE_TIMEOUT)
        .await
        .expect("browse_directory");
    assert_eq!(dir_files.len(), 2);

    let offline_err = client
        .browse(&tricky_user, BROWSE_TIMEOUT)
        .await
        .expect_err("404 must map to PeerNotFound");
    assert!(matches!(
        offline_err,
        SlskdError::PeerNotFound { ref username, .. } if username == &tricky_user
    ));

    let err_500 = client
        .browse(&tricky_user, BROWSE_TIMEOUT)
        .await
        .expect_err("500 must map to Unavailable");
    assert!(matches!(
        err_500,
        SlskdError::Unavailable {
            reason: UnavailableReason::HttpStatus(500),
            ..
        }
    ));

    let reqs = server.captured_requests();
    assert_eq!(
        reqs[0].raw_target,
        "/api/v0/users/peer%20one%2F%23%3F%25%2B%C3%A9/browse"
    );
    assert_eq!(
        reqs[0].headers.get("x-api-key").map(String::as_str),
        Some(TEST_API_KEY)
    );
}

#[tokio::test]
async fn enqueue_handles_201_enqueued_skipped_empty_tuples_and_validation() {
    let server = MockSlskdServer::start(vec![
        immediate(MockResponse::json(201, ENQUEUE_CREATED_JSON)),
        immediate(MockResponse::json(201, ENQUEUE_SKIPPED_EMPTY_TUPLE_JSON)),
        immediate(MockResponse::json(201, ENQUEUE_SKIPPED_NAMED_OBJECT_JSON)),
        immediate(MockResponse::empty(201)),
    ])
    .await;
    let (client, _tx) = make_client(&server.base_url);

    let user = PeerUsername::new("peer#1").expect("user");
    let item = EnqueueFileRequest {
        filename: RemotePath::new(r"@@peer1\Music\Radiohead\Pablo Honey\02 - Creep.flac")
            .expect("path"),
        size: NonZeroU64::new(28_412_345).expect("non-zero"),
    };

    // Empty list fails client-side without sending any HTTP request.
    assert!(matches!(
        client.enqueue(&user, &[]).await,
        Err(SlskdError::InvalidRequest(_))
    ));
    assert!(server.captured_requests().is_empty());

    // 1. All files queued locally.
    let queued = client
        .enqueue(&user, std::slice::from_ref(&item))
        .await
        .expect("enqueue 201");
    assert_eq!(queued.enqueued.len(), 1);
    assert_eq!(queued.skipped_count, 0);
    assert_eq!(
        queued.enqueued[0].id.as_str(),
        "e1a2b3c4-5d6e-4f70-8a9b-0c1d2e3f4a5b"
    );
    assert_eq!(queued.enqueued[0].category, TransferCategory::Queued);

    // 2. Skipped ValueTuple serialized as {} under IncludeFields=false.
    let skipped_empty = client
        .enqueue(&user, std::slice::from_ref(&item))
        .await
        .expect("enqueue skipped empty tuple");
    assert!(skipped_empty.enqueued.is_empty());
    assert_eq!(skipped_empty.skipped_count, 1);

    // 3. Tolerant of named object inside failed (Not verified section of slskd-api.md).
    let skipped_named = client
        .enqueue(&user, std::slice::from_ref(&item))
        .await
        .expect("enqueue skipped named object");
    assert!(skipped_named.enqueued.is_empty());
    assert_eq!(skipped_named.skipped_count, 1);

    // 4. Empty 201 body tolerated cleanly.
    let empty_body = client
        .enqueue(&user, std::slice::from_ref(&item))
        .await
        .expect("enqueue empty body");
    assert!(empty_body.enqueued.is_empty());
    assert_eq!(empty_body.skipped_count, 0);

    let reqs = server.captured_requests();
    assert_eq!(reqs.len(), 4);
    assert_eq!(reqs[0].method, "POST");
    assert_eq!(reqs[0].raw_target, "/api/v0/transfers/downloads/peer%231");
    assert!(reqs[0]
        .headers
        .get("content-type")
        .is_some_and(|v| v.starts_with("application/json")));
    let body: serde_json::Value = serde_json::from_str(&reqs[0].body).expect("json body");
    assert_eq!(
        body,
        serde_json::json!([{
            "filename": r"@@peer1\Music\Radiohead\Pablo Honey\02 - Creep.flac",
            "size": 28412345u64,
        }])
    );
}

#[tokio::test]
async fn get_downloads_count_active_and_remove_download_match_slskd_0_26_2() {
    let server = MockSlskdServer::start(vec![
        immediate(MockResponse::json(200, DOWNLOADS_LIST_JSON)),
        immediate(MockResponse::json(200, DOWNLOADS_LIST_JSON)),
        immediate(MockResponse::json(200, "[]")),
        immediate(MockResponse::empty(204)),
        immediate(MockResponse::empty(404)),
        immediate(MockResponse::empty(400)),
    ])
    .await;
    let (client, _tx) = make_client(&server.base_url);

    let downloads = client.get_downloads(false).await.expect("downloads");
    assert_eq!(downloads.len(), 5);
    assert_eq!(downloads[0].category, TransferCategory::Active);
    assert_eq!(downloads[0].requested_at, "2026-12-07T01:01:00.0000000");
    assert_eq!(
        downloads[0].started_at.as_deref(),
        Some("2026-12-07T01:01:03.5000000Z")
    );
    assert_eq!(
        downloads[0].directory.as_ref().map(|d| d.as_str()),
        Some(r"@@peer1\Music\Radiohead\Pablo Honey")
    );
    assert_eq!(downloads[1].category, TransferCategory::Queued);
    assert_eq!(downloads[2].category, TransferCategory::Completed);
    assert_eq!(downloads[3].category, TransferCategory::Failed); // Completed, TimedOut
    assert_eq!(downloads[4].category, TransferCategory::Failed); // Completed, Rejected

    let active_count = client.count_active_downloads().await.expect("active count");
    assert_eq!(active_count, 2);

    let removed_list = client.get_downloads(true).await.expect("include removed");
    assert!(removed_list.is_empty());

    let user = PeerUsername::new("peer one").expect("user");
    let valid_id = TransferId::new("e1a2b3c4-5d6e-4f70-8a9b-0c1d2e3f4a5b").expect("id");
    client
        .remove_download(&user, &valid_id, true)
        .await
        .expect("204 remove succeeds");
    client
        .remove_download(&user, &valid_id, false)
        .await
        .expect("404 remove tolerated");

    let bad_id = TransferId::new("not-a-guid").expect("non-guid");
    let err_400 = client
        .remove_download(&user, &bad_id, true)
        .await
        .expect_err("400 must map to Rejected");
    assert!(matches!(
        err_400,
        SlskdError::Rejected {
            status: Some(400),
            ..
        }
    ));

    let reqs = server.captured_requests();
    assert_eq!(
        reqs[0].raw_target,
        "/api/v0/transfers/downloads?includeRemoved=false"
    );
    assert_eq!(
        reqs[2].raw_target,
        "/api/v0/transfers/downloads?includeRemoved=true"
    );
    assert_eq!(
        reqs[3].raw_target,
        "/api/v0/transfers/downloads/peer%20one/e1a2b3c4-5d6e-4f70-8a9b-0c1d2e3f4a5b?remove=true"
    );
    assert_eq!(
        reqs[4].raw_target,
        "/api/v0/transfers/downloads/peer%20one/e1a2b3c4-5d6e-4f70-8a9b-0c1d2e3f4a5b?remove=false"
    );
}

#[tokio::test]
async fn documented_http_error_statuses_unreachable_and_protocol_map_to_typed_variants() {
    let server = MockSlskdServer::start(vec![
        // 1. POST /searches -> 409 Conflict (logged out).
        immediate(MockResponse::json(200, SERVER_LOGGED_IN_JSON)),
        immediate(MockResponse::json(
            409,
            r#""The server connection must be connected and logged in to perform a search (currently: Disconnected)""#,
        )),
        // 2. POST /transfers/downloads/{user} -> 429 Too Many Requests.
        immediate(MockResponse::json(429, r#""Too many requests""#)),
        // 3. POST /transfers/downloads/{user} -> 500 Internal Server Error.
        immediate(MockResponse::json(500, r#""User is offline""#)),
        // 4. GET /server -> 503 Service Unavailable.
        immediate(MockResponse::json(503, r#""Starting up""#)),
        // 5. GET /server -> 401 Unauthorized.
        immediate(MockResponse::empty(401)),
        // 6. GET /server -> 403 Forbidden.
        immediate(MockResponse::empty(403)),
        // 7. POST /transfers/downloads/{user} -> 400 Bad Request.
        immediate(MockResponse::json(400, r#""Invalid filename""#)),
        // 8. GET /server -> unexpected 409 Conflict (only POST /searches uses 409 for logged out).
        immediate(MockResponse::json(409, r#""Unexpected conflict""#)),
        // 9. GET /server -> malformed JSON body -> Protocol.
        immediate(MockResponse::json(200, "{not valid json")),
    ])
    .await;
    let (client, _tx) = make_client(&server.base_url);
    let user = PeerUsername::new("peer1").expect("user");
    let item = EnqueueFileRequest {
        filename: RemotePath::new(r"@@peer1\a.flac").expect("path"),
        size: NonZeroU64::new(1024).expect("non-zero"),
    };

    let err_409 = client
        .search("Radiohead Creep", fast_search_options())
        .await
        .expect_err("409 must map to Unavailable(LoggedOut)");
    assert_key_not_leaked(&err_409);
    assert!(matches!(
        err_409,
        SlskdError::Unavailable {
            reason: UnavailableReason::LoggedOut { .. },
            ..
        }
    ));

    let err_429 = client
        .enqueue(&user, std::slice::from_ref(&item))
        .await
        .expect_err("429 must map to RateLimited, never Unavailable");
    assert_key_not_leaked(&err_429);
    assert!(!err_429.is_unavailable());
    assert!(err_429.is_rate_limited());
    assert!(matches!(
        err_429,
        SlskdError::RateLimited {
            retry_after: None,
            ref detail,
        } if detail == "Too many requests"
    ));

    let err_500 = client
        .enqueue(&user, std::slice::from_ref(&item))
        .await
        .expect_err("500 must map to Unavailable(HttpStatus(500))");
    assert!(matches!(
        err_500,
        SlskdError::Unavailable {
            reason: UnavailableReason::HttpStatus(500),
            ..
        }
    ));

    let err_503 = client
        .server_state()
        .await
        .expect_err("503 must map to Unavailable(HttpStatus(503))");
    assert!(matches!(
        err_503,
        SlskdError::Unavailable {
            reason: UnavailableReason::HttpStatus(503),
            ..
        }
    ));

    let err_401 = client
        .server_state()
        .await
        .expect_err("401 must map to Rejected(401)");
    assert_key_not_leaked(&err_401);
    assert!(matches!(
        err_401,
        SlskdError::Rejected {
            status: Some(401),
            ..
        }
    ));

    let err_403 = client
        .server_state()
        .await
        .expect_err("403 must map to Rejected(403)");
    assert!(matches!(
        err_403,
        SlskdError::Rejected {
            status: Some(403),
            ..
        }
    ));

    let err_400 = client
        .enqueue(&user, std::slice::from_ref(&item))
        .await
        .expect_err("400 must map to Rejected(400)");
    assert!(matches!(
        err_400,
        SlskdError::Rejected {
            status: Some(400),
            ..
        }
    ));

    let err_non_search_409 = client
        .server_state()
        .await
        .expect_err("non-search 409 must map to Rejected(409), not LoggedOut");
    assert!(!err_non_search_409.is_unavailable());
    assert!(matches!(
        err_non_search_409,
        SlskdError::Rejected {
            status: Some(409),
            ..
        }
    ));

    let err_proto = client
        .server_state()
        .await
        .expect_err("malformed JSON must map to Protocol");
    assert!(matches!(err_proto, SlskdError::Protocol { .. }));

    // Closed loopback port -> Unavailable(Unreachable).
    let closed_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let closed_addr = closed_listener.local_addr().expect("addr");
    drop(closed_listener);
    let (dead_client, _dead_tx) = make_client(&format!("http://{closed_addr}"));
    let err_conn = dead_client
        .server_state()
        .await
        .expect_err("refused port must map to Unavailable(Unreachable)");
    assert_key_not_leaked(&err_conn);
    assert!(matches!(
        err_conn,
        SlskdError::Unavailable {
            reason: UnavailableReason::Unreachable,
            ..
        }
    ));
}

#[tokio::test]
async fn request_timeout_and_in_flight_cancellation_return_typed_errors() {
    let release_slow = Arc::new(Notify::new());
    let release_slow_srv = Arc::clone(&release_slow);
    let release_slow_browse = Arc::new(Notify::new());
    let release_slow_browse_srv = Arc::clone(&release_slow_browse);
    let cancel_arrived = Arc::new(Notify::new());
    let cancel_arrived_srv = Arc::clone(&cancel_arrived);
    let release_cancel = Arc::new(Notify::new());
    let release_cancel_srv = Arc::clone(&release_cancel);

    let server = MockSlskdServer::start(vec![
        // Request 1: stalls past the client's 100ms default_timeout.
        Box::new(move |_req| {
            Box::pin(async move {
                release_slow_srv.notified().await;
                Some(MockResponse::json(200, SERVER_LOGGED_IN_JSON))
            })
        }),
        // Request 2: stalls past the per-call 80ms browse timeout (while default_timeout is 5s).
        Box::new(move |_req| {
            Box::pin(async move {
                release_slow_browse_srv.notified().await;
                Some(MockResponse::json(200, BROWSE_RESPONSE_JSON))
            })
        }),
        // Request 3: stalls until client cancels via cancel_rx.
        Box::new(move |_req| {
            Box::pin(async move {
                cancel_arrived_srv.notify_one();
                release_cancel_srv.notified().await;
                Some(MockResponse::json(200, BROWSE_RESPONSE_JSON))
            })
        }),
    ])
    .await;

    // 1. Default request timeout maps to Unavailable(TimedOut).
    let (timeout_client, _tx1) = make_client_with_timeouts(
        &server.base_url,
        Duration::from_millis(100),
        Duration::from_millis(100),
    );
    let timeout_err = timeout_client
        .server_state()
        .await
        .expect_err("stalled response must time out");
    release_slow.notify_one();
    assert_key_not_leaked(&timeout_err);
    assert!(matches!(
        timeout_err,
        SlskdError::Unavailable {
            reason: UnavailableReason::TimedOut,
            ..
        }
    ));

    // 2. Per-call browse timeout maps to Unavailable(TimedOut) even with a long default_timeout.
    let (browse_timeout_client, _tx2) = make_client(&server.base_url);
    let slow_peer = PeerUsername::new("slow peer").expect("peer");
    let browse_timeout_err = browse_timeout_client
        .browse(&slow_peer, Duration::from_millis(80))
        .await
        .expect_err("stalled browse must time out");
    release_slow_browse.notify_one();
    assert_key_not_leaked(&browse_timeout_err);
    assert!(matches!(
        browse_timeout_err,
        SlskdError::Unavailable {
            reason: UnavailableReason::TimedOut,
            ..
        }
    ));

    // 3. Cancellation channel aborts an in-flight browse cleanly.
    let (cancel_client, cancel_tx) = make_client(&server.base_url);
    let browse_fut = cancel_client.browse(&slow_peer, BROWSE_TIMEOUT);
    tokio::pin!(browse_fut);
    let cancel_res = tokio::select! {
        res = &mut browse_fut => res,
        () = cancel_arrived.notified() => {
            cancel_tx.send(true).expect("trigger cancel");
            browse_fut.await
        }
    };
    release_cancel.notify_one();
    assert!(matches!(cancel_res, Err(SlskdError::Cancelled)));

    // 4. Already-cancelled client short-circuits without sending an HTTP request.
    let before = server.captured_requests().len();
    assert!(matches!(
        cancel_client.server_state().await,
        Err(SlskdError::Cancelled)
    ));
    assert_eq!(server.captured_requests().len(), before);
}

#[tokio::test]
async fn http_429_rate_limits_map_to_rate_limited_for_search_and_enqueue_with_retry_after() {
    let server = MockSlskdServer::start(vec![
        // 1. POST /api/v0/searches -> 429 without Retry-After (observed slskd 0.26.2 SearchRequestLimiter payload).
        immediate(MockResponse::json(200, SERVER_LOGGED_IN_JSON)),
        immediate(MockResponse::json(
            429,
            r#""Only one concurrent operation is permitted. Wait until the previous request completes""#,
        )),
        // 2. POST /api/v0/searches -> 429 with numeric Retry-After header.
        immediate(MockResponse::json(200, SERVER_LOGGED_IN_JSON)),
        immediate(
            MockResponse::json(
                429,
                r#""Only one concurrent operation is permitted. Wait until the previous request completes""#,
            )
            .with_header("Retry-After", "5"),
        ),
        // 3. POST /api/v0/transfers/downloads/{username} -> 429 without Retry-After (DownloadRequestLimiter).
        immediate(MockResponse::json(
            429,
            r#""Only two concurrent operations are permitted. Wait until a previous request completes""#,
        )),
        // 4. POST /api/v0/transfers/downloads/{username} -> 429 with numeric Retry-After header.
        immediate(
            MockResponse::json(
                429,
                r#""Only two concurrent operations are permitted. Wait until a previous request completes""#,
            )
            .with_header("Retry-After", "12"),
        ),
    ])
    .await;
    let (client, _tx) = make_client(&server.base_url);
    let user = PeerUsername::new("peer one").expect("user");
    let item = EnqueueFileRequest {
        filename: RemotePath::new(r"@@peer1\Music\02 - Creep.flac").expect("path"),
        size: NonZeroU64::new(28_412_345).expect("non-zero"),
    };

    let search_429 = client
        .search("Radiohead Creep", fast_search_options())
        .await
        .expect_err("POST /searches 429 must map to RateLimited");
    assert_key_not_leaked(&search_429);
    assert!(!search_429.is_unavailable());
    assert!(search_429.is_rate_limited());
    assert!(!search_429
        .to_string()
        .to_ascii_lowercase()
        .contains("unavailable"));
    assert!(matches!(
        search_429,
        SlskdError::RateLimited {
            retry_after: None,
            ref detail,
        } if detail.contains("Only one concurrent operation is permitted")
    ));

    let search_429_hint = client
        .search("Radiohead Creep", fast_search_options())
        .await
        .expect_err("POST /searches 429 with Retry-After must preserve hint");
    assert_key_not_leaked(&search_429_hint);
    assert!(!search_429_hint.is_unavailable());
    assert!(matches!(
        search_429_hint,
        SlskdError::RateLimited {
            retry_after: Some(d),
            ..
        } if d == Duration::from_secs(5)
    ));
    assert!(search_429_hint.to_string().contains("5s"));

    let enqueue_429 = client
        .enqueue(&user, std::slice::from_ref(&item))
        .await
        .expect_err("POST /transfers/downloads/{user} 429 must map to RateLimited");
    assert_key_not_leaked(&enqueue_429);
    assert!(!enqueue_429.is_unavailable());
    assert!(enqueue_429.is_rate_limited());
    assert!(!enqueue_429
        .to_string()
        .to_ascii_lowercase()
        .contains("unavailable"));
    assert!(matches!(
        enqueue_429,
        SlskdError::RateLimited {
            retry_after: None,
            ref detail,
        } if detail.contains("concurrent operations")
    ));

    let enqueue_429_hint = client
        .enqueue(&user, std::slice::from_ref(&item))
        .await
        .expect_err("POST /transfers/downloads/{user} 429 with Retry-After must preserve hint");
    assert_key_not_leaked(&enqueue_429_hint);
    assert!(!enqueue_429_hint.is_unavailable());
    assert!(matches!(
        enqueue_429_hint,
        SlskdError::RateLimited {
            retry_after: Some(d),
            ..
        } if d == Duration::from_secs(12)
    ));
}

#[tokio::test]
async fn start_search_and_finish_search_split_post_from_polling_and_cleanup() {
    // start_search sends no GET /api/v0/server: SearchGate checks readiness before the gate,
    // and POST /api/v0/searches answers 409 when slskd is logged out.
    let server = MockSlskdServer::start(vec![
        immediate(MockResponse::json(200, SEARCH_CREATED_JSON)),
        immediate(MockResponse::json(200, SEARCH_FINALIZED_JSON)),
        immediate(MockResponse::json(200, SEARCH_RESPONSES_JSON)),
        immediate(MockResponse::empty(204)),
    ])
    .await;
    let (client, _tx) = make_client(&server.base_url);
    let opts = fast_search_options();

    let started = client
        .start_search("Radiohead Creep", opts)
        .await
        .expect("start_search succeeds");
    assert_eq!(
        started.id().as_str(),
        "b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301"
    );
    assert_eq!(started.query(), "Radiohead Creep");
    assert!(!started.is_complete());
    assert!(!started.is_finalized());

    // Only POST /searches has been issued before finish_search runs.
    let after_start = server.captured_requests();
    assert_eq!(after_start.len(), 1);
    assert_eq!(after_start[0].method, "POST");
    assert_eq!(after_start[0].raw_target, "/api/v0/searches");

    let responses = client
        .finish_search(started, opts)
        .await
        .expect("finish_search polls, fetches responses, and deletes search");
    assert_eq!(responses.len(), 1);
    assert_eq!(responses[0].username.as_str(), "peer one");

    let all = server.captured_requests();
    assert_eq!(all.len(), 4);
    assert_eq!(all[1].method, "GET");
    assert_eq!(
        all[1].raw_target,
        "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301?includeResponses=false"
    );
    assert_eq!(all[2].method, "GET");
    assert_eq!(
        all[2].raw_target,
        "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301/responses"
    );
    assert_eq!(all[3].method, "DELETE");
    assert_eq!(
        all[3].raw_target,
        "/api/v0/searches/b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301"
    );
}

// ---------------------------------------------------------------------------
// An aborted search is stopped and deleted, and the sweep clears what is left
// ---------------------------------------------------------------------------

const SEARCH_A_ID: &str = "b7c4f210-6e8a-4d3a-9c52-8e4b7a21c301";
const SEARCH_B_ID: &str = "b7c4f210-6e8a-4d3a-9c52-8e4b7a21c302";

/// Method and target of every request for one search ID, in arrival order.
fn requests_for(server: &MockSlskdServer, search_id: &str) -> Vec<(String, String)> {
    server
        .captured_requests()
        .into_iter()
        .filter(|req| req.raw_target.contains(search_id))
        .map(|req| (req.method, req.raw_target))
        .collect()
}

#[tokio::test]
async fn aborting_a_search_mid_wait_stops_and_deletes_it_and_the_sweep_clears_the_rest() {
    let polled_a = Arc::new(Notify::new());
    let polled_b = Arc::new(Notify::new());
    let deleted_a = Arc::new(Notify::new());
    let delete_b_attempted = Arc::new(Notify::new());
    let delete_b_failed_once = Arc::new(AtomicBool::new(false));
    let next_created = Arc::new(Mutex::new(VecDeque::from([
        SEARCH_CREATED_JSON.to_string(),
        SEARCH_CREATED_JSON.replace(SEARCH_A_ID, SEARCH_B_ID),
    ])));

    let server = {
        let (polled_a, polled_b, deleted_a, delete_b_attempted, delete_b_failed_once, next_created) = (
            Arc::clone(&polled_a),
            Arc::clone(&polled_b),
            Arc::clone(&deleted_a),
            Arc::clone(&delete_b_attempted),
            Arc::clone(&delete_b_failed_once),
            Arc::clone(&next_created),
        );
        MockSlskdServer::start_router(move |req| {
            let (
                polled_a,
                polled_b,
                deleted_a,
                delete_b_attempted,
                delete_b_failed_once,
                next_created,
            ) = (
                Arc::clone(&polled_a),
                Arc::clone(&polled_b),
                Arc::clone(&deleted_a),
                Arc::clone(&delete_b_attempted),
                Arc::clone(&delete_b_failed_once),
                Arc::clone(&next_created),
            );
            Box::pin(async move {
                let target = req.raw_target.as_str();
                let response = match req.method.as_str() {
                    "POST" if target == "/api/v0/searches" => {
                        let body = next_created
                            .lock()
                            .expect("created lock")
                            .pop_front()
                            .unwrap_or_default();
                        MockResponse::json(200, body)
                    }
                    "GET" if target.ends_with("?includeResponses=false") => {
                        if target.contains(SEARCH_A_ID) {
                            polled_a.notify_one();
                            MockResponse::json(200, SEARCH_IN_PROGRESS_JSON)
                        } else {
                            polled_b.notify_one();
                            MockResponse::json(
                                200,
                                SEARCH_IN_PROGRESS_JSON.replace(SEARCH_A_ID, SEARCH_B_ID),
                            )
                        }
                    }
                    "PUT" => MockResponse::empty(200),
                    "DELETE" if target.contains(SEARCH_A_ID) => {
                        deleted_a.notify_one();
                        MockResponse::empty(204)
                    }
                    "DELETE" => {
                        let first = !delete_b_failed_once.swap(true, Ordering::SeqCst);
                        delete_b_attempted.notify_one();
                        if first {
                            MockResponse::json(500, r#""database is locked""#)
                        } else {
                            MockResponse::empty(204)
                        }
                    }
                    _ => MockResponse::json(500, r#""unexpected request""#),
                };
                Some(response)
            })
        })
        .await
    };

    let (client, shutdown_tx) = make_client(&server.base_url);
    let client = Arc::new(client);
    let mut opts = fast_search_options();
    // Keep polling well past the test so only the abort can end the wait.
    opts.timeout = Duration::from_secs(60);
    opts.poll_interval = Duration::from_millis(20);

    // 1. Abort search A while it waits for results: PUT then DELETE still reach slskd.
    let started_a = client
        .start_search("Radiohead Creep", opts)
        .await
        .expect("start a");
    let polled = polled_a.notified();
    let task_a = tokio::spawn({
        let client = Arc::clone(&client);
        async move { client.finish_search(started_a, opts).await }
    });
    tokio::time::timeout(Duration::from_secs(5), polled)
        .await
        .expect("search a polled");
    let deleted = deleted_a.notified();
    task_a.abort();
    assert!(task_a.await.expect_err("aborted").is_cancelled());
    tokio::time::timeout(Duration::from_secs(5), deleted)
        .await
        .expect("aborted search a deleted");

    let a_requests = requests_for(&server, SEARCH_A_ID);
    let put_a = a_requests
        .iter()
        .position(|(method, target)| {
            method == "PUT" && target == &format!("/api/v0/searches/{SEARCH_A_ID}")
        })
        .expect("PUT for aborted search a");
    let delete_a = a_requests
        .iter()
        .position(|(method, target)| {
            method == "DELETE" && target == &format!("/api/v0/searches/{SEARCH_A_ID}")
        })
        .expect("DELETE for aborted search a");
    assert!(
        put_a < delete_a,
        "PUT must come before DELETE: {a_requests:?}"
    );

    // 2. Abort search B; its DELETE fails once, so the ID stays recorded for the sweep.
    let started_b = client
        .start_search("Burial Archangel", opts)
        .await
        .expect("start b");
    let polled = polled_b.notified();
    let task_b = tokio::spawn({
        let client = Arc::clone(&client);
        async move { client.finish_search(started_b, opts).await }
    });
    tokio::time::timeout(Duration::from_secs(5), polled)
        .await
        .expect("search b polled");
    let attempted = delete_b_attempted.notified();
    task_b.abort();
    assert!(task_b.await.expect_err("aborted").is_cancelled());
    tokio::time::timeout(Duration::from_secs(5), attempted)
        .await
        .expect("drop cleanup tried to delete search b");

    // 3. The sweep runs even after the shutdown signal fired, and clears only search B.
    shutdown_tx.send(true).expect("signal shutdown");
    let swept = client.cleanup_owned_searches().await.expect("sweep");
    assert_eq!(swept, 1);
    let b_requests = requests_for(&server, SEARCH_B_ID);
    let b_cleanup: Vec<&str> = b_requests
        .iter()
        .filter(|(method, _)| method == "PUT" || method == "DELETE")
        .map(|(method, _)| method.as_str())
        .collect();
    assert_eq!(
        b_cleanup,
        vec!["PUT", "DELETE", "PUT", "DELETE"],
        "drop cleanup then sweep, each PUT before DELETE"
    );
    assert_eq!(
        requests_for(&server, SEARCH_A_ID)
            .iter()
            .filter(|(method, _)| method == "DELETE")
            .count(),
        1,
        "search a was deleted once and is no longer tracked"
    );
    assert_eq!(
        client.cleanup_owned_searches().await.expect("second sweep"),
        0
    );
}

#[tokio::test]
async fn transfer_list_and_removal_error_statuses_map_to_typed_errors() {
    // The list and the cancel/remove
    // endpoints answer 401 for a bad key and 500 only from an unexpected server fault.
    let server = MockSlskdServer::start(vec![
        immediate(MockResponse::json(500, r#""database is locked""#)),
        immediate(MockResponse::empty(401)),
        immediate(MockResponse::json(500, r#""database is locked""#)),
        immediate(MockResponse::empty(401)),
        immediate(MockResponse::json(200, "{}")),
    ])
    .await;
    let (client, _tx) = make_client(&server.base_url);
    let user = PeerUsername::new("peer one").expect("user");
    let id = TransferId::new("e1a2b3c4-5d6e-4f70-8a9b-0c1d2e3f4a5b").expect("id");

    assert!(matches!(
        client.get_downloads(false).await,
        Err(SlskdError::Unavailable {
            reason: UnavailableReason::HttpStatus(500),
            ..
        })
    ));
    assert!(matches!(
        client.get_downloads(false).await,
        Err(SlskdError::Rejected {
            status: Some(401),
            ..
        })
    ));
    assert!(matches!(
        client.remove_download(&user, &id, true).await,
        Err(SlskdError::Unavailable {
            reason: UnavailableReason::HttpStatus(500),
            ..
        })
    ));
    let rejected = client
        .remove_download(&user, &id, false)
        .await
        .expect_err("401");
    assert!(matches!(
        rejected,
        SlskdError::Rejected {
            status: Some(401),
            ..
        }
    ));
    assert_key_not_leaked(&rejected);
    // A list body that is not an array is a protocol error, never an empty list.
    assert!(matches!(
        client.get_downloads(true).await,
        Err(SlskdError::Protocol {
            endpoint: "GET /api/v0/transfers/downloads",
            ..
        })
    ));
}

#[tokio::test]
async fn a_search_dropped_while_its_post_is_in_flight_is_still_stopped_and_deleted() {
    // slskd 0.26.2 stores the request's optional `id` as the search's primary key
    // (`SearchesController.cs:101`), so the
    // adapter records the ID before the POST and can delete a search it never heard back about.
    let post_body = Arc::new(Mutex::new(None::<String>));
    let post_received = Arc::new(Notify::new());
    let deleted = Arc::new(Notify::new());
    let server = {
        let (post_body, post_received, deleted) = (
            Arc::clone(&post_body),
            Arc::clone(&post_received),
            Arc::clone(&deleted),
        );
        MockSlskdServer::start_router(move |req| {
            let (post_body, post_received, deleted) = (
                Arc::clone(&post_body),
                Arc::clone(&post_received),
                Arc::clone(&deleted),
            );
            Box::pin(async move {
                match req.method.as_str() {
                    "POST" => {
                        *post_body.lock().expect("body lock") = Some(req.body.clone());
                        post_received.notify_one();
                        // slskd persists the search but the answer never reaches the client.
                        std::future::pending::<()>().await;
                        None
                    }
                    "PUT" => Some(MockResponse::empty(200)),
                    "DELETE" => {
                        deleted.notify_one();
                        Some(MockResponse::empty(204))
                    }
                    _ => Some(MockResponse::json(500, r#""unexpected request""#)),
                }
            })
        })
        .await
    };

    let (client, _tx) = make_client(&server.base_url);
    let client = Arc::new(client);
    let received = post_received.notified();
    let task = tokio::spawn({
        let client = Arc::clone(&client);
        async move {
            client
                .start_search("Radiohead Creep", fast_search_options())
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), received)
        .await
        .expect("POST reached slskd");
    let body = post_body.lock().expect("body lock").clone().expect("body");
    let sent: serde_json::Value = serde_json::from_str(&body).expect("json body");
    let sent_id = sent["id"].as_str().expect("POST carries an id").to_string();
    assert_eq!(sent_id.len(), 36, "a UUID: {sent_id}");

    let delete_seen = deleted.notified();
    task.abort();
    assert!(task.await.expect_err("aborted").is_cancelled());
    tokio::time::timeout(Duration::from_secs(5), delete_seen)
        .await
        .expect("dropped search deleted");

    let cleanup: Vec<(String, String)> = requests_for(&server, &sent_id);
    assert_eq!(
        cleanup,
        vec![
            ("PUT".to_string(), format!("/api/v0/searches/{sent_id}")),
            ("DELETE".to_string(), format!("/api/v0/searches/{sent_id}")),
        ]
    );
    // The background cleanup may not have read the DELETE answer yet, so the sweep can repeat
    // PUT then DELETE for that one ID (both tolerate 404). Either way the next sweep finds
    // nothing left.
    let swept = client.cleanup_owned_searches().await.expect("sweep");
    assert!(swept <= 1, "only the dropped search can be left: {swept}");
    assert_eq!(
        client.cleanup_owned_searches().await.expect("second sweep"),
        0
    );
}
