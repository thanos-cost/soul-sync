//! Recorded-response loopback HTTP test suite for `HttpAnthropicClient` and `TitleParser`.
//!
//! Every test binds an in-process HTTP/1.1 mock server on `127.0.0.1:0` (ephemeral free port)
//! serving scrubbed Anthropic Messages API responses derived from
//! the documented API. Zero real Anthropic calls and zero
//! real secrets are used.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::Value;
use soulsync_core::app_db::{AppDb, AppDbError};
use soulsync_core::secrets::{InMemorySecretStore, SecretStore, SecretValue};
use soulsync_core::settings::SettingsStore;
use soulsync_sync::settings::EngineSettings;
use soulsync_sync::title_parser::{
    parse_heuristic, AnthropicClient, HttpAnthropicClient, HttpAnthropicConfig, ParsedTitle,
    TitleParseInput, TitleParser, TitleParserError, ANTHROPIC_API_VERSION,
    ANTHROPIC_TITLE_PARSER_MAX_TOKENS, ANTHROPIC_TITLE_PARSER_MODEL, CONTEXT_DESCRIPTION_MAX_CHARS,
    DEFAULT_ANTHROPIC_BASE_URL,
};
use soulsync_test_support::capture_tracing_async;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

const TEST_API_KEY: &str = "sk-ant-test-synthetic-secret-0123456789abcdef";

const RECORDED_SUCCESS_JSON: &str = r#"{
  "id": "msg_01TEST000000000000000001",
  "type": "message",
  "role": "assistant",
  "model": "claude-haiku-5-5",
  "content": [
    {
      "type": "text",
      "text": "{\"artist\":\"Example Artist\",\"title\":\"Example Song\",\"version\":\"Sample Remix\"}"
    }
  ],
  "stop_reason": "end_turn",
  "stop_sequence": null,
  "stop_details": null,
  "usage": {
    "input_tokens": 142,
    "output_tokens": 24
  }
}"#;

const RECORDED_THINKING_THEN_TEXT_JSON: &str = r#"{
  "id": "msg_01TEST000000000000000010",
  "type": "message",
  "role": "assistant",
  "model": "claude-haiku-5-5",
  "content": [
    {
      "type": "thinking",
      "thinking": "",
      "signature": "sig_test_001"
    },
    {
      "type": "text",
      "text": "{\"artist\":\"Burial\",\"title\":\"Archangel\",\"version\":\"\"}"
    }
  ],
  "stop_reason": "end_turn",
  "stop_sequence": null,
  "stop_details": null,
  "usage": {
    "input_tokens": 160,
    "output_tokens": 18
  }
}"#;

const RECORDED_RATE_LIMIT_JSON: &str = r#"{
  "type": "error",
  "error": {
    "type": "rate_limit_error",
    "message": "Number of request tokens has exceeded your per-minute rate limit."
  },
  "request_id": "req_01TEST000000000000000002"
}"#;

const RECORDED_SPEND_LIMIT_JSON: &str = r#"{
  "type": "error",
  "error": {
    "type": "rate_limit_error",
    "message": "You have reached your API usage limits for this month.",
    "details": {
      "error_code": "enforced_spend_limit_reached"
    }
  },
  "request_id": "req_01TEST000000000000000003"
}"#;

const RECORDED_OVERLOADED_JSON: &str = r#"{
  "type": "error",
  "error": {
    "type": "overloaded_error",
    "message": "Overloaded"
  },
  "request_id": "req_01TEST000000000000000004"
}"#;

const RECORDED_INTERNAL_ERROR_JSON: &str = r#"{
  "type": "error",
  "error": {
    "type": "api_error",
    "message": "Internal server error"
  },
  "request_id": "req_01TEST000000000000000006"
}"#;

const RECORDED_BAD_REQUEST_JSON: &str = r#"{
  "type": "error",
  "error": {
    "type": "invalid_request_error",
    "message": "max_tokens: field required"
  },
  "request_id": "req_01TEST000000000000000007"
}"#;

const RECORDED_BILLING_ERROR_JSON: &str = r#"{
  "type": "error",
  "error": {
    "type": "billing_error",
    "message": "Credit balance too low"
  },
  "request_id": "req_01TEST000000000000000008"
}"#;

const RECORDED_PERMISSION_ERROR_JSON: &str = r#"{
  "type": "error",
  "error": {
    "type": "permission_error",
    "message": "Workspace access denied"
  },
  "request_id": "req_01TEST000000000000000009"
}"#;

const RECORDED_REFUSAL_JSON: &str = r#"{
  "id": "msg_01TEST000000000000000011",
  "type": "message",
  "role": "assistant",
  "model": "claude-haiku-5-5",
  "content": [
    {
      "type": "text",
      "text": "I cannot comply with this request."
    }
  ],
  "stop_reason": "refusal",
  "stop_sequence": null,
  "stop_details": {
    "type": "refusal",
    "category": "policy",
    "explanation": "Declined"
  },
  "usage": {
    "input_tokens": 120,
    "output_tokens": 9
  }
}"#;

const RECORDED_MAX_TOKENS_JSON: &str = r#"{
  "id": "msg_01TEST000000000000000012",
  "type": "message",
  "role": "assistant",
  "model": "claude-haiku-5-5",
  "content": [
    {
      "type": "text",
      "text": "{\"artist\":\"Cut"
    }
  ],
  "stop_reason": "max_tokens",
  "stop_sequence": null,
  "stop_details": null,
  "usage": {
    "input_tokens": 120,
    "output_tokens": 128
  }
}"#;

// ---------------------------------------------------------------------------
// In-process loopback HTTP/1.1 mock server (`127.0.0.1:0` only)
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
    headers: Vec<(String, String)>,
    body: String,
}

impl MockResponse {
    fn json(status: u16, body: impl Into<String>) -> Self {
        Self {
            status,
            reason: status_reason(status),
            headers: vec![(
                "content-type".to_string(),
                "application/json; charset=utf-8".to_string(),
            )],
            body: body.into(),
        }
    }

    fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

fn status_reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        402 => "Payment Required",
        403 => "Forbidden",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        529 => "Overloaded",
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

struct MockAnthropicServer {
    base_url: String,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockAnthropicServer {
    async fn start(handlers: Vec<AsyncHandler>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback mock server on 127.0.0.1:0");
        let addr = listener.local_addr().expect("mock server local_addr");
        let base_url = format!("http://{addr}");

        let queue = Arc::new(Mutex::new(VecDeque::from(handlers)));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let reqs_clone = requests.clone();

        let task = tokio::spawn(async move {
            while let Ok((stream, _peer)) = listener.accept().await {
                let queue_clone = queue.clone();
                let reqs_inner = reqs_clone.clone();
                tokio::spawn(async move {
                    handle_connection(stream, queue_clone, reqs_inner).await;
                });
            }
        });

        Self {
            base_url,
            requests,
            task,
        }
    }

    fn captured_requests(&self) -> Vec<CapturedRequest> {
        self.requests.lock().expect("lock requests").clone()
    }
}

impl Drop for MockAnthropicServer {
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

    let handler = {
        let mut guard = queue.lock().expect("lock handler queue");
        guard.pop_front()
    };

    let response = match handler {
        Some(h) => h(req).await,
        None => Some(MockResponse::json(
            500,
            r#"{"type":"error","error":{"type":"api_error","message":"unexpected extra request"}}"#,
        )),
    };

    if let Some(resp) = response {
        let mut raw = format!(
            "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
            resp.status,
            resp.reason,
            resp.body.len()
        );
        for (k, v) in &resp.headers {
            raw.push_str(&format!("{k}: {v}\r\n"));
        }
        raw.push_str("\r\n");
        raw.push_str(&resp.body);
        let _ = stream.write_all(raw.as_bytes()).await;
        let _ = stream.shutdown().await;
    }
}

async fn read_http_request(stream: &mut TcpStream) -> Option<CapturedRequest> {
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 2048];

    let header_end = loop {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };

    let header_text = String::from_utf8_lossy(&buf[..header_end - 4]).to_string();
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

    while buf.len() < header_end + content_length {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }

    let body_bytes = &buf[header_end..buf.len().min(header_end + content_length)];
    let body = String::from_utf8_lossy(body_bytes).to_string();

    Some(CapturedRequest {
        method,
        raw_target,
        headers,
        body,
    })
}

fn test_config(base_url: &str) -> HttpAnthropicConfig {
    HttpAnthropicConfig {
        base_url: base_url.to_string(),
        ..HttpAnthropicConfig::default()
    }
}

fn test_api_key() -> SecretValue {
    SecretValue::new(TEST_API_KEY).expect("non-blank test api key")
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn youtube_title_sends_verified_headers_body_and_decodes_structured_output() {
    let server = MockAnthropicServer::start(vec![immediate(
        MockResponse::json(200, RECORDED_SUCCESS_JSON)
            .with_header("request-id", "req_01TEST000000000000000001"),
    )])
    .await;

    let client = HttpAnthropicClient::new(test_config(&server.base_url)).expect("build client");
    let input = TitleParseInput::youtube_title(
        "Example Artist - Example Song (Sample Remix) (Official Audio)",
    );

    let parsed = client
        .parse_title(&test_api_key(), &input)
        .await
        .expect("parse title succeeds");

    assert_eq!(
        parsed,
        ParsedTitle {
            artist: "Example Artist".to_string(),
            title: "Example Song".to_string(),
            version: Some("Sample Remix".to_string()),
        }
    );

    let captured = server.captured_requests();
    assert_eq!(captured.len(), 1);
    let req = &captured[0];
    assert_eq!(req.method, "POST");
    assert_eq!(req.raw_target, "/v1/messages");
    assert_eq!(
        req.headers.get("x-api-key").map(String::as_str),
        Some(TEST_API_KEY)
    );
    assert_eq!(
        req.headers.get("anthropic-version").map(String::as_str),
        Some(ANTHROPIC_API_VERSION)
    );
    assert!(
        req.headers
            .get("content-type")
            .is_some_and(|v| v.starts_with("application/json")),
        "missing application/json content-type: {:?}",
        req.headers
    );
    assert!(
        !req.headers.contains_key("anthropic-beta"),
        "GA output_config.format must not send anthropic-beta header"
    );

    let body: Value = serde_json::from_str(&req.body).expect("request body is valid JSON");
    assert_eq!(body["model"], ANTHROPIC_TITLE_PARSER_MODEL);
    assert_eq!(body["max_tokens"], ANTHROPIC_TITLE_PARSER_MAX_TOKENS);
    assert_eq!(body["thinking"]["type"], "disabled");
    assert!(body.get("temperature").is_none());
    assert!(body.get("top_p").is_none());
    assert!(body.get("top_k").is_none());
    assert!(body.get("output_format").is_none());

    let system = body["system"].as_str().expect("system string");
    assert!(system.contains("Given a YouTube video title, extract the artist"));
    assert!(system.contains("Flume - Say It (Illenium Remix)"));
    assert_eq!(
        body["messages"].as_array().expect("messages array").len(),
        1
    );
    assert_eq!(body["messages"][0]["role"], "user");
    assert_eq!(
        body["messages"][0]["content"],
        "Example Artist - Example Song (Sample Remix) (Official Audio)"
    );

    let format = &body["output_config"]["format"];
    assert_eq!(format["type"], "json_schema");
    let schema = &format["schema"];
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(
        schema["required"],
        serde_json::json!(["artist", "title", "version"])
    );
    assert_eq!(schema["properties"]["artist"]["type"], "string");
    assert_eq!(schema["properties"]["title"]["type"], "string");
    assert_eq!(schema["properties"]["version"]["type"], "string");
}

#[tokio::test]
async fn context_prompt_truncates_unicode_description_to_500_chars_and_uses_none_placeholder() {
    let server = MockAnthropicServer::start(vec![
        immediate(MockResponse::json(200, RECORDED_SUCCESS_JSON)),
        immediate(MockResponse::json(200, RECORDED_SUCCESS_JSON)),
    ])
    .await;

    let client = HttpAnthropicClient::new(test_config(&server.base_url)).expect("build client");
    let long_desc = "é".repeat(650);

    let with_desc =
        TitleParseInput::youtube_title_with_context("Back Around", "half·alive - Topic", long_desc);
    client
        .parse_title(&test_api_key(), &with_desc)
        .await
        .expect("context call with long description");

    let empty_desc =
        TitleParseInput::youtube_title_with_context("Back Around", "half·alive - Topic", "");
    client
        .parse_title(&test_api_key(), &empty_desc)
        .await
        .expect("context call with empty description");

    let captured = server.captured_requests();
    assert_eq!(captured.len(), 2);

    let body0: Value = serde_json::from_str(&captured[0].body).expect("body0 JSON");
    let sys0 = body0["system"].as_str().expect("sys0");
    assert!(sys0.contains("channel name and video description"));
    let content0 = body0["messages"][0]["content"].as_str().expect("content0");
    let expected_500 = "é".repeat(CONTEXT_DESCRIPTION_MAX_CHARS);
    assert_eq!(
        content0,
        format!("Video title: Back Around\nChannel name: half·alive - Topic\nDescription: {expected_500}")
    );

    let body1: Value = serde_json::from_str(&captured[1].body).expect("body1 JSON");
    let content1 = body1["messages"][0]["content"].as_str().expect("content1");
    assert_eq!(
        content1,
        "Video title: Back Around\nChannel name: half·alive - Topic\nDescription: (none)"
    );
}

#[tokio::test]
async fn textfile_prompt_selects_text_content_block_past_thinking_block() {
    let server = MockAnthropicServer::start(vec![immediate(MockResponse::json(
        200,
        RECORDED_THINKING_THEN_TEXT_JSON,
    ))])
    .await;

    let client = HttpAnthropicClient::new(test_config(&server.base_url)).expect("build client");
    let input = TitleParseInput::textfile_line("01. Burial Archangel");

    let parsed = client
        .parse_title(&test_api_key(), &input)
        .await
        .expect("decode text block after thinking block");

    assert_eq!(
        parsed,
        ParsedTitle {
            artist: "Burial".to_string(),
            title: "Archangel".to_string(),
            version: None,
        }
    );

    let captured = server.captured_requests();
    assert_eq!(captured.len(), 1);
    let body: Value = serde_json::from_str(&captured[0].body).expect("request body JSON");
    let sys = body["system"].as_str().expect("system string");
    assert!(sys.contains("Strip leading track numbers"));
    assert_eq!(body["messages"][0]["content"], "01. Burial Archangel");
}

#[tokio::test]
async fn retries_429_honoring_retry_after_header_then_succeeds() {
    let server = MockAnthropicServer::start(vec![
        immediate(
            MockResponse::json(429, RECORDED_RATE_LIMIT_JSON)
                .with_header("retry-after", "1")
                .with_header("request-id", "req_01TEST000000000000000002"),
        ),
        immediate(MockResponse::json(200, RECORDED_SUCCESS_JSON)),
    ])
    .await;

    let client = HttpAnthropicClient::new(test_config(&server.base_url)).expect("build client");
    let input = TitleParseInput::youtube_title("Example Artist - Example Song");

    let started = Instant::now();
    let parsed = client
        .parse_title(&test_api_key(), &input)
        .await
        .expect("429 retry should succeed");
    let elapsed = started.elapsed();

    assert_eq!(parsed.artist, "Example Artist");
    assert_eq!(server.captured_requests().len(), 2);
    assert!(
        elapsed >= Duration::from_millis(850),
        "expected retry-after: 1 delay (>= 850ms), observed {elapsed:?}"
    );
}

#[tokio::test]
async fn retries_529_and_500_then_succeeds_and_bounds_retries_on_exhaustion() {
    // Subcase A: 529 -> 500 -> 200 succeeds within max_retries = 3.
    let server = MockAnthropicServer::start(vec![
        immediate(
            MockResponse::json(529, RECORDED_OVERLOADED_JSON).with_header("retry-after", "0"),
        ),
        immediate(
            MockResponse::json(500, RECORDED_INTERNAL_ERROR_JSON).with_header("retry-after", "0"),
        ),
        immediate(MockResponse::json(200, RECORDED_SUCCESS_JSON)),
    ])
    .await;

    let client = HttpAnthropicClient::new(test_config(&server.base_url)).expect("build client");
    let parsed = client
        .parse_title(
            &test_api_key(),
            &TitleParseInput::youtube_title("Example Artist - Example Song"),
        )
        .await
        .expect("transient 529/500 should recover");
    assert_eq!(parsed.artist, "Example Artist");
    assert_eq!(server.captured_requests().len(), 3);

    // Subcase B: bounded exhaustion with max_retries = 2 -> exactly 3 total attempts.
    let exhausted = MockAnthropicServer::start(vec![
        immediate(
            MockResponse::json(529, RECORDED_OVERLOADED_JSON).with_header("retry-after", "0"),
        ),
        immediate(
            MockResponse::json(529, RECORDED_OVERLOADED_JSON).with_header("retry-after", "0"),
        ),
        immediate(
            MockResponse::json(529, RECORDED_OVERLOADED_JSON).with_header("retry-after", "0"),
        ),
        immediate(MockResponse::json(200, RECORDED_SUCCESS_JSON)),
    ])
    .await;

    let mut cfg = test_config(&exhausted.base_url);
    cfg.max_retries = 2;
    let bounded_client = HttpAnthropicClient::new(cfg).expect("build bounded client");
    let err = bounded_client
        .parse_title(
            &test_api_key(),
            &TitleParseInput::youtube_title("Example Artist - Example Song"),
        )
        .await
        .expect_err("exhausted retries must fail");

    assert!(
        matches!(
            err,
            TitleParserError::Overloaded {
                request_id: Some(ref id),
                ..
            } if id == "req_01TEST000000000000000004"
        ),
        "expected Overloaded error with request_id, got {err:?}"
    );
    assert_eq!(exhausted.captured_requests().len(), 3);

    // Subcase C: 500 without retry-after uses exponential backoff and succeeds on retry.
    let backoff_server = MockAnthropicServer::start(vec![
        immediate(MockResponse::json(500, RECORDED_INTERNAL_ERROR_JSON)),
        immediate(MockResponse::json(200, RECORDED_SUCCESS_JSON)),
    ])
    .await;
    let mut backoff_cfg = test_config(&backoff_server.base_url);
    backoff_cfg.max_retries = 1;
    let backoff_client = HttpAnthropicClient::new(backoff_cfg).expect("build backoff client");
    let t0 = Instant::now();
    backoff_client
        .parse_title(
            &test_api_key(),
            &TitleParseInput::youtube_title("Example Artist - Example Song"),
        )
        .await
        .expect("backoff retry should succeed");
    assert_eq!(backoff_server.captured_requests().len(), 2);
    assert!(
        t0.elapsed() >= Duration::from_millis(300),
        "expected exponential backoff delay without retry-after, observed {:?}",
        t0.elapsed()
    );
}

#[tokio::test]
async fn x_should_retry_false_and_enforced_spend_limit_429_do_not_retry() {
    // x-should-retry: false overrides retryable status 500.
    let server_directive = MockAnthropicServer::start(vec![
        immediate(
            MockResponse::json(500, RECORDED_INTERNAL_ERROR_JSON)
                .with_header("x-should-retry", "false"),
        ),
        immediate(MockResponse::json(200, RECORDED_SUCCESS_JSON)),
    ])
    .await;

    let client =
        HttpAnthropicClient::new(test_config(&server_directive.base_url)).expect("build client");
    let err = client
        .parse_title(
            &test_api_key(),
            &TitleParseInput::youtube_title("Example Artist - Example Song"),
        )
        .await
        .expect_err("x-should-retry: false must not retry");
    assert!(matches!(
        err,
        TitleParserError::ApiError { status: 500, .. }
    ));
    assert_eq!(server_directive.captured_requests().len(), 1);

    // 429 with enforced_spend_limit_reached maps to non-retryable BillingOrSpendLimit.
    let spend_server = MockAnthropicServer::start(vec![
        immediate(MockResponse::json(429, RECORDED_SPEND_LIMIT_JSON)),
        immediate(MockResponse::json(200, RECORDED_SUCCESS_JSON)),
    ])
    .await;

    let spend_client =
        HttpAnthropicClient::new(test_config(&spend_server.base_url)).expect("build client");
    let spend_err = spend_client
        .parse_title(
            &test_api_key(),
            &TitleParseInput::youtube_title("Example Artist - Example Song"),
        )
        .await
        .expect_err("spend cap 429 must not retry");
    assert!(
        matches!(
            spend_err,
            TitleParserError::BillingOrSpendLimit {
                status: 429,
                error_code: Some(ref code),
                request_id: Some(ref req_id),
                ..
            } if code == "enforced_spend_limit_reached"
                && req_id == "req_01TEST000000000000000003"
        ),
        "expected BillingOrSpendLimit, got {spend_err:?}"
    );
    assert_eq!(spend_server.captured_requests().len(), 1);
}

#[tokio::test]
async fn non_retryable_client_errors_map_cleanly_and_never_leak_api_key() {
    // Adversarial 401 response echoes the exact secret API key in its error message.
    let echoing_401 = format!(
        r#"{{"type":"error","error":{{"type":"authentication_error","message":"invalid x-api-key {TEST_API_KEY}"}},"request_id":"req_01TEST000000000000000005"}}"#
    );

    let server = MockAnthropicServer::start(vec![
        immediate(MockResponse::json(401, echoing_401)),
        immediate(MockResponse::json(400, RECORDED_BAD_REQUEST_JSON)),
        immediate(MockResponse::json(402, RECORDED_BILLING_ERROR_JSON)),
        immediate(MockResponse::json(403, RECORDED_PERMISSION_ERROR_JSON)),
    ])
    .await;

    let client = HttpAnthropicClient::new(test_config(&server.base_url)).expect("build client");
    let input = TitleParseInput::youtube_title("Example Artist - Example Song");
    let key = test_api_key();

    let err_401 = client
        .parse_title(&key, &input)
        .await
        .expect_err("401 must fail");
    assert!(matches!(err_401, TitleParserError::Unauthorized { .. }));
    assert!(
        !format!("{err_401}").contains(TEST_API_KEY),
        "Display leaked API key: {err_401}"
    );
    assert!(
        !format!("{err_401:?}").contains(TEST_API_KEY),
        "Debug leaked API key: {err_401:?}"
    );
    assert!(
        !format!("{client:?}").contains(TEST_API_KEY),
        "client Debug leaked API key: {client:?}"
    );

    let err_400 = client
        .parse_title(&key, &input)
        .await
        .expect_err("400 must fail");
    assert!(matches!(
        err_400,
        TitleParserError::ApiError {
            status: 400,
            error_type: Some(ref ty),
            ..
        } if ty == "invalid_request_error"
    ));

    let err_402 = client
        .parse_title(&key, &input)
        .await
        .expect_err("402 must fail");
    assert!(matches!(
        err_402,
        TitleParserError::BillingOrSpendLimit { status: 402, .. }
    ));

    let err_403 = client
        .parse_title(&key, &input)
        .await
        .expect_err("403 must fail");
    assert!(matches!(err_403, TitleParserError::Unauthorized { .. }));

    // Each non-retryable status must make exactly one HTTP request.
    assert_eq!(server.captured_requests().len(), 4);
}

#[tokio::test]
async fn refusal_max_tokens_and_malformed_json_return_typed_errors_without_retrying() {
    let malformed_text = r#"{
      "id": "msg_bad_json",
      "type": "message",
      "role": "assistant",
      "model": "claude-haiku-5-5",
      "content": [{"type": "text", "text": "not valid json"}],
      "stop_reason": "end_turn",
      "usage": {"input_tokens": 10, "output_tokens": 5}
    }"#;
    let missing_text_block = r#"{
      "id": "msg_no_text",
      "type": "message",
      "role": "assistant",
      "model": "claude-haiku-5-5",
      "content": [{"type": "thinking", "thinking": ""}],
      "stop_reason": "end_turn",
      "usage": {"input_tokens": 10, "output_tokens": 5}
    }"#;

    let server = MockAnthropicServer::start(vec![
        immediate(
            MockResponse::json(200, RECORDED_REFUSAL_JSON)
                .with_header("request-id", "req_refusal_01"),
        ),
        immediate(
            MockResponse::json(200, RECORDED_MAX_TOKENS_JSON)
                .with_header("request-id", "req_max_01"),
        ),
        immediate(MockResponse::json(200, malformed_text)),
        immediate(MockResponse::json(200, missing_text_block)),
    ])
    .await;

    let client = HttpAnthropicClient::new(test_config(&server.base_url)).expect("build client");
    let input = TitleParseInput::youtube_title("Example Artist - Example Song");
    let key = test_api_key();

    let refusal_err = client
        .parse_title(&key, &input)
        .await
        .expect_err("refusal must error");
    assert!(matches!(
        refusal_err,
        TitleParserError::UnexpectedStopReason {
            ref stop_reason,
            request_id: Some(ref req_id),
        } if stop_reason == "refusal" && req_id == "req_refusal_01"
    ));

    let max_tokens_err = client
        .parse_title(&key, &input)
        .await
        .expect_err("max_tokens must error");
    assert!(matches!(
        max_tokens_err,
        TitleParserError::UnexpectedStopReason {
            ref stop_reason,
            ..
        } if stop_reason == "max_tokens"
    ));

    let malformed_err = client
        .parse_title(&key, &input)
        .await
        .expect_err("malformed text JSON must error");
    assert!(matches!(
        malformed_err,
        TitleParserError::InvalidResponse { .. }
    ));

    let missing_text_err = client
        .parse_title(&key, &input)
        .await
        .expect_err("missing text block must error");
    assert!(matches!(
        missing_text_err,
        TitleParserError::InvalidResponse { .. }
    ));

    assert_eq!(server.captured_requests().len(), 4);
}

#[tokio::test]
async fn timeout_retries_bounded_and_returns_transport_error_without_leaking_key() {
    let stall_handler = || -> AsyncHandler {
        Box::new(|_req| {
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(2)).await;
                Some(MockResponse::json(200, RECORDED_SUCCESS_JSON))
            })
        })
    };

    let server = MockAnthropicServer::start(vec![stall_handler(), stall_handler()]).await;

    let mut cfg = test_config(&server.base_url);
    cfg.timeout = Duration::from_millis(120);
    cfg.max_retries = 1;
    let client = HttpAnthropicClient::new(cfg).expect("build timeout client");

    let err = client
        .parse_title(
            &test_api_key(),
            &TitleParseInput::youtube_title("Example Artist - Example Song"),
        )
        .await
        .expect_err("stalled server must time out");

    assert!(
        matches!(err, TitleParserError::Transport(_)),
        "expected Transport timeout error, got {err:?}"
    );
    assert!(!format!("{err}").contains(TEST_API_KEY));
    assert!(!format!("{err:?}").contains(TEST_API_KEY));
    assert_eq!(server.captured_requests().len(), 2);
}

#[tokio::test]
async fn title_parser_with_http_client_falls_back_on_key_absence_and_api_failure_without_db_lock() {
    let entered_http = Arc::new(Notify::new());
    let release_http = Arc::new(Notify::new());
    let entered_clone = entered_http.clone();
    let release_clone = release_http.clone();

    let gated_success: AsyncHandler = Box::new(move |_req| {
        Box::pin(async move {
            entered_clone.notify_one();
            release_clone.notified().await;
            Some(MockResponse::json(200, RECORDED_SUCCESS_JSON))
        })
    });

    let server = MockAnthropicServer::start(vec![
        gated_success,
        immediate(MockResponse::json(401, r#"{"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}"#)),
        immediate(MockResponse::json(200, RECORDED_REFUSAL_JSON)),
    ])
    .await;

    let db = Arc::new(
        AppDb::open_in_memory(&[soulsync_core::core_migrations()]).expect("open in-memory app db"),
    );
    let settings_store = SettingsStore::new(db.clone());
    let secret_store: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::new());
    let engine_settings = EngineSettings::new(settings_store, secret_store);

    let http_client =
        Arc::new(HttpAnthropicClient::new(test_config(&server.base_url)).expect("build client"));
    let parser = TitleParser::new(engine_settings.clone(), http_client);
    let input = TitleParseInput::youtube_title("Flume - Say It (Illenium Remix) [Official Audio]");

    // 1. Key absent -> heuristic fallback, zero HTTP calls.
    let no_key = parser.parse(&input).await.expect("parse without key");
    assert_eq!(no_key, parse_heuristic(&input));
    assert_eq!(parser.anthropic_call_count(), 0);
    assert_eq!(server.captured_requests().len(), 0);

    // 2. Key configured -> HTTP call runs while AppDb read & write locks remain completely free.
    engine_settings
        .set_anthropic_api_key(Some(TEST_API_KEY))
        .expect("store key");

    let parser_bg = parser.clone();
    let input_bg = input.clone();
    let parse_handle = tokio::spawn(async move { parser_bg.parse(&input_bg).await });

    tokio::time::timeout(Duration::from_secs(5), entered_http.notified())
        .await
        .expect("HTTP request should start promptly");
    // Acquire BOTH read and writer locks on AppDb while the HTTP request is in flight.
    let count: i64 = db
        .read(|conn| {
            conn.query_row("SELECT COUNT(*) FROM settings", [], |row| row.get(0))
                .map_err(AppDbError::from)
        })
        .expect("AppDb read lock must not be held during HTTP");
    assert!(count >= 0);

    db.transaction(|tx| {
        tx.execute(
            "INSERT OR IGNORE INTO settings (key, value) VALUES ('ui.http_lock_probe', 'ok')",
            [],
        )
        .map_err(AppDbError::from)?;
        Ok::<(), AppDbError>(())
    })
    .expect("AppDb write lock must not be held during HTTP");

    release_http.notify_one();
    let from_api = parse_handle
        .await
        .expect("join parse task")
        .expect("parse via HTTP succeeds");
    assert_eq!(from_api.artist, "Example Artist");
    assert_eq!(from_api.title, "Example Song");
    assert_eq!(from_api.version.as_deref(), Some("Sample Remix"));
    assert_eq!(parser.anthropic_call_count(), 1);

    // 3. HTTP 401 -> falls back cleanly to parse_heuristic without dropping the track.
    let on_401 = parser.parse(&input).await.expect("401 falls back");
    assert_eq!(on_401, parse_heuristic(&input));
    assert_eq!(parser.anthropic_call_count(), 2);

    // 4. HTTP 200 refusal -> falls back cleanly to parse_heuristic.
    let on_refusal = parser.parse(&input).await.expect("refusal falls back");
    assert_eq!(on_refusal, parse_heuristic(&input));
    assert_eq!(parser.anthropic_call_count(), 3);

    assert_eq!(server.captured_requests().len(), 3);
}

#[test]
fn client_builder_rejects_invalid_config_values() {
    let empty_url = HttpAnthropicConfig {
        base_url: "   ".to_string(),
        ..Default::default()
    };
    assert!(matches!(
        HttpAnthropicClient::new(empty_url),
        Err(TitleParserError::HttpClientBuild(_))
    ));

    let bad_scheme = HttpAnthropicConfig {
        base_url: "ftp://example.com".to_string(),
        ..Default::default()
    };
    assert!(matches!(
        HttpAnthropicClient::new(bad_scheme),
        Err(TitleParserError::HttpClientBuild(_))
    ));

    let zero_timeout = HttpAnthropicConfig {
        timeout: Duration::ZERO,
        ..Default::default()
    };
    assert!(matches!(
        HttpAnthropicClient::new(zero_timeout),
        Err(TitleParserError::HttpClientBuild(_))
    ));

    let zero_tokens = HttpAnthropicConfig {
        max_tokens: 0,
        ..Default::default()
    };
    assert!(matches!(
        HttpAnthropicClient::new(zero_tokens),
        Err(TitleParserError::HttpClientBuild(_))
    ));

    let empty_model = HttpAnthropicConfig {
        model: "  ".to_string(),
        ..Default::default()
    };
    assert!(matches!(
        HttpAnthropicClient::new(empty_model),
        Err(TitleParserError::HttpClientBuild(_))
    ));

    let empty_version = HttpAnthropicConfig {
        api_version: String::new(),
        ..Default::default()
    };
    assert!(matches!(
        HttpAnthropicClient::new(empty_version),
        Err(TitleParserError::HttpClientBuild(_))
    ));
}

#[test]
fn default_client_uses_verified_production_defaults() {
    let client = HttpAnthropicClient::default_client().expect("build default Anthropic client");
    assert_eq!(client.base_url(), DEFAULT_ANTHROPIC_BASE_URL);
    assert_eq!(client.model_id(), ANTHROPIC_TITLE_PARSER_MODEL);
    assert_eq!(ANTHROPIC_TITLE_PARSER_MODEL, "claude-haiku-5-5");
    assert_eq!(ANTHROPIC_API_VERSION, "2026-10-21");
}

#[tokio::test]
async fn tracing_logs_record_model_and_call_counts_and_never_contain_api_key() {
    let echoing_401 = format!(
        r#"{{"type":"error","error":{{"type":"authentication_error","message":"bad key {TEST_API_KEY}"}},"request_id":"req_{TEST_API_KEY}"}}"#
    );
    let server = MockAnthropicServer::start(vec![
        immediate(MockResponse::json(200, RECORDED_SUCCESS_JSON)),
        immediate(
            MockResponse::json(401, echoing_401)
                .with_header("request-id", format!("hdr_{TEST_API_KEY}")),
        ),
    ])
    .await;

    let db = Arc::new(
        AppDb::open_in_memory(&[soulsync_core::core_migrations()]).expect("open in-memory app db"),
    );
    let settings =
        EngineSettings::new(SettingsStore::new(db), Arc::new(InMemorySecretStore::new()));
    settings
        .set_anthropic_api_key(Some(TEST_API_KEY))
        .expect("store key");

    let client =
        Arc::new(HttpAnthropicClient::new(test_config(&server.base_url)).expect("build client"));
    let parser = TitleParser::new(settings, client);

    let ((), events) = capture_tracing_async(async {
        let ok = parser
            .parse(&TitleParseInput::youtube_title(
                "Example Artist - Example Song",
            ))
            .await
            .expect("first parse succeeds");
        assert_eq!(ok.artist, "Example Artist");

        let fallback = parser
            .parse(&TitleParseInput::youtube_title(
                "Flume - Say It (Illenium Remix)",
            ))
            .await
            .expect("second parse falls back");
        assert_eq!(fallback.artist, "Flume");
    })
    .await;

    assert!(
        events.iter().any(|line| line.starts_with("INFO ")
            && line.contains(ANTHROPIC_TITLE_PARSER_MODEL)
            && line.contains("anthropic_calls=1")),
        "expected info log with model ID and anthropic_calls=1, got: {events:?}"
    );
    assert!(
        events.iter().any(|line| line.starts_with("WARN ")
            && line.contains(ANTHROPIC_TITLE_PARSER_MODEL)
            && line.contains("anthropic_calls=2")),
        "expected warn log on fallback with anthropic_calls=2, got: {events:?}"
    );
    for line in &events {
        assert!(
            !line.contains(TEST_API_KEY),
            "tracing log leaked Anthropic API key: {line}"
        );
    }
}

#[tokio::test]
async fn tracing_capture_survives_unsubscribed_thread_registering_callsites_and_stays_isolated() {
    let db = Arc::new(
        AppDb::open_in_memory(&[soulsync_core::core_migrations()]).expect("open in-memory app db"),
    );
    let settings =
        EngineSettings::new(SettingsStore::new(db), Arc::new(InMemorySecretStore::new()));
    settings
        .set_anthropic_api_key(Some(TEST_API_KEY))
        .expect("store key");
    let fake = Arc::new(soulsync_sync::title_parser::FakeAnthropicClient::new());
    fake.set_default_response(Some(ParsedTitle::normalized(
        "Example Artist",
        "Example Song",
        None,
    )))
    .expect("set default");
    let parser = TitleParser::new(settings, fake.clone());

    let ((), events) = capture_tracing_async(async {
        // Trigger TitleParser's info! and warn! callsites from another thread that has no local
        // subscriber while this capture is active. Without the shared global `Interest::sometimes()`
        // fallback, `tracing-core`'s `Rebuilder::JustOne` fast path caches `Interest::never()`.
        std::thread::spawn(|| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build runtime");
            rt.block_on(async {
                let db = Arc::new(
                    AppDb::open_in_memory(&[soulsync_core::core_migrations()])
                        .expect("open in-memory app db"),
                );
                let settings = EngineSettings::new(
                    SettingsStore::new(db),
                    Arc::new(InMemorySecretStore::new()),
                );
                settings
                    .set_anthropic_api_key(Some(TEST_API_KEY))
                    .expect("store key");
                let fake = Arc::new(soulsync_sync::title_parser::FakeAnthropicClient::new());
                fake.set_default_response(Some(ParsedTitle::normalized(
                    "Other Artist",
                    "Other Song",
                    None,
                )))
                .expect("set default");
                let parser = TitleParser::new(settings, fake.clone());
                let _ = parser
                    .parse(&TitleParseInput::youtube_title("Other Artist - Other Song"))
                    .await
                    .expect("other thread ok parse");
                fake.set_error(Some(TitleParserError::Unauthorized {
                    request_id: None,
                    message: "other-thread-marker".to_string(),
                }))
                .expect("set other thread error");
                let _ = parser
                    .parse(&TitleParseInput::youtube_title("Other Artist - Other Song"))
                    .await
                    .expect("other thread fallback parse");
            });
        })
        .join()
        .expect("join unsubscribed thread");

        let ok = parser
            .parse(&TitleParseInput::youtube_title(
                "Example Artist - Example Song",
            ))
            .await
            .expect("first parse succeeds");
        assert_eq!(ok.artist, "Example Artist");

        fake.set_error(Some(TitleParserError::Unauthorized {
            request_id: None,
            message: "this-thread-marker".to_string(),
        }))
        .expect("set this thread error");
        let fallback = parser
            .parse(&TitleParseInput::youtube_title("Flume - Say It"))
            .await
            .expect("second parse falls back");
        assert_eq!(fallback.artist, "Flume");
    })
    .await;

    assert!(
        events.iter().any(|line| line.starts_with("INFO ")
            && line.contains(ANTHROPIC_TITLE_PARSER_MODEL)
            && line.contains("anthropic_calls=1")),
        "expected info log after unsubscribed thread registered callsite, got: {events:?}"
    );
    assert!(
        events.iter().any(|line| line.starts_with("WARN ")
            && line.contains(ANTHROPIC_TITLE_PARSER_MODEL)
            && line.contains("anthropic_calls=2")
            && line.contains("this-thread-marker")),
        "expected warn log after unsubscribed thread registered callsite, got: {events:?}"
    );
    assert!(
        events
            .iter()
            .all(|line| !line.contains("other-thread-marker")),
        "events from unsubscribed thread leaked into capture: {events:?}"
    );
}

#[tokio::test]
async fn retry_after_exceeding_cap_fails_fast_without_sleeping() {
    let server = MockAnthropicServer::start(vec![
        immediate(
            MockResponse::json(429, RECORDED_RATE_LIMIT_JSON)
                .with_header("retry-after", "60")
                .with_header("request-id", "req_long_retry_after"),
        ),
        immediate(MockResponse::json(200, RECORDED_SUCCESS_JSON)),
    ])
    .await;

    let client = HttpAnthropicClient::new(test_config(&server.base_url)).expect("build client");
    let started = Instant::now();
    let err = client
        .parse_title(
            &test_api_key(),
            &TitleParseInput::youtube_title("Example Artist - Example Song"),
        )
        .await
        .expect_err("retry-after: 60 must fail fast");

    assert!(matches!(
        err,
        TitleParserError::RateLimited {
            retry_after_secs: Some(60),
            ..
        }
    ));
    assert_eq!(server.captured_requests().len(), 1);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "retry-after: 60 must not sleep; elapsed {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn textfile_sync_against_timing_out_server_bounds_http_requests_and_wall_clock_time() {
    use soulsync_sync::songs::SearchMode;
    use soulsync_sync::sources::{FetchContext, TextFileSource};

    let stall_handler = || -> AsyncHandler {
        Box::new(|_req| {
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(5)).await;
                Some(MockResponse::json(200, RECORDED_SUCCESS_JSON))
            })
        })
    };

    // Provide enough stall handlers to catch unguarded per-line retries if breaker were missing.
    let handlers: Vec<AsyncHandler> = (0..10).map(|_| stall_handler()).collect();
    let server = MockAnthropicServer::start(handlers).await;

    let db = Arc::new(
        AppDb::open_in_memory(&[soulsync_core::core_migrations()]).expect("open in-memory app db"),
    );
    let settings =
        EngineSettings::new(SettingsStore::new(db), Arc::new(InMemorySecretStore::new()));
    settings
        .set_anthropic_api_key(Some(TEST_API_KEY))
        .expect("store key");

    let mut cfg = test_config(&server.base_url);
    cfg.timeout = Duration::from_millis(80);
    cfg.max_retries = 1;
    let client = Arc::new(HttpAnthropicClient::new(cfg).expect("build timing-out client"));
    let parser = TitleParser::new(settings, client);

    let twenty_lines: String = (1..=20)
        .map(|i| format!("Song {i} by Artist {i}"))
        .collect::<Vec<_>>()
        .join("\n");

    let started = Instant::now();
    let (entries, events) = capture_tracing_async(async {
        TextFileSource::new()
            .fetch_with_parser(
                &twenty_lines,
                SearchMode::Track,
                &FetchContext::default(),
                &parser,
            )
            .await
            .expect("textfile sync falls back to heuristic")
    })
    .await;
    let elapsed = started.elapsed();

    assert_eq!(entries.len(), 20);
    assert_eq!(entries[0].artist, "Artist 1");
    assert_eq!(entries[19].artist, "Artist 20");
    // Only the first title should hit the HTTP client (1 initial attempt + 1 retry = 2 requests);
    // lines 2..20 must use the heuristic parser with zero HTTP requests.
    assert_eq!(server.captured_requests().len(), 2);
    assert!(
        elapsed < Duration::from_secs(3),
        "bounded timeout sync took too long: {elapsed:?}"
    );
    let warnings: Vec<&String> = events
        .iter()
        .filter(|line| line.starts_with("WARN "))
        .collect();
    assert_eq!(
        warnings.len(),
        1,
        "expected exactly 1 warning for tripped breaker, got: {warnings:?}"
    );
    for line in &events {
        assert!(!line.contains(TEST_API_KEY), "log leaked API key: {line}");
    }
}

#[tokio::test]
async fn redirect_to_another_origin_is_not_followed_and_never_receives_the_api_key() {
    let target = MockAnthropicServer::start(vec![immediate(MockResponse::json(
        200,
        RECORDED_SUCCESS_JSON,
    ))])
    .await;
    let origin = MockAnthropicServer::start(vec![immediate(
        MockResponse::json(307, "{}")
            .with_header("location", format!("{}/v1/messages", target.base_url)),
    )])
    .await;

    let client = HttpAnthropicClient::new(test_config(&origin.base_url)).expect("build client");
    let err = client
        .parse_title(
            &test_api_key(),
            &TitleParseInput::youtube_title("Example Artist - Example Song"),
        )
        .await
        .expect_err("a redirect answer is an error");

    assert!(
        matches!(err, TitleParserError::ApiError { status: 307, .. }),
        "{err:?}"
    );
    assert!(!format!("{err} {err:?}").contains(TEST_API_KEY));
    assert_eq!(origin.captured_requests().len(), 1);
    assert!(
        target.captured_requests().is_empty(),
        "redirect target must receive no request"
    );
}
