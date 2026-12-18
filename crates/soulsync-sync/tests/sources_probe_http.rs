//! Recorded-response loopback HTTP tests for [`HttpOEmbedClient`] and [`SourceProbe`].
//!
//! Every test binds an in-process HTTP/1.1 mock server strictly on `127.0.0.1:0` and serves
//! synthetic scrubbed oEmbed payloads derived from the
//! documented oEmbed endpoints. Zero live network calls are made and zero real secrets are
//! used.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use soulsync_sync::songs::SourceType;
use soulsync_sync::sources::{
    DiscogsListType, HttpOEmbedClient, HttpOEmbedConfig, OEmbedClient, OEmbedMetadata,
    OEmbedProvider, ProbeError, ProbeSourceInput, ProbeSourceResult, SourceProbe,
    OEMBED_USER_AGENT,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use url::Url;

const YOUTUBE_PLAYLIST_OEMBED_JSON: &str = r#"{
  "title": "Sample YouTube Playlist",
  "author_name": "Example Channel",
  "author_url": "https://www.youtube.com/@examplechannel",
  "type": "video",
  "height": 113,
  "width": 200,
  "version": "1.0",
  "provider_name": "YouTube",
  "provider_url": "https://www.youtube.com/",
  "thumbnail_height": 360,
  "thumbnail_width": 480,
  "thumbnail_url": "https://i.ytimg.com/vi/aaaaaaaaaaa/hqdefault.jpg",
  "html": "<iframe width=\"200\" height=\"113\" src=\"https://www.youtube.com/embed/videoseries?list=PL00000000000000000000000000000001\" frameborder=\"0\" allowfullscreen></iframe>"
}"#;

const YOUTUBE_TOPIC_VIDEO_OEMBED_JSON: &str = r#"{
  "title": "Back Around",
  "author_name": "half\u00b7alive - Topic",
  "author_url": "https://www.youtube.com/channel/UCexample00000000000001",
  "type": "video",
  "height": 150,
  "width": 200,
  "version": "1.0",
  "provider_name": "YouTube",
  "provider_url": "https://www.youtube.com/",
  "thumbnail_height": 360,
  "thumbnail_width": 480,
  "thumbnail_url": "https://i.ytimg.com/vi/vid00000001/hqdefault.jpg",
  "html": "<iframe width=\"200\" height=\"150\" src=\"https://www.youtube.com/embed/vid00000001?feature=oembed\"></iframe>"
}"#;

const SPOTIFY_PLAYLIST_OEMBED_JSON: &str = r#"{
  "html": "<iframe width=\"100%\" height=\"352\" title=\"Spotify Embed: Sample Playlist\" frameborder=\"0\" src=\"https://open.spotify.com/embed/playlist/0000000000000000000001?utm_source=oembed\"></iframe>",
  "width": 456,
  "height": 352,
  "version": "1.0",
  "provider_name": "Spotify",
  "provider_url": "https://spotify.com",
  "type": "rich",
  "title": "Sample Playlist",
  "thumbnail_url": "https://i.scdn.co/image/example_cover_hash",
  "thumbnail_width": 300,
  "thumbnail_height": 300
}"#;

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    target: String,
    headers: HashMap<String, String>,
}

impl RecordedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    fn query_pairs(&self) -> HashMap<String, String> {
        let parsed = Url::parse(&format!("http://127.0.0.1{}", self.target))
            .expect("valid recorded request target");
        parsed
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect()
    }
}

enum MockReply {
    Immediate {
        status: u16,
        reason: &'static str,
        content_type: &'static str,
        body: String,
    },
    HoldUntilRelease {
        release: watch::Sender<bool>,
    },
}

struct MockOEmbedServer {
    base_url: String,
    recorded: Arc<Mutex<Vec<RecordedRequest>>>,
    shutdown: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl MockOEmbedServer {
    async fn start(replies: Vec<MockReply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback mock server");
        let addr = listener.local_addr().expect("mock server local_addr");
        let queue = Arc::new(Mutex::new(VecDeque::from(replies)));
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let (shutdown, mut shutdown_rx) = watch::channel(false);

        let queue_task = Arc::clone(&queue);
        let recorded_task = Arc::clone(&recorded);
        let shutdown_task = shutdown.clone();

        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.wait_for(|&stopped| stopped) => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { break };
                        let queue_conn = Arc::clone(&queue_task);
                        let recorded_conn = Arc::clone(&recorded_task);
                        let shutdown_conn = shutdown_task.subscribe();
                        tokio::spawn(async move {
                            handle_connection(stream, queue_conn, recorded_conn, shutdown_conn).await;
                        });
                    }
                }
            }
        });

        Self {
            base_url: format!("http://{addr}"),
            recorded,
            shutdown,
            task,
        }
    }

    fn youtube_url(&self) -> String {
        format!("{}/youtube/oembed", self.base_url)
    }

    fn spotify_url(&self) -> String {
        format!("{}/spotify/oembed", self.base_url)
    }

    fn recorded_requests(&self) -> Vec<RecordedRequest> {
        self.recorded.lock().expect("lock recorded").clone()
    }
}

impl Drop for MockOEmbedServer {
    fn drop(&mut self) {
        self.shutdown.send_replace(true);
        self.task.abort();
    }
}

async fn handle_connection(
    mut stream: TcpStream,
    queue: Arc<Mutex<VecDeque<MockReply>>>,
    recorded: Arc<Mutex<Vec<RecordedRequest>>>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut buf = Vec::with_capacity(2048);
    let mut chunk = [0u8; 1024];
    let header_end = loop {
        match stream.read(&mut chunk).await {
            Ok(0) => return,
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos;
                }
                if buf.len() > 64 * 1024 {
                    return;
                }
            }
            Err(_) => return,
        }
    };

    let head = String::from_utf8_lossy(&buf[..header_end]);
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let target = parts.next().unwrap_or("").to_string();

    let mut headers = HashMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }

    recorded
        .lock()
        .expect("record request")
        .push(RecordedRequest {
            method,
            target,
            headers,
        });

    let next_reply = queue.lock().expect("pop mock reply").pop_front();
    match next_reply {
        Some(MockReply::Immediate {
            status,
            reason,
            content_type,
            body,
        }) => {
            let response = format!(
                "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
        Some(MockReply::HoldUntilRelease { release }) => {
            let mut release_rx = release.subscribe();
            tokio::select! {
                _ = release_rx.wait_for(|&fired| fired) => {}
                _ = shutdown.wait_for(|&stopped| stopped) => {}
            }
        }
        None => {
            let body = "unexpected request";
            let response = format!(
                "HTTP/1.1 500 Internal Server Error\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    }
}

fn build_probe(
    server: &MockOEmbedServer,
    timeout: Duration,
) -> (Arc<HttpOEmbedClient>, SourceProbe) {
    let client = Arc::new(
        HttpOEmbedClient::new(HttpOEmbedConfig {
            youtube_oembed_url: server.youtube_url(),
            spotify_oembed_url: server.spotify_url(),
            user_agent: OEMBED_USER_AGENT.to_string(),
            timeout,
        })
        .expect("build loopback HttpOEmbedClient"),
    );
    let probe = SourceProbe::new(client.clone());
    (client, probe)
}

#[tokio::test]
async fn youtube_and_spotify_oembed_probes_send_expected_requests_and_extract_titles() {
    let server = MockOEmbedServer::start(vec![
        MockReply::Immediate {
            status: 200,
            reason: "OK",
            content_type: "application/json",
            body: YOUTUBE_PLAYLIST_OEMBED_JSON.to_string(),
        },
        MockReply::Immediate {
            status: 200,
            reason: "OK",
            content_type: "application/json",
            body: YOUTUBE_TOPIC_VIDEO_OEMBED_JSON.to_string(),
        },
        MockReply::Immediate {
            status: 200,
            reason: "OK",
            content_type: "application/json",
            body: SPOTIFY_PLAYLIST_OEMBED_JSON.to_string(),
        },
    ])
    .await;

    let (client, probe) = build_probe(&server, Duration::from_secs(5));

    let yt_url = "https://www.youtube.com/playlist?list=PL00000000000000000000000000000001";
    let yt_result = probe
        .probe(&ProbeSourceInput::Youtube {
            playlist_url: format!("  {yt_url}  "),
        })
        .await
        .expect("youtube probe succeeds");
    assert_eq!(
        yt_result,
        ProbeSourceResult {
            name: "Sample YouTube Playlist".to_string(),
            title: "Sample YouTube Playlist".to_string(),
            track_count: None,
        }
    );

    // Branch B single-video oEmbed lookup decodes both title and Topic author_name.
    let watch_url = "https://www.youtube.com/watch?v=vid00000001";
    let video_meta = client
        .fetch_oembed(OEmbedProvider::Youtube, watch_url)
        .await
        .expect("youtube video oembed succeeds");
    assert_eq!(
        video_meta,
        OEmbedMetadata {
            title: Some("Back Around".to_string()),
            author_name: Some("half\u{00b7}alive - Topic".to_string()),
        }
    );

    let sp_url = "https://open.spotify.com/playlist/0000000000000000000001?si=share123";
    let sp_result = probe
        .probe(&ProbeSourceInput::Spotify {
            playlist_url: sp_url.to_string(),
        })
        .await
        .expect("spotify probe succeeds");
    assert_eq!(
        sp_result,
        ProbeSourceResult {
            name: "Sample Playlist".to_string(),
            title: "Sample Playlist".to_string(),
            track_count: None,
        }
    );

    let requests = server.recorded_requests();
    assert_eq!(requests.len(), 3);

    assert_eq!(requests[0].method, "GET");
    assert!(requests[0].target.starts_with("/youtube/oembed?"));
    assert_eq!(requests[0].header("user-agent"), Some(OEMBED_USER_AGENT));
    assert_eq!(requests[0].header("authorization"), None);
    let q0 = requests[0].query_pairs();
    assert_eq!(q0.get("url").map(String::as_str), Some(yt_url));
    assert_eq!(q0.get("format").map(String::as_str), Some("json"));

    assert_eq!(requests[1].method, "GET");
    assert!(requests[1].target.starts_with("/youtube/oembed?"));
    assert_eq!(requests[1].header("user-agent"), Some(OEMBED_USER_AGENT));
    let q1 = requests[1].query_pairs();
    assert_eq!(q1.get("url").map(String::as_str), Some(watch_url));
    assert_eq!(q1.get("format").map(String::as_str), Some("json"));

    assert_eq!(requests[2].method, "GET");
    assert!(requests[2].target.starts_with("/spotify/oembed?"));
    assert_eq!(requests[2].header("user-agent"), Some(OEMBED_USER_AGENT));
    assert_eq!(requests[2].header("authorization"), None);
    let q2 = requests[2].query_pairs();
    assert_eq!(q2.get("url").map(String::as_str), Some(sp_url));
    assert!(!q2.contains_key("format"));
}

#[tokio::test]
async fn oembed_blank_or_missing_title_returns_title_not_found() {
    let server = MockOEmbedServer::start(vec![
        MockReply::Immediate {
            status: 200,
            reason: "OK",
            content_type: "application/json",
            body: r#"{"title": "", "author_name": "Chan"}"#.to_string(),
        },
        MockReply::Immediate {
            status: 200,
            reason: "OK",
            content_type: "application/json",
            body: r#"{"title": "   "}"#.to_string(),
        },
        MockReply::Immediate {
            status: 200,
            reason: "OK",
            content_type: "application/json",
            body: r#"{"title": null}"#.to_string(),
        },
        MockReply::Immediate {
            status: 200,
            reason: "OK",
            content_type: "application/json",
            body: r#"{}"#.to_string(),
        },
    ])
    .await;

    let (_client, probe) = build_probe(&server, Duration::from_secs(5));

    for idx in 0..4 {
        let input = if idx % 2 == 0 {
            ProbeSourceInput::Youtube {
                playlist_url: "https://www.youtube.com/playlist?list=PLempty".to_string(),
            }
        } else {
            ProbeSourceInput::Spotify {
                playlist_url: "https://open.spotify.com/playlist/0000000000000000000001"
                    .to_string(),
            }
        };
        let err = probe
            .probe(&input)
            .await
            .expect_err("blank or missing title must fail with TitleNotFound");
        assert_eq!(err, ProbeError::TitleNotFound, "case {idx}");
    }
}

#[tokio::test]
async fn oembed_http_errors_and_invalid_json_map_to_typed_errors_without_leaking_secrets() {
    let url_secret = "SECRET_QUERY_TOKEN_95";
    let key_secret = "SECRET_API_KEY_95";
    let body_secret_404 = "SECRET_BODY_404_95";
    let body_secret_401 = "SECRET_BODY_401_95";
    let body_secret_500 = "SECRET_BODY_500_95";
    let body_secret_json = "SECRET_BODY_JSON_95";

    let server = MockOEmbedServer::start(vec![
        MockReply::Immediate {
            status: 404,
            reason: "Not Found",
            content_type: "application/json",
            body: format!(
                r#"{{"error":{{"code":404,"message":"Invalid URI with {body_secret_404}"}}}}"#
            ),
        },
        MockReply::Immediate {
            status: 401,
            reason: "Unauthorized",
            content_type: "text/plain",
            body: format!("Unauthorized video token={body_secret_401}"),
        },
        MockReply::Immediate {
            status: 500,
            reason: "Internal Server Error",
            content_type: "text/plain",
            body: format!("upstream crash key={body_secret_500}"),
        },
        MockReply::Immediate {
            status: 200,
            reason: "OK",
            content_type: "application/json",
            body: format!("not valid json {{ token={body_secret_json}"),
        },
        MockReply::Immediate {
            status: 200,
            reason: "OK",
            content_type: "application/json",
            body: format!(r#"["unexpected", "{body_secret_json}"]"#),
        },
    ])
    .await;

    let (_client, probe) = build_probe(&server, Duration::from_secs(5));
    let secret_url = format!(
        "https://open.spotify.com/playlist/0000000000000000000001?token={url_secret}&api_key={key_secret}"
    );
    let yt_secret_url =
        format!("https://www.youtube.com/playlist?list=PL123&token={url_secret}&key={key_secret}");

    let all_secrets = [
        url_secret,
        key_secret,
        body_secret_404,
        body_secret_401,
        body_secret_500,
        body_secret_json,
    ];

    let assert_no_leaks = |err: &ProbeError| {
        let display = err.to_string();
        let debug = format!("{err:?}");
        for secret in all_secrets {
            assert!(
                !display.contains(secret),
                "ProbeError Display leaked {secret}: {display}"
            );
            assert!(
                !debug.contains(secret),
                "ProbeError Debug leaked {secret}: {debug}"
            );
        }
    };

    // 404
    let err_404 = probe
        .probe(&ProbeSourceInput::Spotify {
            playlist_url: secret_url.clone(),
        })
        .await
        .expect_err("404 must fail");
    assert!(matches!(
        err_404,
        ProbeError::UpstreamHttp { status: 404, .. }
    ));
    assert_no_leaks(&err_404);

    // 401
    let err_401 = probe
        .probe(&ProbeSourceInput::Youtube {
            playlist_url: yt_secret_url.clone(),
        })
        .await
        .expect_err("401 must fail");
    assert!(matches!(
        err_401,
        ProbeError::UpstreamHttp { status: 401, .. }
    ));
    assert_no_leaks(&err_401);

    // 500
    let err_500 = probe
        .probe(&ProbeSourceInput::Youtube {
            playlist_url: yt_secret_url.clone(),
        })
        .await
        .expect_err("500 must fail");
    assert!(matches!(
        err_500,
        ProbeError::UpstreamHttp { status: 500, .. }
    ));
    assert_no_leaks(&err_500);

    // Invalid JSON syntax
    let err_syntax = probe
        .probe(&ProbeSourceInput::Youtube {
            playlist_url: yt_secret_url,
        })
        .await
        .expect_err("invalid JSON syntax must fail");
    assert!(matches!(err_syntax, ProbeError::InvalidResponse(_)));
    assert_no_leaks(&err_syntax);

    // Non-object JSON structure
    let err_shape = probe
        .probe(&ProbeSourceInput::Spotify {
            playlist_url: secret_url,
        })
        .await
        .expect_err("array JSON must fail");
    assert!(matches!(err_shape, ProbeError::InvalidResponse(_)));
    assert_no_leaks(&err_shape);
}

#[tokio::test]
async fn oembed_timeout_returns_transport_error_without_leaking_url_tokens() {
    let (release, _rx) = watch::channel(false);
    let server = MockOEmbedServer::start(vec![MockReply::HoldUntilRelease {
        release: release.clone(),
    }])
    .await;

    let (_client, probe) = build_probe(&server, Duration::from_millis(120));
    let timeout_secret = "SECRET_TIMEOUT_TOKEN_95";
    let start = Instant::now();
    let err = probe
        .probe(&ProbeSourceInput::Youtube {
            playlist_url: format!(
                "https://www.youtube.com/playlist?list=PLslow&token={timeout_secret}"
            ),
        })
        .await
        .expect_err("stalled oembed must time out");

    release.send_replace(true);
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "probe timeout took too long: {:?}",
        start.elapsed()
    );
    assert!(
        matches!(err, ProbeError::Transport(_)),
        "expected ProbeError::Transport, got {err:?}"
    );
    assert!(!err.to_string().contains(timeout_secret));
    assert!(!format!("{err:?}").contains(timeout_secret));
}

#[tokio::test]
async fn probe_formats_discogs_locally_rejects_textfile_and_validates_blank_inputs() {
    let server = MockOEmbedServer::start(vec![]).await;
    let (_client, probe) = build_probe(&server, Duration::from_secs(5));

    let collection = probe
        .probe(&ProbeSourceInput::Discogs {
            username: "  crate_digger  ".to_string(),
            list_type: DiscogsListType::Collection,
        })
        .await
        .expect("discogs collection probe succeeds locally");
    assert_eq!(
        collection,
        ProbeSourceResult {
            name: "Discogs crate_digger (collection)".to_string(),
            title: "Discogs crate_digger (collection)".to_string(),
            track_count: None,
        }
    );

    let wantlist = probe
        .probe(&ProbeSourceInput::Discogs {
            username: "crate_digger".to_string(),
            list_type: DiscogsListType::Wantlist,
        })
        .await
        .expect("discogs wantlist probe succeeds locally");
    assert_eq!(
        wantlist,
        ProbeSourceResult {
            name: "Discogs crate_digger (wantlist)".to_string(),
            title: "Discogs crate_digger (wantlist)".to_string(),
            track_count: None,
        }
    );

    assert!(matches!(
        probe
            .probe(&ProbeSourceInput::Discogs {
                username: "   ".to_string(),
                list_type: DiscogsListType::Collection,
            })
            .await,
        Err(ProbeError::Validation(_))
    ));
    assert_eq!(
        probe.probe(&ProbeSourceInput::Textfile).await,
        Err(ProbeError::UnsupportedSourceType(SourceType::Textfile))
    );
    assert!(matches!(
        probe
            .probe(&ProbeSourceInput::Youtube {
                playlist_url: "   ".to_string(),
            })
            .await,
        Err(ProbeError::Validation(_))
    ));
    assert!(matches!(
        probe
            .probe(&ProbeSourceInput::Spotify {
                playlist_url: String::new(),
            })
            .await,
        Err(ProbeError::Validation(_))
    ));

    // Zero network requests made for any local/validation/textfile probe.
    assert!(server.recorded_requests().is_empty());
}

#[tokio::test]
async fn oembed_rejects_oversized_response_body_and_invalid_client_config() {
    let huge = format!(r#"{{"title":"{}"}}"#, "a".repeat(300 * 1024));
    let server = MockOEmbedServer::start(vec![MockReply::Immediate {
        status: 200,
        reason: "OK",
        content_type: "application/json",
        body: huge,
    }])
    .await;

    let (_client, probe) = build_probe(&server, Duration::from_secs(5));
    let err = probe
        .probe(&ProbeSourceInput::Youtube {
            playlist_url: "https://www.youtube.com/playlist?list=PLhuge".to_string(),
        })
        .await
        .expect_err("oversized body must be rejected");
    assert!(matches!(err, ProbeError::InvalidResponse(_)));

    assert!(matches!(
        HttpOEmbedClient::new(HttpOEmbedConfig {
            timeout: Duration::ZERO,
            ..HttpOEmbedConfig::default()
        }),
        Err(ProbeError::HttpClientBuild(_))
    ));
    assert!(matches!(
        HttpOEmbedClient::new(HttpOEmbedConfig {
            youtube_oembed_url: "not-a-url".to_string(),
            ..HttpOEmbedConfig::default()
        }),
        Err(ProbeError::HttpClientBuild(_))
    ));
    assert!(matches!(
        HttpOEmbedClient::new(HttpOEmbedConfig {
            spotify_oembed_url: "ftp://open.spotify.com/oembed".to_string(),
            ..HttpOEmbedConfig::default()
        }),
        Err(ProbeError::HttpClientBuild(_))
    ));
}
