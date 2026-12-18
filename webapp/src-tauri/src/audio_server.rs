//! Embedded loopback Axum + `tower-http` RFC 7233 Range Audio & Artwork Server.
//!
//! Security hardening:
//! - Binds `127.0.0.1:0` (OS-assigned ephemeral port).
//! - Generates a random 32-byte (64 lowercase hex char) session token on every launch.
//! - Enforces strict `Host: 127.0.0.1:<port>` allowlist (DNS-rebinding defense) -> `403`.
//! - Enforces constant-time `?token=<session_token>` validation on requests -> `403`.
//! - Strict CORS allowlist (`tauri://localhost`; localhost:5173 dev origins in debug builds only).
//! - Never accepts raw filesystem paths from HTTP clients: validates 16-hex `track_id` and resolves it
//!   through `LibraryState::resolve_stream`, which follows the ID aliases of renamed folders.
//! - Uses `tower_http::services::ServeFile` for RFC 7233 `Range` (`206 Partial Content`,
//!   `bytes=0-1`, bounded, suffix, open-ended, `416`, `HEAD`) with explicit audio `Content-Type`.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Path as AxumPath, Request, State};
use axum::http::header::{
    ACCEPT_RANGES, CACHE_CONTROL, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_SECURITY_POLICY,
    CONTENT_TYPE, HOST, RANGE, X_CONTENT_TYPE_OPTIONS,
};
use axum::http::{HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use rand::rngs::OsRng;
use rand::RngCore;
use serde::Serialize;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tower::ServiceExt;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::services::ServeFile;

use soulsync_core::library::LibraryState;
use soulsync_core::track_id::is_valid_hex_id;

#[derive(Debug, Clone, Serialize)]
pub struct StreamEndpoint {
    pub base_url: String,
    pub token: String,
}

#[derive(Clone)]
struct AudioServerState {
    library: Arc<LibraryState>,
    expected_host: String,
    session_token: String,
}

pub struct EmbeddedAudioServer {
    pub endpoint: StreamEndpoint,
    pub addr: SocketAddr,
    _handle: JoinHandle<()>,
}

impl EmbeddedAudioServer {
    pub async fn start(library: Arc<LibraryState>) -> Result<Self, String> {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .map_err(|e| format!("failed to bind loopback audio server: {e}"))?;
        let addr = listener
            .local_addr()
            .map_err(|e| format!("failed to get local_addr: {e}"))?;

        let mut token_bytes = [0u8; 32];
        OsRng.fill_bytes(&mut token_bytes);
        let session_token = hex::encode(token_bytes);
        let expected_host = format!("127.0.0.1:{}", addr.port());
        let base_url = format!("http://{expected_host}");

        let state = AudioServerState {
            library,
            expected_host,
            session_token: session_token.clone(),
        };

        let app = build_router(state);

        let handle = tokio::spawn(async move {
            if let Err(err) = axum::serve(listener, app).await {
                tracing::error!("embedded audio server exited with error: {err}");
            }
        });

        Ok(Self {
            endpoint: StreamEndpoint {
                base_url,
                token: session_token,
            },
            addr,
            _handle: handle,
        })
    }
}

fn build_router(state: AudioServerState) -> Router {
    #[cfg(debug_assertions)]
    let allowed_origins = vec![
        HeaderValue::from_static("tauri://localhost"),
        HeaderValue::from_static("http://localhost:5173"),
        HeaderValue::from_static("http://127.0.0.1:5173"),
    ];
    #[cfg(not(debug_assertions))]
    let allowed_origins = vec![HeaderValue::from_static("tauri://localhost")];

    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::list(allowed_origins))
        .allow_methods([Method::GET, Method::HEAD, Method::OPTIONS])
        .allow_headers([RANGE, CONTENT_TYPE])
        .expose_headers([ACCEPT_RANGES, CONTENT_RANGE, CONTENT_LENGTH, CONTENT_TYPE]);

    Router::new()
        .route("/tracks/{track_id}/stream", get(stream_track))
        .route("/tracks/{track_id}/artwork", get(track_artwork))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            token_guard_middleware,
        ))
        .layer(cors)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            host_guard_middleware,
        ))
        .with_state(state)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn extract_query_token(query: Option<&str>) -> Option<&str> {
    let qs = query?;
    for pair in qs.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k == "token" {
                return Some(v);
            }
        }
    }
    None
}

async fn host_guard_middleware(
    State(state): State<AudioServerState>,
    req: Request,
    next: Next,
) -> Response {
    let host_ok = req
        .headers()
        .get(HOST)
        .and_then(|v| v.to_str().ok())
        .map(|h| h.eq_ignore_ascii_case(&state.expected_host))
        .unwrap_or(false);

    if !host_ok {
        return (StatusCode::FORBIDDEN, "Forbidden host").into_response();
    }

    next.run(req).await
}

async fn token_guard_middleware(
    State(state): State<AudioServerState>,
    req: Request,
    next: Next,
) -> Response {
    if req.method() == Method::OPTIONS {
        return next.run(req).await;
    }

    let provided = extract_query_token(req.uri().query());
    let valid = provided
        .map(|tok| constant_time_eq(tok.as_bytes(), state.session_token.as_bytes()))
        .unwrap_or(false);

    if !valid {
        return (StatusCode::FORBIDDEN, "Invalid or missing session token").into_response();
    }

    next.run(req).await
}

async fn stream_track(
    AxumPath(track_id): AxumPath<String>,
    State(state): State<AudioServerState>,
    req: Request,
) -> Response {
    if !is_valid_hex_id(&track_id) {
        return (StatusCode::NOT_FOUND, "Track not found").into_response();
    }

    let lib = Arc::clone(&state.library);
    let resolved = tokio::task::spawn_blocking(move || {
        let item = lib.resolve_stream(&track_id)?;
        if !item.abs_path.is_file() {
            return None;
        }
        Some(item)
    })
    .await
    .ok()
    .flatten();

    let Some(resolved) = resolved else {
        return (StatusCode::NOT_FOUND, "Track not found").into_response();
    };

    let service = ServeFile::new(&resolved.abs_path);
    match service.oneshot(req).await {
        Ok(mut resp) => {
            let status = resp.status();
            if status == StatusCode::OK || status == StatusCode::PARTIAL_CONTENT {
                if let Ok(mime_val) = HeaderValue::from_str(&resolved.mime_type) {
                    resp.headers_mut().insert(CONTENT_TYPE, mime_val);
                }
            }
            resp.into_response()
        }
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, "Stream error").into_response(),
    }
}

async fn track_artwork(
    AxumPath(track_id): AxumPath<String>,
    State(state): State<AudioServerState>,
) -> Response {
    if !is_valid_hex_id(&track_id) {
        return (StatusCode::NOT_FOUND, "Artwork not found").into_response();
    }

    let lib = Arc::clone(&state.library);
    let art = tokio::task::spawn_blocking(move || lib.read_artwork(&track_id))
        .await
        .ok()
        .flatten();

    let Some((bytes, mime)) = art else {
        return (StatusCode::NOT_FOUND, "Artwork not found").into_response();
    };

    let mut resp = Response::new(Body::from(bytes));
    *resp.status_mut() = StatusCode::OK;
    if let Ok(mime_val) = HeaderValue::from_str(&mime) {
        resp.headers_mut().insert(CONTENT_TYPE, mime_val);
    }
    resp.headers_mut()
        .insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    resp.headers_mut().insert(
        CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("default-src 'none'; sandbox"),
    );
    resp.headers_mut().insert(
        CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=86400"),
    );
    resp
}

#[cfg(test)]
mod tests {
    use super::*;
    use soulsync_core::events::IgnoringObserver;
    use std::path::Path;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    struct RawHttpResponse {
        status_code: u16,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    }

    impl RawHttpResponse {
        fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        }
    }

    async fn send_raw_http(addr: SocketAddr, request_text: &str) -> RawHttpResponse {
        let mut stream = TcpStream::connect(addr).await.expect("tcp connect");
        stream
            .write_all(request_text.as_bytes())
            .await
            .expect("tcp write");
        stream.flush().await.expect("tcp flush");

        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await.expect("tcp read");

        let split = buf
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .unwrap_or_else(|| {
                panic!(
                    "expected valid HTTP response headers, got {} bytes: {:?}",
                    buf.len(),
                    String::from_utf8_lossy(&buf)
                )
            });
        let head = std::str::from_utf8(&buf[..split]).expect("utf8 headers");
        let body = buf[split + 4..].to_vec();

        let mut lines = head.split("\r\n");
        let status_line = lines.next().expect("status line");
        let status_code = status_line
            .split_whitespace()
            .nth(1)
            .expect("status code")
            .parse::<u16>()
            .expect("numeric status");

        let mut headers = Vec::new();
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                headers.push((k.trim().to_string(), v.trim().to_string()));
            }
        }

        RawHttpResponse {
            status_code,
            headers,
            body,
        }
    }

    #[tokio::test]
    async fn audio_server_enforces_host_token_and_rfc7233_range_requests() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_dir = tmp.path().join("SoulseekSync");
        let crate_dir = dest_dir.join("Test Crate");
        std::fs::create_dir_all(&crate_dir).unwrap();

        let golden_wav_src =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav");
        let wav_bytes = std::fs::read(&golden_wav_src).expect("read golden wav");
        let wav_dst = crate_dir.join("Golden - Tone.wav");
        std::fs::copy(&golden_wav_src, &wav_dst).expect("copy golden wav");

        let app_db = Arc::new(
            soulsync_core::app_db::AppDb::open(
                &tmp.path().join("library.db"),
                &[soulsync_core::core_migrations()],
            )
            .unwrap(),
        );
        let library = LibraryState::new(
            tmp.path().to_path_buf(),
            tmp.path().join("library_cache.db"),
            app_db,
            Arc::new(IgnoringObserver),
        )
        .unwrap();
        library
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();

        let playlists = library.list_playlists(Some("dest")).unwrap();
        assert_eq!(playlists.len(), 1);
        let detail = library.get_playlist(&playlists[0].id).unwrap();
        assert_eq!(detail.tracks.len(), 1);
        let track_id = detail.tracks[0].id.clone();

        let server = EmbeddedAudioServer::start(Arc::clone(&library))
            .await
            .expect("start audio server");
        let host = format!("127.0.0.1:{}", server.addr.port());
        let token = &server.endpoint.token;
        assert_eq!(token.len(), 64, "32-byte hex session token");

        // 1. Missing token -> 403
        let no_token = send_raw_http(
            server.addr,
            &format!(
                "GET /tracks/{track_id}/stream HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert_eq!(no_token.status_code, 403);

        // 2. Spoofed Host header (DNS-rebinding defense) -> 403 even with valid token
        let bad_host = send_raw_http(
            server.addr,
            &format!(
                "GET /tracks/{track_id}/stream?token={token} HTTP/1.1\r\nHost: evil.com\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert_eq!(bad_host.status_code, 403);

        // 3. Valid token + Safari/WKWebView probe Range: bytes=0-1 -> 206 Partial Content
        let probe = send_raw_http(
            server.addr,
            &format!(
                "GET /tracks/{track_id}/stream?token={token} HTTP/1.1\r\nHost: {host}\r\nRange: bytes=0-1\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert_eq!(probe.status_code, 206);
        assert_eq!(probe.header("content-type"), Some("audio/wav"));
        assert_eq!(probe.header("accept-ranges"), Some("bytes"));
        assert_eq!(
            probe.header("content-range"),
            Some(format!("bytes 0-1/{}", wav_bytes.len()).as_str())
        );
        assert_eq!(probe.body, &wav_bytes[0..=1]);

        // 4. Valid token + bounded Range: bytes=100-255 -> 206 exact slice
        let bounded = send_raw_http(
            server.addr,
            &format!(
                "GET /tracks/{track_id}/stream?token={token} HTTP/1.1\r\nHost: {host}\r\nRange: bytes=100-255\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert_eq!(bounded.status_code, 206);
        assert_eq!(bounded.header("content-type"), Some("audio/wav"));
        assert_eq!(
            bounded.header("content-range"),
            Some(format!("bytes 100-255/{}", wav_bytes.len()).as_str())
        );
        assert_eq!(bounded.body, &wav_bytes[100..=255]);

        // 5. Suffix Range: bytes=-16 -> 206 last 16 bytes
        let suffix = send_raw_http(
            server.addr,
            &format!(
                "GET /tracks/{track_id}/stream?token={token} HTTP/1.1\r\nHost: {host}\r\nRange: bytes=-16\r\nOrigin: tauri://localhost\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert_eq!(suffix.status_code, 206);
        assert_eq!(suffix.header("content-type"), Some("audio/wav"));
        assert_eq!(
            suffix.header("access-control-allow-origin"),
            Some("tauri://localhost")
        );
        assert_eq!(suffix.body, &wav_bytes[wav_bytes.len() - 16..]);

        // 6. HEAD request -> 200 OK with empty body and explicit Content-Type
        let head = send_raw_http(
            server.addr,
            &format!(
                "HEAD /tracks/{track_id}/stream?token={token} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert_eq!(head.status_code, 200);
        assert_eq!(head.header("content-type"), Some("audio/wav"));
        assert_eq!(head.header("accept-ranges"), Some("bytes"));
        assert!(head.body.is_empty());

        // 7. Out-of-bounds Range -> 416 Range Not Satisfiable
        let oob = send_raw_http(
            server.addr,
            &format!(
                "GET /tracks/{track_id}/stream?token={token} HTTP/1.1\r\nHost: {host}\r\nRange: bytes=99999999-999999999\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert_eq!(oob.status_code, 416);

        // 8. Artwork on untagged WAV -> 404
        let no_art = send_raw_http(
            server.addr,
            &format!(
                "GET /tracks/{track_id}/artwork?token={token} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert_eq!(no_art.status_code, 404);

        // 9. Unknown track_id -> 404
        let missing = send_raw_http(
            server.addr,
            &format!(
                "GET /tracks/0000000000000000/stream?token={token} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert_eq!(missing.status_code, 404);

        // 10. Malformed non-16-hex track_id -> 404 immediately on stream & artwork
        for bad_id in ["short", "ABCDEF0123456789", "zzzzzzzzzzzzzzzz"] {
            let r_stream = send_raw_http(
                server.addr,
                &format!(
                    "GET /tracks/{bad_id}/stream?token={token} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
                ),
            )
            .await;
            assert_eq!(r_stream.status_code, 404);

            let r_art = send_raw_http(
                server.addr,
                &format!(
                    "GET /tracks/{bad_id}/artwork?token={token} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
                ),
            )
            .await;
            assert_eq!(r_art.status_code, 404);
        }
    }

    #[tokio::test]
    async fn a_range_request_for_the_old_track_id_after_a_folder_rename_returns_the_same_bytes() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_dir = tmp.path().join("SoulseekSync");
        let crate_dir = dest_dir.join("Warmup");
        std::fs::create_dir_all(&crate_dir).unwrap();
        let golden_wav_src =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav");
        let wav_bytes = std::fs::read(&golden_wav_src).expect("read golden wav");
        std::fs::copy(&golden_wav_src, crate_dir.join("Golden - Tone.wav")).unwrap();

        let app_db = Arc::new(
            soulsync_core::app_db::AppDb::open(
                &tmp.path().join("library.db"),
                &[soulsync_core::core_migrations()],
            )
            .unwrap(),
        );
        let library = LibraryState::new(
            tmp.path().to_path_buf(),
            tmp.path().join("library_cache.db"),
            app_db,
            Arc::new(IgnoringObserver),
        )
        .unwrap();
        library
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        let old_track_id =
            soulsync_core::track_id::compute_track_id("dest", "Warmup/Golden - Tone.wav");

        let server = EmbeddedAudioServer::start(Arc::clone(&library))
            .await
            .expect("start audio server");
        let host = format!("127.0.0.1:{}", server.addr.port());
        let token = &server.endpoint.token;
        let range = |id: &str| {
            format!(
                "GET /tracks/{id}/stream?token={token} HTTP/1.1\r\nHost: {host}\r\nRange: bytes=100-4195\r\nConnection: close\r\n\r\n"
            )
        };
        let before = send_raw_http(server.addr, &range(&old_track_id)).await;
        assert_eq!(before.status_code, 206);

        let lib = Arc::clone(&library);
        let outcome = tokio::task::spawn_blocking(move || {
            lib.rename_folder(
                &soulsync_core::track_id::compute_folder_id("dest", "Warmup"),
                "Late Night",
            )
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(outcome.track_ids[0].old_id, old_track_id);

        let after = send_raw_http(server.addr, &range(&old_track_id)).await;
        assert_eq!(after.status_code, 206);
        assert_eq!(after.header("content-type"), Some("audio/wav"));
        assert_eq!(
            after.header("content-range"),
            Some(format!("bytes 100-4195/{}", wav_bytes.len()).as_str())
        );
        assert_eq!(after.body, before.body);
        assert_eq!(after.body, &wav_bytes[100..=4195]);
    }

    #[tokio::test]
    async fn a_range_request_for_the_old_track_id_after_a_track_move_returns_the_same_bytes() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_dir = tmp.path().join("SoulseekSync");
        std::fs::create_dir_all(dest_dir.join("Warmup")).unwrap();
        std::fs::create_dir_all(dest_dir.join("Peak")).unwrap();
        let golden_wav_src =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav");
        let wav_bytes = std::fs::read(&golden_wav_src).expect("read golden wav");
        std::fs::copy(&golden_wav_src, dest_dir.join("Warmup/Golden - Tone.wav")).unwrap();

        let app_db = Arc::new(
            soulsync_core::app_db::AppDb::open(
                &tmp.path().join("library.db"),
                &[soulsync_core::core_migrations()],
            )
            .unwrap(),
        );
        let library = LibraryState::new(
            tmp.path().to_path_buf(),
            tmp.path().join("library_cache.db"),
            app_db,
            Arc::new(IgnoringObserver),
        )
        .unwrap();
        library
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        let old_track_id =
            soulsync_core::track_id::compute_track_id("dest", "Warmup/Golden - Tone.wav");

        let server = EmbeddedAudioServer::start(Arc::clone(&library))
            .await
            .expect("start audio server");
        let host = format!("127.0.0.1:{}", server.addr.port());
        let token = &server.endpoint.token;
        let range = |id: &str| {
            format!(
                "GET /tracks/{id}/stream?token={token} HTTP/1.1\r\nHost: {host}\r\nRange: bytes=100-4195\r\nConnection: close\r\n\r\n"
            )
        };
        let before = send_raw_http(server.addr, &range(&old_track_id)).await;
        assert_eq!(before.status_code, 206);

        let lib = Arc::clone(&library);
        let moved_id = old_track_id.clone();
        let outcome = tokio::task::spawn_blocking(move || {
            lib.move_tracks(
                &[moved_id],
                &soulsync_core::track_id::compute_folder_id("dest", "Peak"),
            )
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(outcome.moved[0].old_id, old_track_id);
        assert!(dest_dir.join("Peak/Golden - Tone.wav").is_file());
        assert!(!dest_dir.join("Warmup/Golden - Tone.wav").exists());

        let after = send_raw_http(server.addr, &range(&old_track_id)).await;
        assert_eq!(after.status_code, 206);
        assert_eq!(after.header("content-type"), Some("audio/wav"));
        assert_eq!(
            after.header("content-range"),
            Some(format!("bytes 100-4195/{}", wav_bytes.len()).as_str())
        );
        assert_eq!(after.body, before.body);
        assert_eq!(after.body, &wav_bytes[100..=4195]);
    }

    #[tokio::test]
    async fn a_pinned_files_bytes_stay_unchanged_during_playback_until_another_track_streams() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_dir = tmp.path().join("SoulseekSync");
        std::fs::create_dir_all(dest_dir.join("Crate")).unwrap();
        let golden_wav_src =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav");
        let wav_bytes = std::fs::read(&golden_wav_src).expect("read golden wav");
        let playing_path = dest_dir.join("Crate/01 - Playing.wav");
        std::fs::copy(&golden_wav_src, &playing_path).unwrap();
        std::fs::copy(&golden_wav_src, dest_dir.join("Crate/02 - Next.wav")).unwrap();

        let app_db = Arc::new(
            soulsync_core::app_db::AppDb::open(
                &tmp.path().join("library.db"),
                &[soulsync_core::core_migrations()],
            )
            .unwrap(),
        );
        let library = LibraryState::new(
            tmp.path().to_path_buf(),
            tmp.path().join("library_cache.db"),
            app_db,
            Arc::new(IgnoringObserver),
        )
        .unwrap();
        library.set_temp_dir_for_test(tmp.path().join(".soulsync-desktop-tmp"));
        library
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        for job in library.analysis_backlog(usize::MAX, &std::collections::HashSet::new()) {
            let key = soulsync_core::harmonic::parse_key_tag("8A");
            let done = soulsync_core::analysis::AnalysisOutcome::Done {
                key,
                bpm: Some(123.4),
            };
            library.record_analysis(&job, done).unwrap();
        }
        let playing = soulsync_core::track_id::compute_track_id("dest", "Crate/01 - Playing.wav");
        let next = soulsync_core::track_id::compute_track_id("dest", "Crate/02 - Next.wav");

        let server = EmbeddedAudioServer::start(Arc::clone(&library))
            .await
            .expect("start audio server");
        let host = format!("127.0.0.1:{}", server.addr.port());
        let token = &server.endpoint.token;
        let range = |id: &str| {
            format!(
                "GET /tracks/{id}/stream?token={token} HTTP/1.1\r\nHost: {host}\r\nRange: bytes=100-4195\r\nConnection: close\r\n\r\n"
            )
        };
        let flush = || {
            let lib = Arc::clone(&library);
            tokio::task::spawn_blocking(move || lib.flush_pending_fill_empty_writes())
        };
        let original_range = format!("bytes 100-4195/{}", wav_bytes.len());

        let first = send_raw_http(server.addr, &range(&playing)).await;
        assert_eq!(first.status_code, 206);
        assert_eq!(first.body, &wav_bytes[100..=4195]);
        assert_eq!(
            flush().await.unwrap().unwrap(),
            1,
            "only the other track is written"
        );

        let during = send_raw_http(server.addr, &range(&playing)).await;
        assert_eq!(during.status_code, 206);
        assert_eq!(
            during.header("content-range"),
            Some(original_range.as_str())
        );
        assert_eq!(during.body, first.body);
        assert_eq!(std::fs::read(&playing_path).unwrap(), wav_bytes);

        // Another track streams, so the pin moves and the write runs.
        let other = send_raw_http(server.addr, &range(&next)).await;
        assert_eq!(other.status_code, 206);
        assert_eq!(flush().await.unwrap().unwrap(), 1);
        let after = send_raw_http(server.addr, &range(&playing)).await;
        assert_eq!(after.status_code, 206);
        assert_ne!(after.header("content-range"), Some(original_range.as_str()));
        assert_ne!(std::fs::read(&playing_path).unwrap(), wav_bytes);
    }

    #[tokio::test]
    async fn artwork_endpoint_sniffs_magic_bytes_and_sets_security_headers() {
        use lofty::config::WriteOptions;
        use lofty::picture::{MimeType, Picture, PictureType};
        use lofty::tag::{Tag, TagExt, TagType};

        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_dir = tmp.path().join("SoulseekSync");
        let crate_dir = dest_dir.join("Art Crate");
        std::fs::create_dir_all(&crate_dir).unwrap();

        let golden_wav_src =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav");

        // Track A: valid PNG artwork (even with misleading MIME in tag -> magic bytes win)
        let png_bytes: Vec<u8> = vec![
            0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, b'I', b'H',
            b'D', b'R',
        ];
        let good_wav = crate_dir.join("01 - Valid Cover.wav");
        std::fs::copy(&golden_wav_src, &good_wav).unwrap();
        let mut good_tag = Tag::new(TagType::Id3v2);
        good_tag.push_picture(
            Picture::unchecked(png_bytes.clone())
                .pic_type(PictureType::CoverFront)
                .mime_type(MimeType::Unknown("text/html".to_string()))
                .build(),
        );
        good_tag
            .save_to_path(&good_wav, WriteOptions::default())
            .expect("write png id3v2 tag");

        // Track B: malicious HTML bytes claiming image/png -> MUST be rejected (404)
        let evil_wav = crate_dir.join("02 - Fake Html Cover.wav");
        std::fs::copy(&golden_wav_src, &evil_wav).unwrap();
        let mut evil_tag = Tag::new(TagType::Id3v2);
        evil_tag.push_picture(
            Picture::unchecked(b"<html><script>alert(1)</script></html>".to_vec())
                .pic_type(PictureType::CoverFront)
                .mime_type(MimeType::Png)
                .build(),
        );
        evil_tag
            .save_to_path(&evil_wav, WriteOptions::default())
            .expect("write evil id3v2 tag");

        let app_db = Arc::new(
            soulsync_core::app_db::AppDb::open(
                &tmp.path().join("library.db"),
                &[soulsync_core::core_migrations()],
            )
            .unwrap(),
        );
        let library = LibraryState::new(
            tmp.path().to_path_buf(),
            tmp.path().join("library_cache.db"),
            app_db,
            Arc::new(IgnoringObserver),
        )
        .unwrap();
        library
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();

        let playlists = library.list_playlists(Some("dest")).unwrap();
        let detail = library.get_playlist(&playlists[0].id).unwrap();
        let good_track = detail
            .tracks
            .iter()
            .find(|t| t.filename.contains("Valid Cover"))
            .expect("good track");
        let evil_track = detail
            .tracks
            .iter()
            .find(|t| t.filename.contains("Fake Html"))
            .expect("evil track");

        assert!(good_track.has_artwork);
        assert!(!evil_track.has_artwork);

        let server = EmbeddedAudioServer::start(Arc::clone(&library))
            .await
            .expect("start audio server");
        let host = format!("127.0.0.1:{}", server.addr.port());
        let token = &server.endpoint.token;

        // Valid PNG artwork gets confirmed image/png + nosniff + sandbox CSP
        let ok_art = send_raw_http(
            server.addr,
            &format!(
                "GET /tracks/{}/artwork?token={token} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n",
                good_track.id
            ),
        )
        .await;
        assert_eq!(ok_art.status_code, 200);
        assert_eq!(ok_art.header("content-type"), Some("image/png"));
        assert_eq!(ok_art.header("x-content-type-options"), Some("nosniff"));
        assert_eq!(
            ok_art.header("content-security-policy"),
            Some("default-src 'none'; sandbox")
        );
        assert_eq!(ok_art.body, png_bytes);

        // Fake HTML artwork -> 404 (never served!)
        let blocked_art = send_raw_http(
            server.addr,
            &format!(
                "GET /tracks/{}/artwork?token={token} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n",
                evil_track.id
            ),
        )
        .await;
        assert_eq!(blocked_art.status_code, 404);
    }
}
