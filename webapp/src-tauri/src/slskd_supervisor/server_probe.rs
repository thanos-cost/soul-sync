//! Loopback HTTP/1.1 adapter for `GET /api/v0/application` on `slskd 0.26.2`.
//!
//! Parses external JSON directly into [`SlskdApplicationState`] at the adapter boundary
//! (`CODING_STANDARDS.md` rule 6). Matches `slskd.State` (`server` and `connectionWatchdog`) in
//! `Core/State.cs` so the supervisor can distinguish active reconnect waits from a stopped
//! connection watchdog.

use std::error::Error;
use std::fmt;
use std::io::{self, Read as _, Write as _};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpStream};
use std::time::Duration;

use serde::Deserialize;
use soulsync_sync::settings::SlskdApiKey;

use crate::slskd_helper::SlskdWebPort;

const DEFAULT_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_RESPONSE_BYTES: usize = 256 * 1024;

/// Typed representation of `slskd.ServerState` in `slskd 0.26.2` (`Core/State.cs`).
///
/// Intentionally omits `username`, which lives under `user.username` rather than `server`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlskdServerState {
    #[serde(default)]
    pub address: Option<String>,
    #[serde(default)]
    pub ip_end_point: Option<String>,
    pub state: String,
    pub is_connected: bool,
    pub is_connecting: bool,
    pub is_logged_in: bool,
    pub is_logging_in: bool,
    pub is_transitioning: bool,
}

impl SlskdServerState {
    /// Return `true` when slskd reports both connected and logged in to Soulseek.
    pub fn is_ready(&self) -> bool {
        self.is_connected && self.is_logged_in
    }

    /// Return `true` when `state` contains the named `SoulseekClientStates` flag token.
    pub fn has_state_flag(&self, expected: &str) -> bool {
        self.state
            .split(',')
            .map(str::trim)
            .any(|token| token.eq_ignore_ascii_case(expected))
    }

    /// Return `true` when `server.state` is `Disconnected` and not transitioning.
    ///
    /// By itself this shape occurs both while `ConnectionWatchdog` waits between reconnect
    /// attempts and after a login rejection or kick. Check [`SlskdConnectionWatchdogState`] on
    /// [`SlskdApplicationState`] to tell them apart.
    pub fn is_disconnected_idle(&self) -> bool {
        !self.is_connected
            && !self.is_logged_in
            && !self.is_connecting
            && !self.is_logging_in
            && !self.is_transitioning
            && self.has_state_flag("Disconnected")
    }
}

/// Typed representation of `slskd.ServerConnectionWatchdogState` (`Core/State.cs:105-111`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlskdConnectionWatchdogState {
    pub is_enabled: bool,
    pub is_attempting_connection: bool,
    #[serde(default)]
    pub is_awaiting_vpn: bool,
    #[serde(default)]
    pub next_attempt_at: Option<String>,
}

impl SlskdConnectionWatchdogState {
    /// Return `true` while slskd's connection watchdog is enabled or actively running a connect
    /// attempt (`ConnectionWatchdog.IsEnabled || ConnectionWatchdog.IsAttemptingConnection`).
    pub fn is_retrying(&self) -> bool {
        self.is_enabled || self.is_attempting_connection
    }
}

/// Typed subset of `GET /api/v0/application` (`slskd.State` in `slskd 0.26.2`, `Core/State.cs`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlskdApplicationState {
    pub server: SlskdServerState,
    pub connection_watchdog: SlskdConnectionWatchdogState,
}

impl SlskdApplicationState {
    /// Return `true` when slskd is connected and logged in to Soulseek.
    pub fn is_ready(&self) -> bool {
        self.server.is_ready()
    }

    /// Return `true` when slskd is `Disconnected` (not transitioning) while its own connection
    /// watchdog is still enabled or attempting to reconnect (network drop, sleep, or failed
    /// initial connect).
    pub fn is_disconnected_retrying(&self) -> bool {
        self.server.is_disconnected_idle() && self.connection_watchdog.is_retrying()
    }

    /// Return `true` when slskd is `Disconnected` (not transitioning) and its connection watchdog
    /// is stopped (`isEnabled: false` and `isAttemptingConnection: false`). In slskd 0.26.2,
    /// persisting in this state means slskd itself stopped reconnecting (`LoginRejectedException`,
    /// `KickedFromServerException`, or manual disconnect).
    pub fn is_disconnected_final(&self) -> bool {
        self.server.is_disconnected_idle() && !self.connection_watchdog.is_retrying()
    }
}

/// Typed errors returned when polling `GET /api/v0/application`.
///
/// Never includes the `X-API-Key` secret in `Display` or `Debug`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerProbeError {
    /// Could not connect to or read from slskd's loopback HTTP listener.
    Unreachable(String),
    /// slskd returned `401 Unauthorized` for the supplied `X-API-Key`.
    Unauthorized,
    /// slskd returned `403 Forbidden`.
    Forbidden,
    /// slskd returned an unexpected non-200 HTTP status code.
    UnexpectedStatus(u16),
    /// The HTTP framing or JSON body could not be parsed into [`SlskdApplicationState`].
    InvalidResponse(String),
}

impl fmt::Display for ServerProbeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreachable(detail) => write!(f, "slskd loopback API unreachable: {detail}"),
            Self::Unauthorized => write!(f, "slskd loopback API rejected X-API-Key (HTTP 401)"),
            Self::Forbidden => {
                write!(f, "slskd loopback API denied access (HTTP 403)")
            }
            Self::UnexpectedStatus(code) => {
                write!(f, "slskd loopback API returned unexpected HTTP {code}")
            }
            Self::InvalidResponse(detail) => {
                write!(
                    f,
                    "slskd loopback API returned an invalid response: {detail}"
                )
            }
        }
    }
}

impl Error for ServerProbeError {}

/// Port for polling slskd's `GET /api/v0/application` state endpoint.
pub trait SlskdServerProbe: Send + Sync {
    fn probe(
        &self,
        web_port: SlskdWebPort,
        api_key: &SlskdApiKey,
    ) -> Result<SlskdApplicationState, ServerProbeError>;
}

/// Production loopback HTTP/1.1 adapter for `GET http://127.0.0.1:<port>/api/v0/application`.
#[derive(Debug, Clone, Copy)]
pub struct LoopbackServerProbe {
    timeout: Duration,
}

impl LoopbackServerProbe {
    pub fn new() -> Self {
        Self {
            timeout: DEFAULT_PROBE_TIMEOUT,
        }
    }

    pub fn with_timeout(timeout: Duration) -> Self {
        Self { timeout }
    }
}

impl Default for LoopbackServerProbe {
    fn default() -> Self {
        Self::new()
    }
}

impl SlskdServerProbe for LoopbackServerProbe {
    fn probe(
        &self,
        web_port: SlskdWebPort,
        api_key: &SlskdApiKey,
    ) -> Result<SlskdApplicationState, ServerProbeError> {
        let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, web_port.get()));
        let mut stream = TcpStream::connect_timeout(&addr, self.timeout)
            .map_err(|err| ServerProbeError::Unreachable(err.to_string()))?;
        let _ = stream.set_read_timeout(Some(self.timeout));
        let _ = stream.set_write_timeout(Some(self.timeout));

        let request = format!(
            "GET /api/v0/application HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-API-Key: {}\r\nAccept: application/json\r\nConnection: close\r\n\r\n",
            web_port.get(),
            api_key.expose()
        );
        stream
            .write_all(request.as_bytes())
            .and_then(|()| stream.flush())
            .map_err(|err| ServerProbeError::Unreachable(err.to_string()))?;

        let raw = read_bounded_http_response(&mut stream)
            .map_err(|err| ServerProbeError::Unreachable(err.to_string()))?;
        parse_http_application_response(&raw)
    }
}

fn read_bounded_http_response(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = stream.read(&mut chunk)?;
        if n == 0 {
            break;
        }
        if out.len().saturating_add(n) > MAX_RESPONSE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "HTTP response exceeded 256 KiB limit",
            ));
        }
        out.extend_from_slice(&chunk[..n]);
    }
    Ok(out)
}

/// Parse a raw HTTP/1.1 response from `GET /api/v0/application` into [`SlskdApplicationState`].
pub(crate) fn parse_http_application_response(
    raw: &[u8],
) -> Result<SlskdApplicationState, ServerProbeError> {
    let split_idx = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| {
            ServerProbeError::InvalidResponse("missing HTTP header terminator".to_string())
        })?;
    let header_bytes = &raw[..split_idx];
    let body_bytes = &raw[split_idx + 4..];

    let header_text = std::str::from_utf8(header_bytes).map_err(|err| {
        ServerProbeError::InvalidResponse(format!("non-UTF-8 HTTP headers: {err}"))
    })?;
    let mut lines = header_text.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| ServerProbeError::InvalidResponse("missing HTTP status line".to_string()))?;
    let status_code = parse_status_code(status_line)?;

    match status_code {
        200 => {}
        401 => return Err(ServerProbeError::Unauthorized),
        403 => return Err(ServerProbeError::Forbidden),
        other => return Err(ServerProbeError::UnexpectedStatus(other)),
    }

    let mut is_chunked = false;
    let mut content_length: Option<usize> = None;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim();
            let value = value.trim();
            if name.eq_ignore_ascii_case("transfer-encoding")
                && value.to_ascii_lowercase().contains("chunked")
            {
                is_chunked = true;
            } else if name.eq_ignore_ascii_case("content-length") {
                if let Ok(len) = value.parse::<usize>() {
                    content_length = Some(len);
                }
            }
        }
    }

    let decoded_body: Vec<u8> = if is_chunked {
        decode_chunked_body(body_bytes)?
    } else if let Some(len) = content_length {
        if body_bytes.len() < len {
            return Err(ServerProbeError::InvalidResponse(format!(
                "truncated HTTP body: expected {len} bytes, got {}",
                body_bytes.len()
            )));
        }
        body_bytes[..len].to_vec()
    } else {
        body_bytes.to_vec()
    };

    serde_json::from_slice::<SlskdApplicationState>(&decoded_body).map_err(|err| {
        ServerProbeError::InvalidResponse(format!("invalid application state JSON: {err}"))
    })
}

fn parse_status_code(status_line: &str) -> Result<u16, ServerProbeError> {
    let mut parts = status_line.split_whitespace();
    let version = parts
        .next()
        .ok_or_else(|| ServerProbeError::InvalidResponse("empty status line".to_string()))?;
    if !version.starts_with("HTTP/") {
        return Err(ServerProbeError::InvalidResponse(format!(
            "unexpected HTTP version token {version:?}"
        )));
    }
    let code_str = parts
        .next()
        .ok_or_else(|| ServerProbeError::InvalidResponse("missing HTTP status code".to_string()))?;
    code_str
        .parse::<u16>()
        .map_err(|_| ServerProbeError::InvalidResponse(format!("invalid status code {code_str:?}")))
}

fn decode_chunked_body(mut remaining: &[u8]) -> Result<Vec<u8>, ServerProbeError> {
    let mut out = Vec::new();
    loop {
        let line_end = remaining
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| {
                ServerProbeError::InvalidResponse("unterminated chunk size line".to_string())
            })?;
        let size_line = std::str::from_utf8(&remaining[..line_end]).map_err(|_| {
            ServerProbeError::InvalidResponse("non-UTF-8 chunk size line".to_string())
        })?;
        let hex_part = size_line.split(';').next().unwrap_or("").trim();
        let chunk_len = usize::from_str_radix(hex_part, 16).map_err(|_| {
            ServerProbeError::InvalidResponse(format!("invalid chunk size {hex_part:?}"))
        })?;
        remaining = &remaining[line_end + 2..];
        if chunk_len == 0 {
            return Ok(out);
        }
        if remaining.len() < chunk_len + 2 {
            return Err(ServerProbeError::InvalidResponse(
                "truncated chunk payload".to_string(),
            ));
        }
        if out.len().saturating_add(chunk_len) > MAX_RESPONSE_BYTES {
            return Err(ServerProbeError::InvalidResponse(
                "chunked response exceeded 256 KiB limit".to_string(),
            ));
        }
        out.extend_from_slice(&remaining[..chunk_len]);
        if &remaining[chunk_len..chunk_len + 2] != b"\r\n" {
            return Err(ServerProbeError::InvalidResponse(
                "missing CRLF after chunk payload".to_string(),
            ));
        }
        remaining = &remaining[chunk_len + 2..];
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_real_slskd_application_state_with_retrying_and_stopped_watchdog() {
        // Reconnecting after network drop: Disconnected + watchdog enabled with nextAttemptAt.
        let retrying_body = r#"{
            "version": {"full": "0.26.2.0", "current": "0.26.2"},
            "pendingReconnect": false,
            "pendingRestart": false,
            "server": {
                "state": "Disconnected",
                "isConnected": false,
                "isConnecting": false,
                "isLoggedIn": false,
                "isLoggingIn": false,
                "isTransitioning": false
            },
            "connectionWatchdog": {
                "isEnabled": true,
                "isAttemptingConnection": true,
                "isAwaitingVpn": false,
                "nextAttemptAt": "2026-12-07T00:05:00Z"
            },
            "rooms": [],
            "users": []
        }"#;
        let raw_retrying = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            retrying_body.len(),
            retrying_body
        );
        let state = parse_http_application_response(raw_retrying.as_bytes())
            .expect("parse retrying application state");
        assert!(state.is_disconnected_retrying());
        assert!(!state.is_disconnected_final());
        assert!(!state.is_ready());
        assert_eq!(
            state.connection_watchdog.next_attempt_at.as_deref(),
            Some("2026-12-07T00:05:00Z")
        );

        // Final stop after rejected login or kick: nextAttemptAt omitted by WhenWritingNull.
        let final_body = r#"{
            "server": {
                "state": "Disconnected",
                "isConnected": false,
                "isConnecting": false,
                "isLoggedIn": false,
                "isLoggingIn": false,
                "isTransitioning": false
            },
            "connectionWatchdog": {
                "isEnabled": false,
                "isAttemptingConnection": false,
                "isAwaitingVpn": false
            }
        }"#;
        let raw_final = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
            final_body.len(),
            final_body
        );
        let final_state = parse_http_application_response(raw_final.as_bytes())
            .expect("parse final disconnected state");
        assert!(final_state.is_disconnected_final());
        assert!(!final_state.is_disconnected_retrying());
        assert_eq!(final_state.connection_watchdog.next_attempt_at, None);

        // Missing connectionWatchdog is rejected cleanly as InvalidResponse.
        let missing_watchdog = r#"{"server":{"state":"Disconnected","isConnected":false,"isConnecting":false,"isLoggedIn":false,"isLoggingIn":false,"isTransitioning":false}}"#;
        let raw_missing = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
            missing_watchdog.len(),
            missing_watchdog
        );
        assert!(matches!(
            parse_http_application_response(raw_missing.as_bytes()),
            Err(ServerProbeError::InvalidResponse(_))
        ));
    }
}
