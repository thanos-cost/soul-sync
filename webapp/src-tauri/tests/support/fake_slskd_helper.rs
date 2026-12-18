//! Standalone fake slskd helper binary compiled on demand by `tests/slskd_supervisor.rs`.
//!
//! Speaks loopback HTTP/1.1 `GET /api/v0/application` with `X-API-Key` validation, reads
//! `web.port` and `soulseek.listen_port` from `$SLSKD_APP_DIR/slskd.yml`, records each launch to
//! `$SLSKD_APP_DIR/launches.jsonl`, and follows per-launch behavior instructions from
//! `$SLSKD_APP_DIR/fake-behavior.txt` (key=value lines, zero external crates).

use std::collections::BTreeMap;
use std::env;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{self, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const SIGTERM: i32 = 15;
const READY_LINE: &str = "READY";

static SIGTERM_RECEIVED: AtomicBool = AtomicBool::new(false);

extern "C" {
    fn signal(sig: i32, handler: usize) -> usize;
    fn getpgid(pid: i32) -> i32;
    fn _exit(status: i32) -> !;
}

extern "C" fn on_sigterm_defer(_sig: i32) {
    SIGTERM_RECEIVED.store(true, Ordering::SeqCst);
}

extern "C" fn on_sigterm_ignore(_sig: i32) {}

extern "C" fn on_sigterm_exit_0(_sig: i32) {
    unsafe { _exit(0) }
}

extern "C" fn on_sigterm_exit_1(_sig: i32) {
    unsafe { _exit(1) }
}

#[derive(Debug)]
struct LaunchBehavior {
    exit_immediately: Option<i32>,
    responses: Vec<String>,
    chunked: bool,
    http_status: u16,
    sigterm_mode: String,
    spawn_grandchild: bool,
    bind_http: bool,
    /// Wait this long before binding the web port, like a start that macOS or a busy Mac slows.
    bind_delay_ms: u64,
    max_lifetime_secs: u64,
}

impl Default for LaunchBehavior {
    fn default() -> Self {
        Self {
            exit_immediately: None,
            responses: vec![
                r#"{"server":{"state":"Connecting","isConnected":false,"isConnecting":true,"isLoggedIn":false,"isLoggingIn":false,"isTransitioning":true},"connectionWatchdog":{"isEnabled":true,"isAttemptingConnection":true,"isAwaitingVpn":false}}"#.to_string(),
                r#"{"server":{"address":"vps.slsknet.org","ipEndPoint":"208.76.170.59:2271","state":"Connected, LoggingIn","isConnected":true,"isConnecting":false,"isLoggedIn":false,"isLoggingIn":true,"isTransitioning":true},"connectionWatchdog":{"isEnabled":false,"isAttemptingConnection":true,"isAwaitingVpn":false}}"#.to_string(),
                r#"{"server":{"address":"vps.slsknet.org","ipEndPoint":"208.76.170.59:2271","state":"Connected, LoggedIn","isConnected":true,"isConnecting":false,"isLoggedIn":true,"isLoggingIn":false,"isTransitioning":false},"connectionWatchdog":{"isEnabled":false,"isAttemptingConnection":false,"isAwaitingVpn":false}}"#.to_string(),
            ],
            chunked: false,
            http_status: 200,
            sigterm_mode: "exit_1".to_string(),
            spawn_grandchild: false,
            bind_http: true,
            bind_delay_ms: 0,
            max_lifetime_secs: 30,
        }
    }
}

fn parse_behavior_for_launch(app_dir: &Path, launch_index: usize) -> LaunchBehavior {
    let specific = app_dir.join(format!("fake-behavior-{launch_index}.txt"));
    let default_file = app_dir.join("fake-behavior.txt");
    let path = if specific.is_file() {
        specific
    } else if default_file.is_file() {
        default_file
    } else {
        return LaunchBehavior::default();
    };

    let Ok(text) = fs::read_to_string(path) else {
        return LaunchBehavior::default();
    };

    let mut behavior = LaunchBehavior::default();
    let mut custom_responses = Vec::new();

    for raw_line in text.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, val)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        let val = val.trim();
        match key {
            "exit_immediately" => {
                behavior.exit_immediately = val.parse::<i32>().ok();
            }
            "response" => {
                custom_responses.push(val.to_string());
            }
            "chunked" => {
                behavior.chunked = val == "true";
            }
            "http_status" => {
                if let Ok(code) = val.parse::<u16>() {
                    behavior.http_status = code;
                }
            }
            "sigterm_mode" => {
                behavior.sigterm_mode = val.to_string();
            }
            "spawn_grandchild" => {
                behavior.spawn_grandchild = val == "true";
            }
            "bind_http" => {
                behavior.bind_http = val != "false";
            }
            "bind_delay_ms" => {
                if let Ok(ms) = val.parse::<u64>() {
                    behavior.bind_delay_ms = ms;
                }
            }
            "max_lifetime_secs" => {
                if let Ok(secs) = val.parse::<u64>() {
                    behavior.max_lifetime_secs = secs;
                }
            }
            _ => {}
        }
    }

    if !custom_responses.is_empty() {
        behavior.responses = custom_responses;
    }

    behavior
}

fn parse_yaml_ports(yaml: &str) -> (Option<u16>, Option<u16>) {
    let mut section = "";
    let mut web_port = None;
    let mut listen_port = None;
    for line in yaml.lines() {
        let trimmed = line.trim();
        if !line.starts_with(' ') && trimmed.ends_with(':') {
            section = trimmed.trim_end_matches(':');
            continue;
        }
        if section == "web" {
            if let Some(rest) = trimmed.strip_prefix("port:") {
                web_port = rest.trim().parse::<u16>().ok();
            }
        } else if section == "soulseek" {
            if let Some(rest) = trimmed.strip_prefix("listen_port:") {
                listen_port = rest.trim().parse::<u16>().ok();
            }
        }
    }
    (web_port, listen_port)
}

fn json_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 2);
    out.push('"');
    for ch in input.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn next_launch_index(app_dir: &Path) -> usize {
    let log_path = app_dir.join("launches.jsonl");
    match fs::read_to_string(&log_path) {
        Ok(content) => content.lines().filter(|l| !l.trim().is_empty()).count(),
        Err(_) => 0,
    }
}

fn record_launch(
    app_dir: &Path,
    pid: u32,
    pgid: i32,
    web_port: Option<u16>,
    listen_port: Option<u16>,
    yaml_mode: Option<u32>,
    yaml_content: &str,
    env_map: &BTreeMap<String, String>,
) {
    let log_path = app_dir.join("launches.jsonl");
    let keys_json: Vec<String> = env_map.keys().map(|k| json_escape(k)).collect();
    let web_pw = env_map
        .get("SLSKD_PASSWORD")
        .map(|v| json_escape(v))
        .unwrap_or_else(|| "null".to_string());
    let has_downloads = app_dir.join("downloads").is_dir();
    let has_incomplete = app_dir.join("incomplete").is_dir();
    let line = format!(
        "{{\"pid\":{},\"pgid\":{},\"web_port\":{},\"listen_port\":{},\"yaml_mode\":{},\"has_downloads\":{},\"has_incomplete\":{},\"env_keys\":[{}],\"slskd_password\":{},\"yaml\":{}}}\n",
        pid,
        pgid,
        web_port.map(|p| p.to_string()).unwrap_or_else(|| "null".to_string()),
        listen_port.map(|p| p.to_string()).unwrap_or_else(|| "null".to_string()),
        yaml_mode.map(|m| m.to_string()).unwrap_or_else(|| "null".to_string()),
        has_downloads,
        has_incomplete,
        keys_json.join(","),
        web_pw,
        json_escape(yaml_content),
    );
    if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(log_path) {
        let _ = file.write_all(line.as_bytes());
        let _ = file.flush();
    }
}

fn handle_http_connection(
    mut stream: TcpStream,
    expected_api_key: &str,
    behavior: &LaunchBehavior,
    poll_count: &mut usize,
) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));

    let mut buf = [0u8; 4096];
    let n = match stream.read(&mut buf) {
        Ok(n) if n > 0 => n,
        _ => return,
    };
    let req = String::from_utf8_lossy(&buf[..n]);
    let mut lines = req.lines();
    let request_line = lines.next().unwrap_or("");
    let mut api_key_header: Option<String> = None;
    for line in lines {
        if line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("x-api-key") {
                api_key_header = Some(value.trim().to_string());
            }
        }
    }

    if !request_line.starts_with("GET /api/v0/application ") {
        let resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        let _ = stream.write_all(resp.as_bytes());
        return;
    }

    if api_key_header.as_deref() != Some(expected_api_key) {
        let resp = "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        let _ = stream.write_all(resp.as_bytes());
        return;
    }

    if behavior.http_status != 200 {
        let reason = match behavior.http_status {
            401 => "Unauthorized",
            403 => "Forbidden",
            500 => "Internal Server Error",
            _ => "Error",
        };
        let resp = format!(
            "HTTP/1.1 {} {}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            behavior.http_status, reason
        );
        let _ = stream.write_all(resp.as_bytes());
        return;
    }

    let idx = (*poll_count).min(behavior.responses.len().saturating_sub(1));
    *poll_count += 1;
    let body = behavior
        .responses
        .get(idx)
        .map(String::as_str)
        .unwrap_or("{}");

    if behavior.chunked {
        let mid = body.len() / 2;
        let part1 = &body[..mid];
        let part2 = &body[mid..];
        let mut resp = String::from(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json; charset=utf-8\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
        );
        if !part1.is_empty() {
            resp.push_str(&format!("{:x}\r\n{}\r\n", part1.len(), part1));
        }
        if !part2.is_empty() {
            resp.push_str(&format!("{:x}\r\n{}\r\n", part2.len(), part2));
        }
        resp.push_str("0\r\n\r\n");
        let _ = stream.write_all(resp.as_bytes());
    } else {
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = stream.write_all(resp.as_bytes());
    }
    let _ = stream.flush();
}

fn install_sigterm_handler(sigterm_mode: &str) {
    match sigterm_mode {
        "ignore" => unsafe {
            signal(SIGTERM, on_sigterm_ignore as *const () as usize);
        },
        "exit_0" => {
            unsafe {
                signal(SIGTERM, on_sigterm_exit_0 as *const () as usize);
            }
            if SIGTERM_RECEIVED.load(Ordering::SeqCst) {
                unsafe { _exit(0) }
            }
        }
        _ => {
            unsafe {
                signal(SIGTERM, on_sigterm_exit_1 as *const () as usize);
            }
            if SIGTERM_RECEIVED.load(Ordering::SeqCst) {
                unsafe { _exit(1) }
            }
        }
    }
}

fn emit_ready() {
    let mut stdout = std::io::stdout();
    let _ = writeln!(stdout, "{READY_LINE}");
    let _ = stdout.flush();
}

fn wait_for_ready_stdout(stdout: ChildStdout) -> Option<BufReader<ChildStdout>> {
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    match reader.read_line(&mut line) {
        Ok(n) if n > 0 && line.trim() == READY_LINE => Some(reader),
        _ => None,
    }
}

fn write_file_atomically(path: &Path, contents: &str) -> bool {
    let Some(parent) = path.parent() else {
        return false;
    };
    let tmp = parent.join(format!(".grandchild.pid.{}.tmp", process::id()));
    if fs::write(&tmp, contents).is_err() {
        let _ = fs::remove_file(&tmp);
        return false;
    }
    if fs::rename(&tmp, path).is_err() {
        let _ = fs::remove_file(&tmp);
        return false;
    }
    true
}

fn main() {
    // Allow standalone direct invocation for reaping tests: `--sleep-only <secs> [sigterm_mode]`
    let args: Vec<String> = env::args().collect();
    if args.get(1).map(String::as_str) == Some("--sleep-only") {
        let secs: u64 = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(20);
        let sigterm_mode = args.get(3).cloned().unwrap_or_else(|| "exit_1".to_string());
        install_sigterm_handler(&sigterm_mode);
        emit_ready();
        let deadline = Instant::now() + Duration::from_secs(secs);
        while Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        process::exit(0);
    }

    unsafe {
        signal(SIGTERM, on_sigterm_defer as *const () as usize);
    }

    let app_dir = match env::var("SLSKD_APP_DIR") {
        Ok(dir) if !dir.is_empty() => PathBuf::from(dir),
        _ => process::exit(2),
    };
    let expected_api_key = env::var("SLSKD_API_KEY").unwrap_or_default();
    let env_map: BTreeMap<String, String> = env::vars().collect();

    let yaml_path = app_dir.join("slskd.yml");
    let yaml_content = fs::read_to_string(&yaml_path).unwrap_or_default();
    let yaml_mode = fs::metadata(&yaml_path)
        .ok()
        .map(|m| m.permissions().mode() & 0o777);
    let (web_port, listen_port) = parse_yaml_ports(&yaml_content);

    let pid = process::id();
    let pgid = unsafe { getpgid(0) };

    let launch_index = next_launch_index(&app_dir);
    record_launch(
        &app_dir,
        pid,
        pgid,
        web_port,
        listen_port,
        yaml_mode,
        &yaml_content,
        &env_map,
    );

    let behavior = parse_behavior_for_launch(&app_dir, launch_index);

    if let Some(code) = behavior.exit_immediately {
        process::exit(code);
    }

    install_sigterm_handler(&behavior.sigterm_mode);

    let mut _grandchild = None;
    let mut _grandchild_stdout = None;
    if behavior.spawn_grandchild {
        let exe = env::current_exe().unwrap_or_else(|_| process::exit(5));
        let mut child = Command::new(exe)
            .args(["--sleep-only", "30", &behavior.sigterm_mode])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|_| process::exit(5));
        let Some(stdout) = child.stdout.take() else {
            let _ = child.kill();
            let _ = child.wait();
            process::exit(5);
        };
        let Some(reader) = wait_for_ready_stdout(stdout) else {
            let _ = child.kill();
            let _ = child.wait();
            process::exit(5);
        };
        if !write_file_atomically(
            &app_dir.join("grandchild.pid"),
            &format!("{}\n", child.id()),
        ) {
            let _ = child.kill();
            let _ = child.wait();
            process::exit(5);
        }
        _grandchild_stdout = Some(reader);
        _grandchild = Some(child);
    }

    let deadline = Instant::now() + Duration::from_secs(behavior.max_lifetime_secs);

    if !behavior.bind_http {
        emit_ready();
        while Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        process::exit(0);
    }

    let port = match web_port {
        Some(p) => p,
        None => process::exit(3),
    };
    thread::sleep(Duration::from_millis(behavior.bind_delay_ms));
    let listener = match TcpListener::bind(("127.0.0.1", port)) {
        Ok(l) => l,
        Err(_) => process::exit(4),
    };
    let _ = listener.set_nonblocking(true);
    emit_ready();

    let mut poll_count = 0usize;
    while Instant::now() < deadline {
        match listener.accept() {
            Ok((stream, _addr)) => {
                handle_http_connection(stream, &expected_api_key, &behavior, &mut poll_count);
            }
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(10));
            }
            Err(_) => {
                thread::sleep(Duration::from_millis(10));
            }
        }
    }
    process::exit(0);
}
