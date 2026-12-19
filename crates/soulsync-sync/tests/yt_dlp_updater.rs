//! Seam tests for the managed `yt-dlp` helper updater, GitHub Releases adapter,
//! process smoke check, and `YtDlpRunner` implementations (Phase 4).
//!
//! Every test runs inside `tempfile::tempdir()` against fake POSIX scripts or a
//! loopback HTTP server bound to `127.0.0.1:0`. No test contacts GitHub or YouTube,
//! runs real `yt-dlp`, or writes outside its temp folder.

use std::collections::HashMap;
use std::fs;
use std::io::{self, Cursor, Write as _};
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use sha2::{Digest, Sha256};
use soulsync_core::app_db::AppDb;
use soulsync_core::secrets::InMemorySecretStore;
use soulsync_core::settings::{SettingKey, SettingWrite, SettingsStore};
use soulsync_sync::settings::EngineSettings;
use soulsync_sync::status::{
    EngineError, EngineStatus, EngineStatusStore, IgnoringEngineStatusObserver, SlskdHelperState,
};
use soulsync_sync::yt_dlp::{
    FakeYtDlpReleaseSource, FakeYtDlpRunner, FakeYtDlpSmokeCheck, FlatPlaylistEntry,
    GitHubYtDlpReleaseConfig, GitHubYtDlpReleaseSource, ProcessYtDlpRunner, ProcessYtDlpSmokeCheck,
    SmokeCheckFuture, YtDlpError, YtDlpInstallOutcome, YtDlpManager, YtDlpPaths, YtDlpRelease,
    YtDlpReleaseAsset, YtDlpReleaseSource, YtDlpRunner, YtDlpSmokeCheck, YtDlpUpdateError,
    YT_DLP_CHECKSUMS_ASSET_NAME, YT_DLP_EXECUTABLE_NAME, YT_DLP_ZIP_ASSET_NAME,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Notify};
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipWriter};

fn write_executable_script(path: &Path, body: &str) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create script parent dir");
    }
    fs::write(path, body).expect("write script");
    let mut perms = fs::metadata(path).expect("script metadata").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(path, perms).expect("chmod +x script");
}

fn install_active_script(paths: &YtDlpPaths, tag: &str, body: &str) -> PathBuf {
    let version_executable = paths.version_executable(tag).expect("valid version tag");
    write_executable_script(&version_executable, body);
    let active_link = paths.active_link();
    if active_link.symlink_metadata().is_ok() {
        fs::remove_file(&active_link).expect("remove old active link");
    }
    symlink(
        paths.relative_version_target(tag).expect("rel target"),
        &active_link,
    )
    .expect("create active symlink");
    version_executable
}

fn process_exists(pid: i32) -> bool {
    // SAFETY: `kill(pid, 0)` probes process table existence (including zombies on macOS).
    let rc = unsafe { libc::kill(pid, 0) };
    if rc == 0 {
        return true;
    }
    io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

// macOS scans a newly written executable on its first run, and the scans queue. A fake helper
// can take seconds to reach its first line, so no test may assume how soon it starts.

/// Reaching this means the fake helper never ran.
const HELPER_START_LIMIT: Duration = Duration::from_secs(120);
/// Time allowed for killed processes to leave the process table.
const PROCESS_EXIT_LIMIT: Duration = Duration::from_secs(60);
/// A process timeout no test waits out. Tests that need it to expire move Tokio's clock.
const HANGING_RUN_TIMEOUT: Duration = Duration::from_secs(3600);

/// A helper that records its own PID and a grandchild's, then hangs for longer than
/// [`PROCESS_EXIT_LIMIT`].
fn hanging_helper_script(pid_file: &Path) -> String {
    format!(
        r#"#!/bin/sh
trap '' TERM
/bin/sleep 600 &
grandchild=$!
printf '%s %s\n' "$$" "$grandchild" > "{pid_file}"
wait
"#,
        pid_file = pid_file.display(),
    )
}

/// Wait until [`hanging_helper_script`] has written both PIDs.
async fn wait_for_helper_pids(pid_file: &Path) -> (i32, i32) {
    let deadline = Instant::now() + HELPER_START_LIMIT;
    loop {
        if let Ok(content) = fs::read_to_string(pid_file) {
            if content.ends_with('\n') {
                let mut pids = content
                    .split_whitespace()
                    .map(|pid| pid.parse().expect("parse pid"));
                return (
                    pids.next().expect("child pid"),
                    pids.next().expect("grandchild pid"),
                );
            }
        }
        assert!(
            Instant::now() < deadline,
            "fake helper never wrote its PIDs"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Move Tokio's clock, which the process timeout reads, forward without waiting.
async fn advance_tokio_clock(duration: Duration) {
    tokio::time::pause();
    tokio::time::advance(duration).await;
    tokio::time::resume();
}

async fn assert_process_exits(pid: i32, role: &str) {
    let deadline = Instant::now() + PROCESS_EXIT_LIMIT;
    while process_exists(pid) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!process_exists(pid), "{role} pid {pid} must be killed");
}

#[tokio::test]
async fn fake_adapters_return_configured_responses_and_errors() {
    let runner = FakeYtDlpRunner::new();
    let default_entry = FlatPlaylistEntry::new("def00000001", Some("Default Artist - Song".into()));
    let specific_entry = FlatPlaylistEntry::new("vid00000001", Some("Specific - Track".into()));
    runner
        .set_default_entries(vec![default_entry.clone()])
        .expect("set defaults");
    runner
        .set_playlist_entries(
            "https://www.youtube.com/playlist?list=PLtest",
            vec![specific_entry.clone()],
        )
        .expect("set specific");

    assert_eq!(
        runner
            .fetch_flat_playlist("https://www.youtube.com/playlist?list=PLtest")
            .await
            .expect("specific playlist"),
        vec![specific_entry]
    );
    assert_eq!(
        runner
            .fetch_flat_playlist("https://www.youtube.com/playlist?list=PLother")
            .await
            .expect("default playlist"),
        vec![default_entry]
    );
    assert_eq!(
        runner.recorded_urls().expect("recorded urls"),
        vec![
            "https://www.youtube.com/playlist?list=PLtest".to_string(),
            "https://www.youtube.com/playlist?list=PLother".to_string(),
        ]
    );

    runner
        .set_error(Some(YtDlpError::Missing {
            path: PathBuf::from("/missing/yt-dlp_macos"),
        }))
        .expect("set runner error");
    assert!(matches!(
        runner
            .fetch_flat_playlist("https://www.youtube.com/playlist?list=PLtest")
            .await,
        Err(YtDlpError::Missing { .. })
    ));

    let source = FakeYtDlpReleaseSource::new();
    let release = YtDlpRelease {
        tag_name: "2026.12.06".to_string(),
        published_at: Some("2026-12-06T01:09:05Z".to_string()),
        assets: vec![YtDlpReleaseAsset {
            name: "SHA2-256SUMS".to_string(),
            download_url: "https://example.invalid/SHA2-256SUMS".to_string(),
            size: 10,
            digest: None,
        }],
    };
    source
        .set_latest_release(Some(release.clone()))
        .expect("set release");
    source
        .set_text_asset("https://example.invalid/SHA2-256SUMS", "abc  file\n")
        .expect("set text");
    source
        .set_file_asset("https://example.invalid/asset.bin", vec![1, 2, 3, 4])
        .expect("set file asset");

    assert_eq!(
        source.fetch_latest_release().await.expect("release"),
        release
    );
    assert_eq!(source.fetch_count().expect("count"), 1);
    assert_eq!(
        source
            .download_text("https://example.invalid/SHA2-256SUMS")
            .await
            .expect("text"),
        "abc  file\n"
    );
    let tmp = tempfile::tempdir().expect("tempdir");
    let dest = tmp.path().join("asset.out");
    let written = source
        .download_to_file("https://example.invalid/asset.bin", &dest)
        .await
        .expect("download");
    assert_eq!(written, 4);
    assert_eq!(fs::read(&dest).expect("read file asset"), vec![1, 2, 3, 4]);

    let smoke = FakeYtDlpSmokeCheck::new();
    assert_eq!(
        smoke.verify_executable(&dest).await.expect("default ok"),
        "2026.12.06"
    );
    assert_eq!(smoke.checked_paths().expect("paths"), vec![dest.clone()]);
    smoke
        .set_result(Err(YtDlpUpdateError::SmokeCheckFailed {
            detail: "bad executable".to_string(),
        }))
        .expect("set smoke err");
    assert!(matches!(
        smoke.verify_executable(&dest).await,
        Err(YtDlpUpdateError::SmokeCheckFailed { .. })
    ));
}

#[tokio::test]
async fn process_runner_returns_missing_when_executable_absent_or_not_executable() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = YtDlpPaths::from_data_dir(tmp.path());
    let runner = ProcessYtDlpRunner::new(paths.clone());

    let err = runner
        .fetch_flat_playlist("https://www.youtube.com/playlist?list=PLmissing")
        .await
        .expect_err("missing executable must fail");
    assert!(matches!(err, YtDlpError::Missing { .. }), "got {err:?}");

    // Install a file without execute permissions.
    let executable = paths.version_executable("2026.12.06").expect("valid tag");
    fs::create_dir_all(executable.parent().expect("parent")).expect("create version dir");
    fs::write(&executable, "#!/bin/sh\necho '{}'\n").expect("write non-exec file");
    let mut perms = fs::metadata(&executable).expect("meta").permissions();
    perms.set_mode(0o644);
    fs::set_permissions(&executable, perms).expect("chmod 0644");
    symlink(
        paths.relative_version_target("2026.12.06").expect("rel"),
        paths.active_link(),
    )
    .expect("active link");

    let err = runner
        .fetch_flat_playlist("https://www.youtube.com/playlist?list=PLnoexec")
        .await
        .expect_err("non-executable file must fail");
    assert!(matches!(err, YtDlpError::Missing { .. }), "got {err:?}");
}

#[tokio::test]
async fn process_runner_passes_expected_flags_isolated_env_and_parses_flat_playlist_json() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = YtDlpPaths::from_data_dir(tmp.path());
    let capture_args = paths.root_dir().join("captured_args.txt");
    let capture_env = paths.root_dir().join("captured_env.txt");

    let script = format!(
        r#"#!/bin/sh
printf '%s\n' "$@" > "{args}"
env > "{env}"
cat <<'JSON'
{{
  "_type": "playlist",
  "id": "PL00000000000000000000000000000001",
  "title": "Sample YouTube Playlist",
  "entries": [
    {{
      "_type": "url",
      "ie_key": "Youtube",
      "id": "aaaaaaaaaaa",
      "url": "https://www.youtube.com/watch?v=aaaaaaaaaaa",
      "title": "Example Artist - Example Song (Official Audio)",
      "duration": 215.4,
      "channel": "Example Artist",
      "uploader": "Example Artist"
    }},
    {{
      "_type": "url",
      "ie_key": "Youtube",
      "id": "bbbbbbbbbbb",
      "url": "https://www.youtube.com/watch?v=bbbbbbbbbbb",
      "title": "[Private video]",
      "duration": null,
      "channel": null,
      "uploader": null
    }},
    {{
      "_type": "url",
      "ie_key": "Youtube",
      "id": "",
      "title": "Blank ID Entry"
    }},
    null
  ]
}}
JSON
"#,
        args = capture_args.display(),
        env = capture_env.display(),
    );
    install_active_script(&paths, "2026.12.06", &script);

    let runner = ProcessYtDlpRunner::new(paths.clone());
    let playlist_url = "https://www.youtube.com/playlist?list=PL00000000000000000000000000000001";
    let entries = runner
        .fetch_flat_playlist(playlist_url)
        .await
        .expect("fetch flat playlist");

    assert_eq!(entries.len(), 2);
    assert_eq!(
        entries[0],
        FlatPlaylistEntry {
            id: "aaaaaaaaaaa".to_string(),
            title: Some("Example Artist - Example Song (Official Audio)".to_string()),
            url: Some("https://www.youtube.com/watch?v=aaaaaaaaaaa".to_string()),
            channel: Some("Example Artist".to_string()),
            uploader: Some("Example Artist".to_string()),
            duration_secs: Some(215),
        }
    );
    assert_eq!(entries[1].id, "bbbbbbbbbbb");
    assert_eq!(entries[1].title.as_deref(), Some("[Private video]"));

    let args: Vec<String> = fs::read_to_string(&capture_args)
        .expect("read args")
        .lines()
        .map(str::to_string)
        .collect();
    assert_eq!(
        args,
        vec![
            "--no-update",
            "--ignore-config",
            "--flat-playlist",
            "--dump-single-json",
            "--no-warnings",
            "--ignore-errors",
            "--socket-timeout",
            "30",
            "--",
            playlist_url,
        ]
    );
    for forbidden in [
        "--cookies",
        "--cookies-from-browser",
        "--username",
        "--password",
        "--netrc",
    ] {
        assert!(
            !args.iter().any(|arg| arg.starts_with(forbidden)),
            "must never pass {forbidden}: {args:?}"
        );
    }

    let env_text = fs::read_to_string(&capture_env).expect("read env");
    let mut env_map = std::collections::HashMap::new();
    for line in env_text.lines() {
        if let Some((k, v)) = line.split_once('=') {
            env_map.insert(k.to_string(), v.to_string());
        }
    }
    assert_eq!(
        env_map.get("PATH").map(String::as_str),
        Some("/usr/bin:/bin")
    );
    assert_eq!(env_map.get("LANG").map(String::as_str), Some("en_US.UTF-8"));
    let yt_dlp_tmp = paths.tmp_dir();
    for key in ["HOME", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "TMPDIR"] {
        let val = env_map
            .get(key)
            .unwrap_or_else(|| panic!("missing env var {key}: {env_map:?}"));
        assert!(
            Path::new(val).starts_with(&yt_dlp_tmp),
            "{key}={val} must stay inside {}",
            yt_dlp_tmp.display()
        );
    }
    // Verify env_clear() prevented inherited host env vars from leaking into the child.
    let allowed_env_keys = [
        "PATH",
        "HOME",
        "XDG_CONFIG_HOME",
        "XDG_CACHE_HOME",
        "TMPDIR",
        "LANG",
        "PWD",
        "SHLVL",
        "_",
    ];
    for key in env_map.keys() {
        assert!(
            allowed_env_keys.contains(&key.as_str()),
            "unexpected inherited env var leaked to yt-dlp child: {key}"
        );
    }
    // Per-run scratch dir inside tmp/ must be cleaned up automatically after exit.
    assert!(
        list_dir_names(&yt_dlp_tmp).is_empty(),
        "runner scratch dir under tmp/ must be cleaned after execution"
    );

    // Leading `-` input must be placed strictly after `--` so yt-dlp never parses it as a flag.
    let _ = runner.fetch_flat_playlist("--cookies=/etc/passwd").await;
    let dash_args: Vec<String> = fs::read_to_string(&capture_args)
        .expect("read dash args")
        .lines()
        .map(str::to_string)
        .collect();
    let dd_pos = dash_args
        .iter()
        .position(|a| a == "--")
        .expect("must contain -- separator");
    assert_eq!(
        dash_args.get(dd_pos + 1).map(String::as_str),
        Some("--cookies=/etc/passwd")
    );
    assert!(
        !dash_args[..dd_pos]
            .iter()
            .any(|a| a.starts_with("--cookies")),
        "no cookie flag may appear before --: {dash_args:?}"
    );

    // Verify no unrelated files were written directly into data_dir outside yt-dlp/.
    let data_dir_entries: Vec<String> = fs::read_dir(tmp.path())
        .expect("read data_dir")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(data_dir_entries, vec!["yt-dlp".to_string()]);
}

#[tokio::test]
async fn process_runner_handles_partial_error_exit_1_and_rejects_null_empty_or_invalid_json() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = YtDlpPaths::from_data_dir(tmp.path());
    let runner = ProcessYtDlpRunner::new(paths.clone());

    // Exit 1 with valid playlist entries (partial errors under --ignore-errors).
    install_active_script(
        &paths,
        "2026.12.06",
        r#"#!/bin/sh
echo "ERROR: one entry failed" >&2
echo '{"_type":"playlist","entries":[{"id":"ok000000001","title":"Artist - Track"}, null]}'
exit 1
"#,
    );
    let entries = runner
        .fetch_flat_playlist("https://www.youtube.com/playlist?list=PLpartial")
        .await
        .expect("partial error exit 1 with valid entries should succeed");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].id, "ok000000001");

    // Exit 1 with literal `null` stdout (missing/inaccessible playlist).
    install_active_script(
        &paths,
        "2026.12.06",
        r#"#!/bin/sh
echo "ERROR: playlist does not exist" >&2
echo "null"
exit 1
"#,
    );
    let err = runner
        .fetch_flat_playlist("https://www.youtube.com/playlist?list=PLmissing")
        .await
        .expect_err("null stdout on exit 1 must fail");
    assert!(
        matches!(
            err,
            YtDlpError::ProcessFailed {
                exit_code: Some(1),
                ..
            }
        ),
        "got {err:?}"
    );

    // Exit 0 with empty stdout.
    install_active_script(&paths, "2026.12.06", "#!/bin/sh\nexit 0\n");
    let err = runner
        .fetch_flat_playlist("https://www.youtube.com/playlist?list=PLempty")
        .await
        .expect_err("empty stdout must fail");
    assert!(
        matches!(err, YtDlpError::ProcessFailed { .. }),
        "got {err:?}"
    );

    // Exit 0 with malformed JSON.
    install_active_script(
        &paths,
        "2026.12.06",
        "#!/bin/sh\necho '{not-json'\nexit 0\n",
    );
    let err = runner
        .fetch_flat_playlist("https://www.youtube.com/playlist?list=PLbadjson")
        .await
        .expect_err("invalid json must fail");
    assert!(matches!(err, YtDlpError::InvalidJson { .. }), "got {err:?}");

    // Blank input rejected before spawning.
    let err = runner
        .fetch_flat_playlist("   ")
        .await
        .expect_err("blank url must fail");
    assert!(matches!(err, YtDlpError::InvalidInput(_)), "got {err:?}");
}

#[tokio::test]
async fn process_runner_kills_and_reaps_child_and_grandchild_on_timeout_with_no_zombie() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = YtDlpPaths::from_data_dir(tmp.path());
    let pid_file = paths.root_dir().join("hanging_pids.txt");
    install_active_script(&paths, "2026.12.06", &hanging_helper_script(&pid_file));

    let runner = ProcessYtDlpRunner::with_timeout(paths.clone(), HANGING_RUN_TIMEOUT);
    let handle = tokio::spawn(async move {
        runner
            .fetch_flat_playlist("https://www.youtube.com/playlist?list=PLtimeout")
            .await
    });
    let (child_pid, grandchild_pid) = wait_for_helper_pids(&pid_file).await;

    // Short of the configured timeout the run is still going.
    let margin = Duration::from_secs(600);
    advance_tokio_clock(HANGING_RUN_TIMEOUT - margin).await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(!handle.is_finished(), "run ended before its timeout");

    advance_tokio_clock(margin).await;
    let result = tokio::time::timeout(PROCESS_EXIT_LIMIT, handle)
        .await
        .expect("a timed-out run must not wait for its child to finish")
        .expect("join runner");
    assert_eq!(
        result,
        Err(YtDlpError::TimedOut {
            timeout_secs: HANGING_RUN_TIMEOUT.as_secs()
        })
    );

    // No polling: the direct child is reaped (zero zombie) before the call returns.
    assert!(
        !process_exists(child_pid),
        "direct child pid {child_pid} must be killed and reaped with no zombie"
    );
    assert_process_exits(grandchild_pid, "grandchild").await;
}

#[tokio::test]
async fn process_runner_kills_process_group_on_future_cancellation() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = YtDlpPaths::from_data_dir(tmp.path());
    let pid_file = paths.root_dir().join("cancel_pids.txt");
    install_active_script(&paths, "2026.12.06", &hanging_helper_script(&pid_file));

    let runner = ProcessYtDlpRunner::with_timeout(paths.clone(), HANGING_RUN_TIMEOUT);
    let handle = tokio::spawn(async move {
        runner
            .fetch_flat_playlist("https://www.youtube.com/playlist?list=PLcancel")
            .await
    });
    let (child_pid, grandchild_pid) = wait_for_helper_pids(&pid_file).await;

    handle.abort();
    let _ = handle.await;

    assert_process_exits(child_pid, "cancelled child").await;
    assert_process_exits(grandchild_pid, "cancelled grandchild").await;
}

#[tokio::test]
async fn process_smoke_check_runs_version_no_update_and_reaps_on_timeout() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let good_script = tmp.path().join(YT_DLP_EXECUTABLE_NAME);
    let args_file = tmp.path().join("smoke_args.txt");
    write_executable_script(
        &good_script,
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"{}\"\necho '2026.12.06'\n",
            args_file.display()
        ),
    );

    let smoke = ProcessYtDlpSmokeCheck::default();
    let version = smoke
        .verify_executable(&good_script)
        .await
        .expect("smoke check ok");
    assert_eq!(version, "2026.12.06");
    assert_eq!(
        fs::read_to_string(&args_file).expect("smoke args"),
        "--version\n--no-update\n--ignore-config\n"
    );

    // Failing exit code.
    let bad_script = tmp.path().join("bad_yt_dlp");
    write_executable_script(&bad_script, "#!/bin/sh\necho 'broken' >&2\nexit 2\n");
    let err = smoke
        .verify_executable(&bad_script)
        .await
        .expect_err("non-zero smoke check must fail");
    assert!(
        matches!(err, YtDlpUpdateError::SmokeCheckFailed { .. }),
        "got {err:?}"
    );

    // Hanging smoke check times out and reaps.
    let pid_file = tmp.path().join("smoke_pid.txt");
    let hang_script = tmp.path().join("hang_yt_dlp");
    write_executable_script(&hang_script, &hanging_helper_script(&pid_file));
    let handle = tokio::spawn(async move {
        ProcessYtDlpSmokeCheck::new(HANGING_RUN_TIMEOUT)
            .verify_executable(&hang_script)
            .await
    });
    let (child_pid, grandchild_pid) = wait_for_helper_pids(&pid_file).await;
    advance_tokio_clock(HANGING_RUN_TIMEOUT).await;
    let err = tokio::time::timeout(PROCESS_EXIT_LIMIT, handle)
        .await
        .expect("a timed-out smoke check must not wait for its child to finish")
        .expect("join smoke check")
        .expect_err("hanging smoke check must fail");
    assert!(
        matches!(err, YtDlpUpdateError::SmokeCheckFailed { .. }),
        "got {err:?}"
    );
    assert!(
        !process_exists(child_pid),
        "smoke check child pid {child_pid} must be reaped"
    );
    assert_process_exits(grandchild_pid, "smoke check grandchild").await;
}

// ---------------------------------------------------------------------------
// In-process loopback HTTP/1.1 mock server (bound strictly to 127.0.0.1:0)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
}

#[derive(Clone)]
struct MockHttpResponse {
    status: u16,
    reason: &'static str,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    delay: Option<Duration>,
    truncate_after: Option<usize>,
    barrier: Option<(Arc<Notify>, Arc<Notify>)>,
}

impl MockHttpResponse {
    fn ok_json(body: impl Into<Vec<u8>>) -> Self {
        Self {
            status: 200,
            reason: "OK",
            headers: vec![("Content-Type".to_string(), "application/json".to_string())],
            body: body.into(),
            delay: None,
            truncate_after: None,
            barrier: None,
        }
    }

    fn ok_bytes(content_type: &str, body: Vec<u8>) -> Self {
        Self {
            status: 200,
            reason: "OK",
            headers: vec![("Content-Type".to_string(), content_type.to_string())],
            body,
            delay: None,
            truncate_after: None,
            barrier: None,
        }
    }

    fn redirect(location: String) -> Self {
        Self {
            status: 302,
            reason: "Found",
            headers: vec![("Location".to_string(), location)],
            body: Vec::new(),
            delay: None,
            truncate_after: None,
            barrier: None,
        }
    }

    fn error(status: u16, reason: &'static str, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            reason,
            headers: vec![("Content-Type".to_string(), "application/json".to_string())],
            body: body.into(),
            delay: None,
            truncate_after: None,
            barrier: None,
        }
    }

    fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_string(), value.to_string()));
        self
    }

    fn with_delay(mut self, delay: Duration) -> Self {
        self.delay = Some(delay);
        self
    }

    fn with_truncation(mut self, bytes: usize) -> Self {
        self.truncate_after = Some(bytes);
        self
    }

    fn with_barrier(mut self, entered: Arc<Notify>, release: Arc<Notify>) -> Self {
        self.barrier = Some((entered, release));
        self
    }
}

struct LoopbackServerState {
    routes: HashMap<String, MockHttpResponse>,
    requests: Vec<RecordedRequest>,
}

struct LoopbackHttpServer {
    base_url: String,
    state: Arc<Mutex<LoopbackServerState>>,
    shutdown_tx: watch::Sender<bool>,
}

impl LoopbackHttpServer {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback 127.0.0.1:0");
        let addr = listener.local_addr().expect("local addr");
        let base_url = format!("http://{addr}");
        let state = Arc::new(Mutex::new(LoopbackServerState {
            routes: HashMap::new(),
            requests: Vec::new(),
        }));
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let server_state = Arc::clone(&state);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    accept_res = listener.accept() => {
                        let Ok((stream, _)) = accept_res else {
                            break;
                        };
                        let st = Arc::clone(&server_state);
                        tokio::spawn(async move {
                            let _ = handle_connection(stream, st).await;
                        });
                    }
                }
            }
        });

        Self {
            base_url,
            state,
            shutdown_tx,
        }
    }

    fn base_url(&self) -> &str {
        &self.base_url
    }

    fn set_route(&self, path: impl Into<String>, response: MockHttpResponse) {
        let mut guard = self.state.lock().expect("lock routes");
        guard.routes.insert(path.into(), response);
    }

    fn recorded_requests(&self) -> Vec<RecordedRequest> {
        self.state.lock().expect("lock requests").requests.clone()
    }
}

impl Drop for LoopbackHttpServer {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

async fn handle_connection(
    mut stream: TcpStream,
    state: Arc<Mutex<LoopbackServerState>>,
) -> io::Result<()> {
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            return Ok(());
        }
        raw.extend_from_slice(&buf[..n]);
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if raw.len() > 64 * 1024 {
            return Ok(());
        }
    };

    let head = String::from_utf8_lossy(&raw[..header_end]);
    let mut lines = head.lines();
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_string();
    let path = parts.next().unwrap_or("/").to_string();
    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }

    let response = {
        let mut guard = state.lock().expect("lock state");
        guard.requests.push(RecordedRequest {
            method,
            path: path.clone(),
            headers,
        });
        guard.routes.get(&path).cloned().unwrap_or_else(|| {
            MockHttpResponse::error(404, "Not Found", r#"{"message":"not found"}"#)
        })
    };

    if let Some((entered, release)) = &response.barrier {
        entered.notify_one();
        release.notified().await;
    }

    if let Some(delay) = response.delay {
        tokio::time::sleep(delay).await;
    }

    let mut head_out = format!(
        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
        response.status,
        response.reason,
        response.body.len()
    );
    for (k, v) in &response.headers {
        head_out.push_str(&format!("{k}: {v}\r\n"));
    }
    head_out.push_str("\r\n");

    stream.write_all(head_out.as_bytes()).await?;
    if let Some(limit) = response.truncate_after {
        let slice = &response.body[..limit.min(response.body.len())];
        stream.write_all(slice).await?;
    } else {
        stream.write_all(&response.body).await?;
    }
    stream.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn github_release_source_fetches_latest_release_headers_redirects_and_downloads() {
    let server = LoopbackHttpServer::start().await;
    let base = server.base_url().to_string();
    let zip_bytes = b"PK\x03\x04synthetic-zip-payload-bytes".to_vec();
    let sums_body =
        "c3cbf6c48e3bfcee55a645b4d801b3840641ba49e1223afc2c2db42e7d91f58a  yt-dlp_macos.zip\n";

    let release_json = format!(
        r#"{{
  "tag_name": "2026.12.06",
  "name": "yt-dlp 2026.12.06",
  "draft": false,
  "prerelease": false,
  "published_at": "2026-12-06T01:09:05Z",
  "assets": [
    {{
      "name": "{YT_DLP_CHECKSUMS_ASSET_NAME}",
      "content_type": "application/octet-stream",
      "size": {sums_len},
      "digest": "sha256:5c1fd3cea8ab22020eda0e5abc37167c7fe9a9c5c671be4eec066febf72bdb0f",
      "browser_download_url": "{base}/download/2026.12.06/{YT_DLP_CHECKSUMS_ASSET_NAME}"
    }},
    {{
      "name": "{YT_DLP_ZIP_ASSET_NAME}",
      "content_type": "application/zip",
      "size": {zip_len},
      "digest": "sha256:c3cbf6c48e3bfcee55a645b4d801b3840641ba49e1223afc2c2db42e7d91f58a",
      "browser_download_url": "{base}/download/2026.12.06/{YT_DLP_ZIP_ASSET_NAME}"
    }}
  ]
}}"#,
        sums_len = sums_body.len(),
        zip_len = zip_bytes.len(),
    );

    server.set_route(
        "/repos/yt-dlp/yt-dlp/releases/latest",
        MockHttpResponse::ok_json(release_json),
    );
    server.set_route(
        format!("/download/2026.12.06/{YT_DLP_CHECKSUMS_ASSET_NAME}"),
        MockHttpResponse::redirect(format!("{base}/objects/sums")),
    );
    server.set_route(
        "/objects/sums",
        MockHttpResponse::ok_bytes("text/plain", sums_body.as_bytes().to_vec()),
    );
    server.set_route(
        format!("/download/2026.12.06/{YT_DLP_ZIP_ASSET_NAME}"),
        MockHttpResponse::redirect(format!("{base}/objects/zip")),
    );
    server.set_route(
        "/objects/zip",
        MockHttpResponse::ok_bytes("application/zip", zip_bytes.clone()),
    );

    let source = GitHubYtDlpReleaseSource::new(GitHubYtDlpReleaseConfig {
        api_base_url: base.clone(),
        metadata_timeout: Duration::from_secs(5),
        download_timeout: Duration::from_secs(10),
        ..GitHubYtDlpReleaseConfig::default()
    })
    .expect("build github release source");

    let release = source
        .fetch_latest_release()
        .await
        .expect("fetch latest release");
    assert_eq!(release.tag_name, "2026.12.06");
    assert_eq!(
        release.published_at.as_deref(),
        Some("2026-12-06T01:09:05Z")
    );
    let sums_asset = release
        .find_asset(YT_DLP_CHECKSUMS_ASSET_NAME)
        .expect("sums asset");
    let zip_asset = release
        .find_asset(YT_DLP_ZIP_ASSET_NAME)
        .expect("zip asset");

    let downloaded_sums = source
        .download_text(&sums_asset.download_url)
        .await
        .expect("download sums via redirect");
    assert_eq!(downloaded_sums, sums_body);

    let tmp = tempfile::tempdir().expect("tempdir");
    let dest = tmp.path().join("yt-dlp_macos.zip");
    let written = source
        .download_to_file(&zip_asset.download_url, &dest)
        .await
        .expect("download zip via redirect");
    assert_eq!(written, zip_bytes.len() as u64);
    assert_eq!(fs::read(&dest).expect("read downloaded zip"), zip_bytes);

    let reqs = server.recorded_requests();
    let api_req = reqs
        .iter()
        .find(|r| r.path == "/repos/yt-dlp/yt-dlp/releases/latest")
        .expect("recorded API request");
    assert_eq!(api_req.method, "GET");
    assert_eq!(
        api_req.headers.get("accept").map(String::as_str),
        Some("application/vnd.github+json")
    );
    assert_eq!(
        api_req
            .headers
            .get("x-github-api-version")
            .map(String::as_str),
        Some("2022-11-28")
    );
    assert_eq!(
        api_req.headers.get("user-agent").map(String::as_str),
        Some("SoulSync/2.0")
    );
}

#[tokio::test]
async fn github_release_source_maps_rate_limits_http_errors_invalid_json_and_truncated_stream() {
    let server = LoopbackHttpServer::start().await;
    let base = server.base_url().to_string();
    let source = GitHubYtDlpReleaseSource::new(GitHubYtDlpReleaseConfig {
        api_base_url: base.clone(),
        metadata_timeout: Duration::from_secs(5),
        download_timeout: Duration::from_secs(5),
        ..GitHubYtDlpReleaseConfig::default()
    })
    .expect("build client");

    // 403 rate-limited response with X-RateLimit-Remaining: 0 and X-RateLimit-Reset.
    server.set_route(
        "/repos/yt-dlp/yt-dlp/releases/latest",
        MockHttpResponse::error(
            403,
            "Forbidden",
            r#"{"message":"API rate limit exceeded for 127.0.0.1"}"#,
        )
        .with_header("X-RateLimit-Remaining", "0")
        .with_header("X-RateLimit-Reset", "1796630000"),
    );
    let err = source
        .fetch_latest_release()
        .await
        .expect_err("403 rate limit must fail");
    assert!(
        matches!(
            err,
            YtDlpUpdateError::RateLimited {
                reset_epoch_secs: Some(1796630000),
                ..
            }
        ),
        "got {err:?}"
    );

    // 429 rate-limited response.
    server.set_route(
        "/repos/yt-dlp/yt-dlp/releases/latest",
        MockHttpResponse::error(429, "Too Many Requests", r#"{"message":"rate limited"}"#)
            .with_header("X-RateLimit-Reset", "1796631111"),
    );
    let err = source
        .fetch_latest_release()
        .await
        .expect_err("429 must map to RateLimited");
    assert!(
        matches!(
            err,
            YtDlpUpdateError::RateLimited {
                reset_epoch_secs: Some(1796631111),
                ..
            }
        ),
        "got {err:?}"
    );

    // 500 server error.
    server.set_route(
        "/repos/yt-dlp/yt-dlp/releases/latest",
        MockHttpResponse::error(500, "Internal Server Error", r#"{"message":"boom"}"#),
    );
    let err = source
        .fetch_latest_release()
        .await
        .expect_err("500 must map to ReleaseHttp");
    assert!(
        matches!(err, YtDlpUpdateError::ReleaseHttp { status: 500, .. }),
        "got {err:?}"
    );

    // Invalid JSON on 200.
    server.set_route(
        "/repos/yt-dlp/yt-dlp/releases/latest",
        MockHttpResponse::ok_json(b"{bad json".to_vec()),
    );
    let err = source
        .fetch_latest_release()
        .await
        .expect_err("invalid json must fail");
    assert!(
        matches!(err, YtDlpUpdateError::InvalidResponse { .. }),
        "got {err:?}"
    );

    // Timeout on slow server using a dedicated short-timeout client against a 30s stall.
    let timeout_source = GitHubYtDlpReleaseSource::new(GitHubYtDlpReleaseConfig {
        api_base_url: base.clone(),
        metadata_timeout: Duration::from_millis(500),
        download_timeout: Duration::from_secs(5),
        ..GitHubYtDlpReleaseConfig::default()
    })
    .expect("build timeout client");
    server.set_route(
        "/repos/yt-dlp/yt-dlp/releases/latest",
        MockHttpResponse::ok_json(b"{}".to_vec()).with_delay(Duration::from_secs(30)),
    );
    let err = timeout_source
        .fetch_latest_release()
        .await
        .expect_err("slow response must time out");
    assert!(matches!(err, YtDlpUpdateError::Transport(_)), "got {err:?}");

    // Truncated zip download deletes partial file and returns Transport error.
    let big_body = vec![b'X'; 4096];
    server.set_route(
        "/truncated.zip",
        MockHttpResponse::ok_bytes("application/zip", big_body).with_truncation(512),
    );
    let tmp = tempfile::tempdir().expect("tempdir");
    let dest = tmp.path().join("partial.zip");
    let err = source
        .download_to_file(&format!("{base}/truncated.zip"), &dest)
        .await
        .expect_err("truncated stream must fail");
    assert!(matches!(err, YtDlpUpdateError::Transport(_)), "got {err:?}");
    assert!(
        !dest.exists(),
        "partial download file must be removed on stream error"
    );
}

// ---------------------------------------------------------------------------
// Synthetic yt-dlp_macos.zip and test fixture builders
// ---------------------------------------------------------------------------

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn build_synthetic_yt_dlp_zip(version: &str, extra_entries: &[SyntheticZipEntry]) -> Vec<u8> {
    let mut cursor = Cursor::new(Vec::new());
    {
        let mut writer = ZipWriter::new(&mut cursor);

        // Flat root executable matching real yt-dlp_macos.zip layout (mode 0o100755).
        let script = format!(
            r#"#!/bin/sh
if [ "$1" = "--version" ]; then
    echo "{version}"
    exit 0
fi
printf '{{"_type":"playlist","entries":[{{"id":"vid_{ver_id}","title":"Artist - Track {version}"}}]}}\n'
"#,
            ver_id = version.replace('.', "_")
        );
        let exec_opts = SimpleFileOptions::default()
            .compression_method(CompressionMethod::Deflated)
            .unix_permissions(0o100755);
        writer
            .start_file(YT_DLP_EXECUTABLE_NAME, exec_opts)
            .expect("start yt-dlp_macos");
        writer
            .write_all(script.as_bytes())
            .expect("write yt-dlp_macos");

        // _internal/ layout with executable library, data file, and a valid internal symlink.
        let dir_opts = SimpleFileOptions::default().unix_permissions(0o040755);
        writer
            .add_directory("_internal/", dir_opts)
            .expect("add _internal/");
        writer
            .add_directory("_internal/versions/", dir_opts)
            .expect("add _internal/versions/");
        writer
            .add_directory("_internal/versions/3.14/", dir_opts)
            .expect("add _internal/versions/3.14/");

        let lib_opts = SimpleFileOptions::default()
            .compression_method(CompressionMethod::Stored)
            .unix_permissions(0o100755);
        writer
            .start_file("_internal/versions/3.14/Python", lib_opts)
            .expect("start Python");
        writer
            .write_all(b"synthetic-python-lib")
            .expect("write Python");

        let data_opts = SimpleFileOptions::default()
            .compression_method(CompressionMethod::Deflated)
            .unix_permissions(0o100644);
        writer
            .start_file("_internal/version.txt", data_opts)
            .expect("start version.txt");
        writer
            .write_all(version.as_bytes())
            .expect("write version.txt");

        // Valid internal relative symlink: _internal/versions/Current -> 3.14
        let link_opts = SimpleFileOptions::default()
            .compression_method(CompressionMethod::Stored)
            .unix_permissions(0o777);
        writer
            .add_symlink("_internal/versions/Current", "3.14", link_opts)
            .expect("add valid symlink");

        for extra in extra_entries {
            match extra {
                SyntheticZipEntry::File { name, bytes, mode } => {
                    let opts = SimpleFileOptions::default()
                        .compression_method(CompressionMethod::Deflated)
                        .unix_permissions(*mode);
                    writer.start_file(name, opts).expect("start extra file");
                    writer.write_all(bytes).expect("write extra file");
                }
                SyntheticZipEntry::Symlink { name, target } => {
                    let opts = SimpleFileOptions::default()
                        .compression_method(CompressionMethod::Stored)
                        .unix_permissions(0o777);
                    writer
                        .add_symlink(name, target, opts)
                        .expect("add extra symlink");
                }
            }
        }

        writer.finish().expect("finish zip");
    }
    cursor.into_inner()
}

fn build_broken_smoke_zip(version: &str) -> Vec<u8> {
    let mut cursor = Cursor::new(Vec::new());
    {
        let mut writer = ZipWriter::new(&mut cursor);
        let script = format!("#!/bin/sh\necho 'fatal crash in {version}' >&2\nexit 1\n");
        let exec_opts = SimpleFileOptions::default()
            .compression_method(CompressionMethod::Deflated)
            .unix_permissions(0o100755);
        writer
            .start_file(YT_DLP_EXECUTABLE_NAME, exec_opts)
            .expect("start broken yt-dlp_macos");
        writer.write_all(script.as_bytes()).expect("write script");
        writer.finish().expect("finish zip");
    }
    cursor.into_inner()
}

enum SyntheticZipEntry {
    File {
        name: String,
        bytes: Vec<u8>,
        mode: u32,
    },
    Symlink {
        name: String,
        target: String,
    },
}

fn build_sums_for_zip(zip_bytes: &[u8]) -> String {
    let hash = sha256_hex(zip_bytes);
    format!(
        "4cc85940e10e5d7f8705d1461dba87fda6d9f703fc3ea3de978349c4492c1417  yt-dlp_macos\n\
         {hash}  {YT_DLP_ZIP_ASSET_NAME}\n"
    )
}

fn register_fake_release(source: &FakeYtDlpReleaseSource, tag: &str, zip_bytes: Vec<u8>) {
    let sums = build_sums_for_zip(&zip_bytes);
    register_fake_release_with_sums(source, tag, zip_bytes, sums);
}

fn register_fake_release_with_sums(
    source: &FakeYtDlpReleaseSource,
    tag: &str,
    zip_bytes: Vec<u8>,
    sums: String,
) {
    let sums_url = format!("https://fake.invalid/{tag}/{YT_DLP_CHECKSUMS_ASSET_NAME}");
    let zip_url = format!("https://fake.invalid/{tag}/{YT_DLP_ZIP_ASSET_NAME}");
    let release = YtDlpRelease {
        tag_name: tag.to_string(),
        published_at: Some("2026-12-06T01:09:05Z".to_string()),
        assets: vec![
            YtDlpReleaseAsset {
                name: YT_DLP_CHECKSUMS_ASSET_NAME.to_string(),
                download_url: sums_url.clone(),
                size: sums.len() as u64,
                digest: None,
            },
            YtDlpReleaseAsset {
                name: YT_DLP_ZIP_ASSET_NAME.to_string(),
                download_url: zip_url.clone(),
                size: zip_bytes.len() as u64,
                digest: None,
            },
        ],
    };
    source.set_error(None).expect("clear error");
    source.set_text_asset(sums_url, sums).expect("set sums");
    source.set_file_asset(zip_url, zip_bytes).expect("set zip");
    source
        .set_latest_release(Some(release))
        .expect("set release");
}

fn new_test_env(
    data_dir: &Path,
) -> (
    YtDlpPaths,
    Arc<AppDb>,
    EngineSettings,
    Arc<EngineStatusStore>,
) {
    let db = Arc::new(
        AppDb::open_in_memory(&[soulsync_core::core_migrations()]).expect("open in-memory db"),
    );
    let settings = EngineSettings::new(
        SettingsStore::new(Arc::clone(&db)),
        Arc::new(InMemorySecretStore::new()),
    );
    let status_store = Arc::new(EngineStatusStore::new(
        EngineStatus::from_slskd(SlskdHelperState::Stopped),
        Arc::new(IgnoringEngineStatusObserver),
    ));
    let paths = YtDlpPaths::from_data_dir(data_dir);
    (paths, db, settings, status_store)
}

fn ts(rfc3339: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(rfc3339)
        .expect("valid timestamp")
        .with_timezone(&Utc)
}

fn list_dir_names(path: &Path) -> Vec<String> {
    if !path.exists() {
        return Vec::new();
    }
    let mut names: Vec<String> = fs::read_dir(path)
        .expect("read dir")
        .map(|entry| {
            entry
                .expect("dir entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    names
}

// ---------------------------------------------------------------------------
// YtDlpManager tests (FakeYtDlpReleaseSource + FakeYtDlpSmokeCheck & real process/HTTP)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn manager_first_launch_ensure_ready_installs_verifies_activates_and_updates_status() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (paths, _db, settings, status_store) = new_test_env(tmp.path());

    // Pre-populate a sibling error plus YtDlpMissing to prove only YtDlpMissing is cleared.
    status_store
        .set_errors(vec![
            EngineError::DestUnavailable {
                detail: Some("unmounted".to_string()),
            },
            EngineError::YtDlpMissing {
                detail: Some("not installed yet".to_string()),
            },
        ])
        .expect("seed status errors");

    let source = Arc::new(FakeYtDlpReleaseSource::new());
    let zip = build_synthetic_yt_dlp_zip("2026.12.06", &[]);
    register_fake_release(&source, "2026.12.06", zip);

    let smoke = Arc::new(FakeYtDlpSmokeCheck::new());
    let manager = YtDlpManager::with_smoke_check(
        paths.clone(),
        settings,
        Arc::clone(&status_store),
        source.clone(),
        smoke.clone(),
    );

    let before = manager.status().expect("status before install");
    assert!(!before.ready);
    assert_eq!(before.active_version, None);
    assert_eq!(before.previous_version, None);

    let outcome = manager.ensure_ready().await.expect("first-launch install");
    assert_eq!(
        outcome,
        YtDlpInstallOutcome::Installed {
            version: "2026.12.06".to_string()
        }
    );

    // Active symlink must be a relative link (`versions/2026.12.06`), preserving POSIX modes and
    // valid internal symlinks.
    assert_eq!(
        fs::read_link(paths.active_link()).expect("read active symlink"),
        PathBuf::from("versions/2026.12.06")
    );
    let executable_mode = fs::metadata(paths.active_executable())
        .expect("executable meta")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(
        executable_mode & 0o111,
        0o111,
        "yt-dlp_macos must remain executable"
    );
    let data_mode = fs::metadata(paths.active_link().join("_internal/version.txt"))
        .expect("data meta")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(
        data_mode & 0o111,
        0,
        "non-executable data file must stay 0644"
    );
    assert_eq!(
        fs::read_link(paths.active_link().join("_internal/versions/Current"))
            .expect("valid internal symlink"),
        PathBuf::from("3.14")
    );
    assert_eq!(smoke.checked_paths().expect("smoke paths").len(), 1);
    assert!(
        list_dir_names(&paths.tmp_dir()).is_empty(),
        "tmp dir must be clean after install"
    );

    // YtDlpMissing cleared while sibling DestUnavailable stays intact.
    let snapshot = status_store.snapshot().expect("snapshot");
    assert_eq!(
        snapshot.errors(),
        &[EngineError::DestUnavailable {
            detail: Some("unmounted".to_string())
        }]
    );

    // Second ensure_ready() is idempotent and makes zero additional fetches.
    let outcome2 = manager.ensure_ready().await.expect("idempotent ready");
    assert_eq!(
        outcome2,
        YtDlpInstallOutcome::AlreadyReady {
            version: "2026.12.06".to_string()
        }
    );
    assert_eq!(source.fetch_count().expect("fetch count"), 1);

    // Nothing written outside <data_dir>/yt-dlp/.
    assert_eq!(list_dir_names(tmp.path()), vec!["yt-dlp".to_string()]);
}

#[tokio::test]
async fn manager_records_yt_dlp_missing_when_no_version_works() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (paths, _db, settings, status_store) = new_test_env(tmp.path());

    let source = Arc::new(FakeYtDlpReleaseSource::new());
    source
        .set_error(Some(YtDlpUpdateError::Transport(
            "network unreachable".to_string(),
        )))
        .expect("inject transport error");

    let manager = YtDlpManager::with_smoke_check(
        paths.clone(),
        settings,
        Arc::clone(&status_store),
        source.clone(),
        Arc::new(FakeYtDlpSmokeCheck::new()),
    );

    let err = manager
        .ensure_ready()
        .await
        .expect_err("offline first launch must fail");
    assert!(matches!(err, YtDlpUpdateError::Transport(_)), "got {err:?}");

    let snap = status_store.snapshot().expect("snapshot");
    assert!(
        snap.errors()
            .iter()
            .any(|e| matches!(e, EngineError::YtDlpMissing { detail: Some(d) } if d.contains("network unreachable"))),
        "expected YtDlpMissing with detail, got {:?}",
        snap.errors()
    );
    assert!(!manager.status().expect("status").ready);

    // Once network recovers, ensure_ready installs and clears YtDlpMissing.
    register_fake_release(
        &source,
        "2026.12.06",
        build_synthetic_yt_dlp_zip("2026.12.06", &[]),
    );
    manager.ensure_ready().await.expect("recovery install");
    let recovered = status_store.snapshot().expect("snapshot");
    assert!(
        recovered
            .errors()
            .iter()
            .all(|e| !matches!(e, EngineError::YtDlpMissing { .. })),
        "YtDlpMissing must be cleared after recovery: {:?}",
        recovered.errors()
    );
}

#[tokio::test]
async fn manager_rejects_sha256_mismatch_or_missing_entry_deletes_temp_and_preserves_active() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (paths, _db, settings, status_store) = new_test_env(tmp.path());
    let source = Arc::new(FakeYtDlpReleaseSource::new());
    let smoke = Arc::new(FakeYtDlpSmokeCheck::new());
    let manager = YtDlpManager::with_smoke_check(
        paths.clone(),
        settings,
        Arc::clone(&status_store),
        source.clone(),
        smoke.clone(),
    );

    // Case 1: first launch with mismatched SHA-256 -> never activates, tmp deleted, YtDlpMissing set.
    let bad_zip = build_synthetic_yt_dlp_zip("2026.12.06", &[]);
    let wrong_sums = format!("{:064x}  {YT_DLP_ZIP_ASSET_NAME}\n", 0u8);
    register_fake_release_with_sums(&source, "2026.12.06", bad_zip.clone(), wrong_sums.clone());

    let err = manager
        .ensure_ready()
        .await
        .expect_err("hash mismatch must fail");
    assert!(
        matches!(err, YtDlpUpdateError::ChecksumMismatch { .. }),
        "got {err:?}"
    );
    assert!(!paths.active_link().exists());
    assert!(list_dir_names(&paths.tmp_dir()).is_empty());
    assert!(list_dir_names(&paths.versions_dir()).is_empty());
    assert_eq!(
        smoke.checked_paths().expect("smoke paths").len(),
        0,
        "smoke check must not run when SHA-256 fails"
    );

    // Case 2: SHA2-256SUMS contains only a suffix-matching filename (`evil-yt-dlp_macos.zip`),
    // NOT exact `yt-dlp_macos.zip` -> must be rejected as ChecksumMissing.
    let suffix_sums = format!("{}  evil-{YT_DLP_ZIP_ASSET_NAME}\n", sha256_hex(&bad_zip));
    register_fake_release_with_sums(&source, "2026.12.06", bad_zip.clone(), suffix_sums);
    let err = manager
        .ensure_ready()
        .await
        .expect_err("suffix filename must not satisfy exact match");
    assert!(
        matches!(err, YtDlpUpdateError::ChecksumMissing { .. }),
        "got {err:?}"
    );

    // Case 3: install valid v1, then try updating to v2 with wrong SHA-256 -> v1 stays active,
    // tmp is cleaned, YtDlpMissing is NOT set.
    register_fake_release(&source, "2026.12.06", bad_zip);
    manager.ensure_ready().await.expect("install v1");

    let v2_zip = build_synthetic_yt_dlp_zip("2026.12.07", &[]);
    register_fake_release_with_sums(&source, "2026.12.07", v2_zip, wrong_sums);
    let err = manager
        .install_latest()
        .await
        .expect_err("mismatched v2 must fail");
    assert!(matches!(err, YtDlpUpdateError::ChecksumMismatch { .. }));

    let st = manager.status().expect("status");
    assert!(st.ready);
    assert_eq!(st.active_version.as_deref(), Some("2026.12.06"));
    assert!(list_dir_names(&paths.tmp_dir()).is_empty());
    assert_eq!(
        list_dir_names(&paths.versions_dir()),
        vec!["2026.12.06".to_string()]
    );
    assert!(
        status_store.snapshot().expect("snap").errors().is_empty(),
        "working v1 must not trigger YtDlpMissing"
    );
}

#[tokio::test]
async fn manager_rejects_zip_slip_absolute_paths_and_escaping_symlinks() {
    let cases: Vec<(&str, Vec<SyntheticZipEntry>)> = vec![
        (
            "parent_dir_traversal",
            vec![SyntheticZipEntry::File {
                name: "../escaped.txt".to_string(),
                bytes: b"pwned".to_vec(),
                mode: 0o100644,
            }],
        ),
        (
            "nested_parent_traversal",
            vec![SyntheticZipEntry::File {
                name: "_internal/../../escaped.txt".to_string(),
                bytes: b"pwned".to_vec(),
                mode: 0o100644,
            }],
        ),
        (
            "absolute_path",
            vec![SyntheticZipEntry::File {
                name: "/tmp/soulsync-zip-slip-should-not-exist".to_string(),
                bytes: b"pwned".to_vec(),
                mode: 0o100644,
            }],
        ),
        (
            "backslash_traversal",
            vec![SyntheticZipEntry::File {
                name: r"..\escaped.txt".to_string(),
                bytes: b"pwned".to_vec(),
                mode: 0o100644,
            }],
        ),
        (
            "absolute_symlink",
            vec![SyntheticZipEntry::Symlink {
                name: "_internal/escape_abs".to_string(),
                target: "/etc/passwd".to_string(),
            }],
        ),
        (
            "relative_escaping_symlink",
            vec![SyntheticZipEntry::Symlink {
                name: "_internal/escape_rel".to_string(),
                target: "../../outside".to_string(),
            }],
        ),
        (
            "chained_symlink_escape",
            vec![
                SyntheticZipEntry::Symlink {
                    name: "a/b/l1".to_string(),
                    target: "../..".to_string(),
                },
                SyntheticZipEntry::Symlink {
                    name: "a/l2".to_string(),
                    target: "b/l1/..".to_string(),
                },
            ],
        ),
        (
            "file_written_through_symlink_parent",
            vec![
                SyntheticZipEntry::Symlink {
                    name: "dir_link".to_string(),
                    target: "_internal".to_string(),
                },
                SyntheticZipEntry::File {
                    name: "dir_link/sneaky.txt".to_string(),
                    bytes: b"sneaky".to_vec(),
                    mode: 0o100644,
                },
            ],
        ),
    ];

    for (label, extra) in cases {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (paths, _db, settings, status_store) = new_test_env(tmp.path());
        let source = Arc::new(FakeYtDlpReleaseSource::new());
        let smoke = Arc::new(FakeYtDlpSmokeCheck::new());
        let manager = YtDlpManager::with_smoke_check(
            paths.clone(),
            settings,
            status_store,
            source.clone(),
            smoke.clone(),
        );

        let zip = build_synthetic_yt_dlp_zip("2026.12.06", &extra);
        register_fake_release(&source, "2026.12.06", zip);

        let err = manager.ensure_ready().await.unwrap_err();
        assert!(
            matches!(err, YtDlpUpdateError::UnsafeArchiveEntry { .. }),
            "case {label} must return UnsafeArchiveEntry, got {err:?}"
        );
        if label == "absolute_path" {
            assert!(
                matches!(
                    &err,
                    YtDlpUpdateError::UnsafeArchiveEntry { reason, .. }
                        if reason == "entry path is absolute"
                ),
                "absolute_path must be rejected by the path check, got {err:?}"
            );
        }
        assert!(
            !paths.active_link().exists(),
            "case {label}: active link must not be created"
        );
        assert!(
            list_dir_names(&paths.tmp_dir()).is_empty(),
            "case {label}: tmp dir must be cleaned"
        );
        assert!(
            list_dir_names(&paths.versions_dir()).is_empty(),
            "case {label}: versions dir must be empty"
        );
        assert_eq!(
            smoke.checked_paths().expect("smoke paths").len(),
            0,
            "case {label}: smoke check must not run on rejected archive"
        );
        assert_eq!(
            list_dir_names(tmp.path()),
            vec!["yt-dlp".to_string()],
            "case {label}: nothing may escape yt-dlp/"
        );
    }
}

#[tokio::test]
async fn manager_rejects_symlink_target_longer_than_4096_bytes() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (paths, _db, settings, status_store) = new_test_env(tmp.path());
    let source = Arc::new(FakeYtDlpReleaseSource::new());
    let smoke = Arc::new(FakeYtDlpSmokeCheck::new());
    let manager = YtDlpManager::with_smoke_check(
        paths.clone(),
        settings,
        status_store,
        source.clone(),
        smoke.clone(),
    );

    let zip = build_synthetic_yt_dlp_zip(
        "2026.12.06",
        &[SyntheticZipEntry::Symlink {
            name: "_internal/long_target".to_string(),
            target: "a".repeat(4097),
        }],
    );
    register_fake_release(&source, "2026.12.06", zip);

    let err = manager.ensure_ready().await.unwrap_err();
    match err {
        YtDlpUpdateError::UnsafeArchiveEntry { entry, reason } => {
            assert_eq!(entry, "_internal/long_target");
            assert_eq!(reason, "symlink target exceeds maximum length");
        }
        other => panic!("expected UnsafeArchiveEntry, got {other:?}"),
    }
    assert!(!paths.active_link().exists());
    assert!(list_dir_names(&paths.tmp_dir()).is_empty());
    assert!(list_dir_names(&paths.versions_dir()).is_empty());
    assert!(smoke.checked_paths().expect("smoke paths").is_empty());
}

#[tokio::test]
async fn manager_updates_atomically_keeps_previous_prunes_older_and_rolls_back() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (paths, _db, settings, status_store) = new_test_env(tmp.path());
    let source = Arc::new(FakeYtDlpReleaseSource::new());
    let manager = YtDlpManager::new(
        paths.clone(),
        settings,
        Arc::clone(&status_store),
        source.clone(),
    );
    let runner = ProcessYtDlpRunner::new(paths.clone());

    // Rollback before anything is installed must fail with NoPreviousVersion.
    assert_eq!(manager.rollback(), Err(YtDlpUpdateError::NoPreviousVersion));

    // Install v0 (2026.12.01).
    register_fake_release(
        &source,
        "2026.12.01",
        build_synthetic_yt_dlp_zip("2026.12.01", &[]),
    );
    assert_eq!(
        manager.install_latest().await.expect("install v0"),
        YtDlpInstallOutcome::Installed {
            version: "2026.12.01".to_string()
        }
    );
    assert_eq!(manager.rollback(), Err(YtDlpUpdateError::NoPreviousVersion));

    // Update to v1 (2026.12.02) -> active=v1, previous=v0.
    register_fake_release(
        &source,
        "2026.12.02",
        build_synthetic_yt_dlp_zip("2026.12.02", &[]),
    );
    assert_eq!(
        manager.install_latest().await.expect("update to v1"),
        YtDlpInstallOutcome::Updated {
            previous_version: Some("2026.12.01".to_string()),
            new_version: "2026.12.02".to_string(),
        }
    );
    assert_eq!(
        fs::read_link(paths.active_link()).expect("active"),
        PathBuf::from("versions/2026.12.02")
    );
    assert_eq!(
        fs::read_link(paths.previous_link()).expect("previous"),
        PathBuf::from("versions/2026.12.01")
    );
    assert_eq!(
        list_dir_names(&paths.versions_dir()),
        vec!["2026.12.01".to_string(), "2026.12.02".to_string()]
    );

    // Update to v2 (2026.12.03) -> active=v2, previous=v1, v0 pruned!
    register_fake_release(
        &source,
        "2026.12.03",
        build_synthetic_yt_dlp_zip("2026.12.03", &[]),
    );
    assert_eq!(
        manager.install_latest().await.expect("update to v2"),
        YtDlpInstallOutcome::Updated {
            previous_version: Some("2026.12.02".to_string()),
            new_version: "2026.12.03".to_string(),
        }
    );
    assert_eq!(
        list_dir_names(&paths.versions_dir()),
        vec!["2026.12.02".to_string(), "2026.12.03".to_string()]
    );
    let entries_v2 = runner
        .fetch_flat_playlist("https://www.youtube.com/playlist?list=PLv2")
        .await
        .expect("run v2");
    assert_eq!(entries_v2[0].id, "vid_2026_12_03");

    // Explicit rollback switches active atomically back to v1.
    let rolled = manager.rollback().expect("rollback to v1");
    assert!(rolled.ready);
    assert_eq!(rolled.active_version.as_deref(), Some("2026.12.02"));
    assert_eq!(rolled.previous_version, None);
    assert_eq!(
        fs::read_link(paths.active_link()).expect("active after rollback"),
        PathBuf::from("versions/2026.12.02")
    );
    let entries_v1 = runner
        .fetch_flat_playlist("https://www.youtube.com/playlist?list=PLv1")
        .await
        .expect("run v1 after rollback");
    assert_eq!(entries_v1[0].id, "vid_2026_12_02");

    // Second rollback fails with NoPreviousVersion.
    assert_eq!(manager.rollback(), Err(YtDlpUpdateError::NoPreviousVersion));

    // Re-installing v2 (whose folder still existed before cleanup) succeeds cleanly after rollback.
    register_fake_release(
        &source,
        "2026.12.03",
        build_synthetic_yt_dlp_zip("2026.12.03", &[]),
    );
    assert_eq!(
        manager
            .install_latest()
            .await
            .expect("re-install v2 after rollback"),
        YtDlpInstallOutcome::Updated {
            previous_version: Some("2026.12.02".to_string()),
            new_version: "2026.12.03".to_string(),
        }
    );
    assert_eq!(
        manager.status().expect("status").active_version.as_deref(),
        Some("2026.12.03")
    );
}

#[tokio::test]
async fn manager_failed_smoke_check_preserves_previous_version_and_reports_error() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (paths, _db, settings, status_store) = new_test_env(tmp.path());
    let source = Arc::new(FakeYtDlpReleaseSource::new());
    // Uses real ProcessYtDlpSmokeCheck!
    let manager = YtDlpManager::new(
        paths.clone(),
        settings,
        Arc::clone(&status_store),
        source.clone(),
    );
    let runner = ProcessYtDlpRunner::new(paths.clone());

    // Install good v1.
    register_fake_release(
        &source,
        "2026.12.06",
        build_synthetic_yt_dlp_zip("2026.12.06", &[]),
    );
    manager.ensure_ready().await.expect("install good v1");

    // Attempt update to v2 whose executable fails `--version --no-update`.
    register_fake_release(&source, "2026.12.07", build_broken_smoke_zip("2026.12.07"));
    let err = manager
        .install_latest()
        .await
        .expect_err("broken smoke check must fail");
    assert!(
        matches!(err, YtDlpUpdateError::SmokeCheckFailed { .. }),
        "got {err:?}"
    );
    assert!(
        err.to_string().contains("fatal crash in 2026.12.07"),
        "error should report smoke check stderr: {err}"
    );

    // Active version stays v1, v2 was removed, YtDlpMissing is NOT set, runner still works!
    let st = manager.status().expect("status");
    assert!(st.ready);
    assert_eq!(st.active_version.as_deref(), Some("2026.12.06"));
    assert_eq!(
        list_dir_names(&paths.versions_dir()),
        vec!["2026.12.06".to_string()]
    );
    assert!(list_dir_names(&paths.tmp_dir()).is_empty());
    assert!(status_store.snapshot().expect("snap").errors().is_empty());
    let entries = runner
        .fetch_flat_playlist("https://www.youtube.com/playlist?list=PLafterfail")
        .await
        .expect("v1 runner still works");
    assert_eq!(entries[0].id, "vid_2026_12_06");
}

#[tokio::test]
async fn manager_cleans_half_written_version_folders_and_temp_leftovers_on_next_start() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (paths, _db, settings, status_store) = new_test_env(tmp.path());
    let source = Arc::new(FakeYtDlpReleaseSource::new());
    let manager = YtDlpManager::with_smoke_check(
        paths.clone(),
        settings,
        Arc::clone(&status_store),
        source.clone(),
        Arc::new(FakeYtDlpSmokeCheck::new()),
    );

    // Scenario A: crash during first launch left half-written versions/2026.12.06 and tmp files.
    let half_v1 = paths.version_dir("2026.12.06").expect("valid tag");
    fs::create_dir_all(&half_v1).expect("create half v1");
    fs::write(half_v1.join("partial.bin"), b"truncated").expect("write partial");
    fs::create_dir_all(paths.tmp_dir().join("stage-crashed")).expect("create crashed stage");
    fs::write(paths.tmp_dir().join("yt-dlp_macos.crashed.zip.tmp"), b"bad")
        .expect("write partial zip");
    symlink(
        "versions/2026.12.06",
        paths.root_dir().join(".active.tmp.crashed"),
    )
    .expect("create stray temp symlink");

    register_fake_release(
        &source,
        "2026.12.06",
        build_synthetic_yt_dlp_zip("2026.12.06", &[]),
    );
    assert_eq!(
        manager.ensure_ready().await.expect("recover first launch"),
        YtDlpInstallOutcome::Installed {
            version: "2026.12.06".to_string()
        }
    );
    assert!(list_dir_names(&paths.tmp_dir()).is_empty());
    assert!(!paths.root_dir().join(".active.tmp.crashed").exists());
    assert_eq!(
        list_dir_names(&paths.versions_dir()),
        vec!["2026.12.06".to_string()]
    );

    // Scenario B: active v1 is working; a later crashed update left half-written versions/2026.12.99,
    // versions/.staging-orphan, tmp/leftover.zip, and .previous.tmp.crashed.
    let half_v2 = paths.version_dir("2026.12.99").expect("valid tag");
    fs::create_dir_all(&half_v2).expect("create half v2");
    fs::write(half_v2.join("half_file"), b"incomplete").expect("write half_file");
    fs::create_dir_all(paths.versions_dir().join(".staging-orphan")).expect("staging orphan");
    fs::write(paths.tmp_dir().join("leftover.zip"), b"zip").expect("leftover zip");
    symlink(
        "versions/2026.12.06",
        paths.root_dir().join(".previous.tmp.crashed"),
    )
    .expect("stray prev link");

    // Next start calls ensure_ready() -> returns AlreadyReady AND cleans up all crash leftovers!
    assert_eq!(
        manager.ensure_ready().await.expect("next start"),
        YtDlpInstallOutcome::AlreadyReady {
            version: "2026.12.06".to_string()
        }
    );
    assert_eq!(
        list_dir_names(&paths.versions_dir()),
        vec!["2026.12.06".to_string()]
    );
    assert!(list_dir_names(&paths.tmp_dir()).is_empty());
    assert!(!paths.root_dir().join(".previous.tmp.crashed").exists());
    assert!(manager.status().expect("status").ready);
}

#[tokio::test]
async fn manager_weekly_check_respects_7_day_interval_and_failure_never_blocks_working_sync() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (paths, _db, settings, status_store) = new_test_env(tmp.path());
    let source = Arc::new(FakeYtDlpReleaseSource::new());
    let manager = YtDlpManager::new(
        paths.clone(),
        settings.clone(),
        Arc::clone(&status_store),
        source.clone(),
    );
    let runner = ProcessYtDlpRunner::new(paths.clone());

    // Install v1 first.
    register_fake_release(
        &source,
        "2026.12.06",
        build_synthetic_yt_dlp_zip("2026.12.06", &[]),
    );
    manager.ensure_ready().await.expect("install v1");
    assert_eq!(source.fetch_count().expect("count"), 1);

    // First weekly check at t0 (no timestamp recorded yet) -> checks GitHub, sees UpToDate, records t0.
    let t0 = ts("2026-12-07T08:00:00Z");
    assert_eq!(
        manager
            .check_weekly_update(t0)
            .await
            .expect("initial weekly check"),
        YtDlpInstallOutcome::UpToDate {
            version: "2026.12.06".to_string()
        }
    );
    assert_eq!(source.fetch_count().expect("count"), 2);
    assert_eq!(
        settings.yt_dlp_last_checked_at().expect("read ts"),
        Some(t0)
    );

    // 6 days 23 hours 59 minutes later -> skipped without touching release source!
    let t_before_week = t0 + ChronoDuration::days(7) - ChronoDuration::seconds(60);
    assert_eq!(
        manager
            .check_weekly_update(t_before_week)
            .await
            .expect("skip within 7 days"),
        YtDlpInstallOutcome::SkippedInterval {
            version: "2026.12.06".to_string()
        }
    );
    assert_eq!(
        source.fetch_count().expect("count unchanged"),
        2,
        "weekly check must not contact GitHub before 7 days elapse"
    );

    // At exactly 7 days, inject a GitHub rate-limit error -> check returns Err, does NOT set
    // YtDlpMissing, preserves v1, and sync via ProcessYtDlpRunner succeeds immediately!
    let t_week = t0 + ChronoDuration::days(7);
    source
        .set_error(Some(YtDlpUpdateError::RateLimited {
            reset_epoch_secs: Some(1797240000),
            detail: "rate limit exceeded".to_string(),
        }))
        .expect("inject 429");
    let err = manager
        .check_weekly_update(t_week)
        .await
        .expect_err("rate limited check reports error");
    assert!(matches!(err, YtDlpUpdateError::RateLimited { .. }));
    assert_eq!(source.fetch_count().expect("count incremented"), 3);
    assert!(
        status_store.snapshot().expect("snap").errors().is_empty(),
        "failed weekly check with working v1 must NOT set YtDlpMissing"
    );
    let entries = runner
        .fetch_flat_playlist("https://www.youtube.com/playlist?list=PLsync")
        .await
        .expect("sync with working v1 must not be blocked by failed weekly check");
    assert_eq!(entries[0].id, "vid_2026_12_06");

    // Once GitHub recovers with v2, retry succeeds, activates v2, and records t_retry.
    let t_retry = t_week + ChronoDuration::hours(1);
    register_fake_release(
        &source,
        "2026.12.14",
        build_synthetic_yt_dlp_zip("2026.12.14", &[]),
    );
    assert_eq!(
        manager
            .check_weekly_update(t_retry)
            .await
            .expect("weekly update to v2"),
        YtDlpInstallOutcome::Updated {
            previous_version: Some("2026.12.06".to_string()),
            new_version: "2026.12.14".to_string(),
        }
    );
    assert_eq!(
        settings.yt_dlp_last_checked_at().expect("read ts"),
        Some(t_retry)
    );
    let entries_v2 = runner
        .fetch_flat_playlist("https://www.youtube.com/playlist?list=PLsync2")
        .await
        .expect("sync now runs v2");
    assert_eq!(entries_v2[0].id, "vid_2026_12_14");
}

#[tokio::test]
async fn end_to_end_loopback_http_install_and_no_db_lock_held_across_download_or_child_process() {
    let data_tmp = tempfile::tempdir().expect("data tempdir");
    let db_tmp = tempfile::tempdir().expect("db tempdir");
    let db = Arc::new(
        AppDb::open(
            &db_tmp.path().join("library.db"),
            &[soulsync_core::core_migrations()],
        )
        .expect("open file-backed AppDb"),
    );
    let settings = EngineSettings::new(
        SettingsStore::new(Arc::clone(&db)),
        Arc::new(InMemorySecretStore::new()),
    );
    let status_store = Arc::new(EngineStatusStore::new(
        EngineStatus::from_slskd(SlskdHelperState::Stopped),
        Arc::new(IgnoringEngineStatusObserver),
    ));
    let paths = YtDlpPaths::from_data_dir(data_tmp.path());

    let server = LoopbackHttpServer::start().await;
    let base = server.base_url().to_string();

    // Build a zip whose script signals when it starts running and waits on a release file so we
    // can also test zero DB lock held across child process execution.
    let child_started = data_tmp.path().join("yt-dlp/child_started.flag");
    let child_release = data_tmp.path().join("yt-dlp/child_release.flag");
    let zip_bytes = {
        let mut cursor = Cursor::new(Vec::new());
        {
            let mut writer = ZipWriter::new(&mut cursor);
            let script = format!(
                r#"#!/bin/sh
if [ "$1" = "--version" ]; then
    echo "2026.12.06"
    exit 0
fi
echo "started" > "{started}"
i=0
while [ ! -f "{release}" ] && [ "$i" -lt 200 ]; do
    sleep 0.02
    i=$((i + 1))
done
printf '{{"_type":"playlist","entries":[{{"id":"loopback001","title":"Loopback Artist - Track"}}]}}\n'
"#,
                started = child_started.display(),
                release = child_release.display(),
            );
            let opts = SimpleFileOptions::default()
                .compression_method(CompressionMethod::Deflated)
                .unix_permissions(0o100755);
            writer
                .start_file(YT_DLP_EXECUTABLE_NAME, opts)
                .expect("start script");
            writer.write_all(script.as_bytes()).expect("write script");
            writer.finish().expect("finish zip");
        }
        cursor.into_inner()
    };
    let sums = build_sums_for_zip(&zip_bytes);
    let release_json = format!(
        r#"{{
  "tag_name": "2026.12.06",
  "published_at": "2026-12-06T01:09:05Z",
  "assets": [
    {{
      "name": "{YT_DLP_CHECKSUMS_ASSET_NAME}",
      "size": {sums_len},
      "browser_download_url": "{base}/assets/{YT_DLP_CHECKSUMS_ASSET_NAME}"
    }},
    {{
      "name": "{YT_DLP_ZIP_ASSET_NAME}",
      "size": {zip_len},
      "browser_download_url": "{base}/assets/{YT_DLP_ZIP_ASSET_NAME}"
    }}
  ]
}}"#,
        sums_len = sums.len(),
        zip_len = zip_bytes.len(),
    );

    let dl_entered = Arc::new(Notify::new());
    let dl_release = Arc::new(Notify::new());
    server.set_route(
        "/repos/yt-dlp/yt-dlp/releases/latest",
        MockHttpResponse::ok_json(release_json),
    );
    server.set_route(
        format!("/assets/{YT_DLP_CHECKSUMS_ASSET_NAME}"),
        MockHttpResponse::ok_bytes("text/plain", sums.into_bytes()),
    );
    server.set_route(
        format!("/assets/{YT_DLP_ZIP_ASSET_NAME}"),
        MockHttpResponse::ok_bytes("application/zip", zip_bytes)
            .with_barrier(Arc::clone(&dl_entered), Arc::clone(&dl_release)),
    );

    let github_source = Arc::new(
        GitHubYtDlpReleaseSource::new(GitHubYtDlpReleaseConfig {
            api_base_url: base,
            metadata_timeout: Duration::from_secs(5),
            download_timeout: Duration::from_secs(10),
            ..GitHubYtDlpReleaseConfig::default()
        })
        .expect("build github source"),
    );
    let manager = YtDlpManager::new(
        paths.clone(),
        settings,
        Arc::clone(&status_store),
        github_source,
    );

    // 1) Start install and wait until HTTP download is actively in flight.
    let mgr_clone = manager.clone();
    let install_task = tokio::spawn(async move { mgr_clone.ensure_ready().await });
    tokio::time::timeout(Duration::from_secs(5), dl_entered.notified())
        .await
        .expect("download should reach loopback server");

    // While download is paused, prove AppDb writer transaction and reader succeed immediately!
    let store_check = SettingsStore::new(Arc::clone(&db));
    tokio::time::timeout(
        Duration::from_secs(2),
        tokio::task::spawn_blocking(move || {
            let key = SettingKey::ui("probe_download").expect("valid key");
            store_check
                .apply_writes(&[SettingWrite::Set {
                    key: key.clone(),
                    value: "ok".to_string(),
                }])
                .expect("AppDb writer must not be locked during download");
            let val = store_check
                .get_entry(&key)
                .expect("AppDb reader must not be locked during download");
            assert_eq!(val.as_deref(), Some("ok"));
        }),
    )
    .await
    .expect("DB check during download must not stall")
    .expect("DB task");

    dl_release.notify_one();
    let outcome = install_task
        .await
        .expect("join install")
        .expect("install succeeded");
    assert_eq!(
        outcome,
        YtDlpInstallOutcome::Installed {
            version: "2026.12.06".to_string()
        }
    );

    // 2) Start child process via ProcessYtDlpRunner and prove AppDb is unlocked while child runs!
    let runner = ProcessYtDlpRunner::new(paths.clone());
    let runner_task = tokio::spawn(async move {
        runner
            .fetch_flat_playlist("https://www.youtube.com/playlist?list=PLdbcheck")
            .await
    });

    let wait_deadline = Instant::now() + HELPER_START_LIMIT;
    while !child_started.exists() && Instant::now() < wait_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(child_started.exists(), "child process should have started");

    let store_check2 = SettingsStore::new(Arc::clone(&db));
    tokio::time::timeout(
        Duration::from_secs(2),
        tokio::task::spawn_blocking(move || {
            let key = SettingKey::ui("probe_child").expect("valid key");
            store_check2
                .apply_writes(&[SettingWrite::Set {
                    key: key.clone(),
                    value: "ok".to_string(),
                }])
                .expect("AppDb writer must not be locked during child process");
            let val = store_check2
                .get_entry(&key)
                .expect("AppDb reader must not be locked during child process");
            assert_eq!(val.as_deref(), Some("ok"));
        }),
    )
    .await
    .expect("DB check during child process must not stall")
    .expect("DB task 2");

    fs::write(&child_release, b"go").expect("release child");
    let entries = runner_task
        .await
        .expect("join runner")
        .expect("runner succeeded");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].id, "loopback001");

    // Clean up our test flag files inside yt-dlp/ and confirm data_tmp has ONLY yt-dlp/.
    let _ = fs::remove_file(&child_started);
    let _ = fs::remove_file(&child_release);
    assert_eq!(list_dir_names(data_tmp.path()), vec!["yt-dlp".to_string()]);
}

#[tokio::test]
async fn manager_handles_cyclic_symlinks_checksum_format_variants_and_concurrent_ensure_ready() {
    // 1) Cyclic symlinks inside archive must be refused as UnsafeArchiveEntry.
    let tmp = tempfile::tempdir().expect("tempdir");
    let (paths, _db, settings, status_store) = new_test_env(tmp.path());
    let source = Arc::new(FakeYtDlpReleaseSource::new());
    let manager = YtDlpManager::with_smoke_check(
        paths.clone(),
        settings,
        status_store,
        source.clone(),
        Arc::new(FakeYtDlpSmokeCheck::new()),
    );
    let cyclic_zip = build_synthetic_yt_dlp_zip(
        "2026.12.06",
        &[
            SyntheticZipEntry::Symlink {
                name: "_internal/loop_a".to_string(),
                target: "loop_b".to_string(),
            },
            SyntheticZipEntry::Symlink {
                name: "_internal/loop_b".to_string(),
                target: "loop_a".to_string(),
            },
        ],
    );
    register_fake_release(&source, "2026.12.06", cyclic_zip);
    let err = manager
        .ensure_ready()
        .await
        .expect_err("cyclic symlinks must be rejected");
    assert!(
        matches!(err, YtDlpUpdateError::UnsafeArchiveEntry { .. }),
        "got {err:?}"
    );
    assert!(list_dir_names(&paths.tmp_dir()).is_empty());

    // 2) Duplicate conflicting SHA2-256SUMS entries rejected, while uppercase hex + GNU `*` prefix
    //    + CRLF succeeds.
    let good_zip = build_synthetic_yt_dlp_zip("2026.12.06", &[]);
    let digest_upper = sha256_hex(&good_zip).to_ascii_uppercase();
    let conflicting_sums = format!(
        "{digest_upper}  {YT_DLP_ZIP_ASSET_NAME}\n{:064x}  {YT_DLP_ZIP_ASSET_NAME}\n",
        1u8
    );
    register_fake_release_with_sums(&source, "2026.12.06", good_zip.clone(), conflicting_sums);
    let err = manager
        .ensure_ready()
        .await
        .expect_err("conflicting checksum lines must be rejected");
    assert!(
        matches!(err, YtDlpUpdateError::ChecksumMissing { .. }),
        "got {err:?}"
    );

    let gnu_star_marker_crlf_sums = format!("{digest_upper} *{YT_DLP_ZIP_ASSET_NAME}\r\n");
    register_fake_release_with_sums(&source, "2026.12.06", good_zip, gnu_star_marker_crlf_sums);
    let fetches_before = source.fetch_count().expect("count");

    // 3) Concurrent ensure_ready() calls serialize cleanly via update_lock: one installs, one
    //    observes AlreadyReady with only one GitHub fetch.
    let m1 = manager.clone();
    let m2 = manager.clone();
    let (r1, r2) = tokio::join!(m1.ensure_ready(), m2.ensure_ready());
    let outcomes = [r1.expect("first ok"), r2.expect("second ok")];
    assert!(
        outcomes.contains(&YtDlpInstallOutcome::Installed {
            version: "2026.12.06".to_string()
        }) && outcomes.contains(&YtDlpInstallOutcome::AlreadyReady {
            version: "2026.12.06".to_string()
        }),
        "expected one Installed and one AlreadyReady, got {outcomes:?}"
    );
    assert_eq!(source.fetch_count().expect("count") - fetches_before, 1);

    // 4) Unsafe tag_name from release metadata rejected before creating any files.
    let bad_tag_zip = build_synthetic_yt_dlp_zip("2026.12.07", &[]);
    register_fake_release(&source, "../escape", bad_tag_zip);
    let err = manager
        .install_latest()
        .await
        .expect_err("unsafe tag must be rejected");
    assert!(
        matches!(err, YtDlpUpdateError::InvalidVersionTag(_)),
        "got {err:?}"
    );
    assert_eq!(
        manager.status().expect("status").active_version.as_deref(),
        Some("2026.12.06")
    );
}

/// Smoke check that pauses the first install at step 4, after the release is unpacked into
/// `tmp/` and before it moves into `versions/`, until the test lets it continue.
struct PausingSmokeCheck {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl YtDlpSmokeCheck for PausingSmokeCheck {
    fn verify_executable<'a>(&'a self, _executable_path: &'a Path) -> SmokeCheckFuture<'a, String> {
        Box::pin(async move {
            self.entered.notify_one();
            self.release.notified().await;
            Ok("2026.12.06".to_string())
        })
    }
}

#[tokio::test]
async fn manager_weekly_check_waits_for_a_running_install_and_never_prunes_its_files() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (paths, _db, settings, status_store) = new_test_env(tmp.path());
    let source = Arc::new(FakeYtDlpReleaseSource::new());
    register_fake_release(
        &source,
        "2026.12.06",
        build_synthetic_yt_dlp_zip("2026.12.06", &[]),
    );
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let manager = YtDlpManager::with_smoke_check(
        paths.clone(),
        settings,
        status_store,
        source.clone(),
        Arc::new(PausingSmokeCheck {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        }),
    );

    let installing = manager.clone();
    let install = tokio::spawn(async move { installing.ensure_ready().await });
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("the install reaches its smoke check");
    let staged = list_dir_names(&paths.tmp_dir());
    assert!(
        staged.iter().any(|name| name.starts_with("stage-")),
        "the install has unpacked into tmp/: {staged:?}"
    );

    // The 6-hourly upkeep check starts while the install is paused mid-write.
    let checking = manager.clone();
    let check = tokio::spawn(async move { checking.check_weekly_update(Utc::now()).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !check.is_finished(),
        "the weekly check waits for the install"
    );
    assert_eq!(
        list_dir_names(&paths.tmp_dir()),
        staged,
        "the weekly check removes nothing while the install runs"
    );

    release.notify_one();
    let installed = install
        .await
        .expect("join install")
        .expect("install succeeds");
    assert_eq!(
        installed,
        YtDlpInstallOutcome::Installed {
            version: "2026.12.06".to_string()
        }
    );
    let checked = check.await.expect("join check").expect("check succeeds");
    assert_eq!(
        checked,
        YtDlpInstallOutcome::UpToDate {
            version: "2026.12.06".to_string()
        }
    );
    assert!(manager.status().expect("status").ready);
    assert_eq!(list_dir_names(&paths.versions_dir()), vec!["2026.12.06"]);
}
