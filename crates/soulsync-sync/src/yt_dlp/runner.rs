//! Process-backed [`super::YtDlpRunner`] invoking `<data_dir>/yt-dlp/active/yt-dlp_macos`.
//!
//! # Verified CLI and JSON contract
//!
//! - Invokes `<data_dir>/yt-dlp/active/yt-dlp_macos` with:
//!   `--no-update --ignore-config --flat-playlist --dump-single-json --no-warnings --ignore-errors --socket-timeout 30 -- <playlist_url>`.
//! - Always passes `--` before the playlist URL so leading `-` characters are never parsed as flags.
//! - Clears the child environment (`env_clear()`) and sets minimal `PATH=/usr/bin:/bin`,
//!   `LANG=en_US.UTF-8`, and `HOME`/`XDG_CONFIG_HOME`/`XDG_CACHE_HOME`/`TMPDIR` strictly inside
//!   `<data_dir>/yt-dlp/tmp/` so `yt-dlp` never reads user configs or cookies and never writes
//!   outside `<data_dir>/yt-dlp/`.
//! - Spawns each child in its own POSIX process group, enforces a hard timeout, kills the whole
//!   process group on timeout or cancellation, and reaps the child so zero zombies remain.
//! - Under `--ignore-errors -J`, `yt-dlp` may exit `1` on partial errors while still printing a
//!   valid playlist JSON object (possibly containing `null` elements in `entries`), or print
//!   literal `null` / empty stdout when the whole playlist fails. Parse stdout into private typed
//!   wire structs (`CODING_STANDARDS.md` rule 6) and reject `null` or empty stdout as
//!   [`YtDlpError::ProcessFailed`].

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rand::rngs::OsRng;
use rand::RngCore;
use serde::Deserialize;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::{Child, Command};

use super::types::{FlatPlaylistEntry, YtDlpError, YtDlpPaths, DEFAULT_YT_DLP_TIMEOUT};
use super::{YtDlpFuture, YtDlpRunner};

/// Minimal POSIX `PATH` excluding user-installed JavaScript runtimes.
const CHILD_PATH_ENV: &str = "/usr/bin:/bin";
/// Locale matching the verified spike environment.
const CHILD_LANG_ENV: &str = "en_US.UTF-8";
/// Socket timeout argument passed to `yt-dlp` (`automator/youtube.py:41`).
const YT_DLP_SOCKET_TIMEOUT_SECS: &str = "30";
/// Maximum stdout bytes buffered from one flat-playlist invocation (32 MiB).
const MAX_PLAYLIST_STDOUT_BYTES: usize = 32 * 1024 * 1024;
/// Maximum stderr bytes buffered from a helper child process (1 MiB).
const MAX_HELPER_STDERR_BYTES: usize = 1024 * 1024;
/// Maximum diagnostic stderr characters included in error messages.
const MAX_STDERR_SUMMARY_CHARS: usize = 512;

static RUN_DIR_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Private wire struct for `--flat-playlist --dump-single-json` output (`CODING_STANDARDS.md` rule 6).
#[derive(Debug, Deserialize)]
struct WireFlatPlaylist {
    #[serde(default)]
    entries: Option<Vec<Option<WireFlatPlaylistEntry>>>,
}

/// Private wire struct for each non-null entry in `entries[]`.
#[derive(Debug, Deserialize)]
struct WireFlatPlaylistEntry {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    channel: Option<String>,
    #[serde(default)]
    uploader: Option<String>,
    #[serde(default)]
    duration: Option<f64>,
}

/// Output captured from an isolated child process execution.
pub(super) struct IsolatedProcessOutput {
    pub(super) status: ExitStatus,
    pub(super) stdout: Vec<u8>,
    pub(super) stderr: Vec<u8>,
    pub(super) stdout_truncated: bool,
}

/// Failure modes for [`run_isolated_process`].
pub(super) enum IsolatedProcessError {
    ScratchDir { path: PathBuf, detail: String },
    Spawn { path: PathBuf, detail: String },
    TimedOut,
    Io(String),
}

/// Return `true` when `path` resolves (following symlinks) to an existing regular file with at
/// least one executable permission bit on Unix.
pub(super) fn is_executable_file(path: &Path) -> bool {
    let Ok(metadata) = fs::metadata(path) else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        (metadata.permissions().mode() & 0o111) != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

/// Generate a short unique hex token for temporary scratch directories and symlink swaps.
pub(super) fn unique_token() -> String {
    let seq = RUN_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut bytes = [0u8; 8];
    if OsRng.try_fill_bytes(&mut bytes).is_ok() {
        format!("{}-{seq}", hex::encode(bytes))
    } else {
        format!("{}-{seq}", std::process::id())
    }
}

/// Truncate and normalize stderr bytes into a short single-line diagnostic string.
pub(super) fn summarize_stderr(stderr: &[u8]) -> String {
    let text = String::from_utf8_lossy(stderr);
    let collapsed = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" | ");
    if collapsed.chars().count() <= MAX_STDERR_SUMMARY_CHARS {
        collapsed
    } else {
        let prefix: String = collapsed.chars().take(MAX_STDERR_SUMMARY_CHARS).collect();
        format!("{prefix}...")
    }
}

/// Per-invocation scratch directories strictly inside `scratch_parent`, cleaned up on `Drop`.
struct IsolatedRunDir {
    root: PathBuf,
    home: PathBuf,
    config: PathBuf,
    cache: PathBuf,
    tmp: PathBuf,
}

impl IsolatedRunDir {
    fn create(scratch_parent: &Path, prefix: &str) -> Result<Self, IsolatedProcessError> {
        let root = scratch_parent.join(format!("{prefix}-{}", unique_token()));
        let home = root.join("home");
        let config = root.join("config");
        let cache = root.join("cache");
        let tmp = root.join("tmp");
        for dir in [&home, &config, &cache, &tmp] {
            fs::create_dir_all(dir).map_err(|err| IsolatedProcessError::ScratchDir {
                path: dir.clone(),
                detail: err.to_string(),
            })?;
        }
        Ok(Self {
            root,
            home,
            config,
            cache,
            tmp,
        })
    }
}

impl Drop for IsolatedRunDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Guard ensuring a spawned child process and its process group are killed on timeout or future
/// cancellation (drop).
struct ChildProcessGuard {
    child: Option<Child>,
    pid: Option<u32>,
}

impl ChildProcessGuard {
    fn new(child: Child) -> Self {
        let pid = child.id();
        Self {
            child: Some(child),
            pid,
        }
    }

    fn disarm(&mut self) {
        self.child = None;
        self.pid = None;
    }

    async fn kill_and_reap(&mut self) {
        if let Some(pid) = self.pid {
            kill_process_group(pid);
        }
        if let Some(mut child) = self.child.take() {
            let _ = child.start_kill();
            let _ = child.wait().await;
        }
        self.pid = None;
    }
}

impl Drop for ChildProcessGuard {
    fn drop(&mut self) {
        if self.child.is_some() {
            if let Some(pid) = self.pid {
                kill_process_group(pid);
            }
            if let Some(child) = self.child.as_mut() {
                let _ = child.start_kill();
            }
            // `child` was configured with `kill_on_drop(true)`, so dropping it hands the PID
            // to Tokio's orphan reaper as well.
        }
    }
}

#[cfg(unix)]
fn kill_process_group(pid: u32) {
    if pid == 0 || pid == std::process::id() {
        return;
    }
    let Ok(raw_pid) = i32::try_from(pid) else {
        return;
    };
    if raw_pid <= 0 {
        return;
    }
    // SAFETY: `raw_pid > 0` and was spawned with `process_group(0)`, so `-raw_pid` targets only
    // that child's process group (never our own). `ESRCH` is ignored.
    unsafe {
        let _ = libc::kill(-raw_pid, libc::SIGKILL);
        let _ = libc::kill(raw_pid, libc::SIGKILL);
    }
}

#[cfg(not(unix))]
fn kill_process_group(_pid: u32) {}

async fn read_bounded<R: AsyncRead + Unpin>(
    mut reader: Option<R>,
    max_bytes: usize,
) -> io::Result<(Vec<u8>, bool)> {
    let Some(mut pipe) = reader.take() else {
        return Ok((Vec::new(), false));
    };
    let mut collected = Vec::new();
    let mut truncated = false;
    let mut buf = [0u8; 8192];
    loop {
        let n = pipe.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        if collected.len() < max_bytes {
            let take = n.min(max_bytes - collected.len());
            collected.extend_from_slice(&buf[..take]);
            if take < n {
                truncated = true;
            }
        } else {
            truncated = true;
        }
    }
    Ok((collected, truncated))
}

/// Spawn `executable_path` with `args` in an isolated environment and its own POSIX process group,
/// enforcing `timeout`, killing the process group and reaping the child on timeout.
pub(super) async fn run_isolated_process(
    executable_path: &Path,
    args: &[&str],
    scratch_parent: &Path,
    scratch_prefix: &str,
    timeout: Duration,
    max_stdout_bytes: usize,
    max_stderr_bytes: usize,
) -> Result<IsolatedProcessOutput, IsolatedProcessError> {
    let run_dir = IsolatedRunDir::create(scratch_parent, scratch_prefix)?;

    let mut cmd = Command::new(executable_path);
    cmd.args(args)
        .env_clear()
        .env("PATH", CHILD_PATH_ENV)
        .env("HOME", &run_dir.home)
        .env("XDG_CONFIG_HOME", &run_dir.config)
        .env("XDG_CACHE_HOME", &run_dir.cache)
        .env("TMPDIR", &run_dir.tmp)
        .env("LANG", CHILD_LANG_ENV)
        .current_dir(&run_dir.tmp)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    #[cfg(unix)]
    cmd.process_group(0);

    let mut child = cmd.spawn().map_err(|err| IsolatedProcessError::Spawn {
        path: executable_path.to_path_buf(),
        detail: err.to_string(),
    })?;

    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();
    let mut guard = ChildProcessGuard::new(child);

    let outcome = tokio::time::timeout(timeout, async {
        let wait_fut = async {
            match guard.child.as_mut() {
                Some(child_ref) => child_ref.wait().await,
                None => Err(io::Error::other("child handle missing")),
            }
        };
        tokio::join!(
            read_bounded(stdout_pipe, max_stdout_bytes),
            read_bounded(stderr_pipe, max_stderr_bytes),
            wait_fut,
        )
    })
    .await;

    match outcome {
        Ok((stdout_res, stderr_res, status_res)) => {
            guard.disarm();
            let status = status_res.map_err(|err| IsolatedProcessError::Io(err.to_string()))?;
            let (stdout, stdout_truncated) =
                stdout_res.map_err(|err| IsolatedProcessError::Io(err.to_string()))?;
            let (stderr, _) =
                stderr_res.map_err(|err| IsolatedProcessError::Io(err.to_string()))?;
            Ok(IsolatedProcessOutput {
                status,
                stdout,
                stderr,
                stdout_truncated,
            })
        }
        Err(_) => {
            guard.kill_and_reap().await;
            Err(IsolatedProcessError::TimedOut)
        }
    }
}

/// Production [`YtDlpRunner`] executing the managed executable via `tokio::process::Command`.
#[derive(Debug, Clone)]
pub struct ProcessYtDlpRunner {
    paths: YtDlpPaths,
    timeout: Duration,
}

impl ProcessYtDlpRunner {
    /// Construct a runner pointing at `paths.active_executable()` with [`DEFAULT_YT_DLP_TIMEOUT`].
    pub fn new(paths: YtDlpPaths) -> Self {
        Self::with_timeout(paths, DEFAULT_YT_DLP_TIMEOUT)
    }

    /// Construct a runner with an explicit per-invocation timeout.
    pub fn with_timeout(paths: YtDlpPaths, timeout: Duration) -> Self {
        Self { paths, timeout }
    }

    /// Active executable path executed by this runner (`<data_dir>/yt-dlp/active/yt-dlp_macos`).
    pub fn executable_path(&self) -> PathBuf {
        self.paths.active_executable()
    }

    /// Root `yt-dlp` helper folder `<data_dir>/yt-dlp`.
    pub fn root_dir(&self) -> &Path {
        self.paths.root_dir()
    }

    async fn fetch_flat_playlist_impl(
        &self,
        playlist_url: &str,
    ) -> Result<Vec<FlatPlaylistEntry>, YtDlpError> {
        let trimmed_url = playlist_url.trim();
        if trimmed_url.is_empty()
            || trimmed_url.contains('\0')
            || trimmed_url.contains('\r')
            || trimmed_url.contains('\n')
        {
            return Err(YtDlpError::InvalidInput(
                "playlist URL must be non-empty without control characters".to_string(),
            ));
        }

        let executable = self.paths.active_executable();
        if !is_executable_file(&executable) {
            return Err(YtDlpError::Missing { path: executable });
        }

        // `--ignore-config` keeps yt-dlp from reading `/etc/yt-dlp.conf` and `/etc/yt-dlp/config`.
        let args = [
            "--no-update",
            "--ignore-config",
            "--flat-playlist",
            "--dump-single-json",
            "--no-warnings",
            "--ignore-errors",
            "--socket-timeout",
            YT_DLP_SOCKET_TIMEOUT_SECS,
            "--",
            trimmed_url,
        ];

        let output = run_isolated_process(
            &executable,
            &args,
            &self.paths.tmp_dir(),
            "run",
            self.timeout,
            MAX_PLAYLIST_STDOUT_BYTES,
            MAX_HELPER_STDERR_BYTES,
        )
        .await
        .map_err(|err| match err {
            IsolatedProcessError::ScratchDir { path, detail } => {
                YtDlpError::SpawnFailed { path, detail }
            }
            IsolatedProcessError::Spawn { path, detail } => {
                YtDlpError::SpawnFailed { path, detail }
            }
            IsolatedProcessError::TimedOut => YtDlpError::TimedOut {
                timeout_secs: self.timeout.as_secs().max(1),
            },
            IsolatedProcessError::Io(detail) => YtDlpError::ProcessFailed {
                exit_code: None,
                stderr_summary: detail,
            },
        })?;

        parse_flat_playlist_output(&output)
    }
}

fn parse_flat_playlist_output(
    output: &IsolatedProcessOutput,
) -> Result<Vec<FlatPlaylistEntry>, YtDlpError> {
    let stderr_summary = summarize_stderr(&output.stderr);
    let exit_code = output.status.code();
    let is_partial_error_exit = exit_code == Some(1);

    if output.stdout_truncated {
        return Err(YtDlpError::InvalidJson {
            detail: format!("yt-dlp stdout exceeded {MAX_PLAYLIST_STDOUT_BYTES} bytes"),
        });
    }

    if !output.status.success() && !is_partial_error_exit {
        return Err(YtDlpError::ProcessFailed {
            exit_code,
            stderr_summary,
        });
    }

    let stdout_str = match std::str::from_utf8(&output.stdout) {
        Ok(s) => s.trim(),
        Err(err) => {
            if !output.status.success() {
                return Err(YtDlpError::ProcessFailed {
                    exit_code,
                    stderr_summary,
                });
            }
            return Err(YtDlpError::InvalidJson {
                detail: format!("yt-dlp stdout was not valid UTF-8: {err}"),
            });
        }
    };

    if stdout_str.is_empty() || stdout_str == "null" {
        let summary = if stderr_summary.is_empty() {
            "yt-dlp returned empty or null JSON output".to_string()
        } else {
            stderr_summary
        };
        return Err(YtDlpError::ProcessFailed {
            exit_code,
            stderr_summary: summary,
        });
    }

    let wire: WireFlatPlaylist = match serde_json::from_str(stdout_str) {
        Ok(parsed) => parsed,
        Err(err) => {
            if !output.status.success() {
                return Err(YtDlpError::ProcessFailed {
                    exit_code,
                    stderr_summary: if stderr_summary.is_empty() {
                        err.to_string()
                    } else {
                        stderr_summary
                    },
                });
            }
            return Err(YtDlpError::InvalidJson {
                detail: err.to_string(),
            });
        }
    };

    let raw_entries = match wire.entries {
        Some(entries) => entries,
        None => {
            if !output.status.success() {
                return Err(YtDlpError::ProcessFailed {
                    exit_code,
                    stderr_summary,
                });
            }
            return Err(YtDlpError::InvalidJson {
                detail: "yt-dlp flat playlist JSON omitted entries array".to_string(),
            });
        }
    };

    let entries: Vec<FlatPlaylistEntry> = raw_entries
        .into_iter()
        .flatten()
        .filter_map(wire_entry_to_domain)
        .collect();

    if is_partial_error_exit {
        if entries.is_empty() {
            return Err(YtDlpError::ProcessFailed {
                exit_code,
                stderr_summary: if stderr_summary.is_empty() {
                    "yt-dlp exited with code 1 and produced no playlist entries".to_string()
                } else {
                    stderr_summary
                },
            });
        }
        tracing::warn!(
            entry_count = entries.len(),
            stderr = %stderr_summary,
            "yt-dlp exited with code 1 under --ignore-errors; using partial playlist entries"
        );
    }

    Ok(entries)
}

fn wire_entry_to_domain(entry: WireFlatPlaylistEntry) -> Option<FlatPlaylistEntry> {
    let id = entry.id?.trim().to_string();
    if id.is_empty() {
        return None;
    }
    let duration_secs = entry
        .duration
        .filter(|d| d.is_finite() && *d >= 0.0)
        .map(|d| d.round() as u64);
    Some(FlatPlaylistEntry {
        id,
        title: entry.title,
        url: entry.url,
        channel: entry.channel,
        uploader: entry.uploader,
        duration_secs,
    })
}

impl YtDlpRunner for ProcessYtDlpRunner {
    fn fetch_flat_playlist<'a>(
        &'a self,
        playlist_url: &'a str,
    ) -> YtDlpFuture<'a, Vec<FlatPlaylistEntry>> {
        Box::pin(async move { self.fetch_flat_playlist_impl(playlist_url).await })
    }
}
