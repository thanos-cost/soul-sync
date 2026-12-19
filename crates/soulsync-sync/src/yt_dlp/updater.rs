//! Managed `yt-dlp` helper installer, weekly updater, atomic symlink switcher, and rollback.
//!
//! # Filesystem layout and invariants
//!
//! All files stay inside `<data_dir>/yt-dlp/` via [`YtDlpPaths`]:
//! - `<data_dir>/yt-dlp/tmp/` holds temporary downloads and extraction staging folders; leftover
//!   staging entries from a crash or cancellation are cleaned up idempotently on the next run.
//! - `<data_dir>/yt-dlp/versions/<tag>/` holds unpacked releases (`yt-dlp_macos` + `_internal/`).
//! - `<data_dir>/yt-dlp/active` is a relative symlink (`versions/<tag>`) swapped atomically via a
//!   sibling temporary symlink + `rename`.
//! - `<data_dir>/yt-dlp/previous` is a relative symlink to the prior version kept for rollback;
//!   versions older than `active` and `previous` are pruned after a successful update.
//! - `SHA2-256SUMS` verification (`<64 lowercase hex>  yt-dlp_macos.zip`, exact filename match)
//!   runs BEFORE unpacking; any mismatch deletes temp files and leaves `active` untouched.
//! - Extraction enforces zip-slip, absolute-path, and escaping-symlink guards (including chained
//!   symlinks and symlink ancestors) while preserving POSIX mode bits (`unix_mode()`).
//! - Smoke check runs `--version --no-update --ignore-config` with at least [`DEFAULT_SMOKE_CHECK_TIMEOUT`] (60s).
//! - Branch B: zero `deno` download or management code.

use std::collections::{HashSet, VecDeque};
use std::ffi::OsString;
use std::fs::{self, File};
use std::future::Future;
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use sha2::{Digest, Sha256};
use zip::ZipArchive;

use crate::settings::EngineSettings;
use crate::status::EngineStatusStore;

use super::release::YtDlpReleaseSource;
use super::runner::{
    is_executable_file, run_isolated_process, summarize_stderr, unique_token, IsolatedProcessError,
};
use super::types::{
    YtDlpInstallOutcome, YtDlpPaths, YtDlpStatus, YtDlpUpdateError, DEFAULT_SMOKE_CHECK_TIMEOUT,
    WEEKLY_UPDATE_INTERVAL_DAYS, YT_DLP_ACTIVE_LINK_NAME, YT_DLP_CHECKSUMS_ASSET_NAME,
    YT_DLP_EXECUTABLE_NAME, YT_DLP_PREVIOUS_LINK_NAME, YT_DLP_TMP_DIR_NAME,
    YT_DLP_VERSIONS_DIR_NAME, YT_DLP_ZIP_ASSET_NAME,
};

const MAX_SMOKE_STDOUT_BYTES: usize = 64 * 1024;
const MAX_SMOKE_STDERR_BYTES: usize = 256 * 1024;
const MAX_ZIP_ENTRIES: usize = 50_000;
const MAX_EXTRACTED_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_SYMLINK_TARGET_BYTES: usize = 4096;
const MAX_SYMLINK_FOLLOW_DEPTH: usize = 40;

/// Object-safe boxed future returned by [`YtDlpSmokeCheck`] methods.
pub type SmokeCheckFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, YtDlpUpdateError>> + Send + 'a>>;

/// Object-safe port for post-unpack `yt-dlp` verification (`--version --no-update --ignore-config`).
pub trait YtDlpSmokeCheck: Send + Sync {
    /// Execute `executable_path --version --no-update --ignore-config` and return the trimmed reported version.
    fn verify_executable<'a>(&'a self, executable_path: &'a Path) -> SmokeCheckFuture<'a, String>;
}

/// Production [`YtDlpSmokeCheck`] running `tokio::process::Command` with a hard timeout
/// (defaulting to [`DEFAULT_SMOKE_CHECK_TIMEOUT`], 60 seconds).
#[derive(Debug, Clone)]
pub struct ProcessYtDlpSmokeCheck {
    timeout: Duration,
}

impl Default for ProcessYtDlpSmokeCheck {
    fn default() -> Self {
        Self::new(DEFAULT_SMOKE_CHECK_TIMEOUT)
    }
}

impl ProcessYtDlpSmokeCheck {
    /// Build a process smoke checker with an explicit timeout (at least 60s recommended for macOS
    /// cold first-run scanning).
    pub const fn new(timeout: Duration) -> Self {
        Self { timeout }
    }
}

fn smoke_scratch_parent(executable_path: &Path) -> PathBuf {
    if let Some(parent) = executable_path.parent() {
        if let Some(grandparent) = parent.parent() {
            if grandparent.file_name().and_then(|name| name.to_str()) == Some(YT_DLP_TMP_DIR_NAME) {
                return grandparent.to_path_buf();
            }
        }
        return parent.to_path_buf();
    }
    PathBuf::from(".")
}

impl YtDlpSmokeCheck for ProcessYtDlpSmokeCheck {
    fn verify_executable<'a>(&'a self, executable_path: &'a Path) -> SmokeCheckFuture<'a, String> {
        let timeout = self.timeout;
        Box::pin(async move {
            if !is_executable_file(executable_path) {
                return Err(YtDlpUpdateError::SmokeCheckFailed {
                    detail: format!(
                        "yt-dlp helper executable is missing or not executable at {}",
                        executable_path.display()
                    ),
                });
            }

            let scratch_parent = smoke_scratch_parent(executable_path);
            let output = run_isolated_process(
                executable_path,
                &["--version", "--no-update", "--ignore-config"],
                &scratch_parent,
                ".smoke",
                timeout,
                MAX_SMOKE_STDOUT_BYTES,
                MAX_SMOKE_STDERR_BYTES,
            )
            .await
            .map_err(|err| match err {
                IsolatedProcessError::ScratchDir { path, detail } => {
                    YtDlpUpdateError::SmokeCheckFailed {
                        detail: format!(
                            "failed to prepare smoke-check scratch dir at {}: {detail}",
                            path.display()
                        ),
                    }
                }
                IsolatedProcessError::Spawn { path, detail } => {
                    YtDlpUpdateError::SmokeCheckFailed {
                        detail: format!("failed to spawn {}: {detail}", path.display()),
                    }
                }
                IsolatedProcessError::TimedOut => YtDlpUpdateError::SmokeCheckFailed {
                    detail: format!("smoke check timed out after {}s", timeout.as_secs().max(1)),
                },
                IsolatedProcessError::Io(detail) => YtDlpUpdateError::SmokeCheckFailed { detail },
            })?;

            let stderr_summary = summarize_stderr(&output.stderr);
            if !output.status.success() {
                let code_desc = match output.status.code() {
                    Some(code) => format!("exit code {code}"),
                    None => "terminated by signal".to_string(),
                };
                let detail = if stderr_summary.is_empty() {
                    format!("smoke check failed ({code_desc})")
                } else {
                    format!("smoke check failed ({code_desc}): {stderr_summary}")
                };
                return Err(YtDlpUpdateError::SmokeCheckFailed { detail });
            }

            let stdout = String::from_utf8(output.stdout).map_err(|err| {
                YtDlpUpdateError::SmokeCheckFailed {
                    detail: format!("smoke check stdout was not valid UTF-8: {err}"),
                }
            })?;
            let version = stdout
                .lines()
                .map(str::trim)
                .find(|line| !line.is_empty())
                .unwrap_or("");
            if version.is_empty() {
                return Err(YtDlpUpdateError::SmokeCheckFailed {
                    detail: "smoke check produced empty version output".to_string(),
                });
            }

            Ok(version.to_string())
        })
    }
}

#[derive(Debug)]
struct FakeSmokeCheckState {
    result: Result<String, YtDlpUpdateError>,
    checked_paths: Vec<PathBuf>,
}

impl Default for FakeSmokeCheckState {
    fn default() -> Self {
        Self {
            result: Ok("2026.12.06".to_string()),
            checked_paths: Vec::new(),
        }
    }
}

/// In-memory fake [`YtDlpSmokeCheck`] for deterministic updater tests.
#[derive(Debug, Default)]
pub struct FakeYtDlpSmokeCheck {
    state: Mutex<FakeSmokeCheckState>,
}

impl FakeYtDlpSmokeCheck {
    /// Construct a fake smoke check returning `"2026.12.06"`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Program the outcome returned by [`YtDlpSmokeCheck::verify_executable`].
    pub fn set_result(
        &self,
        result: Result<String, YtDlpUpdateError>,
    ) -> Result<(), YtDlpUpdateError> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| YtDlpUpdateError::LockPoisoned)?;
        guard.result = result;
        Ok(())
    }

    /// Return every executable path verified so far.
    pub fn checked_paths(&self) -> Result<Vec<PathBuf>, YtDlpUpdateError> {
        let guard = self
            .state
            .lock()
            .map_err(|_| YtDlpUpdateError::LockPoisoned)?;
        Ok(guard.checked_paths.clone())
    }
}

impl YtDlpSmokeCheck for FakeYtDlpSmokeCheck {
    fn verify_executable<'a>(&'a self, executable_path: &'a Path) -> SmokeCheckFuture<'a, String> {
        let result = (|| {
            let mut guard = self
                .state
                .lock()
                .map_err(|_| YtDlpUpdateError::LockPoisoned)?;
            guard.checked_paths.push(executable_path.to_path_buf());
            guard.result.clone()
        })();
        Box::pin(async move { result })
    }
}

/// Removes staged temp files and folders on early error or future cancellation.
struct StagingGuard {
    files: Vec<PathBuf>,
    dirs: Vec<PathBuf>,
}

impl StagingGuard {
    fn new() -> Self {
        Self {
            files: Vec::new(),
            dirs: Vec::new(),
        }
    }

    fn track_file(&mut self, path: PathBuf) {
        self.files.push(path);
    }

    fn track_dir(&mut self, path: PathBuf) {
        self.dirs.push(path);
    }

    fn untrack_dir(&mut self, path: &Path) {
        self.dirs.retain(|dir| dir != path);
    }
}

impl Drop for StagingGuard {
    fn drop(&mut self) {
        for file in &self.files {
            let _ = fs::remove_file(file);
        }
        for dir in &self.dirs {
            let _ = fs::remove_dir_all(dir);
        }
    }
}

/// Deep module managing the lifecycle of the `yt-dlp` helper under `<data_dir>/yt-dlp/`.
#[derive(Clone)]
pub struct YtDlpManager {
    paths: YtDlpPaths,
    settings: EngineSettings,
    status_store: Arc<EngineStatusStore>,
    release_source: Arc<dyn YtDlpReleaseSource>,
    smoke_check: Arc<dyn YtDlpSmokeCheck>,
    update_lock: Arc<tokio::sync::Mutex<()>>,
}

impl YtDlpManager {
    /// Construct a [`YtDlpManager`] using the default [`ProcessYtDlpSmokeCheck`].
    pub fn new(
        paths: YtDlpPaths,
        settings: EngineSettings,
        status_store: Arc<EngineStatusStore>,
        release_source: Arc<dyn YtDlpReleaseSource>,
    ) -> Self {
        Self::with_smoke_check(
            paths,
            settings,
            status_store,
            release_source,
            Arc::new(ProcessYtDlpSmokeCheck::default()),
        )
    }

    /// Construct a [`YtDlpManager`] with an injectable [`YtDlpSmokeCheck`] (for unit tests).
    pub fn with_smoke_check(
        paths: YtDlpPaths,
        settings: EngineSettings,
        status_store: Arc<EngineStatusStore>,
        release_source: Arc<dyn YtDlpReleaseSource>,
        smoke_check: Arc<dyn YtDlpSmokeCheck>,
    ) -> Self {
        Self {
            paths,
            settings,
            status_store,
            release_source,
            smoke_check,
            update_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    /// Resolved `yt-dlp` data-folder paths owned by this manager.
    pub fn paths(&self) -> &YtDlpPaths {
        &self.paths
    }

    /// Inspect local `active` and `previous` symlinks and executable readiness without network I/O.
    pub fn status(&self) -> Result<YtDlpStatus, YtDlpUpdateError> {
        let active_version = self.read_version_link(&self.paths.active_link())?;
        let active_ready = match active_version.as_deref() {
            Some(tag) => {
                self.is_version_ready(tag)? && is_executable_file(&self.paths.active_executable())
            }
            None => false,
        };

        let raw_previous = self.read_version_link(&self.paths.previous_link())?;
        let previous_version = match raw_previous {
            Some(prev_tag) => {
                let same_as_ready_active =
                    active_ready && active_version.as_deref() == Some(prev_tag.as_str());
                if !same_as_ready_active && self.is_version_ready(&prev_tag)? {
                    Some(prev_tag)
                } else {
                    None
                }
            }
            None => None,
        };

        Ok(YtDlpStatus {
            active_version,
            previous_version,
            active_executable: self.paths.active_executable(),
            ready: active_ready,
        })
    }

    /// Ensure an active `yt-dlp` executable exists on disk, installing the latest release on first
    /// launch when absent, logging `yt-dlp ready`, and updating `EngineError::YtDlpMissing` in
    /// [`EngineStatusStore`].
    pub async fn ensure_ready(&self) -> Result<YtDlpInstallOutcome, YtDlpUpdateError> {
        let _guard = self.update_lock.lock().await;
        self.cleanup_stale_state()?;

        let local = self.status()?;
        if local.ready {
            if let Some(version) = local.active_version {
                self.status_store.set_yt_dlp_missing(None)?;
                tracing::info!(
                    version = %version,
                    path = %self.paths.root_dir().display(),
                    "yt-dlp ready"
                );
                return Ok(YtDlpInstallOutcome::AlreadyReady { version });
            }
        }

        self.install_latest_locked().await
    }

    /// Run the weekly release check when `engine.yt_dlp_last_checked_at` is absent or at least
    /// [`super::WEEKLY_UPDATE_INTERVAL_DAYS`] old, preserving any working `active` version if the
    /// check or download fails.
    pub async fn check_weekly_update(
        &self,
        now: DateTime<Utc>,
    ) -> Result<YtDlpInstallOutcome, YtDlpUpdateError> {
        let _guard = self.update_lock.lock().await;
        self.cleanup_stale_state()?;

        let local = self.status()?;
        if local.ready {
            if let Some(current_version) = local.active_version {
                // Short synchronous DB read before any network I/O (CODING_STANDARDS.md rule 3).
                let last_checked = self.settings.yt_dlp_last_checked_at()?;
                if let Some(previous_check) = last_checked {
                    if now.signed_duration_since(previous_check)
                        < ChronoDuration::days(WEEKLY_UPDATE_INTERVAL_DAYS)
                    {
                        return Ok(YtDlpInstallOutcome::SkippedInterval {
                            version: current_version,
                        });
                    }
                }
            }
        }

        let outcome = self.install_latest_locked().await?;
        // Short synchronous DB write after all network and process I/O completes (rule 3).
        self.settings.set_yt_dlp_last_checked_at(now)?;
        Ok(outcome)
    }

    /// Download, verify (`SHA2-256SUMS`), safely unpack, smoke-check, and atomically activate the
    /// latest `yt-dlp` release, preserving the previous version and pruning older versions.
    pub async fn install_latest(&self) -> Result<YtDlpInstallOutcome, YtDlpUpdateError> {
        let _guard = self.update_lock.lock().await;
        self.cleanup_stale_state()?;
        self.install_latest_locked().await
    }

    /// Atomically switch the `active` symlink back to `previous`, returning
    /// [`YtDlpUpdateError::NoPreviousVersion`] when no previous version exists.
    pub fn rollback(&self) -> Result<YtDlpStatus, YtDlpUpdateError> {
        let current = self.status()?;
        let prev_tag = current
            .previous_version
            .ok_or(YtDlpUpdateError::NoPreviousVersion)?;
        if !self.is_version_ready(&prev_tag)? {
            return Err(YtDlpUpdateError::NoPreviousVersion);
        }

        let target_rel = self.paths.relative_version_target(&prev_tag)?;
        atomic_replace_symlink(self.paths.root_dir(), YT_DLP_ACTIVE_LINK_NAME, &target_rel)?;

        let prev_link = self.paths.previous_link();
        if let Err(err) = fs::remove_file(&prev_link) {
            if err.kind() != io::ErrorKind::NotFound {
                return Err(YtDlpUpdateError::Io {
                    path: Some(prev_link),
                    detail: err.to_string(),
                });
            }
        }

        self.status_store.set_yt_dlp_missing(None)?;
        tracing::warn!(
            active_version = %prev_tag,
            rolled_back_from = ?current.active_version,
            path = %self.paths.root_dir().display(),
            "yt-dlp rolled back to previous version"
        );
        self.status()
    }

    async fn install_latest_locked(&self) -> Result<YtDlpInstallOutcome, YtDlpUpdateError> {
        let before = self.status()?;
        let prior_active = if before.ready {
            before.active_version.clone()
        } else {
            None
        };

        let result = self.perform_install(prior_active.as_deref()).await;
        match result {
            Ok(outcome) => {
                self.status_store.set_yt_dlp_missing(None)?;
                Ok(outcome)
            }
            Err(err) => {
                let after = self.status().ok();
                let still_ready = after.as_ref().is_some_and(|st| st.ready);
                if still_ready {
                    tracing::warn!(
                        active_version = ?prior_active,
                        error = %err,
                        "yt-dlp update failed; keeping existing active version"
                    );
                } else if let Err(status_err) =
                    self.status_store.set_yt_dlp_missing(Some(err.to_string()))
                {
                    tracing::warn!(
                        error = %status_err,
                        "failed to record YtDlpMissing engine status"
                    );
                }
                Err(err)
            }
        }
    }

    async fn perform_install(
        &self,
        prior_active: Option<&str>,
    ) -> Result<YtDlpInstallOutcome, YtDlpUpdateError> {
        let release = self.release_source.fetch_latest_release().await?;
        let target_version_dir = self.paths.version_dir(&release.tag_name)?;
        let target_rel_link = self.paths.relative_version_target(&release.tag_name)?;

        if prior_active == Some(release.tag_name.as_str()) {
            return Ok(YtDlpInstallOutcome::UpToDate {
                version: release.tag_name,
            });
        }

        let sums_asset = release
            .find_asset(YT_DLP_CHECKSUMS_ASSET_NAME)
            .ok_or_else(|| YtDlpUpdateError::MissingAsset {
                asset: YT_DLP_CHECKSUMS_ASSET_NAME,
                tag: release.tag_name.clone(),
            })?;
        let zip_asset = release.find_asset(YT_DLP_ZIP_ASSET_NAME).ok_or_else(|| {
            YtDlpUpdateError::MissingAsset {
                asset: YT_DLP_ZIP_ASSET_NAME,
                tag: release.tag_name.clone(),
            }
        })?;

        let tmp_dir = self.paths.tmp_dir();
        let versions_dir = self.paths.versions_dir();
        fs::create_dir_all(&tmp_dir).map_err(|err| YtDlpUpdateError::Io {
            path: Some(tmp_dir.clone()),
            detail: err.to_string(),
        })?;
        fs::create_dir_all(&versions_dir).map_err(|err| YtDlpUpdateError::Io {
            path: Some(versions_dir.clone()),
            detail: err.to_string(),
        })?;

        let run_id = unique_token();
        let tmp_sums_path = tmp_dir.join(format!("SHA2-256SUMS.{run_id}.tmp"));
        let tmp_zip_path = tmp_dir.join(format!("yt-dlp_macos.{run_id}.zip.tmp"));
        let stage_dir = tmp_dir.join(format!("stage-{}-{run_id}", release.tag_name));

        let mut guard = StagingGuard::new();
        guard.track_file(tmp_sums_path.clone());
        guard.track_file(tmp_zip_path.clone());
        guard.track_dir(stage_dir.clone());

        // 1) Download and parse SHA2-256SUMS into <data_dir>/yt-dlp/tmp/ before downloading zip.
        let sums_text = self
            .release_source
            .download_text(&sums_asset.download_url)
            .await?;
        fs::write(&tmp_sums_path, sums_text.as_bytes()).map_err(|err| YtDlpUpdateError::Io {
            path: Some(tmp_sums_path.clone()),
            detail: err.to_string(),
        })?;
        let expected_sha256 = parse_sha256_sums(&sums_text, YT_DLP_ZIP_ASSET_NAME)?;

        // 2) Stream yt-dlp_macos.zip into <data_dir>/yt-dlp/tmp/ and verify SHA-256 before unpack.
        let _bytes = self
            .release_source
            .download_to_file(&zip_asset.download_url, &tmp_zip_path)
            .await?;

        let zip_for_hash = tmp_zip_path.clone();
        let actual_sha256 = tokio::task::spawn_blocking(move || compute_file_sha256(&zip_for_hash))
            .await
            .map_err(|err| YtDlpUpdateError::Io {
                path: Some(tmp_zip_path.clone()),
                detail: format!("SHA-256 verification task failed: {err}"),
            })??;

        if actual_sha256 != expected_sha256 {
            return Err(YtDlpUpdateError::ChecksumMismatch {
                expected: expected_sha256,
                actual: actual_sha256,
            });
        }

        // 3) Unpack safely into staging folder under <data_dir>/yt-dlp/tmp/.
        let zip_for_extract = tmp_zip_path.clone();
        let stage_for_extract = stage_dir.clone();
        tokio::task::spawn_blocking(move || {
            extract_zip_safely(&zip_for_extract, &stage_for_extract)
        })
        .await
        .map_err(|err| YtDlpUpdateError::ArchiveExtraction {
            detail: format!("archive extraction task failed: {err}"),
        })??;

        let staged_executable = stage_dir.join(YT_DLP_EXECUTABLE_NAME);
        let staged_meta = fs::symlink_metadata(&staged_executable).map_err(|err| {
            YtDlpUpdateError::ArchiveExtraction {
                detail: format!(
                    "archive did not contain expected executable {YT_DLP_EXECUTABLE_NAME}: {err}"
                ),
            }
        })?;
        if staged_meta.file_type().is_symlink() || !is_executable_file(&staged_executable) {
            return Err(YtDlpUpdateError::ArchiveExtraction {
                detail: format!(
                    "unpacked {YT_DLP_EXECUTABLE_NAME} must be an executable regular file"
                ),
            });
        }

        // 4) Run smoke check (`--version --no-update --ignore-config`) BEFORE touching the `active` symlink.
        let reported_version = self
            .smoke_check
            .verify_executable(&staged_executable)
            .await?;

        // 5) Move verified staging dir atomically into `versions/<tag>`.
        if target_version_dir.symlink_metadata().is_ok() {
            let displaced = tmp_dir.join(format!("displaced-{}-{run_id}", release.tag_name));
            guard.track_dir(displaced.clone());
            fs::rename(&target_version_dir, &displaced).map_err(|err| YtDlpUpdateError::Io {
                path: Some(target_version_dir.clone()),
                detail: err.to_string(),
            })?;
        }
        fs::rename(&stage_dir, &target_version_dir).map_err(|err| YtDlpUpdateError::Io {
            path: Some(target_version_dir.clone()),
            detail: err.to_string(),
        })?;
        guard.untrack_dir(&stage_dir);

        // 6) Atomically swap `active` symlink (`versions/<tag>`). If this fails, remove the
        //    unactivated `versions/<tag>` folder so versions/ stays clean.
        if let Err(err) = atomic_replace_symlink(
            self.paths.root_dir(),
            YT_DLP_ACTIVE_LINK_NAME,
            &target_rel_link,
        ) {
            let _ = fs::remove_dir_all(&target_version_dir);
            return Err(err);
        }

        // 7) Record prior working version as `previous` (atomically) for rollback.
        if let Some(prev_tag) = prior_active {
            if prev_tag != release.tag_name {
                let prev_rel = self.paths.relative_version_target(prev_tag)?;
                atomic_replace_symlink(
                    self.paths.root_dir(),
                    YT_DLP_PREVIOUS_LINK_NAME,
                    &prev_rel,
                )?;
            }
        }

        // 8) Prune versions older than `active` and `previous`.
        let mut keep = HashSet::new();
        keep.insert(release.tag_name.clone());
        if let Some(prev_tag) = prior_active {
            keep.insert(prev_tag.to_string());
        }
        self.prune_unreferenced_versions(&keep);

        tracing::info!(
            version = %release.tag_name,
            reported_version = %reported_version,
            path = %self.paths.root_dir().display(),
            "yt-dlp ready"
        );

        if let Some(prev_tag) = prior_active {
            Ok(YtDlpInstallOutcome::Updated {
                previous_version: Some(prev_tag.to_string()),
                new_version: release.tag_name,
            })
        } else {
            Ok(YtDlpInstallOutcome::Installed {
                version: release.tag_name,
            })
        }
    }

    fn read_version_link(&self, link_path: &Path) -> Result<Option<String>, YtDlpUpdateError> {
        let target = match fs::read_link(link_path) {
            Ok(target) => target,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) if err.kind() == io::ErrorKind::InvalidInput => return Ok(None),
            Err(err) => {
                return Err(YtDlpUpdateError::Io {
                    path: Some(link_path.to_path_buf()),
                    detail: err.to_string(),
                });
            }
        };

        let mut comps = target.components();
        let first = comps.next();
        let second = comps.next();
        let third = comps.next();
        let (Some(Component::Normal(dir)), Some(Component::Normal(tag_os)), None) =
            (first, second, third)
        else {
            return Ok(None);
        };
        if dir != YT_DLP_VERSIONS_DIR_NAME {
            return Ok(None);
        }
        let Some(tag) = tag_os.to_str() else {
            return Ok(None);
        };
        if self.paths.version_dir(tag).is_err() {
            return Ok(None);
        }
        Ok(Some(tag.to_string()))
    }

    fn is_version_ready(&self, tag: &str) -> Result<bool, YtDlpUpdateError> {
        let version_dir = self.paths.version_dir(tag)?;
        let executable = self.paths.version_executable(tag)?;
        if !is_executable_file(&executable) {
            return Ok(false);
        }
        let Ok(canon_versions) = fs::canonicalize(self.paths.versions_dir()) else {
            return Ok(false);
        };
        let Ok(canon_version_dir) = fs::canonicalize(&version_dir) else {
            return Ok(false);
        };
        Ok(canon_version_dir.starts_with(&canon_versions) && canon_version_dir != canon_versions)
    }

    fn cleanup_stale_state(&self) -> Result<(), YtDlpUpdateError> {
        let root_dir = self.paths.root_dir();
        if !root_dir.exists() {
            return Ok(());
        }

        // 1) Remove leftover temp symlink swap files in <data_dir>/yt-dlp/.
        if let Ok(entries) = fs::read_dir(root_dir) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                let Some(name_str) = name.to_str() else {
                    continue;
                };
                if name_str.starts_with(".active.tmp.") || name_str.starts_with(".previous.tmp.") {
                    let _ = fs::remove_file(entry.path());
                }
            }
        }

        // 2) Clear leftover downloads and staging directories inside <data_dir>/yt-dlp/tmp/.
        let tmp_dir = self.paths.tmp_dir();
        if tmp_dir.exists() {
            if let Ok(entries) = fs::read_dir(&tmp_dir) {
                for entry in entries.flatten() {
                    remove_path_best_effort(&entry.path());
                }
            }
        }

        // 3) Remove unreferenced or half-written folders inside <data_dir>/yt-dlp/versions/.
        let status = self.status()?;
        let mut keep = HashSet::new();
        if status.ready {
            if let Some(active_tag) = status.active_version {
                keep.insert(active_tag);
            }
        }
        if let Some(prev_tag) = status.previous_version {
            keep.insert(prev_tag);
        } else {
            // If `previous` symlink exists but does not resolve to a usable version, remove it.
            let prev_link = self.paths.previous_link();
            if prev_link.symlink_metadata().is_ok() {
                let _ = fs::remove_file(&prev_link);
            }
        }
        self.prune_unreferenced_versions(&keep);
        Ok(())
    }

    fn prune_unreferenced_versions(&self, keep: &HashSet<String>) {
        let versions_dir = self.paths.versions_dir();
        let Ok(entries) = fs::read_dir(&versions_dir) else {
            return;
        };
        for entry in entries.flatten() {
            let file_name = entry.file_name();
            let keep_entry = file_name.to_str().is_some_and(|name| keep.contains(name));
            if !keep_entry {
                remove_path_best_effort(&entry.path());
            }
        }
    }
}

fn remove_path_best_effort(path: &Path) {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return;
    };
    if meta.is_dir() && !meta.file_type().is_symlink() {
        if let Err(err) = fs::remove_dir_all(path) {
            tracing::warn!(path = %path.display(), error = %err, "failed to prune stale yt-dlp directory");
        }
    } else if let Err(err) = fs::remove_file(path) {
        tracing::warn!(path = %path.display(), error = %err, "failed to prune stale yt-dlp file");
    }
}

fn atomic_replace_symlink(
    root_dir: &Path,
    link_name: &str,
    relative_target: &Path,
) -> Result<(), YtDlpUpdateError> {
    let temp_path = root_dir.join(format!(".{link_name}.tmp.{}", unique_token()));
    let final_path = root_dir.join(link_name);

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(relative_target, &temp_path).map_err(|err| {
            YtDlpUpdateError::Io {
                path: Some(temp_path.clone()),
                detail: err.to_string(),
            }
        })?;
    }
    #[cfg(not(unix))]
    {
        return Err(YtDlpUpdateError::Io {
            path: Some(temp_path),
            detail: "atomic symlink activation is supported on Unix only".to_string(),
        });
    }

    if let Err(err) = fs::rename(&temp_path, &final_path) {
        let _ = fs::remove_file(&temp_path);
        return Err(YtDlpUpdateError::Io {
            path: Some(final_path),
            detail: err.to_string(),
        });
    }
    Ok(())
}

/// Parse GNU-format `SHA2-256SUMS` (`<64 hex>  <filename>`) matching `expected_asset` strictly
/// by exact filename equality.
fn parse_sha256_sums(sums_text: &str, expected_asset: &str) -> Result<String, YtDlpUpdateError> {
    let mut matched: Option<String> = None;

    for raw_line in sums_text.lines() {
        let line = raw_line.trim_end_matches('\r').trim();
        if line.is_empty() {
            continue;
        }
        let mut parts = line.split_ascii_whitespace();
        let (Some(digest), Some(raw_filename), None) = (parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        let filename = raw_filename.strip_prefix('*').unwrap_or(raw_filename);
        if filename != expected_asset {
            continue;
        }
        if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(YtDlpUpdateError::ChecksumMissing {
                asset: expected_asset.to_string(),
            });
        }
        let normalized = digest.to_ascii_lowercase();
        if let Some(prev) = &matched {
            if prev != &normalized {
                return Err(YtDlpUpdateError::ChecksumMissing {
                    asset: expected_asset.to_string(),
                });
            }
        } else {
            matched = Some(normalized);
        }
    }

    matched.ok_or_else(|| YtDlpUpdateError::ChecksumMissing {
        asset: expected_asset.to_string(),
    })
}

fn compute_file_sha256(path: &Path) -> Result<String, YtDlpUpdateError> {
    let mut file = File::open(path).map_err(|err| YtDlpUpdateError::Io {
        path: Some(path.to_path_buf()),
        detail: err.to_string(),
    })?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf).map_err(|err| YtDlpUpdateError::Io {
            path: Some(path.to_path_buf()),
            detail: err.to_string(),
        })?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

fn validate_archive_entry_path(raw_name: &str) -> Result<Vec<OsString>, YtDlpUpdateError> {
    if raw_name.is_empty() {
        return Err(YtDlpUpdateError::UnsafeArchiveEntry {
            entry: raw_name.to_string(),
            reason: "empty entry path".to_string(),
        });
    }
    if raw_name.contains('\0') {
        return Err(YtDlpUpdateError::UnsafeArchiveEntry {
            entry: raw_name.to_string(),
            reason: "entry path contains NUL byte".to_string(),
        });
    }
    if raw_name.contains('\\') {
        return Err(YtDlpUpdateError::UnsafeArchiveEntry {
            entry: raw_name.to_string(),
            reason: "entry path contains backslash".to_string(),
        });
    }
    if raw_name.starts_with('/') {
        return Err(YtDlpUpdateError::UnsafeArchiveEntry {
            entry: raw_name.to_string(),
            reason: "entry path is absolute".to_string(),
        });
    }

    let mut components = Vec::new();
    for comp in Path::new(raw_name).components() {
        match comp {
            Component::Normal(seg) => components.push(seg.to_os_string()),
            Component::CurDir => {}
            Component::ParentDir => {
                return Err(YtDlpUpdateError::UnsafeArchiveEntry {
                    entry: raw_name.to_string(),
                    reason: "entry path contains '..' traversal segment".to_string(),
                });
            }
            Component::RootDir | Component::Prefix(_) => {
                return Err(YtDlpUpdateError::UnsafeArchiveEntry {
                    entry: raw_name.to_string(),
                    reason: "entry path is absolute or prefixed".to_string(),
                });
            }
        }
    }
    Ok(components)
}

fn ensure_no_symlink_ancestors(
    stage_dir: &Path,
    components: &[OsString],
    raw_name: &str,
) -> Result<(), YtDlpUpdateError> {
    let mut current = stage_dir.to_path_buf();
    for seg in components.iter().take(components.len().saturating_sub(1)) {
        current.push(seg);
        match fs::symlink_metadata(&current) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(YtDlpUpdateError::UnsafeArchiveEntry {
                        entry: raw_name.to_string(),
                        reason: "ancestor directory is a symlink".to_string(),
                    });
                }
                if !meta.is_dir() {
                    return Err(YtDlpUpdateError::UnsafeArchiveEntry {
                        entry: raw_name.to_string(),
                        reason: "ancestor path is not a directory".to_string(),
                    });
                }
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => break,
            Err(err) => {
                return Err(YtDlpUpdateError::Io {
                    path: Some(current),
                    detail: err.to_string(),
                });
            }
        }
    }

    let dest = stage_dir.join(path_from_components(components));
    if let Ok(meta) = fs::symlink_metadata(&dest) {
        if meta.file_type().is_symlink() {
            return Err(YtDlpUpdateError::UnsafeArchiveEntry {
                entry: raw_name.to_string(),
                reason: "target path is already a symlink".to_string(),
            });
        }
    }
    Ok(())
}

fn path_from_components(components: &[OsString]) -> PathBuf {
    let mut out = PathBuf::new();
    for seg in components {
        out.push(seg);
    }
    out
}

fn validate_symlink_target_lexical(
    raw_name: &str,
    link_components: &[OsString],
    target: &str,
) -> Result<(), YtDlpUpdateError> {
    if target.is_empty() || target.contains('\0') || target.contains('\\') {
        return Err(YtDlpUpdateError::UnsafeArchiveEntry {
            entry: raw_name.to_string(),
            reason: "symlink target is empty or contains invalid separators".to_string(),
        });
    }
    if target.starts_with('/') || Path::new(target).is_absolute() {
        return Err(YtDlpUpdateError::UnsafeArchiveEntry {
            entry: raw_name.to_string(),
            reason: "symlink target is absolute".to_string(),
        });
    }

    let mut stack: Vec<OsString> =
        link_components[..link_components.len().saturating_sub(1)].to_vec();
    for comp in Path::new(target).components() {
        match comp {
            Component::Normal(seg) => stack.push(seg.to_os_string()),
            Component::CurDir => {}
            Component::ParentDir => {
                if stack.pop().is_none() {
                    return Err(YtDlpUpdateError::UnsafeArchiveEntry {
                        entry: raw_name.to_string(),
                        reason: "symlink target escapes version folder".to_string(),
                    });
                }
            }
            Component::RootDir | Component::Prefix(_) => {
                return Err(YtDlpUpdateError::UnsafeArchiveEntry {
                    entry: raw_name.to_string(),
                    reason: "symlink target is absolute".to_string(),
                });
            }
        }
    }
    Ok(())
}

fn verify_symlink_chain_confined(
    canonical_stage: &Path,
    link_components: &[OsString],
    raw_name: &str,
) -> Result<(), YtDlpUpdateError> {
    let link_path = canonical_stage.join(path_from_components(link_components));
    let initial_target = fs::read_link(&link_path).map_err(|err| YtDlpUpdateError::Io {
        path: Some(link_path.clone()),
        detail: err.to_string(),
    })?;

    let mut current_rel: Vec<OsString> =
        link_components[..link_components.len().saturating_sub(1)].to_vec();
    let mut queue: VecDeque<OsString> = VecDeque::new();
    push_path_components_front(&mut queue, &initial_target, raw_name)?;

    let mut follows = 0usize;
    while let Some(token) = queue.pop_front() {
        if token == "." {
            continue;
        }
        if token == ".." {
            if current_rel.pop().is_none() {
                return Err(YtDlpUpdateError::UnsafeArchiveEntry {
                    entry: raw_name.to_string(),
                    reason: "resolved symlink chain escapes version folder".to_string(),
                });
            }
            continue;
        }

        current_rel.push(token);
        let probe_path = canonical_stage.join(path_from_components(&current_rel));
        match fs::symlink_metadata(&probe_path) {
            Ok(meta) if meta.file_type().is_symlink() => {
                follows += 1;
                if follows > MAX_SYMLINK_FOLLOW_DEPTH {
                    return Err(YtDlpUpdateError::UnsafeArchiveEntry {
                        entry: raw_name.to_string(),
                        reason: "symlink chain loop or excessive depth".to_string(),
                    });
                }
                let next_target =
                    fs::read_link(&probe_path).map_err(|err| YtDlpUpdateError::Io {
                        path: Some(probe_path),
                        detail: err.to_string(),
                    })?;
                current_rel.pop();
                push_path_components_front(&mut queue, &next_target, raw_name)?;
            }
            Ok(_) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err(YtDlpUpdateError::Io {
                    path: Some(probe_path),
                    detail: err.to_string(),
                });
            }
        }
    }
    Ok(())
}

fn push_path_components_front(
    queue: &mut VecDeque<OsString>,
    path: &Path,
    raw_name: &str,
) -> Result<(), YtDlpUpdateError> {
    let mut items = Vec::new();
    for comp in path.components() {
        match comp {
            Component::Normal(seg) => items.push(seg.to_os_string()),
            Component::CurDir => items.push(OsString::from(".")),
            Component::ParentDir => items.push(OsString::from("..")),
            Component::RootDir | Component::Prefix(_) => {
                return Err(YtDlpUpdateError::UnsafeArchiveEntry {
                    entry: raw_name.to_string(),
                    reason: "symlink chain resolves to an absolute path".to_string(),
                });
            }
        }
    }
    for item in items.into_iter().rev() {
        queue.push_front(item);
    }
    Ok(())
}

fn extract_zip_safely(zip_path: &Path, stage_dir: &Path) -> Result<(), YtDlpUpdateError> {
    fs::create_dir_all(stage_dir).map_err(|err| YtDlpUpdateError::Io {
        path: Some(stage_dir.to_path_buf()),
        detail: err.to_string(),
    })?;
    let canonical_stage = fs::canonicalize(stage_dir).map_err(|err| YtDlpUpdateError::Io {
        path: Some(stage_dir.to_path_buf()),
        detail: err.to_string(),
    })?;

    let zip_file = File::open(zip_path).map_err(|err| YtDlpUpdateError::Io {
        path: Some(zip_path.to_path_buf()),
        detail: err.to_string(),
    })?;
    let mut archive =
        ZipArchive::new(zip_file).map_err(|err| YtDlpUpdateError::ArchiveExtraction {
            detail: err.to_string(),
        })?;

    if archive.len() > MAX_ZIP_ENTRIES {
        return Err(YtDlpUpdateError::ArchiveExtraction {
            detail: format!("archive contains more than {MAX_ZIP_ENTRIES} entries"),
        });
    }

    let mut total_extracted: u64 = 0;
    let mut seen_non_dirs: HashSet<PathBuf> = HashSet::new();
    let mut extracted_symlinks: Vec<(Vec<OsString>, String)> = Vec::new();

    for index in 0..archive.len() {
        let mut entry =
            archive
                .by_index(index)
                .map_err(|err| YtDlpUpdateError::ArchiveExtraction {
                    detail: err.to_string(),
                })?;
        let raw_name = entry
            .name()
            .map_err(|err| YtDlpUpdateError::ArchiveExtraction {
                detail: err.to_string(),
            })?
            .into_owned();
        let components = validate_archive_entry_path(&raw_name)?;
        if entry.enclosed_name().is_none() {
            return Err(YtDlpUpdateError::UnsafeArchiveEntry {
                entry: raw_name,
                reason: "entry failed zip enclosed_name check".to_string(),
            });
        }
        if components.is_empty() {
            if entry.is_dir() {
                continue;
            }
            return Err(YtDlpUpdateError::UnsafeArchiveEntry {
                entry: raw_name,
                reason: "entry resolves to extraction root".to_string(),
            });
        }

        let unix_mode = entry.unix_mode();
        let file_type = unix_mode.map(|m| m & 0o170000).unwrap_or(0);
        let is_symlink = entry.is_symlink() || file_type == 0o120000;
        let is_dir = !is_symlink && (entry.is_dir() || file_type == 0o040000);
        if !is_symlink && !is_dir && file_type != 0 && file_type != 0o100000 {
            return Err(YtDlpUpdateError::UnsafeArchiveEntry {
                entry: raw_name,
                reason: format!("unsupported Unix file type 0o{file_type:o}"),
            });
        }

        ensure_no_symlink_ancestors(&canonical_stage, &components, &raw_name)?;
        let rel_path = path_from_components(&components);
        let dest_path = canonical_stage.join(&rel_path);

        if is_symlink {
            if !seen_non_dirs.insert(rel_path) {
                return Err(YtDlpUpdateError::UnsafeArchiveEntry {
                    entry: raw_name,
                    reason: "duplicate archive entry for symlink".to_string(),
                });
            }
            let mut target_bytes = Vec::new();
            let mut limited = (&mut entry).take((MAX_SYMLINK_TARGET_BYTES + 1) as u64);
            limited.read_to_end(&mut target_bytes).map_err(|err| {
                YtDlpUpdateError::ArchiveExtraction {
                    detail: err.to_string(),
                }
            })?;
            if target_bytes.len() > MAX_SYMLINK_TARGET_BYTES {
                return Err(YtDlpUpdateError::UnsafeArchiveEntry {
                    entry: raw_name,
                    reason: "symlink target exceeds maximum length".to_string(),
                });
            }
            let target_str = String::from_utf8(target_bytes).map_err(|_| {
                YtDlpUpdateError::UnsafeArchiveEntry {
                    entry: raw_name.clone(),
                    reason: "symlink target is not valid UTF-8".to_string(),
                }
            })?;
            validate_symlink_target_lexical(&raw_name, &components, &target_str)?;
            if let Some(parent) = dest_path.parent() {
                fs::create_dir_all(parent).map_err(|err| YtDlpUpdateError::Io {
                    path: Some(parent.to_path_buf()),
                    detail: err.to_string(),
                })?;
            }
            #[cfg(unix)]
            {
                std::os::unix::fs::symlink(&target_str, &dest_path).map_err(|err| {
                    YtDlpUpdateError::Io {
                        path: Some(dest_path.clone()),
                        detail: err.to_string(),
                    }
                })?;
            }
            extracted_symlinks.push((components, raw_name));
            continue;
        }

        if is_dir {
            fs::create_dir_all(&dest_path).map_err(|err| YtDlpUpdateError::Io {
                path: Some(dest_path.clone()),
                detail: err.to_string(),
            })?;
            #[cfg(unix)]
            if let Some(mode) = unix_mode {
                use std::os::unix::fs::PermissionsExt;
                let perms = fs::Permissions::from_mode((mode & 0o777) | 0o700);
                fs::set_permissions(&dest_path, perms).map_err(|err| YtDlpUpdateError::Io {
                    path: Some(dest_path),
                    detail: err.to_string(),
                })?;
            }
            continue;
        }

        if !seen_non_dirs.insert(rel_path) {
            return Err(YtDlpUpdateError::ArchiveExtraction {
                detail: format!("duplicate archive entry {raw_name:?}"),
            });
        }
        if let Some(parent) = dest_path.parent() {
            fs::create_dir_all(parent).map_err(|err| YtDlpUpdateError::Io {
                path: Some(parent.to_path_buf()),
                detail: err.to_string(),
            })?;
        }
        let mut out_file = File::create(&dest_path).map_err(|err| YtDlpUpdateError::Io {
            path: Some(dest_path.clone()),
            detail: err.to_string(),
        })?;
        let remaining = MAX_EXTRACTED_BYTES.saturating_sub(total_extracted);
        let mut limited = (&mut entry).take(remaining.saturating_add(1));
        let copied = io::copy(&mut limited, &mut out_file).map_err(|err| {
            YtDlpUpdateError::ArchiveExtraction {
                detail: err.to_string(),
            }
        })?;
        if copied > remaining {
            return Err(YtDlpUpdateError::ArchiveExtraction {
                detail: format!(
                    "archive exceeded maximum unpacked size of {MAX_EXTRACTED_BYTES} bytes"
                ),
            });
        }
        total_extracted = total_extracted.saturating_add(copied);

        #[cfg(unix)]
        if let Some(mode) = unix_mode {
            use std::os::unix::fs::PermissionsExt;
            let perms = fs::Permissions::from_mode((mode & 0o777) | 0o600);
            fs::set_permissions(&dest_path, perms).map_err(|err| YtDlpUpdateError::Io {
                path: Some(dest_path),
                detail: err.to_string(),
            })?;
        }
    }

    // Second pass: verify every extracted symlink chain stays strictly inside `canonical_stage`.
    for (link_components, raw_name) in &extracted_symlinks {
        verify_symlink_chain_confined(&canonical_stage, link_components, raw_name)?;
    }

    Ok(())
}
