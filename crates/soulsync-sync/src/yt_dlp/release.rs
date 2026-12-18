//! GitHub Releases port and adapters for [`super::YtDlpManager`].
//!
//! # Verified GitHub Releases contract
//!
//! - Endpoint: `GET {api_base_url}/repos/{repo}/releases/latest` (unauthenticated).
//! - Required headers: `Accept: application/vnd.github+json`, `X-GitHub-Api-Version: 2022-11-28`,
//!   and `User-Agent: SoulSync/2.0`.
//! - Rate limit: 60 requests/hour unauthenticated; HTTP `403` (with `X-RateLimit-Remaining: 0`
//!   or rate-limit message) and `429` map to [`YtDlpUpdateError::RateLimited`].
//! - All JSON decoding happens into private wire structs inside this module (`CODING_STANDARDS.md`
//!   rule 6).

use std::collections::HashMap;
use std::fs::{self, File};
use std::future::Future;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Mutex;
use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderValue, ACCEPT};
use reqwest::{Response, StatusCode, Url};
use serde::Deserialize;
use tokio::sync::mpsc;

use super::types::{
    YtDlpRelease, YtDlpReleaseAsset, YtDlpUpdateError, DEFAULT_GITHUB_API_BASE_URL,
    YT_DLP_GITHUB_REPO, YT_DLP_USER_AGENT,
};

const GITHUB_ACCEPT_HEADER: &str = "application/vnd.github+json";
const GITHUB_API_VERSION_HEADER: &str = "X-GitHub-Api-Version";
const GITHUB_API_VERSION_VALUE: &str = "2022-11-28";
const MAX_METADATA_BYTES: usize = 4 * 1024 * 1024;
const MAX_TEXT_ASSET_BYTES: usize = 4 * 1024 * 1024;
const MAX_FILE_ASSET_BYTES: u64 = 512 * 1024 * 1024;
const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;
const MAX_ERROR_DETAIL_CHARS: usize = 512;
const DOWNLOAD_CHANNEL_CAPACITY: usize = 8;

/// Object-safe boxed future returned by [`YtDlpReleaseSource`] methods.
pub type YtDlpReleaseFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, YtDlpUpdateError>> + Send + 'a>>;

/// Object-safe port for discovering and downloading `yt-dlp` release artifacts.
pub trait YtDlpReleaseSource: Send + Sync {
    /// Fetch metadata for the latest `yt-dlp` release.
    fn fetch_latest_release(&self) -> YtDlpReleaseFuture<'_, YtDlpRelease>;

    /// Download a UTF-8 text asset (such as `SHA2-256SUMS`) from `url`.
    fn download_text<'a>(&'a self, url: &'a str) -> YtDlpReleaseFuture<'a, String>;

    /// Stream a file asset (such as `yt-dlp_macos.zip`) from `url` directly into `dest_path`,
    /// returning the number of bytes written.
    fn download_to_file<'a>(
        &'a self,
        url: &'a str,
        dest_path: &'a Path,
    ) -> YtDlpReleaseFuture<'a, u64>;
}

/// Configuration for [`GitHubYtDlpReleaseSource`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitHubYtDlpReleaseConfig {
    /// Base URL for GitHub's REST API (injectable for loopback HTTP tests).
    pub api_base_url: String,
    /// Repository slug (`"yt-dlp/yt-dlp"`).
    pub repo: String,
    /// Non-generic `User-Agent` header required by GitHub.
    pub user_agent: String,
    /// Timeout for release metadata and checksum requests.
    pub metadata_timeout: Duration,
    /// Timeout for streaming the release zip archive.
    pub download_timeout: Duration,
}

impl Default for GitHubYtDlpReleaseConfig {
    fn default() -> Self {
        Self {
            api_base_url: DEFAULT_GITHUB_API_BASE_URL.to_string(),
            repo: YT_DLP_GITHUB_REPO.to_string(),
            user_agent: YT_DLP_USER_AGENT.to_string(),
            metadata_timeout: Duration::from_secs(30),
            download_timeout: Duration::from_secs(300),
        }
    }
}

/// Private wire struct for `GET /repos/yt-dlp/yt-dlp/releases/latest` (`CODING_STANDARDS.md` rule 6).
#[derive(Debug, Deserialize)]
struct WireGithubRelease {
    tag_name: String,
    #[serde(default)]
    published_at: Option<String>,
    #[serde(default)]
    assets: Vec<WireGithubAsset>,
}

/// Private wire struct for each entry of `assets[]`.
#[derive(Debug, Deserialize)]
struct WireGithubAsset {
    name: String,
    browser_download_url: String,
    #[serde(default)]
    size: u64,
    #[serde(default)]
    digest: Option<String>,
}

/// Private wire struct for GitHub REST API error payloads.
#[derive(Debug, Deserialize)]
struct WireGithubError {
    #[serde(default)]
    message: Option<String>,
}

/// Production [`YtDlpReleaseSource`] over `reqwest::Client` (`rustls`, zero OpenSSL).
#[derive(Debug, Clone)]
pub struct GitHubYtDlpReleaseSource {
    config: GitHubYtDlpReleaseConfig,
    client: reqwest::Client,
}

impl GitHubYtDlpReleaseSource {
    /// Construct a GitHub release source from `config`.
    pub fn new(config: GitHubYtDlpReleaseConfig) -> Result<Self, YtDlpUpdateError> {
        let user_agent = config.user_agent.trim();
        if user_agent.is_empty() {
            return Err(YtDlpUpdateError::HttpClientBuild(
                "user_agent must not be blank".to_string(),
            ));
        }
        let client = reqwest::Client::builder()
            .user_agent(user_agent)
            .redirect(reqwest::redirect::Policy::limited(10))
            .build()
            .map_err(|err| YtDlpUpdateError::HttpClientBuild(err.to_string()))?;
        Ok(Self { config, client })
    }

    /// Construct a GitHub release source with default production settings.
    pub fn default_client() -> Result<Self, YtDlpUpdateError> {
        Self::new(GitHubYtDlpReleaseConfig::default())
    }

    /// Configured GitHub API base URL.
    pub fn api_base_url(&self) -> &str {
        &self.config.api_base_url
    }

    fn latest_release_url(&self) -> Result<Url, YtDlpUpdateError> {
        let base = self.config.api_base_url.trim().trim_end_matches('/');
        let repo = self.config.repo.trim().trim_matches('/');
        if base.is_empty() || repo.is_empty() {
            return Err(YtDlpUpdateError::InvalidResponse {
                detail: "GitHub API base URL and repo must not be blank".to_string(),
            });
        }
        let raw = format!("{base}/repos/{repo}/releases/latest");
        validate_http_url(&raw)
    }

    async fn fetch_latest_release_impl(&self) -> Result<YtDlpRelease, YtDlpUpdateError> {
        let url = self.latest_release_url()?;
        let response = self
            .client
            .get(url)
            .header(ACCEPT, HeaderValue::from_static(GITHUB_ACCEPT_HEADER))
            .header(
                GITHUB_API_VERSION_HEADER,
                HeaderValue::from_static(GITHUB_API_VERSION_VALUE),
            )
            .timeout(self.config.metadata_timeout)
            .send()
            .await
            .map_err(|err| YtDlpUpdateError::Transport(err.to_string()))?;

        let mut response = check_response_status(response).await?;
        let body = read_bounded_response(&mut response, MAX_METADATA_BYTES).await?;
        let wire: WireGithubRelease =
            serde_json::from_slice(&body).map_err(|err| YtDlpUpdateError::InvalidResponse {
                detail: err.to_string(),
            })?;

        if wire.tag_name.trim().is_empty() {
            return Err(YtDlpUpdateError::InvalidResponse {
                detail: "GitHub release JSON had an empty tag_name".to_string(),
            });
        }

        let assets = wire
            .assets
            .into_iter()
            .map(|asset| YtDlpReleaseAsset {
                name: asset.name,
                download_url: asset.browser_download_url,
                size: asset.size,
                digest: asset.digest,
            })
            .collect();

        Ok(YtDlpRelease {
            tag_name: wire.tag_name,
            published_at: wire.published_at,
            assets,
        })
    }

    async fn download_text_impl(&self, url: &str) -> Result<String, YtDlpUpdateError> {
        let parsed = validate_http_url(url)?;
        let response = self
            .client
            .get(parsed)
            .timeout(self.config.metadata_timeout)
            .send()
            .await
            .map_err(|err| YtDlpUpdateError::Transport(err.to_string()))?;

        let mut response = check_response_status(response).await?;
        let bytes = read_bounded_response(&mut response, MAX_TEXT_ASSET_BYTES).await?;
        String::from_utf8(bytes).map_err(|err| YtDlpUpdateError::InvalidResponse {
            detail: format!("downloaded text asset was not valid UTF-8: {err}"),
        })
    }

    async fn download_to_file_impl(
        &self,
        url: &str,
        dest_path: &Path,
    ) -> Result<u64, YtDlpUpdateError> {
        let parsed = validate_http_url(url)?;
        let response = self
            .client
            .get(parsed)
            .timeout(self.config.download_timeout)
            .send()
            .await
            .map_err(|err| YtDlpUpdateError::Transport(err.to_string()))?;

        let mut response = check_response_status(response).await?;
        stream_response_to_file(&mut response, dest_path).await
    }
}

fn validate_http_url(raw: &str) -> Result<Url, YtDlpUpdateError> {
    let parsed = Url::parse(raw.trim()).map_err(|err| YtDlpUpdateError::InvalidResponse {
        detail: format!("invalid download URL: {err}"),
    })?;
    match parsed.scheme() {
        "http" | "https" => Ok(parsed),
        scheme => Err(YtDlpUpdateError::InvalidResponse {
            detail: format!("unsupported URL scheme {scheme:?}"),
        }),
    }
}

fn parse_u64_header(headers: &HeaderMap, name: &str) -> Option<u64> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .and_then(|text| text.trim().parse::<u64>().ok())
}

fn truncate_detail(text: &str) -> String {
    let trimmed = text.trim();
    if trimmed.chars().count() <= MAX_ERROR_DETAIL_CHARS {
        trimmed.to_string()
    } else {
        let prefix: String = trimmed.chars().take(MAX_ERROR_DETAIL_CHARS).collect();
        format!("{prefix}...")
    }
}

fn extract_error_detail(status: StatusCode, body: &[u8]) -> String {
    if let Ok(wire) = serde_json::from_slice::<WireGithubError>(body) {
        if let Some(message) = wire.message {
            let cleaned = truncate_detail(&message);
            if !cleaned.is_empty() {
                return cleaned;
            }
        }
    }
    let fallback = truncate_detail(&String::from_utf8_lossy(body));
    if fallback.is_empty() {
        status
            .canonical_reason()
            .unwrap_or("unexpected HTTP status")
            .to_string()
    } else {
        fallback
    }
}

async fn check_response_status(mut response: Response) -> Result<Response, YtDlpUpdateError> {
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }

    let headers = response.headers().clone();
    let body = read_bounded_response_lossy(&mut response, MAX_ERROR_BODY_BYTES).await;
    let detail = extract_error_detail(status, &body);

    let remaining_zero = parse_u64_header(&headers, "x-ratelimit-remaining") == Some(0);
    let reset_epoch_secs = parse_u64_header(&headers, "x-ratelimit-reset");
    let mentions_rate_limit = detail.to_ascii_lowercase().contains("rate limit");

    if status == StatusCode::TOO_MANY_REQUESTS
        || (status == StatusCode::FORBIDDEN && (remaining_zero || mentions_rate_limit))
    {
        return Err(YtDlpUpdateError::RateLimited {
            reset_epoch_secs,
            detail,
        });
    }

    Err(YtDlpUpdateError::ReleaseHttp {
        status: status.as_u16(),
        detail,
    })
}

async fn read_bounded_response(
    response: &mut Response,
    max_bytes: usize,
) -> Result<Vec<u8>, YtDlpUpdateError> {
    let mut out = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|err| YtDlpUpdateError::Transport(err.to_string()))?
    {
        if out.len().saturating_add(chunk.len()) > max_bytes {
            return Err(YtDlpUpdateError::InvalidResponse {
                detail: format!("response exceeded maximum allowed size of {max_bytes} bytes"),
            });
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

async fn read_bounded_response_lossy(response: &mut Response, max_bytes: usize) -> Vec<u8> {
    let mut out = Vec::new();
    while let Ok(Some(chunk)) = response.chunk().await {
        if out.len() >= max_bytes {
            break;
        }
        let take = chunk.len().min(max_bytes - out.len());
        out.extend_from_slice(&chunk[..take]);
    }
    out
}

enum DownloadChunk {
    Data(Vec<u8>),
    Complete,
}

/// Removes a partial destination file if dropped before the download completes cleanly.
struct PartialFileGuard {
    path: PathBuf,
    armed: bool,
}

impl PartialFileGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PartialFileGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

async fn stream_response_to_file(
    response: &mut Response,
    dest_path: &Path,
) -> Result<u64, YtDlpUpdateError> {
    let dest = dest_path.to_path_buf();
    let (tx, mut rx) = mpsc::channel::<DownloadChunk>(DOWNLOAD_CHANNEL_CAPACITY);

    let writer_dest = dest.clone();
    let writer_handle = tokio::task::spawn_blocking(move || {
        let mut guard = PartialFileGuard::new(writer_dest.clone());
        if let Some(parent) = writer_dest.parent() {
            fs::create_dir_all(parent).map_err(|err| YtDlpUpdateError::Io {
                path: Some(parent.to_path_buf()),
                detail: err.to_string(),
            })?;
        }
        let file = File::create(&writer_dest).map_err(|err| YtDlpUpdateError::Io {
            path: Some(writer_dest.clone()),
            detail: err.to_string(),
        })?;
        let mut writer = BufWriter::new(file);
        let mut total_written: u64 = 0;
        let mut saw_complete = false;

        while let Some(msg) = rx.blocking_recv() {
            match msg {
                DownloadChunk::Data(bytes) => {
                    total_written = total_written.saturating_add(bytes.len() as u64);
                    if total_written > MAX_FILE_ASSET_BYTES {
                        return Err(YtDlpUpdateError::InvalidResponse {
                            detail: format!(
                                "download exceeded maximum allowed size of {MAX_FILE_ASSET_BYTES} bytes"
                            ),
                        });
                    }
                    writer
                        .write_all(&bytes)
                        .map_err(|err| YtDlpUpdateError::Io {
                            path: Some(writer_dest.clone()),
                            detail: err.to_string(),
                        })?;
                }
                DownloadChunk::Complete => {
                    saw_complete = true;
                    break;
                }
            }
        }

        if !saw_complete {
            return Err(YtDlpUpdateError::Transport(
                "download interrupted before completion".to_string(),
            ));
        }

        writer.flush().map_err(|err| YtDlpUpdateError::Io {
            path: Some(writer_dest.clone()),
            detail: err.to_string(),
        })?;
        let file = writer.into_inner().map_err(|err| YtDlpUpdateError::Io {
            path: Some(writer_dest.clone()),
            detail: err.into_error().to_string(),
        })?;
        file.sync_data().map_err(|err| YtDlpUpdateError::Io {
            path: Some(writer_dest.clone()),
            detail: err.to_string(),
        })?;
        guard.disarm();
        Ok(total_written)
    });

    let mut stream_err: Option<YtDlpUpdateError> = None;
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                if chunk.is_empty() {
                    continue;
                }
                if tx.send(DownloadChunk::Data(chunk.to_vec())).await.is_err() {
                    break;
                }
            }
            Ok(None) => {
                let _ = tx.send(DownloadChunk::Complete).await;
                break;
            }
            Err(err) => {
                stream_err = Some(YtDlpUpdateError::Transport(err.to_string()));
                break;
            }
        }
    }
    drop(tx);

    let writer_result = writer_handle.await.map_err(|err| YtDlpUpdateError::Io {
        path: Some(dest),
        detail: format!("download writer task failed: {err}"),
    })?;

    if let Some(err) = stream_err {
        return Err(err);
    }

    writer_result
}

impl YtDlpReleaseSource for GitHubYtDlpReleaseSource {
    fn fetch_latest_release(&self) -> YtDlpReleaseFuture<'_, YtDlpRelease> {
        Box::pin(async move { self.fetch_latest_release_impl().await })
    }

    fn download_text<'a>(&'a self, url: &'a str) -> YtDlpReleaseFuture<'a, String> {
        Box::pin(async move { self.download_text_impl(url).await })
    }

    fn download_to_file<'a>(
        &'a self,
        url: &'a str,
        dest_path: &'a Path,
    ) -> YtDlpReleaseFuture<'a, u64> {
        Box::pin(async move { self.download_to_file_impl(url, dest_path).await })
    }
}

#[derive(Debug, Default)]
struct FakeReleaseState {
    latest_release: Option<YtDlpRelease>,
    text_assets: HashMap<String, String>,
    file_assets: HashMap<String, Vec<u8>>,
    error: Option<YtDlpUpdateError>,
    fetch_count: usize,
}

/// In-memory fake [`YtDlpReleaseSource`] for unit tests of [`super::YtDlpManager`] and desktop
/// shell startup hooks.
#[derive(Debug, Default)]
pub struct FakeYtDlpReleaseSource {
    state: Mutex<FakeReleaseState>,
}

impl FakeYtDlpReleaseSource {
    /// Construct an empty fake release source.
    pub fn new() -> Self {
        Self::default()
    }

    /// Configure the release returned by [`YtDlpReleaseSource::fetch_latest_release`].
    pub fn set_latest_release(
        &self,
        release: Option<YtDlpRelease>,
    ) -> Result<(), YtDlpUpdateError> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| YtDlpUpdateError::LockPoisoned)?;
        guard.latest_release = release;
        Ok(())
    }

    /// Register a text asset payload returned by [`YtDlpReleaseSource::download_text`].
    pub fn set_text_asset(
        &self,
        url: impl Into<String>,
        body: impl Into<String>,
    ) -> Result<(), YtDlpUpdateError> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| YtDlpUpdateError::LockPoisoned)?;
        guard.text_assets.insert(url.into(), body.into());
        Ok(())
    }

    /// Register a file asset payload written by [`YtDlpReleaseSource::download_to_file`].
    pub fn set_file_asset(
        &self,
        url: impl Into<String>,
        bytes: Vec<u8>,
    ) -> Result<(), YtDlpUpdateError> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| YtDlpUpdateError::LockPoisoned)?;
        guard.file_assets.insert(url.into(), bytes);
        Ok(())
    }

    /// Inject a failure returned by every release-source call.
    pub fn set_error(&self, error: Option<YtDlpUpdateError>) -> Result<(), YtDlpUpdateError> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| YtDlpUpdateError::LockPoisoned)?;
        guard.error = error;
        Ok(())
    }

    /// Return the number of `fetch_latest_release` calls recorded so far.
    pub fn fetch_count(&self) -> Result<usize, YtDlpUpdateError> {
        let guard = self
            .state
            .lock()
            .map_err(|_| YtDlpUpdateError::LockPoisoned)?;
        Ok(guard.fetch_count)
    }
}

impl YtDlpReleaseSource for FakeYtDlpReleaseSource {
    fn fetch_latest_release(&self) -> YtDlpReleaseFuture<'_, YtDlpRelease> {
        let result = (|| {
            let mut guard = self
                .state
                .lock()
                .map_err(|_| YtDlpUpdateError::LockPoisoned)?;
            guard.fetch_count += 1;
            if let Some(err) = &guard.error {
                return Err(err.clone());
            }
            guard
                .latest_release
                .clone()
                .ok_or_else(|| YtDlpUpdateError::InvalidResponse {
                    detail: "no fake release configured".to_string(),
                })
        })();
        Box::pin(async move { result })
    }

    fn download_text<'a>(&'a self, url: &'a str) -> YtDlpReleaseFuture<'a, String> {
        let result = (|| {
            let guard = self
                .state
                .lock()
                .map_err(|_| YtDlpUpdateError::LockPoisoned)?;
            if let Some(err) = &guard.error {
                return Err(err.clone());
            }
            guard
                .text_assets
                .get(url)
                .cloned()
                .ok_or_else(|| YtDlpUpdateError::ReleaseHttp {
                    status: 404,
                    detail: format!("fake text asset not found for {url}"),
                })
        })();
        Box::pin(async move { result })
    }

    fn download_to_file<'a>(
        &'a self,
        url: &'a str,
        dest_path: &'a Path,
    ) -> YtDlpReleaseFuture<'a, u64> {
        let bytes_res = (|| {
            let guard = self
                .state
                .lock()
                .map_err(|_| YtDlpUpdateError::LockPoisoned)?;
            if let Some(err) = &guard.error {
                return Err(err.clone());
            }
            guard
                .file_assets
                .get(url)
                .cloned()
                .ok_or_else(|| YtDlpUpdateError::ReleaseHttp {
                    status: 404,
                    detail: format!("fake file asset not found for {url}"),
                })
        })();
        let dest = dest_path.to_path_buf();
        Box::pin(async move {
            let bytes = bytes_res?;
            let len = bytes.len() as u64;
            tokio::task::spawn_blocking(move || {
                if let Some(parent) = dest.parent() {
                    fs::create_dir_all(parent).map_err(|err| YtDlpUpdateError::Io {
                        path: Some(parent.to_path_buf()),
                        detail: err.to_string(),
                    })?;
                }
                fs::write(&dest, &bytes).map_err(|err| YtDlpUpdateError::Io {
                    path: Some(dest.clone()),
                    detail: err.to_string(),
                })?;
                Ok::<u64, YtDlpUpdateError>(len)
            })
            .await
            .map_err(|err| YtDlpUpdateError::Io {
                path: None,
                detail: format!("fake download write task failed: {err}"),
            })?
        })
    }
}
