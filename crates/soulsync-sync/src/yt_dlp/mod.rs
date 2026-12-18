//! Managed `yt-dlp` helper updater and flat playlist runner port (Phase 4, Branch B).
//!
//! # Branch B verdict
//!
//! The Phase 4 deno spike verified against `yt-dlp 2026.12.06` that flat playlist listing
//! (`--flat-playlist --dump-single-json`) touches zero JavaScript runtime paths, whereas full
//! single-video extraction relies on a deprecated JS-less fallback (`visionos`). Phase 4 therefore
//! takes **Branch B**:
//!
//! - [`YtDlpRunner`] exposes flat playlist listing only (`fetch_flat_playlist`), with no
//!   single-video metadata method.
//! - [`YtDlpManager`] manages `yt-dlp_macos.zip` only under `<data_dir>/yt-dlp/` and downloads
//!   no `deno` executable.
//! - Incomplete YouTube titles are enriched through YouTube's public oEmbed endpoint in
//!   [`crate::sources::YoutubeSource`] (`OEmbedClient`).
//!
//! # Architecture and design choice
//!
//! Two shapes were compared before committing this skeleton.
//!
//! 1. Bundle `yt-dlp` inside `SoulSync.app` and run `yt-dlp -U`. That breaks macOS code signing
//!    when `yt-dlp` updates itself, and `yt-dlp`'s PyInstaller macOS onedir build (`darwin_dir`)
//!    explicitly refuses `-U`.
//! 2. Manage unpacked `yt-dlp_macos.zip` releases inside `<data_dir>/yt-dlp/` (never inside the
//!    app bundle and never hard-coded to Application Support), verified against `SHA2-256SUMS`
//!    before unpacking, smoke-checked with `--version --no-update --ignore-config`, activated atomically via a
//!    relative `active` symlink with `previous` retained for rollback, and accessed behind
//!    object-safe [`YtDlpRunner`], [`YtDlpReleaseSource`], and [`YtDlpSmokeCheck`] ports.
//!
//! This module uses shape 2.

mod fake;
mod release;
mod runner;
mod types;
mod updater;

use std::future::Future;
use std::pin::Pin;

pub use fake::FakeYtDlpRunner;
pub use release::{
    FakeYtDlpReleaseSource, GitHubYtDlpReleaseConfig, GitHubYtDlpReleaseSource, YtDlpReleaseFuture,
    YtDlpReleaseSource,
};
pub use runner::ProcessYtDlpRunner;
pub use types::{
    FlatPlaylistEntry, YtDlpError, YtDlpInstallOutcome, YtDlpPaths, YtDlpRelease,
    YtDlpReleaseAsset, YtDlpStatus, YtDlpUpdateError, DEFAULT_GITHUB_API_BASE_URL,
    DEFAULT_SMOKE_CHECK_TIMEOUT, DEFAULT_YT_DLP_TIMEOUT, WEEKLY_UPDATE_INTERVAL_DAYS,
    YT_DLP_ACTIVE_LINK_NAME, YT_DLP_CHECKSUMS_ASSET_NAME, YT_DLP_DIR_NAME, YT_DLP_EXECUTABLE_NAME,
    YT_DLP_GITHUB_REPO, YT_DLP_PREVIOUS_LINK_NAME, YT_DLP_TMP_DIR_NAME, YT_DLP_USER_AGENT,
    YT_DLP_VERSIONS_DIR_NAME, YT_DLP_ZIP_ASSET_NAME,
};
pub use updater::{
    FakeYtDlpSmokeCheck, ProcessYtDlpSmokeCheck, SmokeCheckFuture, YtDlpManager, YtDlpSmokeCheck,
};

/// Object-safe boxed future returned by [`YtDlpRunner`] methods.
pub type YtDlpFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, YtDlpError>> + Send + 'a>>;

/// Object-safe port for executing the managed `yt-dlp` helper (Branch B: flat playlist listing).
///
/// Production code runs [`ProcessYtDlpRunner`] against `<data_dir>/yt-dlp/active/yt-dlp_macos`
/// with `--no-update --ignore-config`; automated tests inject [`FakeYtDlpRunner`].
pub trait YtDlpRunner: Send + Sync {
    /// Fetch flat playlist entries for `playlist_url` using `--no-update --ignore-config --flat-playlist
    /// --dump-single-json --no-warnings --ignore-errors --socket-timeout 30 -- <playlist_url>`.
    fn fetch_flat_playlist<'a>(
        &'a self,
        playlist_url: &'a str,
    ) -> YtDlpFuture<'a, Vec<FlatPlaylistEntry>>;
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use super::*;

    #[test]
    fn yt_dlp_paths_layout_lives_under_data_dir_and_rejects_unsafe_tags() {
        let paths = YtDlpPaths::from_data_dir(Path::new("/tmp/soulsync-data"));
        assert_eq!(paths.root_dir(), Path::new("/tmp/soulsync-data/yt-dlp"));
        assert_eq!(
            paths.tmp_dir(),
            PathBuf::from("/tmp/soulsync-data/yt-dlp/tmp")
        );
        assert_eq!(
            paths.versions_dir(),
            PathBuf::from("/tmp/soulsync-data/yt-dlp/versions")
        );
        assert_eq!(
            paths.active_link(),
            PathBuf::from("/tmp/soulsync-data/yt-dlp/active")
        );
        assert_eq!(
            paths.previous_link(),
            PathBuf::from("/tmp/soulsync-data/yt-dlp/previous")
        );
        assert_eq!(
            paths.active_executable(),
            PathBuf::from("/tmp/soulsync-data/yt-dlp/active/yt-dlp_macos")
        );

        let v_dir = paths.version_dir("2026.12.06").expect("valid tag");
        assert_eq!(
            v_dir,
            PathBuf::from("/tmp/soulsync-data/yt-dlp/versions/2026.12.06")
        );
        assert_eq!(
            paths.version_executable("2026.12.06").expect("valid tag"),
            PathBuf::from("/tmp/soulsync-data/yt-dlp/versions/2026.12.06/yt-dlp_macos")
        );
        assert_eq!(
            paths
                .relative_version_target("2026.12.06")
                .expect("valid tag"),
            PathBuf::from("versions/2026.12.06")
        );

        for bad_tag in ["", "   ", "..", ".", "a/b", "a\\b", "../escape", "tag\0nul"] {
            let err = paths
                .version_dir(bad_tag)
                .expect_err("unsafe tag must be rejected");
            assert!(
                matches!(err, YtDlpUpdateError::InvalidVersionTag(_)),
                "expected InvalidVersionTag for {bad_tag:?}, got {err:?}"
            );
        }
    }

    #[test]
    fn yt_dlp_ports_are_object_safe_for_dyn_callers() {
        fn assert_runner(_r: &dyn YtDlpRunner) {}
        fn assert_release_source(_s: &dyn YtDlpReleaseSource) {}
        fn assert_smoke_check(_c: &dyn YtDlpSmokeCheck) {}

        let runner = FakeYtDlpRunner::new();
        let source = FakeYtDlpReleaseSource::new();
        let smoke = FakeYtDlpSmokeCheck::new();

        assert_runner(&runner);
        assert_release_source(&source);
        assert_smoke_check(&smoke);
    }
}
