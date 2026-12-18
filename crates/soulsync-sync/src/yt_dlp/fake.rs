//! Programmable in-memory fake [`super::YtDlpRunner`] for automated source tests.
//!
//! [`FakeYtDlpRunner`] implements [`YtDlpRunner::fetch_flat_playlist`].

use std::collections::HashMap;
use std::sync::Mutex;

use super::types::{FlatPlaylistEntry, YtDlpError};
use super::{YtDlpFuture, YtDlpRunner};

#[derive(Debug, Default)]
struct FakeYtDlpState {
    playlist_entries: HashMap<String, Vec<FlatPlaylistEntry>>,
    default_entries: Vec<FlatPlaylistEntry>,
    error: Option<YtDlpError>,
    recorded_urls: Vec<String>,
}

/// Thread-safe programmable test double for [`YtDlpRunner`].
#[derive(Debug, Default)]
pub struct FakeYtDlpRunner {
    state: Mutex<FakeYtDlpState>,
}

impl FakeYtDlpRunner {
    /// Construct an empty fake runner returning an empty playlist by default.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register canned flat playlist entries returned when `playlist_url` is fetched.
    pub fn set_playlist_entries(
        &self,
        playlist_url: impl Into<String>,
        entries: Vec<FlatPlaylistEntry>,
    ) -> Result<(), YtDlpError> {
        let mut guard = self.state.lock().map_err(|_| YtDlpError::LockPoisoned)?;
        guard.playlist_entries.insert(playlist_url.into(), entries);
        Ok(())
    }

    /// Set fallback flat playlist entries returned for URLs without a dedicated mapping.
    pub fn set_default_entries(&self, entries: Vec<FlatPlaylistEntry>) -> Result<(), YtDlpError> {
        let mut guard = self.state.lock().map_err(|_| YtDlpError::LockPoisoned)?;
        guard.default_entries = entries;
        Ok(())
    }

    /// Force every `fetch_flat_playlist` call to fail with `error` (such as [`YtDlpError::Missing`]).
    pub fn set_error(&self, error: Option<YtDlpError>) -> Result<(), YtDlpError> {
        let mut guard = self.state.lock().map_err(|_| YtDlpError::LockPoisoned)?;
        guard.error = error;
        Ok(())
    }

    /// Return every playlist URL passed to `fetch_flat_playlist` in call order.
    pub fn recorded_urls(&self) -> Result<Vec<String>, YtDlpError> {
        let guard = self.state.lock().map_err(|_| YtDlpError::LockPoisoned)?;
        Ok(guard.recorded_urls.clone())
    }
}

impl YtDlpRunner for FakeYtDlpRunner {
    fn fetch_flat_playlist<'a>(
        &'a self,
        playlist_url: &'a str,
    ) -> YtDlpFuture<'a, Vec<FlatPlaylistEntry>> {
        let result = (|| {
            let mut guard = self.state.lock().map_err(|_| YtDlpError::LockPoisoned)?;
            guard.recorded_urls.push(playlist_url.to_string());
            if let Some(err) = &guard.error {
                return Err(err.clone());
            }
            let entries = guard
                .playlist_entries
                .get(playlist_url)
                .cloned()
                .unwrap_or_else(|| guard.default_entries.clone());
            Ok(entries)
        })();
        Box::pin(async move { result })
    }
}
