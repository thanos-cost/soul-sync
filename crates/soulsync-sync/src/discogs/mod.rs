//! Discogs API v2.0 port (`DiscogsClient`), adapters, and SQLite-cached tracklist service
//! (`DiscogsTracklistService`).
//!
//! # Architecture and design choice
//!
//! Two shapes were compared before committing this skeleton.
//!
//! 1. Let `DiscogsSource` and `DiscogsTracklistService` own separate `reqwest::Client` instances
//!    and let `DiscogsTracklistService` run raw `SELECT`/`UPDATE` SQL on `songs.tracklist_json`.
//!    That duplicates Discogs auth, rate-limit pacing, and wire deserialization, and violates
//!    `CODING_STANDARDS.md` rule 1 (song-table SQL outside `SongStore`).
//! 2. Put all three verified Discogs v2.0 endpoints (collection folder 0, wantlist, single
//!    release) behind one object-safe [`DiscogsClient`] port accepting `&SecretValue` per call
//!    (so token changes in Settings take effect immediately), keep all wire JSON parsing private
//!    in [`http`] (rule 6), and build [`DiscogsTracklistService`] over [`crate::songs::SongStore`],
//!    [`crate::settings::EngineSettings`], and `Arc<dyn DiscogsClient>` with zero DB locks held
//!    across HTTP calls (rule 3).
//!
//! This module uses shape 2. All three [`DiscogsClient`] adapters ([`HttpDiscogsClient`],
//! [`FakeDiscogsClient`]), [`DiscogsTracklistService`], and [`crate::sources::DiscogsSource`]
//! share this single seam.

mod fake;
mod http;
mod tracklist;
mod types;

use std::future::Future;
use std::pin::Pin;

use soulsync_core::secrets::SecretValue;

pub use fake::FakeDiscogsClient;
pub use http::{HttpDiscogsClient, HttpDiscogsConfig};
pub use tracklist::DiscogsTracklistService;
pub use types::{
    DiscogsArtist, DiscogsBasicInformation, DiscogsError, DiscogsPagination, DiscogsReleaseDetails,
    DiscogsReleaseItem, DiscogsReleasePage, DiscogsReleaseTrackEntry, DiscogsTrack,
    TracklistResponse, DEFAULT_DISCOGS_BASE_URL, DISCOGS_LIST_TIMEOUT, DISCOGS_PAGE_SIZE,
    DISCOGS_RELEASE_TIMEOUT, DISCOGS_USER_AGENT,
};

/// Object-safe boxed future returned by [`DiscogsClient`] methods.
pub type DiscogsFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, DiscogsError>> + Send + 'a>>;

/// Object-safe port covering the three Discogs API v2.0 endpoints used by SoulSync.
///
/// Production code uses [`HttpDiscogsClient`]; automated tests use [`FakeDiscogsClient`].
pub trait DiscogsClient: Send + Sync {
    /// Fetch one 1-based page (`per_page = 100`) from collection folder `0`
    /// (`GET /users/{username}/collection/folders/0/releases`).
    fn get_collection_releases_page<'a>(
        &'a self,
        token: &'a SecretValue,
        username: &'a str,
        page: u32,
    ) -> DiscogsFuture<'a, DiscogsReleasePage>;

    /// Fetch one 1-based page (`per_page = 100`) from the user's wantlist
    /// (`GET /users/{username}/wants`).
    fn get_wantlist_releases_page<'a>(
        &'a self,
        token: &'a SecretValue,
        username: &'a str,
        page: u32,
    ) -> DiscogsFuture<'a, DiscogsReleasePage>;

    /// Fetch single release details (`GET /releases/{release_id}`, 10-second timeout).
    fn get_release<'a>(
        &'a self,
        token: &'a SecretValue,
        release_id: &'a str,
    ) -> DiscogsFuture<'a, DiscogsReleaseDetails>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discogs_client_trait_is_object_safe_and_tracklist_response_matches_frontend_shape() {
        fn assert_object_safe(_client: &dyn DiscogsClient) {}
        let fake = FakeDiscogsClient::new();
        assert_object_safe(&fake);

        let response = TracklistResponse {
            artist: "Example Producer".to_string(),
            tracks: vec![DiscogsTrack {
                position: "A1".to_string(),
                title: "Opening Pulse".to_string(),
                duration: "4:32".to_string(),
            }],
        };
        let encoded = serde_json::to_value(&response).expect("serialize tracklist");
        assert_eq!(
            encoded,
            serde_json::json!({
                "artist": "Example Producer",
                "tracks": [
                    { "position": "A1", "title": "Opening Pulse", "duration": "4:32" }
                ]
            })
        );
    }
}
