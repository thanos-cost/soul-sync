//! Programmable in-memory fake [`super::DiscogsClient`] for deterministic source and tracklist
//! tests.

use std::collections::HashMap;
use std::sync::Mutex;

use soulsync_core::secrets::SecretValue;

use super::types::{DiscogsError, DiscogsReleaseDetails, DiscogsReleasePage};
use super::{DiscogsClient, DiscogsFuture};

#[derive(Debug, Default)]
struct FakeDiscogsState {
    collection_pages: HashMap<(String, u32), DiscogsReleasePage>,
    wantlist_pages: HashMap<(String, u32), DiscogsReleasePage>,
    releases: HashMap<String, DiscogsReleaseDetails>,
    error: Option<DiscogsError>,
    page_calls: Vec<(String, u32)>,
    release_calls: Vec<String>,
}

/// Thread-safe programmable test double for [`DiscogsClient`].
///
/// Never stores or logs `token` values passed to trait methods.
#[derive(Debug, Default)]
pub struct FakeDiscogsClient {
    state: Mutex<FakeDiscogsState>,
}

impl FakeDiscogsClient {
    /// Construct an empty fake Discogs client.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register one 1-based collection page for `(username, page)`.
    pub fn set_collection_page(
        &self,
        username: impl Into<String>,
        page: u32,
        response: DiscogsReleasePage,
    ) -> Result<(), DiscogsError> {
        let mut guard = self.state.lock().map_err(|_| DiscogsError::LockPoisoned)?;
        guard
            .collection_pages
            .insert((username.into(), page), response);
        Ok(())
    }

    /// Register one 1-based wantlist page for `(username, page)`.
    pub fn set_wantlist_page(
        &self,
        username: impl Into<String>,
        page: u32,
        response: DiscogsReleasePage,
    ) -> Result<(), DiscogsError> {
        let mut guard = self.state.lock().map_err(|_| DiscogsError::LockPoisoned)?;
        guard
            .wantlist_pages
            .insert((username.into(), page), response);
        Ok(())
    }

    /// Register single-release tracklist details for `release_id`.
    pub fn set_release(
        &self,
        release_id: impl Into<String>,
        details: DiscogsReleaseDetails,
    ) -> Result<(), DiscogsError> {
        let mut guard = self.state.lock().map_err(|_| DiscogsError::LockPoisoned)?;
        guard.releases.insert(release_id.into(), details);
        Ok(())
    }

    /// Force every client method to fail with `error`.
    pub fn set_error(&self, error: Option<DiscogsError>) -> Result<(), DiscogsError> {
        let mut guard = self.state.lock().map_err(|_| DiscogsError::LockPoisoned)?;
        guard.error = error;
        Ok(())
    }

    /// Return the number of `get_release` calls executed so far (used to prove SQLite cache hits).
    pub fn release_call_count(&self) -> Result<usize, DiscogsError> {
        let guard = self.state.lock().map_err(|_| DiscogsError::LockPoisoned)?;
        Ok(guard.release_calls.len())
    }

    /// Return the number of collection and wantlist page fetches executed so far.
    pub fn page_call_count(&self) -> Result<usize, DiscogsError> {
        let guard = self.state.lock().map_err(|_| DiscogsError::LockPoisoned)?;
        Ok(guard.page_calls.len())
    }
}

impl DiscogsClient for FakeDiscogsClient {
    fn get_collection_releases_page<'a>(
        &'a self,
        _token: &'a SecretValue,
        username: &'a str,
        page: u32,
    ) -> DiscogsFuture<'a, DiscogsReleasePage> {
        Box::pin(async move {
            let mut guard = self.state.lock().map_err(|_| DiscogsError::LockPoisoned)?;
            guard.page_calls.push((username.to_string(), page));
            if let Some(err) = guard.error.clone() {
                return Err(err);
            }
            guard
                .collection_pages
                .get(&(username.to_string(), page))
                .cloned()
                .ok_or_else(|| DiscogsError::NotFound {
                    message: format!(
                        "no fake collection page registered for {username:?} page {page}"
                    ),
                })
        })
    }

    fn get_wantlist_releases_page<'a>(
        &'a self,
        _token: &'a SecretValue,
        username: &'a str,
        page: u32,
    ) -> DiscogsFuture<'a, DiscogsReleasePage> {
        Box::pin(async move {
            let mut guard = self.state.lock().map_err(|_| DiscogsError::LockPoisoned)?;
            guard.page_calls.push((username.to_string(), page));
            if let Some(err) = guard.error.clone() {
                return Err(err);
            }
            guard
                .wantlist_pages
                .get(&(username.to_string(), page))
                .cloned()
                .ok_or_else(|| DiscogsError::NotFound {
                    message: format!(
                        "no fake wantlist page registered for {username:?} page {page}"
                    ),
                })
        })
    }

    fn get_release<'a>(
        &'a self,
        _token: &'a SecretValue,
        release_id: &'a str,
    ) -> DiscogsFuture<'a, DiscogsReleaseDetails> {
        Box::pin(async move {
            let mut guard = self.state.lock().map_err(|_| DiscogsError::LockPoisoned)?;
            guard.release_calls.push(release_id.to_string());
            if let Some(err) = guard.error.clone() {
                return Err(err);
            }
            guard
                .releases
                .get(release_id)
                .cloned()
                .ok_or_else(|| DiscogsError::NotFound {
                    message: format!("no fake release registered for {release_id:?}"),
                })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discogs::types::{
        DiscogsArtist, DiscogsBasicInformation, DiscogsPagination, DiscogsReleaseItem,
        DiscogsReleaseTrackEntry,
    };

    fn test_token() -> SecretValue {
        SecretValue::new("FAKE_DISCOGS_TOKEN_SENTINEL_93").expect("non-empty token")
    }

    fn sample_page(page: u32, pages: u32, release_id: u64) -> DiscogsReleasePage {
        DiscogsReleasePage {
            pagination: DiscogsPagination {
                page,
                pages,
                per_page: 100,
                items: 1,
            },
            items: vec![DiscogsReleaseItem {
                id: Some(release_id),
                status: None,
                unavailable: None,
                locked: None,
                basic_information: Some(DiscogsBasicInformation {
                    id: Some(release_id),
                    title: Some("Sample LP".to_string()),
                    artists: vec![DiscogsArtist {
                        name: "Sample Artist".to_string(),
                    }],
                    status: Some("Accepted".to_string()),
                    unavailable: None,
                    locked: None,
                }),
            }],
            malformed_items: 0,
        }
    }

    #[tokio::test]
    async fn fake_client_serves_registered_pages_releases_errors_and_never_stores_token() {
        let fake = FakeDiscogsClient::new();
        let token = test_token();

        let collection_page = sample_page(1, 2, 100001);
        let wantlist_page = sample_page(1, 1, 200001);
        let release_details = DiscogsReleaseDetails {
            id: 100001,
            title: "Sample LP".to_string(),
            tracklist: vec![DiscogsReleaseTrackEntry {
                position: "A1".to_string(),
                title: "Opening Pulse".to_string(),
                duration: "4:32".to_string(),
                track_type: Some("track".to_string()),
            }],
        };

        fake.set_collection_page("collector", 1, collection_page.clone())
            .expect("register collection page");
        fake.set_wantlist_page("collector", 1, wantlist_page.clone())
            .expect("register wantlist page");
        fake.set_release("100001", release_details.clone())
            .expect("register release");

        assert_eq!(
            fake.get_collection_releases_page(&token, "collector", 1)
                .await
                .expect("collection page"),
            collection_page
        );
        assert_eq!(
            fake.get_wantlist_releases_page(&token, "collector", 1)
                .await
                .expect("wantlist page"),
            wantlist_page
        );
        assert_eq!(
            fake.get_release(&token, "100001")
                .await
                .expect("release details"),
            release_details
        );
        assert_eq!(fake.release_call_count().expect("release count"), 1);

        // Missing pages and releases map to DiscogsError::NotFound.
        assert!(matches!(
            fake.get_collection_releases_page(&token, "collector", 2)
                .await,
            Err(DiscogsError::NotFound { .. })
        ));
        assert!(matches!(
            fake.get_wantlist_releases_page(&token, "nobody", 1).await,
            Err(DiscogsError::NotFound { .. })
        ));
        assert!(matches!(
            fake.get_release(&token, "999999").await,
            Err(DiscogsError::NotFound { .. })
        ));
        assert_eq!(fake.release_call_count().expect("release count"), 2);

        // Forced errors override all methods until cleared.
        fake.set_error(Some(DiscogsError::Unauthorized {
            message: "bad token".to_string(),
        }))
        .expect("set error");
        assert!(matches!(
            fake.get_collection_releases_page(&token, "collector", 1)
                .await,
            Err(DiscogsError::Unauthorized { .. })
        ));
        assert!(matches!(
            fake.get_wantlist_releases_page(&token, "collector", 1)
                .await,
            Err(DiscogsError::Unauthorized { .. })
        ));
        assert!(matches!(
            fake.get_release(&token, "100001").await,
            Err(DiscogsError::Unauthorized { .. })
        ));
        assert_eq!(fake.release_call_count().expect("release count"), 3);

        fake.set_error(None).expect("clear error");
        assert_eq!(
            fake.get_release(&token, "100001")
                .await
                .expect("release after clearing error"),
            release_details
        );

        let debug_text = format!("{fake:?}");
        assert!(
            !debug_text.contains(token.expose()),
            "FakeDiscogsClient Debug must never retain or expose token"
        );
    }
}
