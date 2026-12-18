//! SQLite-cached Discogs release tracklist service (`dashboard/routes/api_sources.py:622-690`).
//!
//! # Invariants
//!
//! - Zero song-table SQL lives here (`CODING_STANDARDS.md` rule 1): every read goes through
//!   [`SongStore::get_song`] and every cache write goes through [`SongStore::set_tracklist_json`].
//! - Zero [`soulsync_core::app_db::AppDb`] locks are held across HTTP calls (rule 3): read the
//!   song row first, release the read lock, fetch `GET /releases/{id}` on cache miss, then write
//!   the filtered JSON in one short transaction.
//! - Filters release tracklist entries to `type_ == "track"` (`{ position, title, duration }`),
//!   skipping `"heading"` and `"index"` entries.

use std::sync::Arc;

use tracing::warn;

use crate::settings::EngineSettings;
use crate::songs::{SongId, SongStore, SourceType};

use super::types::{DiscogsError, DiscogsTrack, TracklistResponse};
use super::DiscogsClient;

/// Service serving Discogs album tracklists from the app database cache with lazy Discogs API
/// fetch on cache miss.
#[derive(Clone)]
pub struct DiscogsTracklistService {
    song_store: SongStore,
    settings: EngineSettings,
    client: Arc<dyn DiscogsClient>,
}

impl DiscogsTracklistService {
    /// Construct a [`DiscogsTracklistService`] over [`SongStore`], [`EngineSettings`], and
    /// [`DiscogsClient`].
    pub fn new(
        song_store: SongStore,
        settings: EngineSettings,
        client: Arc<dyn DiscogsClient>,
    ) -> Self {
        Self {
            song_store,
            settings,
            client,
        }
    }

    /// Return the cached tracklist for `song_id` from [`SongStore`], or fetch `GET /releases/{id}`
    /// on a cache miss, persist it via [`SongStore::set_tracklist_json`], and return it.
    pub async fn get_tracklist(&self, song_id: &SongId) -> Result<TracklistResponse, DiscogsError> {
        let song = self
            .song_store
            .get_song(song_id)?
            .ok_or_else(|| DiscogsError::SongNotFound(song_id.clone()))?;

        if song.source_type != SourceType::Discogs {
            return Err(DiscogsError::NotDiscogsSong(song_id.clone()));
        }

        let Some(release_id) = song
            .source_id
            .as_str()
            .strip_prefix("dc:")
            .map(str::trim)
            .filter(|id| !id.is_empty())
        else {
            return Err(DiscogsError::NotDiscogsSong(song_id.clone()));
        };

        if let Some(cached_raw) = song.tracklist_json.as_deref() {
            if !cached_raw.trim().is_empty() {
                match serde_json::from_str::<Vec<DiscogsTrack>>(cached_raw) {
                    Ok(tracks) => {
                        return Ok(TracklistResponse {
                            artist: song.artist,
                            tracks,
                        });
                    }
                    Err(err) => {
                        warn!(
                            song_id = %song_id,
                            error = %err,
                            "cached Discogs tracklist JSON was malformed; refetching from Discogs"
                        );
                    }
                }
            }
        }

        let token = self
            .settings
            .discogs_token()?
            .ok_or(DiscogsError::MissingCredentials)?;

        // No AppDb lock is held across this network call (CODING_STANDARDS.md rule 3).
        let release = self.client.get_release(&token, release_id).await?;

        let tracks: Vec<DiscogsTrack> = release
            .tracklist
            .into_iter()
            .filter(|entry| entry.track_type.as_deref() == Some("track"))
            .map(|entry| DiscogsTrack {
                position: entry.position,
                title: entry.title,
                duration: entry.duration,
            })
            .collect();

        let encoded =
            serde_json::to_string(&tracks).map_err(|err| DiscogsError::InvalidResponse {
                detail: format!("failed to serialize Discogs tracklist: {err}"),
            })?;
        self.song_store.set_tracklist_json(song_id, &encoded)?;

        Ok(TracklistResponse {
            artist: song.artist,
            tracks,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use soulsync_core::app_db::AppDb;
    use soulsync_core::core_migrations;
    use soulsync_core::secrets::{InMemorySecretStore, SecretValue};
    use soulsync_core::settings::SettingsStore;
    use tempfile::tempdir;
    use tokio::sync::Notify;

    use super::*;
    use crate::discogs::{
        DiscogsFuture, DiscogsReleaseDetails, DiscogsReleasePage, DiscogsReleaseTrackEntry,
        DiscogsTrack, FakeDiscogsClient,
    };
    use crate::migrations::sync_migrations;
    use crate::songs::{NewSong, SearchMode, SourceType};

    struct TestHarness {
        _temp_dir: tempfile::TempDir,
        db: Arc<AppDb>,
        song_store: SongStore,
        settings: EngineSettings,
    }

    impl TestHarness {
        fn new(token: Option<&str>) -> Self {
            let temp_dir = tempdir().expect("create temp dir");
            let db_path = temp_dir.path().join("app.db");
            let db = Arc::new(
                AppDb::open(&db_path, &[core_migrations(), sync_migrations()])
                    .expect("open temp AppDb"),
            );
            let song_store = SongStore::new(Arc::clone(&db));
            let settings_store = SettingsStore::new(Arc::clone(&db));
            let secrets = Arc::new(InMemorySecretStore::new());
            let settings = EngineSettings::new(settings_store, secrets);
            if let Some(raw) = token {
                settings
                    .set_discogs_token(Some(raw))
                    .expect("set discogs token");
            }
            Self {
                _temp_dir: temp_dir,
                db,
                song_store,
                settings,
            }
        }

        fn insert_song(
            &self,
            id: &str,
            source_type: SourceType,
            artist: &str,
            title: &str,
        ) -> SongId {
            let song_id = SongId::new(id).expect("valid song id");
            let new_song = NewSong {
                source_id: song_id.clone(),
                source_type,
                search_mode: SearchMode::Album,
                raw_title: format!("{artist} - {title}"),
                artist: artist.to_string(),
                title: title.to_string(),
                version: None,
                source_table_id: None,
            };
            self.song_store
                .add_songs(&[new_song], None)
                .expect("insert song");
            song_id
        }
    }

    #[tokio::test]
    async fn tracklist_rejects_missing_song_non_discogs_and_missing_credentials() {
        let harness = TestHarness::new(None);
        let fake = Arc::new(FakeDiscogsClient::new());
        let service = DiscogsTracklistService::new(
            harness.song_store.clone(),
            harness.settings.clone(),
            fake.clone(),
        );

        let missing_id = SongId::new("dc:404").expect("song id");
        assert!(matches!(
            service.get_tracklist(&missing_id).await,
            Err(DiscogsError::SongNotFound(id)) if id == missing_id
        ));

        let textfile_id =
            harness.insert_song("tf:1234567890ab", SourceType::Textfile, "Artist", "Album");
        assert!(matches!(
            service.get_tracklist(&textfile_id).await,
            Err(DiscogsError::NotDiscogsSong(id)) if id == textfile_id
        ));

        let bad_prefix_id = harness.insert_song("bad:999", SourceType::Discogs, "Artist", "Album");
        assert!(matches!(
            service.get_tracklist(&bad_prefix_id).await,
            Err(DiscogsError::NotDiscogsSong(id)) if id == bad_prefix_id
        ));

        let blank_release_id = harness.insert_song("dc:", SourceType::Discogs, "Artist", "Album");
        assert!(matches!(
            service.get_tracklist(&blank_release_id).await,
            Err(DiscogsError::NotDiscogsSong(id)) if id == blank_release_id
        ));

        let discogs_id =
            harness.insert_song("dc:100001", SourceType::Discogs, "Daft Punk", "Discovery");
        assert!(matches!(
            service.get_tracklist(&discogs_id).await,
            Err(DiscogsError::MissingCredentials)
        ));
        assert_eq!(fake.release_call_count().expect("release calls"), 0);
        let stored = harness
            .song_store
            .get_song(&discogs_id)
            .expect("read song")
            .expect("song exists");
        assert_eq!(stored.tracklist_json, None);
    }

    #[tokio::test]
    async fn tracklist_fetches_filters_tracks_caches_once_and_reads_cache_before_network() {
        let harness = TestHarness::new(Some("TEST_DISCOGS_TOKEN_93"));
        let fake = Arc::new(FakeDiscogsClient::new());
        fake.set_release(
            "100001",
            DiscogsReleaseDetails {
                id: 100001,
                title: "Discovery".to_string(),
                tracklist: vec![
                    DiscogsReleaseTrackEntry {
                        position: "".to_string(),
                        title: "Side A".to_string(),
                        duration: "".to_string(),
                        track_type: Some("heading".to_string()),
                    },
                    DiscogsReleaseTrackEntry {
                        position: "A1".to_string(),
                        title: "One More Time".to_string(),
                        duration: "5:20".to_string(),
                        track_type: Some("track".to_string()),
                    },
                    DiscogsReleaseTrackEntry {
                        position: "A2".to_string(),
                        title: "Aerodynamic".to_string(),
                        duration: "3:27".to_string(),
                        track_type: Some("track".to_string()),
                    },
                    DiscogsReleaseTrackEntry {
                        position: "".to_string(),
                        title: "Closing Suite".to_string(),
                        duration: "8:10".to_string(),
                        track_type: Some("index".to_string()),
                    },
                    DiscogsReleaseTrackEntry {
                        position: "B1".to_string(),
                        title: "Untyped Legacy Entry".to_string(),
                        duration: "3:00".to_string(),
                        track_type: None,
                    },
                ],
            },
        )
        .expect("register release");

        let song_id =
            harness.insert_song("dc:100001", SourceType::Discogs, "Daft Punk", "Discovery");
        let service = DiscogsTracklistService::new(
            harness.song_store.clone(),
            harness.settings.clone(),
            fake.clone(),
        );

        let first = service.get_tracklist(&song_id).await.expect("first fetch");
        assert_eq!(first.artist, "Daft Punk");
        assert_eq!(
            first.tracks,
            vec![
                DiscogsTrack {
                    position: "A1".to_string(),
                    title: "One More Time".to_string(),
                    duration: "5:20".to_string(),
                },
                DiscogsTrack {
                    position: "A2".to_string(),
                    title: "Aerodynamic".to_string(),
                    duration: "3:27".to_string(),
                },
            ]
        );
        assert_eq!(fake.release_call_count().expect("release calls"), 1);

        // Verify persisted JSON via SongStore.
        let stored = harness
            .song_store
            .get_song(&song_id)
            .expect("read song")
            .expect("song exists");
        assert!(stored
            .tracklist_json
            .as_deref()
            .is_some_and(|s| s.contains("One More Time")));

        // Clear token AND poison fake client with an error: cached read must still succeed with
        // zero additional network calls.
        harness
            .settings
            .set_discogs_token(None)
            .expect("clear discogs token");
        fake.set_error(Some(DiscogsError::Unauthorized {
            message: "must not be called on cache hit".to_string(),
        }))
        .expect("set error");

        let second = service.get_tracklist(&song_id).await.expect("cached fetch");
        assert_eq!(second, first);
        assert_eq!(fake.release_call_count().expect("release calls"), 1);
    }

    #[tokio::test]
    async fn failed_fetch_does_not_write_empty_tracklist_cache_and_retry_succeeds() {
        let harness = TestHarness::new(Some("TEST_DISCOGS_TOKEN_93"));
        let fake = Arc::new(FakeDiscogsClient::new());
        fake.set_error(Some(DiscogsError::RateLimited {
            retry_after_secs: Some(30),
            message: "You are making requests too quickly.".to_string(),
        }))
        .expect("set error");

        let song_id = harness.insert_song("dc:100002", SourceType::Discogs, "Aphex Twin", "SAW");
        let service = DiscogsTracklistService::new(
            harness.song_store.clone(),
            harness.settings.clone(),
            fake.clone(),
        );

        let err = service
            .get_tracklist(&song_id)
            .await
            .expect_err("first fetch fails");
        assert!(matches!(err, DiscogsError::RateLimited { .. }));

        // Failed fetch MUST leave tracklist_json as None (never write "[]").
        let after_failure = harness
            .song_store
            .get_song(&song_id)
            .expect("read song")
            .expect("song exists");
        assert_eq!(after_failure.tracklist_json, None);

        // Subsequent retry after transient failure clears succeeds and caches the release.
        fake.set_error(None).expect("clear error");
        fake.set_release(
            "100002",
            DiscogsReleaseDetails {
                id: 100002,
                title: "SAW".to_string(),
                tracklist: vec![DiscogsReleaseTrackEntry {
                    position: "A1".to_string(),
                    title: "Xtal".to_string(),
                    duration: "4:54".to_string(),
                    track_type: Some("track".to_string()),
                }],
            },
        )
        .expect("register release");

        let recovered = service
            .get_tracklist(&song_id)
            .await
            .expect("retry succeeds");
        assert_eq!(recovered.tracks.len(), 1);
        assert_eq!(recovered.tracks[0].title, "Xtal");
        assert_eq!(fake.release_call_count().expect("release calls"), 2);
    }

    #[tokio::test]
    async fn tracklist_service_holds_no_appdb_lock_across_http_call() {
        struct BarrierDiscogsClient {
            in_flight: Arc<Notify>,
            release_gate: Arc<Notify>,
        }

        impl DiscogsClient for BarrierDiscogsClient {
            fn get_collection_releases_page<'a>(
                &'a self,
                _token: &'a SecretValue,
                _username: &'a str,
                _page: u32,
            ) -> DiscogsFuture<'a, DiscogsReleasePage> {
                Box::pin(async {
                    Err(DiscogsError::NotFound {
                        message: "unused".to_string(),
                    })
                })
            }

            fn get_wantlist_releases_page<'a>(
                &'a self,
                _token: &'a SecretValue,
                _username: &'a str,
                _page: u32,
            ) -> DiscogsFuture<'a, DiscogsReleasePage> {
                Box::pin(async {
                    Err(DiscogsError::NotFound {
                        message: "unused".to_string(),
                    })
                })
            }

            fn get_release<'a>(
                &'a self,
                _token: &'a SecretValue,
                _release_id: &'a str,
            ) -> DiscogsFuture<'a, DiscogsReleaseDetails> {
                Box::pin(async move {
                    self.in_flight.notify_one();
                    self.release_gate.notified().await;
                    Ok(DiscogsReleaseDetails {
                        id: 100003,
                        title: "Concurrent Album".to_string(),
                        tracklist: vec![DiscogsReleaseTrackEntry {
                            position: "A1".to_string(),
                            title: "Track One".to_string(),
                            duration: "4:00".to_string(),
                            track_type: Some("track".to_string()),
                        }],
                    })
                })
            }
        }

        let harness = TestHarness::new(Some("TEST_DISCOGS_TOKEN_93"));
        let song_id = harness.insert_song(
            "dc:100003",
            SourceType::Discogs,
            "Artist",
            "Concurrent Album",
        );
        let in_flight = Arc::new(Notify::new());
        let release_gate = Arc::new(Notify::new());
        let client = Arc::new(BarrierDiscogsClient {
            in_flight: Arc::clone(&in_flight),
            release_gate: Arc::clone(&release_gate),
        });
        let service = DiscogsTracklistService::new(
            harness.song_store.clone(),
            harness.settings.clone(),
            client,
        );

        let fetch_task = {
            let service = service.clone();
            let song_id = song_id.clone();
            tokio::spawn(async move { service.get_tracklist(&song_id).await })
        };

        // Wait until the network call is actively suspended.
        tokio::time::timeout(Duration::from_secs(2), in_flight.notified())
            .await
            .expect("client entered get_release");

        // While the HTTP call is in flight, both an AppDb write transaction and an AppDb read on
        // the same file-backed AppDb must complete immediately without blocking or deadlocking.
        let store_for_concurrent = harness.song_store.clone();
        let db_for_concurrent = Arc::clone(&harness.db);
        let concurrent_song_id = song_id.clone();
        tokio::time::timeout(
            Duration::from_millis(500),
            tokio::task::spawn_blocking(move || {
                let sibling = NewSong {
                    source_id: SongId::new("dc:999999").expect("sibling song id"),
                    source_type: SourceType::Discogs,
                    search_mode: SearchMode::Album,
                    raw_title: "Sibling - LP".to_string(),
                    artist: "Sibling".to_string(),
                    title: "LP".to_string(),
                    version: None,
                    source_table_id: None,
                };
                store_for_concurrent
                    .add_songs(&[sibling], None)
                    .expect("concurrent write transaction succeeded while HTTP in flight");
                let read_back = store_for_concurrent
                    .get_song(&concurrent_song_id)
                    .expect("concurrent read succeeded while HTTP in flight");
                assert!(read_back.is_some());
                let _ = db_for_concurrent;
            }),
        )
        .await
        .expect("concurrent DB operations did not block on held AppDb lock")
        .expect("blocking task joined cleanly");

        // Unblock the HTTP response and confirm caching succeeds.
        release_gate.notify_one();
        let response = fetch_task
            .await
            .expect("fetch task joined")
            .expect("get_tracklist succeeded");
        assert_eq!(response.tracks.len(), 1);
        assert_eq!(response.tracks[0].title, "Track One");
    }

    #[tokio::test]
    async fn blank_or_corrupt_tracklist_cache_refetches_while_valid_empty_cache_hits() {
        let harness = TestHarness::new(Some("TEST_DISCOGS_TOKEN_93"));
        let fake = Arc::new(FakeDiscogsClient::new());
        fake.set_release(
            "100004",
            DiscogsReleaseDetails {
                id: 100004,
                title: "Recovered Album".to_string(),
                tracklist: vec![DiscogsReleaseTrackEntry {
                    position: "A1".to_string(),
                    title: "Recovered Track".to_string(),
                    duration: "3:45".to_string(),
                    track_type: Some("track".to_string()),
                }],
            },
        )
        .expect("register release");

        let song_id = harness.insert_song(
            "dc:100004",
            SourceType::Discogs,
            "Artist",
            "Recovered Album",
        );
        let service = DiscogsTracklistService::new(
            harness.song_store.clone(),
            harness.settings.clone(),
            fake.clone(),
        );

        // Blank cache string triggers a fresh fetch.
        harness
            .song_store
            .set_tracklist_json(&song_id, "   ")
            .expect("seed blank cache");
        let res = service
            .get_tracklist(&song_id)
            .await
            .expect("refetch blank");
        assert_eq!(res.tracks.len(), 1);
        assert_eq!(fake.release_call_count().expect("calls"), 1);

        // Corrupt JSON triggers a fresh fetch and heals the cache.
        harness
            .song_store
            .set_tracklist_json(&song_id, "{corrupt")
            .expect("seed corrupt cache");
        let res2 = service
            .get_tracklist(&song_id)
            .await
            .expect("refetch corrupt");
        assert_eq!(res2.tracks[0].title, "Recovered Track");
        assert_eq!(fake.release_call_count().expect("calls"), 2);

        // Valid empty array "[]" (e.g., from a release with no "track" items) is a cache hit.
        harness
            .song_store
            .set_tracklist_json(&song_id, "[]")
            .expect("seed valid empty cache");
        let res3 = service
            .get_tracklist(&song_id)
            .await
            .expect("cached empty array");
        assert!(res3.tracks.is_empty());
        assert_eq!(fake.release_call_count().expect("calls"), 2);
    }
}
