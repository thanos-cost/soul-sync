//! Spotify playlist source fetcher (`automator/sources/spotify.py`).
//!
//! Extracts Spotify playlist IDs, verifies Spotify credentials and refresh token presence in
//! [`EngineSettings`], delegates paginated track fetching to [`SpotifyClient`], and emits
//! `sp:<track_id>` track entries for every available track so multi-playlist memberships stay
//! intact.

use std::sync::Arc;

use url::Url;

use crate::settings::EngineSettings;
use crate::songs::{SearchMode, SongId, SourceType};
use crate::spotify::{SpotifyClient, SpotifyPlaylistId};

use super::types::{FetchContext, SourceEntry, SourceError};

fn is_spotify_host(host: &str) -> bool {
    let lower = host.to_ascii_lowercase();
    lower == "spotify.com" || lower.ends_with(".spotify.com")
}

/// Source fetcher for Spotify playlists.
#[derive(Clone)]
pub struct SpotifySource {
    settings: EngineSettings,
    client: Arc<dyn SpotifyClient>,
}

impl SpotifySource {
    /// Construct a [`SpotifySource`] checking credentials in `settings` and fetching via `client`.
    pub fn new(settings: EngineSettings, client: Arc<dyn SpotifyClient>) -> Self {
        Self { settings, client }
    }

    /// Extract a validated 22-character [`SpotifyPlaylistId`] from a Spotify playlist URL,
    /// `spotify:playlist:<id>` URI, or bare 22-character base62 ID (`automator/sources/spotify.py:42-61`).
    pub fn extract_playlist_id(url_or_id: &str) -> Result<SpotifyPlaylistId, SourceError> {
        let trimmed = url_or_id.trim();
        if trimmed.is_empty() {
            return Err(SourceError::Validation(vec![
                "Spotify playlist URL or ID must not be empty".to_string(),
            ]));
        }

        if let Ok(id) = SpotifyPlaylistId::new(trimmed) {
            return Ok(id);
        }

        if let Some(rest) = trimmed.strip_prefix("spotify:") {
            let mut segments = rest.split(':');
            while let Some(seg) = segments.next() {
                if seg == "playlist" {
                    if let Some(candidate) = segments.next() {
                        if segments.next().is_none() {
                            if let Ok(id) = SpotifyPlaylistId::new(candidate) {
                                return Ok(id);
                            }
                        }
                    }
                    break;
                }
            }
            return Err(SourceError::Validation(vec![format!(
                "could not extract a valid 22-character Spotify playlist ID from {trimmed:?}"
            )]));
        }

        if let Ok(parsed) = Url::parse(trimmed) {
            if matches!(parsed.scheme(), "http" | "https")
                && parsed.host_str().is_some_and(is_spotify_host)
            {
                if let Some(mut segments) = parsed.path_segments() {
                    while let Some(seg) = segments.next() {
                        if seg == "playlist" {
                            if let Some(candidate) = segments.next() {
                                if segments.all(|s| s.is_empty()) {
                                    if let Ok(id) = SpotifyPlaylistId::new(candidate) {
                                        return Ok(id);
                                    }
                                }
                            }
                            break;
                        }
                    }
                }
            }
        }

        Err(SourceError::Validation(vec![format!(
            "could not extract a valid 22-character Spotify playlist ID from {trimmed:?}"
        )]))
    }

    /// Fetch all available tracks for `playlist_url`.
    ///
    /// Always emits every track (even if already present in `ctx.known_ids`) so multi-playlist
    /// `source_songs` memberships are recorded. Holds no database lock across network calls.
    pub async fn fetch(
        &self,
        playlist_url: &str,
        _ctx: &FetchContext,
    ) -> Result<Vec<SourceEntry>, SourceError> {
        let playlist_id = Self::extract_playlist_id(playlist_url)?;

        let creds = self.settings.spotify_credentials()?.ok_or_else(|| {
            SourceError::MissingCredentials {
                provider: "Spotify",
                detail: "Spotify Client ID and Client Secret are not configured in Settings"
                    .to_string(),
            }
        })?;
        if creds.refresh_token().is_none() {
            return Err(SourceError::MissingCredentials {
                provider: "Spotify",
                detail: "Spotify account is not connected; connect Spotify in Settings".to_string(),
            });
        }

        let tracks = self.client.get_playlist_tracks(&playlist_id).await?;
        let mut entries = Vec::with_capacity(tracks.len());
        for track in tracks {
            let track_id = track.id.trim();
            let title = track.name.trim();
            if track_id.is_empty() || track_id.contains('\0') || title.is_empty() {
                continue;
            }
            let artist = track
                .artists
                .iter()
                .map(|name| name.trim())
                .filter(|name| !name.is_empty())
                .collect::<Vec<_>>()
                .join(", ");
            let raw_title = if artist.is_empty() {
                title.to_string()
            } else {
                format!("{artist} - {title}")
            };
            let source_id = SongId::new(format!("sp:{track_id}"))?;
            entries.push(SourceEntry {
                source_id,
                source_type: SourceType::Spotify,
                search_mode: SearchMode::Track,
                raw_title,
                artist,
                title: title.to_string(),
                version: None,
            });
        }
        Ok(entries)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use soulsync_core::app_db::AppDb;
    use soulsync_core::core_migrations;
    use soulsync_core::secrets::InMemorySecretStore;
    use soulsync_core::settings::SettingsStore;

    use crate::songs::{SearchMode, SongId, SourceType};
    use crate::spotify::{FakeSpotifyClient, SpotifyError, SpotifyTrack};

    use super::*;

    fn test_settings() -> (Arc<InMemorySecretStore>, EngineSettings) {
        let db =
            Arc::new(AppDb::open_in_memory(&[core_migrations()]).expect("open in-memory app db"));
        let settings_store = SettingsStore::new(db);
        let secrets = Arc::new(InMemorySecretStore::new());
        let engine_settings = EngineSettings::new(settings_store, secrets.clone());
        (secrets, engine_settings)
    }

    #[test]
    fn extract_playlist_id_parses_urls_uris_and_bare_ids_and_rejects_invalid() {
        let expected = "37i9dQZF1DXcBWIGoYBM5M";
        for valid in [
            "37i9dQZF1DXcBWIGoYBM5M",
            "  37i9dQZF1DXcBWIGoYBM5M  ",
            "https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M",
            "https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M?si=abc123&pt=xyz",
            "https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M/",
            "https://open.spotify.com/intl-en/playlist/37i9dQZF1DXcBWIGoYBM5M?si=1",
            "https://open.spotify.com/user/exampleuser/playlist/37i9dQZF1DXcBWIGoYBM5M",
            "spotify:playlist:37i9dQZF1DXcBWIGoYBM5M",
            "spotify:user:exampleuser:playlist:37i9dQZF1DXcBWIGoYBM5M",
        ] {
            let parsed = SpotifySource::extract_playlist_id(valid)
                .unwrap_or_else(|err| panic!("expected valid playlist ID for {valid:?}: {err}"));
            assert_eq!(parsed.as_str(), expected, "input: {valid:?}");
        }

        for invalid in [
            "",
            "   ",
            "short",
            "37i9dQZF1DXcBWIGoYBM5M9",
            "37i9dQZF1DXcBWIGoYBM5!",
            "https://open.spotify.com/track/37i9dQZF1DXcBWIGoYBM5M",
            "https://open.spotify.com/album/37i9dQZF1DXcBWIGoYBM5M",
            "https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M9",
            "https://open.spotify.com/playlist/short",
            "https://example.com/playlist/37i9dQZF1DXcBWIGoYBM5M",
            "spotify:track:37i9dQZF1DXcBWIGoYBM5M",
            "spotify:playlist:short",
        ] {
            assert!(
                matches!(
                    SpotifySource::extract_playlist_id(invalid),
                    Err(SourceError::Validation(_))
                ),
                "expected Validation error for {invalid:?}"
            );
        }
    }

    #[tokio::test]
    async fn fetch_requires_credentials_and_refresh_token() {
        let (_secrets, settings) = test_settings();
        let client = Arc::new(FakeSpotifyClient::new());
        let source = SpotifySource::new(settings.clone(), client.clone());

        // Missing app credentials.
        let err = source
            .fetch(
                "https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M",
                &FetchContext::default(),
            )
            .await
            .expect_err("must fail without app credentials");
        assert!(matches!(
            err,
            SourceError::MissingCredentials {
                provider: "Spotify",
                ..
            }
        ));
        assert!(client.recorded_playlist_ids().expect("recorded").is_empty());

        // App credentials present, refresh token absent.
        settings
            .set_spotify_app_credentials(Some("test-client-id"), Some("test-client-secret"))
            .expect("save app credentials");
        let err = source
            .fetch(
                "https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M",
                &FetchContext::default(),
            )
            .await
            .expect_err("must fail without refresh token");
        assert!(matches!(
            err,
            SourceError::MissingCredentials {
                provider: "Spotify",
                ..
            }
        ));
        assert!(client.recorded_playlist_ids().expect("recorded").is_empty());
    }

    #[tokio::test]
    async fn fetch_emits_all_tracks_including_known_ids_and_maps_client_errors() {
        let (_secrets, settings) = test_settings();
        settings
            .set_spotify_app_credentials(Some("test-client-id"), Some("test-client-secret"))
            .expect("save app credentials");
        settings
            .set_spotify_refresh_token("test-refresh-token")
            .expect("save refresh token");

        let client = Arc::new(FakeSpotifyClient::new());
        let playlist_id = SpotifyPlaylistId::new("37i9dQZF1DXcBWIGoYBM5M").expect("valid id");
        client
            .set_playlist_tracks(
                playlist_id.clone(),
                vec![
                    SpotifyTrack {
                        id: "1111111111111111111111".to_string(),
                        name: "Track One".to_string(),
                        artists: vec!["Artist A".to_string(), "Artist B".to_string()],
                    },
                    SpotifyTrack {
                        id: "1111111111111111111112".to_string(),
                        name: "Solo Title".to_string(),
                        artists: vec![],
                    },
                ],
            )
            .expect("set tracks");

        let source = SpotifySource::new(settings, client.clone());
        let mut known_ids = HashSet::new();
        known_ids.insert(SongId::new("sp:1111111111111111111111").expect("valid song id"));
        let ctx = FetchContext {
            known_ids,
            ..FetchContext::default()
        };

        let entries = source
            .fetch(
                "https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M?si=123",
                &ctx,
            )
            .await
            .expect("fetch succeeds");
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].source_id.as_str(), "sp:1111111111111111111111");
        assert_eq!(entries[0].source_type, SourceType::Spotify);
        assert_eq!(entries[0].search_mode, SearchMode::Track);
        assert_eq!(entries[0].artist, "Artist A, Artist B");
        assert_eq!(entries[0].title, "Track One");
        assert_eq!(entries[0].raw_title, "Artist A, Artist B - Track One");
        assert_eq!(entries[0].version, None);

        assert_eq!(entries[1].source_id.as_str(), "sp:1111111111111111111112");
        assert_eq!(entries[1].artist, "");
        assert_eq!(entries[1].title, "Solo Title");
        assert_eq!(entries[1].raw_title, "Solo Title");
        assert_eq!(entries[1].version, None);

        // Client errors map cleanly into SourceError::Spotify.
        client
            .set_error(Some(SpotifyError::PlaylistForbidden {
                message: "Forbidden".to_string(),
            }))
            .expect("set error");
        let err = source
            .fetch("spotify:playlist:37i9dQZF1DXcBWIGoYBM5M", &ctx)
            .await
            .expect_err("must surface forbidden error");
        assert!(matches!(
            err,
            SourceError::Spotify(SpotifyError::PlaylistForbidden { .. })
        ));
    }
}
