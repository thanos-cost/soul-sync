//! Programmable in-memory fakes for [`super::SpotifyTokenEndpoint`] and [`super::SpotifyClient`].

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use soulsync_core::secrets::SecretValue;

use super::types::{SpotifyError, SpotifyPlaylistId, SpotifyTokenResponse, SpotifyTrack};
use super::{SpotifyClient, SpotifyFuture, SpotifyTokenEndpoint};

#[derive(Debug, Default)]
struct FakeTokenEndpointState {
    exchange_responses: VecDeque<Result<SpotifyTokenResponse, SpotifyError>>,
    refresh_responses: VecDeque<Result<SpotifyTokenResponse, SpotifyError>>,
    exchange_call_count: usize,
    refresh_call_count: usize,
}

/// Thread-safe programmable test double for [`SpotifyTokenEndpoint`].
///
/// Never stores or logs `client_secret` or raw refresh tokens.
#[derive(Debug, Default)]
pub struct FakeSpotifyTokenEndpoint {
    state: Mutex<FakeTokenEndpointState>,
}

impl FakeSpotifyTokenEndpoint {
    /// Construct an empty fake token endpoint.
    pub fn new() -> Self {
        Self::default()
    }

    /// Queue one result returned by the next [`SpotifyTokenEndpoint::exchange_code`] call.
    pub fn push_exchange_response(
        &self,
        response: Result<SpotifyTokenResponse, SpotifyError>,
    ) -> Result<(), SpotifyError> {
        let mut guard = self.state.lock().map_err(|_| SpotifyError::LockPoisoned)?;
        guard.exchange_responses.push_back(response);
        Ok(())
    }

    /// Queue one result returned by the next [`SpotifyTokenEndpoint::refresh_access_token`] call.
    pub fn push_refresh_response(
        &self,
        response: Result<SpotifyTokenResponse, SpotifyError>,
    ) -> Result<(), SpotifyError> {
        let mut guard = self.state.lock().map_err(|_| SpotifyError::LockPoisoned)?;
        guard.refresh_responses.push_back(response);
        Ok(())
    }

    /// Number of `exchange_code` calls recorded.
    pub fn exchange_call_count(&self) -> Result<usize, SpotifyError> {
        let guard = self.state.lock().map_err(|_| SpotifyError::LockPoisoned)?;
        Ok(guard.exchange_call_count)
    }

    /// Number of `refresh_access_token` calls recorded.
    pub fn refresh_call_count(&self) -> Result<usize, SpotifyError> {
        let guard = self.state.lock().map_err(|_| SpotifyError::LockPoisoned)?;
        Ok(guard.refresh_call_count)
    }
}

impl SpotifyTokenEndpoint for FakeSpotifyTokenEndpoint {
    fn exchange_code<'a>(
        &'a self,
        _client_id: &'a SecretValue,
        _client_secret: &'a SecretValue,
        _code: &'a str,
        _redirect_uri: &'a str,
    ) -> SpotifyFuture<'a, SpotifyTokenResponse> {
        let result = match self.state.lock() {
            Ok(mut guard) => {
                guard.exchange_call_count += 1;
                guard.exchange_responses.pop_front().unwrap_or_else(|| {
                    Err(SpotifyError::InvalidResponse {
                        detail: "FakeSpotifyTokenEndpoint has no queued exchange response"
                            .to_string(),
                    })
                })
            }
            Err(_) => Err(SpotifyError::LockPoisoned),
        };
        Box::pin(async move { result })
    }

    fn refresh_access_token<'a>(
        &'a self,
        _client_id: &'a SecretValue,
        _client_secret: &'a SecretValue,
        _refresh_token: &'a SecretValue,
    ) -> SpotifyFuture<'a, SpotifyTokenResponse> {
        let result = match self.state.lock() {
            Ok(mut guard) => {
                guard.refresh_call_count += 1;
                guard.refresh_responses.pop_front().unwrap_or_else(|| {
                    Err(SpotifyError::InvalidResponse {
                        detail: "FakeSpotifyTokenEndpoint has no queued refresh response"
                            .to_string(),
                    })
                })
            }
            Err(_) => Err(SpotifyError::LockPoisoned),
        };
        Box::pin(async move { result })
    }
}

#[derive(Debug, Default)]
struct FakeSpotifyClientState {
    playlists: HashMap<SpotifyPlaylistId, Vec<SpotifyTrack>>,
    error: Option<SpotifyError>,
    recorded_playlist_ids: Vec<SpotifyPlaylistId>,
}

/// Thread-safe programmable test double for [`SpotifyClient`].
#[derive(Debug, Default)]
pub struct FakeSpotifyClient {
    state: Mutex<FakeSpotifyClientState>,
}

impl FakeSpotifyClient {
    /// Construct an empty fake Spotify client.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register canned tracks returned when `playlist_id` is fetched.
    pub fn set_playlist_tracks(
        &self,
        playlist_id: SpotifyPlaylistId,
        tracks: Vec<SpotifyTrack>,
    ) -> Result<(), SpotifyError> {
        let mut guard = self.state.lock().map_err(|_| SpotifyError::LockPoisoned)?;
        guard.playlists.insert(playlist_id, tracks);
        Ok(())
    }

    /// Force every `get_playlist_tracks` call to fail with `error`.
    pub fn set_error(&self, error: Option<SpotifyError>) -> Result<(), SpotifyError> {
        let mut guard = self.state.lock().map_err(|_| SpotifyError::LockPoisoned)?;
        guard.error = error;
        Ok(())
    }

    /// Return every playlist ID requested in call order.
    pub fn recorded_playlist_ids(&self) -> Result<Vec<SpotifyPlaylistId>, SpotifyError> {
        let guard = self.state.lock().map_err(|_| SpotifyError::LockPoisoned)?;
        Ok(guard.recorded_playlist_ids.clone())
    }
}

impl SpotifyClient for FakeSpotifyClient {
    fn get_playlist_tracks<'a>(
        &'a self,
        playlist_id: &'a SpotifyPlaylistId,
    ) -> SpotifyFuture<'a, Vec<SpotifyTrack>> {
        let result = match self.state.lock() {
            Ok(mut guard) => {
                guard.recorded_playlist_ids.push(playlist_id.clone());
                if let Some(err) = guard.error.clone() {
                    Err(err)
                } else if let Some(tracks) = guard.playlists.get(playlist_id).cloned() {
                    Ok(tracks)
                } else {
                    Err(SpotifyError::PlaylistNotFound {
                        playlist_id: playlist_id.as_str().to_string(),
                    })
                }
            }
            Err(_) => Err(SpotifyError::LockPoisoned),
        };
        Box::pin(async move { result })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spotify::SPOTIFY_OAUTH_SCOPES;

    #[tokio::test]
    async fn fake_token_endpoint_returns_queued_responses_and_counts_calls() {
        let endpoint = FakeSpotifyTokenEndpoint::new();
        let id = SecretValue::new("client-id").expect("non-blank");
        let secret = SecretValue::new("client-secret").expect("non-blank");
        let rt = SecretValue::new("refresh-1").expect("non-blank");

        endpoint
            .push_exchange_response(Ok(SpotifyTokenResponse {
                access_token: SecretValue::new("acc-1").expect("non-blank"),
                token_type: "Bearer".to_string(),
                scope: Some(SPOTIFY_OAUTH_SCOPES.to_string()),
                expires_in_secs: 3600,
                refresh_token: Some(SecretValue::new("rt-1").expect("non-blank")),
            }))
            .expect("push exchange");
        endpoint
            .push_refresh_response(Ok(SpotifyTokenResponse {
                access_token: SecretValue::new("acc-2").expect("non-blank"),
                token_type: "Bearer".to_string(),
                scope: Some(SPOTIFY_OAUTH_SCOPES.to_string()),
                expires_in_secs: 3600,
                refresh_token: None,
            }))
            .expect("push refresh");

        let ex = endpoint
            .exchange_code(&id, &secret, "auth-code", "http://127.0.0.1:8888/callback")
            .await
            .expect("exchange succeeds");
        assert_eq!(ex.access_token.expose(), "acc-1");
        assert_eq!(endpoint.exchange_call_count().expect("count"), 1);

        let rf = endpoint
            .refresh_access_token(&id, &secret, &rt)
            .await
            .expect("refresh succeeds");
        assert_eq!(rf.access_token.expose(), "acc-2");
        assert_eq!(endpoint.refresh_call_count().expect("count"), 1);

        // Empty queue returns typed InvalidResponse error.
        assert!(matches!(
            endpoint.refresh_access_token(&id, &secret, &rt).await,
            Err(SpotifyError::InvalidResponse { .. })
        ));
    }

    #[tokio::test]
    async fn fake_spotify_client_returns_tracks_errors_and_records_ids() {
        let client = FakeSpotifyClient::new();
        let playlist_id = SpotifyPlaylistId::new("37i9dQZF1DXcBWIGoYBM5M").expect("valid id");
        let track = SpotifyTrack {
            id: "1111111111111111111111".to_string(),
            name: "Track One".to_string(),
            artists: vec!["Artist A".to_string()],
        };
        client
            .set_playlist_tracks(playlist_id.clone(), vec![track.clone()])
            .expect("set tracks");

        let got = client
            .get_playlist_tracks(&playlist_id)
            .await
            .expect("fetch tracks");
        assert_eq!(got, vec![track]);
        assert_eq!(
            client.recorded_playlist_ids().expect("recorded"),
            vec![playlist_id.clone()]
        );

        let unknown = SpotifyPlaylistId::new("0000000000000000000002").expect("valid id");
        assert!(matches!(
            client.get_playlist_tracks(&unknown).await,
            Err(SpotifyError::PlaylistNotFound { .. })
        ));

        client
            .set_error(Some(SpotifyError::PlaylistForbidden {
                message: "Forbidden".to_string(),
            }))
            .expect("set error");
        assert!(matches!(
            client.get_playlist_tracks(&playlist_id).await,
            Err(SpotifyError::PlaylistForbidden { .. })
        ));
    }
}
