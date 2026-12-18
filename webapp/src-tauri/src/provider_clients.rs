//! Provider clients for the sync engine (Anthropic, Discogs, Spotify, oEmbed and GitHub
//! Releases), built on first use or when the built-in engine starts, never at launch.
//!
//! Launch wires every Phase 4 service against [`LazyClient`] wrappers. A wrapper builds its HTTP
//! client the first time the engine calls it, or when [`ProviderClients::prepare`] runs at engine
//! start, and keeps the outcome for the life of the app. A client that fails to build returns its
//! own typed `HttpClientBuild` error on every call and is reported through `EngineStatus`, so
//! the window opens and every other provider keeps working.

use std::sync::{Arc, OnceLock};

use soulsync_core::app_db::AppDb;
use soulsync_core::secrets::SecretValue;
use soulsync_sync::discogs::{
    DiscogsClient, DiscogsError, DiscogsFuture, DiscogsReleaseDetails, DiscogsReleasePage,
    DiscogsTracklistService, HttpDiscogsClient,
};
use soulsync_sync::settings::EngineSettings;
use soulsync_sync::songs::{SongLifecycle, SongStore};
use soulsync_sync::sources::{
    DiscogsSource, HttpOEmbedClient, OEmbedClient, OEmbedFuture, OEmbedMetadata, OEmbedProvider,
    ProbeError, SourceProbe, SourceProviders, Sources, SpotifySource, YoutubeSource,
};
use soulsync_sync::spotify::{
    HttpSpotifyClient, HttpSpotifyTokenEndpoint, SpotifyAuth, SpotifyClient, SpotifyError,
    SpotifyFuture, SpotifyPlaylistId, SpotifyTokenEndpoint, SpotifyTokenResponse, SpotifyTrack,
};
use soulsync_sync::status::EngineStatusStore;
use soulsync_sync::title_parser::{
    AnthropicClient, AnthropicFuture, HttpAnthropicClient, ParsedTitle, TitleParseInput,
    TitleParser, TitleParserError, ANTHROPIC_TITLE_PARSER_MODEL,
};
use soulsync_sync::yt_dlp::{
    GitHubYtDlpReleaseSource, ProcessYtDlpRunner, YtDlpManager, YtDlpPaths, YtDlpRelease,
    YtDlpReleaseFuture, YtDlpReleaseSource, YtDlpUpdateError,
};

/// Builds one HTTP client per provider. Each method returns that client's own typed error.
///
/// [`HttpProviderClientFactory`] builds the production clients. Tests pass a factory that fails
/// or counts calls, so no test builds a real client or contacts a provider.
pub trait ProviderClientFactory: Send + Sync {
    fn anthropic(&self) -> Result<Arc<dyn AnthropicClient>, TitleParserError>;
    fn discogs(&self) -> Result<Arc<dyn DiscogsClient>, DiscogsError>;
    fn spotify_token_endpoint(&self) -> Result<Arc<dyn SpotifyTokenEndpoint>, SpotifyError>;
    fn spotify_api(&self, auth: Arc<SpotifyAuth>) -> Result<Arc<dyn SpotifyClient>, SpotifyError>;
    fn oembed(&self) -> Result<Arc<dyn OEmbedClient>, ProbeError>;
    fn yt_dlp_releases(&self) -> Result<Arc<dyn YtDlpReleaseSource>, YtDlpUpdateError>;
}

/// Production [`ProviderClientFactory`] over each client's `default_client`.
#[derive(Debug, Default, Clone, Copy)]
pub struct HttpProviderClientFactory;

impl ProviderClientFactory for HttpProviderClientFactory {
    fn anthropic(&self) -> Result<Arc<dyn AnthropicClient>, TitleParserError> {
        Ok(Arc::new(HttpAnthropicClient::default_client()?))
    }

    fn discogs(&self) -> Result<Arc<dyn DiscogsClient>, DiscogsError> {
        Ok(Arc::new(HttpDiscogsClient::default_client()?))
    }

    fn spotify_token_endpoint(&self) -> Result<Arc<dyn SpotifyTokenEndpoint>, SpotifyError> {
        Ok(Arc::new(HttpSpotifyTokenEndpoint::default_client()?))
    }

    fn spotify_api(&self, auth: Arc<SpotifyAuth>) -> Result<Arc<dyn SpotifyClient>, SpotifyError> {
        Ok(Arc::new(HttpSpotifyClient::default_client(auth)?))
    }

    fn oembed(&self) -> Result<Arc<dyn OEmbedClient>, ProbeError> {
        Ok(Arc::new(HttpOEmbedClient::default_client()?))
    }

    fn yt_dlp_releases(&self) -> Result<Arc<dyn YtDlpReleaseSource>, YtDlpUpdateError> {
        Ok(Arc::new(GitHubYtDlpReleaseSource::default_client()?))
    }
}

type BuildFn<T, E> = Box<dyn Fn() -> Result<Arc<T>, E> + Send + Sync>;

/// One provider client, built on its first call and kept, outcome included, for the life of
/// the app. It implements the provider's client trait, so services take it in place of the
/// HTTP client.
pub struct LazyClient<T: ?Sized, E> {
    build: BuildFn<T, E>,
    built: OnceLock<Result<Arc<T>, E>>,
}

impl<T: ?Sized, E: Clone> LazyClient<T, E> {
    fn new(build: impl Fn() -> Result<Arc<T>, E> + Send + Sync + 'static) -> Self {
        Self {
            build: Box::new(build),
            built: OnceLock::new(),
        }
    }

    fn get(&self) -> Result<Arc<T>, E> {
        self.built.get_or_init(|| (self.build)()).clone()
    }
}

impl DiscogsClient for LazyClient<dyn DiscogsClient, DiscogsError> {
    fn get_collection_releases_page<'a>(
        &'a self,
        token: &'a SecretValue,
        username: &'a str,
        page: u32,
    ) -> DiscogsFuture<'a, DiscogsReleasePage> {
        let client = self.get();
        Box::pin(async move {
            client?
                .get_collection_releases_page(token, username, page)
                .await
        })
    }

    fn get_wantlist_releases_page<'a>(
        &'a self,
        token: &'a SecretValue,
        username: &'a str,
        page: u32,
    ) -> DiscogsFuture<'a, DiscogsReleasePage> {
        let client = self.get();
        Box::pin(async move {
            client?
                .get_wantlist_releases_page(token, username, page)
                .await
        })
    }

    fn get_release<'a>(
        &'a self,
        token: &'a SecretValue,
        release_id: &'a str,
    ) -> DiscogsFuture<'a, DiscogsReleaseDetails> {
        let client = self.get();
        Box::pin(async move { client?.get_release(token, release_id).await })
    }
}

impl AnthropicClient for LazyClient<dyn AnthropicClient, TitleParserError> {
    fn parse_title<'a>(
        &'a self,
        api_key: &'a SecretValue,
        input: &'a TitleParseInput,
    ) -> AnthropicFuture<'a, ParsedTitle> {
        let client = self.get();
        Box::pin(async move { client?.parse_title(api_key, input).await })
    }

    /// Reads the built client's model without building one: telemetry never builds a client.
    fn model_id(&self) -> &str {
        match self.built.get() {
            Some(Ok(client)) => client.model_id(),
            _ => ANTHROPIC_TITLE_PARSER_MODEL,
        }
    }
}

impl SpotifyTokenEndpoint for LazyClient<dyn SpotifyTokenEndpoint, SpotifyError> {
    fn exchange_code<'a>(
        &'a self,
        client_id: &'a SecretValue,
        client_secret: &'a SecretValue,
        code: &'a str,
        redirect_uri: &'a str,
    ) -> SpotifyFuture<'a, SpotifyTokenResponse> {
        let client = self.get();
        Box::pin(async move {
            client?
                .exchange_code(client_id, client_secret, code, redirect_uri)
                .await
        })
    }

    fn refresh_access_token<'a>(
        &'a self,
        client_id: &'a SecretValue,
        client_secret: &'a SecretValue,
        refresh_token: &'a SecretValue,
    ) -> SpotifyFuture<'a, SpotifyTokenResponse> {
        let client = self.get();
        Box::pin(async move {
            client?
                .refresh_access_token(client_id, client_secret, refresh_token)
                .await
        })
    }
}

impl SpotifyClient for LazyClient<dyn SpotifyClient, SpotifyError> {
    fn get_playlist_tracks<'a>(
        &'a self,
        playlist_id: &'a SpotifyPlaylistId,
    ) -> SpotifyFuture<'a, Vec<SpotifyTrack>> {
        let client = self.get();
        Box::pin(async move { client?.get_playlist_tracks(playlist_id).await })
    }
}

impl OEmbedClient for LazyClient<dyn OEmbedClient, ProbeError> {
    fn fetch_oembed<'a>(
        &'a self,
        provider: OEmbedProvider,
        target_url: &'a str,
    ) -> OEmbedFuture<'a, OEmbedMetadata> {
        let client = self.get();
        Box::pin(async move { client?.fetch_oembed(provider, target_url).await })
    }
}

impl YtDlpReleaseSource for LazyClient<dyn YtDlpReleaseSource, YtDlpUpdateError> {
    fn fetch_latest_release(&self) -> YtDlpReleaseFuture<'_, YtDlpRelease> {
        let client = self.get();
        Box::pin(async move { client?.fetch_latest_release().await })
    }

    fn download_text<'a>(&'a self, url: &'a str) -> YtDlpReleaseFuture<'a, String> {
        let client = self.get();
        Box::pin(async move { client?.download_text(url).await })
    }

    fn download_to_file<'a>(
        &'a self,
        url: &'a str,
        dest_path: &'a std::path::Path,
    ) -> YtDlpReleaseFuture<'a, u64> {
        let client = self.get();
        Box::pin(async move { client?.download_to_file(url, dest_path).await })
    }
}

/// The lazy provider clients that one app launch shares between its services.
pub struct ProviderClients {
    anthropic: Arc<LazyClient<dyn AnthropicClient, TitleParserError>>,
    discogs: Arc<LazyClient<dyn DiscogsClient, DiscogsError>>,
    spotify_token_endpoint: Arc<LazyClient<dyn SpotifyTokenEndpoint, SpotifyError>>,
    spotify_api: Arc<LazyClient<dyn SpotifyClient, SpotifyError>>,
    oembed: Arc<LazyClient<dyn OEmbedClient, ProbeError>>,
    yt_dlp_releases: Arc<LazyClient<dyn YtDlpReleaseSource, YtDlpUpdateError>>,
}

impl ProviderClients {
    /// Build every client that is not built yet and return the build error text of each client
    /// that failed, in a fixed order. The texts name the provider and hold no secret.
    pub fn prepare(&self) -> Vec<String> {
        let mut failures = Vec::new();
        if let Err(err) = self.anthropic.get() {
            failures.push(err.to_string());
        }
        if let Err(err) = self.discogs.get() {
            failures.push(err.to_string());
        }
        if let Err(err) = self.spotify_token_endpoint.get() {
            failures.push(err.to_string());
        }
        if let Err(err) = self.spotify_api.get() {
            failures.push(err.to_string());
        }
        if let Err(err) = self.oembed.get() {
            failures.push(err.to_string());
        }
        if let Err(err) = self.yt_dlp_releases.get() {
            failures.push(err.to_string());
        }
        failures
    }
}

/// What [`build_provider_services`] needs from the rest of the launch.
pub struct ProviderServiceDeps {
    pub app_db: Arc<AppDb>,
    pub engine_settings: EngineSettings,
    pub engine_status: Arc<EngineStatusStore>,
    pub song_store: SongStore,
    pub song_lifecycle: SongLifecycle,
    pub yt_dlp_paths: YtDlpPaths,
}

/// The Phase 4 services that launch wires, all over [`LazyClient`] wrappers.
pub struct ProviderServices {
    pub clients: Arc<ProviderClients>,
    pub yt_dlp_manager: YtDlpManager,
    pub sources: Sources,
    pub source_probe: SourceProbe,
    pub tracklists: DiscogsTracklistService,
    pub spotify_auth: Arc<SpotifyAuth>,
}

/// Wire the Phase 4 services without building any provider client. Nothing here can fail,
/// makes a request, binds a socket or starts a thread.
pub fn build_provider_services(
    factory: Arc<dyn ProviderClientFactory>,
    deps: ProviderServiceDeps,
) -> ProviderServices {
    let anthropic = {
        let factory = Arc::clone(&factory);
        Arc::new(LazyClient::new(move || factory.anthropic()))
    };
    let discogs = {
        let factory = Arc::clone(&factory);
        Arc::new(LazyClient::new(move || factory.discogs()))
    };
    let spotify_token_endpoint = {
        let factory = Arc::clone(&factory);
        Arc::new(LazyClient::new(move || factory.spotify_token_endpoint()))
    };
    let spotify_auth = Arc::new(SpotifyAuth::new(
        deps.engine_settings.clone(),
        Arc::clone(&spotify_token_endpoint) as Arc<dyn SpotifyTokenEndpoint>,
    ));
    let spotify_api = {
        let factory = Arc::clone(&factory);
        let auth = Arc::clone(&spotify_auth);
        Arc::new(LazyClient::new(move || {
            factory.spotify_api(Arc::clone(&auth))
        }))
    };
    let oembed = {
        let factory = Arc::clone(&factory);
        Arc::new(LazyClient::new(move || factory.oembed()))
    };
    let yt_dlp_releases = {
        let factory = Arc::clone(&factory);
        Arc::new(LazyClient::new(move || factory.yt_dlp_releases()))
    };

    let yt_dlp_manager = YtDlpManager::new(
        deps.yt_dlp_paths.clone(),
        deps.engine_settings.clone(),
        deps.engine_status,
        Arc::clone(&yt_dlp_releases) as Arc<dyn YtDlpReleaseSource>,
    );
    let title_parser = TitleParser::new(
        deps.engine_settings.clone(),
        Arc::clone(&anthropic) as Arc<dyn AnthropicClient>,
    );
    let oembed_client = Arc::clone(&oembed) as Arc<dyn OEmbedClient>;
    let discogs_client = Arc::clone(&discogs) as Arc<dyn DiscogsClient>;
    let source_providers = SourceProviders {
        youtube: YoutubeSource::new(
            Arc::new(ProcessYtDlpRunner::new(deps.yt_dlp_paths)),
            title_parser.clone(),
            Arc::clone(&oembed_client),
        ),
        discogs: DiscogsSource::new(deps.engine_settings.clone(), Arc::clone(&discogs_client)),
        spotify: SpotifySource::new(
            deps.engine_settings.clone(),
            Arc::clone(&spotify_api) as Arc<dyn SpotifyClient>,
        ),
        title_parser,
    };
    let sources = Sources::with_providers(
        deps.app_db,
        deps.song_store.clone(),
        deps.song_lifecycle,
        source_providers,
    );
    let tracklists =
        DiscogsTracklistService::new(deps.song_store, deps.engine_settings, discogs_client);

    ProviderServices {
        clients: Arc::new(ProviderClients {
            anthropic,
            discogs,
            spotify_token_endpoint,
            spotify_api,
            oembed,
            yt_dlp_releases,
        }),
        yt_dlp_manager,
        sources,
        source_probe: SourceProbe::new(oembed_client),
        tracklists,
        spotify_auth,
    }
}
