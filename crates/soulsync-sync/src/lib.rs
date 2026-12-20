//! Sync engine crate for SoulSync.
//!
//! Owns portable, Tauri-free sync engine modules:
//! - Phase 2: [`settings`] and [`status`]
//! - Phase 3: [`migrations`], [`runtime`], [`slskd`], [`songs`], [`search_strategy`], [`sources`],
//!   and [`manual_search`]
//! - Phase 4: [`yt_dlp`], [`title_parser`], [`discogs`], [`spotify`], and Phase 4 extensions to
//!   [`settings`], [`status`], and [`sources`]
//! - Phase 5: [`clock`], [`cancel`], [`pacing`], [`staging`], [`events`], [`logging`],
//!   [`transfers`], [`delivery`], [`pipeline`], and [`scheduler`], plus Phase 5 extensions to
//!   [`settings`] and [`status`]
//! - Phase 6: [`importer`]

pub mod cancel;
pub mod clock;
pub mod delivery;
pub mod discogs;
pub mod events;
mod fault;
pub mod importer;
pub mod logging;
pub mod manual_search;
pub mod migrations;
pub mod pacing;
pub mod pipeline;
pub mod provider_seed;
pub mod runtime;
pub mod scheduler;
pub mod search_strategy;
pub mod settings;
pub mod slskd;
pub mod songs;
pub mod sources;
pub mod spotify;
pub mod staging;
pub mod status;
pub mod title_parser;
pub mod transfers;
pub mod yt_dlp;

pub use cancel::CancelToken;
pub use clock::{Clock, ClockSleep, FakeClock, SystemClock};
pub use delivery::{
    DeliveryBatchOutcome, DeliveryDeps, DeliveryError, DeliveryItemOutcome, DeliveryOutcome,
    DeliveryService, DestFolderRenameCheck, DestFolderRenameRefusal, DestFolderRenameRequest,
    FakeRescanTrigger, FolderRenameApplied, LibraryRescanTrigger, MissingReason, ReconcileOutcome,
    ReplacedFileOutcome, RescanError, RescanFuture,
};
pub use events::{
    CoalescingSyncEventObserver, DownloadsProgressSnapshot, FakeSyncEventObserver,
    IgnoringSyncEventObserver, SyncChange, SyncDomain, SyncEventError, SyncEventFuture,
    SyncEventObserver, DOWNLOADS_PROGRESS_EVENT, SYNC_CHANGED_EVENT,
};
pub use logging::{
    is_engine_log_target, LogInitError, RotatingFileWriter, ENGINE_LOG_BACKUPS,
    ENGINE_LOG_MAX_BYTES, ENGINE_LOG_TARGETS,
};
pub use pipeline::{
    FakePipelineRunner, HeadlineLevel, Pipeline, PipelineDeps, PipelineError, PipelineFuture,
    PipelinePacingConfig, PipelineRunOutcome, PipelineRunStatus, PipelineRunner, PipelineStage,
    PollAndDeliverOutcome, RunTrigger, RunnerCall, RunnerCallKind, StartupPreparation,
};
pub use scheduler::{
    ActivityService, ActivitySnapshot, ChannelPowerSource, FakePowerSource, PipelineRunSummary,
    PipelineStatus, PowerEvent, PowerEventError, PowerEventSender, PowerEventSource, PowerFuture,
    ScheduleTimeZone, Scheduler, SchedulerDeps, SchedulerError, SchedulerExit, SchedulerIntervals,
    ShutdownOutcome, TriggerOutcome,
};
pub use staging::{StagingError, StagingIndex, StagingRoot};
pub use transfers::{
    AttentionItem, DownloadCategory, DownloadCounts, DownloadRow, DownloadsDeps, DownloadsResponse,
    DownloadsService, PollCycleOutcome, TransferEnd, TransferError, TransferState, TransfersDeps,
    TransfersService,
};

pub use discogs::{
    DiscogsClient, DiscogsError, DiscogsTrack, DiscogsTracklistService, FakeDiscogsClient,
    HttpDiscogsClient, HttpDiscogsConfig, TracklistResponse,
};
pub use importer::{
    reset_engine_data, run_import, ImportDeps, ImportError, ImportOptions, ImportReport, ResetDeps,
    ResetEngineDataError, ResetEngineDataReport,
};
pub use manual_search::{ManualSearchError, ManualSearchService};
pub use migrations::{
    sync_migrations, SYNC_MIGRATIONS, SYNC_SCHEMA_V1, SYNC_SCHEMA_V2, SYNC_SCHEMA_V3,
    SYNC_SCHEMA_V4, SYNC_SCOPE,
};
pub use provider_seed::{
    parse_seed_args, seed_provider_secrets, SeedProviderSecretsError, SeedProviderSecretsOptions,
    SeedProviderSecretsReport,
};
pub use runtime::{EngineRuntime, EngineRuntimeConfig, EngineRuntimeError, ShutdownRuntimeOutcome};
pub use search_strategy::{QualityTier, SearchStrategyError};
pub use settings::{
    EngineSettings, EngineSettingsError, EngineSettingsSnapshot, ProviderCredentialsStatus,
    ScheduledTime, SlskdApiKey, SlskdLaunchCredentials, SoulseekAccountStatus,
    SpotifyStoredCredentials,
};
pub use slskd::{
    HttpSlskd, HttpSlskdConfig, InMemorySlskd, PeerUsername, RemoteDirectory, RemotePath, Slskd,
    SlskdError, SlskdFuture, UnavailableReason,
};
pub use songs::{
    MembershipStatus, SearchMode, SongError, SongId, SongLifecycle, SongStatus, SongStore,
    SourcePk, SourceType,
};
pub use sources::{
    DiscogsSource, FakeOEmbedClient, HttpOEmbedClient, OEmbedClient, ProbeError, ProbeSourceInput,
    ProbeSourceResult, SourceConfig, SourceError, SourceProbe, SourceProviders, Sources,
    SpotifySource, TextFileSource, YoutubeSource,
};
pub use spotify::{
    FakeSpotifyClient, FakeSpotifyTokenEndpoint, HttpSpotifyClient, HttpSpotifyConfig,
    HttpSpotifyTokenEndpoint, SpotifyAuth, SpotifyAuthConfig, SpotifyClient, SpotifyError,
    SpotifyPlaylistId, SpotifyTokenEndpoint, SpotifyTrack, StartSpotifyAuthResult,
};
pub use status::{
    EngineError, EngineRunCounts, EngineRunStatus, EngineStatus, EngineStatusError,
    EngineStatusObserver, EngineStatusStore, IgnoringEngineStatusObserver, SlskdHelperState,
};
pub use title_parser::{
    parse_heuristic, AnthropicClient, FakeAnthropicClient, HttpAnthropicClient,
    HttpAnthropicConfig, ParsedTitle, TitleParseInput, TitleParseKind, TitleParser,
    TitleParserError, ANTHROPIC_TITLE_PARSER_MODEL,
};
pub use yt_dlp::{
    FakeYtDlpReleaseSource, FakeYtDlpRunner, FakeYtDlpSmokeCheck, FlatPlaylistEntry,
    GitHubYtDlpReleaseConfig, GitHubYtDlpReleaseSource, ProcessYtDlpRunner, ProcessYtDlpSmokeCheck,
    YtDlpError, YtDlpInstallOutcome, YtDlpManager, YtDlpPaths, YtDlpReleaseSource, YtDlpRunner,
    YtDlpSmokeCheck, YtDlpStatus, YtDlpUpdateError,
};

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn assert_send_sync_static<T: Send + Sync + 'static>() {}

    #[test]
    fn phase_4_services_and_adapters_are_send_sync_static() {
        assert_send_sync_static::<YtDlpManager>();
        assert_send_sync_static::<ProcessYtDlpRunner>();
        assert_send_sync_static::<FakeYtDlpRunner>();
        assert_send_sync_static::<GitHubYtDlpReleaseSource>();
        assert_send_sync_static::<FakeYtDlpReleaseSource>();
        assert_send_sync_static::<ProcessYtDlpSmokeCheck>();
        assert_send_sync_static::<FakeYtDlpSmokeCheck>();
        assert_send_sync_static::<TitleParser>();
        assert_send_sync_static::<HttpAnthropicClient>();
        assert_send_sync_static::<FakeAnthropicClient>();
        assert_send_sync_static::<HttpDiscogsClient>();
        assert_send_sync_static::<FakeDiscogsClient>();
        assert_send_sync_static::<DiscogsTracklistService>();
        assert_send_sync_static::<SpotifyAuth>();
        assert_send_sync_static::<HttpSpotifyTokenEndpoint>();
        assert_send_sync_static::<FakeSpotifyTokenEndpoint>();
        assert_send_sync_static::<HttpSpotifyClient>();
        assert_send_sync_static::<FakeSpotifyClient>();
        assert_send_sync_static::<HttpOEmbedClient>();
        assert_send_sync_static::<FakeOEmbedClient>();
        assert_send_sync_static::<SourceProbe>();
        assert_send_sync_static::<YoutubeSource>();
        assert_send_sync_static::<DiscogsSource>();
        assert_send_sync_static::<SpotifySource>();
        assert_send_sync_static::<SourceProviders>();
        assert_send_sync_static::<Sources>();
    }

    #[test]
    fn phase_5_services_ports_and_fakes_are_send_sync_static() {
        assert_send_sync_static::<SystemClock>();
        assert_send_sync_static::<FakeClock>();
        assert_send_sync_static::<Arc<dyn Clock>>();
        assert_send_sync_static::<CancelToken>();
        assert_send_sync_static::<StagingRoot>();
        assert_send_sync_static::<staging::StagedFile>();
        assert_send_sync_static::<staging::StagedFolder>();
        assert_send_sync_static::<RotatingFileWriter>();
        assert_send_sync_static::<Arc<dyn SyncEventObserver>>();
        assert_send_sync_static::<IgnoringSyncEventObserver>();
        assert_send_sync_static::<CoalescingSyncEventObserver>();
        assert_send_sync_static::<FakeSyncEventObserver>();
        assert_send_sync_static::<StagingIndex>();
        assert_send_sync_static::<TransfersService>();
        assert_send_sync_static::<DownloadsService>();
        assert_send_sync_static::<Arc<dyn LibraryRescanTrigger>>();
        assert_send_sync_static::<FakeRescanTrigger>();
        assert_send_sync_static::<DeliveryService>();
        assert_send_sync_static::<Arc<dyn PipelineRunner>>();
        assert_send_sync_static::<Pipeline>();
        assert_send_sync_static::<FakePipelineRunner>();
        assert_send_sync_static::<Arc<dyn PowerEventSource>>();
        assert_send_sync_static::<ChannelPowerSource>();
        assert_send_sync_static::<PowerEventSender>();
        assert_send_sync_static::<FakePowerSource>();
        assert_send_sync_static::<Scheduler>();
        assert_send_sync_static::<ActivityService>();
    }

    fn assert_send<T: Send>(_value: &T) {}

    #[test]
    fn phase_5_futures_are_send() {
        use soulsync_core::app_db::AppDb;

        let clock: Arc<dyn Clock> = Arc::new(FakeClock::new(chrono::Utc::now()));
        let cancel = CancelToken::new();
        let runner = FakePipelineRunner::new(Arc::clone(&clock));
        assert_send(&runner.run_once(RunTrigger::Manual, &cancel));
        assert_send(&clock.sleep(std::time::Duration::ZERO));
        assert_send(&cancel.cancelled());

        let db = Arc::new(
            AppDb::open_in_memory(&[soulsync_core::core_migrations(), sync_migrations()])
                .expect("open in-memory app db"),
        );
        let lifecycle = SongLifecycle::new(SongStore::new(Arc::clone(&db)));
        let tmp = tempfile::tempdir().expect("tempdir");
        let staging = StagingRoot::open(tmp.path()).expect("staging root");
        let transfers = TransfersService::new(TransfersDeps {
            slskd: Arc::new(InMemorySlskd::new()),
            lifecycle,
            staging: StagingIndex::new(staging, None),
            clock: Arc::clone(&clock),
            events: Arc::new(IgnoringSyncEventObserver),
            poll_interval: pacing::ACTIVE_POLL_INTERVAL,
            search_gate: slskd::SearchGate::new(Arc::clone(&clock)),
        });
        assert_send(&transfers.run_poll_cycle(&cancel));
    }
}
