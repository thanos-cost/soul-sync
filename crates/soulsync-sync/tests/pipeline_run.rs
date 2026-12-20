//! `Pipeline` runs from source sync to delivery.
//!
//! The seam: `Pipeline` over `InMemorySlskd` on a `FakeClock`, a temp `AppDb`, a temp dest root
//! with a real sentinel, a temp staging folder, Phase 4 source fetchers behind
//! `Sources::with_providers`, `FakeRescanTrigger` and `FakeSyncEventObserver`. No test sleeps for
//! real time: whenever the run waits on the clock, the test moves the `FakeClock` to the next
//! deadline. Every file a test writes or deletes lives inside the test's own `TempDir`.

use std::fs;
use std::future::Future;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use soulsync_core::app_db::AppDb;
use soulsync_core::app_paths::DestRootPath;
use soulsync_core::core_migrations;
use soulsync_core::dest_sentinel::{adopt_or_create, SentinelOutcome};
use soulsync_core::library_db::LibraryDb;
use soulsync_core::secrets::InMemorySecretStore;
use soulsync_core::settings::SettingsStore;
use soulsync_sync::delivery::{
    DeliveryDeps, DeliveryFaults, DeliveryService, FakeRescanTrigger, PlacementStep,
};
use soulsync_sync::discogs::FakeDiscogsClient;
use soulsync_sync::events::{FakeSyncEventObserver, SyncDomain, SyncEventError};
use soulsync_sync::pacing;
use soulsync_sync::settings::EngineSettings;
use soulsync_sync::slskd::{
    BrowseDirectory, BrowseFile, BrowseResponse, DownloadTransfer, EnqueueFileRequest,
    EnqueueOutcome, InMemorySlskd, PeerUsername, RemoteDirectory, RemotePath, SearchFile,
    SearchGate, SearchId, SearchOptions, SearchResponse, ServerState, Slskd, SlskdCall, SlskdError,
    SlskdFuture, StartedSearch, TransferId, TransferStep, UnavailableReason,
};
use soulsync_sync::songs::{
    AlbumFileStatus, LibraryFileId, MembershipStatus, NewAlbumFile, PipelineRunRecord, SearchMode,
    SongId, SongLifecycle, SongRecord, SongStatus, SongStore, SourcePk,
};
use soulsync_sync::sources::{
    CreateSourceInput, DiscogsSource, FakeOEmbedClient, SourceConfig, SourceProviders, Sources,
    SpotifySource, UpdateSourceInput, YoutubeSource,
};
use soulsync_sync::spotify::FakeSpotifyClient;
use soulsync_sync::status::{
    EngineError, EngineStatus, EngineStatusObserver, EngineStatusStore,
    IgnoringEngineStatusObserver,
};
use soulsync_sync::title_parser::{FakeAnthropicClient, TitleParser};
use soulsync_sync::yt_dlp::{
    FakeYtDlpRunner, FlatPlaylistEntry, YtDlpError, YtDlpFuture, YtDlpRunner,
};
use soulsync_sync::{
    sync_migrations, CancelToken, Clock, DownloadsDeps, DownloadsService, FakeClock, HeadlineLevel,
    Pipeline, PipelineDeps, PipelinePacingConfig, PipelineRunOutcome, PipelineRunStatus,
    PipelineRunner, RunTrigger, StagingIndex, StagingRoot, TransferEnd, TransferState,
    TransfersDeps, TransfersService,
};
use soulsync_test_support::capture_tracing_async;
use tempfile::TempDir;

const PEER: &str = "peer one";
const SIZE: u64 = 1_200_000;
const PLAYLIST: &str = "https://www.youtube.com/playlist?list=PLpipeline";

fn start_time() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-12-08T00:00:00Z")
        .expect("timestamp")
        .with_timezone(&Utc)
}

// ---------------------------------------------------------------------------------------------
// A clock-delayed yt-dlp fetcher: Phase 4's `FakeYtDlpRunner` answers at once, so this wrapper
// adds a wait on the test's `FakeClock` in front of it.
// ---------------------------------------------------------------------------------------------

struct ClockDelayedYtDlp {
    inner: Arc<FakeYtDlpRunner>,
    clock: Arc<dyn Clock>,
    delay: Mutex<Duration>,
}

impl YtDlpRunner for ClockDelayedYtDlp {
    fn fetch_flat_playlist<'a>(
        &'a self,
        playlist_url: &'a str,
    ) -> YtDlpFuture<'a, Vec<FlatPlaylistEntry>> {
        Box::pin(async move {
            let delay = *self.delay.lock().expect("delay lock");
            if !delay.is_zero() {
                self.clock.sleep(delay).await;
            }
            self.inner.fetch_flat_playlist(playlist_url).await
        })
    }
}

// ---------------------------------------------------------------------------------------------
// `InMemorySlskd` with the clock time of every search start recorded, so pacing shows on the
// `FakeClock`.
// ---------------------------------------------------------------------------------------------

type StartSearchHook = Box<dyn Fn(&str) + Send>;
type EnqueueHook = Box<dyn Fn() + Send>;

struct TimedSlskd {
    inner: Arc<InMemorySlskd>,
    clock: Arc<dyn Clock>,
    starts: Mutex<Vec<(DateTime<Utc>, String)>>,
    /// The folder whose files each remove call checks for, and what each call found.
    watched: Mutex<Option<PathBuf>>,
    removes_saw_files: Mutex<Vec<usize>>,
    on_start_search: Mutex<Option<StartSearchHook>>,
    on_enqueue: Mutex<Option<EnqueueHook>>,
}

impl TimedSlskd {
    fn starts(&self) -> Vec<(DateTime<Utc>, String)> {
        self.starts.lock().expect("starts lock").clone()
    }

    /// Record, at the start of every later remove call, how many files `folder` holds.
    fn watch_on_remove(&self, folder: PathBuf) {
        *self.watched.lock().expect("watched lock") = Some(folder);
    }

    fn removes_saw_files(&self) -> Vec<usize> {
        self.removes_saw_files.lock().expect("removes lock").clone()
    }

    fn set_on_start_search(&self, hook: impl Fn(&str) + Send + 'static) {
        *self.on_start_search.lock().expect("hook lock") = Some(Box::new(hook));
    }

    fn set_on_enqueue(&self, hook: impl Fn() + Send + 'static) {
        *self.on_enqueue.lock().expect("hook lock") = Some(Box::new(hook));
    }
}

impl Slskd for TimedSlskd {
    fn server_state(&self) -> SlskdFuture<'_, ServerState> {
        self.inner.server_state()
    }

    fn ensure_ready(&self) -> SlskdFuture<'_, ServerState> {
        self.inner.ensure_ready()
    }

    fn start_search<'a>(
        &'a self,
        query: &'a str,
        options: SearchOptions,
    ) -> SlskdFuture<'a, StartedSearch> {
        Box::pin(async move {
            if let Some(hook) = self.on_start_search.lock().expect("hook lock").as_ref() {
                hook(query);
            }
            let started = self.inner.start_search(query, options).await?;
            self.starts
                .lock()
                .expect("starts lock")
                .push((self.clock.now_utc(), query.to_string()));
            Ok(started)
        })
    }

    fn finish_search<'a>(
        &'a self,
        started: StartedSearch,
        options: SearchOptions,
    ) -> SlskdFuture<'a, Vec<SearchResponse>> {
        self.inner.finish_search(started, options)
    }

    fn search<'a>(
        &'a self,
        query: &'a str,
        options: SearchOptions,
    ) -> SlskdFuture<'a, Vec<SearchResponse>> {
        self.inner.search(query, options)
    }

    fn delete_search<'a>(&'a self, search_id: &'a SearchId) -> SlskdFuture<'a, ()> {
        self.inner.delete_search(search_id)
    }

    fn cleanup_owned_searches(&self) -> SlskdFuture<'_, usize> {
        self.inner.cleanup_owned_searches()
    }

    fn browse<'a>(
        &'a self,
        username: &'a PeerUsername,
        timeout: Duration,
    ) -> SlskdFuture<'a, BrowseResponse> {
        self.inner.browse(username, timeout)
    }

    fn browse_directory<'a>(
        &'a self,
        username: &'a PeerUsername,
        directory: &'a RemoteDirectory,
        timeout: Duration,
    ) -> SlskdFuture<'a, Vec<BrowseFile>> {
        self.inner.browse_directory(username, directory, timeout)
    }

    fn enqueue<'a>(
        &'a self,
        username: &'a PeerUsername,
        files: &'a [EnqueueFileRequest],
    ) -> SlskdFuture<'a, EnqueueOutcome> {
        if let Some(hook) = self.on_enqueue.lock().expect("hook lock").as_ref() {
            hook();
        }
        self.inner.enqueue(username, files)
    }

    fn get_downloads(&self, include_removed: bool) -> SlskdFuture<'_, Vec<DownloadTransfer>> {
        self.inner.get_downloads(include_removed)
    }

    fn count_active_downloads(&self) -> SlskdFuture<'_, usize> {
        self.inner.count_active_downloads()
    }

    fn remove_download<'a>(
        &'a self,
        username: &'a PeerUsername,
        transfer_id: &'a TransferId,
        remove: bool,
    ) -> SlskdFuture<'a, ()> {
        let watched = self.watched.lock().expect("watched lock").clone();
        if let Some(folder) = watched {
            let files = fs::read_dir(folder).map_or(0, |entries| entries.count());
            self.removes_saw_files
                .lock()
                .expect("removes lock")
                .push(files);
        }
        self.inner.remove_download(username, transfer_id, remove)
    }
}

// ---------------------------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------------------------

struct Harness {
    _tmp: TempDir,
    /// The app database, for tests that leave rows as the Phase 6 importer would.
    db: Arc<AppDb>,
    dest: PathBuf,
    downloads: PathBuf,
    incomplete: PathBuf,
    settings: SettingsStore,
    library: LibraryDb,
    store: SongStore,
    lifecycle: SongLifecycle,
    sources: Sources,
    status: Arc<EngineStatusStore>,
    clock: Arc<FakeClock>,
    slskd: Arc<InMemorySlskd>,
    timed: Arc<TimedSlskd>,
    yt_dlp: Arc<FakeYtDlpRunner>,
    yt_delay: Arc<ClockDelayedYtDlp>,
    rescan: Arc<FakeRescanTrigger>,
    events: Arc<FakeSyncEventObserver>,
    faults: DeliveryFaults,
    pipeline: Pipeline,
}

impl Harness {
    fn new() -> Self {
        Self::with_pacing(PipelinePacingConfig::default())
    }

    fn with_pacing(pacing_config: PipelinePacingConfig) -> Self {
        let tmp = tempfile::tempdir().expect("tempdir");
        let root = fs::canonicalize(tmp.path()).expect("canonical tempdir");
        let dest = root.join("vol").join("MUSIC").join("SoulseekSync");
        let downloads = root.join("slskd").join("downloads");
        let incomplete = root.join("slskd").join("incomplete");
        for dir in [&dest, &downloads, &incomplete] {
            fs::create_dir_all(dir).expect("create folder");
        }
        let dest_path = DestRootPath::from_path(dest.clone()).expect("dest root path");
        let sentinel = match adopt_or_create(&dest_path).expect("sentinel") {
            SentinelOutcome::Created(sentinel) | SentinelOutcome::Adopted(sentinel) => sentinel,
        };
        let db = Arc::new(
            AppDb::open_in_memory(&[core_migrations(), sync_migrations()]).expect("open app db"),
        );
        let settings = SettingsStore::new(Arc::clone(&db));
        settings
            .set_dest_root(&dest_path, &sentinel.volume_uuid)
            .expect("dest root setting");

        let clock = Arc::new(FakeClock::new(start_time()));
        let dyn_clock: Arc<dyn Clock> = clock.clone();
        let slskd = Arc::new(InMemorySlskd::with_clock(Arc::clone(&dyn_clock)));
        let timed = Arc::new(TimedSlskd {
            inner: Arc::clone(&slskd),
            clock: Arc::clone(&dyn_clock),
            starts: Mutex::new(Vec::new()),
            watched: Mutex::new(None),
            removes_saw_files: Mutex::new(Vec::new()),
            on_start_search: Mutex::new(None),
            on_enqueue: Mutex::new(None),
        });
        let store = SongStore::new(Arc::clone(&db));
        let lifecycle = SongLifecycle::with_clock(store.clone(), Arc::clone(&dyn_clock));

        let engine_settings = EngineSettings::new(
            SettingsStore::new(Arc::clone(&db)),
            Arc::new(InMemorySecretStore::new()),
        );
        let yt_dlp = Arc::new(FakeYtDlpRunner::new());
        let yt_delay = Arc::new(ClockDelayedYtDlp {
            inner: Arc::clone(&yt_dlp),
            clock: Arc::clone(&dyn_clock),
            delay: Mutex::new(Duration::ZERO),
        });
        let title_parser = TitleParser::new(
            engine_settings.clone(),
            Arc::new(FakeAnthropicClient::new()),
        );
        let providers = SourceProviders {
            youtube: YoutubeSource::new(
                yt_delay.clone(),
                title_parser.clone(),
                Arc::new(FakeOEmbedClient::new()),
            ),
            discogs: DiscogsSource::new(
                engine_settings.clone(),
                Arc::new(FakeDiscogsClient::new()),
            ),
            spotify: SpotifySource::new(engine_settings, Arc::new(FakeSpotifyClient::new())),
            title_parser,
        };
        let sources =
            Sources::with_providers(Arc::clone(&db), store.clone(), lifecycle.clone(), providers);

        let status = Arc::new(EngineStatusStore::new_disabled(Arc::new(
            IgnoringEngineStatusObserver,
        )));
        status
            .set_slskd_state(soulsync_sync::status::SlskdHelperState::Stopped)
            .expect("enable engine status");
        let rescan = Arc::new(FakeRescanTrigger::new(Arc::clone(&dyn_clock)));
        let events = Arc::new(FakeSyncEventObserver::new(Arc::clone(&dyn_clock)));
        let gate = SearchGate::new(Arc::clone(&dyn_clock));
        let staging = StagingIndex::new(
            StagingRoot::open(&downloads).expect("downloads root"),
            Some(StagingRoot::open(&incomplete).expect("incomplete root")),
        );
        let transfers = TransfersService::new(TransfersDeps {
            slskd: timed.clone(),
            lifecycle: lifecycle.clone(),
            staging: staging.clone(),
            clock: Arc::clone(&dyn_clock),
            events: events.clone(),
            poll_interval: pacing::ACTIVE_POLL_INTERVAL,
            search_gate: gate.clone(),
        });
        let faults = DeliveryFaults::new();
        let delivery = DeliveryService::new(DeliveryDeps {
            db: Arc::clone(&db),
            lifecycle: lifecycle.clone(),
            sources: sources.clone(),
            settings: settings.clone(),
            status: Arc::clone(&status),
            staging,
            rescan: rescan.clone(),
            events: events.clone(),
            clock: Arc::clone(&dyn_clock),
        })
        .with_faults(faults.clone());
        let pipeline = Pipeline::new(PipelineDeps {
            slskd: timed.clone(),
            sources: sources.clone(),
            lifecycle: lifecycle.clone(),
            transfers,
            delivery,
            status: Arc::clone(&status),
            events: events.clone(),
            clock: Arc::clone(&dyn_clock),
            pacing: pacing_config,
            search_gate: gate,
        });
        Self {
            _tmp: tmp,
            db: Arc::clone(&db),
            dest,
            downloads,
            incomplete,
            library: LibraryDb::new(Arc::clone(&db)),
            settings,
            store,
            lifecycle,
            sources,
            status,
            clock,
            slskd,
            timed,
            yt_dlp,
            yt_delay,
            rescan,
            events,
            faults,
            pipeline,
        }
    }

    /// Drive `future` to the end, moving the fake clock to the next deadline whenever it waits.
    async fn drive<T: Send + 'static>(
        &self,
        future: impl Future<Output = T> + Send + 'static,
    ) -> T {
        let handle = tokio::spawn(future);
        loop {
            for _ in 0..50 {
                tokio::task::yield_now().await;
                if handle.is_finished() {
                    return handle.await.expect("task panicked");
                }
            }
            if self.clock.pending_waiters() > 0 {
                self.clock.advance_to_next_deadline();
            }
        }
    }

    /// One full run with its log lines.
    async fn run(&self) -> (PipelineRunOutcome, Vec<String>) {
        let pipeline = self.pipeline.clone();
        let (outcome, lines) = self
            .drive(capture_tracing_async(async move {
                pipeline
                    .run_once(RunTrigger::Manual, &CancelToken::new())
                    .await
            }))
            .await;
        (outcome.expect("pipeline run"), lines)
    }

    /// Run with `cancel`, cancelling it the first time the run waits on a clock deadline at
    /// least `marker` away. Every shorter wait is driven through as usual.
    async fn run_cancelled_at(&self, marker: Duration) -> (PipelineRunOutcome, Vec<String>) {
        let cancel = CancelToken::new();
        let pipeline = self.pipeline.clone();
        let token = cancel.clone();
        let handle = tokio::spawn(capture_tracing_async(async move {
            pipeline.run_once(RunTrigger::Scheduled, &token).await
        }));
        let marker = TimeDelta::from_std(marker).expect("marker");
        loop {
            for _ in 0..50 {
                tokio::task::yield_now().await;
                if handle.is_finished() {
                    let (outcome, lines) = handle.await.expect("task panicked");
                    assert!(
                        cancel.is_cancelled(),
                        "the run never reached the marked wait"
                    );
                    return (outcome.expect("pipeline run"), lines);
                }
            }
            match self.clock.next_deadline() {
                Some(deadline)
                    if !cancel.is_cancelled() && deadline - self.clock.now_utc() >= marker =>
                {
                    cancel.cancel();
                }
                Some(_) => {
                    self.clock.advance_to_next_deadline();
                }
                None => {}
            }
        }
    }

    async fn text_source(&self, name: &str, mode: SearchMode, lines: &[&str]) -> SourcePk {
        self.sources
            .create_source_async(CreateSourceInput {
                name: name.to_string(),
                config: SourceConfig::Textfile { mode },
                songs_text: Some(lines.join("\n")),
            })
            .await
            .expect("create text source")
            .id
    }

    async fn youtube_source(&self, name: &str) -> SourcePk {
        self.sources
            .create_source_async(CreateSourceInput {
                name: name.to_string(),
                config: SourceConfig::Youtube {
                    playlist_url: PLAYLIST.to_string(),
                },
                songs_text: None,
            })
            .await
            .expect("create youtube source")
            .id
    }

    fn songs(&self) -> Vec<SongRecord> {
        let mut songs = Vec::new();
        for status in [
            SongStatus::New,
            SongStatus::Searching,
            SongStatus::Queued,
            SongStatus::Downloading,
            SongStatus::Downloaded,
            SongStatus::Delivered,
            SongStatus::NotFound,
            SongStatus::NoMatch,
            SongStatus::UpgradeQueued,
            SongStatus::Upgraded,
        ] {
            songs.extend(self.store.get_songs_by_status(status).expect("songs"));
        }
        songs
    }

    fn song_titled(&self, title: &str) -> SongRecord {
        self.songs()
            .into_iter()
            .find(|song| song.title == title)
            .unwrap_or_else(|| panic!("song {title} exists"))
    }

    fn runs(&self) -> Vec<PipelineRunRecord> {
        self.store.recent_pipeline_runs(10).expect("pipeline runs")
    }

    /// Offer every `(artist, title, album, extension)` for every search.
    fn offer_tracks(&self, tracks: &[(&str, &str, &str, &str)]) {
        let responses = tracks
            .iter()
            .map(|(artist, title, album, ext)| track_response(PEER, artist, title, album, ext))
            .collect();
        self.slskd
            .set_default_search_responses(responses)
            .expect("search responses");
    }

    /// Finish every active transfer and write its file where slskd would.
    fn finish_transfers(&self) -> Vec<PathBuf> {
        let mut staged = Vec::new();
        for transfer in self.slskd.active_transfers().expect("active transfers") {
            self.slskd
                .drive_transfer(
                    &transfer.id,
                    TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
                )
                .expect("finish transfer");
            staged.push(self.stage(transfer.filename.as_str(), transfer.size));
        }
        staged
    }

    /// Fail slskd's move of the finished `remote` file: the row stays `"Completed, Succeeded"`
    /// with `exception` set and the complete file stays at
    /// `<incomplete>/<username>/<remote folders>/<name>` (`DownloadService.cs:1346-1351`,
    /// `1486-1491`, `1567-1574`).
    fn finish_with_failed_move(&self, transfer: &DownloadTransfer) -> PathBuf {
        self.slskd
            .drive_transfer(
                &transfer.id,
                TransferStep::Fail {
                    end: TransferEnd::Succeeded,
                    exception: "Failed to move file: No space left on device".to_string(),
                },
            )
            .expect("move failed");
        let remote = transfer.filename.as_str();
        let mut path = self.incomplete.join(transfer.username.as_str());
        for part in remote.trim_start_matches(r"@@share\").split('\\') {
            path.push(part);
        }
        fs::create_dir_all(path.parent().expect("parent")).expect("incomplete folder");
        let name = path
            .file_name()
            .expect("name")
            .to_string_lossy()
            .into_owned();
        fs::write(&path, audio_bytes(&name, transfer.size)).expect("complete file");
        written_at(&path, self.clock.now_utc());
        path
    }

    /// Write the file slskd 0.26.2 saves for `remote`: `<downloads>/<parent folder>/<name>`.
    fn stage(&self, remote: &str, size: u64) -> PathBuf {
        let mut parts = remote.rsplit('\\');
        let name = parts.next().expect("file name");
        let folder = parts.next().expect("parent folder");
        let path = self.downloads.join(folder).join(name);
        fs::create_dir_all(path.parent().expect("parent")).expect("staging folder");
        fs::write(&path, audio_bytes(name, size)).expect("staged file");
        written_at(&path, self.clock.now_utc());
        path
    }

    fn membership_file(&self, song: &SongId, source: SourcePk) -> Option<LibraryFileId> {
        self.store
            .get_memberships(song)
            .expect("memberships")
            .into_iter()
            .find(|membership| membership.source_pk == source)
            .and_then(|membership| membership.delivered_file_id)
    }

    fn tag(&self, file_id: LibraryFileId, name: &str) -> i64 {
        let tag = self.library.create_tag(name, None).expect("create tag");
        self.library
            .set_file_tags(&[file_id.get()], &[tag.id], &[])
            .expect("tag file");
        tag.id
    }

    fn tags_of(&self, file_id: LibraryFileId) -> Vec<i64> {
        self.library
            .file_tag_ids()
            .expect("file tags")
            .remove(&file_id.get())
            .unwrap_or_default()
    }
}

fn username(raw: &str) -> PeerUsername {
    PeerUsername::new(raw).expect("username")
}

fn remote_path(raw: &str) -> RemotePath {
    RemotePath::new(raw).expect("remote path")
}

/// Set `path`'s modification time to `at`. slskd writes a download's last bytes as its transfer
/// ends and moves the file with `File.Move`, which keeps that time, so a staged file written by
/// the harness carries the harness clock's time.
fn written_at(path: &Path, at: DateTime<Utc>) {
    fs::File::options()
        .write(true)
        .open(path)
        .expect("open staged file")
        .set_modified(std::time::SystemTime::from(at))
        .expect("set modification time");
}

/// Deterministic bytes for a staged file, different per file name.
fn audio_bytes(name: &str, size: u64) -> Vec<u8> {
    let tag = name.bytes().fold(0u8, u8::wrapping_add);
    let mut bytes = vec![tag; usize::try_from(size).expect("size")];
    bytes[0] = b'A';
    bytes
}

fn track_remote(artist: &str, title: &str, album: &str, ext: &str) -> String {
    format!(r"@@share\Music\{artist}\{album}\{artist} - {title}.{ext}")
}

fn track_response(peer: &str, artist: &str, title: &str, album: &str, ext: &str) -> SearchResponse {
    SearchResponse {
        username: username(peer),
        token: 1,
        has_free_upload_slot: true,
        upload_speed: 1_000_000,
        queue_length: 0,
        files: vec![SearchFile {
            filename: remote_path(&track_remote(artist, title, album, ext)),
            size: SIZE,
            extension: ext.to_string(),
            bit_rate: if ext == "mp3" { Some(320) } else { None },
            bit_depth: None,
            sample_rate: None,
            length: Some(240),
            is_variable_bit_rate: Some(false),
            code: 1,
        }],
        locked_file_count: 0,
    }
}

fn peer_only_response(peer: &str) -> SearchResponse {
    SearchResponse {
        username: username(peer),
        token: 1,
        has_free_upload_slot: true,
        upload_speed: 1_000_000,
        queue_length: 0,
        files: Vec::new(),
        locked_file_count: 0,
    }
}

fn album_browse(artist: &str, album: &str, tracks: usize) -> BrowseResponse {
    BrowseResponse {
        directories: vec![BrowseDirectory {
            name: RemoteDirectory::new(format!(r"@@share\Music\{artist}\{album}"))
                .expect("remote directory"),
            files: (1..=tracks)
                .map(|n| BrowseFile {
                    filename: remote_path(&format!("{n:02} - Track {n}.flac")),
                    size: SIZE,
                    extension: "flac".to_string(),
                    bit_rate: None,
                    bit_depth: Some(16),
                    sample_rate: Some(44_100),
                    length: Some(240),
                    is_variable_bit_rate: None,
                })
                .collect(),
        }],
        locked_directory_count: 0,
    }
}

fn unavailable() -> SlskdError {
    SlskdError::Unavailable {
        reason: UnavailableReason::LoggedOut { server_state: None },
        detail: "slskd is not logged in".to_string(),
    }
}

fn lines_with<'a>(lines: &'a [String], needle: &str) -> Vec<&'a String> {
    lines.iter().filter(|line| line.contains(needle)).collect()
}

/// The `pipeline run error` lines written for `context`.
fn run_errors<'a>(lines: &'a [String], context: &str) -> Vec<&'a String> {
    let field = format!("context={context} ");
    lines
        .iter()
        .filter(|line| line.contains("pipeline run error") && line.contains(&field))
        .collect()
}

fn seconds_since_start(at: DateTime<Utc>) -> i64 {
    (at - start_time()).num_seconds()
}

const BOC: (&str, &str, &str, &str) = ("Boards of Canada", "Roygbiv", "Music Has the Right", "mp3");
const APHEX: (&str, &str, &str, &str) = ("Aphex Twin", "Xtal", "Ambient Works", "mp3");
const BURIAL: (&str, &str, &str, &str) = ("Burial", "Archangel", "Untrue", "mp3");

fn line(track: (&str, &str, &str, &str)) -> String {
    format!("{} - {}", track.0, track.1)
}

// ---------------------------------------------------------------------------------------------
// Full runs
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn three_songs_go_from_search_to_delivery_with_fan_out_and_a_closed_run_row() {
    let h = Harness::new();
    let crate_a = h
        .text_source(
            "Crate A",
            SearchMode::Track,
            &[&line(BOC), &line(APHEX), &line(BURIAL)],
        )
        .await;
    let crate_b = h
        .text_source("Crate B", SearchMode::Track, &[&line(BURIAL)])
        .await;
    h.offer_tracks(&[BOC, APHEX, BURIAL]);

    let (first, lines) = h.run().await;

    assert_eq!(first.status, PipelineRunStatus::Completed);
    assert_eq!(first.counts.downloads_queued, 3);
    assert_eq!(first.counts.delivered, 0);
    assert_eq!(first.headline, "Queued 3 new downloads");
    assert_eq!(first.level, HeadlineLevel::Info);
    for track in [BOC, APHEX, BURIAL] {
        let song = h.song_titled(track.1);
        assert_eq!(song.status, SongStatus::Queued, "{}", track.1);
        assert_eq!(
            song.selected_filename.as_ref().map(RemotePath::as_str),
            Some(track_remote(track.0, track.1, track.2, track.3).as_str())
        );
    }
    assert_eq!(h.slskd.recorded_enqueues().expect("enqueues").len(), 3);
    let run_id = first.run_id;
    assert_eq!(
        lines_with(&lines, "pipeline run started").len(),
        1,
        "{lines:#?}"
    );
    assert!(lines.iter().any(|l| l.contains("pipeline run counts")
        && l.contains(&format!("run_id={run_id}"))
        && l.contains("downloads_queued=3")));
    assert!(lines.iter().any(|l| l.starts_with("INFO")
        && l.contains("pipeline run finished")
        && l.contains("status=completed")
        && l.contains("headline_level=info")));
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:#?}"
    );

    let staged = h.finish_transfers();
    assert_eq!(staged.len(), 3);

    let (second, _) = h.run().await;

    assert_eq!(second.status, PipelineRunStatus::Completed);
    // Three first deliveries and one fan-out of Burial into Crate B.
    assert_eq!(second.counts.delivered, 4);
    for track in [BOC, APHEX, BURIAL] {
        let song = h.song_titled(track.1);
        assert_eq!(song.status, SongStatus::Delivered, "{}", track.1);
        let delivered = h
            .dest
            .join("Crate A")
            .join(format!("{} - {}.mp3", track.0, track.1));
        assert!(delivered.exists(), "{delivered:?}");
    }
    let burial = h.song_titled(BURIAL.1);
    assert!(h
        .dest
        .join("Crate B")
        .join("Burial - Archangel.mp3")
        .exists());
    let memberships = h
        .store
        .get_memberships(&burial.source_id)
        .expect("memberships");
    assert_eq!(memberships.len(), 2);
    assert!(memberships
        .iter()
        .all(|membership| membership.status == MembershipStatus::Delivered));
    let in_a = h
        .membership_file(&burial.source_id, crate_a)
        .expect("crate a file");
    let in_b = h
        .membership_file(&burial.source_id, crate_b)
        .expect("crate b file");
    assert_ne!(in_a, in_b, "the fan-out is its own file");
    for path in staged {
        assert!(!path.exists(), "delivery removes the staged file {path:?}");
    }

    let runs = h.runs();
    assert_eq!(runs.len(), 2);
    assert!(runs
        .iter()
        .all(|run| run.status == PipelineRunStatus::Completed));
    assert_eq!(h.status.snapshot().expect("status").current_run(), None);
    assert!(h
        .events
        .changes()
        .iter()
        .any(|change| change.domains.contains(&SyncDomain::Activity)));
    assert!(h.rescan.requests() > 0);
    assert!(h.slskd.stored_search_ids().expect("stored").is_empty());
}

#[tokio::test]
async fn searches_are_spaced_by_the_gate_and_by_the_no_match_delay_on_the_clock() {
    let h = Harness::new();
    h.text_source(
        "Crate A",
        SearchMode::Track,
        &[&line(BOC), &line(APHEX), &line(BURIAL)],
    )
    .await;
    // Boards of Canada and Burial match on their first query; Aphex Twin finds nothing.
    h.offer_tracks(&[BOC, BURIAL]);

    let (outcome, _) = h.run().await;

    let starts: Vec<(i64, String)> = h
        .timed
        .starts()
        .into_iter()
        .map(|(at, query)| (seconds_since_start(at), query))
        .collect();
    assert_eq!(
        starts,
        vec![
            (5, "Boards of Canada Roygbiv".to_string()),
            // A match adds no delay: the gate's 2 s start gap alone spaces the next search.
            (7, "Aphex Twin Xtal".to_string()),
            // A miss sleeps 2 s before the next query.
            (9, "Aphex Twin - Xtal".to_string()),
            (11, "Burial Archangel".to_string()),
        ]
    );
    // Responses came back, but none named Aphex Twin's track.
    assert_eq!(h.song_titled(APHEX.1).status, SongStatus::NoMatch);
    assert_eq!(outcome.counts.downloads_queued, 2);
}

#[tokio::test]
async fn slow_and_refused_events_and_rescans_never_stop_a_run_or_undo_its_commits() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.events.set_delay(Some(Duration::from_secs(30)));
    h.events.refuse_next_change(SyncEventError::Refused {
        detail: "webview closed".to_string(),
    });
    h.rescan
        .refuse_always(Some(soulsync_sync::delivery::RescanError::Refused {
            detail: "library shutting down".to_string(),
        }));
    h.rescan.set_delay(Some(Duration::from_secs(30)));

    let (first, _) = h.run().await;
    h.finish_transfers();
    let (second, lines) = h.run().await;

    assert_eq!(first.status, PipelineRunStatus::Completed);
    assert_eq!(second.status, PipelineRunStatus::Completed);
    assert_eq!(second.counts.delivered, 1);
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::Delivered);
    assert!(h
        .dest
        .join("Crate A/Boards of Canada - Roygbiv.mp3")
        .exists());
    assert_eq!(h.runs().len(), 2);
    assert!(lines.iter().any(|l| l.contains("pipeline run finished")));
}

// ---------------------------------------------------------------------------------------------
// Sources
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn a_refused_source_fetch_is_logged_and_the_other_sources_still_sync() {
    let h = Harness::new();
    let youtube = h.youtube_source("Mixes").await;
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.yt_dlp
        .set_error(Some(YtDlpError::TimedOut { timeout_secs: 30 }))
        .expect("refuse yt-dlp");

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.status, PipelineRunStatus::Completed);
    // The text source synced after the refused source, and its song was searched.
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::NotFound);
    assert_eq!(h.timed.starts().len(), 2);
    let errors = lines_with(&lines, "pipeline run error");
    assert_eq!(errors.len(), 1, "{lines:#?}");
    assert!(errors[0].starts_with("ERROR"));
    assert!(errors[0].contains("context=sync-source"));
    assert!(errors[0].contains(&format!("source {} (Mixes)", youtube.get())));
    assert_eq!(outcome.level, HeadlineLevel::Error);
}

#[tokio::test]
async fn a_source_that_returns_no_songs_gives_a_warning_headline() {
    let h = Harness::new();
    h.youtube_source("Mixes").await;
    h.yt_dlp
        .set_playlist_entries(PLAYLIST, Vec::new())
        .expect("empty playlist");

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.level, HeadlineLevel::Warning);
    assert_eq!(
        outcome.headline,
        "Mixes returned 0 songs, check configuration"
    );
    assert!(lines
        .iter()
        .any(|l| l.starts_with("WARN") && l.contains("source returned 0 songs")));
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:#?}"
    );
}

#[tokio::test]
async fn a_slow_source_fetch_delays_the_run_on_the_clock_without_stalling_it() {
    let h = Harness::new();
    h.youtube_source("Mixes").await;
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.yt_dlp
        .set_playlist_entries(
            PLAYLIST,
            vec![FlatPlaylistEntry::new(
                "vid_xtal",
                Some("Aphex Twin - Xtal".to_string()),
            )],
        )
        .expect("playlist entries");
    *h.yt_delay.delay.lock().expect("delay lock") = Duration::from_secs(600);
    h.offer_tracks(&[BOC, APHEX]);

    let (outcome, _) = h.run().await;

    assert_eq!(outcome.status, PipelineRunStatus::Completed);
    // The text source's song was added when the source was created; only the video is new.
    assert_eq!(outcome.counts.new_songs, 1);
    assert_eq!(outcome.counts.downloads_queued, 2);
    assert!(outcome.duration >= Duration::from_secs(600));
    // The first search starts only after the slow fetch returned.
    let first_search = h.timed.starts()[0].0;
    assert!(seconds_since_start(first_search) >= 600);
}

// ---------------------------------------------------------------------------------------------
// Queue cap and circuit breaker
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn the_queue_cap_counts_slskd_active_transfers_and_defers_matches_past_it() {
    let h = Harness::new();
    // 999 transfers SoulSync's song table knows nothing about, as an album's files would be.
    let requests: Vec<EnqueueFileRequest> = (0..999)
        .map(|n| EnqueueFileRequest {
            filename: remote_path(&format!(r"@@other\Album\{n:04} - Track.flac")),
            size: NonZeroU64::new(SIZE).expect("size"),
        })
        .collect();
    h.slskd
        .enqueue(&username("other peer"), &requests)
        .await
        .expect("seed transfers");
    h.text_source(
        "Crate A",
        SearchMode::Track,
        &[&line(BOC), &line(APHEX), &line(BURIAL)],
    )
    .await;
    h.offer_tracks(&[BOC, APHEX, BURIAL]);
    assert_eq!(h.store.count_active_queue().expect("db queue"), 0);

    let (outcome, _) = h.run().await;

    assert_eq!(outcome.counts.downloads_queued, 1);
    let boc = h.song_titled(BOC.1);
    assert_eq!(boc.status, SongStatus::Queued);
    for track in [APHEX, BURIAL] {
        let song = h.song_titled(track.1);
        assert_eq!(song.status, SongStatus::New, "{}", track.1);
        assert_eq!(
            song.search_attempts, 1,
            "a deferred match keeps its attempt"
        );
    }
    // The loop kept searching past the cap: one query per matched song.
    assert_eq!(h.timed.starts().len(), 3);
}

#[tokio::test]
async fn three_consecutive_slskd_errors_stop_the_loop_and_restore_every_song() {
    let h = Harness::new();
    let tracks = ["A - One", "B - Two", "C - Three", "D - Four", "E - Five"];
    h.text_source("Crate A", SearchMode::Track, &tracks).await;
    h.slskd
        .refuse_every_call(SlskdCall::StartSearch, Some(unavailable()));

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.status, PipelineRunStatus::Completed);
    assert_eq!(outcome.level, HeadlineLevel::Error);
    assert_eq!(outcome.headline, "Pipeline error, check logs for details");
    assert_eq!(h.slskd.call_count(SlskdCall::StartSearch), 3);
    for song in h.songs() {
        assert_eq!(song.status, SongStatus::New, "{}", song.title);
        assert_eq!(
            song.search_attempts, 0,
            "{}: outage burns no attempt",
            song.title
        );
        assert_eq!(song.last_search_date, None, "{}", song.title);
    }
    let errors = run_errors(&lines, "track-search");
    assert_eq!(errors.len(), 4, "{lines:#?}");
    assert!(errors[3].contains("loop stopped after 3 consecutive slskd errors"));
    // The run still polled transfers and cleaned up after the loop stopped.
    assert!(lines
        .iter()
        .any(|l| l.contains("owned searches cleaned up")));
    assert_eq!(h.runs()[0].status, PipelineRunStatus::Completed);
}

#[tokio::test]
async fn one_refused_search_restores_that_song_and_resets_the_breaker() {
    let h = Harness::new();
    h.text_source(
        "Crate A",
        SearchMode::Track,
        &[&line(BOC), &line(APHEX), &line(BURIAL)],
    )
    .await;
    h.offer_tracks(&[BOC, APHEX, BURIAL]);
    h.slskd
        .refuse_next_call(SlskdCall::StartSearch, unavailable());
    h.slskd.refuse_next_call(
        SlskdCall::Enqueue,
        SlskdError::Rejected {
            status: Some(400),
            detail: "bad request".to_string(),
        },
    );

    let (outcome, lines) = h.run().await;

    // Boards of Canada: the search start was refused. Aphex Twin: the enqueue was refused.
    for track in [BOC, APHEX] {
        let song = h.song_titled(track.1);
        assert_eq!(song.status, SongStatus::New, "{}", track.1);
        assert_eq!(song.search_attempts, 0, "{}", track.1);
    }
    assert_eq!(h.song_titled(BURIAL.1).status, SongStatus::Queued);
    assert_eq!(outcome.counts.downloads_queued, 1);
    assert_eq!(run_errors(&lines, "track-search").len(), 2, "{lines:#?}");
    assert_eq!(
        outcome.headline,
        "Queued 1 new download. 2 songs failed, check logs"
    );
    assert_eq!(outcome.level, HeadlineLevel::Warning);
}

#[tokio::test]
async fn one_song_failure_names_one_song_in_the_headline() {
    let h = Harness::new();
    h.text_source(
        "Crate A",
        SearchMode::Track,
        &[&line(BOC), &line(APHEX), &line(BURIAL)],
    )
    .await;
    h.offer_tracks(&[BOC, APHEX, BURIAL]);
    h.slskd
        .refuse_next_call(SlskdCall::StartSearch, unavailable());

    let (outcome, lines) = h.run().await;

    assert_eq!(run_errors(&lines, "track-search").len(), 1, "{lines:#?}");
    assert_eq!(
        outcome.headline,
        "Queued 2 new downloads. 1 song failed, check logs"
    );
    assert_eq!(outcome.level, HeadlineLevel::Warning);
}

#[tokio::test]
async fn a_run_whose_only_event_is_a_song_failure_names_the_failure_and_not_all_clear() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.slskd
        .refuse_next_call(SlskdCall::StartSearch, unavailable());
    h.run().await;
    h.slskd
        .refuse_next_call(SlskdCall::StartSearch, unavailable());

    let (outcome, lines) = h.run().await;

    assert_eq!(run_errors(&lines, "track-search").len(), 1, "{lines:#?}");
    assert_eq!(outcome.headline, "1 song failed, check logs");
    assert_eq!(outcome.level, HeadlineLevel::Warning);
}

#[tokio::test]
async fn a_track_whose_enqueue_slskd_refused_is_a_song_failure_and_not_a_searched_song() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.slskd.refuse_next_call(
        SlskdCall::Enqueue,
        SlskdError::Rejected {
            status: Some(400),
            detail: "bad request".to_string(),
        },
    );

    let (outcome, lines) = h.run().await;

    assert_eq!(run_errors(&lines, "track-search").len(), 1, "{lines:#?}");
    assert_eq!(outcome.headline, "1 song failed, check logs");
    assert_eq!(outcome.level, HeadlineLevel::Warning);
}

#[tokio::test]
async fn a_song_failure_follows_a_none_found_headline_with_one_song_in_each_count() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC), &line(APHEX)])
        .await;
    h.slskd
        .refuse_next_call(SlskdCall::StartSearch, unavailable());

    let (outcome, lines) = h.run().await;

    assert_eq!(run_errors(&lines, "track-search").len(), 1, "{lines:#?}");
    assert_eq!(
        outcome.headline,
        "Searched 1 song, none found on Soulseek. 1 song failed, check logs"
    );
    assert_eq!(outcome.level, HeadlineLevel::Warning);
}

#[tokio::test]
async fn an_album_run_with_a_transfer_poll_error_keeps_the_error_headline_beside_a_song_failure() {
    let h = albums_harness(1).await;
    h.slskd
        .refuse_next_call(SlskdCall::StartSearch, unavailable());
    h.slskd
        .refuse_every_call(SlskdCall::GetDownloads, Some(unavailable()));

    let (outcome, lines) = h.run().await;

    assert_eq!(run_errors(&lines, "album-search").len(), 1, "{lines:#?}");
    assert_eq!(run_errors(&lines, "transfer-poll").len(), 1, "{lines:#?}");
    assert_eq!(outcome.headline, "Pipeline error, check logs for details");
    assert_eq!(outcome.level, HeadlineLevel::Error);
}

// ---------------------------------------------------------------------------------------------
// Albums
// ---------------------------------------------------------------------------------------------

/// Answer the album search for `artist - album` with `peer`, and that peer's browse with the
/// album folder.
fn offer_album(h: &Harness, peer: &str, artist: &str, album: &str, tracks: usize) {
    h.slskd
        .set_search_responses(format!("{artist} {album}"), vec![peer_only_response(peer)])
        .expect("album search");
    h.slskd
        .set_browse_result(username(peer), Ok(album_browse(artist, album, tracks)))
        .expect("browse");
}

#[tokio::test]
async fn an_album_is_not_found_after_its_tenth_attempt_and_earlier_attempts_go_back_to_new() {
    let h = Harness::new();
    h.text_source(
        "Albums",
        SearchMode::Album,
        &["Autechre - Amber", "Seefeel - Quique"],
    )
    .await;
    let amber_id = format!("song_id={} ", h.song_titled("Amber").source_id);
    let amber_lines = |lines: &[String], needle: &str| -> Vec<String> {
        lines
            .iter()
            .filter(|line| line.contains(needle) && line.contains(&amber_id))
            .cloned()
            .collect()
    };

    for attempt in 1..=9 {
        let (_, lines) = h.run().await;

        let below = amber_lines(&lines, "album not found, below the attempt limit");
        assert_eq!(below.len(), 1, "attempt {attempt}: {lines:#?}");
        assert!(below[0].starts_with("INFO "), "{}", below[0]);
        assert!(
            below[0].contains(&format!("attempts={attempt}")),
            "{}",
            below[0]
        );
        assert!(below[0].contains("limit=10"), "{}", below[0]);
        assert!(below[0].contains("run_id="), "{}", below[0]);
        assert!(amber_lines(&lines, "album not found after the attempt limit").is_empty());
        let amber = h.song_titled("Amber");
        assert_eq!(amber.status, SongStatus::New);
        assert_eq!(amber.search_attempts, attempt);
    }

    let (outcome, lines) = h.run().await;

    let amber = h.song_titled("Amber");
    assert_eq!(amber.status, SongStatus::NotFound);
    assert_eq!(amber.search_attempts, 10);
    let at_limit = amber_lines(&lines, "album not found after the attempt limit");
    assert_eq!(at_limit.len(), 1, "{lines:#?}");
    assert!(at_limit[0].starts_with("WARN "), "{}", at_limit[0]);
    assert!(at_limit[0].contains("attempts=10"), "{}", at_limit[0]);
    assert!(amber_lines(&lines, "below the attempt limit").is_empty());
    let quique = h.song_titled("Quique");
    assert_eq!(quique.status, SongStatus::NotFound);
    assert_eq!(quique.search_attempts, 10);
    assert_eq!(outcome.counts.downloads_queued, 0);
    assert_eq!(outcome.headline, "Searched 2 songs, none found on Soulseek");
}

async fn albums_harness(count: usize) -> Harness {
    let h = Harness::new();
    let lines: Vec<String> = (1..=count)
        .map(|n| format!("Artist {n} - Record {n}"))
        .collect();
    let refs: Vec<&str> = lines.iter().map(String::as_str).collect();
    h.text_source("Albums", SearchMode::Album, &refs).await;
    h
}

#[tokio::test]
async fn an_album_whose_search_slskd_refused_gives_a_warning_headline_beside_a_queued_album() {
    let h = albums_harness(2).await;
    offer_album(&h, PEER, "Artist 2", "Record 2", 2);
    h.slskd
        .refuse_next_call(SlskdCall::StartSearch, unavailable());

    let (outcome, lines) = h.run().await;

    assert_eq!(h.song_titled("Record 1").status, SongStatus::New);
    assert_eq!(h.song_titled("Record 2").status, SongStatus::Downloading);
    assert_eq!(run_errors(&lines, "album-search").len(), 1, "{lines:#?}");
    assert_eq!(
        outcome.headline,
        "Queued 1 new download. 1 song failed, check logs"
    );
    assert_eq!(outcome.level, HeadlineLevel::Warning);
}

#[tokio::test]
async fn an_album_enqueue_slskd_rejected_while_up_is_a_song_failure_without_a_run_error() {
    let h = albums_harness(1).await;
    offer_album(&h, PEER, "Artist 1", "Record 1", 2);
    h.slskd.refuse_next_call(
        SlskdCall::Enqueue,
        SlskdError::Rejected {
            status: Some(400),
            detail: "bad request".to_string(),
        },
    );

    let (outcome, lines) = h.run().await;

    assert_eq!(h.song_titled("Record 1").status, SongStatus::New);
    assert_eq!(
        lines_with(&lines, "album enqueue failed; album goes back to new").len(),
        1,
        "{lines:#?}"
    );
    assert!(run_errors(&lines, "album-search").is_empty(), "{lines:#?}");
    assert_eq!(outcome.headline, "1 song failed, check logs");
    assert_eq!(outcome.level, HeadlineLevel::Warning);
}

#[tokio::test]
async fn the_album_loop_polls_transfers_after_every_tenth_album_that_found_a_folder() {
    let h = albums_harness(11).await;
    for n in 1..=11 {
        offer_album(
            &h,
            &format!("peer {n}"),
            &format!("Artist {n}"),
            &format!("Record {n}"),
            2,
        );
    }

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.counts.downloads_queued, 11, "{lines:#?}");
    // One mid-loop poll after the tenth album, then the run's own poll stage.
    assert_eq!(h.slskd.call_count(SlskdCall::GetDownloads), 2);
    assert_eq!(
        lines_with(&lines, "mid-loop transfer poll finished").len(),
        1
    );
    assert!(h
        .songs()
        .iter()
        .all(|song| song.status == SongStatus::Downloading));
}

#[tokio::test]
async fn the_mid_loop_poll_is_skipped_when_the_tenth_album_found_nothing() {
    let h = albums_harness(10).await;

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.counts.downloads_queued, 0);
    assert_eq!(h.slskd.call_count(SlskdCall::GetDownloads), 1);
    assert!(lines_with(&lines, "mid-loop transfer poll").is_empty());
    let starts: Vec<i64> = h
        .timed
        .starts()
        .into_iter()
        .map(|(at, _)| seconds_since_start(at))
        .collect();
    assert_eq!(starts, (0..10).map(|n| 5 + n * 2).collect::<Vec<_>>());
}

#[tokio::test]
async fn an_album_goes_from_folder_search_to_delivery_in_its_source_folder() {
    let h = Harness::new();
    h.text_source("Albums", SearchMode::Album, &["Autechre - Amber"])
        .await;
    offer_album(&h, PEER, "Autechre", "Amber", 3);

    let (first, _) = h.run().await;
    assert_eq!(first.counts.downloads_queued, 1);
    let amber = h.song_titled("Amber");
    assert_eq!(amber.status, SongStatus::Downloading);
    assert_eq!(
        h.store
            .get_album_files(&amber.source_id)
            .expect("album files")
            .len(),
        3
    );

    let staged = h.finish_transfers();
    assert_eq!(staged.len(), 3);
    let (second, _) = h.run().await;

    assert_eq!(second.status, PipelineRunStatus::Completed);
    assert_eq!(h.song_titled("Amber").status, SongStatus::Delivered);
    assert_eq!(second.counts.delivered, 1);
    let album_dir = h.dest.join("Albums").join("Autechre - Amber");
    for n in 1..=3 {
        let delivered = album_dir.join(format!("{n:02} - Track {n}.flac"));
        assert!(
            delivered.exists(),
            "{delivered:?} in {:?}",
            list_tree(&h.dest)
        );
    }
}

/// Run the album to `downloading`, then finish its transfers: those whose number is in `failed`
/// keep their complete file in `incomplete/` because slskd's move failed.
async fn album_with_failed_moves(failed: &[usize]) -> (Harness, Vec<PathBuf>) {
    let h = Harness::new();
    h.text_source("Albums", SearchMode::Album, &["Autechre - Amber"])
        .await;
    offer_album(&h, PEER, "Autechre", "Amber", 3);
    h.run().await;
    let mut transfers = h.slskd.active_transfers().expect("active transfers");
    transfers.sort_by(|a, b| a.filename.as_str().cmp(b.filename.as_str()));
    let mut staged = Vec::new();
    for (index, transfer) in transfers.iter().enumerate() {
        if failed.contains(&(index + 1)) {
            staged.push(h.finish_with_failed_move(transfer));
        } else {
            h.slskd
                .drive_transfer(
                    &transfer.id,
                    TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
                )
                .expect("finish transfer");
            staged.push(h.stage(transfer.filename.as_str(), transfer.size));
        }
    }
    (h, staged)
}

fn assert_album_delivered_from(h: &Harness, staged: &[PathBuf], lines: &[String]) {
    assert_eq!(
        h.song_titled("Amber").status,
        SongStatus::Delivered,
        "{lines:#?}"
    );
    let album_dir = h.dest.join("Albums").join("Autechre - Amber");
    for n in 1..=3 {
        let name = format!("{n:02} - Track {n}.flac");
        let delivered = fs::read(album_dir.join(&name)).ok();
        assert!(
            delivered == Some(audio_bytes(&name, SIZE)),
            "{name} in {:?}",
            list_tree(&h.dest)
        );
    }
    for path in staged {
        assert!(!path.exists(), "delivery removed {path:?}");
    }
    assert!(
        lines_with(lines, "delivery failed").is_empty(),
        "{lines:#?}"
    );
}

#[tokio::test]
async fn an_album_with_one_file_slskd_could_not_move_is_delivered_whole() {
    let (h, staged) = album_with_failed_moves(&[2]).await;
    assert!(staged[1].starts_with(&h.incomplete));
    let (_, lines) = h.run().await;
    assert_album_delivered_from(&h, &staged, &lines);
}

#[tokio::test]
async fn an_album_whose_every_file_slskd_could_not_move_is_delivered_from_incomplete() {
    let (h, staged) = album_with_failed_moves(&[1, 2, 3]).await;
    let (_, lines) = h.run().await;
    assert_album_delivered_from(&h, &staged, &lines);
}

/// One file of an album staged by hand: its remote path below `@@share\Music\Autechre\Amber`,
/// its size, and whether slskd moved it to `downloads/` or left it in `incomplete/`.
struct AlbumFileSpec {
    remote_rel: &'static str,
    size: u64,
    moved: bool,
}

/// Put "Autechre - Amber" in `downloaded` with `files` staged where slskd 0.26.2 leaves them, as
/// the poller records them: the album folder is the folder of the moved files. Returns each
/// staged path with its bytes.
async fn staged_album(files: &[AlbumFileSpec]) -> (Harness, Vec<(PathBuf, Vec<u8>)>) {
    let h = Harness::new();
    h.text_source("Albums", SearchMode::Album, &["Autechre - Amber"])
        .await;
    let song = h.song_titled("Amber").source_id;
    let peer = username(PEER);
    let rows: Vec<NewAlbumFile> = files
        .iter()
        .map(|file| NewAlbumFile {
            filename: remote_path(&format!(r"Music\Autechre\Amber\{}", file.remote_rel)),
            size: NonZeroU64::new(file.size).expect("size"),
            extension: "flac".to_string(),
        })
        .collect();
    h.lifecycle.begin_search(&song).expect("begin search");
    h.lifecycle
        .mark_downloading_album_from_search(&song, &peer, &rows)
        .expect("downloading");
    let records = h.store.get_album_files(&song).expect("album files");
    let mut staged = Vec::new();
    let mut folder = None;
    for (spec, record) in files.iter().zip(&records) {
        let mut parts: Vec<&str> = spec.remote_rel.split('\\').collect();
        let name = parts.pop().expect("name");
        let path = if spec.moved {
            let leaf = parts.last().copied().unwrap_or("Amber");
            let path = h.downloads.join(leaf).join(name);
            folder.get_or_insert_with(|| h.downloads.join(leaf));
            path
        } else {
            let mut path = h.incomplete.join(PEER).join("Music/Autechre/Amber");
            for part in &parts {
                path.push(part);
            }
            path.join(name)
        };
        let bytes = audio_bytes(name, spec.size);
        fs::create_dir_all(path.parent().expect("parent")).expect("staging folder");
        fs::write(&path, &bytes).expect("staged file");
        h.lifecycle
            .mark_album_file_downloaded(record.id, Some(path.to_str().expect("utf-8")))
            .expect("album file downloaded");
        staged.push((path, bytes));
    }
    let folder = folder.expect("one moved file");
    h.lifecycle
        .mark_downloaded(&song, Some(folder.to_str().expect("utf-8")))
        .expect("downloaded");
    (h, staged)
}

/// Every staged file is still in staging or delivered byte for byte.
fn assert_no_track_lost(h: &Harness, staged: &[(PathBuf, Vec<u8>)]) {
    let delivered: Vec<Vec<u8>> = list_tree(&h.dest)
        .iter()
        .filter_map(|rel| fs::read(h.dest.join(rel)).ok())
        .collect();
    for (path, bytes) in staged {
        assert!(
            path.exists() || delivered.contains(bytes),
            "{path:?} was deleted and never delivered: {:?}",
            list_tree(&h.dest)
        );
    }
}

/// A stale file in the album folder has the name slskd's move would have given an album file it
/// could not move. `FileService.MoveFile` never replaces a file (`FileService.cs:558-574`), so the
/// recorded `incomplete/` file is the download: delivery copies it and keeps the stale file.
#[tokio::test]
async fn a_stale_file_with_the_name_of_an_album_file_slskd_could_not_move_is_kept() {
    let (h, staged) = staged_album(&[
        AlbumFileSpec {
            remote_rel: "01 - Track 1.flac",
            size: 3000,
            moved: true,
        },
        AlbumFileSpec {
            remote_rel: "02 - Track 2.flac",
            size: 3100,
            moved: false,
        },
    ])
    .await;
    let stale = h.downloads.join("Amber").join("02 - Track 2.flac");
    fs::write(&stale, audio_bytes("stale", 900)).expect("stale file");

    let (_, lines) = h.run().await;

    assert_eq!(
        h.song_titled("Amber").status,
        SongStatus::Delivered,
        "{lines:#?}"
    );
    let album = h.dest.join("Albums").join("Autechre - Amber");
    for (path, bytes) in &staged {
        let name = path.file_name().expect("name");
        assert!(
            fs::read(album.join(name)).ok().as_ref() == Some(bytes),
            "{name:?} delivered"
        );
        assert!(!path.exists(), "delivery removed {path:?}");
    }
    assert!(
        fs::read(&stale).ok() == Some(audio_bytes("stale", 900)),
        "delivery kept the stale file"
    );
}

/// Disc 1 moved to `downloads/CD1`, and slskd could not move disc 2's file of the same name.
#[tokio::test]
async fn an_album_file_slskd_could_not_move_never_replaces_a_moved_file_of_the_same_name() {
    let (h, staged) = staged_album(&[
        AlbumFileSpec {
            remote_rel: r"CD1\01 - Track 1.flac",
            size: 3000,
            moved: true,
        },
        AlbumFileSpec {
            remote_rel: r"CD1\02 - Track 2.flac",
            size: 3100,
            moved: true,
        },
        AlbumFileSpec {
            remote_rel: r"CD2\01 - Track 1.flac",
            size: 3200,
            moved: false,
        },
    ])
    .await;

    let (_, lines) = h.run().await;

    assert_no_track_lost(&h, &staged);
    assert!(staged.iter().all(|(path, _)| path.exists()), "staging kept");
    assert_eq!(
        h.song_titled("Amber").status,
        SongStatus::Downloaded,
        "{lines:#?}"
    );
    assert_eq!(
        lines_with(&lines, "album delivery refused, staging kept").len(),
        1
    );
}

/// slskd could not move either disc's file named "01 - Track 1.flac".
#[tokio::test]
async fn two_album_files_slskd_could_not_move_with_one_name_are_never_merged() {
    let (h, staged) = staged_album(&[
        AlbumFileSpec {
            remote_rel: r"CD1\01 - Track 1.flac",
            size: 3000,
            moved: false,
        },
        AlbumFileSpec {
            remote_rel: r"CD1\02 - Track 2.flac",
            size: 3100,
            moved: true,
        },
        AlbumFileSpec {
            remote_rel: r"CD2\01 - Track 1.flac",
            size: 3200,
            moved: false,
        },
    ])
    .await;

    let (_, lines) = h.run().await;

    assert_no_track_lost(&h, &staged);
    assert!(staged.iter().all(|(path, _)| path.exists()), "staging kept");
    assert_eq!(
        h.song_titled("Amber").status,
        SongStatus::Downloaded,
        "{lines:#?}"
    );
    assert_eq!(
        lines_with(&lines, "album delivery refused, staging kept").len(),
        1
    );
}

/// slskd could not move two album files from different remote folders whose last folder and
/// name match, so slskd's move would give both one place in the album folder. Delivery refuses
/// the album and keeps every staged file.
#[tokio::test]
async fn two_album_files_slskd_would_move_to_one_place_are_refused_and_kept() {
    let (h, staged) = staged_album(&[
        AlbumFileSpec {
            remote_rel: r"A\X\01 - Track 1.flac",
            size: 3000,
            moved: false,
        },
        AlbumFileSpec {
            remote_rel: r"B\X\01 - Track 1.flac",
            size: 3200,
            moved: false,
        },
        AlbumFileSpec {
            remote_rel: r"C\X\02 - Track 2.flac",
            size: 3100,
            moved: true,
        },
    ])
    .await;

    let (_, lines) = h.run().await;

    assert!(staged.iter().all(|(path, _)| path.exists()), "staging kept");
    assert_eq!(
        h.song_titled("Amber").status,
        SongStatus::Downloaded,
        "{lines:#?}"
    );
    assert!(!h.dest.join("Albums").exists(), "nothing delivered");
    let refusals = lines_with(&lines, "album delivery refused, staging kept");
    assert_eq!(refusals.len(), 1, "{lines:#?}");
    assert!(
        refusals[0].contains("reason=two album files share one place in the album folder"),
        "{refusals:#?}"
    );
}

/// `FileService.MoveFile` can throw after `File.Move` succeeded: deleting the emptied
/// `incomplete/` folder fails when another file appeared in it (`FileService.cs:586-589`). The
/// row then carries `exception` while the file sits in `downloads/`.
#[tokio::test]
async fn a_download_moved_before_slskd_reported_a_move_error_is_delivered() {
    let h = Harness::new();
    let source = h
        .text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.run().await;
    let transfer = h.slskd.active_transfers().expect("transfers").remove(0);
    h.slskd
        .drive_transfer(
            &transfer.id,
            TransferStep::Fail {
                end: TransferEnd::Succeeded,
                exception: "Failed to move file: Directory not empty".to_string(),
            },
        )
        .expect("move error");
    let staged = h.stage(transfer.filename.as_str(), transfer.size);
    let (_, lines) = h.run().await;
    let song = h.song_titled(BOC.1);
    assert_eq!(song.status, SongStatus::Delivered, "{lines:#?}");
    assert!(h.membership_file(&song.source_id, source).is_some());
    assert!(!staged.exists(), "delivery removed the staged file");
}

// ---------------------------------------------------------------------------------------------
// Songs whose every source was deleted
// ---------------------------------------------------------------------------------------------

/// The partial file slskd keeps for an unfinished transfer:
/// `<incomplete>/<username>/<remote folders>/<name>` (`DownloadService.cs:1346-1351`).
fn write_partial(h: &Harness, transfer: &DownloadTransfer) -> PathBuf {
    let mut path = h.incomplete.join(transfer.username.as_str());
    for part in transfer
        .filename
        .as_str()
        .trim_start_matches(r"@@share\")
        .split('\\')
    {
        path.push(part);
    }
    fs::create_dir_all(path.parent().expect("parent")).expect("incomplete folder");
    fs::write(&path, b"partial").expect("partial file");
    path
}

#[tokio::test]
async fn a_song_whose_source_was_deleted_is_not_searched_again_when_its_transfer_fails() {
    let h = Harness::new();
    let source = h
        .text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.run().await;
    let transfer = h.slskd.active_transfers().expect("transfers").remove(0);
    let partial = write_partial(&h, &transfer);
    h.sources.delete_source(source).expect("delete source");
    h.slskd
        .drive_transfer(
            &transfer.id,
            TransferStep::Fail {
                end: TransferEnd::Rejected,
                exception: "File not shared.".to_string(),
            },
        )
        .expect("rejected");
    let searches = h.timed.starts().len();

    let (_, lines) = h.run().await;

    assert_eq!(
        h.timed.starts().len(),
        searches,
        "no alternative-peer search: {lines:#?}"
    );
    assert_eq!(
        h.slskd.recorded_enqueues().expect("enqueues").len(),
        1,
        "no new download"
    );
    let song = h.song_titled(BOC.1);
    assert_eq!(song.status, SongStatus::New, "{lines:#?}");
    assert!(song.local_path.is_none());
    assert!(!partial.exists(), "the partial file left incomplete/");
    assert!(
        list_tree(&h.downloads).is_empty(),
        "{:?}",
        list_tree(&h.downloads)
    );
    assert!(
        list_tree(&h.incomplete).is_empty(),
        "{:?}",
        list_tree(&h.incomplete)
    );
}

#[tokio::test]
async fn a_running_download_stops_when_its_last_source_is_deleted() {
    let h = Harness::new();
    let source = h
        .text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.run().await;
    let transfer = h.slskd.active_transfers().expect("transfers").remove(0);
    h.slskd
        .drive_transfer(
            &transfer.id,
            TransferStep::Progress {
                bytes_transferred: 1_000,
            },
        )
        .expect("progress");
    let partial = write_partial(&h, &transfer);
    h.sources.delete_source(source).expect("delete source");

    let (_, lines) = h.run().await;

    let row = h
        .slskd
        .transfer(&transfer.id)
        .expect("row")
        .expect("listed");
    assert!(row.removed || row.state.contains("Cancelled"), "{row:?}");
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::New, "{lines:#?}");
    assert!(!partial.exists(), "the partial file left incomplete/");
    assert!(
        list_tree(&h.downloads).is_empty(),
        "{:?}",
        list_tree(&h.downloads)
    );
    assert!(
        list_tree(&h.incomplete).is_empty(),
        "{:?}",
        list_tree(&h.incomplete)
    );
    assert_eq!(
        h.slskd.recorded_enqueues().expect("enqueues").len(),
        1,
        "no new download"
    );
}

#[tokio::test]
async fn a_download_that_finished_before_its_last_source_was_deleted_is_kept_and_delivered_once_a_source_holds_it_again(
) {
    let h = Harness::new();
    let source = h
        .text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.run().await;
    // slskd finished the transfer, but no poll has seen it yet.
    let staged = h.finish_transfers();
    let staged_bytes = fs::read(&staged[0]).expect("staged bytes");
    h.sources.delete_source(source).expect("delete source");

    let (_, first) = h.run().await;
    let (_, second) = h.run().await;

    let song = h.song_titled(BOC.1);
    assert_eq!(song.status, SongStatus::Downloaded, "{first:#?}");
    assert_eq!(song.local_path.as_deref(), staged[0].to_str());
    assert_eq!(list_tree(&h.downloads), vec![staged[0].clone()]);
    assert!(list_tree(&h.incomplete).is_empty());
    assert_eq!(
        fs::read(&staged[0]).expect("staged file kept"),
        staged_bytes
    );
    assert_eq!(
        count_in(&[&first, &second], KEPT_WITHOUT_SOURCE),
        1,
        "{first:#?}{second:#?}"
    );

    h.text_source("Crate B", SearchMode::Track, &[&line(BOC)])
        .await;
    let (_, lines) = h.run().await;

    assert_eq!(
        h.song_titled(BOC.1).status,
        SongStatus::Delivered,
        "{lines:#?}"
    );
    let delivered = h.dest.join("Crate B/Boards of Canada - Roygbiv.mp3");
    assert_eq!(fs::read(&delivered).expect("delivered"), staged_bytes);
    assert_no_new_download(&h, &lines);
}

/// The line delivery writes once per song when it keeps a finished download whose song has no
/// source left.
const KEPT_WITHOUT_SOURCE: &str = "finished download kept: every source of the song is deleted";

/// How many runs logged `needle`.
fn count_in(runs: &[&[String]], needle: &str) -> usize {
    runs.iter()
        .map(|lines| lines_with(lines, needle).len())
        .sum()
}

#[tokio::test]
async fn a_finished_download_of_a_deleted_source_is_kept_and_delivered_once_a_source_holds_it_again(
) {
    let h = Harness::new();
    let source = h
        .text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.run().await;
    let staged = h.finish_transfers();
    // The poll recorded the finished file before the source went.
    let song = h.song_titled(BOC.1).source_id;
    h.lifecycle
        .mark_downloaded(&song, Some(staged[0].to_str().expect("utf-8")))
        .expect("downloaded");
    let staged_bytes = fs::read(&staged[0]).expect("staged bytes");
    h.sources.delete_source(source).expect("delete source");
    let searches = h.timed.starts().len();

    let (_, first) = h.run().await;
    let (_, second) = h.run().await;

    assert_eq!(
        h.song_titled(BOC.1).status,
        SongStatus::Downloaded,
        "{second:#?}"
    );
    assert_eq!(list_tree(&h.downloads), vec![staged[0].clone()]);
    assert!(list_tree(&h.incomplete).is_empty());
    assert_eq!(
        fs::read(&staged[0]).expect("staged file kept"),
        staged_bytes
    );
    assert!(list_tree(&h.dest)
        .iter()
        .all(|path| !path.to_string_lossy().ends_with(".mp3")));
    assert_eq!(
        count_in(&[&first, &second], KEPT_WITHOUT_SOURCE),
        1,
        "{first:#?}{second:#?}"
    );
    assert_eq!(
        h.timed.starts().len(),
        searches,
        "no search while no source holds it"
    );

    h.text_source("Crate B", SearchMode::Track, &[&line(BOC)])
        .await;
    let (_, lines) = h.run().await;

    assert_eq!(
        h.song_titled(BOC.1).status,
        SongStatus::Delivered,
        "{lines:#?}"
    );
    let delivered = h.dest.join("Crate B/Boards of Canada - Roygbiv.mp3");
    assert_eq!(fs::read(&delivered).expect("delivered"), staged_bytes);
    assert!(
        list_tree(&h.downloads).is_empty(),
        "delivery removed the staged file"
    );
    assert_no_new_download(&h, &lines);
}

/// The run searched for no pending song and enqueued nothing after the first download. The
/// upgrade search for a delivered MP3 may still run after delivery.
fn assert_no_new_download(h: &Harness, lines: &[String]) {
    assert_eq!(
        lines_with(lines, "no pending track to search").len(),
        1,
        "{lines:#?}"
    );
    assert_eq!(
        lines_with(lines, "no pending album to search").len(),
        1,
        "{lines:#?}"
    );
    assert_eq!(
        h.slskd.recorded_enqueues().expect("enqueues").len(),
        1,
        "no new download"
    );
}

/// Mark every file of the album "Amber" and the album itself downloaded from `staged`, as the
/// poll does once every file finished.
fn mark_album_downloaded(h: &Harness, staged: &[PathBuf]) -> PathBuf {
    let album = h.song_titled("Amber").source_id;
    let files = h.store.get_album_files(&album).expect("album files");
    for (file, path) in files.iter().zip(staged) {
        h.lifecycle
            .mark_album_file_downloaded(file.id, Some(path.to_str().expect("utf-8")))
            .expect("album file downloaded");
    }
    let folder = staged[0].parent().expect("album folder").to_path_buf();
    h.lifecycle
        .mark_downloaded(&album, Some(folder.to_str().expect("utf-8")))
        .expect("album downloaded");
    folder
}

/// The three files of "Autechre - Amber" are in the album folder of the source folder `source`.
fn assert_amber_delivered_to(h: &Harness, source: &str, lines: &[String]) {
    assert_eq!(
        h.song_titled("Amber").status,
        SongStatus::Delivered,
        "{lines:#?}"
    );
    let album_dir = h.dest.join(source).join("Autechre - Amber");
    let expected: Vec<PathBuf> = (1..=3)
        .map(|n| album_dir.join(format!("{n:02} - Track {n}.flac")))
        .collect();
    let mut delivered = list_tree(&h.dest)
        .into_iter()
        .filter(|path| {
            !path
                .file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with('.'))
        })
        .collect::<Vec<_>>();
    delivered.sort();
    assert_eq!(delivered, expected, "{lines:#?}");
    for path in &expected {
        let name = path
            .file_name()
            .expect("name")
            .to_string_lossy()
            .into_owned();
        assert_eq!(fs::read(path).expect("delivered"), audio_bytes(&name, SIZE));
    }
}

fn sorted_tree(root: &Path) -> Vec<PathBuf> {
    let mut found = list_tree(root);
    found.sort();
    found
}

#[tokio::test]
async fn a_finished_album_of_a_deleted_source_is_kept_and_delivered_once_a_source_holds_it_again() {
    let (h, staged) = album_with_failed_moves(&[2]).await;
    mark_album_downloaded(&h, &staged);
    let album = h.song_titled("Amber").source_id;
    let source = h.store.get_memberships(&album).expect("memberships")[0].source_pk;
    h.sources.delete_source(source).expect("delete source");
    let downloads = sorted_tree(&h.downloads);
    let incomplete = sorted_tree(&h.incomplete);
    assert_eq!(downloads.len() + incomplete.len(), 3);

    let (_, first) = h.run().await;
    let (_, second) = h.run().await;

    assert_eq!(
        h.song_titled("Amber").status,
        SongStatus::Downloaded,
        "{second:#?}"
    );
    assert_eq!(sorted_tree(&h.downloads), downloads);
    assert_eq!(sorted_tree(&h.incomplete), incomplete);
    assert!(!h.dest.join("Albums").exists(), "{:?}", list_tree(&h.dest));
    assert_eq!(
        count_in(&[&first, &second], KEPT_WITHOUT_SOURCE),
        1,
        "{first:#?}{second:#?}"
    );

    h.text_source("Albums B", SearchMode::Album, &["Autechre - Amber"])
        .await;
    let (_, lines) = h.run().await;

    assert_amber_delivered_to(&h, "Albums B", &lines);
    assert!(
        list_tree(&h.downloads).is_empty(),
        "{:?}",
        list_tree(&h.downloads)
    );
    assert!(
        list_tree(&h.incomplete).is_empty(),
        "{:?}",
        list_tree(&h.incomplete)
    );
    assert_no_new_download(&h, &lines);
}

#[tokio::test]
async fn a_staged_upgrade_of_a_deleted_source_keeps_its_flac_and_its_mp3_until_a_source_holds_it_again(
) {
    let (h, source, song, mp3_id, _) = delivered_mp3().await;
    let mp3 = h.dest.join("Crate A/Boards of Canada - Roygbiv.mp3");
    h.run().await;
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::UpgradeQueued);
    let staged = h.finish_transfers();
    h.lifecycle
        .mark_upgraded(&song, Some(staged[0].to_str().expect("utf-8")))
        .expect("upgraded");
    let flac_bytes = fs::read(&staged[0]).expect("staged FLAC");
    let mp3_bytes = fs::read(&mp3).expect("delivered MP3");
    h.sources.delete_source(source).expect("delete source");

    let (_, first) = h.run().await;
    let (_, second) = h.run().await;

    assert_eq!(
        h.song_titled(BOC.1).status,
        SongStatus::Upgraded,
        "{second:#?}"
    );
    assert_eq!(list_tree(&h.downloads), vec![staged[0].clone()]);
    assert!(list_tree(&h.incomplete).is_empty());
    assert_eq!(fs::read(&staged[0]).expect("staged FLAC kept"), flac_bytes);
    assert_eq!(fs::read(&mp3).expect("MP3 kept"), mp3_bytes);
    assert_eq!(h.membership_file(&song, source), Some(mp3_id));
    assert_eq!(
        count_in(&[&first, &second], KEPT_WITHOUT_SOURCE),
        1,
        "{first:#?}{second:#?}"
    );

    let crate_b = h
        .text_source("Crate B", SearchMode::Track, &[&line(BOC)])
        .await;
    let (_, lines) = h.run().await;

    assert_eq!(
        h.song_titled(BOC.1).status,
        SongStatus::Delivered,
        "{lines:#?}"
    );
    let flac = h.dest.join("Crate B/Boards of Canada - Roygbiv.flac");
    assert_eq!(fs::read(&flac).expect("FLAC delivered"), flac_bytes);
    assert!(h.membership_file(&song, crate_b).is_some());
    assert!(
        list_tree(&h.downloads).is_empty(),
        "delivery removed the staged FLAC"
    );
    assert_eq!(
        h.slskd.recorded_enqueues().expect("enqueues").len(),
        2,
        "no third download"
    );
}

#[tokio::test]
async fn an_album_download_stops_when_its_last_source_is_deleted() {
    let h = Harness::new();
    let source = h
        .text_source("Albums", SearchMode::Album, &["Autechre - Amber"])
        .await;
    offer_album(&h, PEER, "Autechre", "Amber", 3);
    h.run().await;
    let transfers = h.slskd.active_transfers().expect("transfers");
    let partials: Vec<PathBuf> = transfers.iter().map(|t| write_partial(&h, t)).collect();
    h.sources.delete_source(source).expect("delete source");

    let (_, lines) = h.run().await;

    assert_eq!(h.song_titled("Amber").status, SongStatus::New, "{lines:#?}");
    assert!(h.slskd.active_transfers().expect("transfers").is_empty());
    for partial in partials {
        assert!(!partial.exists(), "{partial:?} left incomplete/");
    }
    assert!(
        list_tree(&h.downloads).is_empty(),
        "{:?}",
        list_tree(&h.downloads)
    );
    assert!(
        list_tree(&h.incomplete).is_empty(),
        "{:?}",
        list_tree(&h.incomplete)
    );
    assert_eq!(
        count_in(&[&lines], ALBUM_KEPT_WITHOUT_SOURCE),
        0,
        "{lines:#?}"
    );
}

#[tokio::test]
async fn an_album_that_finished_before_its_last_source_was_deleted_is_kept_and_delivered_once_a_source_holds_it_again(
) {
    // Every file finished in slskd, one with a failed move, and no poll has seen them yet.
    let (h, staged) = album_with_failed_moves(&[2]).await;
    let album = h.song_titled("Amber").source_id;
    let source = h.store.get_memberships(&album).expect("memberships")[0].source_pk;
    h.sources.delete_source(source).expect("delete source");
    let downloads = sorted_tree(&h.downloads);
    let incomplete = sorted_tree(&h.incomplete);
    assert_eq!((downloads.len(), incomplete.len()), (2, 1));

    let (_, first) = h.run().await;
    let (_, second) = h.run().await;

    assert_eq!(
        h.song_titled("Amber").status,
        SongStatus::Downloaded,
        "{first:#?}"
    );
    assert_eq!(sorted_tree(&h.downloads), downloads);
    assert_eq!(sorted_tree(&h.incomplete), incomplete);
    assert!(!h.dest.join("Albums").exists(), "{:?}", list_tree(&h.dest));
    assert_eq!(
        count_in(&[&first, &second], KEPT_WITHOUT_SOURCE),
        1,
        "{first:#?}{second:#?}"
    );

    h.text_source("Albums B", SearchMode::Album, &["Autechre - Amber"])
        .await;
    let (_, lines) = h.run().await;

    assert_amber_delivered_to(&h, "Albums B", &lines);
    for path in &staged {
        assert!(!path.exists(), "delivery removed {path:?}");
    }
    assert_no_new_download(&h, &lines);
}

#[tokio::test]
async fn a_running_upgrade_stops_and_keeps_its_mp3_when_its_last_source_is_deleted() {
    let (h, source, song, mp3_id, _) = delivered_mp3().await;
    let mp3 = h.dest.join("Crate A/Boards of Canada - Roygbiv.mp3");
    h.run().await;
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::UpgradeQueued);
    let transfer = h.slskd.active_transfers().expect("transfers").remove(0);
    h.slskd
        .drive_transfer(
            &transfer.id,
            TransferStep::Progress {
                bytes_transferred: 1_000,
            },
        )
        .expect("progress");
    let partial = write_partial(&h, &transfer);
    let mp3_bytes = fs::read(&mp3).expect("delivered MP3");
    h.sources.delete_source(source).expect("delete source");

    let (_, lines) = h.run().await;

    let row = h
        .slskd
        .transfer(&transfer.id)
        .expect("row")
        .expect("listed");
    assert!(row.removed || row.state.contains("Cancelled"), "{row:?}");
    assert_eq!(
        h.song_titled(BOC.1).status,
        SongStatus::Delivered,
        "{lines:#?}"
    );
    assert!(!partial.exists(), "the partial FLAC left incomplete/");
    assert!(
        list_tree(&h.downloads).is_empty(),
        "{:?}",
        list_tree(&h.downloads)
    );
    assert!(
        list_tree(&h.incomplete).is_empty(),
        "{:?}",
        list_tree(&h.incomplete)
    );
    assert_eq!(fs::read(&mp3).expect("MP3 kept"), mp3_bytes);
    assert_eq!(h.membership_file(&song, source), Some(mp3_id));
}

/// The line the poller writes once when it stops an album with finished files whose every
/// source is deleted.
const ALBUM_KEPT_WITHOUT_SOURCE: &str =
    "album download stopped, finished album files kept: every source of the album is deleted";

#[tokio::test]
async fn an_album_with_some_files_finished_keeps_them_and_loses_its_partial_files_when_its_last_source_is_deleted(
) {
    let h = Harness::new();
    let source = h
        .text_source("Albums", SearchMode::Album, &["Autechre - Amber"])
        .await;
    offer_album(&h, PEER, "Autechre", "Amber", 3);
    h.run().await;
    let mut transfers = h.slskd.active_transfers().expect("transfers");
    transfers.sort_by(|a, b| a.filename.as_str().cmp(b.filename.as_str()));
    // File 1 finished and a poll recorded it. File 2 finished in slskd, no poll has seen it.
    // File 3 is still downloading.
    for transfer in &transfers[..2] {
        h.slskd
            .drive_transfer(
                &transfer.id,
                TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
            )
            .expect("finish transfer");
    }
    let first_file = h.stage(transfers[0].filename.as_str(), transfers[0].size);
    let album = h.song_titled("Amber").source_id;
    let rows = h.store.get_album_files(&album).expect("album files");
    let row = rows
        .iter()
        .find(|row| row.filename == transfers[0].filename)
        .expect("row of file 1");
    h.lifecycle
        .mark_album_file_downloaded(row.id, Some(first_file.to_str().expect("utf-8")))
        .expect("file 1 downloaded");
    let second_file = h.stage(transfers[1].filename.as_str(), transfers[1].size);
    h.slskd
        .drive_transfer(
            &transfers[2].id,
            TransferStep::Progress {
                bytes_transferred: 1_000,
            },
        )
        .expect("progress");
    let partial = write_partial(&h, &transfers[2]);
    h.sources.delete_source(source).expect("delete source");
    let searches = h.timed.starts().len();

    let (_, first) = h.run().await;
    let (_, second) = h.run().await;

    assert_eq!(
        h.song_titled("Amber").status,
        SongStatus::Downloading,
        "{first:#?}"
    );
    let mut kept = vec![first_file.clone(), second_file.clone()];
    kept.sort();
    assert_eq!(sorted_tree(&h.downloads), kept);
    assert!(
        list_tree(&h.incomplete).is_empty(),
        "{:?}",
        list_tree(&h.incomplete)
    );
    assert!(!partial.exists());
    let row = h
        .slskd
        .transfer(&transfers[2].id)
        .expect("row")
        .expect("listed");
    assert!(row.removed || row.state.contains("Cancelled"), "{row:?}");
    let statuses: Vec<AlbumFileStatus> = h
        .store
        .get_album_files(&album)
        .expect("album files")
        .iter()
        .map(|row| row.status)
        .collect();
    assert_eq!(
        statuses
            .iter()
            .filter(|status| **status == AlbumFileStatus::Downloaded)
            .count(),
        2,
        "{statuses:?}"
    );
    assert!(!h.dest.join("Albums").exists(), "{:?}", list_tree(&h.dest));
    assert_eq!(
        count_in(&[&first, &second], ALBUM_KEPT_WITHOUT_SOURCE),
        1,
        "{first:#?}{second:#?}"
    );
    assert_eq!(
        h.timed.starts().len(),
        searches,
        "no search while no source holds it"
    );

    // A source holds the album again: the two finished files alone are never delivered.
    h.text_source("Albums B", SearchMode::Album, &["Autechre - Amber"])
        .await;
    let (_, lines) = h.run().await;

    assert_eq!(
        h.song_titled("Amber").status,
        SongStatus::Downloading,
        "{lines:#?}"
    );
    assert!(list_tree(&h.dest)
        .iter()
        .all(|path| path.extension().is_none_or(|ext| ext != "flac")));
    assert_eq!(sorted_tree(&h.downloads), kept);
    assert_eq!(
        h.timed.starts().len(),
        searches,
        "no new search: {lines:#?}"
    );
}

// ---------------------------------------------------------------------------------------------
// Songs whose every source is disabled, not deleted
// ---------------------------------------------------------------------------------------------

async fn set_enabled(h: &Harness, source: SourcePk, enabled: bool) {
    h.sources
        .update_source_async(
            source,
            UpdateSourceInput {
                enabled: Some(enabled),
                ..Default::default()
            },
        )
        .await
        .expect("toggle source");
}

#[tokio::test]
async fn a_finished_download_of_a_disabled_source_is_kept_and_delivered_once_it_is_enabled() {
    let h = Harness::new();
    let source = h
        .text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.run().await;
    let staged = h.finish_transfers();
    let song = h.song_titled(BOC.1).source_id;
    h.lifecycle
        .mark_downloaded(&song, Some(staged[0].to_str().expect("utf-8")))
        .expect("downloaded");
    let staged_bytes = fs::read(&staged[0]).expect("staged bytes");
    set_enabled(&h, source, false).await;

    let (_, lines) = h.run().await;

    assert_eq!(
        h.song_titled(BOC.1).status,
        SongStatus::Downloaded,
        "{lines:#?}"
    );
    assert_eq!(
        fs::read(&staged[0]).expect("staged file kept"),
        staged_bytes
    );
    assert!(list_tree(&h.dest)
        .iter()
        .all(|path| !path.to_string_lossy().ends_with(".mp3")));

    set_enabled(&h, source, true).await;
    let (_, lines) = h.run().await;

    assert_eq!(
        h.song_titled(BOC.1).status,
        SongStatus::Delivered,
        "{lines:#?}"
    );
    let delivered = h.dest.join("Crate A/Boards of Canada - Roygbiv.mp3");
    assert_eq!(fs::read(&delivered).expect("delivered"), staged_bytes);
    assert!(!staged[0].exists(), "delivery removed the staged file");
}

#[tokio::test]
async fn a_running_download_of_a_disabled_source_keeps_running_and_is_delivered_once_it_is_enabled()
{
    let h = Harness::new();
    let source = h
        .text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.run().await;
    let transfer = h.slskd.active_transfers().expect("transfers").remove(0);
    h.slskd
        .drive_transfer(
            &transfer.id,
            TransferStep::Progress {
                bytes_transferred: 900_000,
            },
        )
        .expect("progress");
    let partial = write_partial(&h, &transfer);
    set_enabled(&h, source, false).await;
    let searches = h.timed.starts().len();

    let (_, lines) = h.run().await;

    let row = h
        .slskd
        .transfer(&transfer.id)
        .expect("row")
        .expect("listed");
    assert!(!row.removed && !row.state.contains("Cancelled"), "{row:?}");
    assert!(partial.exists(), "the partial file stays in incomplete/");
    assert_eq!(
        h.song_titled(BOC.1).status,
        SongStatus::Queued,
        "{lines:#?}"
    );

    // It finishes while the source is still disabled: kept, not delivered.
    fs::remove_file(&partial).expect("slskd moves the partial file");
    let staged = h.finish_transfers();
    let (_, lines) = h.run().await;
    assert!(
        staged[0].exists(),
        "the finished file stays in staging: {lines:#?}"
    );
    assert!(list_tree(&h.dest)
        .iter()
        .all(|path| !path.to_string_lossy().ends_with(".mp3")));
    assert_eq!(h.timed.starts().len(), searches, "no search while disabled");
    assert_eq!(
        h.slskd.recorded_enqueues().expect("enqueues").len(),
        1,
        "no new download"
    );

    set_enabled(&h, source, true).await;
    let (_, lines) = h.run().await;

    assert_eq!(
        h.song_titled(BOC.1).status,
        SongStatus::Delivered,
        "{lines:#?}"
    );
    assert!(h
        .dest
        .join("Crate A/Boards of Canada - Roygbiv.mp3")
        .exists());
    assert_eq!(
        h.slskd.recorded_enqueues().expect("enqueues").len(),
        1,
        "never downloaded again"
    );
}

#[tokio::test]
async fn a_failed_download_of_a_disabled_source_gets_no_alternative_peer_until_it_is_enabled() {
    let h = Harness::new();
    let source = h
        .text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.run().await;
    let transfer = h.slskd.active_transfers().expect("transfers").remove(0);
    set_enabled(&h, source, false).await;
    h.slskd
        .drive_transfer(
            &transfer.id,
            TransferStep::Fail {
                end: TransferEnd::Rejected,
                exception: "File not shared.".to_string(),
            },
        )
        .expect("rejected");
    let searches = h.timed.starts().len();

    let (_, lines) = h.run().await;

    assert_eq!(
        h.timed.starts().len(),
        searches,
        "no alternative-peer search: {lines:#?}"
    );
    assert_eq!(
        h.slskd.recorded_enqueues().expect("enqueues").len(),
        1,
        "no new download"
    );
    assert_eq!(
        h.song_titled(BOC.1).status,
        SongStatus::Queued,
        "{lines:#?}"
    );
}

#[tokio::test]
async fn a_finished_album_of_a_disabled_source_is_kept_and_delivered_once_it_is_enabled() {
    let (h, staged) = album_with_failed_moves(&[2]).await;
    let album = h.song_titled("Amber").source_id;
    let files = h.store.get_album_files(&album).expect("album files");
    for (file, path) in files.iter().zip(&staged) {
        h.lifecycle
            .mark_album_file_downloaded(file.id, Some(path.to_str().expect("utf-8")))
            .expect("album file downloaded");
    }
    let folder = staged[0].parent().expect("album folder");
    h.lifecycle
        .mark_downloaded(&album, Some(folder.to_str().expect("utf-8")))
        .expect("album downloaded");
    let source = h.store.get_memberships(&album).expect("memberships")[0].source_pk;
    set_enabled(&h, source, false).await;

    let (_, lines) = h.run().await;

    assert_eq!(
        h.song_titled("Amber").status,
        SongStatus::Downloaded,
        "{lines:#?}"
    );
    for path in &staged {
        assert!(path.exists(), "{path:?} stays in staging");
    }
    assert!(!h.dest.join("Albums").exists(), "{:?}", list_tree(&h.dest));

    set_enabled(&h, source, true).await;
    let (_, lines) = h.run().await;

    assert_album_delivered_from(&h, &staged, &lines);
}

#[tokio::test]
async fn an_album_download_of_a_disabled_source_keeps_running() {
    let h = Harness::new();
    let source = h
        .text_source("Albums", SearchMode::Album, &["Autechre - Amber"])
        .await;
    offer_album(&h, PEER, "Autechre", "Amber", 3);
    h.run().await;
    let transfers = h.slskd.active_transfers().expect("transfers");
    let partials: Vec<PathBuf> = transfers.iter().map(|t| write_partial(&h, t)).collect();
    set_enabled(&h, source, false).await;

    let (_, lines) = h.run().await;

    assert_eq!(
        h.song_titled("Amber").status,
        SongStatus::Downloading,
        "{lines:#?}"
    );
    assert_eq!(h.slskd.active_transfers().expect("transfers").len(), 3);
    for partial in partials {
        assert!(partial.exists(), "{partial:?} stays in incomplete/");
    }
}

#[tokio::test]
async fn a_staged_upgrade_of_a_disabled_source_keeps_its_flac_and_its_mp3_until_it_is_enabled() {
    let (h, source, song, mp3_id, _) = delivered_mp3().await;
    let mp3 = h.dest.join("Crate A/Boards of Canada - Roygbiv.mp3");
    let flac = h.dest.join("Crate A/Boards of Canada - Roygbiv.flac");
    h.run().await;
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::UpgradeQueued);
    let staged = h.finish_transfers();
    h.lifecycle
        .mark_upgraded(&song, Some(staged[0].to_str().expect("utf-8")))
        .expect("upgraded");
    set_enabled(&h, source, false).await;

    let (_, lines) = h.run().await;

    assert_eq!(
        h.song_titled(BOC.1).status,
        SongStatus::Upgraded,
        "{lines:#?}"
    );
    assert!(staged[0].exists(), "the staged FLAC stays");
    assert!(mp3.exists() && !flac.exists());
    assert_eq!(h.membership_file(&song, source), Some(mp3_id));

    set_enabled(&h, source, true).await;
    let (_, lines) = h.run().await;

    assert_eq!(
        h.song_titled(BOC.1).status,
        SongStatus::Delivered,
        "{lines:#?}"
    );
    assert!(flac.exists() && !mp3.exists());
    assert!(!staged[0].exists());
}

#[tokio::test]
async fn a_run_with_nothing_to_do_says_all_clear() {
    let h = Harness::new();
    let (outcome, _) = h.run().await;
    assert_eq!(outcome.headline, "All clear, no new songs or downloads");
}

fn list_tree(root: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                found.push(path);
            }
        }
    }
    found
}

// ---------------------------------------------------------------------------------------------
// MP3 to FLAC upgrades
// ---------------------------------------------------------------------------------------------

/// Deliver Boards of Canada as an MP3 into Crate A, tag it, and offer a FLAC from now on.
async fn delivered_mp3() -> (Harness, SourcePk, SongId, LibraryFileId, i64) {
    let h = Harness::new();
    let source = h
        .text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.run().await;
    h.finish_transfers();
    h.run().await;
    let song = h.song_titled(BOC.1).source_id;
    let file_id = h.membership_file(&song, source).expect("delivered file id");
    let tag = h.tag(file_id, "warm-up");
    h.offer_tracks(&[(BOC.0, BOC.1, BOC.2, "flac")]);
    (h, source, song, file_id, tag)
}

#[tokio::test]
async fn an_mp3_is_upgraded_to_flac_keeping_its_custom_tags_and_deleted_only_after_commit() {
    let (h, source, song, _, tag) = delivered_mp3().await;
    let mp3 = h.dest.join("Crate A/Boards of Canada - Roygbiv.mp3");
    let flac = h.dest.join("Crate A/Boards of Canada - Roygbiv.flac");
    assert!(mp3.exists());

    let (third, _) = h.run().await;
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::UpgradeQueued);
    assert_eq!(
        third.counts.downloads_queued, 0,
        "upgrades are not new downloads"
    );
    assert!(mp3.exists(), "queueing an upgrade keeps the MP3");

    h.finish_transfers();
    let (fourth, _) = h.run().await;

    assert_eq!(fourth.status, PipelineRunStatus::Completed);
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::Delivered);
    assert!(flac.exists());
    assert!(
        !mp3.exists(),
        "the replaced MP3 is deleted after the commit"
    );
    let flac_id = h.membership_file(&song, source).expect("flac file id");
    assert_eq!(h.tags_of(flac_id), vec![tag]);
}

#[tokio::test]
async fn a_failed_upgrade_delivery_leaves_the_old_mp3_and_its_tags_in_place() {
    let (h, source, song, mp3_id, tag) = delivered_mp3().await;
    let mp3 = h.dest.join("Crate A/Boards of Canada - Roygbiv.mp3");
    let mp3_bytes = fs::read(&mp3).expect("mp3 bytes");
    h.run().await;
    h.finish_transfers();
    let base = h.faults.calls(PlacementStep::SizeCheck);
    h.faults.fail_on_call(PlacementStep::SizeCheck, base + 1);

    let (fourth, _) = h.run().await;

    assert_eq!(fourth.status, PipelineRunStatus::Completed);
    assert_eq!(fs::read(&mp3).expect("mp3 kept"), mp3_bytes);
    assert!(!h
        .dest
        .join("Crate A/Boards of Canada - Roygbiv.flac")
        .exists());
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::Upgraded);
    assert_eq!(h.membership_file(&song, source), Some(mp3_id));
    assert_eq!(h.tags_of(mp3_id), vec![tag]);

    // The next run retries the upgrade from the kept staging file.
    let (fifth, _) = h.run().await;
    assert_eq!(fifth.counts.delivered, 1);
    assert!(!mp3.exists());
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::Delivered);
}

// ---------------------------------------------------------------------------------------------
// Dest sentinel
// ---------------------------------------------------------------------------------------------

fn break_sentinel(h: &Harness) {
    let dest_path = DestRootPath::from_path(h.dest.clone()).expect("dest root path");
    let other =
        soulsync_core::dest_sentinel::SentinelUuid::parse("00000000-0000-4000-8000-000000000000")
            .expect("uuid");
    h.settings
        .set_dest_root(&dest_path, &other)
        .expect("record another volume");
}

#[tokio::test]
async fn a_mismatched_dest_sentinel_refuses_delivery_and_keeps_every_staging_file() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.run().await;
    let staged = h.finish_transfers();
    let leftover = h.downloads.join("Old Rips").join("unreferenced.mp3");
    fs::create_dir_all(leftover.parent().expect("parent")).expect("leftover folder");
    fs::write(&leftover, b"left by an earlier session").expect("leftover");
    break_sentinel(&h);

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.status, PipelineRunStatus::Completed);
    assert_eq!(outcome.level, HeadlineLevel::Warning);
    assert_eq!(
        outcome.headline,
        "Dest root unavailable, delivery skipped and files kept in staging"
    );
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::Downloaded);
    for path in staged {
        assert!(path.exists(), "{path:?} kept");
    }
    assert!(
        leftover.exists(),
        "a file no staged binding names stays while the dest root is unusable"
    );
    assert!(!h
        .dest
        .join("Crate A")
        .join("Boards of Canada - Roygbiv.mp3")
        .exists());
    let status = h.status.snapshot().expect("status");
    assert!(status
        .errors()
        .iter()
        .any(|err| matches!(err, EngineError::DestUnavailable { .. })));
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:#?}"
    );
    assert!(lines
        .iter()
        .any(|l| l.contains("pipeline run finished") && l.contains("headline_level=warning")));
}

// ---------------------------------------------------------------------------------------------
// Cancellation
// ---------------------------------------------------------------------------------------------

const LONG: Duration = Duration::from_secs(3600);
const MARKER: Duration = Duration::from_secs(1800);

fn assert_interrupted(h: &Harness, outcome: &PipelineRunOutcome, lines: &[String]) {
    assert_eq!(outcome.status, PipelineRunStatus::Interrupted);
    assert_eq!(outcome.level, HeadlineLevel::Warning);
    let run = &h.runs()[0];
    assert_eq!(run.id, outcome.run_id);
    assert_eq!(run.status, PipelineRunStatus::Interrupted);
    assert!(lines.iter().any(|l| l.starts_with("WARN")
        && l.contains("pipeline run finished")
        && l.contains("status=interrupted")));
    assert_eq!(h.status.snapshot().expect("status").current_run(), None);
    assert!(h.slskd.stored_search_ids().expect("stored").is_empty());
    assert!(h.slskd.owned_search_ids().expect("owned").is_empty());
    assert!(h
        .store
        .get_songs_by_status(SongStatus::Searching)
        .expect("searching")
        .is_empty());
}

#[tokio::test]
async fn a_run_cancelled_during_source_sync_stops_before_any_search() {
    let h = Harness::new();
    h.youtube_source("Mixes").await;
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    *h.yt_delay.delay.lock().expect("delay lock") = LONG;

    let (outcome, lines) = h.run_cancelled_at(MARKER).await;

    assert_interrupted(&h, &outcome, &lines);
    assert!(h.timed.starts().is_empty());
}

#[tokio::test]
async fn a_run_cancelled_during_the_upgrade_search_leaves_the_mp3_unchecked() {
    let (h, _, song, _, _) = delivered_mp3().await;
    h.slskd.set_call_delay(SlskdCall::FinishSearch, Some(LONG));

    let (outcome, lines) = h.run_cancelled_at(MARKER).await;

    assert_interrupted(&h, &outcome, &lines);
    let record = h.store.get_song(&song).expect("song").expect("exists");
    assert_eq!(record.status, SongStatus::Delivered);
    assert_eq!(record.last_upgrade_check, None);
}

#[tokio::test]
async fn a_run_cancelled_during_a_track_search_restores_the_song_and_deletes_the_search() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC), &line(APHEX)])
        .await;
    h.offer_tracks(&[BOC, APHEX]);
    h.slskd.set_call_delay(SlskdCall::FinishSearch, Some(LONG));

    let (outcome, lines) = h.run_cancelled_at(MARKER).await;

    assert_interrupted(&h, &outcome, &lines);
    for track in [BOC, APHEX] {
        let song = h.song_titled(track.1);
        assert_eq!(song.status, SongStatus::New, "{}", track.1);
        assert_eq!(song.search_attempts, 0, "{}", track.1);
    }
    assert!(h.slskd.recorded_enqueues().expect("enqueues").is_empty());
}

#[tokio::test]
async fn a_run_cancelled_during_an_album_browse_restores_the_album() {
    let h = Harness::new();
    h.text_source("Albums", SearchMode::Album, &["Autechre - Amber"])
        .await;
    offer_album(&h, PEER, "Autechre", "Amber", 3);
    h.slskd.set_call_delay(SlskdCall::Browse, Some(LONG));

    let (outcome, lines) = h.run_cancelled_at(MARKER).await;

    assert_interrupted(&h, &outcome, &lines);
    let amber = h.song_titled("Amber");
    assert_eq!(amber.status, SongStatus::New);
    assert_eq!(amber.search_attempts, 0);
}

#[tokio::test]
async fn a_run_cancelled_during_the_transfer_poll_delivers_nothing() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.run().await;
    let staged = h.finish_transfers();
    h.slskd.set_call_delay(SlskdCall::GetDownloads, Some(LONG));

    let (outcome, lines) = h.run_cancelled_at(MARKER).await;

    assert_interrupted(&h, &outcome, &lines);
    assert_ne!(h.song_titled(BOC.1).status, SongStatus::Delivered);
    assert!(staged.iter().all(|path| path.exists()));
}

#[tokio::test]
async fn a_run_cancelled_during_delivery_finishes_the_current_song_and_stops() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC), &line(APHEX)])
        .await;
    h.offer_tracks(&[BOC, APHEX]);
    h.run().await;
    h.finish_transfers();
    let cancel = CancelToken::new();
    let token = cancel.clone();
    let base = h.faults.calls(PlacementStep::Copy);
    h.faults
        .before_call(PlacementStep::Copy, base + 1, move |_| token.cancel());
    let pipeline = h.pipeline.clone();
    let run_token = cancel.clone();

    let (outcome, lines) = h
        .drive(capture_tracing_async(async move {
            pipeline.run_once(RunTrigger::Scheduled, &run_token).await
        }))
        .await;
    let outcome = outcome.expect("pipeline run");

    assert_interrupted(&h, &outcome, &lines);
    let delivered = h
        .store
        .get_songs_by_status(SongStatus::Delivered)
        .expect("delivered");
    assert_eq!(
        delivered.len(),
        1,
        "the song being placed finishes, the next waits"
    );
    assert_eq!(
        h.store
            .get_songs_by_status(SongStatus::Downloaded)
            .expect("downloaded")
            .len(),
        1
    );
}

const RUN_WAITS_FOR_LOGIN: &str = "run waits for slskd to log in";
const RUN_LOGGED_IN: &str = "slskd logged in, run searches";
const RUN_SKIPS_SEARCHES: &str =
    "slskd did not log in within the login wait limit, run skips the rest of its searches";
const RUN_LOST_LOGIN: &str = "slskd lost its login during a song's search or enqueue; run waits for the login and does not count the failure";

fn log_out_until(h: &Harness, after: Duration) {
    h.slskd
        .set_server_state(ServerState::disconnected())
        .expect("log out");
    let slskd = Arc::clone(&h.slskd);
    let clock = Arc::clone(&h.clock);
    tokio::spawn(async move {
        clock.sleep(after).await;
        slskd
            .set_server_state(ServerState::logged_in())
            .expect("log in");
    });
}

#[derive(Default)]
struct StageLog(Mutex<Vec<String>>);

impl EngineStatusObserver for StageLog {
    fn changed(&self, status: EngineStatus) {
        let Some(run) = status.current_run() else {
            return;
        };
        let mut stages = self.0.lock().expect("stage log lock");
        if stages.last() != Some(&run.stage) {
            stages.push(run.stage.clone());
        }
    }
}

fn record_stages(h: &Harness) -> Arc<StageLog> {
    let log = Arc::new(StageLog::default());
    h.status.add_observer(log.clone()).expect("add observer");
    log
}

const STAGES_AFTER_LOGIN: [&str; 7] = [
    "Retrying not_found songs...",
    "Searching upgrades...",
    "Searching tracks...",
    "Searching albums...",
    "Checking downloads...",
    "Delivering files...",
    "Cleaning up...",
];

#[tokio::test]
async fn a_run_that_finds_slskd_logged_in_shows_no_waiting_stage() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    let stages = record_stages(&h);

    h.run().await;

    let mut expected = vec!["Starting pipeline...", "Syncing sources..."];
    expected.extend(STAGES_AFTER_LOGIN);
    assert_eq!(*stages.0.lock().expect("stage log lock"), expected);
}

#[tokio::test]
async fn a_run_shows_the_waiting_stage_while_it_waits_for_slskd_to_log_in() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    log_out_until(&h, Duration::from_secs(12));
    let stages = record_stages(&h);

    h.run().await;

    let mut expected = vec![
        "Starting pipeline...",
        "Syncing sources...",
        "Waiting for slskd to log in...",
    ];
    expected.extend(STAGES_AFTER_LOGIN);
    assert_eq!(*stages.0.lock().expect("stage log lock"), expected);
}

#[tokio::test]
async fn a_run_waits_for_slskd_to_log_in_and_then_searches_as_usual() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    log_out_until(&h, Duration::from_secs(12));

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.status, PipelineRunStatus::Completed);
    assert_eq!(outcome.headline, "Queued 1 new download");
    assert_eq!(outcome.level, HeadlineLevel::Info);
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::Queued);
    let starts: Vec<i64> = h
        .timed
        .starts()
        .into_iter()
        .map(|(at, _)| seconds_since_start(at))
        .collect();
    assert_eq!(starts, vec![20], "{lines:#?}");
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:#?}"
    );
    let waits = lines_with(&lines, RUN_WAITS_FOR_LOGIN);
    assert_eq!(waits.len(), 1, "{lines:#?}");
    assert!(waits[0].starts_with("INFO"), "{lines:#?}");
    let logged_in = lines_with(&lines, RUN_LOGGED_IN);
    assert_eq!(logged_in.len(), 1, "{lines:#?}");
    assert!(logged_in[0].starts_with("INFO"), "{lines:#?}");
}

const SEARCHES_SKIPPED: &str = "slskd not logged in to Soulseek, searches skipped";

fn search_state(h: &Harness) -> Vec<(String, SongStatus, i64, Option<String>)> {
    let mut state: Vec<_> = h
        .songs()
        .into_iter()
        .map(|song| {
            (
                song.title,
                song.status,
                song.search_attempts,
                song.last_search_date,
            )
        })
        .collect();
    state.sort();
    state
}

fn call_counts(h: &Harness, calls: &[SlskdCall]) -> Vec<(SlskdCall, usize)> {
    calls
        .iter()
        .map(|call| (*call, h.slskd.call_count(*call)))
        .collect()
}

#[tokio::test]
async fn a_run_skips_its_searches_when_slskd_stays_logged_out_for_the_whole_wait() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC), &line(APHEX)])
        .await;
    h.text_source("Albums", SearchMode::Album, &["Autechre - Amber"])
        .await;
    h.offer_tracks(&[BOC, APHEX]);
    offer_album(&h, PEER, "Autechre", "Amber", 2);
    let aphex = h.song_titled(APHEX.1);
    h.lifecycle.begin_search(&aphex.source_id).expect("begin");
    h.lifecycle
        .mark_not_found(&aphex.source_id)
        .expect("not found");
    h.clock.advance(Duration::from_secs(8 * 24 * 60 * 60));
    let before = search_state(&h);
    h.slskd
        .set_server_state(ServerState::disconnected())
        .expect("log out");

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.status, PipelineRunStatus::Completed);
    assert_eq!(outcome.headline, SEARCHES_SKIPPED);
    assert_eq!(outcome.level, HeadlineLevel::Warning);
    assert_eq!(outcome.duration, Duration::from_secs(180), "the wait limit");
    let searching = [
        SlskdCall::StartSearch,
        SlskdCall::Browse,
        SlskdCall::Enqueue,
        SlskdCall::GetDownloads,
    ];
    assert_eq!(
        call_counts(&h, &searching),
        searching.map(|call| (call, 0)).to_vec(),
        "no search, browse, enqueue or transfer poll"
    );
    assert_eq!(search_state(&h), before);
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:#?}"
    );
    assert_eq!(
        lines_with(&lines, RUN_WAITS_FOR_LOGIN).len(),
        1,
        "{lines:#?}"
    );
    assert!(lines_with(&lines, RUN_LOGGED_IN).is_empty(), "{lines:#?}");
    let skipped = lines_with(&lines, RUN_SKIPS_SEARCHES);
    assert_eq!(skipped.len(), 1, "{lines:#?}");
    assert!(skipped[0].starts_with("WARN"), "{lines:#?}");
    let runs = h.runs();
    assert_eq!(runs[0].status, PipelineRunStatus::Completed);
}

#[tokio::test]
async fn a_login_that_arrives_exactly_at_the_wait_limit_still_counts() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    log_out_until(&h, Duration::from_secs(172));

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.headline, "Queued 1 new download", "{lines:#?}");
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::Queued);
    let starts: Vec<i64> = h
        .timed
        .starts()
        .into_iter()
        .map(|(at, _)| seconds_since_start(at))
        .collect();
    assert_eq!(starts, vec![180], "{lines:#?}");
}

#[tokio::test]
async fn the_searches_skipped_headline_wins_over_the_dest_root_warning() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    break_sentinel(&h);
    h.slskd
        .set_server_state(ServerState::disconnected())
        .expect("log out");

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.headline, SEARCHES_SKIPPED, "{lines:#?}");
    assert_eq!(outcome.level, HeadlineLevel::Warning);
    let status = h.status.snapshot().expect("status");
    assert!(status
        .errors()
        .iter()
        .any(|err| matches!(err, EngineError::DestUnavailable { .. })));
}

fn mend_sentinel(h: &Harness) {
    let dest_path = DestRootPath::from_path(h.dest.clone()).expect("dest root path");
    let sentinel = match adopt_or_create(&dest_path).expect("sentinel") {
        SentinelOutcome::Created(sentinel) | SentinelOutcome::Adopted(sentinel) => sentinel,
    };
    h.settings
        .set_dest_root(&dest_path, &sentinel.volume_uuid)
        .expect("record the dest root's volume");
}

#[tokio::test]
async fn a_run_that_skips_its_searches_still_delivers_what_finished() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    break_sentinel(&h);
    h.run().await;
    h.finish_transfers();
    a_poll_interval_later(&h);
    h.run().await;
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::Downloaded);
    mend_sentinel(&h);
    h.slskd
        .set_server_state(ServerState::disconnected())
        .expect("log out");

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.headline, SEARCHES_SKIPPED, "{lines:#?}");
    assert_eq!(outcome.counts.delivered, 1, "{lines:#?}");
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::Delivered);
    assert!(h
        .dest
        .join("Crate A")
        .join("Boards of Canada - Roygbiv.mp3")
        .exists());
}

#[tokio::test]
async fn a_cancel_during_the_login_wait_ends_the_run_interrupted_with_no_song_changed() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    let before = search_state(&h);
    h.slskd
        .set_server_state(ServerState::disconnected())
        .expect("log out");
    let pipeline = h.pipeline.clone();
    let clock = Arc::clone(&h.clock);

    let (outcome, lines) = h
        .drive(capture_tracing_async(async move {
            let cancel = CancelToken::new();
            let cancel_a_minute_in = async {
                clock.sleep(Duration::from_secs(60)).await;
                cancel.cancel();
            };
            let (outcome, ()) = tokio::join!(
                pipeline.run_once(RunTrigger::Scheduled, &cancel),
                cancel_a_minute_in
            );
            outcome
        }))
        .await;

    let outcome = outcome.expect("pipeline run");
    assert_interrupted(&h, &outcome, &lines);
    assert_eq!(outcome.duration, Duration::from_secs(60), "{lines:#?}");
    assert_eq!(search_state(&h), before);
    assert_eq!(h.slskd.call_count(SlskdCall::StartSearch), 0);
}

fn log_out_at_first_search(h: &Harness, back_after: Option<Duration>) {
    use std::sync::atomic::{AtomicBool, Ordering};

    let logged_out = AtomicBool::new(false);
    let slskd = Arc::clone(&h.slskd);
    let clock = Arc::clone(&h.clock);
    h.timed.set_on_start_search(move |_| {
        if logged_out.swap(true, Ordering::SeqCst) {
            return;
        }
        slskd
            .set_server_state(ServerState::disconnected())
            .expect("log out");
        let Some(after) = back_after else {
            return;
        };
        let slskd = Arc::clone(&slskd);
        let clock = Arc::clone(&clock);
        tokio::spawn(async move {
            clock.sleep(after).await;
            slskd
                .set_server_state(ServerState::logged_in())
                .expect("log in");
        });
    });
}

#[tokio::test]
async fn a_search_that_fails_while_slskd_lost_its_login_waits_and_tries_the_song_again() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    let stages = record_stages(&h);
    log_out_at_first_search(&h, Some(Duration::from_secs(3)));

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.status, PipelineRunStatus::Completed);
    assert_eq!(outcome.headline, "Queued 1 new download", "{lines:#?}");
    assert_eq!(outcome.level, HeadlineLevel::Info);
    let song = h.song_titled(BOC.1);
    assert_eq!(song.status, SongStatus::Queued);
    assert_eq!(song.search_attempts, 1);
    let starts: Vec<i64> = h
        .timed
        .starts()
        .into_iter()
        .map(|(at, _)| seconds_since_start(at))
        .collect();
    assert_eq!(starts, vec![15], "{lines:#?}");
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:#?}"
    );
    let lost = lines_with(&lines, RUN_LOST_LOGIN);
    assert_eq!(lost.len(), 1, "{lines:#?}");
    assert!(lost[0].starts_with("INFO"), "{lines:#?}");
    assert_eq!(
        *stages.0.lock().expect("stage log lock"),
        [
            "Starting pipeline...",
            "Syncing sources...",
            "Retrying not_found songs...",
            "Searching upgrades...",
            "Searching tracks...",
            "Waiting for slskd to log in...",
            "Searching tracks...",
            "Searching albums...",
            "Checking downloads...",
            "Delivering files...",
            "Cleaning up...",
        ]
    );
}

#[tokio::test]
async fn an_album_search_that_fails_while_slskd_lost_its_login_tries_the_album_again() {
    let h = Harness::new();
    h.text_source("Albums", SearchMode::Album, &["Autechre - Amber"])
        .await;
    offer_album(&h, PEER, "Autechre", "Amber", 2);
    log_out_at_first_search(&h, Some(Duration::from_secs(3)));

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.headline, "Queued 1 new download", "{lines:#?}");
    assert_eq!(h.song_titled("Amber").search_attempts, 1);
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:#?}"
    );
}

#[tokio::test]
async fn a_login_loss_after_two_song_failures_does_not_trip_the_circuit_breaker() {
    let h = Harness::new();
    let tracks = [BOC, APHEX, BURIAL];
    let source_lines = tracks.map(line);
    h.text_source(
        "Crate A",
        SearchMode::Track,
        &source_lines.each_ref().map(String::as_str),
    )
    .await;
    h.offer_tracks(&tracks);
    h.slskd
        .refuse_next_call(SlskdCall::StartSearch, unavailable());
    h.slskd
        .refuse_next_call(SlskdCall::StartSearch, unavailable());
    let logged_out = Mutex::new(false);
    let slskd = Arc::clone(&h.slskd);
    let clock = Arc::clone(&h.clock);
    h.timed.set_on_start_search(move |query| {
        let mut logged_out = logged_out.lock().expect("logged out lock");
        if *logged_out || !query.contains(BURIAL.0) {
            return;
        }
        *logged_out = true;
        slskd
            .set_server_state(ServerState::disconnected())
            .expect("log out");
        let slskd = Arc::clone(&slskd);
        let clock = Arc::clone(&clock);
        tokio::spawn(async move {
            clock.sleep(Duration::from_secs(3)).await;
            slskd
                .set_server_state(ServerState::logged_in())
                .expect("log in");
        });
    });

    let (outcome, lines) = h.run().await;

    assert_eq!(
        outcome.headline, "Queued 1 new download. 2 songs failed, check logs",
        "the failure that started the login wait is not a song failure: {lines:#?}"
    );
    assert_eq!(outcome.counts.downloads_queued, 1, "{lines:#?}");
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::New);
    assert_eq!(h.song_titled(APHEX.1).status, SongStatus::New);
    assert_eq!(h.song_titled(BURIAL.1).status, SongStatus::Queued);
    assert_eq!(run_errors(&lines, "track-search").len(), 2, "{lines:#?}");
    assert!(
        lines_with(&lines, "consecutive slskd errors").is_empty(),
        "{lines:#?}"
    );
}

#[tokio::test]
async fn a_login_lost_mid_run_for_the_whole_wait_skips_the_rest_of_the_searches() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC), &line(APHEX)])
        .await;
    h.text_source("Albums", SearchMode::Album, &["Autechre - Amber"])
        .await;
    h.offer_tracks(&[BOC, APHEX]);
    offer_album(&h, PEER, "Autechre", "Amber", 2);
    let before = search_state(&h);
    log_out_at_first_search(&h, None);

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.status, PipelineRunStatus::Completed);
    assert_eq!(outcome.headline, SEARCHES_SKIPPED, "{lines:#?}");
    assert_eq!(outcome.level, HeadlineLevel::Warning);
    assert_eq!(
        outcome.duration,
        Duration::from_secs(5 + 180),
        "the start wait's gap, then the wait limit"
    );
    assert_eq!(search_state(&h), before);
    assert_eq!(h.slskd.call_count(SlskdCall::StartSearch), 1);
    assert_eq!(
        h.slskd.call_count(SlskdCall::GetDownloads),
        1,
        "the track loop's queue slot count, and no transfer poll"
    );
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:#?}"
    );
    let skipped = lines_with(&lines, RUN_SKIPS_SEARCHES);
    assert_eq!(skipped.len(), 1, "{lines:#?}");
}

#[tokio::test]
async fn a_song_retried_after_the_login_wait_counts_as_searched_once() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    log_out_at_first_search(&h, Some(Duration::from_secs(3)));

    let (outcome, lines) = h.run().await;

    assert_eq!(
        outcome.headline, "Searched 1 song, none found on Soulseek",
        "{lines:#?}"
    );
    assert_eq!(outcome.level, HeadlineLevel::Warning);
}

#[tokio::test]
async fn a_song_that_fails_again_after_the_login_wait_is_a_song_failure() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    let calls = AtomicUsize::new(0);
    let slskd = Arc::clone(&h.slskd);
    let clock = Arc::clone(&h.clock);
    h.timed
        .set_on_start_search(move |_| match calls.fetch_add(1, Ordering::SeqCst) {
            0 => {
                slskd
                    .set_server_state(ServerState::disconnected())
                    .expect("log out");
                let slskd = Arc::clone(&slskd);
                let clock = Arc::clone(&clock);
                tokio::spawn(async move {
                    clock.sleep(Duration::from_secs(3)).await;
                    slskd
                        .set_server_state(ServerState::logged_in())
                        .expect("log in");
                });
            }
            1 => slskd.refuse_next_call(SlskdCall::StartSearch, unavailable()),
            _ => {}
        });

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.headline, "1 song failed, check logs", "{lines:#?}");
    assert_eq!(outcome.level, HeadlineLevel::Warning);
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::New);
    assert_eq!(run_errors(&lines, "track-search").len(), 1, "{lines:#?}");
}

#[tokio::test]
async fn song_failures_before_a_mid_run_skip_join_the_searches_skipped_headline() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC), &line(APHEX)])
        .await;
    h.offer_tracks(&[BOC, APHEX]);
    h.slskd
        .refuse_next_call(SlskdCall::StartSearch, unavailable());
    let slskd = Arc::clone(&h.slskd);
    h.timed.set_on_start_search(move |query| {
        if query.contains(APHEX.0) {
            slskd
                .set_server_state(ServerState::disconnected())
                .expect("log out");
        }
    });

    let (outcome, lines) = h.run().await;

    assert_eq!(
        outcome.headline,
        format!("{SEARCHES_SKIPPED}. 1 song failed, check logs"),
        "{lines:#?}"
    );
    assert_eq!(outcome.level, HeadlineLevel::Warning);
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::New);
    assert_eq!(h.song_titled(APHEX.1).status, SongStatus::New);
    assert_eq!(run_errors(&lines, "track-search").len(), 1, "{lines:#?}");
}

fn remove_on_downloads_page_after(h: &Harness, song: SongId, after: Duration) {
    let downloads = DownloadsService::new(DownloadsDeps {
        slskd: h.timed.clone(),
        lifecycle: h.lifecycle.clone(),
        staging: staging_index(h),
        events: h.events.clone(),
    });
    let clock = Arc::clone(&h.clock);
    tokio::spawn(async move {
        clock.sleep(after).await;
        downloads.delete_download(&song).await.expect("Remove");
    });
}

#[tokio::test]
async fn a_song_removed_during_a_mid_run_login_wait_is_not_searched_again() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    log_out_at_first_search(&h, Some(Duration::from_secs(30)));
    let song = h.song_titled(BOC.1).source_id;
    remove_on_downloads_page_after(&h, song.clone(), Duration::from_secs(20));

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.status, PipelineRunStatus::Completed);
    assert_ne!(outcome.level, HeadlineLevel::Error, "{}", outcome.headline);
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:#?}"
    );
    let removed = h.store.get_song(&song).expect("song").expect("song row");
    assert_eq!(removed.status, SongStatus::Removed);
    assert_eq!(h.slskd.call_count(SlskdCall::StartSearch), 1, "{lines:#?}");
}

#[tokio::test]
async fn an_mp3_removed_during_a_mid_run_login_wait_is_not_searched_again_for_an_upgrade() {
    let (h, _, song, _, _) = delivered_mp3().await;
    let searches_before = h.slskd.call_count(SlskdCall::StartSearch);
    log_out_at_first_search(&h, Some(Duration::from_secs(30)));
    remove_on_downloads_page_after(&h, song.clone(), Duration::from_secs(20));

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.status, PipelineRunStatus::Completed);
    assert_ne!(outcome.level, HeadlineLevel::Error, "{}", outcome.headline);
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:#?}"
    );
    let removed = h.store.get_song(&song).expect("song").expect("song row");
    assert_eq!(removed.status, SongStatus::Removed);
    assert_eq!(
        h.slskd.call_count(SlskdCall::StartSearch),
        searches_before + 1,
        "{lines:#?}"
    );
}

#[tokio::test]
async fn an_upgrade_candidate_removed_while_another_waits_for_login_is_not_searched() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC), &line(APHEX)])
        .await;
    h.offer_tracks(&[BOC, APHEX]);
    h.run().await;
    h.finish_transfers();
    h.run().await;
    h.offer_tracks(&[
        (BOC.0, BOC.1, BOC.2, "flac"),
        (APHEX.0, APHEX.1, APHEX.2, "flac"),
    ]);
    let candidates = h.store.get_upgradeable_mp3s(0).expect("candidates");
    assert_eq!(candidates.len(), 2);
    let waiting = candidates[0].source_id.clone();
    let removed = candidates[1].source_id.clone();
    let searches_before = h.slskd.call_count(SlskdCall::StartSearch);
    log_out_at_first_search(&h, Some(Duration::from_secs(30)));
    remove_on_downloads_page_after(&h, removed.clone(), Duration::from_secs(20));

    let (outcome, lines) = h.run().await;

    assert_ne!(outcome.level, HeadlineLevel::Error, "{}", outcome.headline);
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:#?}"
    );
    let removed_row = h.store.get_song(&removed).expect("song").expect("row");
    assert_eq!(removed_row.status, SongStatus::Removed);
    let waiting_row = h.store.get_song(&waiting).expect("song").expect("row");
    assert_eq!(waiting_row.status, SongStatus::UpgradeQueued);
    assert_eq!(
        h.slskd.call_count(SlskdCall::StartSearch),
        searches_before + 2,
        "{lines:#?}"
    );
}

fn log_out_at_first_enqueue(h: &Harness, back_after: Duration, refusal: Option<SlskdError>) {
    use std::sync::atomic::{AtomicBool, Ordering};

    let logged_out = AtomicBool::new(false);
    let slskd = Arc::clone(&h.slskd);
    let clock = Arc::clone(&h.clock);
    h.timed.set_on_enqueue(move || {
        if logged_out.swap(true, Ordering::SeqCst) {
            return;
        }
        slskd
            .set_server_state(ServerState::disconnected())
            .expect("log out");
        if let Some(refusal) = refusal.clone() {
            slskd.refuse_next_call(SlskdCall::Enqueue, refusal);
        }
        let slskd = Arc::clone(&slskd);
        let clock = Arc::clone(&clock);
        tokio::spawn(async move {
            clock.sleep(back_after).await;
            slskd
                .set_server_state(ServerState::logged_in())
                .expect("log in");
        });
    });
}

#[tokio::test]
async fn a_track_enqueue_that_fails_while_slskd_lost_its_login_waits_and_tries_the_song_again() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    log_out_at_first_enqueue(&h, Duration::from_secs(3), None);

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.headline, "Queued 1 new download", "{lines:#?}");
    assert_eq!(outcome.level, HeadlineLevel::Info);
    let song = h.song_titled(BOC.1);
    assert_eq!(song.status, SongStatus::Queued);
    assert_eq!(song.search_attempts, 1);
    assert_eq!(h.slskd.call_count(SlskdCall::StartSearch), 2, "{lines:#?}");
    assert_eq!(h.slskd.call_count(SlskdCall::Enqueue), 2, "{lines:#?}");
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:#?}"
    );
}

#[tokio::test]
async fn an_album_enqueue_slskd_rejected_while_it_lost_its_login_tries_the_album_again() {
    let h = albums_harness(1).await;
    offer_album(&h, PEER, "Artist 1", "Record 1", 2);
    log_out_at_first_enqueue(
        &h,
        Duration::from_secs(3),
        Some(SlskdError::Rejected {
            status: Some(400),
            detail: "bad request".to_string(),
        }),
    );

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.headline, "Queued 1 new download", "{lines:#?}");
    assert_eq!(outcome.level, HeadlineLevel::Info);
    let album = h.song_titled("Record 1");
    assert_eq!(album.status, SongStatus::Downloading);
    assert_eq!(album.search_attempts, 1);
    assert_eq!(h.slskd.call_count(SlskdCall::Enqueue), 2, "{lines:#?}");
    assert!(
        lines_with(&lines, "album enqueue failed").is_empty(),
        "{lines:#?}"
    );
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:#?}"
    );
}

async fn run_cancelled_after(h: &Harness, after: Duration) -> (PipelineRunOutcome, Vec<String>) {
    let pipeline = h.pipeline.clone();
    let clock = Arc::clone(&h.clock);
    let (outcome, lines) = h
        .drive(capture_tracing_async(async move {
            let cancel = CancelToken::new();
            let cancel_later = async {
                clock.sleep(after).await;
                cancel.cancel();
            };
            let (outcome, ()) = tokio::join!(
                pipeline.run_once(RunTrigger::Scheduled, &cancel),
                cancel_later
            );
            outcome
        }))
        .await;
    (outcome.expect("pipeline run"), lines)
}

#[tokio::test]
async fn a_cancel_during_a_mid_run_login_wait_in_the_track_loop_leaves_every_song_as_it_was() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC), &line(APHEX)])
        .await;
    h.offer_tracks(&[BOC, APHEX]);
    let before = search_state(&h);
    log_out_at_first_search(&h, None);

    let (outcome, lines) = run_cancelled_after(&h, Duration::from_secs(60)).await;

    assert_interrupted(&h, &outcome, &lines);
    assert_eq!(outcome.duration, Duration::from_secs(60), "{lines:#?}");
    assert_eq!(search_state(&h), before, "{lines:#?}");
    assert_eq!(h.slskd.call_count(SlskdCall::StartSearch), 1, "{lines:#?}");
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:#?}"
    );
}

#[tokio::test]
async fn a_cancel_during_a_mid_run_login_wait_in_the_album_loop_leaves_the_album_as_it_was() {
    let h = Harness::new();
    h.text_source("Albums", SearchMode::Album, &["Autechre - Amber"])
        .await;
    offer_album(&h, PEER, "Autechre", "Amber", 2);
    let before = search_state(&h);
    log_out_at_first_search(&h, None);

    let (outcome, lines) = run_cancelled_after(&h, Duration::from_secs(60)).await;

    assert_interrupted(&h, &outcome, &lines);
    assert_eq!(outcome.duration, Duration::from_secs(60), "{lines:#?}");
    assert_eq!(search_state(&h), before, "{lines:#?}");
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:#?}"
    );
}

#[tokio::test]
async fn an_upgrade_search_that_fails_while_slskd_lost_its_login_tries_the_mp3_again() {
    let (h, _, song, _, _) = delivered_mp3().await;
    let searches_before = h.slskd.call_count(SlskdCall::StartSearch);
    log_out_at_first_search(&h, Some(Duration::from_secs(3)));

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.status, PipelineRunStatus::Completed);
    assert_eq!(outcome.level, HeadlineLevel::Info, "{}", outcome.headline);
    let upgraded = h.store.get_song(&song).expect("song").expect("song row");
    assert_eq!(upgraded.status, SongStatus::UpgradeQueued);
    assert_eq!(
        h.slskd.call_count(SlskdCall::StartSearch),
        searches_before + 2,
        "{lines:#?}"
    );
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:#?}"
    );
}

#[tokio::test]
async fn a_login_lost_in_the_upgrade_loop_for_the_whole_wait_skips_the_track_and_album_loops() {
    let (h, _, song, _, _) = delivered_mp3().await;
    h.text_source("Crate B", SearchMode::Track, &[&line(APHEX)])
        .await;
    h.text_source("Albums", SearchMode::Album, &["Autechre - Amber"])
        .await;
    h.offer_tracks(&[APHEX]);
    offer_album(&h, PEER, "Autechre", "Amber", 2);
    let searches_before = h.slskd.call_count(SlskdCall::StartSearch);
    log_out_at_first_search(&h, None);

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.status, PipelineRunStatus::Completed);
    assert_eq!(outcome.headline, SEARCHES_SKIPPED, "{lines:#?}");
    assert_eq!(outcome.level, HeadlineLevel::Warning);
    let mp3 = h.store.get_song(&song).expect("song").expect("song row");
    assert_eq!(mp3.status, SongStatus::Delivered);
    assert_eq!(h.song_titled(APHEX.1).status, SongStatus::New);
    assert_eq!(h.song_titled("Amber").status, SongStatus::New);
    assert_eq!(
        h.slskd.call_count(SlskdCall::StartSearch),
        searches_before + 1,
        "{lines:#?}"
    );
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:#?}"
    );
    assert_eq!(
        lines_with(&lines, RUN_SKIPS_SEARCHES).len(),
        1,
        "{lines:#?}"
    );
}

// ---------------------------------------------------------------------------------------------
// PipelineRunner between runs
// ---------------------------------------------------------------------------------------------

/// slskd's `DELETE` may wait up to the 15 s HTTP timeout (`slskd/http.rs`). Removing the
/// finished rows is bookkeeping on slskd's side and must not hold back the delivery of the files
/// the same poll finished.
#[tokio::test]
async fn a_slow_slskd_remove_never_holds_back_the_delivery_of_finished_downloads() {
    let h = Harness::new();
    h.text_source(
        "Crate A",
        SearchMode::Track,
        &[&line(BOC), &line(APHEX), &line(BURIAL)],
    )
    .await;
    h.offer_tracks(&[BOC, APHEX, BURIAL]);
    h.run().await;
    h.finish_transfers();
    h.slskd
        .set_call_delay(SlskdCall::RemoveDownload, Some(Duration::from_secs(15)));
    h.timed.watch_on_remove(h.dest.join("Crate A"));
    let pipeline = h.pipeline.clone();

    let tick = h
        .drive(async move { pipeline.poll_and_deliver(&CancelToken::new()).await })
        .await
        .expect("tick");

    assert_eq!(tick.delivery.map(|batch| batch.items.len()), Some(3));
    let seen = h.timed.removes_saw_files();
    assert_eq!(seen.len(), 3, "one remove per finished row");
    assert!(
        seen.iter().all(|files| *files == 3),
        "every remove started after the three files were delivered: {seen:?}"
    );
}

/// The album loop's mid-loop poll finds a track that finished before the run. Its remove waits
/// for the run's delivery like every other remove.
#[tokio::test]
async fn a_slow_slskd_remove_in_the_album_mid_loop_poll_never_holds_back_the_delivery() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.run().await;
    h.finish_transfers();
    let albums: Vec<String> = (1..=10)
        .map(|n| format!("Artist {n} - Record {n}"))
        .collect();
    let refs: Vec<&str> = albums.iter().map(String::as_str).collect();
    h.text_source("Albums", SearchMode::Album, &refs).await;
    for n in 1..=10 {
        offer_album(
            &h,
            &format!("peer {n}"),
            &format!("Artist {n}"),
            &format!("Record {n}"),
            2,
        );
    }
    h.slskd
        .set_call_delay(SlskdCall::RemoveDownload, Some(Duration::from_secs(15)));
    h.timed.watch_on_remove(h.dest.join("Crate A"));

    let (outcome, lines) = h.run().await;

    assert_eq!(
        lines_with(&lines, "mid-loop transfer poll finished").len(),
        1,
        "{lines:#?}"
    );
    assert_eq!(outcome.counts.delivered, 1, "{lines:#?}");
    let seen = h.timed.removes_saw_files();
    assert_eq!(
        seen,
        vec![1],
        "one remove, sent after the track was delivered"
    );
}

#[tokio::test]
async fn poll_and_deliver_delivers_what_the_poll_finished_and_reports_an_unusable_dest() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC), &line(APHEX)])
        .await;
    h.offer_tracks(&[BOC, APHEX]);
    h.run().await;
    let transfers = h.slskd.active_transfers().expect("transfers");
    // Finish only Boards of Canada first, with the dest root unusable.
    let boc = transfers
        .iter()
        .find(|t| t.filename.as_str().contains("Roygbiv"))
        .expect("boc transfer");
    h.slskd
        .drive_transfer(
            &boc.id,
            TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
        )
        .expect("finish");
    h.stage(boc.filename.as_str(), boc.size);
    break_sentinel(&h);
    let pipeline = h.pipeline.clone();

    let refused = h
        .drive(async move { pipeline.poll_and_deliver(&CancelToken::new()).await })
        .await
        .expect("poll and deliver");

    assert_eq!(refused.poll.tracks_downloaded, 1);
    assert!(refused.dest_unavailable);
    assert_eq!(refused.delivery, None);
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::Downloaded);

    // A poll that moves nothing delivers nothing, even with a song waiting.
    let dest_path = DestRootPath::from_path(h.dest.clone()).expect("dest root path");
    let sentinel = match adopt_or_create(&dest_path).expect("sentinel") {
        SentinelOutcome::Created(sentinel) | SentinelOutcome::Adopted(sentinel) => sentinel,
    };
    h.settings
        .set_dest_root(&dest_path, &sentinel.volume_uuid)
        .expect("restore dest root");
    let pipeline = h.pipeline.clone();
    let idle = h
        .drive(async move { pipeline.poll_and_deliver(&CancelToken::new()).await })
        .await
        .expect("idle tick");
    assert_eq!(idle.delivery, None);
    assert!(!idle.dest_unavailable);

    // Deliver Now delivers it.
    let pipeline = h.pipeline.clone();
    let batch = h
        .drive(async move { pipeline.deliver_now(&CancelToken::new()).await })
        .await
        .expect("deliver now");
    assert_eq!(batch.items.len(), 1);
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::Delivered);

    // The next tick that finishes Aphex Twin delivers it in the same call.
    h.finish_transfers();
    let pipeline = h.pipeline.clone();
    let tick = h
        .drive(async move { pipeline.poll_and_deliver(&CancelToken::new()).await })
        .await
        .expect("tick");
    assert_eq!(tick.poll.tracks_downloaded, 1);
    assert_eq!(tick.delivery.map(|batch| batch.items.len()), Some(1));
    assert_eq!(h.song_titled(APHEX.1).status, SongStatus::Delivered);
}

#[tokio::test]
async fn prepare_at_startup_sweeps_temp_files_and_skips_everything_on_an_unusable_dest() {
    let h = Harness::new();
    let temp = h.dest.join("Crate A").join(".soulsync.tmp.abc123");
    fs::create_dir_all(temp.parent().expect("parent")).expect("folder");
    fs::write(&temp, b"half copied").expect("temp file");
    break_sentinel(&h);

    let skipped = h.pipeline.prepare_at_startup().await.expect("prepare");
    assert!(skipped.dest_unavailable);
    assert_eq!(skipped.temp_files_swept, 0);
    assert!(temp.exists());

    let dest_path = DestRootPath::from_path(h.dest.clone()).expect("dest root path");
    let sentinel = match adopt_or_create(&dest_path).expect("sentinel") {
        SentinelOutcome::Created(sentinel) | SentinelOutcome::Adopted(sentinel) => sentinel,
    };
    h.settings
        .set_dest_root(&dest_path, &sentinel.volume_uuid)
        .expect("restore dest root");

    let prepared = h.pipeline.prepare_at_startup().await.expect("prepare");
    assert!(!prepared.dest_unavailable);
    assert_eq!(prepared.temp_files_swept, 1);
    assert!(!temp.exists());
}

// ---------------------------------------------------------------------------------------------
// The staging delete rule, over every song state at once
// ---------------------------------------------------------------------------------------------
//
// A file under either staging folder is deleted only when delivery committed it and no other
// song still records it, or when the engine's record says its transfer did not complete and no
// other song names the file. Each case below puts one song in one state, runs the pipeline, and
// checks the exact files left in `downloads/` and `incomplete/`. A finished download survives
// every case except those whose song was delivered.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RuleKind {
    Track,
    Upgrade,
    Album,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RuleFile {
    /// slskd finished the transfer and moved the file to `downloads/`.
    Finished,
    /// slskd finished the transfer but its move failed: the complete file stays in `incomplete/`.
    MoveFailed,
    /// The transfer is still running: a partial file in `incomplete/`.
    Partial,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RuleHold {
    Enabled,
    DisabledOnly,
    Deleted,
    /// Disabled for one run, then deleted (the order that lost a file in review round 2).
    DisabledThenDeleted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RuleRow {
    Listed,
    /// slskd no longer lists the transfer.
    Removed,
}

#[derive(Clone, Copy, Debug)]
struct RuleCase {
    kind: RuleKind,
    file: RuleFile,
    hold: RuleHold,
    row: RuleRow,
    /// An enabled source holds the song again before the last runs.
    source_returns: bool,
}

impl RuleCase {
    fn completed(&self) -> bool {
        self.file != RuleFile::Partial
    }

    fn delivered(&self) -> bool {
        let ends_enabled = self.hold == RuleHold::Enabled || self.source_returns;
        let found = self.file == RuleFile::Finished || self.row == RuleRow::Listed;
        self.completed() && ends_enabled && found
    }

    fn partial_deleted(&self) -> bool {
        self.file == RuleFile::Partial
            && self.row == RuleRow::Listed
            && matches!(self.hold, RuleHold::Deleted | RuleHold::DisabledThenDeleted)
    }
}

fn rule_cases(kind: RuleKind) -> Vec<RuleCase> {
    let mut cases = Vec::new();
    for file in [RuleFile::Finished, RuleFile::MoveFailed, RuleFile::Partial] {
        for hold in [
            RuleHold::Enabled,
            RuleHold::DisabledOnly,
            RuleHold::Deleted,
            RuleHold::DisabledThenDeleted,
        ] {
            for row in [RuleRow::Listed, RuleRow::Removed] {
                let returns: &[bool] = if hold == RuleHold::Enabled {
                    &[false]
                } else {
                    &[false, true]
                };
                for &source_returns in returns {
                    cases.push(RuleCase {
                        kind,
                        file,
                        hold,
                        row,
                        source_returns,
                    });
                }
            }
        }
    }
    cases
}

/// Put the song of `case` in its state, run the pipeline, and describe what differs from the
/// expected staging files and deliveries.
async fn run_rule_case(case: RuleCase) -> Result<(), String> {
    let (h, source) = match case.kind {
        RuleKind::Track => {
            let h = Harness::new();
            let source = h
                .text_source("Crate A", SearchMode::Track, &[&line(BOC)])
                .await;
            h.offer_tracks(&[BOC]);
            (h, source)
        }
        RuleKind::Upgrade => {
            let (h, source, ..) = delivered_mp3().await;
            (h, source)
        }
        RuleKind::Album => {
            let h = Harness::new();
            let source = h
                .text_source("Albums", SearchMode::Album, &["Autechre - Amber"])
                .await;
            offer_album(&h, PEER, "Autechre", "Amber", 3);
            (h, source)
        }
    };
    h.run().await;
    let mut transfers = h.slskd.active_transfers().expect("transfers");
    transfers.sort_by(|a, b| a.filename.as_str().cmp(b.filename.as_str()));
    let expected_transfers = if case.kind == RuleKind::Album { 3 } else { 1 };
    if transfers.len() != expected_transfers {
        return Err(format!("{} transfers queued", transfers.len()));
    }
    let mut staged = Vec::new();
    for transfer in &transfers {
        let path = match case.file {
            RuleFile::Finished => {
                h.slskd
                    .drive_transfer(
                        &transfer.id,
                        TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
                    )
                    .expect("finish transfer");
                h.stage(transfer.filename.as_str(), transfer.size)
            }
            RuleFile::MoveFailed => h.finish_with_failed_move(transfer),
            RuleFile::Partial => {
                h.slskd
                    .drive_transfer(
                        &transfer.id,
                        TransferStep::Progress {
                            bytes_transferred: 7,
                        },
                    )
                    .expect("progress");
                write_partial(&h, transfer)
            }
        };
        staged.push((path.clone(), fs::read(&path).expect("staged bytes")));
        if case.row == RuleRow::Removed {
            // A running transfer needs a second remove: the first one cancels it.
            for _ in 0..2 {
                h.slskd
                    .remove_download(&transfer.username, &transfer.id, true)
                    .await
                    .expect("remove row");
            }
        }
    }
    match case.hold {
        RuleHold::Enabled => {}
        RuleHold::DisabledOnly => set_enabled(&h, source, false).await,
        RuleHold::Deleted => h.sources.delete_source(source).expect("delete source"),
        RuleHold::DisabledThenDeleted => {
            set_enabled(&h, source, false).await;
            h.run().await;
            h.sources.delete_source(source).expect("delete source");
        }
    }
    for _ in 0..3 {
        h.run().await;
    }
    if case.source_returns {
        match case.hold {
            RuleHold::DisabledOnly => set_enabled(&h, source, true).await,
            _ if case.kind == RuleKind::Album => {
                h.text_source("Albums B", SearchMode::Album, &["Autechre - Amber"])
                    .await;
            }
            _ => {
                h.text_source("Crate B", SearchMode::Track, &[&line(BOC)])
                    .await;
            }
        }
        for _ in 0..2 {
            h.run().await;
        }
    }

    let mut problems = Vec::new();
    let delivered_ext = match case.kind {
        RuleKind::Track => "mp3",
        RuleKind::Upgrade | RuleKind::Album => "flac",
    };
    let delivered = list_tree(&h.dest)
        .iter()
        .filter(|path| path.extension().is_some_and(|ext| ext == delivered_ext))
        .count();
    let expected_delivered = if case.delivered() {
        expected_transfers
    } else {
        0
    };
    if delivered != expected_delivered {
        problems.push(format!(
            "{delivered} .{delivered_ext} files delivered, expected {expected_delivered}"
        ));
    }
    let mut expected: Vec<PathBuf> = if case.delivered() || case.partial_deleted() {
        Vec::new()
    } else {
        staged.iter().map(|(path, _)| path.clone()).collect()
    };
    expected.sort();
    let mut left = sorted_tree(&h.downloads);
    left.extend(sorted_tree(&h.incomplete));
    left.sort();
    if left != expected {
        let root = h.downloads.parent().expect("slskd folder");
        let names = |paths: &[PathBuf]| -> Vec<String> {
            paths
                .iter()
                .map(|path| {
                    path.strip_prefix(root)
                        .unwrap_or(path)
                        .display()
                        .to_string()
                })
                .collect()
        };
        problems.push(format!(
            "staging holds {:?}, expected {:?}",
            names(&left),
            names(&expected)
        ));
    }
    for (path, bytes) in &staged {
        if left.contains(path) && fs::read(path).ok().as_ref() != Some(bytes) {
            problems.push(format!("{path:?} changed"));
        }
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems.join("; "))
    }
}

/// Run every case of `kind` and fail with the list of cases whose staging files are wrong.
async fn assert_staging_delete_rule(kind: RuleKind) {
    let cases = rule_cases(kind);
    let mut failures = Vec::new();
    for case in &cases {
        if let Err(problem) = run_rule_case(*case).await {
            failures.push(format!("{case:?}: {problem}"));
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} cases failed:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}

#[tokio::test]
async fn the_staging_delete_rule_keeps_every_finished_track_until_it_is_delivered() {
    assert_staging_delete_rule(RuleKind::Track).await;
}

#[tokio::test]
async fn the_staging_delete_rule_keeps_every_finished_upgrade_until_it_is_delivered() {
    assert_staging_delete_rule(RuleKind::Upgrade).await;
}

#[tokio::test]
async fn the_staging_delete_rule_keeps_every_finished_album_until_it_is_delivered() {
    assert_staging_delete_rule(RuleKind::Album).await;
}

// ---------------------------------------------------------------------------------------------
// Staged bindings: the transfer each song waits on, and the one file each transfer wrote
// ---------------------------------------------------------------------------------------------
//
// The engine records the transfer at enqueue (`songs.selected_size`, or the shared transfer when
// slskd skipped the enqueue) and binds each finished file once, to one transfer, in the
// transaction that records the completion.

const ROYGBIV_MUSIC: &str = "Boards of Canada - Roygbiv Music";

/// Two songs whose searches pick one remote file from one peer: slskd queues the first and skips
/// the second ("Skipped: Already in progress", `DownloadService.cs:450-455`).
async fn two_songs_on_one_transfer() -> Harness {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC), ROYGBIV_MUSIC])
        .await;
    h.offer_tracks(&[BOC]);
    h
}

async fn a_song_whose_enqueue_slskd_skipped_records_the_size_of_the_transfer_it_shares() {
    let h = two_songs_on_one_transfer().await;
    // The second song's search offers the same file with another size: slskd still skips it, and
    // the song waits on the transfer slskd already has, of the first size.
    let mut other_size = track_response(PEER, BOC.0, BOC.1, BOC.2, BOC.3);
    other_size.files[0].size = SIZE + 10;
    h.slskd
        .set_search_responses("Boards of Canada Roygbiv Music", vec![other_size])
        .expect("search responses");
    h.run().await;

    let first = h.song_titled("Roygbiv");
    let second = h.song_titled("Roygbiv Music");
    assert_eq!(first.status, SongStatus::Queued);
    assert_eq!(second.status, SongStatus::Queued);
    assert_eq!(second.selected_filename, first.selected_filename);
    assert_eq!(h.slskd.active_transfers().expect("transfers").len(), 1);
    let requested: Vec<u64> = h
        .slskd
        .recorded_enqueues()
        .expect("enqueues")
        .iter()
        .flat_map(|enqueue| enqueue.files.iter().map(|file| file.size.get()))
        .collect();
    assert_eq!(
        requested,
        vec![SIZE, SIZE + 10],
        "the second enqueue asked for another size"
    );
    assert_eq!(first.selected_size, Some(SIZE));
    assert_eq!(
        second.selected_size,
        Some(SIZE),
        "the shared transfer's size"
    );
}

const PEER_A: &str = "peer a";
const PEER_B: &str = "peer b";
const AUTECHRE_INTRO: &str = r"@@share\Music\Autechre\Greatest Hits\01 - Intro.flac";
const SEEFEEL_INTRO: &str = r"@@share\Music\Seefeel\Greatest Hits\01 - Intro.flac";
/// A tick count of the length slskd appends on a name clash (`FileService.cs:558-567`).
const CLASH_TICKS: &str = "639012345678901234";

fn intro_response(peer: &str, remote: &str) -> SearchResponse {
    let mut response = track_response(peer, "x", "x", "x", "flac");
    response.files[0].filename = remote_path(remote);
    response
}

/// "Autechre - Intro" from peer a and "Seefeel - Intro" from peer b, both queued. slskd stages
/// both in `<downloads>/Greatest Hits/01 - Intro.flac`, the second under a tick suffix.
async fn two_intros_from_two_peers() -> Harness {
    let h = Harness::new();
    h.text_source(
        "Crate A",
        SearchMode::Track,
        &["Autechre - Intro", "Seefeel - Intro"],
    )
    .await;
    h.slskd
        .set_default_search_responses(vec![
            intro_response(PEER_A, AUTECHRE_INTRO),
            intro_response(PEER_B, SEEFEEL_INTRO),
        ])
        .expect("search responses");
    h.run().await;
    assert_eq!(h.song_titled("Intro").status, SongStatus::Queued);
    assert_eq!(h.slskd.active_transfers().expect("transfers").len(), 2);
    h
}

fn transfer_from(h: &Harness, peer: &str) -> DownloadTransfer {
    h.slskd
        .active_transfers()
        .expect("transfers")
        .into_iter()
        .find(|transfer| transfer.username.as_str() == peer)
        .unwrap_or_else(|| panic!("a transfer from {peer}"))
}

fn intro_exact(h: &Harness) -> PathBuf {
    h.downloads.join("Greatest Hits").join("01 - Intro.flac")
}

fn intro_suffixed(h: &Harness) -> PathBuf {
    h.downloads
        .join("Greatest Hits")
        .join(format!("01 - Intro_{CLASH_TICKS}.flac"))
}

/// slskd finishes `transfer` now on the clock and moves its file to `path`, every byte `marker`.
fn finish_into(h: &Harness, transfer: &DownloadTransfer, path: &Path, marker: u8) {
    h.slskd
        .drive_transfer(
            &transfer.id,
            TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
        )
        .expect("finish transfer");
    fs::create_dir_all(path.parent().expect("parent")).expect("staging folder");
    let size = usize::try_from(transfer.size).expect("size");
    fs::write(path, vec![marker; size]).expect("staged file");
    written_at(path, h.clock.now_utc());
}

/// The bytes delivered for the song whose artist is `artist`, if any.
fn delivered_bytes(h: &Harness, artist: &str) -> Option<Vec<u8>> {
    list_tree(&h.dest)
        .into_iter()
        .find(|path| {
            path.extension().is_some_and(|ext| ext == "flac")
                && path.to_string_lossy().contains(artist)
        })
        .map(|path| fs::read(path).expect("delivered bytes"))
}

fn intro_song(h: &Harness, artist: &str) -> SongRecord {
    h.songs()
        .into_iter()
        .find(|song| song.artist == artist)
        .unwrap_or_else(|| panic!("song by {artist}"))
}

fn assert_each_intro_delivers_its_own_bytes(h: &Harness) {
    let all = |marker: u8| Some(vec![marker; usize::try_from(SIZE).expect("size")]);
    assert_eq!(intro_song(h, "Autechre").status, SongStatus::Delivered);
    assert_eq!(intro_song(h, "Seefeel").status, SongStatus::Delivered);
    assert!(
        delivered_bytes(h, "Autechre") == all(1),
        "Autechre's library file holds peer a's bytes"
    );
    assert!(
        delivered_bytes(h, "Seefeel") == all(2),
        "Seefeel's library file holds peer b's bytes"
    );
    assert_eq!(
        sorted_tree(&h.downloads),
        Vec::<PathBuf>::new(),
        "no staged file is left"
    );
    assert_eq!(
        h.slskd.recorded_enqueues().expect("enqueues").len(),
        2,
        "no second download"
    );
}

/// D1: peer a's transfer ends first and takes the free name; peer b's lands under a tick suffix.
async fn two_transfers_with_one_final_name_each_deliver_their_own_bytes_when_the_first_takes_the_name(
) {
    let h = two_intros_from_two_peers().await;
    finish_into(&h, &transfer_from(&h, PEER_A), &intro_exact(&h), 1);
    h.clock.advance(Duration::from_secs(10));
    finish_into(&h, &transfer_from(&h, PEER_B), &intro_suffixed(&h), 2);
    h.run().await;
    h.run().await;
    assert_each_intro_delivers_its_own_bytes(&h);
}

/// D1b: peer b's transfer ends first, so the exact name holds Seefeel's bytes while Autechre's
/// song, polled first, names the same file.
async fn two_transfers_with_one_final_name_each_deliver_their_own_bytes_when_the_second_song_takes_the_name(
) {
    let h = two_intros_from_two_peers().await;
    finish_into(&h, &transfer_from(&h, PEER_B), &intro_exact(&h), 2);
    h.clock.advance(Duration::from_secs(10));
    finish_into(&h, &transfer_from(&h, PEER_A), &intro_suffixed(&h), 1);
    h.run().await;
    h.run().await;
    assert_each_intro_delivers_its_own_bytes(&h);
}

/// Two transfers that end at one instant: which one slskd moved first cannot be told, so
/// neither song takes a file and both files stay.
async fn two_transfers_that_end_at_one_instant_into_one_name_bind_neither_file() {
    let h = two_intros_from_two_peers().await;
    finish_into(&h, &transfer_from(&h, PEER_A), &intro_exact(&h), 1);
    finish_into(&h, &transfer_from(&h, PEER_B), &intro_suffixed(&h), 2);
    let (_, lines) = h.run().await;
    h.run().await;
    for artist in ["Autechre", "Seefeel"] {
        assert_eq!(
            intro_song(&h, artist).status,
            SongStatus::Queued,
            "{artist} took no file"
        );
        assert_eq!(delivered_bytes(&h, artist), None);
    }
    assert_eq!(
        sorted_tree(&h.downloads),
        vec![intro_exact(&h), intro_suffixed(&h)],
        "both files stay"
    );
    assert_eq!(
        lines_with(&lines, "cannot tell which finished file is").len(),
        2,
        "one line per song: {lines:?}"
    );
}

/// D2: a queued track whose transfer slskd no longer lists. A 17-byte file at its finished name
/// is not its 1,200,000-byte download.
async fn a_file_of_another_size_at_the_finished_name_is_never_taken_for_a_track_slskd_no_longer_lists(
) {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.run().await;
    let transfer = h.slskd.active_transfers().expect("transfers").remove(0);
    for _ in 0..2 {
        h.slskd
            .remove_download(&transfer.username, &transfer.id, true)
            .await
            .expect("remove row");
    }
    let stray = h.stage(transfer.filename.as_str(), 17);
    for _ in 0..3 {
        h.run().await;
    }
    assert_eq!(
        h.store
            .get_songs_by_status(SongStatus::Delivered)
            .expect("songs"),
        Vec::new(),
        "the song was not delivered"
    );
    assert_eq!(
        list_tree(&h.dest)
            .iter()
            .filter(|p| p.extension().is_some_and(|e| e == "mp3"))
            .count(),
        0
    );
    assert_eq!(fs::read(&stray).expect("stray file kept").len(), 17);
}

/// A queued song as the Phase 6 importer leaves it: no recorded size. With no slskd row either,
/// a file at its finished name of the offered size still proves nothing, so it binds nothing.
async fn an_imported_queued_song_with_no_recorded_size_and_no_row_binds_nothing() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.run().await;
    let transfer = h.slskd.active_transfers().expect("transfers").remove(0);
    for _ in 0..2 {
        h.slskd
            .remove_download(&transfer.username, &transfer.id, true)
            .await
            .expect("remove row");
    }
    // The importer inserts by column name and leaves `selected_size` empty.
    h.db.transaction(|tx| {
        tx.execute("UPDATE songs SET selected_size = NULL", [])?;
        Ok::<_, soulsync_core::app_db::AppDbError>(())
    })
    .expect("leave the row as the importer does");
    let staged = h.stage(transfer.filename.as_str(), transfer.size);
    let bytes = fs::read(&staged).expect("staged bytes");
    h.run().await;
    assert_ne!(h.song_titled(BOC.1).status, SongStatus::Delivered);
    assert_eq!(
        list_tree(&h.dest)
            .iter()
            .filter(|p| p.extension().is_some_and(|e| e == "mp3"))
            .count(),
        0
    );
    assert_eq!(fs::read(&staged).expect("file kept"), bytes);
}

/// A `downloaded` song as the Phase 6 importer leaves it: its `local_path`, no recorded size and
/// no binding. It is delivered from its `local_path` as before.
async fn an_imported_downloaded_song_is_delivered_from_the_local_path_it_was_imported_with() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    let remote = track_remote(BOC.0, BOC.1, BOC.2, BOC.3);
    let staged = h.stage(&remote, SIZE);
    let bytes = fs::read(&staged).expect("staged bytes");
    h.db.transaction(|tx| {
        tx.execute(
            "UPDATE songs SET status = 'downloaded', slsk_username = ?1, selected_filename = ?2,
                 selected_format = 'mp3', local_path = ?3, selected_size = NULL",
            rusqlite::params![PEER, remote, staged.to_string_lossy()],
        )?;
        Ok::<_, soulsync_core::app_db::AppDbError>(())
    })
    .expect("leave the row as the importer does");
    h.run().await;
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::Delivered);
    let delivered: Vec<PathBuf> = list_tree(&h.dest)
        .into_iter()
        .filter(|p| p.extension().is_some_and(|e| e == "mp3"))
        .collect();
    assert_eq!(delivered.len(), 1);
    assert_eq!(fs::read(&delivered[0]).expect("library bytes"), bytes);
    assert!(!staged.exists(), "delivery deleted the staged file");
}

/// Delivery deletes the first transfer's file and forgets its binding, so the next transfer
/// slskd moves to the freed name binds to it.
async fn a_delivered_file_frees_its_name_for_the_next_transfer_slskd_moves_there() {
    let h = two_intros_from_two_peers().await;
    finish_into(&h, &transfer_from(&h, PEER_A), &intro_exact(&h), 1);
    h.run().await;
    assert_eq!(intro_song(&h, "Autechre").status, SongStatus::Delivered);
    assert!(!intro_exact(&h).exists(), "delivery deleted the first file");
    h.clock.advance(Duration::from_secs(10));
    finish_into(&h, &transfer_from(&h, PEER_B), &intro_exact(&h), 2);
    h.run().await;
    assert_each_intro_delivers_its_own_bytes(&h);
}

/// N1 and N2: a track whose transfer finished but whose move failed, so its complete file stays
/// in `incomplete/`. slskd then lists another transfer of the same remote file, of `size`. That
/// row is not the song's transfer, so its size says nothing about the song's file.
async fn complete_file_beside_a_requeued_row(size: u64) -> (Harness, PathBuf, Vec<u8>) {
    let h = Harness::new();
    let source = h
        .text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.run().await;
    let transfer = h.slskd.active_transfers().expect("transfers").remove(0);
    let complete = h.finish_with_failed_move(&transfer);
    let bytes = fs::read(&complete).expect("complete bytes");
    // slskd supersedes the finished row with the new one (`DownloadService.cs:478-499`).
    let mut rows = h.slskd.get_downloads(true).await.expect("rows");
    for row in &mut rows {
        row.removed = true;
    }
    let mut requeued = transfer.clone();
    requeued.id = TransferId::new("9b1d4c0e-3a2f-4e5d-8c7b-6a5f4e3d2c1b").expect("transfer id");
    requeued.size = size;
    requeued.state = "InProgress".to_string();
    requeued.bytes_transferred = 7;
    requeued.removed = false;
    requeued.exception = None;
    requeued.ended_at = None;
    rows.push(requeued);
    h.slskd.set_downloads(rows).expect("set rows");
    h.sources.delete_source(source).expect("delete source");
    (h, complete, bytes)
}

async fn a_requeued_row_of_another_size_never_deletes_the_complete_file_of_the_songs_own_transfer()
{
    let mut deleted = Vec::new();
    for size in [SIZE + 1000, 0] {
        let (h, complete, bytes) = complete_file_beside_a_requeued_row(size).await;
        for _ in 0..3 {
            h.run().await;
        }
        if fs::read(&complete).ok() != Some(bytes) {
            deleted.push(size);
        }
    }
    assert_eq!(
        deleted,
        Vec::<u64>::new(),
        "re-queued row sizes whose row deleted the complete file"
    );
}

/// Two songs on one transfer through a skipped enqueue share its staged file. The first
/// delivery keeps it for the second, and the last delivery deletes it.
async fn two_songs_sharing_one_transfer_are_both_delivered_from_its_one_file() {
    let h = two_songs_on_one_transfer().await;
    h.run().await;
    assert_eq!(h.slskd.active_transfers().expect("transfers").len(), 1);
    let staged = h.finish_transfers();
    h.run().await;
    h.run().await;
    assert_eq!(h.song_titled("Roygbiv").status, SongStatus::Delivered);
    assert_eq!(h.song_titled("Roygbiv Music").status, SongStatus::Delivered);
    // Both songs name the same remote file, so the second delivery adopts the first one's
    // library file of the same name and bytes.
    let mp3s = list_tree(&h.dest)
        .into_iter()
        .filter(|path| path.extension().is_some_and(|ext| ext == "mp3"))
        .count();
    assert_eq!(mp3s, 1);
    let files: Vec<Option<LibraryFileId>> = ["Roygbiv", "Roygbiv Music"]
        .iter()
        .map(|title| {
            let song = h.song_titled(title).source_id;
            h.store.get_memberships(&song).expect("memberships")[0].delivered_file_id
        })
        .collect();
    assert!(
        files[0].is_some() && files[0] == files[1],
        "both records name the library file"
    );
    assert_eq!(
        h.slskd.recorded_enqueues().expect("enqueues").len(),
        2,
        "no second download"
    );
    assert!(
        !staged[0].exists(),
        "the last delivery deleted the shared file"
    );
    assert_eq!(sorted_tree(&h.downloads), Vec::<PathBuf>::new());
}

/// An album and a track whose searches pick one file from one peer: slskd skips the second
/// enqueue of that file, so both record the same transfer and the same staged file.
async fn an_album_and_a_track_sharing_one_transfer_are_both_delivered_from_its_one_file() {
    let h = Harness::new();
    h.text_source("Albums", SearchMode::Album, &["Autechre - Amber"])
        .await;
    h.text_source("Crate A", SearchMode::Track, &["Autechre - Track 2"])
        .await;
    offer_album(&h, PEER, "Autechre", "Amber", 3);
    let mut shared = track_response(PEER, "Autechre", "Track 2", "Amber", "flac");
    shared.files[0].filename = remote_path(r"@@share\Music\Autechre\Amber\02 - Track 2.flac");
    h.slskd
        .set_default_search_responses(vec![shared])
        .expect("search responses");
    h.run().await;
    assert_eq!(
        h.slskd.active_transfers().expect("transfers").len(),
        3,
        "slskd queued the album's three files once"
    );
    h.finish_transfers();
    h.run().await;
    h.run().await;
    assert_eq!(h.song_titled("Amber").status, SongStatus::Delivered);
    assert_eq!(h.song_titled("Track 2").status, SongStatus::Delivered);
    let flacs = list_tree(&h.dest)
        .into_iter()
        .filter(|path| path.extension().is_some_and(|ext| ext == "flac"))
        .count();
    assert_eq!(flacs, 4, "three album files and the track");
    assert_eq!(
        h.slskd.recorded_enqueues().expect("enqueues").len(),
        2,
        "no second download"
    );
    assert_eq!(
        sorted_tree(&h.downloads),
        Vec::<PathBuf>::new(),
        "staging is empty"
    );
}

// ---------------------------------------------------------------------------------------------
// The staging delete rule over shared, clashing and re-queued transfers
// ---------------------------------------------------------------------------------------------
//
// Rows of their own beside the 126 cases above, not a new cross product: each row is one
// scenario above, which asserts the exact files left in staging and the library's bytes.

type SharedRuleRow = fn() -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>>;

const SHARED_TRANSFER_ROWS: &[(&str, SharedRuleRow)] = &[
    ("two songs on one transfer record its size", || {
        Box::pin(a_song_whose_enqueue_slskd_skipped_records_the_size_of_the_transfer_it_shares())
    }),
    ("two songs on one transfer, both delivered", || {
        Box::pin(two_songs_sharing_one_transfer_are_both_delivered_from_its_one_file())
    }),
    ("an album and a track on one transfer", || {
        Box::pin(an_album_and_a_track_sharing_one_transfer_are_both_delivered_from_its_one_file())
    }),
    ("D1, two transfers, one final name", || {
        Box::pin(two_transfers_with_one_final_name_each_deliver_their_own_bytes_when_the_first_takes_the_name())
    }),
    ("D1b, the second song's peer takes the name", || {
        Box::pin(two_transfers_with_one_final_name_each_deliver_their_own_bytes_when_the_second_song_takes_the_name())
    }),
    ("two transfers ending at one instant", || {
        Box::pin(two_transfers_that_end_at_one_instant_into_one_name_bind_neither_file())
    }),
    ("a delivered file frees its name", || {
        Box::pin(a_delivered_file_frees_its_name_for_the_next_transfer_slskd_moves_there())
    }),
    ("D2, no row, a file of another size", || {
        Box::pin(a_file_of_another_size_at_the_finished_name_is_never_taken_for_a_track_slskd_no_longer_lists())
    }),
    ("no row and no recorded size", || {
        Box::pin(an_imported_queued_song_with_no_recorded_size_and_no_row_binds_nothing())
    }),
    ("an imported downloaded song", || {
        Box::pin(
            an_imported_downloaded_song_is_delivered_from_the_local_path_it_was_imported_with(),
        )
    }),
    ("a re-queued row of another size and of size 0", || {
        Box::pin(a_requeued_row_of_another_size_never_deletes_the_complete_file_of_the_songs_own_transfer())
    }),
];

#[tokio::test]
async fn the_staging_delete_rule_holds_for_shared_clashing_and_requeued_transfers() {
    let mut failures = Vec::new();
    for (name, row) in SHARED_TRANSFER_ROWS {
        if let Err(err) = tokio::spawn(row()).await {
            let cause = match err.try_into_panic() {
                Ok(panic) => panic
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_string()))
                    .unwrap_or_default(),
                Err(err) => err.to_string(),
            };
            failures.push(format!("{name}: {cause}"));
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} rows failed:\n{}",
        failures.len(),
        SHARED_TRANSFER_ROWS.len(),
        failures.join("\n")
    );
}

// ---------------------------------------------------------------------------------------------
// Abandoned staged files: the third reason of the staging delete rule
// ---------------------------------------------------------------------------------------------
//
// A staged file goes when the engine bound it to a transfer, every song and album that held the
// binding released it, the release is at least 7 days old, and the file keeps its bound size and
// was last written before the binding, at most 20 files per run. A file no binding names stays, whatever the song records say. Time is
// the harness's `FakeClock`, so the 7 days pass by moving it.

fn days_hours(days: i64, hours: i64) -> TimeDelta {
    TimeDelta::days(days) + TimeDelta::hours(hours)
}

/// The files in `downloads/` and in `incomplete/`, each sorted.
fn staging_files(h: &Harness) -> (Vec<PathBuf>, Vec<PathBuf>) {
    (sorted_tree(&h.downloads), sorted_tree(&h.incomplete))
}

fn staging_index(h: &Harness) -> StagingIndex {
    StagingIndex::new(
        StagingRoot::open(&h.downloads).expect("downloads root"),
        Some(StagingRoot::open(&h.incomplete).expect("incomplete root")),
    )
}

/// Remove on the Downloads page, as the `delete_download` command calls it.
async fn remove_on_downloads_page(h: &Harness, song: &SongId) {
    DownloadsService::new(DownloadsDeps {
        slskd: h.timed.clone(),
        lifecycle: h.lifecycle.clone(),
        staging: staging_index(h),
        events: h.events.clone(),
    })
    .delete_download(song)
    .await
    .expect("Remove");
}

/// The poll that binds a finished file runs up to one poll interval after slskd wrote it. A
/// release less than the stamp margin after the file's last write keeps the file for good.
fn a_poll_interval_later(h: &Harness) {
    h.clock.advance(pacing::ACTIVE_POLL_INTERVAL);
}

/// Move the clock to `at`, then run once. The run adds the few seconds its searches wait.
async fn run_at(h: &Harness, at: DateTime<Utc>) -> Vec<String> {
    h.clock.set(at);
    h.run().await.1
}

/// An album of `tracks` files from `PEER`: every file but the last finished and bound, the last
/// still running with a partial file. Then the album stall limit's reset: the peer recorded as
/// failed and `reset_album_for_retry`. Returns the finished files, the partial file and the time
/// of the reset.
async fn album_reset_after_a_partial_download(
    tracks: usize,
) -> (Harness, Vec<PathBuf>, PathBuf, DateTime<Utc>) {
    let h = Harness::new();
    h.text_source("Albums", SearchMode::Album, &["Autechre - Amber"])
        .await;
    offer_album(&h, PEER, "Autechre", "Amber", tracks);
    h.run().await;
    let mut transfers = h.slskd.active_transfers().expect("transfers");
    transfers.sort_by(|a, b| a.filename.as_str().cmp(b.filename.as_str()));
    let (running, done) = transfers.split_last().expect("album transfers");
    let mut finished = Vec::new();
    for transfer in done {
        h.slskd
            .drive_transfer(
                &transfer.id,
                TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
            )
            .expect("finish");
        finished.push(h.stage(transfer.filename.as_str(), transfer.size));
    }
    h.slskd
        .drive_transfer(
            &running.id,
            TransferStep::Progress {
                bytes_transferred: 1_000,
            },
        )
        .expect("progress");
    let partial = write_partial(&h, running);
    a_poll_interval_later(&h);
    h.run().await;
    let album = h.song_titled("Amber");
    assert_eq!(album.status, SongStatus::Downloading);
    let downloaded = h
        .store
        .get_album_files(&album.source_id)
        .expect("album files")
        .into_iter()
        .filter(|file| file.status == AlbumFileStatus::Downloaded)
        .count();
    assert_eq!(
        downloaded,
        done.len(),
        "the poll recorded every finished file"
    );
    h.store
        .add_failed_peer(&album.source_id, &username(PEER))
        .expect("failed peer");
    h.lifecycle
        .reset_album_for_retry(&album.source_id, true)
        .expect("reset as the album stall limit does");
    finished.sort();
    let reset_at = h.clock.now_utc();
    (h, finished, partial, reset_at)
}

/// M1: the album's finished files stay for 6 days 23 hours after the reset and go at 7 days,
/// with their emptied folder. The partial file of the running transfer has no binding and stays.
/// The album stall limit and a file that fails after its third album file retry reach this
/// reset. A first file failure no longer does: the album waits for an album file retry.
async fn an_album_reset_after_a_partial_download_loses_its_finished_files_seven_days_after_the_reset(
) {
    let (h, finished, partial, reset_at) = album_reset_after_a_partial_download(3).await;
    run_at(&h, reset_at + days_hours(6, 23)).await;
    assert_eq!(
        staging_files(&h),
        (finished.clone(), vec![partial.clone()]),
        "kept at 6 days 23 hours"
    );
    let lines = run_at(&h, reset_at + TimeDelta::days(7)).await;
    assert_eq!(
        staging_files(&h),
        (Vec::new(), vec![partial]),
        "gone at 7 days"
    );
    assert!(
        !h.downloads.join("Amber").exists(),
        "the emptied album folder went too"
    );
    let album = h.song_titled("Amber").source_id;
    for file in &finished {
        let deleted: Vec<_> = lines_with(&lines, "abandoned staged file deleted")
            .into_iter()
            .filter(|line| line.contains(&*file.to_string_lossy()) && line.contains(album.as_str()))
            .collect();
        assert_eq!(
            deleted.len(),
            1,
            "one engine.log line names the song and {}",
            file.display()
        );
    }
}

/// A finished track that delivery has not placed yet (the dest sentinel does not match).
async fn finished_undelivered_track() -> (Harness, SongId, PathBuf) {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    break_sentinel(&h);
    h.run().await;
    let staged = h.finish_transfers().remove(0);
    a_poll_interval_later(&h);
    h.run().await;
    let song = h.song_titled(BOC.1);
    assert_eq!(song.status, SongStatus::Downloaded);
    (h, song.source_id, staged)
}

/// Remove of a finished track: the file stays 6 days 23 hours and goes at 7 days.
async fn a_removed_finished_track_loses_its_staged_file_seven_days_after_the_remove() {
    let (h, song, staged) = finished_undelivered_track().await;
    remove_on_downloads_page(&h, &song).await;
    let removed_at = h.clock.now_utc();
    run_at(&h, removed_at + days_hours(6, 23)).await;
    assert_eq!(
        staging_files(&h),
        (vec![staged.clone()], Vec::new()),
        "kept at 6 days 23 hours"
    );
    let lines = run_at(&h, removed_at + TimeDelta::days(7)).await;
    assert_eq!(
        staging_files(&h),
        (Vec::new(), Vec::new()),
        "gone at 7 days"
    );
    let deleted = lines_with(&lines, "abandoned staged file deleted");
    assert_eq!(deleted.len(), 1);
    assert!(deleted[0].contains(song.as_str()) && deleted[0].contains(&*staged.to_string_lossy()));
}

/// Remove of a running track: the staging delete rule's `Unfinished` reason deletes its partial
/// file at once.
async fn a_removed_running_track_loses_its_partial_file_at_once() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    h.run().await;
    let transfer = h.slskd.active_transfers().expect("transfers").remove(0);
    h.slskd
        .drive_transfer(
            &transfer.id,
            TransferStep::Progress {
                bytes_transferred: 1_000,
            },
        )
        .expect("progress");
    write_partial(&h, &transfer);
    remove_on_downloads_page(&h, &h.song_titled(BOC.1).source_id).await;
    assert_eq!(staging_files(&h), (Vec::new(), Vec::new()));
}

/// Remove of a track whose finished file slskd could not move: the complete file in
/// `incomplete/` is bound like a moved one, stays 6 days 23 hours and goes at 7 days.
async fn a_removed_track_slskd_could_not_move_loses_its_file_seven_days_after_the_remove() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    h.offer_tracks(&[BOC]);
    break_sentinel(&h);
    h.run().await;
    let transfer = h.slskd.active_transfers().expect("transfers").remove(0);
    let complete = h.finish_with_failed_move(&transfer);
    a_poll_interval_later(&h);
    h.run().await;
    let song = h.song_titled(BOC.1);
    assert_eq!(song.status, SongStatus::Downloaded);
    remove_on_downloads_page(&h, &song.source_id).await;
    let removed_at = h.clock.now_utc();
    run_at(&h, removed_at + days_hours(6, 23)).await;
    assert_eq!(
        staging_files(&h),
        (Vec::new(), vec![complete]),
        "kept at 6 days 23 hours"
    );
    run_at(&h, removed_at + TimeDelta::days(7)).await;
    assert_eq!(
        staging_files(&h),
        (Vec::new(), Vec::new()),
        "gone at 7 days"
    );
}

/// Files no binding names: the owner's own, the legacy setup's, slskd's leftovers. They stay
/// whatever the time, and the engine logs their count once per launch with the two folders and
/// no file name.
async fn a_staged_file_no_binding_names_is_kept_forever_and_counted_once_per_launch() {
    let h = Harness::new();
    let leftover = h.downloads.join("Old Stack").join("01 - Leftover.flac");
    let partial = h
        .incomplete
        .join("someone")
        .join("Folder")
        .join("02 - Partial.flac");
    for path in [&leftover, &partial] {
        fs::create_dir_all(path.parent().expect("parent")).expect("folder");
        fs::write(path, audio_bytes("leftover", 4_096)).expect("file");
    }
    let start = h.clock.now_utc();
    let first = run_at(&h, start + TimeDelta::days(8)).await;
    let second = run_at(&h, start + TimeDelta::days(400)).await;
    assert_eq!(
        staging_files(&h),
        (vec![leftover.clone()], vec![partial.clone()])
    );
    let counted: Vec<&String> = first
        .iter()
        .chain(second.iter())
        .filter(|line| line.contains("staged files no binding names"))
        .collect();
    assert_eq!(counted.len(), 1, "one line per launch: {counted:?}");
    let line = counted[0];
    assert!(line.contains("count=2"), "{line}");
    assert!(line.contains(&*h.downloads.to_string_lossy()), "{line}");
    assert!(line.contains(&*h.incomplete.to_string_lossy()), "{line}");
    assert!(
        !line.contains("Leftover") && !line.contains("Partial"),
        "no file name: {line}"
    );
}

/// A `downloaded` song as the Phase 6 importer leaves it, removed before delivery: its file has
/// no binding, so it stays.
async fn an_imported_downloaded_song_removed_before_delivery_keeps_its_file() {
    let h = Harness::new();
    h.text_source("Crate A", SearchMode::Track, &[&line(BOC)])
        .await;
    let remote = track_remote(BOC.0, BOC.1, BOC.2, BOC.3);
    let staged = h.stage(&remote, SIZE);
    h.db.transaction(|tx| {
        tx.execute(
            "UPDATE songs SET status = 'downloaded', slsk_username = ?1, selected_filename = ?2,
                 selected_format = 'mp3', local_path = ?3, selected_size = NULL",
            rusqlite::params![PEER, remote, staged.to_string_lossy()],
        )?;
        Ok::<_, soulsync_core::app_db::AppDbError>(())
    })
    .expect("leave the row as the importer does");
    let song = h.song_titled(BOC.1).source_id;
    remove_on_downloads_page(&h, &song).await;
    let removed_at = h.clock.now_utc();
    run_at(&h, removed_at + TimeDelta::days(8)).await;
    run_at(&h, removed_at + TimeDelta::days(30)).await;
    assert_eq!(staging_files(&h), (vec![staged], Vec::new()));
}

/// 25 abandoned files: 20 go in one run, which logs the 5 it held back, and 5 in the next.
async fn twenty_five_abandoned_files_go_twenty_per_run() {
    let (h, finished, partial, reset_at) = album_reset_after_a_partial_download(26).await;
    assert_eq!(finished.len(), 25);
    let lines = run_at(&h, reset_at + TimeDelta::days(7)).await;
    assert_eq!(
        staging_files(&h),
        (finished[20..].to_vec(), vec![partial.clone()])
    );
    assert_eq!(
        lines_with(&lines, "abandoned staged file deleted").len(),
        20
    );
    let held = lines_with(&lines, "abandoned staged files held back");
    assert_eq!(held.len(), 1, "{held:?}");
    assert!(held[0].contains("held_back=5"), "{}", held[0]);
    let (_, next) = h.run().await;
    assert_eq!(staging_files(&h), (Vec::new(), vec![partial]));
    assert_eq!(lines_with(&next, "abandoned staged file deleted").len(), 5);
    assert!(lines_with(&next, "abandoned staged files held back").is_empty());
}

/// A released file that changed size since slskd wrote it is not the file the engine bound, so
/// it stays.
async fn a_released_file_whose_size_changed_is_kept() {
    let (h, finished, partial, reset_at) = album_reset_after_a_partial_download(3).await;
    let mut grown = fs::read(&finished[0]).expect("bytes");
    grown.extend_from_slice(b"tag block written later");
    fs::write(&finished[0], &grown).expect("grow the file");
    run_at(&h, reset_at + TimeDelta::days(8)).await;
    assert_eq!(
        staging_files(&h),
        (vec![finished[0].clone()], vec![partial])
    );
    assert_eq!(fs::read(&finished[0]).expect("kept bytes"), grown);
}

/// Within 7 days of the album's release a new song queues the same remote file from the same
/// peer. That song holds the binding again, so its file stays; the other released file goes.
async fn a_released_file_a_new_song_queues_again_is_kept() {
    let (h, finished, partial, reset_at) = album_reset_after_a_partial_download(3).await;
    h.text_source("Crate A", SearchMode::Track, &["Autechre - Track 1"])
        .await;
    let mut again = track_response(PEER, "Autechre", "Track 1", "Amber", "flac");
    again.files[0].filename = remote_path(r"@@share\Music\Autechre\Amber\01 - Track 1.flac");
    h.slskd
        .set_search_responses("Autechre Track 1", vec![again])
        .expect("search responses");
    run_at(&h, reset_at + TimeDelta::days(1)).await;
    assert_eq!(h.song_titled("Track 1").status, SongStatus::Queued);
    run_at(&h, reset_at + TimeDelta::days(8)).await;
    assert_eq!(
        staging_files(&h),
        (vec![finished[0].clone()], vec![partial])
    );
}

/// The engine stopped after deleting a file and before forgetting its binding. The next run
/// finds the file gone and forgets the binding, so a later file at the same path, which no
/// binding names, stays.
async fn a_crash_between_the_delete_and_the_binding_update_converges_on_the_next_run() {
    let (h, finished, partial, reset_at) = album_reset_after_a_partial_download(2).await;
    let bytes = fs::read(&finished[0]).expect("bytes");
    h.clock.set(reset_at + TimeDelta::days(7));
    fs::remove_file(&finished[0]).expect("the delete before the crash");
    let (_, lines) = h.run().await;
    assert!(
        lines_with(&lines, "pipeline run error").is_empty(),
        "{lines:?}"
    );
    assert_eq!(
        lines_with(&lines, "abandoned staged file already gone").len(),
        1,
        "the run forgot the binding of the missing file"
    );
    fs::create_dir_all(finished[0].parent().expect("parent")).expect("folder");
    fs::write(&finished[0], &bytes).expect("a later file at the same path");
    run_at(&h, reset_at + TimeDelta::days(30)).await;
    assert_eq!(
        staging_files(&h),
        (vec![finished[0].clone()], vec![partial])
    );
}

/// Attack: two songs share one transfer through a skipped enqueue. Removing one leaves the
/// other holding the file, so it stays past 7 days.
async fn a_shared_file_stays_while_the_other_song_holds_it() {
    let h = two_songs_on_one_transfer().await;
    break_sentinel(&h);
    h.run().await;
    let staged = h.finish_transfers();
    h.run().await;
    assert_eq!(h.song_titled("Roygbiv").status, SongStatus::Downloaded);
    let removed = h.song_titled("Roygbiv Music").source_id;
    remove_on_downloads_page(&h, &removed).await;
    let removed_at = h.clock.now_utc();
    run_at(&h, removed_at + TimeDelta::days(8)).await;
    assert_eq!(h.song_titled("Roygbiv").status, SongStatus::Downloaded);
    assert_eq!(staging_files(&h), (staged, Vec::new()));
}

/// Attack: a symlink to the owner's file put where a released file was. The rule never follows
/// a symlink, so the link and its target stay; the other released file goes.
async fn a_symlink_at_a_released_path_is_never_followed() {
    let (h, finished, partial, reset_at) = album_reset_after_a_partial_download(3).await;
    let owner = h.dest.parent().expect("music folder").join("Owner.flac");
    fs::write(&owner, b"owner bytes").expect("owner file");
    fs::remove_file(&finished[0]).expect("remove");
    std::os::unix::fs::symlink(&owner, &finished[0]).expect("symlink");
    run_at(&h, reset_at + TimeDelta::days(8)).await;
    assert_eq!(fs::read(&owner).expect("owner file kept"), b"owner bytes");
    assert!(fs::symlink_metadata(&finished[0]).is_ok(), "the link stays");
    assert_eq!(
        staging_files(&h),
        (vec![finished[0].clone()], vec![partial])
    );
}

/// An album of `tracks` files from `PEER`: every file but the last finished, the last failed by
/// the peer. One run records the finished files and the failure, so the last file waits for its
/// first album file retry. Returns the finished files, the waiting file's remote path, the time
/// of the failure, and that run's outcome and lines.
async fn album_with_a_file_waiting_for_a_retry(
    tracks: usize,
) -> (
    Harness,
    Vec<PathBuf>,
    String,
    DateTime<Utc>,
    PipelineRunOutcome,
    Vec<String>,
) {
    let h = Harness::new();
    h.text_source("Albums", SearchMode::Album, &["Autechre - Amber"])
        .await;
    offer_album(&h, PEER, "Autechre", "Amber", tracks);
    h.run().await;
    let mut transfers = h.slskd.active_transfers().expect("transfers");
    transfers.sort_by(|a, b| a.filename.as_str().cmp(b.filename.as_str()));
    let (failing, done) = transfers.split_last().expect("album transfers");
    let mut finished = Vec::new();
    for transfer in done {
        h.slskd
            .drive_transfer(
                &transfer.id,
                TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
            )
            .expect("finish");
        finished.push(h.stage(transfer.filename.as_str(), transfer.size));
    }
    h.slskd
        .drive_transfer(
            &failing.id,
            TransferStep::Fail {
                end: TransferEnd::Aborted,
                exception: "Transfer aborted: size".to_string(),
            },
        )
        .expect("fail");
    a_poll_interval_later(&h);
    let (outcome, lines) = h.run().await;
    let failed_at = h.clock.now_utc();
    let album = h.song_titled("Amber");
    assert_eq!(album.status, SongStatus::Downloading);
    let statuses: Vec<AlbumFileStatus> = h
        .store
        .get_album_files(&album.source_id)
        .expect("album files")
        .iter()
        .map(|file| file.status)
        .collect();
    let mut expected = vec![AlbumFileStatus::Downloaded; done.len()];
    expected.push(AlbumFileStatus::Failed);
    assert_eq!(statuses, expected, "the last file waits for its retry");
    finished.sort();
    (
        h,
        finished,
        failing.filename.as_str().to_string(),
        failed_at,
        outcome,
        lines,
    )
}

/// The finished files of an album whose last file waits for an album file retry stay staged
/// and bound: a run 8 days after the failure deletes none of them.
async fn an_album_file_waiting_for_a_retry_keeps_the_finished_files_staged_and_bound() {
    let (h, finished, _, failed_at, _, _) = album_with_a_file_waiting_for_a_retry(3).await;

    let lines = run_at(&h, failed_at + TimeDelta::days(8)).await;

    assert_eq!(staging_files(&h).0, finished, "kept after 8 days");
    assert!(
        lines_with(&lines, "abandoned staged file deleted").is_empty(),
        "{lines:#?}"
    );
    assert_eq!(h.song_titled("Amber").status, SongStatus::Downloading);
    let root = h.downloads.parent().expect("slskd folder");
    let kept: Vec<(String, String, bool)> = finished
        .iter()
        .map(|path| {
            let below = path.strip_prefix(root).expect("below the slskd folder");
            (below.display().to_string(), PEER.to_string(), false)
        })
        .collect();
    let bound: Vec<(String, String, bool)> = bindings(&h)
        .into_iter()
        .filter(|(path, _, _)| kept.iter().any(|(kept_path, _, _)| kept_path == path))
        .collect();
    assert_eq!(bound, kept, "every binding of a kept file stays unreleased");
}

#[tokio::test]
async fn an_album_file_waiting_for_a_retry_is_not_a_run_error() {
    let (_, _, _, _, outcome, lines) = album_with_a_file_waiting_for_a_retry(3).await;

    assert_ne!(outcome.level, HeadlineLevel::Error, "{}", outcome.headline);
    assert!(
        lines
            .iter()
            .all(|line| !line.contains("pipeline run error")),
        "{lines:#?}"
    );
}

#[tokio::test]
async fn an_album_with_a_failed_file_is_delivered_whole_after_the_retry() {
    let (h, finished, waiting, failed_at, _, _) = album_with_a_file_waiting_for_a_retry(3).await;

    run_at(&h, failed_at + TimeDelta::hours(1)).await;
    let retried = h.slskd.active_transfers().expect("active transfers");
    assert_eq!(retried.len(), 1, "only the waiting file is enqueued again");
    assert_eq!(retried[0].username.as_str(), PEER);
    assert_eq!(retried[0].filename.as_str(), waiting);
    h.finish_transfers();
    a_poll_interval_later(&h);
    let (outcome, _) = h.run().await;

    assert_eq!(outcome.counts.delivered, 1);
    assert_eq!(h.song_titled("Amber").status, SongStatus::Delivered);
    let album_dir = h.dest.join("Albums").join("Autechre - Amber");
    for n in 1..=3 {
        let delivered = album_dir.join(format!("{n:02} - Track {n}.flac"));
        assert!(
            delivered.exists(),
            "{delivered:?} in {:?}",
            list_tree(&h.dest)
        );
    }
    for file in &finished {
        assert!(!file.exists(), "delivery took {file:?} from staging");
    }
}

const ABANDONED_ROWS: &[(&str, SharedRuleRow)] = &[
    ("Remove of a finished track", || {
        Box::pin(a_removed_finished_track_loses_its_staged_file_seven_days_after_the_remove())
    }),
    ("Remove of a running track", || {
        Box::pin(a_removed_running_track_loses_its_partial_file_at_once())
    }),
    ("Remove of a track slskd could not move", || {
        Box::pin(a_removed_track_slskd_could_not_move_loses_its_file_seven_days_after_the_remove())
    }),
    ("an album reset after a partial download", || {
        Box::pin(an_album_reset_after_a_partial_download_loses_its_finished_files_seven_days_after_the_reset())
    }),
    ("a file no binding names", || {
        Box::pin(a_staged_file_no_binding_names_is_kept_forever_and_counted_once_per_launch())
    }),
    ("an imported downloaded song, removed", || {
        Box::pin(an_imported_downloaded_song_removed_before_delivery_keeps_its_file())
    }),
    ("25 abandoned files, 20 per run", || {
        Box::pin(twenty_five_abandoned_files_go_twenty_per_run())
    }),
    ("a released file whose size changed", || {
        Box::pin(a_released_file_whose_size_changed_is_kept())
    }),
    ("a released file a new song queues again", || {
        Box::pin(a_released_file_a_new_song_queues_again_is_kept())
    }),
    ("a crash between the delete and the binding update", || {
        Box::pin(a_crash_between_the_delete_and_the_binding_update_converges_on_the_next_run())
    }),
    ("a shared file, one song removed", || {
        Box::pin(a_shared_file_stays_while_the_other_song_holds_it())
    }),
    ("a symlink at a released path", || {
        Box::pin(a_symlink_at_a_released_path_is_never_followed())
    }),
    ("an album file waiting for a retry", || {
        Box::pin(an_album_file_waiting_for_a_retry_keeps_the_finished_files_staged_and_bound())
    }),
];

#[tokio::test]
async fn the_staging_delete_rule_holds_for_removed_reset_and_abandoned_files() {
    let mut failures = Vec::new();
    for (name, row) in ABANDONED_ROWS {
        if let Err(err) = tokio::spawn(row()).await {
            let cause = match err.try_into_panic() {
                Ok(panic) => panic
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_string()))
                    .unwrap_or_default(),
                Err(err) => err.to_string(),
            };
            failures.push(format!("{name}: {cause}"));
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} rows failed:\n{}",
        failures.len(),
        ABANDONED_ROWS.len(),
        failures.join("\n")
    );
}

// ---------------------------------------------------------------------------------------------
// Staged files older than the transfer
// ---------------------------------------------------------------------------------------------
//
// slskd moves a finished download with `File.Move` (`FileService.cs:573`), which keeps the
// modification time of its last write. A file at a transfer's finished location that was written
// before the song was queued is therefore not that transfer's download, whatever its name, size or
// binding. Each test below repeats the attempt to show that nothing piles up in staging.

/// Every staged binding as `(path below the staging folder, peer, released)`, sorted.
fn bindings(h: &Harness) -> Vec<(String, String, bool)> {
    let root = h.downloads.parent().expect("slskd folder").to_path_buf();
    h.db.read(|conn| {
        let mut stmt = conn.prepare(
            "SELECT local_path, peer, released_at IS NOT NULL FROM staged_bindings
             ORDER BY local_path",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok::<_, soulsync_core::app_db::AppDbError>(rows)
    })
    .expect("staged bindings")
    .into_iter()
    .map(|(path, peer, released)| {
        let below = PathBuf::from(&path)
            .strip_prefix(&root)
            .map(|p| p.display().to_string())
            .unwrap_or(path);
        (below, peer, released)
    })
    .collect()
}

fn full(marker: u8) -> Option<Vec<u8>> {
    Some(vec![marker; usize::try_from(SIZE).expect("size")])
}

fn intro_ticks(h: &Harness, ticks: u64) -> PathBuf {
    h.downloads
        .join("Greatest Hits")
        .join(format!("01 - Intro_{ticks}.flac"))
}

/// Put the song at the edge of the 24 h stall limit, as a day of waiting on a file would.
fn at_stall_limit(h: &Harness, song: &SongRecord, bytes: u64) {
    h.store
        .record_stall_progress(
            &song.source_id,
            &soulsync_sync::songs::StallProgressUpdate {
                stall_check_bytes: Some(bytes),
                stall_check_time: Some(h.clock.now_utc().to_rfc3339()),
                stall_active_secs: i64::try_from(pacing::TRACK_STALL_ACTIVE.as_secs())
                    .expect("secs")
                    - 1,
            },
        )
        .expect("stall progress");
}

/// A1: a file of the same size at the song's finished name, written a day before the song was
/// queued (an old-stack leftover), is never a candidate. Each download of the song takes its own
/// tick-suffixed file, and staging keeps only the leftover, attempt after attempt.
#[tokio::test]
async fn a_same_size_file_written_before_the_song_was_queued_never_blocks_its_download() {
    let h = Harness::new();
    let exact = intro_exact(&h);
    fs::create_dir_all(exact.parent().expect("parent")).expect("folder");
    fs::write(&exact, vec![9u8; usize::try_from(SIZE).expect("size")]).expect("leftover");
    written_at(&exact, start_time() - TimeDelta::days(1));
    h.slskd
        .set_default_search_responses(vec![intro_response(PEER_A, AUTECHRE_INTRO)])
        .expect("search responses");
    let titles = [
        "Autechre - Intro",
        "Autechre - Intro Music",
        "Autechre - Intro Hits",
    ];
    for (attempt, title) in titles.iter().enumerate() {
        let attempt = u64::try_from(attempt).expect("attempt");
        h.text_source(&format!("Crate {attempt}"), SearchMode::Track, &[title])
            .await;
        h.run().await;
        let queued: Vec<_> = h
            .songs()
            .into_iter()
            .filter(|song| song.status == SongStatus::Queued)
            .collect();
        assert_eq!(queued.len(), 1, "attempt {attempt}: one song queued");
        h.clock.advance(Duration::from_secs(10));
        let marker = u8::try_from(attempt + 1).expect("marker");
        finish_into(
            &h,
            &transfer_from(&h, PEER_A),
            &intro_ticks(&h, 639_012_345_678_900_000 + attempt),
            marker,
        );
        let (_, lines) = h.run().await;
        assert!(
            lines_with(&lines, "cannot tell which finished file").is_empty(),
            "attempt {attempt}"
        );
        let song = h
            .songs()
            .into_iter()
            .find(|s| s.source_id == queued[0].source_id)
            .expect("song");
        assert_eq!(song.status, SongStatus::Delivered, "attempt {attempt}");
        assert_eq!(
            delivered_bytes(&h, "Autechre"),
            full(marker),
            "attempt {attempt}"
        );
        assert_eq!(
            staging_files(&h),
            (vec![exact.clone()], Vec::new()),
            "attempt {attempt}"
        );
        assert_eq!(bindings(&h), Vec::new(), "attempt {attempt}");
        h.clock.advance(Duration::from_secs(60));
    }
    assert_eq!(
        fs::read(&exact).ok(),
        full(9),
        "the leftover is kept untouched"
    );
}

/// The bytes of the library file delivered for `song`, read through its `delivered_path`.
fn song_bytes(h: &Harness, song: &SongId) -> Option<Vec<u8>> {
    let record = h.songs().into_iter().find(|s| s.source_id == *song)?;
    fs::read(h.dest.join(record.delivered_path?)).ok()
}

/// Queue `title` from `peer` through a new source, finish its transfer at `path` with `marker`
/// bytes 10 s later, run, and return the song.
async fn download_into(
    h: &Harness,
    crate_name: &str,
    title: &str,
    response: SearchResponse,
    path: &Path,
    marker: u8,
) -> SongId {
    let peer = response.username.as_str().to_string();
    h.slskd
        .set_default_search_responses(vec![response])
        .expect("search responses");
    h.text_source(crate_name, SearchMode::Track, &[title]).await;
    h.run().await;
    h.clock.advance(Duration::from_secs(10));
    finish_into(h, &transfer_from(h, &peer), path, marker);
    let song = h
        .songs()
        .into_iter()
        .find(|s| s.status == SongStatus::Queued)
        .expect("a queued song")
        .source_id;
    h.run().await;
    h.clock.advance(Duration::from_secs(60));
    song
}

/// A3: two clashing transfers that finish 0.5 s apart bind neither file, since slskd's moves can
/// swap. The stall limit ends it: each song fails over to another peer, and that download is
/// provable because the two unbound files predate the new queue time. Staging keeps the two
/// unbound files and nothing more, attempt after attempt.
#[tokio::test]
async fn two_finishes_half_a_second_apart_bind_neither_file_and_the_next_attempts_deliver() {
    let h = two_intros_from_two_peers().await;
    finish_into(&h, &transfer_from(&h, PEER_A), &intro_exact(&h), 1);
    h.clock.advance(Duration::from_millis(500));
    finish_into(&h, &transfer_from(&h, PEER_B), &intro_suffixed(&h), 2);
    for _ in 0..2 {
        h.run().await;
    }
    let unprovable = vec![intro_exact(&h), intro_suffixed(&h)];
    let autechre = intro_song(&h, "Autechre").source_id;
    let seefeel = intro_song(&h, "Seefeel").source_id;
    assert_eq!(intro_song(&h, "Autechre").status, SongStatus::Queued);
    assert_eq!(intro_song(&h, "Seefeel").status, SongStatus::Queued);
    assert_eq!(staging_files(&h), (unprovable.clone(), Vec::new()));
    assert_eq!(bindings(&h), Vec::new());
    assert_eq!(
        list_tree(&h.dest)
            .iter()
            .filter(|p| p.extension().is_some_and(|e| e == "flac"))
            .count(),
        0
    );

    // The stall limit: each song fails over to another peer of the same file name.
    h.slskd
        .set_default_search_responses(vec![
            intro_response("peer c", AUTECHRE_INTRO),
            intro_response("peer d", SEEFEEL_INTRO),
        ])
        .expect("search responses");
    for song in [&autechre, &seefeel] {
        let record = h
            .songs()
            .into_iter()
            .find(|s| s.source_id == *song)
            .expect("song");
        at_stall_limit(&h, &record, SIZE);
    }
    h.clock.advance(Duration::from_secs(10));
    for _ in 0..2 {
        h.run().await;
    }
    h.clock.advance(Duration::from_secs(10));
    finish_into(
        &h,
        &transfer_from(&h, "peer c"),
        &intro_ticks(&h, 639_012_345_679_000_001),
        3,
    );
    h.clock.advance(Duration::from_secs(10));
    finish_into(
        &h,
        &transfer_from(&h, "peer d"),
        &intro_ticks(&h, 639_012_345_679_000_002),
        4,
    );
    for _ in 0..2 {
        h.run().await;
    }
    assert_eq!(intro_song(&h, "Autechre").status, SongStatus::Delivered);
    assert_eq!(intro_song(&h, "Seefeel").status, SongStatus::Delivered);
    assert_eq!(song_bytes(&h, &autechre), full(3));
    assert_eq!(song_bytes(&h, &seefeel), full(4));
    assert_eq!(staging_files(&h), (unprovable.clone(), Vec::new()));
    assert_eq!(bindings(&h), Vec::new());

    // A second and a third download into the same folder each deliver and leave nothing.
    for (attempt, ticks, title) in [
        (5u8, 639_012_345_679_000_003u64, "Seefeel - Intro Music"),
        (6, 639_012_345_679_000_004, "Seefeel - Intro Hits"),
    ] {
        let song = download_into(
            &h,
            &format!("Crate {attempt}"),
            title,
            intro_response("peer d", SEEFEEL_INTRO),
            &intro_ticks(&h, ticks),
            attempt,
        )
        .await;
        let record = h
            .songs()
            .into_iter()
            .find(|s| s.source_id == song)
            .expect("song");
        assert_eq!(record.status, SongStatus::Delivered, "attempt {attempt}");
        assert_eq!(song_bytes(&h, &song), full(attempt), "attempt {attempt}");
        assert_eq!(
            staging_files(&h),
            (unprovable.clone(), Vec::new()),
            "attempt {attempt}"
        );
        assert_eq!(bindings(&h), Vec::new(), "attempt {attempt}");
    }
}

/// A4: slskd restarts with an empty transfer list after two clashing transfers finished 10 s
/// apart. No row orders the two files, so neither is bound and nothing is delivered. The missing
/// rows end it: each song fails over, and the new downloads are provable because the two
/// unbound files predate the new queue time.
#[tokio::test]
async fn a_clash_then_an_empty_transfer_list_binds_neither_file_and_the_next_attempts_deliver() {
    let h = two_intros_from_two_peers().await;
    finish_into(&h, &transfer_from(&h, PEER_A), &intro_exact(&h), 1);
    h.clock.advance(Duration::from_secs(10));
    finish_into(&h, &transfer_from(&h, PEER_B), &intro_suffixed(&h), 2);
    h.slskd.set_downloads(Vec::new()).expect("empty list");
    h.slskd
        .set_default_search_responses(vec![
            intro_response("peer c", AUTECHRE_INTRO),
            intro_response("peer d", SEEFEEL_INTRO),
        ])
        .expect("search responses");
    let autechre = intro_song(&h, "Autechre").source_id;
    let seefeel = intro_song(&h, "Seefeel").source_id;
    for _ in 0..3 {
        h.clock.advance(Duration::from_secs(10));
        h.run().await;
    }
    let unprovable = vec![intro_exact(&h), intro_suffixed(&h)];
    assert_eq!(staging_files(&h), (unprovable.clone(), Vec::new()));
    assert_eq!(bindings(&h), Vec::new());
    assert_eq!(song_bytes(&h, &autechre), None);
    assert_eq!(song_bytes(&h, &seefeel), None);
    assert_eq!(
        intro_song(&h, "Autechre")
            .slsk_username
            .as_ref()
            .map(|p| p.as_str().to_string()),
        Some("peer c".to_string())
    );
    assert_eq!(
        intro_song(&h, "Seefeel")
            .slsk_username
            .as_ref()
            .map(|p| p.as_str().to_string()),
        Some("peer d".to_string())
    );

    h.clock.advance(Duration::from_secs(10));
    finish_into(
        &h,
        &transfer_from(&h, "peer c"),
        &intro_ticks(&h, 639_012_345_679_000_001),
        3,
    );
    h.clock.advance(Duration::from_secs(10));
    finish_into(
        &h,
        &transfer_from(&h, "peer d"),
        &intro_ticks(&h, 639_012_345_679_000_002),
        4,
    );
    for _ in 0..2 {
        h.run().await;
    }
    assert_eq!(intro_song(&h, "Autechre").status, SongStatus::Delivered);
    assert_eq!(intro_song(&h, "Seefeel").status, SongStatus::Delivered);
    assert_eq!(song_bytes(&h, &autechre), full(3));
    assert_eq!(song_bytes(&h, &seefeel), full(4));
    assert_eq!(staging_files(&h), (unprovable.clone(), Vec::new()));
    assert_eq!(bindings(&h), Vec::new());

    for (attempt, ticks, title) in [
        (5u8, 639_012_345_679_000_003u64, "Autechre - Intro Music"),
        (6, 639_012_345_679_000_004, "Autechre - Intro Hits"),
    ] {
        let song = download_into(
            &h,
            &format!("Crate {attempt}"),
            title,
            intro_response("peer c", AUTECHRE_INTRO),
            &intro_ticks(&h, ticks),
            attempt,
        )
        .await;
        let record = h
            .songs()
            .into_iter()
            .find(|s| s.source_id == song)
            .expect("song");
        assert_eq!(record.status, SongStatus::Delivered, "attempt {attempt}");
        assert_eq!(song_bytes(&h, &song), full(attempt), "attempt {attempt}");
        assert_eq!(
            staging_files(&h),
            (unprovable.clone(), Vec::new()),
            "attempt {attempt}"
        );
        assert_eq!(bindings(&h), Vec::new(), "attempt {attempt}");
    }
}

/// A6: Remove of a finished, undelivered track keeps its released, bound file for 7 days. A new
/// song queues the same remote file from the same peer within that week, and slskd moves the new
/// download to a tick-suffixed name. The new song takes its own download, not the removed song's
/// older file. The new song holds the older file through its transfer while it waits and lets go
/// of it when it is delivered. The older file goes 7 days later, and a Retry of the removed song
/// then downloads to the free name and delivers. Staging ends empty.
#[tokio::test]
async fn a_song_queued_within_seven_days_of_a_remove_takes_its_own_download_not_the_older_file() {
    let (h, removed, staged) = finished_undelivered_track().await;
    remove_on_downloads_page(&h, &removed).await;
    h.clock.advance(Duration::from_secs(3600));
    let dest_path = DestRootPath::from_path(h.dest.clone()).expect("dest root path");
    let sentinel = match adopt_or_create(&dest_path).expect("sentinel") {
        SentinelOutcome::Created(s) | SentinelOutcome::Adopted(s) => s,
    };
    h.settings
        .set_dest_root(&dest_path, &sentinel.volume_uuid)
        .expect("restore the dest root");
    let name = staged
        .file_name()
        .expect("name")
        .to_string_lossy()
        .into_owned();
    let (stem, ext) = name.rsplit_once('.').expect("extension");
    let own = staged.with_file_name(format!("{stem}_{CLASH_TICKS}.{ext}"));
    let second = download_into(
        &h,
        "Crate B",
        "Boards of Canada - Roygbiv Music",
        track_response(PEER, BOC.0, BOC.1, BOC.2, BOC.3),
        &own,
        7,
    )
    .await;
    h.run().await;
    let delivered_at = h.clock.now_utc();
    let record = h
        .songs()
        .into_iter()
        .find(|s| s.source_id == second)
        .expect("song");
    assert_eq!(record.status, SongStatus::Delivered);
    assert_eq!(
        song_bytes(&h, &second),
        Some(vec![7; usize::try_from(SIZE).expect("size")])
    );
    assert_eq!(staging_files(&h), (vec![staged.clone()], Vec::new()));
    let folder = staged
        .parent()
        .expect("parent")
        .file_name()
        .expect("folder")
        .to_string_lossy()
        .into_owned();
    assert_eq!(
        bindings(&h),
        vec![(format!("downloads/{folder}/{name}"), PEER.to_string(), true)],
        "only the removed song's file stays bound, released"
    );

    run_at(&h, delivered_at + days_hours(6, 23)).await;
    assert_eq!(
        staging_files(&h),
        (vec![staged.clone()], Vec::new()),
        "kept 6 days 23 hours"
    );
    run_at(&h, delivered_at + TimeDelta::days(7)).await;
    assert_eq!(
        staging_files(&h),
        (Vec::new(), Vec::new()),
        "gone at 7 days"
    );
    assert_eq!(bindings(&h), Vec::new());

    h.lifecycle
        .retry_song(&removed)
        .expect("retry the removed song");
    h.run().await;
    h.clock.advance(Duration::from_secs(10));
    finish_into(&h, &transfer_from(&h, PEER), &staged, 8);
    for _ in 0..2 {
        h.run().await;
    }
    let record = h
        .songs()
        .into_iter()
        .find(|s| s.source_id == removed)
        .expect("song");
    assert_eq!(record.status, SongStatus::Delivered);
    assert_eq!(staging_files(&h), (Vec::new(), Vec::new()));
    assert_eq!(bindings(&h), Vec::new());
}

/// N-d: the engine stops between a delivery's delete of the staged file and the update of its
/// binding, which leaves a released binding on a free path. The next transfer slskd moves to that
/// name is not the binding's file. The app polls every few minutes through the first day, then
/// once at the 7-day mark: that song is delivered from its own download, and the Abandoned reason
/// never deletes it.
#[tokio::test]
async fn a_binding_left_by_a_stop_after_a_delivery_never_deletes_the_next_download_at_its_path() {
    let h = two_intros_from_two_peers().await;
    let bound_at = delivered_with_a_stale_binding(&h).await;
    h.clock.advance(Duration::from_secs(10));
    finish_into(&h, &transfer_from(&h, PEER_B), &intro_exact(&h), 2);

    let mut lines = Vec::new();
    for _ in 0..(24 * 60 / 5) {
        h.clock.advance(Duration::from_secs(5 * 60));
        lines.extend(h.run().await.1);
    }
    lines.extend(run_at(&h, bound_at + TimeDelta::days(7) + TimeDelta::minutes(1)).await);
    assert!(lines_with(&lines, "abandoned staged file deleted").is_empty());
    let seefeel = intro_song(&h, "Seefeel");
    assert_eq!(seefeel.status, SongStatus::Delivered);
    assert_eq!(
        song_bytes(&h, &seefeel.source_id),
        full(2),
        "its own download"
    );
    assert_eq!(staging_files(&h), (Vec::new(), Vec::new()));
    assert_eq!(bindings(&h), Vec::new());
    assert_eq!(h.slskd.recorded_enqueues().expect("enqueues").len(), 2);
}

/// Delivers Autechre's intro from peer a, then leaves its binding behind as a stop between the
/// delivery's delete of the staged file and the update of its binding would: a released binding
/// on a free path. Returns the time of the binding.
async fn delivered_with_a_stale_binding(h: &Harness) -> DateTime<Utc> {
    finish_into(h, &transfer_from(h, PEER_A), &intro_exact(h), 1);
    h.run().await;
    let at = h.clock.now_utc();
    assert_eq!(intro_song(h, "Autechre").status, SongStatus::Delivered);
    assert!(!intro_exact(h).exists());
    let stamp = at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let released_by = intro_song(h, "Autechre").source_id;
    h.db.transaction(|tx| {
        tx.execute(
            "INSERT INTO staged_bindings
                 (local_path, peer, remote_path, size, bound_at, released_at, released_by)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            rusqlite::params![
                intro_exact(h).to_string_lossy(),
                PEER_A,
                AUTECHRE_INTRO,
                i64::try_from(SIZE).expect("size"),
                stamp,
                stamp,
                released_by.as_str(),
            ],
        )?;
        Ok::<_, soulsync_core::app_db::AppDbError>(())
    })
    .expect("stale binding");
    at
}

/// S1: the next download slskd moves to a path a stale binding names was written after that
/// binding, so it is not the bound file. The poll binds it to its own transfer in place of the
/// stale binding, and its song is delivered from it on the next poll, not after the 24 h stall
/// limit and a second download.
#[tokio::test]
async fn the_next_download_at_a_path_a_stale_binding_names_binds_to_its_own_transfer() {
    let h = two_intros_from_two_peers().await;
    delivered_with_a_stale_binding(&h).await;
    let stale = vec![(
        "downloads/Greatest Hits/01 - Intro.flac".to_string(),
        PEER_A.to_string(),
        true,
    )];
    assert_eq!(bindings(&h), stale);
    h.clock.advance(Duration::from_secs(10));
    finish_into(&h, &transfer_from(&h, PEER_B), &intro_exact(&h), 2);
    assert_eq!(staging_files(&h), (vec![intro_exact(&h)], Vec::new()));
    assert_eq!(bindings(&h), stale, "nothing changes before a poll");

    for step in 1..=12 {
        h.clock.advance(Duration::from_secs(5 * 60));
        h.run().await;
        let seefeel = intro_song(&h, "Seefeel");
        assert_eq!(seefeel.status, SongStatus::Delivered, "step {step}");
        assert_eq!(song_bytes(&h, &seefeel.source_id), full(2), "step {step}");
        assert_eq!(staging_files(&h), (Vec::new(), Vec::new()), "step {step}");
        assert_eq!(bindings(&h), Vec::new(), "step {step}");
    }
    let autechre = intro_song(&h, "Autechre");
    assert_eq!(autechre.status, SongStatus::Delivered);
    assert_eq!(song_bytes(&h, &autechre.source_id), full(1));
    assert_eq!(
        h.slskd.recorded_enqueues().expect("enqueues").len(),
        2,
        "no second download"
    );
}

/// N3: a Retry downloads the same remote file from the same peer to the path a stale binding of
/// that transfer still names. The new binding takes the new time, so after a Remove the Abandoned
/// reason deletes the file 7 days later instead of keeping it for good as written after its
/// binding.
#[tokio::test]
async fn a_rebind_of_the_same_transfer_takes_the_new_time() {
    let h = two_intros_from_two_peers().await;
    delivered_with_a_stale_binding(&h).await;
    break_sentinel(&h);
    let autechre = intro_song(&h, "Autechre").source_id;
    h.lifecycle.retry_song(&autechre).expect("retry");
    h.run().await;
    assert_eq!(intro_song(&h, "Autechre").status, SongStatus::Queued);
    h.clock.advance(Duration::from_secs(10 * 60));
    finish_into(&h, &transfer_from(&h, PEER_A), &intro_exact(&h), 3);
    a_poll_interval_later(&h);
    h.run().await;
    assert_eq!(intro_song(&h, "Autechre").status, SongStatus::Downloaded);
    assert_eq!(
        bindings(&h),
        vec![(
            "downloads/Greatest Hits/01 - Intro.flac".to_string(),
            PEER_A.to_string(),
            false
        )]
    );

    remove_on_downloads_page(&h, &autechre).await;
    let removed_at = h.clock.now_utc();
    let lines = run_at(&h, removed_at + TimeDelta::days(7) + TimeDelta::minutes(1)).await;
    assert_eq!(lines_with(&lines, "abandoned staged file deleted").len(), 1);
    assert_eq!(staging_files(&h), (Vec::new(), Vec::new()));
    assert_eq!(bindings(&h), Vec::new());
}

/// A: Autechre is queued again on the transfer a stale binding names. Seefeel's download from
/// peer b lands at the binding's path, and Autechre's own download lands at a tick name. A file
/// at a path bound to the song's own transfer is its own only while the binding can name it, so
/// a file written after the binding goes to the pairing by `endedAt`, and each song gets its own
/// bytes.
#[tokio::test]
async fn a_file_written_after_the_songs_own_binding_at_its_path_is_not_taken_as_its_own() {
    let h = two_intros_from_two_peers().await;
    delivered_with_a_stale_binding(&h).await;
    let autechre = intro_song(&h, "Autechre").source_id;
    h.lifecycle.retry_song(&autechre).expect("retry");
    h.run().await;
    assert_eq!(intro_song(&h, "Autechre").status, SongStatus::Queued);
    h.clock.advance(Duration::from_secs(10));
    finish_into(&h, &transfer_from(&h, PEER_B), &intro_exact(&h), 2);
    for _ in 0..3 {
        h.clock.advance(Duration::from_secs(5 * 60));
        h.run().await;
    }
    assert_eq!(intro_song(&h, "Seefeel").status, SongStatus::Queued);
    h.clock.advance(Duration::from_secs(10));
    finish_into(
        &h,
        &transfer_from(&h, PEER_A),
        &intro_ticks(&h, 639_012_345_679_000_009),
        3,
    );
    for _ in 0..3 {
        h.clock.advance(Duration::from_secs(60));
        h.run().await;
    }
    let seefeel = intro_song(&h, "Seefeel");
    assert_eq!(intro_song(&h, "Autechre").status, SongStatus::Delivered);
    assert_eq!(seefeel.status, SongStatus::Delivered);
    assert_eq!(
        song_bytes(&h, &seefeel.source_id),
        full(2),
        "Seefeel's library file holds peer b's bytes"
    );
    assert_eq!(staging_files(&h), (Vec::new(), Vec::new()));
    assert_eq!(bindings(&h), Vec::new());
}

/// A, attacked: as above, but the two transfers end 0.5 s apart, too close to tell which file
/// slskd moved first. Autechre's stale binding names no file of Autechre's, so its finished row
/// still counts when Seefeel pairs files with transfers. Neither song takes a file, and both
/// files stay for the stall limit.
#[tokio::test]
async fn transfers_too_close_to_order_at_a_path_the_songs_own_stale_binding_names_take_no_file() {
    let h = two_intros_from_two_peers().await;
    delivered_with_a_stale_binding(&h).await;
    let autechre = intro_song(&h, "Autechre").source_id;
    h.lifecycle.retry_song(&autechre).expect("retry");
    h.run().await;
    assert_eq!(intro_song(&h, "Autechre").status, SongStatus::Queued);
    h.clock.advance(Duration::from_secs(10));
    finish_into(&h, &transfer_from(&h, PEER_B), &intro_exact(&h), 2);
    h.clock.advance(Duration::from_millis(500));
    let tick = intro_ticks(&h, 639_012_345_679_000_009);
    finish_into(&h, &transfer_from(&h, PEER_A), &tick, 3);
    for _ in 0..4 {
        h.clock.advance(Duration::from_secs(60));
        h.run().await;
    }
    assert_eq!(intro_song(&h, "Autechre").status, SongStatus::Queued);
    assert_eq!(intro_song(&h, "Seefeel").status, SongStatus::Queued);
    assert_eq!(staging_files(&h), (vec![intro_exact(&h), tick], Vec::new()));
}

/// B: after a stop between a delivery's delete and its binding update, Seefeel's download lands
/// at the stale path 1 s after the binding's stored time, inside the 2 s margin. Its last write
/// is not provably before the binding's release, so the Abandoned reason keeps it 8 days later.
#[tokio::test]
async fn a_download_inside_the_margin_at_a_stale_path_is_kept_by_the_abandoned_reason() {
    let h = two_intros_from_two_peers().await;
    let bound_at = delivered_with_a_stale_binding(&h).await;
    let stored =
        DateTime::parse_from_rfc3339(&bound_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
            .expect("stored time")
            .with_timezone(&Utc);
    h.clock.advance(Duration::from_secs(10));
    finish_into(&h, &transfer_from(&h, PEER_B), &intro_exact(&h), 2);
    written_at(&intro_exact(&h), stored + TimeDelta::seconds(1));
    for _ in 0..3 {
        h.clock.advance(Duration::from_secs(5 * 60));
        h.run().await;
    }
    let lines = run_at(&h, bound_at + TimeDelta::days(8)).await;
    assert!(
        lines_with(&lines, "abandoned staged file deleted").is_empty(),
        "{:?}",
        lines_with(&lines, "abandoned staged file deleted")
    );
    assert_eq!(
        fs::read(intro_exact(&h)).ok(),
        full(2),
        "Seefeel's file is kept"
    );
}

/// E: an upgrade whose staged FLAC vanished before delivery goes back to its delivered MP3 and
/// releases the FLAC's binding in the same transaction. When the FLAC comes back, the Abandoned
/// reason deletes it by its rules: kept 6 days 23 hours after the release, deleted at 7 days.
#[tokio::test]
async fn a_restored_upgrade_releases_the_binding_of_its_vanished_flac() {
    let (h, source, song, mp3_id, _) = delivered_mp3().await;
    break_sentinel(&h);
    h.run().await;
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::UpgradeQueued);
    let staged = h.finish_transfers().remove(0);
    h.run().await;
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::Upgraded);
    let root = h.downloads.parent().expect("slskd folder").to_path_buf();
    let below = staged
        .strip_prefix(&root)
        .expect("staged below the slskd folder")
        .display()
        .to_string();
    assert_eq!(bindings(&h), vec![(below.clone(), PEER.to_string(), false)]);

    let aside = root.join("aside.flac");
    fs::rename(&staged, &aside).expect("the FLAC vanishes");
    let dest_path = DestRootPath::from_path(h.dest.clone()).expect("dest root path");
    let sentinel = match adopt_or_create(&dest_path).expect("sentinel") {
        SentinelOutcome::Created(s) | SentinelOutcome::Adopted(s) => s,
    };
    h.settings
        .set_dest_root(&dest_path, &sentinel.volume_uuid)
        .expect("restore the sentinel");
    h.offer_tracks(&[BOC]);
    h.clock.advance(Duration::from_secs(10 * 60));
    h.run().await;
    let released_at = h.clock.now_utc();
    assert_eq!(h.song_titled(BOC.1).status, SongStatus::Delivered);
    assert_eq!(h.membership_file(&song, source), Some(mp3_id));
    assert_eq!(bindings(&h), vec![(below, PEER.to_string(), true)]);

    fs::rename(&aside, &staged).expect("the FLAC comes back");
    let lines = run_at(&h, released_at + days_hours(6, 23)).await;
    assert!(lines_with(&lines, "abandoned staged file deleted").is_empty());
    assert!(staged.exists());
    let lines = run_at(&h, released_at + TimeDelta::days(7) + TimeDelta::minutes(1)).await;
    assert_eq!(lines_with(&lines, "abandoned staged file deleted").len(), 1);
    assert!(!staged.exists());
    assert_eq!(bindings(&h), Vec::new());
    assert_eq!(
        h.membership_file(&song, source),
        Some(mp3_id),
        "the MP3 stays delivered"
    );
}

/// N4: a queue time that does not parse turns the age rule off for the song. The poll says so
/// once in `engine.log`, naming the song, while the song waits on its file over several polls.
#[tokio::test]
async fn a_queue_time_that_does_not_parse_is_logged_once_naming_the_song() {
    let h = two_intros_from_two_peers().await;
    let autechre = intro_song(&h, "Autechre").source_id;
    h.store
        .write_raw_queue_time(&autechre, "not a time")
        .expect("corrupt queue time");
    let transfer = transfer_from(&h, PEER_A);
    h.slskd
        .drive_transfer(
            &transfer.id,
            TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
        )
        .expect("finish transfer");
    let mut lines = Vec::new();
    for _ in 0..3 {
        h.clock.advance(Duration::from_secs(10));
        lines.extend(h.run().await.1);
    }
    let warned = lines_with(&lines, "queue time does not parse");
    assert_eq!(warned.len(), 1, "{warned:?}");
    assert!(warned[0].contains("WARN"), "{}", warned[0]);
    assert!(warned[0].contains(autechre.as_str()), "{}", warned[0]);
}

/// N-c: the count of files held back by the per-run cap leaves out the candidates the staging
/// delete rule keeps. Of 27 released files, the last two grew after their binding: 20 go, 5 are
/// held back for the next run, and the 2 grown files stay.
#[tokio::test]
async fn the_held_back_count_leaves_out_files_the_rule_keeps() {
    let (h, finished, partial, reset_at) = album_reset_after_a_partial_download(28).await;
    assert_eq!(finished.len(), 27);
    for grown in &finished[25..] {
        let mut bytes = fs::read(grown).expect("bytes");
        bytes.extend_from_slice(b"tag block written later");
        fs::write(grown, bytes).expect("grow");
        written_at(grown, reset_at - TimeDelta::hours(1));
    }
    let lines = run_at(&h, reset_at + TimeDelta::days(7)).await;
    assert_eq!(
        lines_with(&lines, "abandoned staged file deleted").len(),
        20
    );
    let held = lines_with(&lines, "abandoned staged files held back");
    assert_eq!(held.len(), 1, "{held:?}");
    assert!(held[0].contains("held_back=5"), "{}", held[0]);
    let (_, next) = h.run().await;
    assert_eq!(lines_with(&next, "abandoned staged file deleted").len(), 5);
    assert!(lines_with(&next, "abandoned staged files held back").is_empty());
    assert_eq!(staging_files(&h), (finished[25..].to_vec(), vec![partial]));
}

#[tokio::test]
async fn mid_run_poll_delivers_completed_track_before_track_loop_finishes() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let h = Harness::new();
    let mut lines_in_source = vec![line(BOC)];
    for n in 2..=10 {
        lines_in_source.push(format!("Miss Artist {n} - Miss Track {n}"));
    }
    let refs: Vec<&str> = lines_in_source.iter().map(String::as_str).collect();
    h.text_source("Crate A", SearchMode::Track, &refs).await;
    h.offer_tracks(&[BOC]);
    // Advance FakeClock realistically per search so elapsed time crosses `mid_run_poll_interval`
    // (60s) well before the last track is searched (zero real-time sleep).
    h.slskd
        .set_call_delay(SlskdCall::StartSearch, Some(Duration::from_secs(5)));

    let completed_first = Arc::new(AtomicBool::new(false));
    let saw_delivered_during_search = Arc::new(AtomicBool::new(false));
    let slskd = Arc::clone(&h.slskd);
    let downloads = h.downloads.clone();
    let dest_folder = h.dest.join("Crate A");
    let clock = Arc::clone(&h.clock);
    let completed_flag = Arc::clone(&completed_first);
    let delivered_flag = Arc::clone(&saw_delivered_during_search);

    h.timed.set_on_start_search(move |query| {
        if query.contains("Miss Artist 2") && !completed_flag.swap(true, Ordering::SeqCst) {
            for transfer in slskd.active_transfers().expect("active transfers") {
                slskd
                    .drive_transfer(
                        &transfer.id,
                        TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
                    )
                    .expect("finish transfer");
                let mut parts = transfer.filename.as_str().rsplit('\\');
                let name = parts.next().expect("filename");
                let folder = parts.next().expect("parent folder");
                let staged = downloads.join(folder).join(name);
                fs::create_dir_all(staged.parent().expect("parent")).expect("staging folder");
                fs::write(&staged, audio_bytes(name, transfer.size)).expect("staged file");
                written_at(&staged, clock.now_utc());
            }
        }
        if query.contains("Miss Artist 10") {
            let delivered_count = fs::read_dir(&dest_folder).map_or(0, |entries| {
                entries
                    .filter_map(Result::ok)
                    .filter(|entry| entry.path().is_file())
                    .count()
            });
            if delivered_count > 0 {
                delivered_flag.store(true, Ordering::SeqCst);
            }
        }
    });

    let (outcome, lines) = h.run().await;

    assert!(
        completed_first.load(Ordering::SeqCst),
        "first transfer should have completed when track 2 search started"
    );
    assert!(
        saw_delivered_during_search.load(Ordering::SeqCst),
        "track 1 should be delivered before track 10 search starts; log:\n{lines:#?}"
    );
    assert_eq!(outcome.counts.downloads_queued, 1, "{lines:#?}");
    assert_eq!(outcome.counts.delivered, 1, "{lines:#?}");
}

#[tokio::test]
async fn mid_run_dest_unavailable_clears_when_final_delivery_succeeds() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let h = Harness::new();
    let mut lines_in_source = vec![line(BOC)];
    for n in 2..=10 {
        lines_in_source.push(format!("Miss Artist {n} - Miss Track {n}"));
    }
    let refs: Vec<&str> = lines_in_source.iter().map(String::as_str).collect();
    h.text_source("Crate A", SearchMode::Track, &refs).await;
    h.offer_tracks(&[BOC]);
    h.slskd
        .set_call_delay(SlskdCall::StartSearch, Some(Duration::from_secs(5)));

    let sentinel_path = h.dest.join(".soulsync-dest");
    let sentinel_bytes = fs::read(&sentinel_path).expect("read sentinel");
    let completed_first = Arc::new(AtomicBool::new(false));
    let restored_sentinel = Arc::new(AtomicBool::new(false));
    let slskd = Arc::clone(&h.slskd);
    let downloads = h.downloads.clone();
    let clock = Arc::clone(&h.clock);
    let completed_flag = Arc::clone(&completed_first);
    let restored_flag = Arc::clone(&restored_sentinel);
    let sentinel_for_cb = sentinel_path.clone();

    h.timed.set_on_start_search(move |query| {
        if query.contains("Miss Artist 2") && !completed_flag.swap(true, Ordering::SeqCst) {
            for transfer in slskd.active_transfers().expect("active transfers") {
                slskd
                    .drive_transfer(
                        &transfer.id,
                        TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
                    )
                    .expect("finish transfer");
                let mut parts = transfer.filename.as_str().rsplit('\\');
                let name = parts.next().expect("filename");
                let folder = parts.next().expect("parent folder");
                let staged = downloads.join(folder).join(name);
                fs::create_dir_all(staged.parent().expect("parent")).expect("staging folder");
                fs::write(&staged, audio_bytes(name, transfer.size)).expect("staged file");
                written_at(&staged, clock.now_utc());
            }
            // Hide the dest sentinel before the mid-run poll fires.
            fs::remove_file(&sentinel_for_cb).expect("remove sentinel");
        }
        if query.contains("Miss Artist 10") && !restored_flag.swap(true, Ordering::SeqCst) {
            // Restore the dest sentinel before the run's final Delivering stage.
            fs::write(&sentinel_for_cb, &sentinel_bytes).expect("restore sentinel");
        }
    });

    let (outcome, lines) = h.run().await;

    assert!(restored_sentinel.load(Ordering::SeqCst));
    assert_eq!(outcome.status, PipelineRunStatus::Completed, "{lines:#?}");
    assert_eq!(outcome.counts.delivered, 1, "{lines:#?}");
    assert!(
        !outcome.headline.contains("Dest root unavailable"),
        "final delivery succeeded so dest warning must not remain: {:?}",
        outcome.headline
    );
    assert!(
        !lines_with(&lines, "mid-run delivery skipped; dest root unavailable").is_empty(),
        "expected mid-run dest warning log: {lines:#?}"
    );
}

#[tokio::test]
async fn mid_run_poll_skipped_when_interval_is_zero() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let pacing_config = PipelinePacingConfig {
        mid_run_poll_interval: Duration::ZERO,
        ..PipelinePacingConfig::default()
    };
    let h = Harness::with_pacing(pacing_config);
    let mut lines_in_source = vec![line(BOC)];
    for n in 2..=10 {
        lines_in_source.push(format!("Miss Artist {n} - Miss Track {n}"));
    }
    let refs: Vec<&str> = lines_in_source.iter().map(String::as_str).collect();
    h.text_source("Crate A", SearchMode::Track, &refs).await;
    h.offer_tracks(&[BOC]);
    h.slskd
        .set_call_delay(SlskdCall::StartSearch, Some(Duration::from_secs(5)));

    let completed_first = Arc::new(AtomicBool::new(false));
    let saw_delivered_during_search = Arc::new(AtomicBool::new(false));
    let slskd = Arc::clone(&h.slskd);
    let downloads = h.downloads.clone();
    let dest_folder = h.dest.join("Crate A");
    let clock = Arc::clone(&h.clock);
    let completed_flag = Arc::clone(&completed_first);
    let delivered_flag = Arc::clone(&saw_delivered_during_search);

    h.timed.set_on_start_search(move |query| {
        if query.contains("Miss Artist 2") && !completed_flag.swap(true, Ordering::SeqCst) {
            for transfer in slskd.active_transfers().expect("active transfers") {
                slskd
                    .drive_transfer(
                        &transfer.id,
                        TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
                    )
                    .expect("finish transfer");
                let mut parts = transfer.filename.as_str().rsplit('\\');
                let name = parts.next().expect("filename");
                let folder = parts.next().expect("parent folder");
                let staged = downloads.join(folder).join(name);
                fs::create_dir_all(staged.parent().expect("parent")).expect("staging folder");
                fs::write(&staged, audio_bytes(name, transfer.size)).expect("staged file");
                written_at(&staged, clock.now_utc());
            }
        }
        if query.contains("Miss Artist 10") {
            let delivered_count = fs::read_dir(&dest_folder).map_or(0, |entries| {
                entries
                    .filter_map(Result::ok)
                    .filter(|entry| entry.path().is_file())
                    .count()
            });
            if delivered_count > 0 {
                delivered_flag.store(true, Ordering::SeqCst);
            }
        }
    });

    let (outcome, lines) = h.run().await;

    assert!(
        !saw_delivered_during_search.load(Ordering::SeqCst),
        "zero interval must skip mid-run polling"
    );
    assert_eq!(outcome.counts.delivered, 1, "{lines:#?}");
    assert!(
        lines_with(&lines, "mid-run transfer poll finished").is_empty(),
        "zero interval must not trigger any mid-run poll: {lines:#?}"
    );
}

#[tokio::test]
async fn mid_run_poll_skipped_when_queue_is_empty() {
    let h = Harness::new();
    let lines_in_source: Vec<String> = (1..=10)
        .map(|n| format!("Miss Artist {n} - Miss Track {n}"))
        .collect();
    let refs: Vec<&str> = lines_in_source.iter().map(String::as_str).collect();
    h.text_source("Crate A", SearchMode::Track, &refs).await;
    h.slskd
        .set_call_delay(SlskdCall::StartSearch, Some(Duration::from_secs(5)));

    let (outcome, lines) = h.run().await;

    assert_eq!(outcome.counts.downloads_queued, 0, "{lines:#?}");
    assert!(
        lines_with(&lines, "mid-run transfer poll finished").is_empty(),
        "empty active queue must not trigger any mid-run poll: {lines:#?}"
    );
}

#[tokio::test]
async fn mid_run_poll_cancellation_interrupts_track_loop() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let h = Harness::new();
    let mut lines_in_source = vec![line(BOC)];
    for n in 2..=10 {
        lines_in_source.push(format!("Miss Artist {n} - Miss Track {n}"));
    }
    let refs: Vec<&str> = lines_in_source.iter().map(String::as_str).collect();
    h.text_source("Crate A", SearchMode::Track, &refs).await;
    h.offer_tracks(&[BOC]);
    h.slskd
        .set_call_delay(SlskdCall::StartSearch, Some(Duration::from_secs(5)));
    h.slskd
        .set_call_delay(SlskdCall::GetDownloads, Some(Duration::from_secs(30)));

    let cancel = CancelToken::new();
    let cancel_for_cb = cancel.clone();
    let armed = Arc::new(AtomicBool::new(false));
    let armed_for_cb = Arc::clone(&armed);

    h.timed.set_on_start_search(move |query| {
        if query.contains("Miss Artist 4") {
            armed_for_cb.store(true, Ordering::SeqCst);
        }
        if query.contains("Miss Artist 10") {
            panic!("track loop should have been interrupted before Miss Artist 10");
        }
    });

    let pipeline = h.pipeline.clone();
    let token = cancel.clone();
    let handle = tokio::spawn(capture_tracing_async(async move {
        pipeline.run_once(RunTrigger::Manual, &token).await
    }));
    let (outcome, lines) = 'drive: loop {
        for _ in 0..50 {
            tokio::task::yield_now().await;
            if handle.is_finished() {
                let (outcome, lines) = handle.await.expect("task panicked");
                break 'drive (outcome.expect("pipeline run"), lines);
            }
        }
        if let Some(deadline) = h.clock.next_deadline() {
            if armed.load(Ordering::SeqCst)
                && !cancel_for_cb.is_cancelled()
                && deadline - h.clock.now_utc() >= TimeDelta::seconds(30)
            {
                cancel_for_cb.cancel();
            } else {
                h.clock.advance_to_next_deadline();
            }
        }
    };

    assert_eq!(outcome.status, PipelineRunStatus::Interrupted, "{lines:#?}");
    assert!(
        cancel.is_cancelled(),
        "expected mid-run poll wait to trigger cancel"
    );
}
