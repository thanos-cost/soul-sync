//! Phase 5 `Pipeline` runs on imported data.
//!
//! The importer brings in deleted and disabled sources as they are, and it writes no staged
//! binding and no `selected_size`. The tests build their fixtures with the legacy fixture builder
//! in a `tempfile` folder, call `run_import` the way the shell does, then run the pipeline over
//! `InMemorySlskd` on a `FakeClock`. They start no slskd and read none of the owner's files.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use soulsync_core::app_db::{AppDb, AppDbError};
use soulsync_core::settings::SettingsStore;
use soulsync_sync::delivery::{DeliveryDeps, DeliveryService, FakeRescanTrigger};
use soulsync_sync::events::FakeSyncEventObserver;
use soulsync_sync::importer::fixture::{FixtureSong, FixtureSource, LegacyFixture};
use soulsync_sync::importer::run_import;
use soulsync_sync::migrations::{SYNC_SCHEMA_V3, SYNC_SCOPE};
use soulsync_sync::pacing;
use soulsync_sync::slskd::{InMemorySlskd, SearchGate};
use soulsync_sync::songs::{
    MembershipStatus, SongId, SongLifecycle, SongStatus, SongStore, SourceType,
};
use soulsync_sync::sources::Sources;
use soulsync_sync::status::{EngineStatusStore, IgnoringEngineStatusObserver, SlskdHelperState};
use soulsync_sync::{
    CancelToken, Clock, FakeClock, HeadlineLevel, Pipeline, PipelineDeps, PipelinePacingConfig,
    PipelineRunOutcome, PipelineRunStatus, RunTrigger, StagingIndex, StagingRoot, TransfersDeps,
    TransfersService,
};

const ENABLED: i64 = 1;
const DELETED: i64 = 2;
const DISABLED: i64 = 3;

/// A `downloaded` MP3 of `source_pk` with its staged file. An enabled source's pipeline run
/// searches an upgrade for such a song and delivers it. Returns the staged path.
fn staged_mp3(
    fixture: &LegacyFixture,
    id: &str,
    source_pk: i64,
    word: &str,
    size: usize,
) -> PathBuf {
    let staged = fixture
        .write_staged_file(&format!("peer/{word}.mp3"), size)
        .expect("staged file");
    let mut song = FixtureSong::new(id, SongStatus::Downloaded, Some(source_pk));
    song.artist = format!("{word}artist");
    song.title = format!("{word}title");
    song.selected_format = Some("mp3".to_string());
    song.local_path = Some(format!("/downloads/peer/{word}.mp3"));
    fixture.add_song(&song).expect("song");
    fixture
        .add_membership(id, source_pk, MembershipStatus::Pending, None)
        .expect("membership");
    staged
}

/// The engine over an imported data folder: one `Pipeline` on `InMemorySlskd` and a `FakeClock`.
struct Engine {
    db: Arc<AppDb>,
    store: SongStore,
    pipeline: Pipeline,
    slskd: Arc<InMemorySlskd>,
    clock: Arc<FakeClock>,
}

impl Engine {
    fn open(fixture: &LegacyFixture, incomplete: &Path) -> Self {
        let db = fixture.open_app_db().expect("open app db");
        let store = SongStore::new(Arc::clone(&db));
        let lifecycle = SongLifecycle::new(store.clone());
        let sources = Sources::new(Arc::clone(&db), store.clone(), lifecycle.clone());
        let status = Arc::new(EngineStatusStore::new_disabled(Arc::new(
            IgnoringEngineStatusObserver,
        )));
        status
            .set_slskd_state(SlskdHelperState::Stopped)
            .expect("enable engine status");
        let clock = Arc::new(FakeClock::new(
            chrono::DateTime::parse_from_rfc3339("2026-12-08T00:00:00Z")
                .expect("time")
                .with_timezone(&chrono::Utc),
        ));
        let dyn_clock: Arc<dyn Clock> = clock.clone();
        let slskd = Arc::new(InMemorySlskd::with_clock(Arc::clone(&dyn_clock)));
        let events = Arc::new(FakeSyncEventObserver::new(Arc::clone(&dyn_clock)));
        let search_gate = SearchGate::new(Arc::clone(&dyn_clock));
        let staging = StagingIndex::new(
            StagingRoot::open(&fixture.layout().downloads_dir).expect("downloads root"),
            Some(StagingRoot::open(incomplete).expect("incomplete root")),
        );
        let transfers = TransfersService::new(TransfersDeps {
            slskd: slskd.clone(),
            lifecycle: lifecycle.clone(),
            staging: staging.clone(),
            clock: Arc::clone(&dyn_clock),
            events: events.clone(),
            poll_interval: pacing::ACTIVE_POLL_INTERVAL,
            search_gate: search_gate.clone(),
        });
        let delivery = DeliveryService::new(DeliveryDeps {
            db: Arc::clone(&db),
            lifecycle: lifecycle.clone(),
            sources: sources.clone(),
            settings: SettingsStore::new(Arc::clone(&db)),
            status: Arc::clone(&status),
            staging,
            rescan: Arc::new(FakeRescanTrigger::new(Arc::clone(&dyn_clock))),
            events: events.clone(),
            clock: Arc::clone(&dyn_clock),
        });
        let pipeline = Pipeline::new(PipelineDeps {
            slskd: slskd.clone(),
            sources,
            lifecycle,
            transfers,
            delivery,
            status,
            events,
            clock: dyn_clock,
            pacing: PipelinePacingConfig::default(),
            search_gate,
        });
        Self {
            db,
            store,
            pipeline,
            slskd,
            clock,
        }
    }

    /// One full pipeline run. The fake clock moves to the next deadline whenever the run waits
    /// on it.
    async fn run(&self) -> PipelineRunOutcome {
        let pipeline = self.pipeline.clone();
        let run = tokio::spawn(async move {
            pipeline
                .run_once(RunTrigger::Manual, &CancelToken::new())
                .await
        });
        while !run.is_finished() {
            tokio::task::yield_now().await;
            if self.clock.pending_waiters() > 0 {
                self.clock.advance_to_next_deadline();
            }
        }
        run.await.expect("run task").expect("pipeline run")
    }

    fn status_of(&self, id: &str) -> SongStatus {
        self.store
            .get_song(&SongId::new(id).expect("song id"))
            .expect("get song")
            .expect("song exists")
            .status
    }

    /// Every query slskd was asked to search so far.
    fn searches(&self) -> Vec<String> {
        self.slskd.recorded_searches().expect("recorded searches")
    }

    /// The `local_path` of every `staged_bindings` row.
    fn binding_paths(&self) -> Vec<String> {
        self.read_texts("SELECT local_path FROM staged_bindings ORDER BY local_path")
    }

    /// The `source_id` of every song with a recorded `selected_size`.
    fn songs_with_a_size(&self) -> Vec<String> {
        self.read_texts(
            "SELECT source_id FROM songs WHERE selected_size IS NOT NULL ORDER BY source_id",
        )
    }

    fn read_texts(&self, sql: &str) -> Vec<String> {
        self.db
            .read(|conn| {
                let mut stmt = conn.prepare(sql)?;
                let rows = stmt
                    .query_map([], |row| row.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok::<_, AppDbError>(rows)
            })
            .expect("read app db")
    }

    /// The highest sync migration the app database has applied.
    fn sync_schema_version(&self) -> i64 {
        self.db
            .read(|conn| {
                let version = conn.query_row(
                    "SELECT MAX(version) FROM schema_migrations WHERE scope = ?1",
                    [SYNC_SCOPE],
                    |row| row.get(0),
                )?;
                Ok::<_, AppDbError>(version)
            })
            .expect("read the sync schema version")
    }
}

/// Write the fixture's `.env`, Spotify cache and data folder, then import it the way the shell
/// does.
fn import_fixture(fixture: &LegacyFixture) {
    fixture.write_env(&fixture.standard_env()).expect("env");
    fixture.write_spotify_cache().expect("spotify cache");
    fixture.prepare_data_folder().expect("data folder");
    run_import(fixture.import_options(), fixture.import_deps()).expect("import");
}

/// One full pipeline run on the imported data folder. Returns its outcome, every query slskd was
/// asked to search, and the status each song in `ids` has afterwards.
async fn run_pipeline(
    fixture: &LegacyFixture,
    incomplete: &Path,
    ids: &[&str],
) -> (PipelineRunOutcome, Vec<String>, Vec<SongStatus>) {
    let engine = Engine::open(fixture, incomplete);
    let outcome = engine.run().await;
    let statuses = ids.iter().map(|id| engine.status_of(id)).collect();
    let searches = engine.searches();
    engine.db.close().expect("close app db");
    (outcome, searches, statuses)
}

#[tokio::test]
async fn a_pipeline_run_keeps_the_staged_files_of_imported_songs_of_deleted_and_disabled_sources() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let fixture = LegacyFixture::create(&tmp.path().join("fx"), None).expect("fixture");
    let incomplete = tmp.path().join("incomplete");
    fs::create_dir(&incomplete).expect("incomplete folder");

    // Text file sources sync without a provider, so a source wrongly imported as active fails
    // the assertions on its song and not an earlier one. The enabled source is the control: the
    // run does search and deliver such a song.
    let text_file = |id: i64, name: &str| {
        let config = format!(r#"{{"path":"/data/textfiles/{name}.txt","mode":"track"}}"#);
        FixtureSource::new(id, SourceType::Textfile, name, &config)
    };
    let enabled = text_file(ENABLED, "Keep");
    // The legacy setup's delete sets `deleted_at` and leaves `enabled` on.
    let mut deleted = text_file(DELETED, "Gone");
    deleted.deleted_at = Some("2026-12-01T10:00:00+00:00".to_string());
    let mut disabled = text_file(DISABLED, "Paused");
    disabled.enabled = false;
    for source in [&enabled, &deleted, &disabled] {
        fixture.add_source(source).expect("source");
    }
    let control_file = staged_mp3(&fixture, "tf:control", ENABLED, "control", 4_000);
    let deleted_file = staged_mp3(&fixture, "tf:deleted", DELETED, "deleted", 4_100);
    let disabled_file = staged_mp3(&fixture, "tf:disabled", DISABLED, "disabled", 4_200);
    let deleted_bytes = fs::read(&deleted_file).expect("read staged file");
    let disabled_bytes = fs::read(&disabled_file).expect("read staged file");

    import_fixture(&fixture);

    let (outcome, searches, statuses) =
        run_pipeline(&fixture, &incomplete, &["tf:deleted", "tf:disabled"]).await;

    assert_eq!(outcome.status, PipelineRunStatus::Completed);
    assert_ne!(outcome.level, HeadlineLevel::Error, "{}", outcome.headline);
    assert!(
        !control_file.exists(),
        "the run delivers the enabled source's song"
    );
    assert!(
        fs::read(&deleted_file).ok() == Some(deleted_bytes),
        "the deleted source's staged file is gone or changed"
    );
    assert!(
        fs::read(&disabled_file).ok() == Some(disabled_bytes),
        "the disabled source's staged file is gone or changed"
    );
    assert!(
        !searches.is_empty() && searches.iter().all(|query| query.contains("control")),
        "only the enabled source's song is searched: {searches:?}"
    );
    assert_eq!(statuses, vec![SongStatus::Downloaded; 2]);
}

/// The three text file sources every test below imports: one enabled, one soft-deleted as the
/// legacy setup does it (`deleted_at` set, `enabled` left on) and one disabled.
fn add_three_sources(fixture: &LegacyFixture) {
    let text_file = |id: i64, name: &str| {
        let config = format!(r#"{{"path":"/data/textfiles/{name}.txt","mode":"track"}}"#);
        FixtureSource::new(id, SourceType::Textfile, name, &config)
    };
    let mut deleted = text_file(DELETED, "Gone");
    deleted.deleted_at = Some("2026-12-01T10:00:00+00:00".to_string());
    let mut disabled = text_file(DISABLED, "Paused");
    disabled.enabled = false;
    for source in [text_file(ENABLED, "Keep"), deleted, disabled] {
        fixture.add_source(&source).expect("source");
    }
}

/// A song of `source_pk` in `status` whose legacy row names a staged file, as a stack that
/// ran for months leaves them. Returns the song's id and the staged file.
fn add_song_with_a_staged_file(
    fixture: &LegacyFixture,
    status: SongStatus,
    source_pk: i64,
    size: usize,
) -> (String, PathBuf) {
    let word = format!("{}{source_pk}", status.as_str().replace('_', ""));
    let id = format!("tf:{word}");
    let extension = match status {
        SongStatus::UpgradeQueued | SongStatus::Upgraded => "flac",
        _ => "mp3",
    };
    let staged = fixture
        .write_staged_file(&format!("peer/{word}.{extension}"), size)
        .expect("staged file");
    let mut song = FixtureSong::new(&id, status, Some(source_pk));
    song.artist = format!("{word}artist");
    song.title = format!("{word}title");
    song.slsk_username = Some("peer".to_string());
    song.selected_filename = Some(format!("@@peer\\Music\\{word}.{extension}"));
    song.selected_format = Some(extension.to_string());
    song.local_path = Some(format!("/downloads/peer/{word}.{extension}"));
    let membership = if status == SongStatus::Delivered {
        song.date_delivered = Some("2026-12-01T10:00:00+00:00".to_string());
        song.delivered_path = Some(format!("Folder/{word}.mp3"));
        MembershipStatus::Delivered
    } else {
        MembershipStatus::Pending
    };
    fixture.add_song(&song).expect("song");
    fixture
        .add_membership(&id, source_pk, membership, song.delivered_path.as_deref())
        .expect("membership");
    (id, staged)
}

/// Every song status of every source with a staged file, and two files no row names.
struct EveryStatus {
    fixture: LegacyFixture,
    incomplete: PathBuf,
    /// Each song's id, its staged file and the file's bytes.
    songs: Vec<(String, PathBuf, Vec<u8>)>,
    /// The files no row names, with their bytes.
    unnamed: Vec<(PathBuf, Vec<u8>)>,
    _tmp: tempfile::TempDir,
}

fn every_status_imported() -> EveryStatus {
    let tmp = tempfile::tempdir().expect("tempdir");
    let fixture = LegacyFixture::create(&tmp.path().join("fx"), None).expect("fixture");
    let incomplete = tmp.path().join("incomplete");
    fs::create_dir(&incomplete).expect("incomplete folder");
    add_three_sources(&fixture);
    let mut songs = Vec::new();
    for source_pk in [ENABLED, DELETED, DISABLED] {
        for (n, status) in SongStatus::ALL.into_iter().enumerate() {
            let (id, staged) = add_song_with_a_staged_file(&fixture, status, source_pk, 4_000 + n);
            let bytes = fs::read(&staged).expect("read staged file");
            songs.push((id, staged, bytes));
        }
    }
    let mut unnamed = Vec::new();
    for path in [
        fixture
            .layout()
            .downloads_dir
            .join("Old Stack/01 - Leftover.flac"),
        incomplete.join("someone/Folder/02 - Partial.flac"),
    ] {
        fs::create_dir_all(path.parent().expect("parent")).expect("folder");
        let bytes = vec![7u8; 4_321];
        fs::write(&path, &bytes).expect("file no row names");
        unnamed.push((path, bytes));
    }
    import_fixture(&fixture);
    EveryStatus {
        fixture,
        incomplete,
        songs,
        unnamed,
        _tmp: tmp,
    }
}

#[tokio::test]
async fn the_importer_writes_no_binding_and_no_size_and_the_app_database_is_at_sync_schema_v3() {
    let imported = every_status_imported();
    let engine = Engine::open(&imported.fixture, &imported.incomplete);

    // The engine's own migrations ran when it opened the data folder.
    assert_eq!(engine.sync_schema_version(), SYNC_SCHEMA_V3);
    assert_eq!(engine.binding_paths(), Vec::<String>::new());
    assert_eq!(engine.songs_with_a_size(), Vec::<String>::new());

    // A pipeline run polls transfers. It finds nothing to bind in an empty transfer list.
    let outcome = engine.run().await;
    assert_ne!(outcome.level, HeadlineLevel::Error, "{}", outcome.headline);
    assert_eq!(engine.binding_paths(), Vec::<String>::new());
    assert_eq!(engine.songs_with_a_size(), Vec::<String>::new());
}

#[tokio::test]
async fn an_imported_downloaded_song_is_delivered_from_its_local_path_by_one_pipeline_run() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let fixture = LegacyFixture::create(&tmp.path().join("fx"), None).expect("fixture");
    let incomplete = tmp.path().join("incomplete");
    fs::create_dir(&incomplete).expect("incomplete folder");
    add_three_sources(&fixture);
    let (id, staged) =
        add_song_with_a_staged_file(&fixture, SongStatus::Downloaded, ENABLED, 5_000);
    let bytes = fs::read(&staged).expect("staged bytes");
    import_fixture(&fixture);

    let engine = Engine::open(&fixture, &incomplete);
    assert_eq!(engine.status_of(&id), SongStatus::Downloaded);
    let outcome = engine.run().await;

    assert_ne!(outcome.level, HeadlineLevel::Error, "{}", outcome.headline);
    assert_eq!(engine.status_of(&id), SongStatus::Delivered);
    let delivered = mp3s_under(&fixture.layout().dest_root);
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert_eq!(fs::read(&delivered[0]).expect("library bytes"), bytes);
    assert!(!staged.exists(), "delivery deletes the file it delivered");
    assert_eq!(engine.binding_paths(), Vec::<String>::new());
}

#[tokio::test]
async fn an_imported_queued_song_meeting_an_empty_transfer_list_binds_nothing_and_is_searched_again(
) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let fixture = LegacyFixture::create(&tmp.path().join("fx"), None).expect("fixture");
    let incomplete = tmp.path().join("incomplete");
    fs::create_dir(&incomplete).expect("incomplete folder");
    add_three_sources(&fixture);
    // The file sits where slskd would have finished the transfer, but the legacy row records no
    // `local_path` yet: the old poller had not seen the transfer finish.
    let finished = fixture
        .write_staged_file("Music/queuedtrack.mp3", 1_200)
        .expect("file at the finished name");
    let bytes = fs::read(&finished).expect("bytes");
    let mut song = FixtureSong::new("tf:queued", SongStatus::Queued, Some(ENABLED));
    song.artist = "queuedartist".to_string();
    song.title = "queuedtrack".to_string();
    song.slsk_username = Some("peer".to_string());
    song.selected_filename = Some("@@peer\\Music\\queuedtrack.mp3".to_string());
    song.selected_format = Some("mp3".to_string());
    song.date_queued = Some("2026-12-01T10:00:00+00:00".to_string());
    fixture.add_song(&song).expect("song");
    fixture
        .add_membership("tf:queued", ENABLED, MembershipStatus::Pending, None)
        .expect("membership");
    import_fixture(&fixture);

    let engine = Engine::open(&fixture, &incomplete);
    let outcome = engine.run().await;

    assert_ne!(outcome.level, HeadlineLevel::Error, "{}", outcome.headline);
    assert_eq!(engine.binding_paths(), Vec::<String>::new());
    assert_eq!(engine.songs_with_a_size(), Vec::<String>::new());
    assert_eq!(
        mp3s_under(&fixture.layout().dest_root),
        Vec::<PathBuf>::new()
    );
    assert_eq!(fs::read(&finished).ok(), Some(bytes), "the file stays");
    assert!(
        engine
            .searches()
            .iter()
            .any(|query| query.contains("queuedtrack")),
        "the song is searched again: {:?}",
        engine.searches()
    );
    assert_ne!(engine.status_of("tf:queued"), SongStatus::Delivered);
}

#[tokio::test]
async fn no_imported_file_is_deleted_by_the_engine_even_eight_days_later() {
    let imported = every_status_imported();
    let engine = Engine::open(&imported.fixture, &imported.incomplete);

    let first = engine.run().await;
    engine
        .clock
        .advance(std::time::Duration::from_secs(8 * 24 * 3_600));
    let second = engine.run().await;

    for outcome in [&first, &second] {
        assert_ne!(outcome.level, HeadlineLevel::Error, "{}", outcome.headline);
    }
    // A file may leave staging only when its song was delivered from it.
    let mut gone = Vec::new();
    for (id, path, bytes) in &imported.songs {
        match fs::read(path) {
            Ok(now) => assert_eq!(&now, bytes, "{id}: staged file changed"),
            Err(_) => {
                assert_eq!(
                    engine.status_of(id),
                    SongStatus::Delivered,
                    "{id}: file deleted undelivered"
                );
                gone.push(id.clone());
            }
        }
    }
    // Only an enabled source's staged songs are delivered. The importer keeps `downloaded` and
    // `upgraded`, and restores `upgrade_queued` to `downloaded`.
    assert_eq!(
        gone,
        ["tf:downloaded1", "tf:upgradequeued1", "tf:upgraded1"].map(str::to_string)
    );
    for (path, bytes) in &imported.unnamed {
        assert_eq!(
            fs::read(path).ok().as_ref(),
            Some(bytes),
            "{}",
            path.display()
        );
    }
    assert_eq!(engine.binding_paths(), Vec::<String>::new());
}

fn mp3s_under(root: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut folders = vec![root.to_path_buf()];
    while let Some(folder) = folders.pop() {
        for entry in fs::read_dir(&folder).expect("read folder").flatten() {
            let path = entry.path();
            if path.is_dir() {
                folders.push(path);
            } else if path.extension().is_some_and(|e| e == "mp3") {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}
