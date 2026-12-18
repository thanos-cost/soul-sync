//! Imported path columns in the form Phase 5's own writes produce, each proved by the Phase 5
//! operation that reads the column.
//!
//! Phase 5 stores `source_songs.delivered_path` and `songs.delivered_path` relative to the dest
//! root in NFC (`delivery::place::rel_to_dest`), and `songs.local_path` and
//! `album_files.local_path` as paths inside the canonical staging folder (`StagingRoot`). Every
//! test builds its fixture with the legacy fixture builder in a `tempfile` folder, whose path sits
//! behind macOS's `/var` symlink, and calls `run_import` the way the shell does. None reads the
//! owner's files.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rusqlite::params;
use soulsync_core::app_db::{AppDb, AppDbError};
use soulsync_core::settings::SettingsStore;
use soulsync_core::track_id::{compute_folder_id, compute_track_id};
use soulsync_sync::delivery::{DeliveryDeps, DeliveryOutcome, DeliveryService, FakeRescanTrigger};
use soulsync_sync::events::FakeSyncEventObserver;
use soulsync_sync::importer::fixture::{
    FixtureAlbumFile, FixtureRoot, FixtureSong, FixtureSource, LegacyFixture,
};
use soulsync_sync::importer::{run_import, ImportReport};
use soulsync_sync::songs::{
    AlbumFileStatus, MembershipStatus, SearchMode, SongId, SongLifecycle, SongStatus, SongStore,
    SourcePk, SourceSongRow, SourceSongsQuery, SourceType,
};
use soulsync_sync::sources::Sources;
use soulsync_sync::status::{EngineStatusStore, IgnoringEngineStatusObserver, SlskdHelperState};
use soulsync_sync::{CancelToken, FakeClock, StagingIndex, StagingRoot};

const DATE: &str = "2026-12-01T10:00:00+00:00";
const CHILL: i64 = 1;
const CRATES: i64 = 3;

/// A fixture in its own `tempfile` folder with source 1 (YouTube, "Chill", tracks) and source 3
/// (Discogs, "Crates", albums).
struct Case {
    _tmp: tempfile::TempDir,
    fixture: LegacyFixture,
}

impl Case {
    fn new() -> Self {
        let tmp = tempfile::tempdir().expect("tempdir");
        let fixture = LegacyFixture::create(&tmp.path().join("fx"), None).expect("fixture");
        fixture
            .add_source(&FixtureSource::new(
                CHILL,
                SourceType::Youtube,
                "Chill",
                r#"{"playlist_id":"PL1","mode":"track"}"#,
            ))
            .expect("source 1");
        fixture
            .add_source(&FixtureSource::new(
                CRATES,
                SourceType::Discogs,
                "Crates",
                r#"{"list_id":"1","mode":"album"}"#,
            ))
            .expect("source 3");
        Self { _tmp: tmp, fixture }
    }

    /// A track song of source 1 with `status`, and its membership.
    fn track(
        &self,
        id: &str,
        status: SongStatus,
        membership: MembershipStatus,
        edit: impl FnOnce(&mut FixtureSong),
    ) {
        let mut song = FixtureSong::new(id, status, Some(CHILL));
        edit(&mut song);
        self.fixture.add_song(&song).expect("song");
        self.fixture
            .add_membership(id, CHILL, membership, song.delivered_path.as_deref())
            .expect("membership");
    }

    /// An album song of source 3 with `status`, and its membership.
    fn album(
        &self,
        id: &str,
        status: SongStatus,
        membership: MembershipStatus,
        edit: impl FnOnce(&mut FixtureSong),
    ) {
        let mut song = FixtureSong::new(id, status, Some(CRATES));
        song.source_type = SourceType::Discogs;
        song.search_mode = SearchMode::Album;
        edit(&mut song);
        self.fixture.add_song(&song).expect("album song");
        self.fixture
            .add_membership(id, CRATES, membership, song.delivered_path.as_deref())
            .expect("album membership");
    }

    fn import(&self) -> ImportReport {
        self.fixture
            .write_env(&self.fixture.standard_env())
            .expect("env");
        self.fixture.write_spotify_cache().expect("spotify cache");
        self.fixture.prepare_data_folder().expect("data folder");
        run_import(self.fixture.import_options(), self.fixture.import_deps()).expect("import")
    }

    fn with_db<T>(&self, f: impl FnOnce(&Arc<AppDb>) -> T) -> T {
        let db = self.fixture.open_app_db().expect("open app db");
        let value = f(&db);
        db.close().expect("close app db");
        value
    }

    /// Play's view of one song on Source Detail: the row `get_source_songs` returns.
    fn source_song(&self, source_pk: i64, id: &str) -> SourceSongRow {
        self.with_db(|db| {
            let page = SongStore::new(Arc::clone(db))
                .get_source_songs(
                    SourcePk::new(source_pk).expect("source pk"),
                    &SourceSongsQuery::default(),
                )
                .expect("source songs");
            page.songs
                .into_iter()
                .find(|row| row.song_id.as_str() == id)
                .unwrap_or_else(|| panic!("{id} is not on source {source_pk}"))
        })
    }

    fn song_local_path(&self, id: &str) -> Option<String> {
        self.with_db(|db| {
            SongStore::new(Arc::clone(db))
                .get_song(&SongId::new(id).expect("song id"))
                .expect("get song")
                .expect("song exists")
                .local_path
        })
    }

    fn album_file_local_paths(&self, id: &str) -> Vec<Option<String>> {
        self.with_db(|db| {
            db.read(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT local_path FROM album_files WHERE source_id = ?1 ORDER BY id",
                )?;
                let rows = stmt
                    .query_map(params![id], |row| row.get(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok::<_, AppDbError>(rows)
            })
            .expect("album file paths")
        })
    }

    /// The canonical staging folder the engine opens for `DOWNLOAD_DIR`.
    fn staging(&self) -> PathBuf {
        StagingRoot::open(&self.fixture.layout().downloads_dir)
            .expect("staging root")
            .path()
            .to_path_buf()
    }

    /// One delivery batch of Phase 5's `DeliveryService` on the imported data folder, with the
    /// fixture downloads folder as its staging folder.
    async fn deliver(&self) -> Vec<DeliveryOutcome> {
        let db = self.fixture.open_app_db().expect("open app db");
        let store = SongStore::new(Arc::clone(&db));
        let lifecycle = SongLifecycle::new(store.clone());
        let sources = Sources::new(Arc::clone(&db), store, lifecycle.clone());
        let status = Arc::new(EngineStatusStore::new_disabled(Arc::new(
            IgnoringEngineStatusObserver,
        )));
        status
            .set_slskd_state(SlskdHelperState::Stopped)
            .expect("enable engine status");
        let clock = FakeClock::new(
            chrono::DateTime::parse_from_rfc3339("2026-12-08T00:00:00Z")
                .expect("time")
                .with_timezone(&chrono::Utc),
        );
        let service = DeliveryService::new(DeliveryDeps {
            db: Arc::clone(&db),
            lifecycle,
            sources,
            settings: SettingsStore::new(Arc::clone(&db)),
            status,
            staging: StagingIndex::new(
                StagingRoot::open(&self.fixture.layout().downloads_dir).expect("staging root"),
                None,
            ),
            rescan: Arc::new(FakeRescanTrigger::new(Arc::new(clock.clone()))),
            events: Arc::new(FakeSyncEventObserver::new(Arc::new(clock.clone()))),
            clock: Arc::new(clock),
        });
        let batch = service
            .deliver_ready(&CancelToken::new())
            .await
            .expect("delivery batch");
        db.close().expect("close app db");
        batch.items.into_iter().map(|item| item.outcome).collect()
    }
}

fn text(path: &Path) -> String {
    path.to_str().expect("utf-8 path").to_string()
}

#[test]
fn an_imported_membership_delivered_path_is_dest_relative_in_nfc_and_play_falls_back_to_it() {
    let case = Case::new();
    // A container path, and a relative path in NFD as macOS file names can give it. Neither file
    // is at its recorded path, so Play falls back to the path at delivery time.
    case.track(
        "yt:moved",
        SongStatus::Delivered,
        MembershipStatus::Delivered,
        |song| {
            song.delivered_path = Some("/dest/Chill/Fixture Artist - moved.mp3".to_string());
            song.date_delivered = Some(DATE.to_string());
        },
    );
    case.fixture
        .write_audio_file(
            FixtureRoot::Dest,
            "Chill/Moved/Fixture Artist - moved.mp3",
            5_100,
        )
        .expect("moved file");
    case.track(
        "yt:nfd",
        SongStatus::Delivered,
        MembershipStatus::Delivered,
        |song| {
            song.delivered_path = Some("Chill/Beyonce\u{301} - Halo.mp3".to_string());
            song.date_delivered = Some(DATE.to_string());
        },
    );

    case.import();

    for (id, rel) in [
        ("yt:moved", "Chill/Fixture Artist - moved.mp3"),
        ("yt:nfd", "Chill/Beyonc\u{e9} - Halo.mp3"),
    ] {
        let row = case.source_song(CHILL, id);
        assert_eq!(row.delivered_path.as_deref(), Some(rel), "{id}");
        assert_eq!(
            row.library_track_id,
            Some(compute_track_id("dest", rel)),
            "{id}"
        );
    }
}

#[test]
fn an_imported_song_row_delivered_path_is_dest_relative_and_play_falls_back_to_it() {
    let case = Case::new();
    // The legacy setup's reconcile left the membership without a path; only the song row has one.
    let mut song = FixtureSong::new("yt:mirror", SongStatus::Delivered, Some(CHILL));
    song.delivered_path = Some("/dest/Chill/Fixture Artist - mirror.mp3".to_string());
    song.date_delivered = Some(DATE.to_string());
    case.fixture.add_song(&song).expect("song");
    case.fixture
        .add_membership("yt:mirror", CHILL, MembershipStatus::Delivered, None)
        .expect("membership");

    case.import();

    let row = case.source_song(CHILL, "yt:mirror");
    let rel = "Chill/Fixture Artist - mirror.mp3";
    assert_eq!(row.delivered_path.as_deref(), Some(rel));
    assert_eq!(row.library_track_id, Some(compute_track_id("dest", rel)));
}

#[test]
fn an_imported_album_folder_path_is_dest_relative_and_play_opens_the_album() {
    let case = Case::new();
    case.album(
        "dg:album",
        SongStatus::Delivered,
        MembershipStatus::Delivered,
        |song| {
            song.delivered_path = Some("/dest/Crates/Fixture Artist - Album".to_string());
            song.date_delivered = Some(DATE.to_string());
        },
    );
    for rel in ["CD1/01 - One.flac", "CD2/01 - Two.flac"] {
        case.fixture
            .write_audio_file(
                FixtureRoot::Dest,
                &format!("Crates/Fixture Artist - Album/{rel}"),
                7_000,
            )
            .expect("album file");
    }

    let report = case.import();

    assert_eq!(
        (
            report.deliveries.albums_matched,
            report.deliveries.album_audio_files_matched
        ),
        (1, 2)
    );
    let row = case.source_song(CRATES, "dg:album");
    let rel = "Crates/Fixture Artist - Album";
    assert_eq!(row.delivered_path.as_deref(), Some(rel));
    assert_eq!(
        row.library_playlist_id,
        Some(compute_folder_id("dest", rel))
    );
}

#[tokio::test]
async fn an_imported_staged_track_path_is_inside_the_canonical_staging_folder_and_delivery_delivers_it(
) {
    let case = Case::new();
    let staged = case
        .fixture
        .write_staged_file("peer/Fixture Artist - staged.mp3", 4_000)
        .expect("staged file");
    case.track(
        "yt:staged",
        SongStatus::Downloaded,
        MembershipStatus::Pending,
        |song| {
            song.local_path = Some("/downloads/peer/Fixture Artist - staged.mp3".to_string());
            song.selected_format = Some("mp3".to_string());
        },
    );

    case.import();

    let expected = case.staging().join("peer/Fixture Artist - staged.mp3");
    assert_eq!(case.song_local_path("yt:staged"), Some(text(&expected)));
    let outcomes = case.deliver().await;
    assert!(
        matches!(outcomes.as_slice(), [DeliveryOutcome::Placed { .. }]),
        "{outcomes:?}"
    );
    assert!(
        !staged.exists(),
        "delivery deletes the staged file it read through local_path"
    );
}

#[tokio::test]
async fn imported_staged_album_paths_are_inside_the_canonical_staging_folder_and_delivery_delivers_the_album(
) {
    let case = Case::new();
    case.album(
        "dg:staged",
        SongStatus::Downloaded,
        MembershipStatus::Pending,
        |song| {
            song.local_path = Some("/downloads/peer/Album".to_string());
            song.selected_format = Some("flac".to_string());
        },
    );
    for name in ["01 - One.flac", "02 - Two.flac"] {
        case.fixture
            .write_staged_file(&format!("peer/Album/{name}"), 7_000)
            .expect("staged album file");
        case.fixture
            .add_album_file(&FixtureAlbumFile {
                source_id: "dg:staged".to_string(),
                filename: format!("@@peer\\Album\\{name}"),
                size: 7_000,
                extension: "flac".to_string(),
                status: AlbumFileStatus::Downloaded,
                local_path: Some(format!("/downloads/peer/Album/{name}")),
            })
            .expect("album file row");
    }

    case.import();

    let staging = case.staging();
    assert_eq!(
        case.song_local_path("dg:staged"),
        Some(text(&staging.join("peer/Album")))
    );
    assert_eq!(
        case.album_file_local_paths("dg:staged"),
        vec![
            Some(text(&staging.join("peer/Album/01 - One.flac"))),
            Some(text(&staging.join("peer/Album/02 - Two.flac"))),
        ]
    );
    let outcomes = case.deliver().await;
    let [DeliveryOutcome::Placed { path }] = outcomes.as_slice() else {
        panic!("{outcomes:?}");
    };
    for name in ["01 - One.flac", "02 - Two.flac"] {
        assert!(
            path.join(name).is_file(),
            "{name} is not in {}",
            path.display()
        );
    }
    assert!(!fs::exists(case.fixture.layout().downloads_dir.join("peer/Album")).expect("stat"));
}
