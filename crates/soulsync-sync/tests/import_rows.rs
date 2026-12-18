//! `run_import` rows stage: sources, songs, memberships, album files, run history and the status
//! rules of the Phase 6 cutover.
//!
//! Every test builds its fixture with the legacy fixture builder in a `tempfile` folder and calls
//! `run_import` the way the shell does. None reads the owner's files.

use std::collections::BTreeMap;
use std::sync::Arc;

use rusqlite::types::Value;
use rusqlite::{params, OptionalExtension};
use soulsync_core::app_db::AppDbError;
use soulsync_core::settings::SettingsStore;
use soulsync_sync::importer::fixture::{
    FixtureAlbumFile, FixtureSong, FixtureSource, LegacyFixture,
};
use soulsync_sync::importer::{run_import, ImportError, ImportReport, ImportWarning, StatusRule};
use soulsync_sync::pipeline::{HeadlineLevel, PipelineRunStatus};
use soulsync_sync::settings::EngineSettings;
use soulsync_sync::songs::{
    AlbumFileStatus, MembershipStatus, SearchMode, SongStatus, SongStore, SourcePk, SourceType,
};

const ENGINE_TABLES: [&str; 6] = [
    "sources",
    "songs",
    "source_songs",
    "album_files",
    "delivered_album_files",
    "pipeline_runs",
];

const DATE: &str = "2026-12-01T10:00:00+00:00";

/// A fixture in its own `tempfile` folder.
struct Case {
    _tmp: tempfile::TempDir,
    fixture: LegacyFixture,
}

impl Case {
    /// An empty fixture with source 1 (YouTube, "Chill").
    fn new() -> Self {
        let tmp = tempfile::tempdir().expect("tempdir");
        let fixture = LegacyFixture::create(&tmp.path().join("fx"), None).expect("fixture");
        fixture
            .add_source(&FixtureSource::new(
                1,
                SourceType::Youtube,
                "Chill",
                r#"{"playlist_url":"https://www.youtube.com/playlist?list=PLfixture1"}"#,
            ))
            .expect("source 1");
        Self { _tmp: tmp, fixture }
    }

    fn standard() -> (
        Self,
        soulsync_sync::importer::fixture::StandardFixtureCounts,
    ) {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (fixture, counts) =
            LegacyFixture::standard(&tmp.path().join("fx"), None).expect("fixture");
        (Self { _tmp: tmp, fixture }, counts)
    }

    /// Add `song` with a membership of source 1.
    fn add_member(&self, song: &FixtureSong) {
        self.fixture.add_song(song).expect("song");
        self.fixture
            .add_membership(&song.source_id, 1, MembershipStatus::Pending, None)
            .expect("membership");
    }

    fn add_album_file(
        &self,
        song_id: &str,
        name: &str,
        status: AlbumFileStatus,
        local_path: Option<String>,
    ) {
        self.fixture
            .add_album_file(&FixtureAlbumFile {
                source_id: song_id.to_string(),
                filename: format!("@@peer\\Album\\{name}"),
                size: 7_000,
                extension: "flac".to_string(),
                status,
                local_path,
            })
            .expect("album file");
    }

    fn set_stall_fields(&self, song_id: &str) {
        self.fixture
            .with_songs_db(|conn| {
                conn.execute(
                    "UPDATE songs SET stall_check_bytes = 1234, stall_check_time = ?2,
                                      alt_source_count = 3
                     WHERE source_id = ?1",
                    params![song_id, DATE],
                )
                .map(|_| ())
            })
            .expect("stall fields");
    }

    /// Write `.env`, `.spotify_cache` and the data folder, then run the import as the shell does.
    fn import(&self) -> Result<ImportReport, ImportError> {
        self.fixture
            .write_env(&self.fixture.standard_env())
            .expect("env");
        self.fixture.write_spotify_cache().expect("spotify cache");
        if !self.fixture.app_paths(true).app_db_path().exists() {
            self.fixture.prepare_data_folder().expect("data folder");
        }
        self.run()
    }

    fn run(&self) -> Result<ImportReport, ImportError> {
        run_import(self.fixture.import_options(), self.fixture.import_deps())
    }

    /// A staged path in Phase 5's form: under the canonical downloads folder, which sits behind
    /// macOS's `/var` symlink in a temp folder.
    fn downloads(&self, rel: &str) -> String {
        let downloads =
            std::fs::canonicalize(&self.fixture.layout().downloads_dir).expect("downloads folder");
        downloads.join(rel).display().to_string()
    }

    fn read<T>(&self, f: impl FnOnce(&rusqlite::Connection) -> rusqlite::Result<T>) -> T {
        let db = self.fixture.open_app_db().expect("open app db");
        let value = db
            .read(|conn| f(conn).map_err(AppDbError::from))
            .expect("read");
        db.close().expect("close");
        value
    }

    fn song(&self, id: &str) -> SongRow {
        self.read(|conn| {
            conn.query_row(
                "SELECT status, local_path, delivered_path, selected_format, alt_source_count,
                        search_attempts, stall_active_secs, stall_check_bytes, stall_check_time,
                        date_delivered
                 FROM songs WHERE source_id = ?1",
                [id],
                |row| {
                    Ok(SongRow {
                        status: row.get(0)?,
                        local_path: row.get(1)?,
                        delivered_path: row.get(2)?,
                        selected_format: row.get(3)?,
                        alt_source_count: row.get(4)?,
                        search_attempts: row.get(5)?,
                        stall_active_secs: row.get(6)?,
                        stall_check_bytes: row.get(7)?,
                        stall_check_time: row.get(8)?,
                        date_delivered: row.get(9)?,
                    })
                },
            )
        })
    }

    fn album_file_paths(&self, song_id: &str) -> Vec<Option<String>> {
        self.read(|conn| {
            let mut stmt = conn
                .prepare("SELECT local_path FROM album_files WHERE source_id = ?1 ORDER BY id")?;
            let rows = stmt.query_map([song_id], |row| row.get(0))?.collect();
            rows
        })
    }

    fn engine_row_counts(&self) -> Vec<(&'static str, i64)> {
        self.read(|conn| {
            ENGINE_TABLES
                .iter()
                .map(|table| {
                    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                        row.get(0)
                    })
                    .map(|count| (*table, count))
                })
                .collect()
        })
    }

    fn built_in_engine(&self) -> bool {
        let db = self.fixture.open_app_db().expect("open app db");
        let secrets = Arc::new(soulsync_core::secrets::FileSecretStore::new(
            self.fixture.app_paths(true).secrets_path(),
        ));
        let value = EngineSettings::new(SettingsStore::new(Arc::clone(&db)), secrets)
            .load()
            .expect("engine settings")
            .built_in_engine;
        db.close().expect("close");
        value
    }
}

/// `sources`: id, name, folder name, folder key, enabled, deleted at, config JSON.
type SourceView = (i64, String, String, String, i64, Option<String>, String);
/// `source_songs`: song ID, source, status, delivered path, file ID, size.
type MembershipView = (
    String,
    i64,
    String,
    Option<String>,
    Option<i64>,
    Option<i64>,
);

#[derive(Debug, Clone, PartialEq, Eq)]
struct SongRow {
    status: String,
    local_path: Option<String>,
    delivered_path: Option<String>,
    selected_format: Option<String>,
    alt_source_count: i64,
    search_attempts: i64,
    stall_active_secs: i64,
    stall_check_bytes: Option<i64>,
    stall_check_time: Option<String>,
    date_delivered: Option<String>,
}

fn song(id: &str, status: SongStatus) -> FixtureSong {
    FixtureSong::new(id, status, Some(1))
}

fn album(id: &str, status: SongStatus) -> FixtureSong {
    let mut song = FixtureSong::new(id, status, Some(1));
    song.search_mode = SearchMode::Album;
    song
}

fn changes(report: &ImportReport, rule: StatusRule) -> usize {
    report.status_changes.get(&rule).copied().unwrap_or(0)
}

/// The fields `_restore_failed_upgrade_status` resets on its `delivered` and `downloaded`
/// branches, plus `stall_active_secs`.
fn assert_upgrade_fields_reset(row: &SongRow) {
    assert_eq!(row.selected_format.as_deref(), Some("mp3"), "{row:?}");
    assert_eq!(row.alt_source_count, 0, "{row:?}");
    assert_eq!(row.stall_active_secs, 0, "{row:?}");
    assert_eq!(row.stall_check_bytes, None, "{row:?}");
    assert_eq!(row.stall_check_time, None, "{row:?}");
}

// ---------------------------------------------------------------------------
// Status rules
// ---------------------------------------------------------------------------

#[test]
fn queued_downloading_and_searching_become_new_and_lose_their_album_files() {
    let case = Case::new();
    for status in [
        SongStatus::Queued,
        SongStatus::Downloading,
        SongStatus::Searching,
    ] {
        let id = format!("dg:{status}");
        case.add_member(&album(&id, status));
        case.add_album_file(&id, "01.flac", AlbumFileStatus::Queued, None);
        case.add_album_file(
            &id,
            "02.flac",
            AlbumFileStatus::Downloaded,
            Some("/downloads/peer/02.flac".into()),
        );
    }

    let report = case.import().expect("import");

    for status in ["queued", "downloading", "searching"] {
        let id = format!("dg:{status}");
        assert_eq!(case.song(&id).status, "new", "{id}");
        assert!(
            case.album_file_paths(&id).is_empty(),
            "{id} keeps album files"
        );
    }
    assert_eq!(changes(&report, StatusRule::InFlightToNew), 3);
    assert_eq!(report.album_files, 0);
}

#[test]
fn upgrade_queued_with_date_delivered_returns_to_delivered_with_the_upgrade_fields_reset() {
    let case = Case::new();
    let mut queued = song("yt:uq", SongStatus::UpgradeQueued);
    queued.date_delivered = Some(DATE.into());
    queued.selected_format = Some("flac".into());
    queued.local_path = Some("/downloads/peer/uq.flac".into());
    case.add_member(&queued);
    case.set_stall_fields("yt:uq");

    let report = case.import().expect("import");

    let row = case.song("yt:uq");
    assert_eq!(row.status, "delivered");
    assert_upgrade_fields_reset(&row);
    assert_eq!(row.date_delivered.as_deref(), Some(DATE));
    assert_eq!(changes(&report, StatusRule::UpgradeRestoredToDelivered), 1);
}

#[test]
fn upgrade_queued_without_date_delivered_becomes_downloaded_when_its_staged_file_exists() {
    let case = Case::new();
    case.fixture
        .write_staged_file("peer/uq.mp3", 4_000)
        .expect("staged");
    let mut queued = song("yt:uq", SongStatus::UpgradeQueued);
    queued.selected_format = Some("flac".into());
    queued.local_path = Some("/downloads/peer/uq.mp3".into());
    case.add_member(&queued);
    case.set_stall_fields("yt:uq");

    let report = case.import().expect("import");

    let row = case.song("yt:uq");
    assert_eq!(row.status, "downloaded");
    assert_upgrade_fields_reset(&row);
    assert_eq!(row.local_path, Some(case.downloads("peer/uq.mp3")));
    assert_eq!(changes(&report, StatusRule::UpgradeRestoredToDownloaded), 1);
}

#[test]
fn upgrade_queued_without_date_delivered_becomes_new_when_its_staged_file_is_gone() {
    let case = Case::new();
    let mut queued = song("yt:uq", SongStatus::UpgradeQueued);
    queued.local_path = Some("/downloads/peer/gone.mp3".into());
    case.add_member(&queued);
    let mut bare = song("yt:uq-bare", SongStatus::UpgradeQueued);
    bare.local_path = None;
    case.add_member(&bare);

    let report = case.import().expect("import");

    assert_eq!(case.song("yt:uq").status, "new");
    assert_eq!(case.song("yt:uq-bare").status, "new");
    assert_eq!(changes(&report, StatusRule::UpgradeRestoredToNew), 2);
}

#[test]
fn upgraded_with_its_flac_gone_follows_the_interrupted_upgrade_rule() {
    let case = Case::new();
    // With date_delivered: back to delivered.
    let mut delivered = song("yt:up-delivered", SongStatus::Upgraded);
    delivered.date_delivered = Some(DATE.into());
    delivered.selected_format = Some("flac".into());
    delivered.local_path = Some("/downloads/peer/gone-1.flac".into());
    case.add_member(&delivered);
    case.set_stall_fields("yt:up-delivered");
    // Without date_delivered and with no staged file at local_path: new.
    let mut fresh = song("yt:up-new", SongStatus::Upgraded);
    fresh.selected_format = Some("flac".into());
    fresh.local_path = Some("/downloads/peer/gone-2.flac".into());
    case.add_member(&fresh);
    // An album whose staged folder is a directory, not a file, and whose album file is gone:
    // the staged check fails, so without date_delivered it becomes new too.
    let mut album_up = album("dg:up-album", SongStatus::Upgraded);
    case.fixture
        .write_staged_file("peer/Album/kept.txt", 10)
        .expect("staged dir");
    album_up.local_path = Some("/downloads/peer/Album".into());
    case.add_member(&album_up);
    case.add_album_file(
        "dg:up-album",
        "01.flac",
        AlbumFileStatus::Downloaded,
        Some("/downloads/peer/Album/01.flac".into()),
    );

    let report = case.import().expect("import");

    let row = case.song("yt:up-delivered");
    assert_eq!(row.status, "delivered");
    assert_upgrade_fields_reset(&row);
    assert_eq!(case.song("yt:up-new").status, "new");
    assert_eq!(case.song("dg:up-album").status, "new");
    assert_eq!(changes(&report, StatusRule::UpgradeRestoredToDelivered), 1);
    assert_eq!(changes(&report, StatusRule::UpgradeRestoredToNew), 2);
}

#[test]
fn an_upgraded_album_whose_folder_and_downloaded_album_files_exist_stays() {
    let case = Case::new();
    case.fixture
        .write_staged_file("peer/Album/01.flac", 7_000)
        .expect("staged");
    let mut album_up = album("dg:up-album", SongStatus::Upgraded);
    album_up.local_path = Some("/downloads/peer/Album".into());
    case.add_member(&album_up);
    case.add_album_file(
        "dg:up-album",
        "01.flac",
        AlbumFileStatus::Downloaded,
        Some("/downloads/peer/Album/01.flac".into()),
    );

    let report = case.import().expect("import");

    let row = case.song("dg:up-album");
    assert_eq!(row.status, "upgraded");
    assert_eq!(row.local_path, Some(case.downloads("peer/Album")));
    assert_eq!(changes(&report, StatusRule::UpgradedKept), 1);
}

#[test]
fn upgraded_with_its_flac_present_stays_with_its_path_rewritten() {
    let case = Case::new();
    case.fixture
        .write_staged_file("peer/up.flac", 9_000)
        .expect("staged");
    let mut upgraded = song("yt:up", SongStatus::Upgraded);
    upgraded.date_delivered = Some(DATE.into());
    upgraded.selected_format = Some("flac".into());
    upgraded.local_path = Some("/downloads/peer/up.flac".into());
    case.add_member(&upgraded);

    let report = case.import().expect("import");

    let row = case.song("yt:up");
    assert_eq!(row.status, "upgraded");
    assert_eq!(row.selected_format.as_deref(), Some("flac"));
    assert_eq!(row.local_path, Some(case.downloads("peer/up.flac")));
    assert_eq!(changes(&report, StatusRule::UpgradedKept), 1);
}

#[test]
fn downloaded_with_its_staged_file_stays_with_its_path_rewritten() {
    let case = Case::new();
    case.fixture
        .write_staged_file("peer/dl.mp3", 4_000)
        .expect("staged");
    let mut downloaded = song("yt:dl", SongStatus::Downloaded);
    downloaded.local_path = Some("/downloads/peer/dl.mp3".into());
    case.add_member(&downloaded);

    let report = case.import().expect("import");

    let row = case.song("yt:dl");
    assert_eq!(row.status, "downloaded");
    assert_eq!(row.local_path, Some(case.downloads("peer/dl.mp3")));
    assert_eq!(changes(&report, StatusRule::DownloadedKept), 1);
}

#[test]
fn a_downloaded_track_whose_file_is_gone_becomes_new_with_local_path_cleared() {
    let case = Case::new();
    let mut downloaded = song("yt:dl", SongStatus::Downloaded);
    downloaded.local_path = Some("/downloads/peer/gone.mp3".into());
    case.add_member(&downloaded);

    let report = case.import().expect("import");

    let row = case.song("yt:dl");
    assert_eq!(row.status, "new");
    assert_eq!(row.local_path, None);
    assert_eq!(changes(&report, StatusRule::DownloadedToNew), 1);
}

#[test]
fn a_downloaded_album_with_a_staged_file_gone_becomes_new_with_its_album_files_deleted() {
    let case = Case::new();
    // Gone: one of two downloaded album files is missing.
    case.fixture
        .write_staged_file("peer/Gone/01.flac", 7_000)
        .expect("staged");
    let mut gone = album("dg:gone", SongStatus::Downloaded);
    gone.local_path = Some("/downloads/peer/Gone".into());
    case.add_member(&gone);
    case.add_album_file(
        "dg:gone",
        "01.flac",
        AlbumFileStatus::Downloaded,
        Some("/downloads/peer/Gone/01.flac".into()),
    );
    case.add_album_file(
        "dg:gone",
        "02.flac",
        AlbumFileStatus::Downloaded,
        Some("/downloads/peer/Gone/02.flac".into()),
    );
    // Staged: the folder and every downloaded album file exist; a failed file does not count.
    case.fixture
        .write_staged_file("peer/Kept/01.flac", 7_000)
        .expect("staged");
    let mut kept = album("dg:kept", SongStatus::Downloaded);
    kept.local_path = Some("/downloads/peer/Kept".into());
    case.add_member(&kept);
    case.add_album_file(
        "dg:kept",
        "01.flac",
        AlbumFileStatus::Downloaded,
        Some("/downloads/peer/Kept/01.flac".into()),
    );
    case.add_album_file(
        "dg:kept",
        "02.flac",
        AlbumFileStatus::Failed,
        Some("/downloads/peer/Kept/02.flac".into()),
    );

    let report = case.import().expect("import");

    let row = case.song("dg:gone");
    assert_eq!(row.status, "new");
    assert_eq!(row.local_path, None);
    assert!(case.album_file_paths("dg:gone").is_empty());
    let row = case.song("dg:kept");
    assert_eq!(row.status, "downloaded");
    assert_eq!(row.local_path, Some(case.downloads("peer/Kept")));
    assert_eq!(
        case.album_file_paths("dg:kept"),
        vec![
            Some(case.downloads("peer/Kept/01.flac")),
            Some(case.downloads("peer/Kept/02.flac"))
        ]
    );
    assert_eq!(changes(&report, StatusRule::DownloadedToNew), 1);
    assert_eq!(changes(&report, StatusRule::DownloadedKept), 1);
    assert_eq!(report.album_files, 2);
}

#[test]
fn every_other_status_stays_as_it_is() {
    let case = Case::new();
    let others = [
        SongStatus::New,
        SongStatus::Delivered,
        SongStatus::NotFound,
        SongStatus::NoMatch,
        SongStatus::Stalled,
        SongStatus::StalledWaiting,
        SongStatus::Removed,
    ];
    for status in others {
        let mut other = song(&format!("yt:{status}"), status);
        other.local_path = Some("/downloads/peer/missing.mp3".into());
        other.delivered_path = Some("/dest/Chill/x.mp3".into());
        other.selected_format = Some("flac".into());
        case.add_member(&other);
        case.set_stall_fields(&other.source_id);
    }

    let report = case.import().expect("import");

    for status in others {
        let row = case.song(&format!("yt:{status}"));
        assert_eq!(row.status, status.as_str());
        assert_eq!(row.local_path, Some(case.downloads("peer/missing.mp3")));
        assert_eq!(row.selected_format.as_deref(), Some("flac"));
        assert_eq!(
            (row.alt_source_count, row.stall_check_bytes),
            (3, Some(1234))
        );
        assert_eq!(row.stall_check_time.as_deref(), Some(DATE));
    }
    assert!(
        report.status_changes.is_empty(),
        "{:?}",
        report.status_changes
    );
}

// ---------------------------------------------------------------------------
// Sources, songs and memberships
// ---------------------------------------------------------------------------

#[test]
fn every_source_id_is_kept_with_soft_deleted_sources_and_memberships_point_at_the_same_ids() {
    let case = Case::new();
    let mut deleted = FixtureSource::new(
        9,
        SourceType::Discogs,
        "Crates",
        r#"{"username":"fixture-user","list_type":"wantlist"}"#,
    );
    deleted.deleted_at = Some(DATE.into());
    deleted.enabled = false;
    case.fixture.add_source(&deleted).expect("source 9");
    case.fixture
        .add_source(&FixtureSource::new(
            14,
            SourceType::Spotify,
            "Runs",
            r#"{"playlist_url":"https://open.spotify.com/playlist/fixture"}"#,
        ))
        .expect("source 14");
    for (id, source) in [("yt:a", 1), ("dg:b", 9), ("sp:c", 14)] {
        case.fixture
            .add_song(&FixtureSong::new(id, SongStatus::New, Some(source)))
            .expect("song");
        case.fixture
            .add_membership(id, source, MembershipStatus::Pending, None)
            .expect("membership");
    }
    case.fixture
        .add_membership(
            "yt:a",
            14,
            MembershipStatus::Delivered,
            Some("/dest/Runs/a.mp3"),
        )
        .expect("second membership");

    let report = case.import().expect("import");

    let sources: Vec<SourceView> = case.read(|conn| {
        let mut stmt = conn.prepare(
            "SELECT id, name, folder_name, folder_key, enabled, deleted_at, config_json
             FROM sources ORDER BY id",
        )?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                ))
            })?
            .collect();
        rows
    });
    assert_eq!(
        sources,
        vec![
            (
                1,
                "Chill".into(),
                "Chill".into(),
                "chill".into(),
                1,
                None,
                r#"{"playlist_url":"https://www.youtube.com/playlist?list=PLfixture1"}"#.into()
            ),
            (
                9,
                "Crates".into(),
                "Crates".into(),
                "crates".into(),
                0,
                Some(DATE.into()),
                r#"{"username":"fixture-user","list_type":"wantlist"}"#.into()
            ),
            (
                14,
                "Runs".into(),
                "Runs".into(),
                "runs".into(),
                1,
                None,
                r#"{"playlist_url":"https://open.spotify.com/playlist/fixture"}"#.into()
            ),
        ]
    );
    let memberships: Vec<MembershipView> = case.read(|conn| {
        let mut stmt = conn.prepare(
            "SELECT song_id, source_pk, status, delivered_path, delivered_file_id, delivered_size
             FROM source_songs ORDER BY song_id, source_pk",
        )?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            })?
            .collect();
        rows
    });
    let dest = "Runs/a.mp3".to_string();
    assert_eq!(
        memberships,
        vec![
            ("dg:b".into(), 9, "pending".into(), None, None, None),
            ("sp:c".into(), 14, "pending".into(), None, None, None),
            ("yt:a".into(), 1, "pending".into(), None, None, None),
            (
                "yt:a".into(),
                14,
                "delivered".into(),
                Some(dest),
                None,
                None
            ),
        ]
    );
    assert_eq!(
        (report.sources, report.songs, report.memberships),
        (3, 3, 4)
    );

    // The engine's own reader accepts a soft-deleted source's row.
    let db = case.fixture.open_app_db().expect("open");
    let songs = SongStore::new(Arc::clone(&db));
    let lifecycle = soulsync_sync::songs::SongLifecycle::new(songs.clone());
    let store = soulsync_sync::sources::Sources::new(Arc::clone(&db), songs, lifecycle);
    let record = store
        .get_source(SourcePk::new(14).expect("pk"))
        .expect("source 14");
    assert_eq!(record.name, "Runs");
    db.close().expect("close");
}

#[test]
fn a_text_file_source_reads_its_file_into_content_and_keeps_only_its_mode() {
    let case = Case::new();
    case.fixture
        .add_source(&FixtureSource::new(
            4,
            SourceType::Textfile,
            "Notes",
            r#"{"path":"/data/textfiles/notes.txt","mode":"album"}"#,
        ))
        .expect("source 4");
    case.fixture
        .write_text_file("notes.txt", "Fixture Artist - Notes Album\n")
        .expect("text file");

    let report = case.import().expect("import");

    let (config, content): (String, Option<String>) = case.read(|conn| {
        conn.query_row(
            "SELECT config_json, content FROM sources WHERE id = 4",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
    });
    assert_eq!(config, r#"{"mode":"album"}"#);
    assert_eq!(content.as_deref(), Some("Fixture Artist - Notes Album\n"));
    let youtube_content: Option<String> = case
        .read(|conn| conn.query_row("SELECT content FROM sources WHERE id = 1", [], |r| r.get(0)));
    assert_eq!(youtube_content, None);
    assert!(report.warnings.is_empty(), "{:?}", report.warnings);
}

#[test]
fn a_text_file_source_whose_file_is_missing_imports_empty_content_and_a_warning() {
    let case = Case::new();
    case.fixture
        .add_source(&FixtureSource::new(
            12,
            SourceType::Textfile,
            "Theo",
            r#"{"path":"/data/textfiles/theo.txt","mode":"track"}"#,
        ))
        .expect("source 12");

    let report = case.import().expect("import");

    let (config, content): (String, Option<String>) = case.read(|conn| {
        conn.query_row(
            "SELECT config_json, content FROM sources WHERE id = 12",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
    });
    assert_eq!(config, r#"{"mode":"track"}"#);
    assert_eq!(content.as_deref(), Some(""));
    assert_eq!(
        report.warnings,
        vec![ImportWarning::MissingTextFile {
            source_pk: SourcePk::new(12).expect("pk"),
            path: case.fixture.layout().textfiles_dir.join("theo.txt"),
        }]
    );
}

#[test]
fn songs_copy_every_column_with_paths_rewritten_and_null_counters_as_zero() {
    let case = Case::new();
    let mut full = song("yt:full", SongStatus::Delivered);
    full.slsk_username = Some("fixture-peer".into());
    full.selected_filename = Some("@@peer\\full.mp3".into());
    full.selected_format = Some("mp3".into());
    full.date_downloaded = Some(DATE.into());
    full.date_queued = Some(DATE.into());
    full.local_path = Some("/downloads/peer/full.mp3".into());
    full.date_delivered = Some(DATE.into());
    full.delivered_path = Some("/dest/Chill/full.mp3".into());
    full.alt_source_count = None;
    full.search_attempts = None;
    case.add_member(&full);
    case.fixture
        .with_songs_db(|conn| {
            conn.execute(
                "UPDATE songs SET version = 'Live', selected_bitrate = 320,
                                  last_search_date = ?1, tracklist_json = '[\"a\"]',
                                  failed_peers_json = '[\"p\"]', last_upgrade_check = ?1,
                                  stall_check_time = ?1, stall_check_bytes = 5
                 WHERE source_id = 'yt:full'",
                [DATE],
            )
            .map(|_| ())
        })
        .expect("extra columns");

    case.import().expect("import");

    let row: Vec<(String, Value)> = case.read(|conn| {
        let mut stmt = conn.prepare("SELECT * FROM songs WHERE source_id = 'yt:full'")?;
        let names: Vec<String> = stmt
            .column_names()
            .into_iter()
            .map(str::to_string)
            .collect();
        stmt.query_row([], |r| {
            names
                .iter()
                .enumerate()
                .map(|(i, name)| Ok((name.clone(), r.get::<_, Value>(i)?)))
                .collect()
        })
    });
    let text = |value: &str| Value::Text(value.to_string());
    let dest = "Chill/full.mp3";
    let expected: Vec<(String, Value)> = [
        ("source_id", text("yt:full")),
        ("source_type", text("youtube")),
        ("search_mode", text("track")),
        ("raw_title", text("Fixture Artist - Song yt:full")),
        ("artist", text("Fixture Artist")),
        ("title", text("Song yt:full")),
        ("version", text("Live")),
        ("status", text("delivered")),
        ("date_added", text(DATE)),
        ("date_downloaded", text(DATE)),
        ("slsk_username", text("fixture-peer")),
        ("selected_filename", text("@@peer\\full.mp3")),
        ("selected_format", text("mp3")),
        ("selected_bitrate", Value::Integer(320)),
        ("date_queued", text(DATE)),
        ("local_path", text(&case.downloads("peer/full.mp3"))),
        ("date_delivered", text(DATE)),
        ("delivered_path", text(dest)),
        ("last_upgrade_check", text(DATE)),
        ("stall_check_bytes", Value::Integer(5)),
        ("stall_check_time", text(DATE)),
        ("stall_active_secs", Value::Integer(0)),
        ("alt_source_count", Value::Integer(0)),
        ("last_search_date", text(DATE)),
        ("search_attempts", Value::Integer(0)),
        ("source_table_id", Value::Integer(1)),
        ("tracklist_json", text("[\"a\"]")),
        ("failed_peers_json", text("[\"p\"]")),
        // The sync schema's v2 column. The legacy database has no such size, so the importer leaves it empty.
        ("selected_size", Value::Null),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_string(), value))
    .collect();
    assert_eq!(row, expected);
}

#[test]
fn orphan_songs_of_a_missing_source_keep_their_rows_with_no_membership() {
    let case = Case::new();
    for n in 0..3 {
        let mut orphan =
            FixtureSong::new(&format!("yt:orphan-{n}"), SongStatus::Delivered, Some(6));
        orphan.delivered_path = Some(format!("/dest/Gone/{n}.mp3"));
        case.fixture.add_song(&orphan).expect("orphan");
    }
    case.fixture
        .add_song(&FixtureSong::new(
            "yt:orphan-11",
            SongStatus::NotFound,
            Some(11),
        ))
        .expect("orphan of 11");

    let report = case.import().expect("import");

    for n in 0..3 {
        let row = case.song(&format!("yt:orphan-{n}"));
        assert_eq!(row.status, "delivered");
        assert_eq!(row.delivered_path, Some(format!("Gone/{n}.mp3")));
    }
    assert_eq!(case.song("yt:orphan-11").status, "not_found");
    let (orphan_rows, memberships): (i64, i64) = case.read(|conn| {
        Ok((
            conn.query_row(
                "SELECT COUNT(*) FROM songs WHERE source_table_id IN (6, 11)",
                [],
                |r| r.get(0),
            )?,
            conn.query_row("SELECT COUNT(*) FROM source_songs", [], |r| r.get(0))?,
        ))
    });
    assert_eq!((orphan_rows, memberships), (4, 0));
    assert_eq!((report.songs, report.memberships), (4, 0));
}

#[test]
fn a_membership_of_a_missing_source_fails_with_orphan_membership_and_writes_no_row() {
    let case = Case::new();
    case.add_member(&song("yt:ok", SongStatus::New));
    case.fixture
        .add_song(&FixtureSong::new("yt:orphan", SongStatus::New, Some(6)))
        .expect("song");
    case.fixture
        .add_membership("yt:orphan", 6, MembershipStatus::Pending, None)
        .expect("orphan membership");

    let err = case.import().expect_err("orphan membership refused");

    match err {
        ImportError::OrphanMembership { song_id, source_pk } => {
            assert_eq!((song_id.as_str(), source_pk), ("yt:orphan", 6));
        }
        other => panic!("expected OrphanMembership, got {other:?}"),
    }
    assert!(
        case.engine_row_counts()
            .iter()
            .all(|(_, count)| *count == 0),
        "{:?}",
        case.engine_row_counts()
    );
    assert!(!case.fixture.app_paths(true).secrets_path().exists());
    assert!(!case.built_in_engine());
}

// ---------------------------------------------------------------------------
// Album files and pipeline runs
// ---------------------------------------------------------------------------

#[test]
fn album_files_import_with_their_paths_rewritten_and_one_without_a_song_row_is_skipped() {
    let case = Case::new();
    let mut delivered = album("dg:album", SongStatus::Delivered);
    delivered.delivered_path = Some("/dest/Chill/Album".into());
    case.add_member(&delivered);
    case.add_album_file(
        "dg:album",
        "01.flac",
        AlbumFileStatus::Downloaded,
        Some("/downloads/peer/Album/01.flac".into()),
    );
    case.add_album_file(
        "dg:missing-song",
        "01.flac",
        AlbumFileStatus::Downloaded,
        None,
    );

    let report = case.import().expect("import");

    assert_eq!(
        case.album_file_paths("dg:album"),
        vec![Some(case.downloads("peer/Album/01.flac"))]
    );
    assert!(case.album_file_paths("dg:missing-song").is_empty());
    assert_eq!((report.album_files, report.album_files_skipped), (1, 1));
    let ids: Vec<i64> = case.read(|conn| {
        let mut stmt = conn.prepare("SELECT id FROM album_files")?;
        let rows = stmt.query_map([], |r| r.get(0))?.collect();
        rows
    });
    assert_eq!(ids, vec![1], "the album file keeps its legacy id");
}

#[test]
fn pipeline_runs_import_with_their_ids_and_a_running_run_becomes_interrupted() {
    let case = Case::new();
    case.fixture
        .with_songs_db(|conn| {
            conn.execute_batch(
                "INSERT INTO pipeline_runs (id, run_number, started_at, finished_at, duration_secs,
                                            new_songs, downloads_queued, delivered, status,
                                            headline, headline_level)
                 VALUES (10, 7, '2026-11-01T04:30:00+00:00', '2026-11-01T04:40:00+00:00', 600.0,
                         2, 3, 4, 'completed', 'run 7', 'warning'),
                        (25, 8, '2026-11-02T04:30:00+00:00', NULL, NULL,
                         NULL, NULL, NULL, 'running', NULL, NULL);",
            )
        })
        .expect("runs");

    let report = case.import().expect("import");

    let db = case.fixture.open_app_db().expect("open");
    let runs = SongStore::new(Arc::clone(&db))
        .recent_pipeline_runs(10)
        .expect("Activity history");
    db.close().expect("close");
    let summary: Vec<_> = runs
        .iter()
        .map(|run| {
            (
                run.id,
                run.run_number,
                run.status,
                run.headline_level,
                run.headline.clone(),
                run.finished_at.clone(),
            )
        })
        .collect();
    assert_eq!(
        summary,
        vec![
            (
                25,
                8,
                PipelineRunStatus::Interrupted,
                HeadlineLevel::Info,
                None,
                None
            ),
            (
                10,
                7,
                PipelineRunStatus::Completed,
                HeadlineLevel::Warning,
                Some("run 7".into()),
                Some("2026-11-01T04:40:00+00:00".into())
            ),
        ]
    );
    assert_eq!(runs[1].duration_secs, Some(600.0));
    assert_eq!(report.pipeline_runs, 2);
    assert_eq!(changes(&report, StatusRule::RunningRunInterrupted), 1);

    // A new run numbers after the imported ids.
    let next_id: i64 = case.read(|conn| {
        conn.query_row(
            "SELECT seq FROM sqlite_sequence WHERE name = 'pipeline_runs'",
            [],
            |r| r.get(0),
        )
    });
    assert_eq!(next_id, 25);
}

// ---------------------------------------------------------------------------
// Report and transaction
// ---------------------------------------------------------------------------

#[test]
fn every_source_membership_and_album_file_value_the_legacy_setup_wrote_imports() {
    // One row per value the legacy setup writes: source types and configs
    // (`dashboard/routes/api_sources.py`), song source types and search modes
    // (`automator/sources/`), membership statuses (the `source_songs` CHECK list) and album file
    // statuses (`automator/state.py` `VALID_FILE_STATUSES`). Song statuses are in the standard
    // fixture.
    let case = Case::new();
    let mut disabled = FixtureSource::new(
        2,
        SourceType::Spotify,
        "Runs",
        r#"{"playlist_url":"https://open.spotify.com/playlist/fixture"}"#,
    );
    disabled.enabled = false;
    for source in [
        disabled,
        FixtureSource::new(
            3,
            SourceType::Discogs,
            "Crates",
            r#"{"username":"fixture-user","list_type":"collection"}"#,
        ),
        FixtureSource::new(
            4,
            SourceType::Discogs,
            "Wants",
            r#"{"username":"fixture-user","list_type":"wantlist"}"#,
        ),
        FixtureSource::new(
            5,
            SourceType::Textfile,
            "Tracks",
            r#"{"path":"/data/textfiles/tracks.txt","mode":"track"}"#,
        ),
        FixtureSource::new(
            8,
            SourceType::Textfile,
            "Albums",
            r#"{"path":"/data/textfiles/albums.txt","mode":"album"}"#,
        ),
    ] {
        case.fixture.add_source(&source).expect("source");
    }
    let songs = [
        (
            "yt:a",
            SourceType::Youtube,
            SearchMode::Track,
            1,
            MembershipStatus::Pending,
        ),
        (
            "sp:b",
            SourceType::Spotify,
            SearchMode::Track,
            2,
            MembershipStatus::Failed,
        ),
        (
            "dg:c",
            SourceType::Discogs,
            SearchMode::Album,
            4,
            MembershipStatus::Missing,
        ),
        (
            "tf:d",
            SourceType::Textfile,
            SearchMode::Track,
            5,
            MembershipStatus::Delivered,
        ),
        (
            "tf:e",
            SourceType::Textfile,
            SearchMode::Album,
            8,
            MembershipStatus::Pending,
        ),
    ];
    for (id, source_type, search_mode, source, membership) in songs {
        let mut row = FixtureSong::new(id, SongStatus::NotFound, Some(source));
        row.source_type = source_type;
        row.search_mode = search_mode;
        case.fixture.add_song(&row).expect("song");
        case.fixture
            .add_membership(id, source, membership, None)
            .expect("membership");
    }
    for (name, status) in [
        ("01.flac", AlbumFileStatus::Queued),
        ("02.flac", AlbumFileStatus::Downloaded),
        ("03.flac", AlbumFileStatus::Failed),
    ] {
        case.add_album_file("dg:c", name, status, None);
    }

    case.import().expect("import");

    let sources: Vec<(i64, String, bool, String)> = case.read(|conn| {
        let mut stmt =
            conn.prepare("SELECT id, type, enabled, config_json FROM sources ORDER BY id")?;
        let rows = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
            .collect();
        rows
    });
    assert_eq!(
        sources,
        vec![
            (
                1,
                "youtube".into(),
                true,
                r#"{"playlist_url":"https://www.youtube.com/playlist?list=PLfixture1"}"#.into()
            ),
            (
                2,
                "spotify".into(),
                false,
                r#"{"playlist_url":"https://open.spotify.com/playlist/fixture"}"#.into()
            ),
            (
                3,
                "discogs".into(),
                true,
                r#"{"username":"fixture-user","list_type":"collection"}"#.into()
            ),
            (
                4,
                "discogs".into(),
                true,
                r#"{"username":"fixture-user","list_type":"wantlist"}"#.into()
            ),
            (5, "textfile".into(), true, r#"{"mode":"track"}"#.into()),
            (8, "textfile".into(), true, r#"{"mode":"album"}"#.into()),
        ]
    );
    let imported: Vec<(String, String, String, i64, String)> = case.read(|conn| {
        let mut stmt = conn.prepare(
            "SELECT s.source_id, s.source_type, s.search_mode, m.source_pk, m.status
             FROM songs s JOIN source_songs m ON m.song_id = s.source_id ORDER BY m.source_pk",
        )?;
        let rows = stmt
            .query_map([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?
            .collect();
        rows
    });
    assert_eq!(
        imported,
        vec![
            (
                "yt:a".into(),
                "youtube".into(),
                "track".into(),
                1,
                "pending".into()
            ),
            (
                "sp:b".into(),
                "spotify".into(),
                "track".into(),
                2,
                "failed".into()
            ),
            (
                "dg:c".into(),
                "discogs".into(),
                "album".into(),
                4,
                "missing".into()
            ),
            (
                "tf:d".into(),
                "textfile".into(),
                "track".into(),
                5,
                "delivered".into()
            ),
            (
                "tf:e".into(),
                "textfile".into(),
                "album".into(),
                8,
                "pending".into()
            ),
        ]
    );
    let file_statuses: Vec<String> = case.read(|conn| {
        let mut stmt =
            conn.prepare("SELECT status FROM album_files WHERE source_id = 'dg:c' ORDER BY id")?;
        let rows = stmt.query_map([], |r| r.get(0))?.collect();
        rows
    });
    assert_eq!(file_statuses, vec!["queued", "downloaded", "failed"]);
}

#[test]
fn every_headline_level_the_legacy_setup_wrote_imports_with_success_as_info() {
    // `automator/main.py` `run_pipeline` writes info, warning, error and success; the engine's
    // own headline gives the same two success headlines the info level.
    let case = Case::new();
    case.fixture
        .with_songs_db(|conn| {
            conn.execute_batch(
                "INSERT INTO pipeline_runs (id, run_number, started_at, status, headline_level)
                 VALUES (1, 1, '2026-11-01T04:30:00+00:00', 'completed', 'info'),
                        (2, 2, '2026-11-02T04:30:00+00:00', 'completed', 'warning'),
                        (3, 3, '2026-11-03T04:30:00+00:00', 'failed', 'error'),
                        (4, 4, '2026-11-04T04:30:00+00:00', 'completed', 'success'),
                        (5, 5, '2026-11-05T04:30:00+00:00', 'completed', NULL);",
            )
        })
        .expect("runs");

    let report = case.import().expect("import");

    let db = case.fixture.open_app_db().expect("open app db");
    let runs = SongStore::new(Arc::clone(&db))
        .recent_pipeline_runs(10)
        .expect("runs");
    db.close().expect("close");
    let mut levels: Vec<_> = runs
        .iter()
        .map(|run| (run.id, run.headline_level))
        .collect();
    levels.sort_by_key(|(id, _)| *id);
    assert_eq!(
        levels,
        vec![
            (1, HeadlineLevel::Info),
            (2, HeadlineLevel::Warning),
            (3, HeadlineLevel::Error),
            (4, HeadlineLevel::Info),
            (5, HeadlineLevel::Info),
        ]
    );
    assert_eq!(report.pipeline_runs, 5);
}

#[test]
fn a_headline_level_the_legacy_setup_never_wrote_is_refused() {
    let case = Case::new();
    case.fixture
        .with_songs_db(|conn| {
            conn.execute(
                "INSERT INTO pipeline_runs (run_number, started_at, status, headline_level)
                 VALUES (1, '2026-11-01T04:30:00+00:00', 'completed', 'debug')",
                [],
            )
            .map(|_| ())
        })
        .expect("run");

    let err = case.import().expect_err("refused");

    match err {
        ImportError::UnknownLegacyValue {
            table,
            column,
            value,
        } => {
            assert_eq!(
                (table, column, value.as_str()),
                ("pipeline_runs", "headline_level", "debug")
            );
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn the_report_counts_match_the_standard_fixture() {
    let (case, counts) = Case::standard();

    let report = case.run().expect("import");

    assert_eq!(report.sources, counts.sources);
    assert_eq!(report.songs, counts.songs);
    assert_eq!(report.memberships, counts.memberships);
    assert_eq!(report.album_files, counts.album_audio_files);
    assert_eq!(report.album_files_skipped, 0);
    assert_eq!(report.pipeline_runs, counts.pipeline_runs);
    // The standard set: queued, downloading and searching to new; upgrade_queued with
    // date_delivered back to delivered; upgraded and downloaded with their staged files kept; run 3
    // left running.
    let expected: BTreeMap<StatusRule, usize> = [
        (StatusRule::InFlightToNew, 3),
        (StatusRule::UpgradeRestoredToDelivered, 1),
        (StatusRule::UpgradedKept, 1),
        (StatusRule::DownloadedKept, 1),
        (StatusRule::RunningRunInterrupted, 1),
    ]
    .into_iter()
    .collect();
    assert_eq!(report.status_changes, expected);
    assert_eq!(report.warnings.len(), counts.missing_text_files);
    assert_eq!(
        case.engine_row_counts(),
        vec![
            ("sources", counts.sources as i64),
            ("songs", counts.songs as i64),
            ("source_songs", counts.memberships as i64),
            ("album_files", counts.album_audio_files as i64),
            ("delivered_album_files", counts.album_audio_files as i64),
            ("pipeline_runs", counts.pipeline_runs as i64),
        ]
    );
    let text = report.to_string();
    assert!(text.contains("album files skipped: 0"), "{text}");
    assert!(
        text.contains("queued, downloading or searching to new: 3"),
        "{text}"
    );
}

#[test]
fn a_failure_inside_the_row_transaction_leaves_every_engine_table_empty() {
    let case = Case::new();
    case.add_member(&song("yt:ok", SongStatus::New));
    // A membership of a song `songs.db` does not hold: planning accepts it, and the app
    // database's foreign key refuses it inside the row transaction, after the sources and songs
    // were inserted.
    case.fixture
        .with_songs_db(|conn| {
            conn.execute_batch(
                "PRAGMA foreign_keys = OFF;
                 INSERT INTO source_songs (song_id, source_pk, status, date_added)
                 VALUES ('yt:no-song-row', 1, 'pending', '2026-12-01T10:00:00+00:00');",
            )
        })
        .expect("membership without a song");

    let err = case.import().expect_err("row transaction fails");

    assert!(matches!(err, ImportError::Db(_)), "{err:?}");
    assert!(
        case.engine_row_counts()
            .iter()
            .all(|(_, count)| *count == 0),
        "{:?}",
        case.engine_row_counts()
    );
    assert!(!case.built_in_engine());
    let any_run: Option<i64> = case.read(|conn| {
        conn.query_row("SELECT id FROM pipeline_runs LIMIT 1", [], |r| r.get(0))
            .optional()
    });
    assert_eq!(any_run, None);
    // The rerun converges once the cause is gone.
    case.fixture
        .with_songs_db(|conn| {
            conn.execute(
                "DELETE FROM source_songs WHERE song_id = 'yt:no-song-row'",
                [],
            )
            .map(|_| ())
        })
        .expect("fix songs.db");
    let report = case.run().expect("rerun");
    assert_eq!((report.songs, report.memberships), (1, 1));
}

#[test]
fn a_rerun_after_a_successful_import_is_refused_and_changes_no_row() {
    let case = Case::new();
    case.add_member(&song("yt:ok", SongStatus::New));
    case.import().expect("import");
    let before = case.engine_row_counts();

    let err = case.run().expect_err("rerun refused");

    assert!(
        matches!(err, ImportError::EngineTablesNotEmpty { .. }),
        "{err:?}"
    );
    assert_eq!(case.engine_row_counts(), before);
}
