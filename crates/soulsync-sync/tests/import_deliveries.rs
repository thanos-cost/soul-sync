//! `run_import` deliveries stage: delivered tracks and album audio files matched to file IDs
//! through a scan, with the delivered size rule of the
//! Phase 6 cutover.
//!
//! Every test builds its fixture with the legacy fixture builder in a `tempfile` folder and calls
//! `run_import` the way the shell does. None reads the owner's files.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rusqlite::params;
use soulsync_core::app_db::{AppDb, AppDbError};
use soulsync_core::settings::SettingsStore;
use soulsync_sync::delivery::{
    DeliveryBatchOutcome, DeliveryDeps, DeliveryOutcome, DeliveryService, FakeRescanTrigger,
};
use soulsync_sync::events::FakeSyncEventObserver;
use soulsync_sync::importer::fixture::{
    FixtureAlbumFile, FixtureRoot, FixtureSong, FixtureSource, LegacyFixture,
};
use soulsync_sync::importer::{
    run_import, DeliveryCounts, DeliveryKind, ImportError, ImportReport, UnmatchedDelivery,
};
use soulsync_sync::slskd::{PeerUsername, RemotePath};
use soulsync_sync::songs::{
    AlbumFileStatus, MembershipStatus, QueueTrackSelection, SearchMode, SongId, SongLifecycle,
    SongStatus, SongStore, SourcePk, SourceType,
};
use soulsync_sync::sources::Sources;
use soulsync_sync::status::{EngineStatusStore, IgnoringEngineStatusObserver, SlskdHelperState};
use soulsync_sync::{CancelToken, FakeClock, StagingIndex, StagingRoot};

const DATE: &str = "2026-12-01T10:00:00+00:00";
const CHILL: i64 = 1;
const CRATES: i64 = 3;

/// A fixture in its own `tempfile` folder with source 1 (YouTube, "Chill") and source 3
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

    fn dest(&self, rel: &str) -> PathBuf {
        self.fixture.layout().dest_root.join(rel)
    }

    /// A delivered track song of source 1 whose membership and song row record `delivered_path`.
    fn delivered_track(&self, id: &str, delivered_path: &str) {
        self.delivered_track_with(id, Some(delivered_path), Some(delivered_path));
    }

    fn delivered_track_with(
        &self,
        id: &str,
        membership_path: Option<&str>,
        song_path: Option<&str>,
    ) {
        let mut song = FixtureSong::new(id, SongStatus::Delivered, Some(CHILL));
        song.delivered_path = song_path.map(str::to_string);
        song.date_delivered = Some(DATE.to_string());
        self.fixture.add_song(&song).expect("song");
        self.fixture
            .add_membership(id, CHILL, MembershipStatus::Delivered, membership_path)
            .expect("membership");
    }

    /// A delivered album song of source 3 delivered to `folder`, a path under the dest root.
    fn delivered_album(&self, id: &str, folder: &str) {
        let mut song = FixtureSong::new(id, SongStatus::Delivered, Some(CRATES));
        song.source_type = SourceType::Discogs;
        song.search_mode = SearchMode::Album;
        song.delivered_path = Some(format!("/dest/{folder}"));
        song.date_delivered = Some(DATE.to_string());
        self.fixture.add_song(&song).expect("album song");
        self.fixture
            .add_membership(
                id,
                CRATES,
                MembershipStatus::Delivered,
                song.delivered_path.as_deref(),
            )
            .expect("album membership");
    }

    /// An `album_files` row of `song_id` for the Soulseek path `remote` with `size`.
    fn album_file_row(&self, song_id: &str, remote: &str, size: i64) {
        self.fixture
            .add_album_file(&FixtureAlbumFile {
                source_id: song_id.to_string(),
                filename: remote.to_string(),
                size,
                extension: "flac".to_string(),
                status: AlbumFileStatus::Downloaded,
                local_path: None,
            })
            .expect("album file row");
    }

    /// `(rel_in_album, file_id, delivered_size)` of every `delivered_album_files` row of one
    /// membership, sorted by `rel_in_album`.
    fn album_rows(&self, id: &str, source_pk: i64) -> Vec<(String, i64, Option<i64>)> {
        self.read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT rel_in_album, file_id, delivered_size FROM delivered_album_files
                 WHERE song_id = ?1 AND source_pk = ?2 ORDER BY rel_in_album",
            )?;
            let rows = stmt
                .query_map(params![id, source_pk], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
    }

    fn audio(&self, rel: &str, size: usize) -> PathBuf {
        self.fixture
            .write_audio_file(FixtureRoot::Dest, rel, size)
            .expect("audio file")
    }

    /// Create the data folder with a live `files` row and an `analysis` row for each file in
    /// `analysed`, as the app's analysis and fill-empty writer leave them.
    fn prepare_with_analysis(&self, analysed: &[Analysis<'_>]) {
        self.fixture
            .prepare_data_folder_with(|db| {
                for analysis in analysed {
                    record_analysis(db, analysis)?;
                }
                Ok(())
            })
            .expect("data folder with analysis rows");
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
        run_import(self.fixture.import_options(), self.fixture.import_deps())
    }

    fn read<T>(&self, f: impl FnOnce(&rusqlite::Connection) -> rusqlite::Result<T>) -> T {
        let db = self.fixture.open_app_db().expect("open app db");
        let value = db
            .read(|conn| f(conn).map_err(AppDbError::from))
            .expect("read");
        db.close().expect("close");
        value
    }

    /// The live file ID at `path` in the app database's `files` table.
    fn live_file_id(&self, path: &Path) -> i64 {
        let path = path.to_str().expect("utf-8 path").to_string();
        self.read(|conn| {
            conn.query_row(
                "SELECT file_id FROM files WHERE abs_path = ?1 AND vanished_at IS NULL",
                [path],
                |row| row.get(0),
            )
        })
    }

    /// `(status, delivered_file_id, delivered_size)` of one membership.
    fn membership(&self, id: &str, source_pk: i64) -> (String, Option<i64>, Option<i64>) {
        self.read(|conn| {
            conn.query_row(
                "SELECT status, delivered_file_id, delivered_size FROM source_songs
                 WHERE song_id = ?1 AND source_pk = ?2",
                params![id, source_pk],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
        })
    }
}

/// One file's `analysis` row.
struct Analysis<'a> {
    path: &'a Path,
    fill_empty_write: &'a str,
    written_key: Option<&'a str>,
    written_bpm: Option<i64>,
}

impl<'a> Analysis<'a> {
    fn new(path: &'a Path, fill_empty_write: &'a str) -> Self {
        Self {
            path,
            fill_empty_write,
            written_key: None,
            written_bpm: None,
        }
    }
}

/// A live `files` row for the file at `analysis.path` and its `analysis` row.
fn record_analysis(db: &AppDb, analysis: &Analysis<'_>) -> Result<(), AppDbError> {
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::metadata(analysis.path).expect("analysed file");
    let abs_path = analysis.path.to_str().expect("utf-8 path").to_string();
    db.transaction(|tx| {
        tx.execute(
            "INSERT INTO files (abs_path, inode, size_bytes, mtime_ns, last_seen_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                abs_path,
                i64::try_from(meta.ino()).expect("inode"),
                i64::try_from(meta.len()).expect("size"),
                meta.mtime() * 1_000_000_000 + meta.mtime_nsec(),
                DATE
            ],
        )?;
        tx.execute(
            "INSERT INTO analysis (file_id, status, key_camelot, bpm, key_analyzer, bpm_analyzer,
                                   analyzed_at, fill_empty_write, written_key, written_bpm)
             VALUES (?1, 'done', '8A', 124.0, 'fixture', 'fixture', ?2, ?3, ?4, ?5)",
            params![
                tx.last_insert_rowid(),
                DATE,
                analysis.fill_empty_write,
                analysis.written_key,
                analysis.written_bpm
            ],
        )?;
        Ok(())
    })
}

#[test]
fn a_delivered_track_at_its_recorded_path_gets_the_live_file_id() {
    let case = Case::new();
    let path = case.audio("Chill/Fixture Artist - One.mp3", 5_000);
    case.delivered_track("yt:one", "/dest/Chill/Fixture Artist - One.mp3");

    let report = case.import().expect("import");

    let file_id = case.live_file_id(&path);
    assert_eq!(
        case.membership("yt:one", CHILL),
        ("delivered".to_string(), Some(file_id), Some(5_000))
    );
    assert_eq!(
        (
            report.deliveries.tracks_matched,
            report.deliveries.tracks_unmatched
        ),
        (1, 0)
    );
    assert!(report.unmatched_deliveries.is_empty());
}

#[test]
fn the_report_lists_unmatched_deliveries_by_source() {
    let case = Case::new();
    // A track delivered for sources 3 and 1, both copies gone, and an album of source 3 whose
    // folder is gone.
    let mut song = FixtureSong::new("yt:gone", SongStatus::Delivered, Some(CHILL));
    song.delivered_path = Some("Chill/Fixture Artist - Gone.mp3".to_string());
    song.date_delivered = Some(DATE.to_string());
    case.fixture.add_song(&song).expect("song");
    for (source_pk, path) in [
        (CRATES, "Crates/Fixture Artist - Gone.mp3"),
        (CHILL, "Chill/Fixture Artist - Gone.mp3"),
    ] {
        case.fixture
            .add_membership(
                "yt:gone",
                source_pk,
                MembershipStatus::Delivered,
                Some(path),
            )
            .expect("membership");
    }
    case.delivered_album("dg:gone", "Crates/Fixture Artist - Gone Album");

    let report = case.import().expect("import");

    let by_source: Vec<_> = report
        .unmatched_deliveries
        .iter()
        .map(|delivery| {
            (
                delivery.source_pk.get(),
                delivery.song_id.as_str().to_string(),
                delivery.kind,
            )
        })
        .collect();
    assert_eq!(
        by_source,
        vec![
            (CHILL, "yt:gone".to_string(), DeliveryKind::Track),
            (CRATES, "dg:gone".to_string(), DeliveryKind::Album),
            (CRATES, "yt:gone".to_string(), DeliveryKind::Track),
        ]
    );
    let text = report.to_string();
    let expected = format!(
        "unmatched deliveries by source:\n  source 1:\n    yt:gone (track): {}\n  source 3:\n    dg:gone (album): {}\n    yt:gone (track): {}\n",
        case.dest("Chill/Fixture Artist - Gone.mp3").display(),
        case.dest("Crates/Fixture Artist - Gone Album").display(),
        case.dest("Crates/Fixture Artist - Gone.mp3").display(),
    );
    assert!(text.contains(&expected), "{text}");
}

#[test]
fn a_track_moved_before_the_import_stays_delivered_with_no_file_id_and_is_reported() {
    let case = Case::new();
    case.audio("Chill/Moved/Fixture Artist - Moved.mp3", 5_100);
    case.delivered_track("yt:moved", "/dest/Chill/Fixture Artist - Moved.mp3");

    let report = case.import().expect("import");

    assert_eq!(
        case.membership("yt:moved", CHILL),
        ("delivered".to_string(), None, None)
    );
    assert_eq!(
        (
            report.deliveries.tracks_matched,
            report.deliveries.tracks_unmatched
        ),
        (0, 1)
    );
    assert_eq!(
        report.unmatched_deliveries,
        vec![UnmatchedDelivery {
            source_pk: SourcePk::new(CHILL).expect("source pk"),
            song_id: SongId::new("yt:moved").expect("song id"),
            kind: DeliveryKind::Track,
            path: case.dest("Chill/Fixture Artist - Moved.mp3"),
        }]
    );
}

#[test]
fn a_dest_relative_path_as_delivery_py_writes_it_and_the_song_row_path_both_match() {
    let case = Case::new();
    let relative = case.audio("Chill/Fixture Artist - Relative.mp3", 5_200);
    let mirrored = case.audio("Chill/Fixture Artist - Mirrored.mp3", 5_300);
    case.delivered_track("yt:relative", "Chill/Fixture Artist - Relative.mp3");
    // No membership path: the song row's mirror path counts.
    case.delivered_track_with(
        "yt:mirrored",
        None,
        Some("/dest/Chill/Fixture Artist - Mirrored.mp3"),
    );

    let report = case.import().expect("import");

    assert_eq!(
        case.membership("yt:relative", CHILL),
        (
            "delivered".to_string(),
            Some(case.live_file_id(&relative)),
            Some(5_200)
        )
    );
    assert_eq!(
        case.membership("yt:mirrored", CHILL),
        (
            "delivered".to_string(),
            Some(case.live_file_id(&mirrored)),
            Some(5_300)
        )
    );
    assert_eq!(
        (
            report.deliveries.tracks_matched,
            report.deliveries.tracks_unmatched
        ),
        (2, 0)
    );
}

#[test]
fn a_delivered_album_with_disc_subfolders_gets_one_row_per_audio_file_and_none_for_other_files() {
    let case = Case::new();
    let album = "Crates/Fixture Artist - Album";
    let one = case.audio(&format!("{album}/CD1/01 - One.flac"), 7_000);
    let two = case.audio(&format!("{album}/CD2/01 - Two.flac"), 7_200);
    for other in [
        "cover.jpg",
        "Fixture Artist - Album.cue",
        "rip.log",
        "CD1/scan.jpg",
    ] {
        case.audio(&format!("{album}/{other}"), 300);
    }
    case.delivered_album("dg:album", album);
    case.album_file_row("dg:album", "@@peer\\Album\\CD1\\01 - One.flac", 7_000);
    case.album_file_row("dg:album", "@@peer\\Album\\CD2\\01 - Two.flac", 7_200);

    let report = case.import().expect("import");

    assert_eq!(
        case.album_rows("dg:album", CRATES),
        vec![
            (
                "CD1/01 - One.flac".to_string(),
                case.live_file_id(&one),
                Some(7_000)
            ),
            (
                "CD2/01 - Two.flac".to_string(),
                case.live_file_id(&two),
                Some(7_200)
            ),
        ]
    );
    // The album membership keeps no file ID of its own, as Phase 5's album commit leaves it.
    assert_eq!(
        case.membership("dg:album", CRATES),
        ("delivered".to_string(), None, None)
    );
    assert_eq!(
        (
            report.deliveries.albums_matched,
            report.deliveries.albums_unmatched,
            report.deliveries.album_audio_files_matched
        ),
        (1, 0, 2)
    );
}

/// The cutover checks the report against `songs.db`: matched plus unmatched album deliveries
/// equal the delivered album memberships that `songs.db` holds, whatever number of audio files
/// each album has.
#[test]
fn album_deliveries_count_delivered_album_memberships_the_way_songs_db_counts_them() {
    let case = Case::new();
    let two = "Crates/Fixture Artist - Two Files";
    case.audio(&format!("{two}/01 - One.flac"), 7_000);
    case.audio(&format!("{two}/02 - Two.flac"), 7_100);
    let one = "Crates/Fixture Artist - One File";
    case.audio(&format!("{one}/01 - One.flac"), 7_200);
    case.delivered_album("dg:two", two);
    case.delivered_album("dg:one", one);
    case.delivered_album("dg:gone", "Crates/Fixture Artist - Gone");
    case.delivered_track("yt:track", "/dest/Chill/Fixture Artist - Track.mp3");
    case.audio("Chill/Fixture Artist - Track.mp3", 5_000);

    let report = case.import().expect("import");

    let songs_db = rusqlite::Connection::open_with_flags(
        &case.fixture.layout().songs_db,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .expect("open songs.db");
    let delivered_albums: usize = songs_db
        .query_row(
            "SELECT COUNT(*) FROM source_songs m JOIN songs s ON s.source_id = m.song_id
             WHERE m.status = 'delivered' AND s.search_mode = 'album'",
            [],
            |row| row.get(0),
        )
        .expect("count delivered album memberships");
    assert_eq!(delivered_albums, 3);
    let text = report.to_string();
    assert!(
        text.contains("album deliveries: 2 matched, 1 unmatched\n"),
        "{text}"
    );
    assert!(text.contains("album audio files matched: 3\n"), "{text}");
    assert!(
        text.contains("track deliveries: 1 matched, 0 unmatched\n"),
        "{text}"
    );
    assert!(text.contains("    dg:gone (album): "), "{text}");
}

#[test]
fn a_delivery_with_no_recorded_path_or_an_album_at_the_dest_root_is_unmatched_and_takes_no_file() {
    let case = Case::new();
    case.audio("Chill/Fixture Artist - One.mp3", 5_000);
    case.audio("Crates/Fixture Artist - Album/01 - One.flac", 7_000);
    case.delivered_track_with("yt:no-path", None, None);
    case.delivered_album("dg:at-dest-root", "");
    let mut no_path = FixtureSong::new("dg:no-path", SongStatus::Delivered, Some(CRATES));
    no_path.search_mode = SearchMode::Album;
    case.fixture.add_song(&no_path).expect("album song");
    case.fixture
        .add_membership("dg:no-path", CRATES, MembershipStatus::Delivered, None)
        .expect("album membership");

    let report = case.import().expect("import");

    assert_eq!(
        case.membership("yt:no-path", CHILL),
        ("delivered".to_string(), None, None)
    );
    assert!(case.album_rows("dg:at-dest-root", CRATES).is_empty());
    assert!(case.album_rows("dg:no-path", CRATES).is_empty());
    assert_eq!(
        report.deliveries,
        DeliveryCounts {
            tracks_matched: 0,
            tracks_unmatched: 1,
            albums_matched: 0,
            albums_unmatched: 2,
            album_audio_files_matched: 0,
        }
    );
    let mut unmatched: Vec<_> = report
        .unmatched_deliveries
        .iter()
        .map(|delivery| {
            (
                delivery.song_id.as_str().to_string(),
                delivery.kind,
                delivery.path.clone(),
            )
        })
        .collect();
    unmatched.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        unmatched,
        vec![
            (
                "dg:at-dest-root".to_string(),
                DeliveryKind::Album,
                case.fixture.layout().dest_root.clone()
            ),
            (
                "dg:no-path".to_string(),
                DeliveryKind::Album,
                PathBuf::new()
            ),
            (
                "yt:no-path".to_string(),
                DeliveryKind::Track,
                PathBuf::new()
            ),
        ]
    );
}

// Delivered size rule, one test per rule.

#[test]
fn an_album_file_with_a_unique_album_files_match_gets_the_album_files_size() {
    let case = Case::new();
    let album = "Crates/Fixture Artist - Album";
    case.audio(&format!("{album}/01 - One.flac"), 7_000);
    case.delivered_album("dg:album", album);
    // The Soulseek size differs from the file's current size: a fill-empty write grew the file.
    case.album_file_row("dg:album", "@@peer\\Music\\Album\\01 - One.flac", 6_900);
    case.album_file_row("dg:album", "@@peer/Music/Album/02 - Other.flac", 6_000);

    case.import().expect("import");

    let sizes: Vec<_> = case
        .album_rows("dg:album", CRATES)
        .into_iter()
        .map(|(rel, _, size)| (rel, size))
        .collect();
    assert_eq!(sizes, vec![("01 - One.flac".to_string(), Some(6_900))]);
}

#[test]
fn an_album_file_with_two_album_files_matches_follows_the_track_rule() {
    let case = Case::new();
    let album = "Crates/Fixture Artist - Album";
    case.audio(&format!("{album}/CD1/01 - Intro.flac"), 7_000);
    case.audio(&format!("{album}/CD2/01 - Intro.flac"), 7_100);
    case.delivered_album("dg:album", album);
    case.album_file_row("dg:album", "@@peer\\Album\\CD1\\01 - Intro.flac", 6_000);
    case.album_file_row("dg:album", "@@peer\\Album\\CD2\\01 - Intro.flac", 6_100);

    case.import().expect("import");

    let sizes: Vec<_> = case
        .album_rows("dg:album", CRATES)
        .into_iter()
        .map(|(rel, _, size)| (rel, size))
        .collect();
    assert_eq!(
        sizes,
        vec![
            ("CD1/01 - Intro.flac".to_string(), Some(7_000)),
            ("CD2/01 - Intro.flac".to_string(), Some(7_100)),
        ]
    );
}

#[test]
fn an_album_file_with_no_album_files_match_follows_the_track_rule() {
    let case = Case::new();
    let album = "Crates/Fixture Artist - Album";
    case.audio(&format!("{album}/01 - Renamed.flac"), 7_000);
    let written = case.audio(&format!("{album}/02 - Written.flac"), 7_300);
    case.delivered_album("dg:album", album);
    case.album_file_row("dg:album", "@@peer\\Album\\01 - One.flac", 6_000);
    case.prepare_with_analysis(&[Analysis::new(&written, "done")]);

    case.import().expect("import");

    let sizes: Vec<_> = case
        .album_rows("dg:album", CRATES)
        .into_iter()
        .map(|(rel, _, size)| (rel, size))
        .collect();
    assert_eq!(
        sizes,
        vec![
            ("01 - Renamed.flac".to_string(), Some(7_000)),
            ("02 - Written.flac".to_string(), None)
        ]
    );
}

#[test]
fn a_track_with_no_fill_empty_write_gets_its_current_size() {
    let case = Case::new();
    let analysed = case.audio("Chill/Fixture Artist - Analysed.mp3", 5_400);
    case.audio("Chill/Fixture Artist - Plain.mp3", 5_500);
    case.delivered_track("yt:analysed", "/dest/Chill/Fixture Artist - Analysed.mp3");
    case.delivered_track("yt:plain", "/dest/Chill/Fixture Artist - Plain.mp3");
    // An analysed file whose key and BPM did not need writing, with empty written values.
    let mut not_needed = Analysis::new(&analysed, "not_needed");
    not_needed.written_key = Some("");
    case.prepare_with_analysis(&[not_needed]);

    case.import().expect("import");

    assert_eq!(case.membership("yt:analysed", CHILL).2, Some(5_400));
    assert_eq!(case.membership("yt:plain", CHILL).2, Some(5_500));
}

/// Import one delivered track whose file carries `analysis`, and return its membership.
fn import_written_track(
    analysis: impl FnOnce(&Path) -> Analysis<'_>,
) -> (Case, PathBuf, (String, Option<i64>, Option<i64>)) {
    let case = Case::new();
    let path = case.audio("Chill/Fixture Artist - Written.mp3", 5_600);
    case.delivered_track("yt:written", "/dest/Chill/Fixture Artist - Written.mp3");
    case.prepare_with_analysis(&[analysis(&path)]);
    case.import().expect("import");
    let membership = case.membership("yt:written", CHILL);
    (case, path, membership)
}

#[test]
fn a_track_with_fill_empty_write_done_gets_an_empty_size() {
    let (case, path, membership) = import_written_track(|path| Analysis::new(path, "done"));
    assert_eq!(
        membership,
        (
            "delivered".to_string(),
            Some(case.live_file_id(&path)),
            None
        )
    );
}

#[test]
fn a_track_with_a_written_key_gets_an_empty_size() {
    // A later analysis replaced `fill_empty_write` and kept the written key.
    let (case, path, membership) = import_written_track(|path| {
        let mut analysis = Analysis::new(path, "pending");
        analysis.written_key = Some("8A");
        analysis
    });
    assert_eq!(
        membership,
        (
            "delivered".to_string(),
            Some(case.live_file_id(&path)),
            None
        )
    );
}

#[test]
fn a_track_with_a_written_bpm_gets_an_empty_size() {
    let (case, path, membership) = import_written_track(|path| {
        let mut analysis = Analysis::new(path, "not_needed");
        analysis.written_bpm = Some(124);
        analysis
    });
    assert_eq!(
        membership,
        (
            "delivered".to_string(),
            Some(case.live_file_id(&path)),
            None
        )
    );
}

// The standard fixture: report counts and what the scan leaves untouched.

/// A file's bytes, modified time in nanoseconds and inode.
type FileState = (Vec<u8>, i64, u64);

/// Every entry under `root`: a folder as `None`, a file as its [`FileState`].
fn tree(root: &Path) -> BTreeMap<PathBuf, Option<FileState>> {
    use std::os::unix::fs::MetadataExt;
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Option<FileState>>) {
        for entry in std::fs::read_dir(dir).expect("read dir") {
            let path = entry.expect("entry").path();
            let meta = std::fs::symlink_metadata(&path).expect("metadata");
            let rel = path.strip_prefix(root).expect("under root").to_path_buf();
            if meta.is_dir() {
                out.insert(rel, None);
                walk(root, &path, out);
            } else {
                let bytes = std::fs::read(&path).expect("read file");
                out.insert(
                    rel,
                    Some((
                        bytes,
                        meta.mtime() * 1_000_000_000 + meta.mtime_nsec(),
                        meta.ino(),
                    )),
                );
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

fn analysis_rows(fixture: &LegacyFixture) -> Vec<Vec<rusqlite::types::Value>> {
    let db = fixture.open_app_db().expect("open app db");
    let rows = db
        .read(|conn| {
            let mut stmt = conn.prepare("SELECT * FROM analysis ORDER BY file_id")?;
            let width = stmt.column_count();
            let rows = stmt
                .query_map([], |row| {
                    (0..width)
                        .map(|i| row.get(i))
                        .collect::<rusqlite::Result<Vec<_>>>()
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok::<_, AppDbError>(rows)
        })
        .expect("analysis rows");
    db.close().expect("close");
    rows
}

fn slskd_pids() -> BTreeSet<String> {
    let output = std::process::Command::new("pgrep")
        .args(["-x", "slskd"])
        .output()
        .expect("pgrep");
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::to_string)
        .collect()
}

#[test]
fn the_standard_fixture_reports_its_deliveries_and_the_import_leaves_library_files_untouched() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (fixture, counts) = LegacyFixture::standard(&tmp.path().join("fx"), None).expect("fixture");
    let layout = fixture.layout().clone();
    let library_before = tree(&layout.library_dir);
    let analysis_before = analysis_rows(&fixture);
    assert_eq!(analysis_before.len(), counts.fill_empty_written_files);
    let slskd_before = slskd_pids();

    let report = run_import(fixture.import_options(), fixture.import_deps()).expect("import");

    assert_eq!(
        report.deliveries,
        DeliveryCounts {
            tracks_matched: counts.delivered_tracks + counts.fill_empty_written_files,
            tracks_unmatched: counts.moved_tracks,
            albums_matched: counts.delivered_albums,
            albums_unmatched: 0,
            album_audio_files_matched: counts.album_audio_files,
        }
    );
    assert_eq!(
        report.unmatched_deliveries,
        vec![UnmatchedDelivery {
            source_pk: SourcePk::new(CHILL).expect("source pk"),
            song_id: SongId::new("yt:moved").expect("song id"),
            kind: DeliveryKind::Track,
            path: layout.dest_root.join("Chill/Fixture Artist - moved.mp3"),
        }]
    );
    let text = report.to_string();
    assert!(
        text.contains("track deliveries: 2 matched, 1 unmatched"),
        "{text}"
    );
    assert!(
        text.contains("album deliveries: 1 matched, 0 unmatched"),
        "{text}"
    );
    assert!(text.contains("album audio files matched: 2"), "{text}");

    // Every file and folder under the library roots keeps its bytes, modified time and inode,
    // and no new entry, such as a fill-empty temp folder or clone, appears.
    assert_eq!(tree(&layout.library_dir), library_before);
    assert_eq!(analysis_rows(&fixture), analysis_before);
    let data_temp = fixture.app_paths(true).temp_dir();
    assert!(
        !data_temp.exists()
            || std::fs::read_dir(&data_temp)
                .expect("temp dir")
                .next()
                .is_none(),
        "a temp clone appeared in {}",
        data_temp.display()
    );
    assert!(
        slskd_pids().is_subset(&slskd_before),
        "an slskd process started"
    );
}

#[test]
fn a_scan_that_cannot_start_is_refused_as_a_scan_error_with_no_engine_row() {
    let case = Case::new();
    case.audio("Chill/Fixture Artist - One.mp3", 5_000);
    case.delivered_track("yt:one", "/dest/Chill/Fixture Artist - One.mp3");
    case.fixture.prepare_data_folder().expect("data folder");
    // A file where the scan's cache folder goes stops the library scan before it walks.
    let cache_dir = case.fixture.app_paths(true).cache_dir;
    std::fs::write(&cache_dir, b"not a folder").expect("block the cache folder");

    let err = case.import().expect_err("import refused");

    match err {
        ImportError::Scan { root, .. } => assert_eq!(root, case.fixture.layout().dest_root),
        other => panic!("expected a scan error, got {other:?}"),
    }
    let rows: i64 = case.read(|conn| {
        conn.query_row(
            "SELECT (SELECT COUNT(*) FROM sources) + (SELECT COUNT(*) FROM songs)
                  + (SELECT COUNT(*) FROM source_songs) + (SELECT COUNT(*) FROM delivered_album_files)",
            [],
            |row| row.get(0),
        )
    });
    assert_eq!(rows, 0);
}

/// Core's rescan logs a failed file identity reconcile and returns `Ok`, which is right for the
/// daily app: the next scan retries. An import would then match nothing and look like a success,
/// so the importer refuses it as a scan error before the row transaction.
#[test]
fn a_failed_file_identity_reconcile_refuses_the_import_as_a_scan_error_with_no_engine_row() {
    let case = Case::new();
    case.audio("Chill/Fixture Artist - One.mp3", 5_000);
    case.delivered_track("yt:one", "/dest/Chill/Fixture Artist - One.mp3");
    case.fixture
        .prepare_data_folder_with(|db| {
            db.transaction(|tx| {
                tx.execute_batch(
                    "CREATE TRIGGER fixture_break_reconcile BEFORE INSERT ON files
                     BEGIN SELECT RAISE(ABORT, 'fixture: reconcile broken'); END;",
                )
                .map_err(AppDbError::from)
            })
        })
        .expect("data folder with a broken reconcile");

    let err = case.import().expect_err("import refused");

    match err {
        ImportError::Scan { root, reason } => {
            assert_eq!(root, case.fixture.layout().dest_root);
            assert!(reason.contains("1 of 1 files"), "{reason}");
        }
        other => panic!("expected a scan error, got {other:?}"),
    }
    let rows: i64 = case.read(|conn| {
        conn.query_row(
            "SELECT (SELECT COUNT(*) FROM sources) + (SELECT COUNT(*) FROM songs)
                  + (SELECT COUNT(*) FROM source_songs) + (SELECT COUNT(*) FROM delivered_album_files)
                  + (SELECT COUNT(*) FROM settings WHERE key = 'engine.built_in_engine' AND value = 'true')",
            [],
            |row| row.get(0),
        )
    });
    assert_eq!(rows, 0);
}

// Phase 5 adoption on imported records: with an empty size, adoption falls back to matching
// the current size.

/// A `DeliveryService` on the imported data folder, with the fixture downloads folder as its
/// staging folder and fakes for the rescan trigger and the event observer.
struct Delivery {
    db: Arc<AppDb>,
    lifecycle: SongLifecycle,
    service: DeliveryService,
}

impl Delivery {
    fn open(fixture: &LegacyFixture) -> Self {
        let db = fixture.open_app_db().expect("open app db");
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
            lifecycle: lifecycle.clone(),
            sources,
            settings: SettingsStore::new(Arc::clone(&db)),
            status,
            staging: StagingIndex::new(
                StagingRoot::open(&fixture.layout().downloads_dir).expect("staging root"),
                None,
            ),
            rescan: Arc::new(FakeRescanTrigger::new(Arc::new(clock.clone()))),
            events: Arc::new(FakeSyncEventObserver::new(Arc::new(clock.clone()))),
            clock: Arc::new(clock),
        });
        Self {
            db,
            lifecycle,
            service,
        }
    }

    /// Retry `song`, stage `staged` as its download, and run one delivery batch.
    async fn redeliver(&self, song: &SongId, staged: &Path) -> DeliveryBatchOutcome {
        self.lifecycle.retry_song(song).expect("retry");
        let name = staged
            .file_name()
            .expect("file name")
            .to_string_lossy()
            .into_owned();
        self.lifecycle.begin_search(song).expect("begin search");
        self.lifecycle
            .mark_queued_from_search(
                song,
                &QueueTrackSelection {
                    username: PeerUsername::new("peer").expect("peer"),
                    filename: RemotePath::new(format!("@@peer\\Music\\{name}"))
                        .expect("remote path"),
                    size: std::num::NonZeroU64::new(1_000).expect("size"),
                    format: Some("mp3".to_string()),
                    bitrate: None,
                },
            )
            .expect("queue");
        self.lifecycle
            .mark_downloaded(song, Some(staged.to_str().expect("utf-8 path")))
            .expect("downloaded");
        self.service
            .deliver_ready(&CancelToken::new())
            .await
            .expect("delivery batch")
    }
}

#[tokio::test]
async fn imported_records_with_an_empty_size_or_file_id_adopt_a_same_size_file_without_a_copy() {
    #[derive(Debug, Clone, Copy)]
    enum Imported {
        EmptySize,
        EmptyFileId,
    }
    for imported in [Imported::EmptySize, Imported::EmptyFileId] {
        let case = Case::new();
        let target = case.dest("Chill/Burial - Archangel.mp3");
        let mut song = FixtureSong::new("yt:archangel", SongStatus::Delivered, Some(CHILL));
        song.artist = "Burial".to_string();
        song.title = "Archangel".to_string();
        song.delivered_path = Some("Chill/Burial - Archangel.mp3".to_string());
        song.date_delivered = Some(DATE.to_string());
        case.fixture.add_song(&song).expect("song");
        case.fixture
            .add_membership(
                "yt:archangel",
                CHILL,
                MembershipStatus::Delivered,
                song.delivered_path.as_deref(),
            )
            .expect("membership");
        match imported {
            Imported::EmptySize => {
                case.audio("Chill/Burial - Archangel.mp3", 4_096);
                case.prepare_with_analysis(&[Analysis::new(&target, "done")]);
            }
            Imported::EmptyFileId => {
                case.audio("Chill/Elsewhere/Burial - Archangel.mp3", 4_096);
            }
        }

        case.import().expect("import");
        let (_, file_id, size) = case.membership("yt:archangel", CHILL);
        match imported {
            Imported::EmptySize => assert_eq!((file_id.is_some(), size), (true, None)),
            Imported::EmptyFileId => {
                assert_eq!((file_id, size), (None, None));
                // The owner moves the file back after the import.
                std::fs::rename(case.dest("Chill/Elsewhere/Burial - Archangel.mp3"), &target)
                    .expect("move back");
            }
        }

        let delivery = Delivery::open(&case.fixture);
        let staged = case
            .fixture
            .write_staged_file("peer/Archangel.mp3", 4_096)
            .expect("staged file");
        let song_id = SongId::new("yt:archangel").expect("song id");
        let outcome = delivery.redeliver(&song_id, &staged).await;

        // Delivery reports the canonical path; the temp folder sits behind macOS's /var symlink.
        let canonical = std::fs::canonicalize(&target).expect("canonical target");
        assert_eq!(
            outcome.items[0].outcome,
            DeliveryOutcome::Adopted { path: canonical },
            "{imported:?}"
        );
        let mut names: Vec<_> = std::fs::read_dir(case.dest("Chill"))
            .expect("Chill folder")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .filter(|name| name.ends_with(".mp3"))
            .collect();
        names.sort();
        assert_eq!(names, vec!["Burial - Archangel.mp3"], "{imported:?}");
        delivery.db.close().expect("close");
    }
}
