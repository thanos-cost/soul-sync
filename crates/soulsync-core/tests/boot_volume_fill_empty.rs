use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use lofty::config::ParseOptions;
use lofty::file::AudioFile;
use lofty::flac::FlacFile;
use soulsync_core::analysis::{AnalysisJob, AnalysisOutcome, AnalysisService};
use soulsync_core::app_db::AppDb;
use soulsync_core::app_paths::{AppPaths, DefaultAppDirs};
use soulsync_core::core_migrations;
use soulsync_core::events::IgnoringObserver;
use soulsync_core::harmonic::{CamelotKey, KeyMode};
use soulsync_core::library::{AnalysisState, LibraryState, TrackBpm, TrackKey, ValueSource};

#[test]
fn fill_empty_write_succeeds_on_boot_volume_library_without_test_temp_override() {
    let tmp = tempfile::tempdir().expect("create boot-volume tempdir");
    let data_dir = tmp.path().join("data");
    let default_cache_dir = tmp.path().join("default-caches");
    let paths = AppPaths::resolve(
        DefaultAppDirs {
            data_dir: tmp.path().join("unused-default-data"),
            cache_dir: default_cache_dir,
        },
        Some(data_dir.to_str().expect("utf8 data_dir")),
    );

    let dest_dir = tmp.path().join("library");
    let crate_dir = dest_dir.join("Warmup");
    fs::create_dir_all(&crate_dir).expect("create library folder");

    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/tags/writer_empty.flac");
    let track_path = crate_dir.join("01 - Boot Volume Track.flac");
    fs::copy(&fixture, &track_path).expect("copy untagged flac fixture");

    // Confirm the fixture starts with empty key and BPM tags.
    let before = FlacFile::read_from(
        &mut File::open(&track_path).expect("open fixture before write"),
        ParseOptions::new(),
    )
    .expect("parse flac before write");
    let before_vc = before.vorbis_comments().expect("vorbis comments");
    assert_eq!(before_vc.get("INITIALKEY"), None);
    assert_eq!(before_vc.get("BPM"), None);

    let app_db =
        Arc::new(AppDb::open(&paths.app_db_path(), &[core_migrations()]).expect("open AppDb"));
    let library = LibraryState::new(
        paths.data_dir.clone(),
        paths.cache_db_path(),
        Arc::clone(&app_db),
        Arc::new(IgnoringObserver),
    )
    .expect("create LibraryState");

    library
        .set_library_root(dest_dir.to_string_lossy().into_owned())
        .expect("configure boot-volume dest root");

    // Deliberately do NOT call set_temp_dir_for_test: fill-empty writes must resolve the
    // boot-volume temp folder (<data_dir>/tmp) on their own.
    let detected_key = CamelotKey {
        number: 8,
        mode: KeyMode::Minor,
    };
    let analysis = AnalysisService::new(
        Arc::clone(&library),
        1,
        Arc::new(move |_job: &AnalysisJob| AnalysisOutcome::Done {
            key: Some(detected_key),
            bpm: Some(123.4),
        }),
        Arc::new(|_| {}),
    );

    let expected_key = Some(TrackKey {
        camelot: "8A".to_string(),
        source: ValueSource::Tag,
    });
    let expected_bpm = Some(TrackBpm {
        value: 123.0,
        source: ValueSource::Tag,
    });

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let tracks = library.list_tracks(Some("dest")).expect("list tracks");
        assert_eq!(tracks.len(), 1);
        let track = &tracks[0];
        if track.key == expected_key
            && track.bpm == expected_bpm
            && track.analysis == AnalysisState::NotNeeded
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "fill-empty write did not complete on boot-volume library; track state: key={:?}, bpm={:?}, analysis={:?}",
            track.key,
            track.bpm,
            track.analysis
        );
        thread::sleep(Duration::from_millis(20));
    }
    drop(analysis);

    // The boot-volume temp folder <data_dir>/tmp was created and left empty with no stray clones.
    let expected_temp_dir = paths.temp_dir();
    assert!(
        expected_temp_dir.is_dir(),
        "expected boot-volume temp folder {} to exist",
        expected_temp_dir.display()
    );
    let leftover: Vec<_> = fs::read_dir(&expected_temp_dir)
        .expect("read temp folder")
        .flatten()
        .map(|entry| entry.path())
        .collect();
    assert!(
        leftover.is_empty(),
        "leftover clones remain in {}: {leftover:?}",
        expected_temp_dir.display()
    );

    // Verify the detected key and BPM landed directly in the audio file's tags on disk.
    let after = FlacFile::read_from(
        &mut File::open(&track_path).expect("open audio file after write"),
        ParseOptions::new(),
    )
    .expect("parse flac after write");
    let after_vc = after
        .vorbis_comments()
        .expect("vorbis comments after write");
    assert_eq!(after_vc.get("INITIALKEY"), Some("8A"));
    assert_eq!(after_vc.get("BPM"), Some("123"));

    // Verify a cold restart with a fresh cache reads the written tags from disk.
    drop(library);
    let fresh_cache_db = tmp.path().join("fresh-cache/library_cache.db");
    let reopened = LibraryState::new(
        paths.data_dir.clone(),
        fresh_cache_db,
        Arc::clone(&app_db),
        Arc::new(IgnoringObserver),
    )
    .expect("reopen LibraryState");
    let reopened_tracks = reopened
        .list_tracks(Some("dest"))
        .expect("list tracks after reopen");
    assert_eq!(reopened_tracks.len(), 1);
    assert_eq!(reopened_tracks[0].key, expected_key);
    assert_eq!(reopened_tracks[0].bpm, expected_bpm);
    assert_eq!(reopened_tracks[0].analysis, AnalysisState::NotNeeded);
}
