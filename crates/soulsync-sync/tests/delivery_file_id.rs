//! `DeliveryService` under the ADR-0005 file-ID rules, ported from `tests/test_delivery.py`,
//! plus the sentinel gate, injected placement failures, and the Phase 6 import compatibility
//! case. Every test writes only inside its own temp folder.

mod delivery_support;

use std::fs;
use std::time::Duration;

use delivery_support::{audio, Env};
use soulsync_core::app_paths::DestRootPath;
use soulsync_core::dest_sentinel::{sentinel_path, SentinelUuid};
use soulsync_sync::delivery::{
    DeliveryError, DeliveryOutcome, MissingReason, PlacementStep, ReplacedFileOutcome, RescanError,
};
use soulsync_sync::events::{SyncDomain, SyncEventError};
use soulsync_sync::songs::{MembershipStatus, SearchMode, SongStatus};
use soulsync_sync::status::EngineError;
use soulsync_sync::CancelToken;

fn has_dest_unavailable(env: &Env) -> bool {
    env.status()
        .errors()
        .iter()
        .any(|err| matches!(err, EngineError::DestUnavailable { .. }))
}

// ---------------------------------------------------------------------------
// Sentinel gate and temp sweep
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
enum SentinelFault {
    Missing,
    Corrupt,
    Mismatched,
}

#[tokio::test]
async fn missing_corrupt_and_mismatched_sentinels_refuse_track_and_album_delivery_with_zero_writes()
{
    for fault in [
        SentinelFault::Missing,
        SentinelFault::Corrupt,
        SentinelFault::Mismatched,
    ] {
        let env = Env::new();
        let source = env.source("Playlist A").await;
        let albums = env.source_with_mode("Albums", SearchMode::Album).await;
        let track = env.song("yt1", "Burial", "Archangel", &[source]);
        let album = env.song_with_mode("al1", "Burial", "Untrue", SearchMode::Album, &[albums]);
        let staged = env.stage("Archangel.flac", &audio(1, 4000));
        env.mark_downloaded(&track, &staged);
        env.stage("Untrue_FLAC/01 - Archangel.flac", &audio(2, 3000));
        env.stage("Untrue_FLAC/cover.jpg", &audio(3, 100));
        env.mark_album_downloaded(&album, &env.staging.join("Untrue_FLAC"));

        let dest_path = DestRootPath::from_path(env.dest.clone()).unwrap();
        let sentinel = sentinel_path(&dest_path);
        match fault {
            SentinelFault::Missing => fs::remove_file(&sentinel).unwrap(),
            SentinelFault::Corrupt => fs::write(&sentinel, b"not json").unwrap(),
            SentinelFault::Mismatched => env
                .settings
                .set_dest_root(&dest_path, &SentinelUuid::parse("OTHER-VOLUME").unwrap())
                .unwrap(),
        }
        let sentinel_before = fs::read(&sentinel).ok();
        let disk_before = env.disk();

        let (result, lines) = soulsync_test_support::capture_tracing_async(env.try_deliver()).await;
        assert!(
            matches!(result, Err(DeliveryError::DestUnavailable { .. })),
            "{fault:?}: {result:?}"
        );
        assert_eq!(env.disk(), disk_before, "{fault:?} wrote to disk");
        assert_eq!(
            fs::read(&sentinel).ok(),
            sentinel_before,
            "{fault:?} touched the sentinel"
        );
        if matches!(fault, SentinelFault::Missing) {
            assert!(
                !sentinel.exists(),
                "delivery must never create .soulsync-dest"
            );
        }
        assert!(has_dest_unavailable(&env), "{fault:?}");
        assert!(!lines.is_empty());
        assert!(
            lines
                .iter()
                .any(|line| line.starts_with("ERROR soulsync_sync::delivery")
                    && line.contains("dest root unavailable")
                    && line.contains("cause=")),
            "{fault:?}: {lines:#?}"
        );
        assert_eq!(env.song_record(&track).status, SongStatus::Downloaded);
        assert_eq!(env.song_record(&album).status, SongStatus::Downloaded);
        assert_eq!(env.rescan.requests(), 0);
        assert!(env.events.changes().is_empty());
        assert!(matches!(
            env.service.sweep_temp_files().await,
            Err(DeliveryError::DestUnavailable { .. })
        ));
        assert!(matches!(
            env.service.reconcile_source_folders(),
            Err(DeliveryError::DestUnavailable { .. })
        ));
    }
}

#[tokio::test]
async fn a_matching_sentinel_clears_dest_unavailable() {
    let env = Env::new();
    let dest_path = DestRootPath::from_path(env.dest.clone()).unwrap();
    let sentinel = sentinel_path(&dest_path);
    let bytes = fs::read(&sentinel).unwrap();
    fs::remove_file(&sentinel).unwrap();
    assert!(env.try_deliver().await.is_err());
    assert!(has_dest_unavailable(&env));
    fs::write(&sentinel, bytes).unwrap();
    env.deliver().await;
    assert!(!has_dest_unavailable(&env));
}

#[tokio::test]
async fn sweep_removes_only_soulsync_temp_entries_strictly_inside_the_dest_root() {
    let env = Env::new();
    let playlist = env.dest.join("Playlist A");
    fs::create_dir_all(playlist.join(".soulsync.tmp.crashed-album")).unwrap();
    fs::write(playlist.join(".soulsync.tmp.crashed-album/01.flac"), b"x").unwrap();
    fs::write(playlist.join(".soulsync.tmp.desktop-write"), b"x").unwrap();
    fs::write(playlist.join(".soulsync-desktop.tmp.x"), b"keep").unwrap();
    fs::write(playlist.join("Burial - Archangel.flac"), b"keep").unwrap();
    let outside = env
        .dest
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join(".soulsync-desktop-tmp");
    fs::create_dir_all(&outside).unwrap();
    fs::write(outside.join(".soulsync.tmp.inprogress"), b"keep").unwrap();
    fs::write(outside.join("fill-abc.flac"), b"keep").unwrap();
    fs::write(env.staging.join(".soulsync.tmp.staged"), b"keep").unwrap();

    assert_eq!(env.service.sweep_temp_files().await.unwrap(), 2);
    assert_eq!(
        env.names_in(&playlist),
        vec![".soulsync-desktop.tmp.x", "Burial - Archangel.flac"]
    );
    assert_eq!(
        env.names_in(&outside),
        vec![".soulsync.tmp.inprogress", "fill-abc.flac"]
    );
    assert!(env.staging.join(".soulsync.tmp.staged").exists());
    assert!(env.dest.join(".soulsync-dest").exists());
    assert_eq!(env.service.sweep_temp_files().await.unwrap(), 0);
}

// ---------------------------------------------------------------------------
// Atomic track delivery and naming (test_delivery.py TestAtomicTrackDeliveryAndApfsNaming)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn first_delivery_registers_the_file_and_commits_before_deleting_staging() {
    let env = Env::new();
    let source = env.source("Playlist A").await;
    let song = env.song("yt1", "Burial", "Archangel", &[source]);
    let bytes = audio(1, 4096);
    let outcome = env.deliver_new(&song, "Archangel.flac", &bytes).await;

    let placed = env.dest.join("Playlist A/Burial - Archangel.flac");
    assert_eq!(outcome.items.len(), 1);
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::Placed {
            path: placed.clone()
        }
    );
    assert!(outcome.rescan_requested);
    assert_eq!(fs::read(&placed).unwrap(), bytes);
    assert!(!env.staging.join("Archangel.flac").exists());

    let membership = env.membership(&song, source);
    assert_eq!(membership.status, MembershipStatus::Delivered);
    assert_eq!(
        membership.delivered_path.as_deref(),
        Some("Playlist A/Burial - Archangel.flac")
    );
    assert_eq!(membership.delivered_size, Some(4096));
    let file_id = membership.delivered_file_id.expect("file id");
    assert_eq!(env.live_path(file_id), Some(placed.clone()));
    let song_row = env.song_record(&song);
    assert_eq!(song_row.status, SongStatus::Delivered);
    assert_eq!(
        song_row.delivered_path.as_deref(),
        Some("Playlist A/Burial - Archangel.flac")
    );
    assert_eq!(env.rescan.requests(), 1);
    let changes = env.events.changes();
    assert_eq!(changes.len(), 1);
    assert!(changes[0].domains.contains(&SyncDomain::Songs));
    assert!(changes[0].source_ids.contains(&source));
    assert_eq!(
        env.names_in(&env.dest.join("Playlist A")),
        vec!["Burial - Archangel.flac"]
    );
}

#[tokio::test]
async fn every_injected_placement_failure_keeps_staging_and_leaves_no_file_or_record() {
    for step in [
        PlacementStep::Copy,
        PlacementStep::SizeCheck,
        PlacementStep::FullFsync,
        PlacementStep::RenameExclusive,
    ] {
        let env = Env::new();
        let source = env.source("Playlist A").await;
        let song = env.song("yt1", "Burial", "Archangel", &[source]);
        let bytes = audio(1, 4096);
        let staged = env.stage("Archangel.flac", &bytes);
        env.mark_downloaded(&song, &staged);
        env.faults.fail_on_call(step, 1);

        let outcome = env.deliver().await;
        assert!(
            matches!(outcome.items[0].outcome, DeliveryOutcome::Failed { .. }),
            "{step:?}: {outcome:?}"
        );
        assert_eq!(fs::read(&staged).unwrap(), bytes, "{step:?}");
        assert!(
            env.names_in(&env.dest.join("Playlist A")).is_empty(),
            "{step:?} left {:?}",
            env.names_in(&env.dest.join("Playlist A"))
        );
        assert_eq!(env.song_record(&song).status, SongStatus::Downloaded);
        assert_eq!(
            env.membership_status(&song, source),
            MembershipStatus::Pending
        );
        assert_eq!(env.membership(&song, source).delivered_file_id, None);
        assert!(!outcome.rescan_requested);

        // The next batch delivers.
        let outcome = env.deliver().await;
        assert!(
            matches!(outcome.items[0].outcome, DeliveryOutcome::Placed { .. }),
            "{step:?}"
        );
        assert!(!staged.exists());
    }
}

#[tokio::test]
async fn same_size_file_is_adopted_and_a_different_file_lands_at_a_suffixed_name() {
    let env = Env::new();
    let source = env.source("Playlist A").await;
    let folder = env.dest.join("Playlist A");
    fs::create_dir_all(&folder).unwrap();
    // Same size as the incoming file: adopted (crash after placement, before commit).
    fs::write(folder.join("Burial - Archangel.flac"), audio(7, 4096)).unwrap();
    // Different size: the user's file stays and the delivery writes " (2)".
    let user_bytes = audio(8, 1234);
    fs::write(folder.join("Burial - Near Dark.flac"), &user_bytes).unwrap();

    let adopted = env.song("yt1", "Burial", "Archangel", &[source]);
    let outcome = env
        .deliver_new(&adopted, "Archangel.flac", &audio(1, 4096))
        .await;
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::Adopted {
            path: folder.join("Burial - Archangel.flac")
        }
    );
    assert_eq!(
        fs::read(folder.join("Burial - Archangel.flac")).unwrap(),
        audio(7, 4096)
    );

    let suffixed = env.song("yt2", "Burial", "Near Dark", &[source]);
    let outcome = env
        .deliver_new(&suffixed, "Near Dark.flac", &audio(2, 5000))
        .await;
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::Placed {
            path: folder.join("Burial - Near Dark (2).flac")
        }
    );
    assert_eq!(
        fs::read(folder.join("Burial - Near Dark.flac")).unwrap(),
        user_bytes
    );
    assert_eq!(
        env.membership(&suffixed, source).delivered_path.as_deref(),
        Some("Playlist A/Burial - Near Dark (2).flac")
    );

    // A 255-byte APFS name keeps its extension.
    let long_title = "é".repeat(200);
    let long = env.song("yt3", "Burial", &long_title, &[source]);
    let outcome = env
        .deliver_new(&long, &format!("{long_title}.flac"), &audio(3, 3000))
        .await;
    let DeliveryOutcome::Placed { path } = &outcome.items[0].outcome else {
        panic!("{outcome:?}");
    };
    let name = path.file_name().unwrap().to_str().unwrap();
    assert!(name.len() <= 255 && name.ends_with(".flac"), "{name}");
}

#[tokio::test]
async fn a_non_matching_album_folder_is_kept_and_the_album_lands_at_a_suffixed_folder() {
    let env = Env::new();
    let albums = env.source_with_mode("Albums", SearchMode::Album).await;
    let user_album = env.dest.join("Albums/Burial - Untrue");
    fs::create_dir_all(&user_album).unwrap();
    fs::write(user_album.join("01 - Archangel.flac"), audio(9, 10)).unwrap();

    let album = env.song_with_mode(
        "al1",
        "Burial",
        "Burial - Untrue",
        SearchMode::Album,
        &[albums],
    );
    env.stage("Untrue_FLAC/01 - Archangel.flac", &audio(1, 3000));
    env.stage("Untrue_FLAC/CD2/02 - Near Dark.flac", &audio(2, 3100));
    env.stage("Untrue_FLAC/cover.jpg", &audio(3, 100));
    env.mark_album_downloaded(&album, &env.staging.join("Untrue_FLAC"));
    let outcome = env.deliver().await;

    let placed = env.dest.join("Albums/Burial - Untrue (2)");
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::Placed {
            path: placed.clone()
        }
    );
    assert_eq!(
        fs::read(user_album.join("01 - Archangel.flac")).unwrap(),
        audio(9, 10)
    );
    assert_eq!(
        fs::read(placed.join("CD2/02 - Near Dark.flac")).unwrap(),
        audio(2, 3100)
    );
    assert!(
        !placed.join("cover.jpg").exists(),
        "no album_files row names the cover"
    );
    assert_eq!(
        env.names_in(&env.staging.join("Untrue_FLAC")),
        vec!["cover.jpg"]
    );
    let rows = env
        .store
        .get_delivered_album_files(&album, albums)
        .expect("album rows");
    let rels: Vec<&str> = rows.iter().map(|row| row.rel_in_album.as_str()).collect();
    assert_eq!(rels, vec!["01 - Archangel.flac", "CD2/02 - Near Dark.flac"]);
    assert_eq!(
        env.membership(&album, albums).delivered_path.as_deref(),
        Some("Albums/Burial - Untrue (2)")
    );
}

// ---------------------------------------------------------------------------
// Post-commit rescan and sync events with delayed and refused fakes
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_refused_rescan_or_event_logs_a_warning_and_keeps_the_committed_delivery() {
    let env = Env::new();
    let source = env.source("Playlist A").await;
    let song = env.song("yt1", "Burial", "Archangel", &[source]);
    env.rescan.refuse_next(RescanError::Refused {
        detail: "library closing".to_string(),
    });
    env.events.refuse_next_change(SyncEventError::Refused {
        detail: "window closed".to_string(),
    });
    let staged = env.stage("Archangel.flac", &audio(1, 4096));
    env.mark_downloaded(&song, &staged);
    let (outcome, lines) = soulsync_test_support::capture_tracing_async(env.deliver()).await;
    assert!(outcome.rescan_requested);
    assert!(matches!(
        outcome.items[0].outcome,
        DeliveryOutcome::Placed { .. }
    ));
    assert_eq!(
        env.membership_status(&song, source),
        MembershipStatus::Delivered
    );
    assert!(env.dest.join("Playlist A/Burial - Archangel.flac").exists());
    assert!(lines.iter().any(|line| line.starts_with("WARN")
        && line.contains("dest rescan request after delivery failed")));
    assert!(lines
        .iter()
        .any(|line| line.starts_with("WARN")
            && line.contains("sync event after delivery not delivered")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_rescan_and_event_delay_only_the_return_of_the_committed_batch() {
    let env = Env::new();
    let source = env.source("Playlist A").await;
    let song = env.song("yt1", "Burial", "Archangel", &[source]);
    let staged = env.stage("Archangel.flac", &audio(1, 4096));
    env.mark_downloaded(&song, &staged);
    env.rescan.set_delay(Some(Duration::from_secs(5)));
    env.events.set_delay(Some(Duration::from_secs(5)));

    let service = env.service.clone();
    let batch = tokio::spawn(async move { service.deliver_ready(&CancelToken::new()).await });
    env.clock.wait_for_waiters(1).await;
    // The commit landed before the rescan returned.
    assert_eq!(
        env.membership_status(&song, source),
        MembershipStatus::Delivered
    );
    assert!(!batch.is_finished());
    env.clock.advance(Duration::from_secs(5));
    env.clock.wait_for_waiters(1).await;
    assert!(!batch.is_finished());
    env.clock.advance(Duration::from_secs(5));
    let outcome = batch.await.unwrap().unwrap();
    assert!(outcome.rescan_requested);
    assert_eq!(env.rescan.requests(), 1);
    assert_eq!(env.events.change_calls(), 1);
}

#[tokio::test]
async fn cancel_stops_the_batch_between_items() {
    let env = Env::new();
    let source = env.source("Playlist A").await;
    let song = env.song("yt1", "Burial", "Archangel", &[source]);
    let staged = env.stage("Archangel.flac", &audio(1, 4096));
    env.mark_downloaded(&song, &staged);
    let cancel = CancelToken::new();
    cancel.cancel();
    let outcome = env.service.deliver_ready(&cancel).await.unwrap();
    assert!(outcome.items.is_empty());
    assert!(staged.exists());
    assert_eq!(env.song_record(&song).status, SongStatus::Downloaded);
}

#[tokio::test]
async fn a_missing_staged_file_sends_the_song_back_to_new_and_writes_nothing() {
    let env = Env::new();
    let source = env.source("Playlist A").await;
    let song = env.song("yt1", "Burial", "Archangel", &[source]);
    let staged = env.stage("Archangel.flac", &audio(1, 4096));
    env.mark_downloaded(&song, &staged);
    fs::remove_file(&staged).unwrap();
    let outcome = env.deliver().await;
    assert!(matches!(
        outcome.items[0].outcome,
        DeliveryOutcome::Failed { .. }
    ));
    assert_eq!(env.song_record(&song).status, SongStatus::New);
    assert!(!env.dest.join("Playlist A").exists());
}

/// The song's only source is deleted, and its recorded staging path is a symlink to a file
/// outside staging, as only a hand-made link or a corrupt record gives. Delivery keeps the song
/// `downloaded`, touches no file, and says the finished download is kept, never that the records
/// were left as they were.
#[tokio::test]
async fn a_finished_track_of_a_deleted_source_whose_recorded_path_is_a_symlink_is_kept_untouched() {
    let env = Env::new();
    let gone = env.source("Playlist A").await;
    let song = env.song("yt1", "Burial", "Archangel", &[gone]);
    let outside = env.tmp.path().join("outside.flac");
    fs::write(&outside, audio(5, 4096)).unwrap();
    let link = env.staging.join("Archangel.flac");
    std::os::unix::fs::symlink(&outside, &link).unwrap();
    env.mark_downloaded(&song, &link);
    env.sources.delete_source(gone).unwrap();

    let (outcome, lines) = soulsync_test_support::capture_tracing_async(env.try_deliver()).await;

    outcome.expect("delivery batch");
    assert_eq!(env.song_record(&song).status, SongStatus::Downloaded);
    assert_eq!(fs::read(&outside).unwrap(), audio(5, 4096));
    assert!(fs::symlink_metadata(&link).is_ok(), "the link stays");
    let has = |needle: &str| lines.iter().any(|line| line.contains(needle));
    assert!(
        has("finished download kept: every source of the song is deleted"),
        "{lines:#?}"
    );
    assert!(!has("staged file deleted"), "{lines:#?}");
    assert!(!has("left as they were"), "{lines:#?}");
}

// ---------------------------------------------------------------------------
// Multi-playlist fan-out and FLAC upgrades (test_delivery.py TestMultiPlaylistFanOutAndFlacUpgrades)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn multi_playlist_delivery_fans_out_to_new_memberships_and_marks_missing_when_the_file_vanished(
) {
    let env = Env::new();
    let a = env.source("Crate A").await;
    let b = env.source("Crate B").await;
    let song = env.song("yt1", "Burial", "Archangel", &[a, b]);
    let bytes = audio(1, 4096);
    let outcome = env.deliver_new(&song, "Archangel.flac", &bytes).await;
    assert_eq!(outcome.items.len(), 2);
    for folder in ["Crate A", "Crate B"] {
        assert_eq!(
            fs::read(env.dest.join(folder).join("Burial - Archangel.flac")).unwrap(),
            bytes
        );
    }
    assert_ne!(env.file_id(&song, a), env.file_id(&song, b));

    // A third playlist picks the song up later: fan-out copies the delivered file.
    let c = env.source("Crate C").await;
    env.song("yt1", "Burial", "Archangel", &[c]);
    let outcome = env.deliver().await;
    let fanned = env.dest.join("Crate C/Burial - Archangel.flac");
    assert_eq!(outcome.items.len(), 1);
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::FannedOut {
            path: fanned.clone()
        }
    );
    assert_eq!(fs::read(&fanned).unwrap(), bytes);
    assert_eq!(env.membership_status(&song, c), MembershipStatus::Delivered);
    assert_eq!(env.live_path(env.file_id(&song, c)), Some(fanned));

    // Every delivered copy vanished: a fourth playlist is marked missing, nothing downloads.
    for source in [a, b, c] {
        let file_id = env.file_id(&song, source);
        fs::remove_file(env.live_path(file_id).unwrap()).unwrap();
        env.library.mark_vanished(file_id.get()).unwrap();
    }
    let d = env.source("Crate D").await;
    env.song("yt1", "Burial", "Archangel", &[d]);
    let outcome = env.deliver().await;
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::Missing {
            reason: MissingReason::FileVanished
        }
    );
    assert_eq!(env.membership_status(&song, d), MembershipStatus::Missing);
    assert_eq!(env.song_record(&song).status, SongStatus::Delivered);
    assert!(!env.dest.join("Crate D").exists());
    // A second batch does not touch the missing membership again.
    assert!(env.deliver().await.items.is_empty());
}

#[tokio::test]
async fn fan_out_prefers_an_active_flac_over_a_disabled_sources_mp3() {
    let env = Env::new();
    let a = env.source("Crate A").await;
    let b = env.source("Crate B").await;
    let song = env.song("yt1", "Burial", "Archangel", &[a]);
    env.deliver_new(&song, "Archangel.mp3", &audio(1, 3000))
        .await;
    let mp3_tag = env.tag(env.file_id(&song, a), "warmup");
    env.sources
        .update_source_async(
            a,
            soulsync_sync::sources::UpdateSourceInput {
                enabled: Some(false),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // The upgrade reaches only the active membership; the disabled source keeps its MP3.
    env.song("yt1", "Burial", "Archangel", &[b]);
    let flac = env.stage("Archangel.flac", &audio(2, 5000));
    env.mark_upgraded(&song, &flac);
    let outcome = env.deliver().await;
    let flac_b = env.dest.join("Crate B/Burial - Archangel.flac");
    assert_eq!(
        outcome
            .items
            .iter()
            .map(|item| item.outcome.clone())
            .collect::<Vec<_>>(),
        vec![DeliveryOutcome::UpgradedBesideOld {
            path: flac_b.clone()
        }]
    );
    assert!(env.dest.join("Crate A/Burial - Archangel.mp3").exists());
    assert_eq!(env.tags_of(env.file_id(&song, b).get()), vec![mp3_tag]);

    let c = env.source("Crate C").await;
    env.song("yt1", "Burial", "Archangel", &[c]);
    env.deliver().await;
    assert_eq!(
        fs::read(env.dest.join("Crate C/Burial - Archangel.flac")).unwrap(),
        audio(2, 5000)
    );
    assert!(!env.dest.join("Crate C/Burial - Archangel.mp3").exists());
}

#[tokio::test]
async fn flac_upgrade_delivers_to_all_active_memberships_before_deleting_old_mp3s_and_ignores_deleted_sources(
) {
    let env = Env::new();
    let a = env.source("Crate A").await;
    let b = env.source("Crate B").await;
    let old = env.source("Old Deleted").await;
    let song = env.song("yt_upg", "Burial", "Archangel", &[a, b, old]);
    env.deliver_new(&song, "Archangel.mp3", &audio(1, 3000))
        .await;
    let mp3_a = env.dest.join("Crate A/Burial - Archangel.mp3");
    let mp3_b = env.dest.join("Crate B/Burial - Archangel.mp3");
    let mp3_old = env.dest.join("Old Deleted/Burial - Archangel.mp3");
    assert!(mp3_a.exists() && mp3_b.exists() && mp3_old.exists());
    let tag = env.tag(env.file_id(&song, a), "warmup");
    env.sources.delete_source(old).unwrap();

    let flac_bytes = audio(2, 6000);
    let staged = env.stage("Archangel.flac", &flac_bytes);
    env.mark_upgraded(&song, &staged);
    let outcome = env.deliver().await;

    let flac_a = env.dest.join("Crate A/Burial - Archangel.flac");
    let flac_b = env.dest.join("Crate B/Burial - Archangel.flac");
    assert_eq!(outcome.items.len(), 2, "{outcome:?}");
    for item in &outcome.items {
        assert!(
            matches!(
                item.outcome,
                DeliveryOutcome::Upgraded {
                    replaced: ReplacedFileOutcome::Deleted,
                    ..
                }
            ),
            "{item:?}"
        );
    }
    assert_eq!(fs::read(&flac_a).unwrap(), flac_bytes);
    assert_eq!(fs::read(&flac_b).unwrap(), flac_bytes);
    assert!(!mp3_a.exists() && !mp3_b.exists());
    assert!(
        mp3_old.exists(),
        "a soft-deleted source's file is never touched"
    );
    assert!(!env
        .dest
        .join("Old Deleted/Burial - Archangel.flac")
        .exists());
    assert!(!staged.exists());
    let song_row = env.song_record(&song);
    assert_eq!(song_row.status, SongStatus::Delivered);
    assert_eq!(
        song_row.delivered_path.as_deref(),
        Some("Crate A/Burial - Archangel.flac")
    );
    // The FLACs carry the MP3's custom tag.
    assert_eq!(env.tags_of(env.file_id(&song, a).get()), vec![tag]);
    assert_eq!(env.tags_of(env.file_id(&song, b).get()), vec![tag]);
}

/// Seed an upgrade: `yt_upg` delivered as MP3 to Crate A and Crate B, each MP3 custom tagged,
/// and a FLAC staged. Returns the env, the two sources, the song, and the custom tag IDs.
async fn upgrade_env() -> (
    Env,
    [soulsync_sync::songs::SourcePk; 2],
    soulsync_sync::songs::SongId,
    [i64; 2],
) {
    let env = Env::new();
    let a = env.source("Crate A").await;
    let b = env.source("Crate B").await;
    let song = env.song("yt_upg", "Move D", "Silica", &[a, b]);
    env.deliver_new(&song, "Silica.mp3", &audio(1, 3000)).await;
    let tag_a = env.tag(env.file_id(&song, a), "peak");
    let tag_b = env.tag(env.file_id(&song, b), "closing");
    fs::write(
        env.dest.join("Crate A/Move D - Silica (Unrecorded).mp3"),
        audio(5, 512),
    )
    .unwrap();
    let staged = env.stage("Silica.flac", &audio(2, 6000));
    env.mark_upgraded(&song, &staged);
    (env, [a, b], song, [tag_a, tag_b])
}

fn assert_upgrade_untouched(
    env: &Env,
    sources: [soulsync_sync::songs::SourcePk; 2],
    song: &soulsync_sync::songs::SongId,
    tags: [i64; 2],
    label: &str,
) {
    for (source, folder, tag) in [
        (sources[0], "Crate A", tags[0]),
        (sources[1], "Crate B", tags[1]),
    ] {
        let mp3 = env.dest.join(folder).join("Move D - Silica.mp3");
        assert_eq!(
            fs::read(&mp3).unwrap(),
            audio(1, 3000),
            "{label}: {folder} MP3"
        );
        assert!(
            !env.dest.join(folder).join("Move D - Silica.flac").exists(),
            "{label}: {folder} FLAC left behind"
        );
        let membership = env.membership(song, source);
        assert_eq!(membership.status, MembershipStatus::Delivered, "{label}");
        let file_id = membership.delivered_file_id.unwrap();
        assert_eq!(env.live_path(file_id), Some(mp3), "{label}: record moved");
        assert_eq!(membership.delivered_size, Some(3000), "{label}");
        assert_eq!(
            env.tags_of(file_id.get()),
            vec![tag],
            "{label}: custom tags"
        );
    }
    assert!(env
        .dest
        .join("Crate A/Move D - Silica (Unrecorded).mp3")
        .exists());
    assert_eq!(
        fs::read(env.staging.join("Silica.flac")).unwrap(),
        audio(2, 6000),
        "{label}: staging"
    );
    assert_eq!(
        env.song_record(song).status,
        SongStatus::Upgraded,
        "{label}"
    );
    let leftovers: Vec<String> = env
        .disk()
        .keys()
        .filter(|path| path.contains(".soulsync.tmp."))
        .cloned()
        .collect();
    assert!(leftovers.is_empty(), "{label}: temp files {leftovers:?}");
}

#[tokio::test]
async fn upgrade_failures_at_every_step_keep_every_old_mp3_and_its_custom_tags() {
    let cases: [(&str, PlacementStep, usize); 5] = [
        ("copy", PlacementStep::Copy, 1),
        ("size verify", PlacementStep::SizeCheck, 1),
        ("full_fsync", PlacementStep::FullFsync, 1),
        ("rename_exclusive", PlacementStep::RenameExclusive, 1),
        ("target membership #2", PlacementStep::RenameExclusive, 2),
    ];
    for (label, step, call) in cases {
        let (env, sources, song, tags) = upgrade_env().await;
        // Placing the first delivery used up these steps' first calls.
        let base = env.faults.calls(step);
        env.faults.fail_on_call(step, base + call);
        let outcome = env.deliver().await;
        assert!(
            outcome
                .items
                .iter()
                .all(|item| matches!(item.outcome, DeliveryOutcome::Failed { .. })),
            "{label}: {outcome:?}"
        );
        assert_upgrade_untouched(&env, sources, &song, tags, label);

        // The next batch upgrades both and only then deletes the recorded MP3s.
        let outcome = env.deliver().await;
        assert_eq!(outcome.items.len(), 2, "{label}");
        for folder in ["Crate A", "Crate B"] {
            assert!(
                !env.dest.join(folder).join("Move D - Silica.mp3").exists(),
                "{label}"
            );
            assert_eq!(
                fs::read(env.dest.join(folder).join("Move D - Silica.flac")).unwrap(),
                audio(2, 6000)
            );
        }
        assert!(env
            .dest
            .join("Crate A/Move D - Silica (Unrecorded).mp3")
            .exists());
        assert_eq!(
            env.tags_of(env.file_id(&song, sources[0]).get()),
            vec![tags[0]]
        );
        let mut b_tags = env.tags_of(env.file_id(&song, sources[1]).get());
        b_tags.sort_unstable();
        let mut expected = vec![tags[0], tags[1]];
        expected.sort_unstable();
        assert_eq!(
            b_tags, expected,
            "{label}: the FLAC in B gets both MP3s' custom tags"
        );
    }
}

#[tokio::test]
async fn an_app_database_commit_failure_rolls_back_and_keeps_every_old_mp3_and_its_custom_tags() {
    let (env, sources, song, tags) = upgrade_env().await;
    // Refuse the second FLAC's registration inside the commit transaction.
    env.db
        .transaction(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER refuse_crate_b_flac BEFORE INSERT ON files
                 WHEN NEW.abs_path LIKE '%/Crate B/%.flac'
                 BEGIN SELECT RAISE(ABORT, 'injected commit failure'); END;",
            )
            .map_err(soulsync_core::app_db::AppDbError::from)
        })
        .unwrap();
    let outcome = env.deliver().await;
    assert!(
        outcome
            .items
            .iter()
            .all(|item| matches!(item.outcome, DeliveryOutcome::Failed { .. })),
        "{outcome:?}"
    );
    assert_upgrade_untouched(&env, sources, &song, tags, "AppDb commit");
    // Nothing of the rolled back transaction stayed: no files row for the Crate A FLAC.
    assert_eq!(
        env.file_id_at(&env.dest.join("Crate A/Move D - Silica.flac")),
        None
    );

    env.db
        .transaction(|tx| {
            tx.execute_batch("DROP TRIGGER refuse_crate_b_flac;")
                .map_err(soulsync_core::app_db::AppDbError::from)
        })
        .unwrap();
    let outcome = env.deliver().await;
    assert_eq!(outcome.items.len(), 2);
    assert!(!env.dest.join("Crate A/Move D - Silica.mp3").exists());
    assert!(!env.dest.join("Crate B/Move D - Silica.mp3").exists());
}

/// An upgrade never deletes an old MP3 another delivery record
/// still points at. Two songs share one delivered MP3 (the second adopted the first's file);
/// whichever upgrades first keeps the MP3, and the second upgrade deletes it.
#[tokio::test]
async fn an_upgrade_keeps_an_mp3_another_record_points_at_in_both_orders() {
    for first_upgrade in ["yt1", "yt1_dupe"] {
        let env = Env::new();
        let a = env.source("Playlist A").await;
        let one = env.song("yt1", "Burial", "Archangel", &[a]);
        let dupe = env.song("yt1_dupe", "Burial", "Archangel", &[a]);
        env.deliver_new(&one, "Archangel.mp3", &audio(1, 3000))
            .await;
        let outcome = env
            .deliver_new(&dupe, "Archangel.mp3", &audio(1, 3000))
            .await;
        let mp3 = env.dest.join("Playlist A/Burial - Archangel.mp3");
        assert_eq!(
            outcome.items[0].outcome,
            DeliveryOutcome::Adopted { path: mp3.clone() }
        );
        let shared = env.file_id(&one, a);
        assert_eq!(env.file_id(&dupe, a), shared);
        let tag = env.tag(shared, "warmup");

        let (first, second) = if first_upgrade == "yt1" {
            (&one, &dupe)
        } else {
            (&dupe, &one)
        };
        let flac = env.dest.join("Playlist A/Burial - Archangel.flac");
        env.mark_upgraded(first, &env.stage("Archangel.flac", &audio(2, 6000)));
        let outcome = env.deliver().await;
        assert_eq!(
            outcome.items[0].outcome,
            DeliveryOutcome::Upgraded {
                path: flac.clone(),
                replaced: ReplacedFileOutcome::KeptOtherRecords { count: 1 }
            },
            "{first_upgrade}"
        );
        assert_eq!(fs::read(&mp3).unwrap(), audio(1, 3000), "{first_upgrade}");
        assert_eq!(env.tags_of(shared.get()), vec![tag]);
        assert_eq!(env.tags_of(env.file_id(first, a).get()), vec![tag]);
        assert_eq!(env.file_id(second, a), shared);

        env.mark_upgraded(second, &env.stage("Archangel.flac", &audio(2, 6000)));
        let outcome = env.deliver().await;
        assert_eq!(
            outcome.items[0].outcome,
            DeliveryOutcome::Upgraded {
                path: flac.clone(),
                replaced: ReplacedFileOutcome::Deleted
            },
            "{first_upgrade}"
        );
        assert!(!mp3.exists(), "{first_upgrade}");
        assert_eq!(
            env.names_in(&env.dest.join("Playlist A")),
            vec!["Burial - Archangel.flac"]
        );
        assert_eq!(env.file_id(&one, a), env.file_id(&dupe, a));
    }
}

/// Phase 6 compatibility: an imported delivery record with no file ID, or with
/// a file ID and no recorded size, adopts an existing same-size file without a ` (2)` copy.
#[tokio::test]
async fn imported_records_without_file_id_or_size_adopt_an_existing_same_size_file() {
    for (label, keep_file_id) in [
        ("delivered_file_id IS NULL", false),
        ("delivered_size IS NULL", true),
    ] {
        let env = Env::new();
        let a = env.source("Playlist A").await;
        let song = env.song("yt1", "Burial", "Archangel", &[a]);
        env.deliver_new(&song, "Archangel.flac", &audio(1, 4096))
            .await;
        let file_id = env.file_id(&song, a);
        // Stand-in for the Phase 6 importer, the one other writer of delivery records
        // (CODING_STANDARDS.md rule 1): the record as `songs.db` gives it, with no size and
        // possibly no file ID.
        env.db
            .transaction(|tx| {
                tx.execute(
                    "UPDATE source_songs SET delivered_size = NULL, delivered_file_id = ?1
                     WHERE song_id = 'yt1'",
                    [keep_file_id.then_some(file_id.get())],
                )
                .map_err(soulsync_core::app_db::AppDbError::from)
            })
            .unwrap();
        env.lifecycle.retry_song(&song).unwrap();
        let outcome = env
            .deliver_new(&song, "Archangel.flac", &audio(1, 4096))
            .await;
        let path = env.dest.join("Playlist A/Burial - Archangel.flac");
        assert_eq!(
            outcome.items[0].outcome,
            DeliveryOutcome::Adopted { path: path.clone() },
            "{label}"
        );
        assert_eq!(
            env.names_in(&env.dest.join("Playlist A")),
            vec!["Burial - Archangel.flac"],
            "{label}"
        );
        let membership = env.membership(&song, a);
        assert_eq!(membership.delivered_file_id, Some(file_id), "{label}");
        assert_eq!(membership.delivered_size, Some(4096), "{label}");
    }
}

// ---------------------------------------------------------------------------
// Albums (test_delivery.py TestAlbumDeliveryAndReconcile)
// ---------------------------------------------------------------------------

fn stage_untrue(env: &Env) -> std::path::PathBuf {
    env.stage("Untrue_FLAC/01 - Archangel.flac", &audio(1, 3000));
    env.stage("Untrue_FLAC/CD2/02 - Near Dark.flac", &audio(2, 3100));
    env.staging.join("Untrue_FLAC")
}

#[tokio::test]
async fn album_delivery_uses_the_artist_column_adopts_a_crashed_copy_and_fans_out() {
    let env = Env::new();
    let albums = env.source_with_mode("Albums", SearchMode::Album).await;
    let album = env.song_with_mode("al1", "Burial", "Untrue", SearchMode::Album, &[albums]);
    // A crash after the rename and before the commit left an identical folder.
    let crashed = env.dest.join("Albums/Burial - Untrue");
    fs::create_dir_all(crashed.join("CD2")).unwrap();
    fs::write(crashed.join("01 - Archangel.flac"), audio(1, 3000)).unwrap();
    fs::write(crashed.join("CD2/02 - Near Dark.flac"), audio(2, 3100)).unwrap();
    let folder = stage_untrue(&env);
    env.mark_album_downloaded(&album, &folder);
    let outcome = env.deliver().await;
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::Adopted {
            path: crashed.clone()
        }
    );
    assert!(!folder.exists());
    assert_eq!(
        env.names_in(&env.dest.join("Albums")),
        vec!["Burial - Untrue"]
    );

    let more = env.source_with_mode("More Albums", SearchMode::Album).await;
    env.song_with_mode("al1", "Burial", "Untrue", SearchMode::Album, &[more]);
    let outcome = env.deliver().await;
    let fanned = env.dest.join("More Albums/Burial - Untrue");
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::FannedOut {
            path: fanned.clone()
        }
    );
    assert_eq!(
        fs::read(fanned.join("CD2/02 - Near Dark.flac")).unwrap(),
        audio(2, 3100)
    );
    let rows = env.store.get_delivered_album_files(&album, more).unwrap();
    assert_eq!(rows.len(), 2);
}

#[tokio::test]
async fn album_fan_out_follows_a_moved_album_and_marks_missing_when_it_no_longer_resolves() {
    #[derive(Debug, Clone, Copy)]
    enum Change {
        MovedIntoUserFolder,
        AtDestRoot,
        InSourceFolder,
        Split,
        Vanished,
        OutsideDestRoot,
    }
    for change in [
        Change::MovedIntoUserFolder,
        Change::AtDestRoot,
        Change::InSourceFolder,
        Change::Split,
        Change::Vanished,
        Change::OutsideDestRoot,
    ] {
        let env = Env::new();
        let albums = env.source_with_mode("Albums", SearchMode::Album).await;
        let crate_x = env.source("Crate X").await;
        let album = env.song_with_mode("al1", "Burial", "Untrue", SearchMode::Album, &[albums]);
        env.mark_album_downloaded(&album, &stage_untrue(&env));
        env.deliver().await;
        let rows = env.store.get_delivered_album_files(&album, albums).unwrap();
        let share = env.dest.parent().unwrap().to_path_buf();
        let target_dir = match change {
            Change::MovedIntoUserFolder => env.dest.join("My Albums/Untrue"),
            Change::AtDestRoot => env.dest.clone(),
            Change::InSourceFolder => env.dest.join("Crate X"),
            Change::Split | Change::Vanished => env.dest.join("Albums/Burial - Untrue"),
            Change::OutsideDestRoot => share.join("Untrue"),
        };
        if let Change::MovedIntoUserFolder = change {
            // The user moves the whole album folder in the app.
            let old_dir = env.dest.join("Albums/Burial - Untrue");
            fs::create_dir_all(target_dir.parent().unwrap()).unwrap();
            fs::rename(&old_dir, &target_dir).unwrap();
            env.library
                .rewrite_path_prefix(old_dir.to_str().unwrap(), target_dir.to_str().unwrap())
                .unwrap();
        }
        for (index, row) in rows.iter().enumerate() {
            match change {
                Change::MovedIntoUserFolder => {}
                Change::Vanished if index == 0 => {
                    fs::remove_file(env.live_path(row.file_id).unwrap()).unwrap();
                    env.library.mark_vanished(row.file_id.get()).unwrap();
                }
                Change::Split if index == 0 => {
                    env.app_move(
                        row.file_id,
                        &env.dest.join("Elsewhere").join(&row.rel_in_album),
                    );
                }
                Change::Split | Change::Vanished => {}
                _ => env.app_move(row.file_id, &target_dir.join(&row.rel_in_album)),
            }
        }
        let _ = crate_x;
        let more = env.source_with_mode("More Albums", SearchMode::Album).await;
        env.song_with_mode("al1", "Burial", "Untrue", SearchMode::Album, &[more]);
        let outcome = env.deliver().await;
        let expected = match change {
            Change::MovedIntoUserFolder => None,
            Change::AtDestRoot => Some(MissingReason::AlbumAtDestRoot),
            Change::InSourceFolder => Some(MissingReason::AlbumInSourceFolder),
            Change::Split => Some(MissingReason::AlbumSplit),
            Change::Vanished => Some(MissingReason::FileVanished),
            Change::OutsideDestRoot => Some(MissingReason::AlbumOutsideDestRoot),
        };
        match expected {
            None => {
                let fanned = env.dest.join("More Albums/Burial - Untrue");
                assert_eq!(
                    outcome.items[0].outcome,
                    DeliveryOutcome::FannedOut {
                        path: fanned.clone()
                    },
                    "{change:?}"
                );
                assert_eq!(
                    fs::read(fanned.join("CD2/02 - Near Dark.flac")).unwrap(),
                    audio(2, 3100)
                );
            }
            Some(reason) => {
                assert_eq!(
                    outcome.items[0].outcome,
                    DeliveryOutcome::Missing { reason },
                    "{change:?}"
                );
                assert_eq!(
                    env.membership_status(&album, more),
                    MembershipStatus::Missing
                );
                assert!(!env.dest.join("More Albums").exists(), "{change:?}");
            }
        }
    }
}

/// The delete gate re-reads the old file before deleting it: a file that something outside the
/// app put at the MP3's path after the last scan (another inode) stays.
#[tokio::test]
async fn an_upgrade_keeps_a_file_replaced_outside_the_app_at_the_old_mp3_path() {
    let env = Env::new();
    let a = env.source("Playlist A").await;
    let song = env.song("yt1", "Burial", "Archangel", &[a]);
    env.deliver_new(&song, "Archangel.mp3", &audio(1, 3000))
        .await;
    let mp3 = env.dest.join("Playlist A/Burial - Archangel.mp3");
    let replacement = env.dest.join("Playlist A/replacement.tmp");
    fs::write(&replacement, audio(4, 2500)).unwrap();
    fs::rename(&replacement, &mp3).unwrap();

    env.mark_upgraded(&song, &env.stage("Archangel.flac", &audio(2, 6000)));
    let outcome = env.deliver().await;
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::Upgraded {
            path: env.dest.join("Playlist A/Burial - Archangel.flac"),
            replaced: ReplacedFileOutcome::KeptMoved
        }
    );
    assert_eq!(fs::read(&mp3).unwrap(), audio(4, 2500));
}

/// A staging folder inside the dest root (`engine.download_dir` set there) holds a finished
/// download whose remote name starts with the delivery temp prefix. Delivery writes temp files
/// only beside their target in the library, never in staging, so the sweep leaves both staging
/// folders alone and still deletes the library's own temp file.
#[tokio::test]
async fn the_temp_sweep_never_enters_a_staging_folder_inside_the_dest_root() {
    use soulsync_sync::delivery::{DeliveryDeps, DeliveryService};
    use soulsync_sync::{StagingIndex, StagingRoot};
    use std::sync::Arc;
    let env = Env::new();
    let staging = env.dest.join("staging");
    let incomplete = env.dest.join("incomplete");
    fs::create_dir_all(staging.join("Album")).expect("staging folder");
    fs::create_dir_all(incomplete.join("peer")).expect("incomplete folder");
    let download = staging.join("Album").join(".soulsync.tmp.01 - Track.flac");
    fs::write(&download, audio(9, 2000)).expect("temp-named download");
    let partial = incomplete
        .join("peer")
        .join(".soulsync.tmp.02 - Track.flac");
    fs::write(&partial, audio(6, 2000)).expect("temp-named partial");
    fs::create_dir_all(env.dest.join("Crate")).expect("crate folder");
    let library_temp = env.dest.join("Crate").join(".soulsync.tmp.mine.flac");
    fs::write(&library_temp, audio(7, 2000)).expect("library temp file");
    let service = DeliveryService::new(DeliveryDeps {
        db: Arc::clone(&env.db),
        lifecycle: env.lifecycle.clone(),
        sources: env.sources.clone(),
        settings: env.settings.clone(),
        status: Arc::clone(&env.status),
        staging: StagingIndex::new(
            StagingRoot::open(&staging).expect("staging root"),
            Some(StagingRoot::open(&incomplete).expect("incomplete root")),
        ),
        rescan: env.rescan.clone(),
        events: env.events.clone(),
        clock: Arc::new(env.clock.clone()),
    });

    let swept = service.sweep_temp_files().await.expect("sweep");

    assert_eq!(swept, 1, "only the library temp file");
    assert!(download.exists(), "the temp-named download stays");
    assert!(partial.exists(), "the temp-named partial stays");
    assert!(!library_temp.exists(), "the library temp file goes");
}
