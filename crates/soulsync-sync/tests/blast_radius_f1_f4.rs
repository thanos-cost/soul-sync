//! The blast-radius scenarios F1 to F4 of the old sync stack, run against `DeliveryService`.
//! Where the ADR-0005 file-ID rules fix a known risk, the test asserts the changed result (F1b,
//! F1c, F1e, F2c, F2e, F2f, F2g, F2i, F3a). The others keep their safety outcome. Every test
//! writes only inside its own temp folder.

mod delivery_support;

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use delivery_support::{audio, Env};
use soulsync_core::events::{ChangeReason, FolderRename, LibraryChange};
use soulsync_core::file_ops::DESKTOP_TEMP_DIR_NAME;
use soulsync_sync::delivery::{
    DeliveryOutcome, DestFolderRenameCheck, DestFolderRenameRefusal, DestFolderRenameRequest,
    MissingReason, PlacementStep, ReplacedFileOutcome,
};
use soulsync_sync::songs::{MembershipStatus, SearchMode, SongId, SongStatus};

/// `(bytes, inode)` of every file under the dest root and the staging folder.
fn inventory(env: &Env) -> BTreeMap<String, (Vec<u8>, u64)> {
    env.disk()
        .into_iter()
        .map(|(rel, bytes)| {
            let inode = fs::metadata(env.tmp.path().join(&rel))
                .or_else(|_| fs::metadata(fs::canonicalize(env.tmp.path()).unwrap().join(&rel)))
                .unwrap()
                .ino();
            (rel, (bytes, inode))
        })
        .collect()
}

/// Run every delivery path twice: a batch, the temp sweep, and the source folder reconcile.
async fn run_every_path(env: &Env) {
    for _ in 0..2 {
        env.deliver().await;
        env.service.sweep_temp_files().await.unwrap();
        env.service.reconcile_source_folders().unwrap();
    }
}

/// Rename a top-level dest folder in the app: on disk, in `files`, then through the library
/// observer forward to `DeliveryService::handle_library_change`.
fn app_rename_folder(env: &Env, old: &str, new: &str) -> Vec<soulsync_sync::songs::SourcePk> {
    let request = DestFolderRenameRequest {
        old_name: old.to_string(),
        new_name: new.to_string(),
    };
    assert_eq!(
        env.sources.validate_dest_folder_rename(&request).unwrap(),
        DestFolderRenameCheck::Allowed
    );
    let old_dir = env.dest.join(old);
    let new_dir = env.dest.join(new);
    fs::rename(&old_dir, &new_dir).unwrap();
    env.library
        .rewrite_path_prefix(old_dir.to_str().unwrap(), new_dir.to_str().unwrap())
        .unwrap();
    env.service
        .handle_library_change(&folder_change(old, new))
        .unwrap()
        .updated_sources
}

fn folder_change(old: &str, new: &str) -> LibraryChange {
    LibraryChange {
        reason: ChangeReason::Folder,
        track_ids: Vec::new(),
        folder_ids: Vec::new(),
        tracks: Vec::new(),
        folder_renames: vec![FolderRename {
            root_key: "dest".to_string(),
            old_rel_path: old.to_string(),
            new_rel_path: new.to_string(),
        }],
    }
}

fn folder_name(env: &Env, source: soulsync_sync::songs::SourcePk) -> String {
    env.sources
        .get_source(source)
        .unwrap()
        .folder_name
        .as_str()
        .to_string()
}

/// Stand-in for the Phase 6 importer: a delivered record with no file ID.
fn clear_file_id(env: &Env, song: &SongId) {
    env.db
        .transaction(|tx| {
            tx.execute(
                "UPDATE source_songs SET delivered_file_id = NULL, delivered_size = NULL
                 WHERE song_id = ?1",
                [song.as_str()],
            )
            .map_err(soulsync_core::app_db::AppDbError::from)
        })
        .unwrap();
}

// ---------------------------------------------------------------------------
// F1: move or rename a delivered file
// ---------------------------------------------------------------------------

#[tokio::test]
async fn f1a_moved_and_renamed_files_are_never_touched_by_any_delivery_path() {
    let env = Env::new();
    let a = env.source("Playlist A").await;
    let one = env.song("yt1", "Burial", "Archangel", &[a]);
    let two = env.song("yt2", "Burial", "Etched Headplate", &[a]);
    env.stage("Archangel.flac", &audio(1, 8196));
    env.stage("Etched Headplate.flac", &audio(2, 8197));
    env.mark_downloaded(&one, &env.staging.join("Archangel.flac"));
    env.mark_downloaded(&two, &env.staging.join("Etched Headplate.flac"));
    env.deliver().await;
    let one_id = env.file_id(&one, a);
    let two_id = env.file_id(&two, a);
    env.app_move(one_id, &env.dest.join("My Set/Burial - Archangel.flac"));
    env.app_move(two_id, &env.dest.join("Playlist A/Etched (club edit).flac"));
    let before = inventory(&env);
    let memberships_before = (env.memberships(&one), env.memberships(&two));

    run_every_path(&env).await;

    assert_eq!(inventory(&env), before, "files byte and inode identical");
    assert!(!env.dest.join("Playlist A/Burial - Archangel.flac").exists());
    assert!(!env
        .dest
        .join("Playlist A/Burial - Etched Headplate.flac")
        .exists());
    assert_eq!(
        (env.memberships(&one), env.memberships(&two)),
        memberships_before
    );
    assert_eq!(
        env.live_path(one_id),
        Some(env.dest.join("My Set/Burial - Archangel.flac"))
    );
}

#[tokio::test]
async fn f1b_fan_out_after_a_user_move_follows_the_file_id_and_a_vanished_file_marks_missing() {
    let env = Env::new();
    let a = env.source("Playlist A").await;
    let song = env.song("yt1", "Burial", "Archangel", &[a]);
    let bytes = audio(1, 8196);
    env.deliver_new(&song, "Archangel.flac", &bytes).await;
    let moved = env.dest.join("My Set/Burial - Archangel.flac");
    env.app_move(env.file_id(&song, a), &moved);
    let moved_inode = fs::metadata(&moved).unwrap().ino();

    let b = env.source("Playlist B").await;
    env.song("yt1", "Burial", "Archangel", &[b]);
    let outcome = env.deliver().await;
    let fanned = env.dest.join("Playlist B/Burial - Archangel.flac");
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::FannedOut {
            path: fanned.clone()
        }
    );
    assert_eq!(fs::read(&fanned).unwrap(), bytes);
    assert_eq!(env.membership_status(&song, b), MembershipStatus::Delivered);
    assert_eq!(fs::read(&moved).unwrap(), bytes);
    assert_eq!(fs::metadata(&moved).unwrap().ino(), moved_inode);
    assert!(!env.dest.join("Playlist A/Burial - Archangel.flac").exists());

    // Deleting every copy still marks a new membership missing, with no download.
    for source in [a, b] {
        let file_id = env.file_id(&song, source);
        fs::remove_file(env.live_path(file_id).unwrap()).unwrap();
        env.library.mark_vanished(file_id.get()).unwrap();
    }
    let c = env.source("Playlist C").await;
    env.song("yt1", "Burial", "Archangel", &[c]);
    let outcome = env.deliver().await;
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::Missing {
            reason: MissingReason::FileVanished
        }
    );
    assert_eq!(env.song_record(&song).status, SongStatus::Delivered);
}

#[tokio::test]
async fn f1c_a_flac_upgrade_of_a_moved_mp3_lands_where_the_mp3_is_and_replaces_it() {
    let env = Env::new();
    let a = env.source("Playlist A").await;
    let song = env.song("yt1", "Burial", "Archangel", &[a]);
    env.deliver_new(&song, "Archangel.mp3", &audio(1, 6004))
        .await;
    let mp3_id = env.file_id(&song, a);
    let tag = env.tag(mp3_id, "warmup");
    let moved = env.dest.join("My Set/Burial - Archangel.mp3");
    env.app_move(mp3_id, &moved);
    let rescans = env.rescan.requests();

    let flac_bytes = audio(2, 9004);
    env.mark_upgraded(&song, &env.stage("Archangel.flac", &flac_bytes));
    let outcome = env.deliver().await;
    let flac = env.dest.join("My Set/Burial - Archangel.flac");
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::Upgraded {
            path: flac.clone(),
            replaced: ReplacedFileOutcome::Deleted
        }
    );
    assert_eq!(fs::read(&flac).unwrap(), flac_bytes);
    assert!(!moved.exists());
    assert!(!env.dest.join("Playlist A/Burial - Archangel.flac").exists());
    let new_id = env.file_id(&song, a);
    assert_ne!(new_id, mp3_id);
    assert_eq!(env.live_path(new_id), Some(flac));
    assert_eq!(env.tags_of(new_id.get()), vec![tag]);
    assert_eq!(env.rescan.requests(), rescans + 1);
    assert_eq!(
        env.membership(&song, a).delivered_path.as_deref(),
        Some("My Set/Burial - Archangel.flac")
    );
}

#[tokio::test]
async fn f1c_an_mp3_in_a_legacy_folder_outside_the_dest_root_or_vanished_keeps_its_file_and_the_flac_goes_to_the_source_folder(
) {
    for place in ["Unsorted", "2026-03", "outside", "vanished"] {
        let env = Env::new();
        let a = env.source("Playlist A").await;
        let song = env.song("yt1", "Burial", "Archangel", &[a]);
        env.deliver_new(&song, "Archangel.mp3", &audio(1, 6004))
            .await;
        let mp3_id = env.file_id(&song, a);
        let tag = env.tag(mp3_id, "warmup");
        let kept = match place {
            "outside" => Some(
                env.dest
                    .parent()
                    .unwrap()
                    .join("Loose/Burial - Archangel.mp3"),
            ),
            "vanished" => None,
            folder => Some(env.dest.join(folder).join("Burial - Archangel.mp3")),
        };
        match &kept {
            Some(path) => env.app_move(mp3_id, path),
            None => {
                fs::remove_file(env.live_path(mp3_id).unwrap()).unwrap();
                env.library.mark_vanished(mp3_id.get()).unwrap();
            }
        }

        env.mark_upgraded(&song, &env.stage("Archangel.flac", &audio(2, 9004)));
        let outcome = env.deliver().await;
        let flac = env.dest.join("Playlist A/Burial - Archangel.flac");
        assert_eq!(
            outcome.items[0].outcome,
            DeliveryOutcome::UpgradedBesideOld { path: flac.clone() },
            "{place}"
        );
        if let Some(path) = &kept {
            assert_eq!(fs::read(path).unwrap(), audio(1, 6004), "{place}: MP3 kept");
        }
        let new_id = env.file_id(&song, a);
        assert_eq!(env.live_path(new_id), Some(flac), "{place}");
        assert_eq!(
            env.tags_of(new_id.get()),
            vec![tag],
            "{place}: custom tags copied"
        );
        assert_eq!(
            env.tags_of(mp3_id.get()),
            vec![tag],
            "{place}: the MP3 keeps its tags"
        );
    }
}

#[tokio::test]
async fn f1d_a_delivered_record_without_a_file_id_marks_fan_out_missing_and_touches_no_file() {
    let env = Env::new();
    let a = env.source("Playlist A").await;
    let song = env.song("yt1", "Burial", "Archangel", &[a]);
    env.deliver_new(&song, "Archangel.mp3", &audio(1, 6004))
        .await;
    clear_file_id(&env, &song);
    let moved = env.dest.join("My Set/Burial - Archangel.mp3");
    fs::create_dir_all(moved.parent().unwrap()).unwrap();
    fs::rename(env.dest.join("Playlist A/Burial - Archangel.mp3"), &moved).unwrap();
    let before = inventory(&env);

    let b = env.source("Playlist B").await;
    env.song("yt1", "Burial", "Archangel", &[b]);
    let outcome = env.deliver().await;
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::Missing {
            reason: MissingReason::NoFileId
        }
    );
    assert_eq!(inventory(&env), before);

    // An upgrade of the same record puts the FLAC in the source folder and keeps the MP3.
    env.mark_upgraded(&song, &env.stage("Archangel.flac", &audio(2, 9004)));
    let outcome = env.deliver().await;
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::UpgradedBesideOld {
            path: env.dest.join("Playlist A/Burial - Archangel.flac")
        }
    );
    assert_eq!(fs::read(&moved).unwrap(), audio(1, 6004));
}

#[tokio::test]
async fn f1e_a_user_move_onto_the_target_name_mid_delivery_is_never_overwritten() {
    let env = Env::new();
    let a = env.source("Playlist A").await;
    let song = env.song("yt1", "Burial", "Archangel", &[a]);
    let staged = env.stage("Archangel.flac", &audio(1, 8196));
    env.mark_downloaded(&song, &staged);
    let user_bytes = audio(9, 7000);
    let user_file = env.dest.join("My Set/mine.flac");
    fs::create_dir_all(user_file.parent().unwrap()).unwrap();
    fs::write(&user_file, &user_bytes).unwrap();
    let from = user_file.clone();
    env.faults
        .before_call(PlacementStep::RenameExclusive, 1, move |target: &Path| {
            fs::rename(&from, target).unwrap();
        });

    let outcome = env.deliver().await;
    let target = env.dest.join("Playlist A/Burial - Archangel.flac");
    let DeliveryOutcome::Failed { detail } = &outcome.items[0].outcome else {
        panic!("{outcome:?}");
    };
    assert!(detail.contains("already exists"), "{detail}");
    assert_eq!(
        fs::read(&target).unwrap(),
        user_bytes,
        "the user's file is kept byte for byte"
    );
    assert_eq!(
        env.names_in(&env.dest.join("Playlist A")),
        vec!["Burial - Archangel.flac"]
    );
    assert_eq!(fs::read(&staged).unwrap(), audio(1, 8196));
    assert_eq!(env.song_record(&song).status, SongStatus::Downloaded);

    // The next batch writes beside the user's file.
    let outcome = env.deliver().await;
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::Placed {
            path: env.dest.join("Playlist A/Burial - Archangel (2).flac")
        }
    );
    assert_eq!(fs::read(&target).unwrap(), user_bytes);
}

// ---------------------------------------------------------------------------
// F2: tag writes that change the file
// ---------------------------------------------------------------------------

#[tokio::test]
async fn f2a_a_file_after_a_fill_empty_write_is_not_treated_as_changed_and_fan_out_copies_it_with_its_tags(
) {
    let env = Env::new();
    let a = env.source("Playlist A").await;
    let song = env.song("yt1", "Burial", "Archangel", &[a]);
    env.deliver_new(&song, "Archangel.flac", &audio(1, 8196))
        .await;
    let path = env.dest.join("Playlist A/Burial - Archangel.flac");
    env.fill_empty_write(&path, 4113);
    let before = inventory(&env);
    run_every_path(&env).await;
    assert_eq!(inventory(&env), before);

    let b = env.source("Playlist B").await;
    env.song("yt1", "Burial", "Archangel", &[b]);
    env.deliver().await;
    let copy = env.dest.join("Playlist B/Burial - Archangel.flac");
    assert_eq!(fs::read(&copy).unwrap(), fs::read(&path).unwrap());
    assert_eq!(fs::metadata(&copy).unwrap().len(), 12309);
}

/// Deliver `yt1`, optionally give it a fill-empty write, then deliver the same Soulseek file for a second song
/// row (`yt1_dupe`) of the same source into the same folder.
async fn deliver_duplicate_row(fill_empty_write: Option<usize>) -> (Env, DeliveryOutcome) {
    let env = Env::new();
    let a = env.source("Playlist A").await;
    let one = env.song("yt1", "Burial", "Archangel", &[a]);
    let dupe = env.song("yt1_dupe", "Burial", "Archangel", &[a]);
    env.deliver_new(&one, "Archangel.flac", &audio(1, 8196))
        .await;
    let path = env.dest.join("Playlist A/Burial - Archangel.flac");
    if let Some(extra) = fill_empty_write {
        env.fill_empty_write(&path, extra);
    }
    let outcome = env
        .deliver_new(&dupe, "Archangel.flac", &audio(1, 8196))
        .await;
    (env, outcome.items[0].outcome.clone())
}

#[tokio::test]
async fn f2b_the_same_file_delivered_again_without_a_fill_empty_write_is_adopted() {
    let (env, outcome) = deliver_duplicate_row(None).await;
    let path = env.dest.join("Playlist A/Burial - Archangel.flac");
    assert_eq!(outcome, DeliveryOutcome::Adopted { path });
    assert_eq!(
        env.names_in(&env.dest.join("Playlist A")),
        vec!["Burial - Archangel.flac"]
    );
}

#[tokio::test]
async fn f2c_the_same_file_delivered_again_after_a_size_changing_fill_empty_write_is_adopted_through_its_record(
) {
    let (env, outcome) = deliver_duplicate_row(Some(4113)).await;
    let path = env.dest.join("Playlist A/Burial - Archangel.flac");
    assert_eq!(outcome, DeliveryOutcome::Adopted { path: path.clone() });
    assert_eq!(
        env.names_in(&env.dest.join("Playlist A")),
        vec!["Burial - Archangel.flac"]
    );
    assert_eq!(
        fs::metadata(&path).unwrap().len(),
        12309,
        "the file the fill-empty write changed is kept"
    );
}

#[tokio::test]
async fn f2d_a_fill_empty_write_that_keeps_the_size_is_adopted() {
    let env = Env::new();
    let a = env.source("Playlist A").await;
    let one = env.song("yt1", "Burial", "Archangel", &[a]);
    let dupe = env.song("yt1_dupe", "Burial", "Archangel", &[a]);
    env.deliver_new(&one, "Archangel.flac", &audio(1, 8196))
        .await;
    let path = env.dest.join("Playlist A/Burial - Archangel.flac");
    let inode = fs::metadata(&path).unwrap().ino();
    let mut bytes = fs::read(&path).unwrap();
    bytes[10] = b'K';
    let clone = path.with_extension("clone");
    fs::write(&clone, &bytes).unwrap();
    fs::rename(&clone, &path).unwrap();
    assert_ne!(fs::metadata(&path).unwrap().ino(), inode);
    let outcome = env
        .deliver_new(&dupe, "Archangel.flac", &audio(1, 8196))
        .await;
    assert_eq!(outcome.items[0].outcome, DeliveryOutcome::Adopted { path });
}

#[tokio::test]
async fn f2e_fan_out_into_a_folder_holding_the_users_moved_copy_after_a_fill_empty_write_adopts_it()
{
    let env = Env::new();
    let a = env.source("Playlist A").await;
    let c = env.source("Playlist C").await;
    let song = env.song("yt1", "Burial", "Archangel", &[a, c]);
    env.deliver_new(&song, "Archangel.flac", &audio(1, 8196))
        .await;
    let users_copy = env.dest.join("Playlist B/Burial - Archangel.flac");
    env.app_move(env.file_id(&song, c), &users_copy);
    env.fill_empty_write(&users_copy, 4113);

    let b = env.source("Playlist B").await;
    env.song("yt1", "Burial", "Archangel", &[b]);
    let outcome = env.deliver().await;
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::Adopted {
            path: users_copy.clone()
        }
    );
    assert_eq!(
        env.names_in(&env.dest.join("Playlist B")),
        vec!["Burial - Archangel.flac"]
    );
    assert_eq!(fs::metadata(&users_copy).unwrap().len(), 12309);
}

#[tokio::test]
async fn f2f_an_album_delivered_again_after_a_fill_empty_write_to_one_track_is_adopted() {
    let env = Env::new();
    let albums = env.source_with_mode("Albums", SearchMode::Album).await;
    let album = env.song_with_mode("al1", "Burial", "Untrue", SearchMode::Album, &[albums]);
    let stage = |env: &Env| {
        env.stage("Untrue_FLAC/01 - Archangel.flac", &audio(1, 8196));
        env.stage("Untrue_FLAC/02 - Near Dark.flac", &audio(2, 8100));
        env.stage("Untrue_FLAC/cover.jpg", &audio(3, 100));
        env.staging.join("Untrue_FLAC")
    };
    env.mark_album_downloaded(&album, &stage(&env));
    env.deliver().await;
    let folder = env.dest.join("Albums/Burial - Untrue");
    env.fill_empty_write(&folder.join("01 - Archangel.flac"), 4113);

    env.lifecycle.retry_song(&album).unwrap();
    env.mark_album_downloaded(&album, &stage(&env));
    let outcome = env.deliver().await;
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::Adopted {
            path: folder.clone()
        }
    );
    assert_eq!(
        env.names_in(&env.dest.join("Albums")),
        vec!["Burial - Untrue"]
    );
    assert_eq!(
        fs::metadata(folder.join("01 - Archangel.flac"))
            .unwrap()
            .len(),
        12309
    );
}

#[tokio::test]
async fn f2f_two_album_retries_after_a_fill_empty_write_adopt_the_same_folder() {
    let env = Env::new();
    let albums = env.source_with_mode("Albums", SearchMode::Album).await;
    let album = env.song_with_mode("al1", "Burial", "Untrue", SearchMode::Album, &[albums]);
    let stage = |env: &Env| {
        env.stage("Untrue_FLAC/01 - Archangel.flac", &audio(1, 8196));
        env.stage("Untrue_FLAC/02 - Near Dark.flac", &audio(2, 8100));
        env.stage("Untrue_FLAC/cover.jpg", &audio(3, 100));
        env.staging.join("Untrue_FLAC")
    };
    env.mark_album_downloaded(&album, &stage(&env));
    env.deliver().await;
    let folder = env.dest.join("Albums/Burial - Untrue");
    env.fill_empty_write(&folder.join("01 - Archangel.flac"), 4113);

    for _ in 0..2 {
        env.lifecycle.retry_song(&album).unwrap();
        env.mark_album_downloaded(&album, &stage(&env));
        let outcome = env.deliver().await;
        assert_eq!(
            outcome.items[0].outcome,
            DeliveryOutcome::Adopted {
                path: folder.clone()
            }
        );
    }
    assert_eq!(
        env.names_in(&env.dest.join("Albums")),
        vec!["Burial - Untrue"]
    );
    assert_eq!(
        fs::metadata(folder.join("01 - Archangel.flac"))
            .unwrap()
            .len(),
        12309
    );
}

#[tokio::test]
async fn f2g_an_upgrade_of_a_custom_tagged_mp3_after_a_fill_empty_write_copies_the_custom_tags_and_requests_a_rescan(
) {
    let env = Env::new();
    let a = env.source("Playlist A").await;
    let song = env.song("yt1", "Burial", "Archangel", &[a]);
    env.deliver_new(&song, "Archangel.mp3", &audio(1, 6004))
        .await;
    let mp3 = env.dest.join("Playlist A/Burial - Archangel.mp3");
    env.fill_empty_write(&mp3, 4113);
    let mp3_id = env.file_id(&song, a);
    let tags = [env.tag(mp3_id, "warmup"), env.tag(mp3_id, "peak")];
    let rescans = env.rescan.requests();

    env.mark_upgraded(&song, &env.stage("Archangel.flac", &audio(2, 9004)));
    let outcome = env.deliver().await;
    let flac = env.dest.join("Playlist A/Burial - Archangel.flac");
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::Upgraded {
            path: flac.clone(),
            replaced: ReplacedFileOutcome::Deleted
        }
    );
    assert!(outcome.rescan_requested);
    assert_eq!(env.rescan.requests(), rescans + 1);
    assert!(!mp3.exists());
    let mut expected = tags.to_vec();
    expected.sort_unstable();
    assert_eq!(env.tags_of(env.file_id(&song, a).get()), expected);
    assert_eq!(env.live_path(env.file_id(&song, a)), Some(flac));
}

/// Deliver, optionally run a fill-empty write, Retry, and deliver the identical download again.
async fn retry_redelivery(fill_empty_write: Option<usize>) -> (Env, SongId, DeliveryOutcome) {
    let env = Env::new();
    let a = env.source("Playlist A").await;
    let song = env.song("yt1", "Burial", "Archangel", &[a]);
    env.deliver_new(&song, "Archangel.flac", &audio(1, 8196))
        .await;
    let file_id = env.file_id(&song, a);
    if let Some(extra) = fill_empty_write {
        env.fill_empty_write(&env.dest.join("Playlist A/Burial - Archangel.flac"), extra);
    }
    env.lifecycle.retry_song(&song).unwrap();
    let kept = env.membership(&song, a);
    assert_eq!(kept.status, MembershipStatus::Pending);
    assert_eq!(
        kept.delivered_file_id,
        Some(file_id),
        "Retry keeps the record"
    );
    assert_eq!(kept.delivered_size, Some(8196));
    let outcome = env
        .deliver_new(&song, "Archangel.flac", &audio(1, 8196))
        .await;
    (env, song, outcome.items[0].outcome.clone())
}

#[tokio::test]
async fn f2h_retry_and_an_identical_download_without_a_fill_empty_write_adopt_the_file() {
    let (env, _, outcome) = retry_redelivery(None).await;
    let path = env.dest.join("Playlist A/Burial - Archangel.flac");
    assert_eq!(outcome, DeliveryOutcome::Adopted { path });
}

#[tokio::test]
async fn f2i_retry_and_an_identical_download_after_a_fill_empty_write_adopt_the_file_through_its_record(
) {
    let (env, song, outcome) = retry_redelivery(Some(4113)).await;
    let path = env.dest.join("Playlist A/Burial - Archangel.flac");
    assert_eq!(outcome, DeliveryOutcome::Adopted { path: path.clone() });
    assert_eq!(
        env.names_in(&env.dest.join("Playlist A")),
        vec!["Burial - Archangel.flac"]
    );
    assert_eq!(
        env.song_record(&song).delivered_path.as_deref(),
        Some("Playlist A/Burial - Archangel.flac")
    );
}

#[tokio::test]
async fn f2i_two_retries_after_a_fill_empty_write_adopt_the_same_file_and_keep_the_delivered_size()
{
    let (env, song, first) = retry_redelivery(Some(4113)).await;
    let a = env.memberships(&song)[0].source_pk;
    let path = env.dest.join("Playlist A/Burial - Archangel.flac");
    assert_eq!(first, DeliveryOutcome::Adopted { path: path.clone() });
    assert_eq!(
        env.membership(&song, a).delivered_size,
        Some(8196),
        "the record keeps the delivered size"
    );

    env.lifecycle.retry_song(&song).unwrap();
    let second = env
        .deliver_new(&song, "Archangel.flac", &audio(1, 8196))
        .await;
    assert_eq!(
        second.items[0].outcome,
        DeliveryOutcome::Adopted { path: path.clone() }
    );
    assert_eq!(
        env.names_in(&env.dest.join("Playlist A")),
        vec!["Burial - Archangel.flac"]
    );
    assert_eq!(
        fs::metadata(&path).unwrap().len(),
        12309,
        "the file the fill-empty write changed is kept"
    );
}

// ---------------------------------------------------------------------------
// F3: folder renames and new folders
// ---------------------------------------------------------------------------

#[tokio::test]
async fn f3a_a_renamed_source_folder_takes_the_next_delivery_and_fan_out_and_is_never_recreated() {
    let env = Env::new();
    let a = env.source("Playlist A").await;
    let one = env.song("yt1", "Burial", "Archangel", &[a]);
    env.deliver_new(&one, "Archangel.flac", &audio(1, 8196))
        .await;
    assert_eq!(app_rename_folder(&env, "Playlist A", "Warmup"), vec![a]);
    fs::create_dir_all(env.dest.join("Crate New")).unwrap();
    fs::create_dir_all(env.dest.join("Empty One")).unwrap();
    assert_eq!(folder_name(&env, a), "Warmup");

    let two = env.song("yt2", "Burial", "Near Dark", &[a]);
    let outcome = env
        .deliver_new(&two, "Near Dark.flac", &audio(2, 8100))
        .await;
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::Placed {
            path: env.dest.join("Warmup/Burial - Near Dark.flac")
        }
    );
    run_every_path(&env).await;

    let b = env.source("Playlist B").await;
    env.song("yt1", "Burial", "Archangel", &[b]);
    let outcome = env.deliver().await;
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::FannedOut {
            path: env.dest.join("Playlist B/Burial - Archangel.flac")
        }
    );
    let mut top: Vec<String> = env.names_in(&env.dest);
    top.retain(|name| !name.starts_with('.'));
    assert_eq!(top, vec!["Crate New", "Empty One", "Playlist B", "Warmup"]);
}

#[tokio::test]
async fn f3a_startup_reconcile_adopts_a_source_folder_renamed_while_the_app_was_closed() {
    let env = Env::new();
    let a = env.source("Playlist A").await;
    let b = env.source("Playlist B").await;
    let one = env.song("yt1", "Burial", "Archangel", &[a]);
    let two = env.song("yt2", "Burial", "Near Dark", &[b]);
    env.deliver_new(&one, "Archangel.flac", &audio(1, 8196))
        .await;
    env.deliver_new(&two, "Near Dark.flac", &audio(2, 8100))
        .await;
    // Renamed in Finder while the app was closed; the next scan relinks the files by inode.
    for (old, new) in [("Playlist A", "Warmup"), ("Playlist B", "Nested/Deep")] {
        let new_dir = env.dest.join(new);
        fs::create_dir_all(new_dir.parent().unwrap()).unwrap();
        fs::rename(env.dest.join(old), &new_dir).unwrap();
        env.library
            .rewrite_path_prefix(
                env.dest.join(old).to_str().unwrap(),
                new_dir.to_str().unwrap(),
            )
            .unwrap();
    }
    let outcome = env.service.reconcile_source_folders().unwrap();
    assert_eq!(outcome.adopted, vec![(a, "Warmup".to_string())]);
    assert!(
        outcome.unresolved.contains(&b),
        "a folder that became a subfolder is never adopted"
    );
    assert_eq!(folder_name(&env, a), "Warmup");
    assert_eq!(folder_name(&env, b), "Playlist B");
    // A second run changes nothing.
    let again = env.service.reconcile_source_folders().unwrap();
    assert!(again.adopted.is_empty());
}

#[tokio::test]
async fn f3a_rename_checks_refuse_source_collisions_reserved_names_and_soft_deleted_sources() {
    let env = Env::new();
    let a = env.source("Playlist A").await;
    let b = env.source("Playlist B").await;
    let gone = env.source("Old Set").await;
    env.sources.delete_source(gone).unwrap();
    let check = |old: &str, new: &str| {
        env.sources
            .validate_dest_folder_rename(&DestFolderRenameRequest {
                old_name: old.to_string(),
                new_name: new.to_string(),
            })
            .unwrap()
    };
    assert!(matches!(
        check("Playlist A", "playlist b"),
        DestFolderRenameCheck::Refused(DestFolderRenameRefusal::CollidesWithSource {
            soft_deleted: false,
            ..
        })
    ));
    assert!(matches!(
        check("Crate New", "OLD SET"),
        DestFolderRenameCheck::Refused(DestFolderRenameRefusal::CollidesWithSource {
            soft_deleted: true,
            ..
        })
    ));
    for reserved in ["Unsorted", "unsorted", "2026-03"] {
        assert!(matches!(
            check("Playlist A", reserved),
            DestFolderRenameCheck::Refused(DestFolderRenameRefusal::Reserved { .. })
        ));
    }
    assert!(matches!(
        check("Playlist A", "  "),
        DestFolderRenameCheck::Refused(DestFolderRenameRefusal::Invalid { .. })
    ));
    assert!(matches!(
        check("Playlist A", "A: B"),
        DestFolderRenameCheck::Refused(DestFolderRenameRefusal::Invalid { .. })
    ));
    assert_eq!(
        check("Playlist A", "Warmup"),
        DestFolderRenameCheck::Allowed
    );
    assert_eq!(
        check("Crate New", "Crate Newer"),
        DestFolderRenameCheck::Allowed
    );

    // The observer path refuses the same collision and leaves both sources as they were.
    assert!(env
        .sources
        .update_source_folder_name("Playlist A", "Playlist B")
        .is_err());
    assert_eq!(folder_name(&env, a), "Playlist A");
    assert_eq!(folder_name(&env, b), "Playlist B");
    // Subfolder and share root renames never reach a source.
    let mut nested = folder_change("Playlist A/Sub", "Playlist A/Other");
    nested.folder_renames.push(FolderRename {
        root_key: "share".to_string(),
        old_rel_path: "Playlist A".to_string(),
        new_rel_path: "Elsewhere".to_string(),
    });
    let applied = env.service.handle_library_change(&nested).unwrap();
    assert!(applied.updated_sources.is_empty());
    assert_eq!(folder_name(&env, a), "Playlist A");
}

#[tokio::test]
async fn f3b_a_case_only_rename_keeps_deliveries_in_the_users_folder() {
    let env = Env::new();
    let a = env.source("Playlist A").await;
    let one = env.song("yt1", "Burial", "Archangel", &[a]);
    env.deliver_new(&one, "Archangel.flac", &audio(1, 8196))
        .await;
    assert_eq!(app_rename_folder(&env, "Playlist A", "playlist a"), vec![a]);
    assert_eq!(folder_name(&env, a), "playlist a");
    let two = env.song("yt2", "Burial", "Near Dark", &[a]);
    env.deliver_new(&two, "Near Dark.flac", &audio(2, 8100))
        .await;
    let mut top = env.names_in(&env.dest);
    top.retain(|name| !name.starts_with('.'));
    assert_eq!(top, vec!["playlist a"]);
    assert_eq!(
        env.names_in(&env.dest.join("playlist a")),
        vec!["Burial - Archangel.flac", "Burial - Near Dark.flac"]
    );
}

#[tokio::test]
async fn f3c_a_rename_of_the_target_folder_mid_copy_fails_the_batch_and_the_next_batch_delivers() {
    let env = Env::new();
    let a = env.source("Playlist A").await;
    let song = env.song("yt1", "Burial", "Archangel", &[a]);
    fs::create_dir_all(env.dest.join("Playlist A")).unwrap();
    fs::write(env.dest.join("Playlist A/older.flac"), audio(7, 500)).unwrap();
    let staged = env.stage("Archangel.flac", &audio(1, 8196));
    env.mark_downloaded(&song, &staged);
    let dest = env.dest.clone();
    env.faults
        .before_call(PlacementStep::RenameExclusive, 1, move |_target: &Path| {
            fs::rename(dest.join("Playlist A"), dest.join("Warmup")).unwrap();
        });
    let outcome = env.deliver().await;
    assert!(matches!(
        outcome.items[0].outcome,
        DeliveryOutcome::Failed { .. }
    ));
    assert_eq!(fs::read(&staged).unwrap(), audio(1, 8196));
    assert_eq!(
        fs::read(env.dest.join("Warmup/older.flac")).unwrap(),
        audio(7, 500)
    );
    assert_eq!(env.song_record(&song).status, SongStatus::Downloaded);

    // The rename reaches the engine through the observer; the next batch sweeps any temp file
    // and delivers into the renamed folder.
    env.library
        .rewrite_path_prefix(
            env.dest.join("Playlist A").to_str().unwrap(),
            env.dest.join("Warmup").to_str().unwrap(),
        )
        .unwrap();
    env.service
        .handle_library_change(&folder_change("Playlist A", "Warmup"))
        .unwrap();
    let outcome = env.deliver().await;
    assert_eq!(
        outcome.items[0].outcome,
        DeliveryOutcome::Placed {
            path: env.dest.join("Warmup/Burial - Archangel.flac")
        }
    );
    assert_eq!(
        env.names_in(&env.dest.join("Warmup")),
        vec!["Burial - Archangel.flac", "older.flac"]
    );
    assert!(!env.dest.join("Playlist A").exists());
}

// ---------------------------------------------------------------------------
// F4: temp folder location
// ---------------------------------------------------------------------------

/// The app's temp folder at the volume mount point, outside the dest root.
fn desktop_temp_dir(env: &Env) -> PathBuf {
    env.dest
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join(DESKTOP_TEMP_DIR_NAME)
}

#[tokio::test]
async fn f4a_the_desktop_temp_dir_is_outside_the_dest_root_and_never_uses_the_delivery_prefix() {
    let env = Env::new();
    let temp = desktop_temp_dir(&env);
    assert!(!temp.starts_with(&env.dest));
    assert!(!DESKTOP_TEMP_DIR_NAME.starts_with(".soulsync.tmp."));
    assert!(!temp.starts_with(&env.staging));
}

#[tokio::test]
async fn f4b_the_sweep_deletes_temp_files_only_inside_the_dest_root() {
    let env = Env::new();
    let temp = desktop_temp_dir(&env);
    fs::create_dir_all(&temp).unwrap();
    fs::write(temp.join("fill-abc.flac"), b"clone").unwrap();
    fs::write(temp.join(".soulsync.tmp.inprogress"), b"clone").unwrap();
    let playlist = env.dest.join("Playlist A");
    fs::create_dir_all(&playlist).unwrap();
    fs::write(playlist.join(".soulsync.tmp.desktop-write"), b"x").unwrap();
    fs::write(playlist.join(".soulsync-desktop.tmp.x"), b"x").unwrap();
    env.deliver().await;
    assert!(temp.join("fill-abc.flac").exists());
    assert!(temp.join(".soulsync.tmp.inprogress").exists());
    assert!(!playlist.join(".soulsync.tmp.desktop-write").exists());
    assert!(playlist.join(".soulsync-desktop.tmp.x").exists());
}

#[tokio::test]
async fn f4c_delivery_never_deletes_or_copies_a_desktop_clone_in_staging_or_an_album_folder() {
    let env = Env::new();
    let albums = env.source_with_mode("Albums", SearchMode::Album).await;
    let album = env.song_with_mode("al1", "Burial", "Untrue", SearchMode::Album, &[albums]);
    let clone = env
        .staging
        .join(DESKTOP_TEMP_DIR_NAME)
        .join("fill-abc.flac");
    fs::create_dir_all(clone.parent().unwrap()).unwrap();
    fs::write(&clone, b"clone").unwrap();
    env.stage("Untrue_FLAC/01 - Archangel.flac", &audio(1, 8196));
    env.stage("Untrue_FLAC/.soulsync-desktop.tmp.x", b"half written");
    env.mark_album_downloaded(&album, &env.staging.join("Untrue_FLAC"));
    env.deliver().await;
    assert_eq!(fs::read(&clone).unwrap(), b"clone");
    let delivered = env.dest.join("Albums/Burial - Untrue");
    assert_eq!(env.names_in(&delivered), vec!["01 - Archangel.flac"]);
}
