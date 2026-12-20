//! Tests for the Phase 5 `SongLifecycle` operations: album file transitions, delivery
//! commits keyed by file ID, fan-out, delivered-membership reads, startup recovery, and
//! `pipeline_runs` rows.
//!
//! The seam is `SongLifecycle` and `SongStore` on a temp `AppDb`. Song rows are created and moved
//! only through those two types, so this file holds no SQL on the song tables
//! (`CODING_STANDARDS.md` rule 1). Library rows (`files`, `tags`, `file_tags`) and `sources` are
//! seeded with SQL because they belong to other modules.

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use rusqlite::{params, OptionalExtension};
use soulsync_core::app_db::{AppDb, AppDbError};
use soulsync_core::app_paths::DestRootPath;
use soulsync_core::core_migrations;
use soulsync_core::dest_sentinel::SentinelUuid;
use soulsync_core::library_db::SeenFile;
use soulsync_core::settings::SettingsStore;
use soulsync_core::track_id::{compute_folder_id, compute_track_id};

use crate::clock::FakeClock;
use crate::migrations::sync_migrations;
use crate::pipeline::{HeadlineLevel, PipelineRunOutcome, PipelineRunStatus, RunTrigger};
use crate::slskd::{PeerUsername, RemotePath};
use crate::status::EngineRunCounts;

use super::*;

const DEST: &str = "/music/dest";

struct Env {
    db: Arc<AppDb>,
    store: SongStore,
    lifecycle: SongLifecycle,
}

fn env_in_memory() -> Env {
    let db =
        Arc::new(AppDb::open_in_memory(&[core_migrations(), sync_migrations()]).expect("open db"));
    env_on(db)
}

fn env_on(db: Arc<AppDb>) -> Env {
    let store = SongStore::new(Arc::clone(&db));
    let lifecycle = SongLifecycle::new(store.clone());
    Env {
        db,
        store,
        lifecycle,
    }
}

/// An in-memory env whose lifecycle stamps times from a [`FakeClock`] that starts at
/// 2026-12-19 13:00:00 UTC.
fn env_with_clock() -> (Env, FakeClock) {
    let clock = FakeClock::new(Utc.with_ymd_and_hms(2026, 12, 19, 13, 0, 0).unwrap());
    let db =
        Arc::new(AppDb::open_in_memory(&[core_migrations(), sync_migrations()]).expect("open db"));
    let store = SongStore::new(Arc::clone(&db));
    let lifecycle = SongLifecycle::with_clock(store.clone(), Arc::new(clock.clone()));
    (
        Env {
            db,
            store,
            lifecycle,
        },
        clock,
    )
}

fn seed_source(db: &AppDb, id: i64, folder: &str, enabled: bool) -> SourcePk {
    db.transaction(|tx| {
        tx.execute(
            "INSERT INTO sources (id, type, name, folder_name, folder_key, config_json, enabled, date_added)
             VALUES (?1, 'textfile', ?2, ?2, ?3, '{}', ?4, '2026-12-07T00:00:00Z')",
            params![id, folder, folder.to_ascii_lowercase(), i64::from(enabled)],
        )?;
        Ok::<_, AppDbError>(())
    })
    .expect("seed source");
    SourcePk::new(id).expect("source pk")
}

fn seen(abs_path: &str, inode: u64, size: u64) -> SeenFile {
    SeenFile {
        abs_path: abs_path.to_string(),
        inode,
        size_bytes: size,
        mtime_ns: 1,
    }
}

fn add_song(env: &Env, id: &str, mode: SearchMode, sources: &[SourcePk]) -> SongId {
    let sid = SongId::new(id).expect("song id");
    for src in sources {
        env.store
            .add_songs(
                &[NewSong {
                    source_id: sid.clone(),
                    source_type: SourceType::Textfile,
                    search_mode: mode,
                    raw_title: format!("Artist - {id}"),
                    artist: "Artist".to_string(),
                    title: id.to_string(),
                    version: None,
                    source_table_id: Some(*src),
                }],
                Some(*src),
            )
            .expect("add song");
    }
    sid
}

fn selection(file: &str, format: &str) -> QueueTrackSelection {
    QueueTrackSelection {
        username: PeerUsername::new("peer").expect("peer"),
        filename: RemotePath::new(file).expect("remote path"),
        size: std::num::NonZeroU64::new(1_000).expect("size"),
        format: Some(format.to_string()),
        bitrate: Some(320),
    }
}

/// A track song moved through the lifecycle to `Downloaded`.
fn downloaded_track(env: &Env, id: &str, sources: &[SourcePk]) -> SongId {
    let sid = add_song(env, id, SearchMode::Track, sources);
    env.lifecycle.begin_search(&sid).expect("begin search");
    env.lifecycle
        .mark_queued_from_search(&sid, &selection("@@peer\\Music\\track.mp3", "mp3"))
        .expect("queue");
    env.lifecycle
        .mark_downloaded(&sid, Some("/staging/track.mp3"))
        .expect("downloaded");
    sid
}

fn album_files(names: &[&str]) -> Vec<NewAlbumFile> {
    names
        .iter()
        .map(|name| NewAlbumFile {
            filename: RemotePath::new(format!("@@peer\\Album\\{name}")).expect("remote path"),
            size: NonZeroU64::new(1000).expect("size"),
            extension: "flac".to_string(),
        })
        .collect()
}

/// An album song moved through the lifecycle to `Downloading` with two `album_files` rows.
fn downloading_album(env: &Env, id: &str, sources: &[SourcePk]) -> SongId {
    let sid = add_song(env, id, SearchMode::Album, sources);
    env.lifecycle.begin_search(&sid).expect("begin search");
    env.lifecycle
        .mark_downloading_album_from_search(
            &sid,
            &PeerUsername::new("peer").expect("peer"),
            &album_files(&["01.flac", "02.flac"]),
        )
        .expect("downloading");
    sid
}

fn downloaded_album(env: &Env, id: &str, sources: &[SourcePk]) -> SongId {
    let sid = downloading_album(env, id, sources);
    for row in env.store.get_album_files(&sid).expect("album files") {
        env.lifecycle
            .mark_album_file_downloaded(row.id, Some("/staging/Album/file.flac"))
            .expect("file downloaded");
    }
    env.lifecycle
        .mark_downloaded(&sid, Some("/staging/Album"))
        .expect("album downloaded");
    sid
}

fn first_delivery(sid: &SongId, placements: Vec<TrackPlacement>) -> TrackDeliveryCommit {
    TrackDeliveryCommit {
        song_id: sid.clone(),
        kind: TrackDeliveryKind::First,
        mirror_path: placements[0].delivered_path.clone(),
        placements,
    }
}

fn placement(src: SourcePk, rel: &str, inode: u64, size: u64) -> TrackPlacement {
    TrackPlacement {
        source_pk: src,
        delivered_path: rel.to_string(),
        file: seen(&format!("{DEST}/{rel}"), inode, size),
        delivered_size: size,
    }
}

fn membership(env: &Env, sid: &SongId, src: SourcePk) -> SongMembership {
    env.store
        .get_memberships(sid)
        .expect("memberships")
        .into_iter()
        .find(|m| m.source_pk == src)
        .expect("membership present")
}

fn files_row_at(db: &AppDb, abs_path: &str) -> Option<i64> {
    db.read(|conn| {
        conn.query_row(
            "SELECT file_id FROM files WHERE abs_path = ?1",
            [abs_path],
            |row| row.get(0),
        )
        .optional()
        .map_err(AppDbError::from)
    })
    .expect("read files")
}

fn file_count(db: &AppDb) -> i64 {
    db.read(|conn| {
        conn.query_row("SELECT COUNT(*) FROM files", [], |row| row.get(0))
            .map_err(AppDbError::from)
    })
    .expect("count files")
}

fn tag_file(db: &AppDb, file_id: i64, tag: &str) {
    db.transaction(|tx| {
        tx.execute(
            "INSERT OR IGNORE INTO tags (name, name_key, created_at) VALUES (?1, ?1, '2026-12-07T00:00:00Z')",
            [tag],
        )?;
        tx.execute(
            "INSERT INTO file_tags (file_id, tag_id, added_at)
             SELECT ?1, tag_id, '2026-12-07T00:00:00Z' FROM tags WHERE name_key = ?2",
            params![file_id, tag],
        )?;
        Ok::<_, AppDbError>(())
    })
    .expect("tag file");
}

fn tags_of(db: &AppDb, file_id: i64) -> Vec<String> {
    db.read(|conn| {
        let mut stmt = conn.prepare(
            "SELECT t.name FROM file_tags ft JOIN tags t ON t.tag_id = ft.tag_id
             WHERE ft.file_id = ?1 ORDER BY t.name",
        )?;
        let rows = stmt
            .query_map([file_id], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        Ok::<_, AppDbError>(rows)
    })
    .expect("read tags")
}

fn status_of(env: &Env, sid: &SongId) -> SongStatus {
    env.store
        .get_song(sid)
        .expect("get song")
        .expect("song present")
        .status
}

// ---------------------------------------------------------------------------
// Album file transitions
// ---------------------------------------------------------------------------

#[test]
fn album_file_transitions_allow_only_listed_source_states_and_change_nothing_otherwise() {
    for from in AlbumFileStatus::ALL {
        for to in AlbumFileStatus::ALL {
            let env = env_in_memory();
            let src = seed_source(&env.db, 1, "Albums", true);
            let sid = downloading_album(&env, "dc:album1", &[src]);
            let id = env.store.get_album_files(&sid).expect("rows")[0].id;
            match from {
                AlbumFileStatus::Queued => {}
                AlbumFileStatus::Downloaded => env
                    .lifecycle
                    .mark_album_file_downloaded(id, Some("/staging/Album/01.flac"))
                    .expect("seed downloaded"),
                AlbumFileStatus::Failed => env
                    .lifecycle
                    .mark_album_file_failed(id)
                    .expect("seed failed"),
            }
            let before = env.store.get_album_files(&sid).expect("before");
            let result = match to {
                AlbumFileStatus::Downloaded => env.lifecycle.mark_album_file_downloaded(id, None),
                AlbumFileStatus::Failed => env.lifecycle.mark_album_file_failed(id),
                AlbumFileStatus::Queued => env.lifecycle.retry_album_file(id).map(|_| ()),
            };
            let after = env.store.get_album_files(&sid).expect("after");
            if is_allowed_album_file_transition(from, to) {
                result.unwrap_or_else(|err| panic!("{from} -> {to} refused: {err}"));
                let row = after.iter().find(|r| r.id == id).expect("row");
                assert_eq!(row.status, to);
            } else {
                assert!(
                    matches!(
                        result,
                        Err(SongError::InvalidAlbumFileTransition { from: f, to: t, .. })
                            if f == from && t == to
                    ),
                    "{from} -> {to} must be refused, got {result:?}"
                );
                assert_eq!(before, after, "{from} -> {to} changed rows");
            }
        }
    }
    assert!(!is_allowed_album_file_transition(
        AlbumFileStatus::Failed,
        AlbumFileStatus::Downloaded
    ));
    assert!(!is_allowed_album_file_transition(
        AlbumFileStatus::Downloaded,
        AlbumFileStatus::Queued
    ));
}

#[test]
fn album_file_downloaded_retry_keeps_first_timestamp_and_fills_missing_local_path() {
    let env = env_in_memory();
    let src = seed_source(&env.db, 1, "Albums", true);
    let sid = downloading_album(&env, "dc:album1", &[src]);
    let id = env.store.get_album_files(&sid).expect("rows")[0].id;

    // slskd finished the file but the staging index had not found it yet.
    env.lifecycle
        .mark_album_file_downloaded(id, None)
        .expect("first call");
    let first = env.store.get_album_files(&sid).expect("rows")[0].clone();
    assert_eq!(first.local_path, None);
    let first_date = first.date_downloaded.clone().expect("date set");

    env.lifecycle
        .mark_album_file_downloaded(id, Some("/staging/Album/01.flac"))
        .expect("recovery fills path");
    env.lifecycle
        .mark_album_file_downloaded(id, None)
        .expect("retry keeps path");
    let row = env.store.get_album_files(&sid).expect("rows")[0].clone();
    assert_eq!(row.status, AlbumFileStatus::Downloaded);
    assert_eq!(row.local_path.as_deref(), Some("/staging/Album/01.flac"));
    assert_eq!(row.date_downloaded.as_deref(), Some(first_date.as_str()));

    env.lifecycle
        .mark_album_file_failed(env.store.get_album_files(&sid).expect("rows")[1].id)
        .expect("fail second");
    assert!(env.store.any_album_files_failed(&sid).expect("any failed"));
    assert!(matches!(
        env.lifecycle
            .mark_album_file_downloaded(AlbumFileId::new(9999).expect("id"), None),
        Err(SongError::AlbumFileNotFound(_))
    ));
}

fn album_file(env: &Env, sid: &SongId, id: AlbumFileId) -> AlbumFileRecord {
    env.store
        .get_album_files(sid)
        .expect("album files")
        .into_iter()
        .find(|row| row.id == id)
        .expect("album file present")
}

#[test]
fn a_failed_album_file_records_its_failure_time_and_a_repeated_call_keeps_it() {
    let (env, clock) = env_with_clock();
    let src = seed_source(&env.db, 1, "Albums", true);
    let sid = downloading_album(&env, "dc:album1", &[src]);
    let id = env.store.get_album_files(&sid).expect("rows")[0].id;
    assert_eq!(album_file(&env, &sid, id).date_failed, None);

    clock.advance(Duration::from_secs(21 * 60 + 35));
    env.lifecycle.mark_album_file_failed(id).expect("fail");
    clock.advance(Duration::from_secs(10));
    env.lifecycle.mark_album_file_failed(id).expect("repeat");

    let row = album_file(&env, &sid, id);
    assert_eq!(row.status, AlbumFileStatus::Failed);
    assert_eq!(row.date_failed.as_deref(), Some("2026-12-19T13:21:35Z"));
    assert_eq!(row.retry_count, 0);
}

#[test]
fn an_album_file_retry_requeues_the_file_counts_it_and_clears_the_failure_time() {
    let (env, clock) = env_with_clock();
    let src = seed_source(&env.db, 1, "Albums", true);
    let sid = downloading_album(&env, "dc:album1", &[src]);
    let id = env.store.get_album_files(&sid).expect("rows")[0].id;
    let before = album_file(&env, &sid, id);
    env.lifecycle.mark_album_file_failed(id).expect("fail");

    clock.advance(Duration::from_secs(60 * 60));
    assert_eq!(env.lifecycle.retry_album_file(id).expect("retry"), 1);

    let row = album_file(&env, &sid, id);
    assert_eq!(row.status, AlbumFileStatus::Queued);
    assert_eq!(row.retry_count, 1);
    assert_eq!(row.date_failed, None);
    assert_eq!(row.date_queued, "2026-12-19T14:00:00Z");
    assert_eq!(
        (&row.slsk_username, &row.filename, row.size),
        (&before.slsk_username, &before.filename, before.size)
    );
    assert_eq!(status_of(&env, &sid), SongStatus::Downloading);

    // The requeued file can fail again, and its next failure time is recorded.
    clock.advance(Duration::from_secs(5 * 60));
    env.lifecycle
        .mark_album_file_failed(id)
        .expect("fail again");
    let row = album_file(&env, &sid, id);
    assert_eq!(row.date_failed.as_deref(), Some("2026-12-19T14:05:00Z"));
    assert_eq!(row.retry_count, 1);
}

#[test]
fn a_refused_album_file_retry_counts_it_and_records_a_new_failure_time() {
    let (env, clock) = env_with_clock();
    let src = seed_source(&env.db, 1, "Albums", true);
    let sid = downloading_album(&env, "dc:album1", &[src]);
    let id = env.store.get_album_files(&sid).expect("rows")[0].id;
    let queued_at = album_file(&env, &sid, id).date_queued;
    env.lifecycle.mark_album_file_failed(id).expect("fail");

    clock.advance(Duration::from_secs(60 * 60));
    assert_eq!(
        env.lifecycle
            .refuse_album_file_retry(id)
            .expect("refused retry"),
        1
    );

    let row = album_file(&env, &sid, id);
    assert_eq!(row.status, AlbumFileStatus::Failed);
    assert_eq!(row.retry_count, 1);
    assert_eq!(row.date_failed.as_deref(), Some("2026-12-19T14:00:00Z"));
    assert_eq!(row.date_queued, queued_at);

    // A file that is not failed has no retry to refuse.
    let queued = env.store.get_album_files(&sid).expect("rows")[1].id;
    let before = env.store.get_album_files(&sid).expect("before");
    assert!(matches!(
        env.lifecycle.refuse_album_file_retry(queued),
        Err(SongError::InvalidAlbumFileTransition {
            from: AlbumFileStatus::Queued,
            ..
        })
    ));
    assert_eq!(env.store.get_album_files(&sid).expect("after"), before);
}

#[test]
fn an_album_file_gets_no_fourth_retry_of_either_kind() {
    let (env, clock) = env_with_clock();
    let src = seed_source(&env.db, 1, "Albums", true);
    let sid = downloading_album(&env, "dc:album1", &[src]);
    let id = env.store.get_album_files(&sid).expect("rows")[0].id;
    let hour = Duration::from_secs(60 * 60);

    env.lifecycle.mark_album_file_failed(id).expect("fail");
    clock.advance(hour);
    assert_eq!(env.lifecycle.retry_album_file(id).expect("retry 1"), 1);
    env.lifecycle.mark_album_file_failed(id).expect("fail");
    clock.advance(hour);
    assert_eq!(
        env.lifecycle
            .refuse_album_file_retry(id)
            .expect("refused retry 2"),
        2
    );
    clock.advance(hour);
    assert_eq!(env.lifecycle.retry_album_file(id).expect("retry 3"), 3);
    env.lifecycle.mark_album_file_failed(id).expect("fail");
    assert_eq!(
        album_file(&env, &sid, id).retry(),
        Some(AlbumFileRetry::UsedUp)
    );

    clock.advance(hour);
    let before = env.store.get_album_files(&sid).expect("before");
    assert!(matches!(
        env.lifecycle.retry_album_file(id),
        Err(SongError::AlbumFileRetriesUsedUp(refused)) if refused == id
    ));
    assert!(matches!(
        env.lifecycle.refuse_album_file_retry(id),
        Err(SongError::AlbumFileRetriesUsedUp(refused)) if refused == id
    ));
    assert_eq!(env.store.get_album_files(&sid).expect("after"), before);
}

#[test]
fn a_manual_folder_enqueue_starts_the_album_file_retries_again() {
    let (env, clock) = env_with_clock();
    let src = seed_source(&env.db, 1, "Albums", true);
    let sid = downloading_album(&env, "dc:album1", &[src]);
    let id = env.store.get_album_files(&sid).expect("rows")[0].id;
    env.lifecycle.mark_album_file_failed(id).expect("fail");
    clock.advance(Duration::from_secs(60 * 60));
    env.lifecycle.retry_album_file(id).expect("retry");
    env.lifecycle
        .mark_album_file_failed(id)
        .expect("fail again");

    env.lifecycle
        .enqueue_manual_folder(
            &sid,
            &ManualEnqueueFolder {
                username: PeerUsername::new("other").expect("peer"),
                files: album_files(&["01.flac", "02.flac", "03.flac"]),
            },
        )
        .expect("manual folder enqueue");

    let rows = env.store.get_album_files(&sid).expect("rows");
    assert_eq!(rows.len(), 3);
    for row in rows {
        assert_eq!(row.status, AlbumFileStatus::Queued);
        assert_eq!((row.retry_count, row.date_failed), (0, None));
    }
}

#[test]
fn the_generic_album_file_transition_refuses_queued_as_a_target() {
    let env = env_in_memory();
    let src = seed_source(&env.db, 1, "Albums", true);
    let sid = downloading_album(&env, "dc:album1", &[src]);
    let id = env.store.get_album_files(&sid).expect("rows")[0].id;
    env.lifecycle.mark_album_file_failed(id).expect("fail");
    let before = env.store.get_album_files(&sid).expect("before");

    assert!(matches!(
        env.store.transition_album_file_status(
            id,
            AlbumFileStatus::Queued,
            None,
            None,
            "2026-12-19T14:00:00Z",
        ),
        Err(SongError::InvalidInput(_))
    ));
    assert_eq!(env.store.get_album_files(&sid).expect("after"), before);
}

#[test]
fn set_and_replace_album_files_check_song_state_and_retry_without_change() {
    let env = env_in_memory();
    let src = seed_source(&env.db, 1, "Albums", true);
    let peer = PeerUsername::new("peer").expect("peer");
    let other_peer = PeerUsername::new("other").expect("peer");

    // A `New` album song may not get album files.
    let new_album = add_song(&env, "dc:new", SearchMode::Album, &[src]);
    assert!(matches!(
        env.lifecycle
            .set_album_files(&new_album, &peer, &album_files(&["01.flac"])),
        Err(SongError::WrongSongStatus {
            status: SongStatus::New,
            ..
        })
    ));
    assert!(env
        .store
        .get_album_files(&new_album)
        .expect("rows")
        .is_empty());

    // A track song may not get album files.
    let track = downloaded_track(&env, "tf:track", &[src]);
    assert!(matches!(
        env.lifecycle
            .replace_album_files(&track, &peer, &album_files(&["01.flac"])),
        Err(SongError::SearchModeMismatch { .. })
    ));

    // `Downloading` with the same rows: a retry inserts nothing.
    let sid = downloading_album(&env, "dc:album1", &[src]);
    assert_eq!(
        env.lifecycle
            .set_album_files(&sid, &peer, &album_files(&["01.flac", "02.flac"]))
            .expect("retry"),
        0
    );
    assert!(matches!(
        env.lifecycle
            .set_album_files(&sid, &other_peer, &album_files(&["01.flac"])),
        Err(SongError::AlbumFilesAlreadySet(_))
    ));
    assert_eq!(env.store.get_album_files(&sid).expect("rows").len(), 2);

    // Replace with another folder, then a retry keeps the progress made since.
    assert_eq!(
        env.lifecycle
            .replace_album_files(&sid, &other_peer, &album_files(&["A.flac"]))
            .expect("replace"),
        1
    );
    let id = env.store.get_album_files(&sid).expect("rows")[0].id;
    env.lifecycle
        .mark_album_file_downloaded(id, Some("/staging/A.flac"))
        .expect("downloaded");
    assert_eq!(
        env.lifecycle
            .replace_album_files(&sid, &other_peer, &album_files(&["A.flac"]))
            .expect("retry replace"),
        0
    );
    let rows = env.store.get_album_files(&sid).expect("rows");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, AlbumFileStatus::Downloaded);
    assert!(matches!(
        env.lifecycle.replace_album_files(&sid, &other_peer, &[]),
        Err(SongError::InvalidInput(_))
    ));
}

// ---------------------------------------------------------------------------
// Track delivery commits
// ---------------------------------------------------------------------------

#[test]
fn first_track_delivery_registers_file_and_record_in_one_transaction_and_retries_as_no_op() {
    let env = env_in_memory();
    let a = seed_source(&env.db, 1, "Warmup", true);
    let b = seed_source(&env.db, 2, "Peak", true);
    let sid = downloaded_track(&env, "tf:track1", &[a, b]);

    let commit = first_delivery(
        &sid,
        vec![
            placement(a, "Warmup/Artist - Track.mp3", 10, 5_000),
            placement(b, "Peak/Artist - Track.mp3", 11, 5_000),
        ],
    );
    let done = env
        .lifecycle
        .commit_track_delivery(&commit)
        .expect("commit");
    assert!(!done.already_committed);
    assert_eq!(done.placements.len(), 2);
    assert_eq!(done.replaced_file_records_left, None);

    for (src, rel, committed) in [
        (a, "Warmup/Artist - Track.mp3", &done.placements[0]),
        (b, "Peak/Artist - Track.mp3", &done.placements[1]),
    ] {
        let file_id = files_row_at(&env.db, &format!("{DEST}/{rel}")).expect("registered");
        assert_eq!(committed.file_id.get(), file_id);
        let m = membership(&env, &sid, src);
        assert_eq!(m.status, MembershipStatus::Delivered);
        assert_eq!(m.delivered_file_id, Some(committed.file_id));
        assert_eq!(m.delivered_size, Some(5_000));
        assert_eq!(m.delivered_path.as_deref(), Some(rel));
    }
    let song = env.store.get_song(&sid).expect("song").expect("present");
    assert_eq!(song.status, SongStatus::Delivered);
    assert_eq!(
        song.delivered_path.as_deref(),
        Some("Warmup/Artist - Track.mp3")
    );
    assert!(song.date_delivered.is_some());

    // A crash after the commit and before deleting the staging file: the same call again.
    let files_before = file_count(&env.db);
    let again = env.lifecycle.commit_track_delivery(&commit).expect("retry");
    assert!(again.already_committed);
    assert_eq!(again.placements, done.placements);
    assert_eq!(file_count(&env.db), files_before);
    assert_eq!(
        env.store.get_song(&sid).expect("song").expect("present"),
        song
    );

    // A different delivery for a delivered song is a wrong source state, not a retry.
    let other = first_delivery(&sid, vec![placement(a, "Warmup/Other.mp3", 12, 5_000)]);
    assert!(matches!(
        env.lifecycle.commit_track_delivery(&other),
        Err(SongError::InvalidTransition {
            from: SongStatus::Delivered,
            ..
        })
    ));
    assert_eq!(
        files_row_at(&env.db, &format!("{DEST}/Warmup/Other.mp3")),
        None
    );
}

#[test]
fn track_delivery_from_wrong_song_state_is_refused_before_any_registration() {
    let env = env_in_memory();
    let src = seed_source(&env.db, 1, "Warmup", true);
    let sid = add_song(&env, "tf:queued", SearchMode::Track, &[src]);
    env.lifecycle.begin_search(&sid).expect("begin");
    env.lifecycle
        .mark_queued_from_search(&sid, &selection("@@peer\\a.mp3", "mp3"))
        .expect("queued");

    let commit = first_delivery(&sid, vec![placement(src, "Warmup/a.mp3", 1, 10)]);
    assert!(matches!(
        env.lifecycle.commit_track_delivery(&commit),
        Err(SongError::InvalidTransition {
            from: SongStatus::Queued,
            to: SongStatus::Delivered,
            ..
        })
    ));
    assert_eq!(file_count(&env.db), 0);
    assert_eq!(
        membership(&env, &sid, src).status,
        MembershipStatus::Pending
    );

    // An upgrade commit needs `Upgraded`, so a `Downloaded` song refuses it too.
    let downloaded = downloaded_track(&env, "tf:dl", &[src]);
    let upgrade = TrackDeliveryCommit {
        kind: TrackDeliveryKind::Upgrade {
            replaced_file_id: None,
        },
        ..first_delivery(&downloaded, vec![placement(src, "Warmup/dl.flac", 2, 10)])
    };
    assert!(matches!(
        env.lifecycle.commit_track_delivery(&upgrade),
        Err(SongError::InvalidTransition {
            from: SongStatus::Downloaded,
            ..
        })
    ));
    assert_eq!(file_count(&env.db), 0);
}

#[test]
fn track_delivery_rolls_back_registration_and_records_when_a_later_membership_refuses() {
    // File-backed WAL database: the rollback must hold for the separate read connection too.
    let tmp = tempfile::tempdir().expect("tempdir");
    let db = Arc::new(
        AppDb::open(
            &tmp.path().join("app.db"),
            &[core_migrations(), sync_migrations()],
        )
        .expect("open file db"),
    );
    let env = env_on(db);
    let a = seed_source(&env.db, 1, "Warmup", true);
    let b = seed_source(&env.db, 2, "Peak", true);
    let sid = downloaded_track(&env, "tf:track1", &[a, b]);
    // Membership b was removed by the user: `Failed -> Delivered` is not allowed.
    env.lifecycle
        .set_membership_status(&sid, b, MembershipStatus::Failed, None)
        .expect("fail b");

    let commit = first_delivery(
        &sid,
        vec![
            placement(a, "Warmup/T.mp3", 10, 5_000),
            placement(b, "Peak/T.mp3", 11, 5_000),
        ],
    );
    assert!(matches!(
        env.lifecycle.commit_track_delivery(&commit),
        Err(SongError::InvalidMembershipTransition {
            from: MembershipStatus::Failed,
            ..
        })
    ));
    assert_eq!(
        file_count(&env.db),
        0,
        "registration of the first file rolled back"
    );
    assert_eq!(membership(&env, &sid, a).status, MembershipStatus::Pending);
    assert_eq!(membership(&env, &sid, a).delivered_file_id, None);
    assert_eq!(status_of(&env, &sid), SongStatus::Downloaded);
}

#[test]
fn track_delivery_validates_input_before_opening_a_transaction() {
    let env = env_in_memory();
    let src = seed_source(&env.db, 1, "Warmup", true);
    let sid = downloaded_track(&env, "tf:track1", &[src]);
    for commit in [
        first_delivery(&sid, vec![placement(src, "Warmup/a.mp3", 1, 1)]).with_placements(vec![]),
        first_delivery(
            &sid,
            vec![
                placement(src, "Warmup/a.mp3", 1, 1),
                placement(src, "Warmup/b.mp3", 2, 1),
            ],
        ),
        first_delivery(&sid, vec![placement(src, " ", 1, 1)]),
    ] {
        assert!(
            matches!(
                env.lifecycle.commit_track_delivery(&commit),
                Err(SongError::InvalidInput(_))
            ),
            "{commit:?}"
        );
    }
    let relative = first_delivery(
        &sid,
        vec![TrackPlacement {
            source_pk: src,
            delivered_path: "Warmup/a.mp3".to_string(),
            file: seen("relative/a.mp3", 1, 1),
            delivered_size: 1,
        }],
    );
    assert!(matches!(
        env.lifecycle.commit_track_delivery(&relative),
        Err(SongError::Library(_))
    ));
    assert_eq!(status_of(&env, &sid), SongStatus::Downloaded);
    assert_eq!(file_count(&env.db), 0);
}

trait WithPlacements {
    fn with_placements(self, placements: Vec<TrackPlacement>) -> Self;
}

impl WithPlacements for TrackDeliveryCommit {
    fn with_placements(mut self, placements: Vec<TrackPlacement>) -> Self {
        self.placements = placements;
        self
    }
}

/// Deliver an MP3 for `sid` into `rel` and move the song to `Upgraded`.
fn delivered_then_upgraded(env: &Env, sid: &SongId, src: SourcePk, rel: &str) -> LibraryFileId {
    let done = env
        .lifecycle
        .commit_track_delivery(&first_delivery(sid, vec![placement(src, rel, 100, 4_000)]))
        .expect("deliver mp3");
    env.lifecycle
        .queue_upgrade(sid, &selection("@@peer\\Music\\track.flac", "flac"))
        .expect("queue upgrade");
    env.lifecycle
        .mark_upgraded(sid, Some("/staging/track.flac"))
        .expect("upgraded");
    done.placements[0].file_id
}

#[test]
fn upgrade_copies_custom_tags_in_both_placements_and_counts_records_left_on_the_old_file() {
    // Case 1: the FLAC goes beside the MP3 under the dest root. Case 2: the MP3 left the dest
    // root or sits in `Unsorted`, so the FLAC goes to the source folder. Both copy custom tags.
    for flac_rel in ["Warmup/Moved Here/Track.flac", "Warmup/Track.flac"] {
        let env = env_in_memory();
        let src = seed_source(&env.db, 1, "Warmup", true);
        let sid = downloaded_track(&env, "tf:track1", &[src]);
        let mp3 = delivered_then_upgraded(&env, &sid, src, "Warmup/Moved Here/Track.mp3");
        tag_file(&env.db, mp3.get(), "Peak Time");
        tag_file(&env.db, mp3.get(), "Vocal");

        let done = env
            .lifecycle
            .commit_track_delivery(&TrackDeliveryCommit {
                song_id: sid.clone(),
                kind: TrackDeliveryKind::Upgrade {
                    replaced_file_id: Some(mp3),
                },
                mirror_path: flac_rel.to_string(),
                placements: vec![placement(src, flac_rel, 200, 30_000)],
            })
            .expect("commit upgrade");
        let flac = done.placements[0].file_id;
        assert_ne!(flac, mp3);
        assert_eq!(done.custom_tags_copied, 2, "{flac_rel}");
        assert_eq!(tags_of(&env.db, flac.get()), vec!["Peak Time", "Vocal"]);
        assert_eq!(tags_of(&env.db, mp3.get()), vec!["Peak Time", "Vocal"]);
        assert_eq!(done.replaced_file_records_left, Some(0));
        let m = membership(&env, &sid, src);
        assert_eq!(m.delivered_file_id, Some(flac));
        assert_eq!(m.delivered_size, Some(30_000));
        assert_eq!(status_of(&env, &sid), SongStatus::Delivered);
    }
}

#[test]
fn upgrade_takes_custom_tags_only_from_a_file_this_song_delivered() {
    let env = env_in_memory();
    let src = seed_source(&env.db, 1, "Warmup", true);
    let other = downloaded_track(&env, "tf:other", &[src]);
    let foreign = env
        .lifecycle
        .commit_track_delivery(&first_delivery(
            &other,
            vec![placement(src, "Warmup/Other.mp3", 50, 10)],
        ))
        .expect("other delivery")
        .placements[0]
        .file_id;
    tag_file(&env.db, foreign.get(), "Not Mine");
    let sid = downloaded_track(&env, "tf:track1", &[src]);
    delivered_then_upgraded(&env, &sid, src, "Warmup/T.mp3");

    let result = env.lifecycle.commit_track_delivery(&TrackDeliveryCommit {
        song_id: sid.clone(),
        kind: TrackDeliveryKind::Upgrade {
            replaced_file_id: Some(foreign),
        },
        mirror_path: "Warmup/T.flac".to_string(),
        placements: vec![placement(src, "Warmup/T.flac", 51, 30_000)],
    });
    assert!(
        matches!(result, Err(SongError::InvalidInput(_))),
        "{result:?}"
    );
    assert_eq!(
        files_row_at(&env.db, &format!("{DEST}/Warmup/T.flac")),
        None
    );
    assert_eq!(status_of(&env, &sid), SongStatus::Upgraded);
}

#[test]
fn upgrade_reports_other_records_on_the_old_file_in_either_order() {
    // Two songs' memberships point at one MP3 file ID (a duplicate playlist row adopted it).
    // Whichever upgrades first, the other record keeps the file, so it must stay on disk.
    for first_upgrades_a in [true, false] {
        let env = env_in_memory();
        let src = seed_source(&env.db, 1, "Warmup", true);
        let song_a = downloaded_track(&env, "tf:a", &[src]);
        let song_b = downloaded_track(&env, "tf:b", &[src]);
        let shared = "Warmup/Shared.mp3";
        let mp3 = env
            .lifecycle
            .commit_track_delivery(&first_delivery(
                &song_a,
                vec![placement(src, shared, 7, 4_000)],
            ))
            .expect("deliver a")
            .placements[0]
            .file_id;
        let adopted = env
            .lifecycle
            .commit_track_delivery(&first_delivery(
                &song_b,
                vec![placement(src, shared, 7, 4_000)],
            ))
            .expect("adopt for b")
            .placements[0]
            .file_id;
        assert_eq!(adopted, mp3, "adoption registers the same live file");
        assert_eq!(
            env.store
                .delivery_records_for_file(mp3)
                .expect("records")
                .len(),
            2
        );

        let (upgrader, other) = if first_upgrades_a {
            (&song_a, &song_b)
        } else {
            (&song_b, &song_a)
        };
        env.lifecycle
            .queue_upgrade(upgrader, &selection("@@peer\\x.flac", "flac"))
            .expect("queue");
        env.lifecycle
            .mark_upgraded(upgrader, Some("/staging/x.flac"))
            .expect("upgraded");
        let done = env
            .lifecycle
            .commit_track_delivery(&TrackDeliveryCommit {
                song_id: upgrader.clone(),
                kind: TrackDeliveryKind::Upgrade {
                    replaced_file_id: Some(mp3),
                },
                mirror_path: "Warmup/Shared.flac".to_string(),
                placements: vec![placement(src, "Warmup/Shared.flac", 8, 30_000)],
            })
            .expect("upgrade");
        assert_eq!(done.replaced_file_records_left, Some(1));
        assert_eq!(
            env.store.delivery_records_for_file(mp3).expect("records"),
            vec![DeliveryRecordRef::Track {
                song_id: other.clone(),
                source_pk: src,
                status: MembershipStatus::Delivered,
            }]
        );
    }
}

#[test]
fn failed_upgrade_commit_leaves_old_record_and_custom_tags_and_registers_nothing() {
    let env = env_in_memory();
    let a = seed_source(&env.db, 1, "Warmup", true);
    let b = seed_source(&env.db, 2, "Peak", true);
    let sid = downloaded_track(&env, "tf:track1", &[a, b]);
    let done = env
        .lifecycle
        .commit_track_delivery(&first_delivery(
            &sid,
            vec![
                placement(a, "Warmup/T.mp3", 100, 4_000),
                placement(b, "Peak/T.mp3", 101, 4_000),
            ],
        ))
        .expect("deliver");
    let mp3_a = done.placements[0].file_id;
    tag_file(&env.db, mp3_a.get(), "Opener");
    env.lifecycle
        .queue_upgrade(&sid, &selection("@@peer\\T.flac", "flac"))
        .expect("queue");
    env.lifecycle
        .mark_upgraded(&sid, Some("/staging/T.flac"))
        .expect("upgraded");
    // The user removed membership b while the FLAC downloaded.
    env.lifecycle
        .set_membership_status(&sid, b, MembershipStatus::Failed, None)
        .expect("fail b");
    let before_a = membership(&env, &sid, a);
    let files_before = file_count(&env.db);

    let result = env.lifecycle.commit_track_delivery(&TrackDeliveryCommit {
        song_id: sid.clone(),
        kind: TrackDeliveryKind::Upgrade {
            replaced_file_id: Some(mp3_a),
        },
        mirror_path: "Warmup/T.flac".to_string(),
        placements: vec![
            placement(a, "Warmup/T.flac", 200, 30_000),
            placement(b, "Peak/T.flac", 201, 30_000),
        ],
    });
    assert!(matches!(
        result,
        Err(SongError::InvalidMembershipTransition { .. })
    ));
    assert_eq!(membership(&env, &sid, a), before_a, "old MP3 record intact");
    assert_eq!(tags_of(&env.db, mp3_a.get()), vec!["Opener"]);
    assert_eq!(file_count(&env.db), files_before, "no FLAC registered");
    assert_eq!(
        files_row_at(&env.db, &format!("{DEST}/Warmup/T.flac")),
        None
    );
    assert_eq!(status_of(&env, &sid), SongStatus::Upgraded);
}

// ---------------------------------------------------------------------------
// Fan-out and per-membership delivery state
// ---------------------------------------------------------------------------

#[test]
fn track_fanout_delivers_one_membership_and_leaves_the_others_as_they_were() {
    let env = env_in_memory();
    let a = seed_source(&env.db, 1, "Warmup", true);
    let b = seed_source(&env.db, 2, "Peak", true);
    let c = seed_source(&env.db, 3, "Closing", true);
    let sid = downloaded_track(&env, "tf:track1", &[a]);
    let first = env
        .lifecycle
        .commit_track_delivery(&first_delivery(
            &sid,
            vec![placement(a, "Warmup/T.mp3", 1, 4_000)],
        ))
        .expect("deliver a");
    // The song later appears in two more playlists.
    add_song(&env, "tf:track1", SearchMode::Track, &[b, c]);
    env.lifecycle
        .mark_membership_missing(&sid, c)
        .expect("c missing");

    // `Fan-out` from a song that is not delivered is a wrong source state.
    let other = downloaded_track(&env, "tf:other", &[a]);
    assert!(matches!(
        env.lifecycle
            .commit_track_fanout(&other, &[placement(a, "Warmup/O.mp3", 9, 1)]),
        Err(SongError::WrongSongStatus {
            status: SongStatus::Downloaded,
            ..
        })
    ));

    let fanned = env
        .lifecycle
        .commit_track_fanout(&sid, &[placement(b, "Peak/T.mp3", 2, 4_000)])
        .expect("fan out to b");
    assert_ne!(fanned[0].file_id, first.placements[0].file_id);
    assert_eq!(
        membership(&env, &sid, a).delivered_file_id,
        Some(first.placements[0].file_id)
    );
    assert_eq!(
        membership(&env, &sid, b).status,
        MembershipStatus::Delivered
    );
    assert_eq!(
        membership(&env, &sid, b).delivered_file_id,
        Some(fanned[0].file_id)
    );
    assert_eq!(membership(&env, &sid, c).status, MembershipStatus::Missing);
    assert_eq!(membership(&env, &sid, c).delivered_file_id, None);

    // Retry writes nothing; a different file for an already delivered membership is refused.
    let files_before = file_count(&env.db);
    let again = env
        .lifecycle
        .commit_track_fanout(&sid, &[placement(b, "Peak/T.mp3", 2, 4_000)])
        .expect("retry");
    assert_eq!(again, fanned);
    assert_eq!(file_count(&env.db), files_before);
    assert!(matches!(
        env.lifecycle
            .commit_track_fanout(&sid, &[placement(b, "Peak/T (2).mp3", 3, 4_000)]),
        Err(SongError::InvalidMembershipTransition {
            from: MembershipStatus::Delivered,
            ..
        })
    ));
    assert_eq!(file_count(&env.db), files_before);

    // A missing membership can be delivered by fan-out.
    env.lifecycle
        .commit_track_fanout(&sid, &[placement(c, "Closing/T.mp3", 4, 4_000)])
        .expect("fan out to c");
    assert_eq!(
        membership(&env, &sid, c).status,
        MembershipStatus::Delivered
    );
}

#[test]
fn membership_missing_keeps_the_record_and_refuses_failed_memberships() {
    let env = env_in_memory();
    let a = seed_source(&env.db, 1, "Warmup", true);
    let b = seed_source(&env.db, 2, "Peak", true);
    let sid = downloaded_track(&env, "tf:track1", &[a, b]);
    let done = env
        .lifecycle
        .commit_track_delivery(&first_delivery(
            &sid,
            vec![placement(a, "Warmup/T.mp3", 1, 10)],
        ))
        .expect("deliver");
    env.lifecycle
        .mark_membership_missing(&sid, a)
        .expect("missing");
    env.lifecycle
        .mark_membership_missing(&sid, a)
        .expect("retry is a no-op");
    let m = membership(&env, &sid, a);
    assert_eq!(m.status, MembershipStatus::Missing);
    assert_eq!(m.delivered_file_id, Some(done.placements[0].file_id));

    env.lifecycle
        .set_membership_status(&sid, b, MembershipStatus::Failed, None)
        .expect("fail b");
    assert!(matches!(
        env.lifecycle.mark_membership_missing(&sid, b),
        Err(SongError::InvalidMembershipTransition {
            from: MembershipStatus::Failed,
            ..
        })
    ));
    assert_eq!(membership(&env, &sid, b).status, MembershipStatus::Failed);
    assert!(matches!(
        env.lifecycle
            .mark_membership_missing(&sid, SourcePk::new(99).expect("pk")),
        Err(SongError::MembershipNotFound { .. })
    ));
}

// ---------------------------------------------------------------------------
// Album delivery commits
// ---------------------------------------------------------------------------

fn album_placement(src: SourcePk, folder: &str, inode_base: u64) -> AlbumPlacement {
    AlbumPlacement {
        source_pk: src,
        delivered_path: folder.to_string(),
        files: ["CD1/01.flac", "CD1/02.flac"]
            .iter()
            .enumerate()
            .map(|(i, rel)| AlbumFilePlacement {
                rel_in_album: (*rel).to_string(),
                file: seen(
                    &format!("{DEST}/{folder}/{rel}"),
                    inode_base + i as u64,
                    1_000 + i as u64,
                ),
                delivered_size: 1_000 + i as u64,
            })
            .collect(),
    }
}

#[test]
fn album_delivery_and_fanout_write_one_record_per_audio_file_and_retry_as_no_op() {
    let env = env_in_memory();
    let a = seed_source(&env.db, 1, "Albums", true);
    let b = seed_source(&env.db, 2, "More", true);
    let sid = downloaded_album(&env, "dc:album1", &[a]);
    let commit = AlbumDeliveryCommit {
        song_id: sid.clone(),
        mirror_path: "Albums/Artist - Album".to_string(),
        placements: vec![album_placement(a, "Albums/Artist - Album", 10)],
    };
    let done = env
        .lifecycle
        .commit_album_delivery(&commit)
        .expect("commit");
    assert!(!done.already_committed);
    let rows = env.store.get_delivered_album_files(&sid, a).expect("rows");
    assert_eq!(rows, done.placements[0].files);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].rel_in_album, "CD1/01.flac");
    assert_eq!(rows[0].delivered_size, Some(1_000));
    assert_eq!(
        Some(rows[1].file_id.get()),
        files_row_at(
            &env.db,
            &format!("{DEST}/Albums/Artist - Album/CD1/02.flac")
        )
    );
    let m = membership(&env, &sid, a);
    assert_eq!(m.status, MembershipStatus::Delivered);
    assert_eq!(m.delivered_path.as_deref(), Some("Albums/Artist - Album"));
    assert_eq!(m.delivered_file_id, None);
    assert_eq!(status_of(&env, &sid), SongStatus::Delivered);

    let again = env.lifecycle.commit_album_delivery(&commit).expect("retry");
    assert!(again.already_committed);
    assert_eq!(again.placements, done.placements);

    add_song(&env, "dc:album1", SearchMode::Album, &[b]);
    let fanned = env
        .lifecycle
        .commit_album_fanout(&sid, &[album_placement(b, "More/Artist - Album", 20)])
        .expect("fan out");
    assert!(!fanned.already_committed);
    assert_eq!(
        env.store
            .get_delivered_album_files(&sid, b)
            .expect("rows")
            .len(),
        2
    );
    assert_eq!(
        env.store.get_delivered_album_files(&sid, a).expect("rows"),
        rows
    );
    let fanned_again = env
        .lifecycle
        .commit_album_fanout(&sid, &[album_placement(b, "More/Artist - Album", 20)])
        .expect("retry fan out");
    assert!(fanned_again.already_committed);

    // A track commit on an album song is refused.
    assert!(matches!(
        env.lifecycle
            .commit_track_fanout(&sid, &[placement(b, "More/x.flac", 99, 1)]),
        Err(SongError::SearchModeMismatch { .. })
    ));
}

#[test]
fn album_delivery_rolls_back_every_registration_on_a_refused_membership_and_rejects_bad_paths() {
    let env = env_in_memory();
    let a = seed_source(&env.db, 1, "Albums", true);
    let b = seed_source(&env.db, 2, "More", true);
    let sid = downloaded_album(&env, "dc:album1", &[a, b]);
    env.lifecycle
        .set_membership_status(&sid, b, MembershipStatus::Failed, None)
        .expect("fail b");
    let result = env.lifecycle.commit_album_delivery(&AlbumDeliveryCommit {
        song_id: sid.clone(),
        mirror_path: "Albums/X".to_string(),
        placements: vec![
            album_placement(a, "Albums/X", 10),
            album_placement(b, "More/X", 20),
        ],
    });
    assert!(matches!(
        result,
        Err(SongError::InvalidMembershipTransition { .. })
    ));
    assert_eq!(file_count(&env.db), 0);
    assert!(env
        .store
        .get_delivered_album_files(&sid, a)
        .expect("rows")
        .is_empty());
    assert_eq!(status_of(&env, &sid), SongStatus::Downloaded);

    for rel in ["", "../escape.flac", "/abs.flac", "CD1/../../x.flac"] {
        let mut bad = album_placement(a, "Albums/X", 10);
        bad.files[0].rel_in_album = rel.to_string();
        assert!(
            matches!(
                env.lifecycle.commit_album_delivery(&AlbumDeliveryCommit {
                    song_id: sid.clone(),
                    mirror_path: "Albums/X".to_string(),
                    placements: vec![bad],
                }),
                Err(SongError::InvalidInput(_))
            ),
            "rel_in_album {rel:?}"
        );
    }
    let mut empty = album_placement(a, "Albums/X", 10);
    empty.files.clear();
    assert!(matches!(
        env.lifecycle.commit_album_delivery(&AlbumDeliveryCommit {
            song_id: sid.clone(),
            mirror_path: "Albums/X".to_string(),
            placements: vec![empty],
        }),
        Err(SongError::InvalidInput(_))
    ));
    assert_eq!(file_count(&env.db), 0);
}

// ---------------------------------------------------------------------------
// Delivery record reads, Retry, and the `status = 'delivered'` filter
// ---------------------------------------------------------------------------

#[test]
fn delivery_record_lookups_cover_track_and_album_records_with_recorded_size() {
    let env = env_in_memory();
    let a = seed_source(&env.db, 1, "Mix", true);
    let track = downloaded_track(&env, "tf:track1", &[a]);
    let t = env
        .lifecycle
        .commit_track_delivery(&first_delivery(
            &track,
            vec![placement(a, "Mix/T.mp3", 1, 4_000)],
        ))
        .expect("track")
        .placements[0]
        .file_id;
    let album = downloaded_album(&env, "dc:album1", &[a]);
    let rows = env
        .lifecycle
        .commit_album_delivery(&AlbumDeliveryCommit {
            song_id: album.clone(),
            mirror_path: "Mix/Album".to_string(),
            placements: vec![album_placement(a, "Mix/Album", 10)],
        })
        .expect("album")
        .placements
        .remove(0)
        .files;

    assert!(env
        .store
        .has_delivery_record_with_size(t, 4_000)
        .expect("track size"));
    assert!(!env
        .store
        .has_delivery_record_with_size(t, 4_001)
        .expect("other size"));
    assert!(env
        .store
        .has_delivery_record_with_size(rows[1].file_id, 1_001)
        .expect("album size"));
    assert!(!env
        .store
        .has_delivery_record_with_size(LibraryFileId::new(999).expect("id"), 4_000)
        .expect("unknown file"));
    assert_eq!(
        env.store
            .delivery_records_for_file(rows[0].file_id)
            .expect("album refs"),
        vec![DeliveryRecordRef::AlbumFile {
            song_id: album.clone(),
            source_pk: a,
            rel_in_album: "CD1/01.flac".to_string(),
        }]
    );

    // Retry keeps every delivery record, so adoption still finds it after the reset.
    env.lifecycle.retry_song(&track).expect("retry track");
    env.lifecycle.retry_song(&album).expect("retry album");
    assert!(env
        .store
        .has_delivery_record_with_size(t, 4_000)
        .expect("kept"));
    let m = membership(&env, &track, a);
    assert_eq!(m.status, MembershipStatus::Pending);
    assert_eq!(m.delivered_file_id, Some(t));
    assert_eq!(m.delivered_size, Some(4_000));
    assert_eq!(m.delivered_path.as_deref(), Some("Mix/T.mp3"));
    assert_eq!(
        env.store
            .get_delivered_album_files(&album, a)
            .expect("kept"),
        rows
    );
    assert_eq!(
        env.store.delivery_records_for_file(t).expect("refs"),
        vec![DeliveryRecordRef::Track {
            song_id: track.clone(),
            source_pk: a,
            status: MembershipStatus::Pending,
        }]
    );
}

#[test]
fn fanout_upgrade_and_reconcile_reads_return_only_delivered_memberships() {
    let env = env_in_memory();
    let a = seed_source(&env.db, 1, "Warmup", true);
    let b = seed_source(&env.db, 2, "Peak", true);
    let off = seed_source(&env.db, 3, "Old", false);
    let sid = downloaded_track(&env, "tf:track1", &[a, b, off]);
    let done = env
        .lifecycle
        .commit_track_delivery(&first_delivery(
            &sid,
            vec![
                placement(a, "Warmup/T.mp3", 1, 4_000),
                placement(off, "Old/T.mp3", 2, 4_000),
            ],
        ))
        .expect("deliver");

    let candidates = env.store.get_songs_for_delivery().expect("candidates");
    assert_eq!(
        candidates.len(),
        1,
        "delivered song with a pending membership"
    );
    let cand = &candidates[0];
    assert_eq!(cand.song.source_id, sid);
    assert_eq!(
        cand.memberships
            .iter()
            .map(|m| m.source_pk)
            .collect::<Vec<_>>(),
        vec![a, b]
    );
    assert_eq!(
        cand.delivered
            .iter()
            .map(|m| (m.source_pk, m.source_active))
            .collect::<Vec<_>>(),
        vec![(a, true), (off, false)]
    );
    let track_file = cand.delivered[0].track_file.clone().expect("file id");
    assert_eq!(track_file.file_id, done.placements[0].file_id);
    assert_eq!(track_file.delivered_size, Some(4_000));
    assert_eq!(
        track_file.live_abs_path.as_deref(),
        Some("/music/dest/Warmup/T.mp3")
    );

    // The user moved the file: the live path follows the file ID. Then it vanished.
    env.db
        .transaction(|tx| {
            tx.execute(
                "UPDATE files SET abs_path = '/music/dest/Moved/T.mp3' WHERE file_id = ?1",
                [track_file.file_id.get()],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("move");
    let moved = env.store.get_songs_for_delivery().expect("after move");
    assert_eq!(
        moved[0].delivered[0]
            .track_file
            .as_ref()
            .and_then(|f| f.live_abs_path.as_deref()),
        Some("/music/dest/Moved/T.mp3")
    );
    env.db
        .transaction(|tx| {
            tx.execute(
                "UPDATE files SET vanished_at = '2026-12-07T01:00:00Z' WHERE file_id = ?1",
                [track_file.file_id.get()],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("vanish");
    let vanished = env.store.get_songs_for_delivery().expect("after vanish");
    assert_eq!(
        vanished[0].delivered[0]
            .track_file
            .as_ref()
            .map(|f| f.live_abs_path.clone()),
        Some(None)
    );

    // Upgradeable MP3s: a delivered song counts only while it has a delivered membership in an
    // active source. Retry resets the active ones to pending and keeps the records.
    assert_eq!(
        env.store
            .get_upgradeable_mp3s(7)
            .expect("upgradeable")
            .len(),
        1
    );
    env.lifecycle.retry_song(&sid).expect("retry");
    env.lifecycle.begin_search(&sid).expect("search");
    env.lifecycle
        .mark_queued_from_search(&sid, &selection("@@peer\\T.mp3", "mp3"))
        .expect("queue");
    env.lifecycle
        .mark_downloaded(&sid, Some("/staging/T.mp3"))
        .expect("dl");
    let redownloaded = env.store.get_songs_for_delivery().expect("redownloaded");
    assert_eq!(
        redownloaded[0]
            .delivered
            .iter()
            .map(|m| m.source_pk)
            .collect::<Vec<_>>(),
        vec![off],
        "pending memberships with kept records are not delivered memberships"
    );

    let by_source = env
        .store
        .get_delivered_memberships_by_source()
        .expect("by source");
    assert_eq!(by_source.keys().copied().collect::<Vec<_>>(), vec![off]);
}

#[test]
fn upgradeable_mp3s_need_a_delivered_membership_in_an_active_source() {
    let env = env_in_memory();
    let a = seed_source(&env.db, 1, "Warmup", true);
    let off = seed_source(&env.db, 2, "Old", false);
    let sid = downloaded_track(&env, "tf:track1", &[a, off]);
    // Downloaded MP3s (not yet delivered) are upgradeable, as in the legacy setup.
    assert_eq!(env.store.get_upgradeable_mp3s(7).expect("dl").len(), 1);
    env.lifecycle
        .commit_track_delivery(&first_delivery(
            &sid,
            vec![placement(off, "Old/T.mp3", 1, 10)],
        ))
        .expect("deliver into disabled source only");
    assert!(
        env.store
            .get_upgradeable_mp3s(7)
            .expect("delivered")
            .is_empty(),
        "only the disabled source's membership is delivered"
    );
}

// ---------------------------------------------------------------------------
// Queue and Downloads page reads
// ---------------------------------------------------------------------------

#[test]
fn downloads_reads_match_the_legacy_setup_filters() {
    let env = env_in_memory();
    let src = seed_source(&env.db, 1, "Mix", true);
    let queued = add_song(&env, "tf:queued", SearchMode::Track, &[src]);
    env.lifecycle.begin_search(&queued).expect("search");
    env.lifecycle
        .mark_queued_from_search(&queued, &selection("@@peer\\q.mp3", "mp3"))
        .expect("queued");
    let stalled = add_song(&env, "tf:stalled", SearchMode::Track, &[src]);
    env.lifecycle.begin_search(&stalled).expect("search");
    env.lifecycle
        .mark_queued_from_search(&stalled, &selection("@@peer\\s.mp3", "mp3"))
        .expect("queued");
    env.lifecycle.mark_stalled(&stalled).expect("stalled");
    let lost = add_song(&env, "tf:lost", SearchMode::Track, &[src]);
    env.lifecycle.begin_search(&lost).expect("search");
    env.lifecycle
        .mark_queued_from_search(&lost, &selection("@@peer\\l.mp3", "mp3"))
        .expect("queued");
    env.lifecycle
        .mark_downloaded(&lost, None)
        .expect("no local path");
    let ready = downloaded_track(&env, "tf:ready", &[src]);
    let album = downloading_album(&env, "dc:album", &[src]);
    let searching = add_song(&env, "tf:searching", SearchMode::Track, &[src]);
    env.lifecycle.begin_search(&searching).expect("search");

    let attention: Vec<SongId> = env
        .store
        .get_attention_songs()
        .expect("attention")
        .into_iter()
        .map(|s| s.source_id)
        .collect();
    assert_eq!(attention.len(), 3);
    for sid in [&queued, &stalled, &lost] {
        assert!(attention.contains(sid), "{sid} needs attention");
    }
    assert!(!attention.contains(&ready));

    let active: Vec<SongId> = env
        .store
        .get_active_download_songs()
        .expect("active")
        .into_iter()
        .map(|s| s.source_id)
        .collect();
    assert_eq!(active, vec![queued.clone(), album.clone()]);
    assert_eq!(env.store.count_active_queue().expect("count"), 2);
    assert_eq!(
        env.store
            .get_downloading_albums()
            .expect("albums")
            .into_iter()
            .map(|s| s.source_id)
            .collect::<Vec<_>>(),
        vec![album.clone()]
    );

    let refs = env.store.get_active_local_paths().expect("refs");
    assert!(refs.local_paths.contains(&"/staging/track.mp3".to_string()));
    assert!(refs
        .remote_filenames
        .contains(&"@@peer\\Album\\01.flac".to_string()));
    assert!(refs.remote_filenames.contains(&"@@peer\\q.mp3".to_string()));

    // Startup recovery: the stuck search goes back to `new`; nothing else moves.
    assert_eq!(
        env.lifecycle.reset_stuck_searching_songs().expect("reset"),
        1
    );
    assert_eq!(status_of(&env, &searching), SongStatus::New);
    assert_eq!(status_of(&env, &queued), SongStatus::Queued);
    assert_eq!(
        env.lifecycle.reset_stuck_searching_songs().expect("again"),
        0
    );
}

#[test]
fn attention_songs_exclude_soft_deleted_sources_but_keep_disabled_and_shared_sources() {
    let env = env_in_memory();
    let deleted_src = seed_source(&env.db, 1, "Old Mix", true);
    let active_src = seed_source(&env.db, 2, "Live Mix", true);
    let disabled_src = seed_source(&env.db, 3, "Paused Mix", false);

    let only_deleted = add_song(&env, "tf:only-deleted", SearchMode::Track, &[deleted_src]);
    env.lifecycle.begin_search(&only_deleted).expect("search");
    env.lifecycle
        .mark_queued_from_search(&only_deleted, &selection("@@peer\\d1.mp3", "mp3"))
        .expect("queued");
    env.lifecycle.mark_stalled(&only_deleted).expect("stalled");

    let lost_deleted = add_song(&env, "tf:lost-deleted", SearchMode::Track, &[deleted_src]);
    env.lifecycle.begin_search(&lost_deleted).expect("search");
    env.lifecycle
        .mark_queued_from_search(&lost_deleted, &selection("@@peer\\d2.mp3", "mp3"))
        .expect("queued");
    env.lifecycle
        .mark_downloaded(&lost_deleted, None)
        .expect("no local path");

    let shared_active = add_song(
        &env,
        "tf:shared-active",
        SearchMode::Track,
        &[deleted_src, active_src],
    );
    env.lifecycle.begin_search(&shared_active).expect("search");
    env.lifecycle
        .mark_queued_from_search(&shared_active, &selection("@@peer\\s1.mp3", "mp3"))
        .expect("queued");
    env.lifecycle.mark_stalled(&shared_active).expect("stalled");

    let only_disabled = add_song(&env, "tf:only-disabled", SearchMode::Track, &[disabled_src]);
    env.lifecycle.begin_search(&only_disabled).expect("search");
    env.lifecycle
        .mark_queued_from_search(&only_disabled, &selection("@@peer\\p1.mp3", "mp3"))
        .expect("queued");
    env.lifecycle.mark_stalled(&only_disabled).expect("stalled");

    env.db
        .transaction(|tx| -> Result<(), soulsync_core::app_db::AppDbError> {
            tx.execute(
                "UPDATE sources SET deleted_at = '2026-12-08T00:00:00Z' WHERE id = ?1",
                [deleted_src.get()],
            )?;
            Ok(())
        })
        .expect("soft-delete source");

    let attention: Vec<SongId> = env
        .store
        .get_attention_songs()
        .expect("attention")
        .into_iter()
        .map(|s| s.source_id)
        .collect();
    assert!(!attention.contains(&only_deleted));
    assert!(!attention.contains(&lost_deleted));
    assert!(attention.contains(&shared_active));
    assert!(attention.contains(&only_disabled));
    assert_eq!(attention.len(), 2);
}

// ---------------------------------------------------------------------------
// Source Detail Play follows the live file ID
// ---------------------------------------------------------------------------

#[test]
fn source_detail_track_id_follows_the_live_file_and_only_for_delivered_memberships() {
    let env = env_in_memory();
    SettingsStore::new(Arc::clone(&env.db))
        .set_dest_root(
            &DestRootPath::parse(DEST).expect("dest"),
            &SentinelUuid::parse("8e1c7b9a-3a5f-4f7e-9d1b-2c6f0a4e5b11").expect("uuid"),
        )
        .expect("dest root");
    let src = seed_source(&env.db, 1, "Warmup", true);
    let sid = downloaded_track(&env, "tf:track1", &[src]);
    let file_id = env
        .lifecycle
        .commit_track_delivery(&first_delivery(
            &sid,
            vec![placement(src, "Warmup/T.mp3", 1, 10)],
        ))
        .expect("deliver")
        .placements[0]
        .file_id;
    let row = |env: &Env| {
        env.store
            .get_source_songs(src, &SourceSongsQuery::default())
            .expect("page")
            .songs
            .remove(0)
    };
    assert_eq!(
        row(&env).library_track_id,
        Some(compute_track_id("dest", "Warmup/T.mp3"))
    );

    // A folder rename in the app rewrites `files.abs_path` and keeps the file ID.
    env.db
        .transaction(|tx| {
            tx.execute(
                "UPDATE files SET abs_path = '/music/dest/Opening/T.mp3' WHERE file_id = ?1",
                [file_id.get()],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("rename");
    let renamed = row(&env);
    assert_eq!(
        renamed.library_track_id,
        Some(compute_track_id("dest", "Opening/T.mp3"))
    );
    assert_eq!(renamed.delivered_path.as_deref(), Some("Warmup/T.mp3"));

    // Vanished: fall back to the path at delivery time.
    env.db
        .transaction(|tx| {
            tx.execute(
                "UPDATE files SET vanished_at = '2026-12-07T01:00:00Z' WHERE file_id = ?1",
                [file_id.get()],
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("vanish");
    assert_eq!(
        row(&env).library_track_id,
        Some(compute_track_id("dest", "Warmup/T.mp3"))
    );

    // After Retry the membership is pending: no Play, although the record is kept.
    env.lifecycle.retry_song(&sid).expect("retry");
    assert_eq!(row(&env).library_track_id, None);
}

#[test]
fn source_detail_album_folder_id_follows_the_live_album_folder() {
    let env = env_in_memory();
    SettingsStore::new(Arc::clone(&env.db))
        .set_dest_root(
            &DestRootPath::parse(DEST).expect("dest"),
            &SentinelUuid::parse("8e1c7b9a-3a5f-4f7e-9d1b-2c6f0a4e5b11").expect("uuid"),
        )
        .expect("dest root");
    let src = seed_source(&env.db, 1, "Albums", true);
    let sid = downloaded_album(&env, "dc:album1", &[src]);
    env.lifecycle
        .commit_album_delivery(&AlbumDeliveryCommit {
            song_id: sid.clone(),
            mirror_path: "Albums/Artist - Album".to_string(),
            placements: vec![album_placement(src, "Albums/Artist - Album", 10)],
        })
        .expect("deliver");
    let row = |env: &Env| {
        env.store
            .get_source_songs(src, &SourceSongsQuery::default())
            .expect("page")
            .songs
            .remove(0)
    };
    let first = row(&env);
    assert_eq!(first.library_track_id, None);
    assert_eq!(
        first.library_playlist_id,
        Some(compute_folder_id("dest", "Albums/Artist - Album"))
    );
    let rewrite = |sql: &str| {
        env.db
            .transaction(|tx| {
                tx.execute(sql, [])?;
                Ok::<_, AppDbError>(())
            })
            .expect("rewrite files");
    };

    // A folder rename in the app rewrites `files.abs_path` and keeps the file IDs.
    rewrite("UPDATE files SET abs_path = replace(abs_path, '/Artist - Album/', '/Renamed Album/')");
    let renamed = row(&env);
    assert_eq!(
        renamed.library_playlist_id,
        Some(compute_folder_id("dest", "Albums/Renamed Album"))
    );
    assert_eq!(
        renamed.delivered_path.as_deref(),
        Some("Albums/Artist - Album")
    );

    // The first file moved out of the album folder: the next file still names the folder.
    rewrite(
        "UPDATE files SET abs_path = '/music/dest/Loose/01.flac' WHERE abs_path LIKE '%/01.flac'",
    );
    assert_eq!(
        row(&env).library_playlist_id,
        Some(compute_folder_id("dest", "Albums/Renamed Album"))
    );

    // Every file vanished: fall back to the path at delivery time.
    rewrite("UPDATE files SET vanished_at = '2026-12-07T01:00:00Z'");
    assert_eq!(
        row(&env).library_playlist_id,
        Some(compute_folder_id("dest", "Albums/Artist - Album"))
    );

    // After Retry the membership is pending: no Open Album, although the records are kept.
    env.lifecycle.retry_song(&sid).expect("retry");
    assert_eq!(row(&env).library_playlist_id, None);
}

// ---------------------------------------------------------------------------
// `pipeline_runs`
// ---------------------------------------------------------------------------

fn at(secs: i64) -> chrono::DateTime<Utc> {
    Utc.timestamp_opt(1_796_601_600 + secs, 0)
        .single()
        .expect("valid time")
}

fn outcome(run_id: i64, status: PipelineRunStatus) -> PipelineRunOutcome {
    PipelineRunOutcome {
        run_id,
        trigger: RunTrigger::Scheduled,
        status,
        counts: EngineRunCounts {
            new_songs: 3,
            downloads_queued: 2,
            delivered: 1,
        },
        headline: "3 new songs, 1 delivered".to_string(),
        level: HeadlineLevel::Info,
        duration: Duration::from_millis(61_500),
    }
}

#[test]
fn pipeline_run_rows_record_start_counts_and_end_and_refuse_wrong_states() {
    let env = env_in_memory();
    let first = env.lifecycle.start_pipeline_run(at(0)).expect("start");
    assert_eq!(first.run_number, 1);
    assert_eq!(first.started_at, "2026-12-07T00:00:00Z");
    assert!(matches!(
        env.lifecycle.start_pipeline_run(at(5)),
        Err(SongError::PipelineRunAlreadyRunning { run_id }) if run_id == first.run_id
    ));
    let running = env
        .store
        .get_running_pipeline_run()
        .expect("running")
        .expect("row");
    assert_eq!(running.status, PipelineRunStatus::Running);
    assert_eq!(running.finished_at, None);

    assert!(matches!(
        env.lifecycle
            .finish_pipeline_run(&outcome(first.run_id, PipelineRunStatus::Running), at(60)),
        Err(SongError::InvalidInput(_))
    ));
    let done = outcome(first.run_id, PipelineRunStatus::Completed);
    env.lifecycle
        .finish_pipeline_run(&done, at(61))
        .expect("finish");
    // A crash after the write and before the caller's next step: the same call again.
    env.lifecycle
        .finish_pipeline_run(&done, at(99))
        .expect("retry");
    let record = env
        .store
        .recent_pipeline_runs(10)
        .expect("recent")
        .remove(0);
    assert_eq!(record.status, PipelineRunStatus::Completed);
    assert_eq!(record.finished_at.as_deref(), Some("2026-12-07T00:01:01Z"));
    assert_eq!(record.duration_secs, Some(61.5));
    assert_eq!(
        record.counts,
        EngineRunCounts {
            new_songs: 3,
            downloads_queued: 2,
            delivered: 1
        }
    );
    assert_eq!(record.headline.as_deref(), Some("3 new songs, 1 delivered"));
    assert_eq!(record.headline_level, HeadlineLevel::Info);
    assert!(matches!(
        env.lifecycle
            .finish_pipeline_run(&outcome(first.run_id, PipelineRunStatus::Failed), at(100)),
        Err(SongError::InvalidPipelineRunTransition {
            from: PipelineRunStatus::Completed,
            to: PipelineRunStatus::Failed,
            ..
        })
    ));
    assert!(matches!(
        env.lifecycle.mark_run_interrupted(first.run_id, at(100)),
        Err(SongError::InvalidPipelineRunTransition { .. })
    ));
    assert!(matches!(
        env.lifecycle.mark_run_interrupted(4242, at(100)),
        Err(SongError::PipelineRunNotFound(4242))
    ));
    assert_eq!(env.store.get_running_pipeline_run().expect("none"), None);

    // Clean quit: the scheduler closes the row; the pipeline's late finish is refused.
    let second = env.lifecycle.start_pipeline_run(at(200)).expect("second");
    assert_eq!(second.run_number, 2);
    env.lifecycle
        .mark_run_interrupted(second.run_id, at(230))
        .expect("interrupt");
    env.lifecycle
        .mark_run_interrupted(second.run_id, at(240))
        .expect("retry interrupt");
    assert!(matches!(
        env.lifecycle.finish_pipeline_run(
            &outcome(second.run_id, PipelineRunStatus::Completed),
            at(250)
        ),
        Err(SongError::InvalidPipelineRunTransition { .. })
    ));
    let interrupted = env.store.recent_pipeline_runs(1).expect("recent").remove(0);
    assert_eq!(interrupted.id, second.run_id);
    assert_eq!(interrupted.status, PipelineRunStatus::Interrupted);
    assert_eq!(interrupted.duration_secs, Some(30.0));
    assert_eq!(interrupted.headline_level, HeadlineLevel::Warning);
    assert_eq!(env.store.recent_pipeline_runs(10).expect("all").len(), 2);
}

#[test]
fn a_run_that_died_is_recognisable_and_closed_as_failed_at_the_next_start() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let path = tmp.path().join("app.db");
    let run_id = {
        let env = env_on(Arc::new(
            AppDb::open(&path, &[core_migrations(), sync_migrations()]).expect("open"),
        ));
        env.lifecycle
            .start_pipeline_run(at(0))
            .expect("start")
            .run_id
        // The app crashes here: the row stays `running`.
    };

    let env = env_on(Arc::new(
        AppDb::open(&path, &[core_migrations(), sync_migrations()]).expect("reopen"),
    ));
    let stale = env
        .store
        .get_running_pipeline_run()
        .expect("read")
        .expect("stale row");
    assert_eq!(stale.id, run_id);
    assert!(matches!(
        env.lifecycle.start_pipeline_run(at(3_600)),
        Err(SongError::PipelineRunAlreadyRunning { .. })
    ));

    assert_eq!(
        env.lifecycle
            .mark_stale_running_runs_failed(at(3_600))
            .expect("recover"),
        1
    );
    assert_eq!(
        env.lifecycle
            .mark_stale_running_runs_failed(at(3_700))
            .expect("again"),
        0
    );
    let closed = env.store.recent_pipeline_runs(1).expect("recent").remove(0);
    assert_eq!(closed.status, PipelineRunStatus::Failed);
    assert_eq!(closed.headline_level, HeadlineLevel::Error);
    assert!(closed
        .headline
        .as_deref()
        .is_some_and(|h| h.contains("quit or crashed")));
    assert_eq!(closed.duration_secs, Some(3_600.0));
    assert_eq!(
        env.lifecycle
            .start_pipeline_run(at(3_601))
            .expect("next run")
            .run_number,
        2
    );
}

// ---------------------------------------------------------------------------
// Songs whose every source is deleted
// ---------------------------------------------------------------------------

fn delete_source_row(db: &AppDb, id: SourcePk) {
    db.transaction(|tx| {
        tx.execute(
            "UPDATE sources SET deleted_at = '2026-12-08T00:00:00Z' WHERE id = ?1",
            [id.get()],
        )?;
        Ok::<_, AppDbError>(())
    })
    .expect("delete source");
}

#[test]
fn releasing_a_song_with_no_source_refuses_a_finished_download_and_keeps_its_staging_record() {
    let env = env_in_memory();
    let src = seed_source(&env.db, 1, "Crate", true);
    let track = downloaded_track(&env, "track", &[src]);
    let album = downloaded_album(&env, "album", &[src]);
    let upgraded = downloaded_track(&env, "upgraded", &[src]);
    delivered_then_upgraded(&env, &upgraded, src, "Crate/Track.mp3");
    delete_source_row(&env.db, src);

    for (sid, status) in [
        (&track, SongStatus::Downloaded),
        (&album, SongStatus::Downloaded),
        (&upgraded, SongStatus::Upgraded),
    ] {
        let refused = env.lifecycle.release_unfinished_without_source(sid);
        assert!(
            matches!(refused, Err(SongError::InvalidTransition { from, to: SongStatus::New, .. }) if from == status),
            "{sid:?}: {refused:?}"
        );
        assert_eq!(status_of(&env, sid), status);
        let song = env.store.get_song(sid).expect("get").expect("song");
        assert!(song.local_path.is_some(), "{sid:?} keeps its staging path");
    }
    assert_eq!(env.store.get_album_files(&album).expect("files").len(), 2);
}

#[test]
fn releasing_an_unfinished_song_with_no_source_sends_it_back_to_new_and_only_once() {
    let env = env_in_memory();
    let src = seed_source(&env.db, 1, "Crate", true);
    let album = downloading_album(&env, "album", &[src]);
    delete_source_row(&env.db, src);

    assert!(matches!(
        env.lifecycle.release_unfinished_without_source(&album),
        Ok(true)
    ));
    assert_eq!(status_of(&env, &album), SongStatus::New);
    assert!(env.store.get_album_files(&album).expect("files").is_empty());
    assert!(matches!(
        env.lifecycle.release_unfinished_without_source(&album),
        Err(SongError::InvalidTransition {
            from: SongStatus::New,
            ..
        })
    ));
}
