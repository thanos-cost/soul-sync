//! `TransfersService` and `DownloadsService` driven through slskd 0.26.2's transfer states.
//!
//! The seam: `InMemorySlskd` on a `FakeClock`, a temp staging folder, an in-memory `AppDb`, and a
//! `FakeSyncEventObserver`. No test sleeps for real time: whenever a cycle waits on the clock
//! (search gap, no-match delay, a delayed fake), the test moves the `FakeClock` to the next
//! deadline. Songs are created and moved only through `SongStore` and `SongLifecycle`; the only
//! SQL here seeds a `sources` row and library `files` rows, which belong to other modules.

use std::fs;
use std::future::Future;
use std::num::NonZeroU64;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use rusqlite::params;
use soulsync_core::app_db::{AppDb, AppDbError};
use soulsync_core::core_migrations;
use soulsync_core::library_db::SeenFile;
use soulsync_sync::events::{FakeSyncEventObserver, SyncDomain, SyncEventError};
use soulsync_sync::pacing;
use soulsync_sync::slskd::{
    DownloadTransfer, EnqueueFileRequest, InMemorySlskd, PeerUsername, RemotePath, SearchFile,
    SearchGate, SearchResponse, ServerState, Slskd, SlskdCall, SlskdError, TransferId,
    TransferStep, UnavailableReason,
};
use soulsync_sync::songs::{
    AlbumFileRecord, AlbumFileRetry, AlbumFileStatus, NewAlbumFile, NewSong, QueueTrackSelection,
    SearchMode, SongId, SongLifecycle, SongRecord, SongStatus, SongStatusNote, SongStore, SourcePk,
    SourceSongsQuery, SourceType, TrackDeliveryCommit, TrackDeliveryKind, TrackPlacement,
};
use soulsync_sync::{
    sync_migrations, CancelToken, Clock, DownloadCategory, DownloadsDeps, DownloadsService,
    FakeClock, PollCycleOutcome, StagingIndex, StagingRoot, TransferEnd, TransferError,
    TransferState, TransfersDeps, TransfersService,
};
use soulsync_test_support::capture_tracing_async;

const PEER: &str = "peer one";
const ALT_PEER: &str = "peer two";
const ARTIST: &str = "Radiohead";
const TITLE: &str = "Creep";
const REMOTE: &str = r"@@peer1\Music\Radiohead\Pablo Honey\02 - Creep.mp3";
const REMOTE_FLAC: &str = r"@@peer1\Music\Radiohead\Pablo Honey\02 - Creep.flac";
const ALT_REMOTE: &str = r"@@share2\Rips\Pablo Honey\02 Radiohead - Creep.mp3";
const SIZE: u64 = 4_000_000;

// ---------------------------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------------------------

struct Harness {
    _tmp: tempfile::TempDir,
    db: Arc<AppDb>,
    clock: Arc<FakeClock>,
    slskd: Arc<InMemorySlskd>,
    events: Arc<FakeSyncEventObserver>,
    lifecycle: SongLifecycle,
    downloads: PathBuf,
    incomplete: PathBuf,
    outside: PathBuf,
    service: TransfersService,
    page: DownloadsService,
}

impl Harness {
    fn new() -> Self {
        Self::with_poll_interval(pacing::ACTIVE_POLL_INTERVAL)
    }

    fn with_poll_interval(poll_interval: Duration) -> Self {
        let tmp = tempfile::tempdir().expect("tempdir");
        let downloads = tmp.path().join("slskd/downloads");
        let incomplete = tmp.path().join("slskd/incomplete");
        let outside = tmp.path().join("outside");
        for dir in [&downloads, &incomplete, &outside] {
            fs::create_dir_all(dir).expect("create folder");
        }
        let db = Arc::new(
            AppDb::open_in_memory(&[core_migrations(), sync_migrations()]).expect("open app db"),
        );
        let clock = Arc::new(FakeClock::new(
            Utc.with_ymd_and_hms(2026, 12, 7, 12, 0, 0)
                .single()
                .expect("start time"),
        ));
        let dyn_clock: Arc<dyn Clock> = clock.clone();
        let slskd = Arc::new(InMemorySlskd::with_clock(Arc::clone(&dyn_clock)));
        let events = Arc::new(FakeSyncEventObserver::new(Arc::clone(&dyn_clock)));
        let lifecycle =
            SongLifecycle::with_clock(SongStore::new(Arc::clone(&db)), Arc::clone(&dyn_clock));
        let staging = StagingIndex::new(
            StagingRoot::open(&downloads).expect("downloads root"),
            Some(StagingRoot::open(&incomplete).expect("incomplete root")),
        );
        let service = TransfersService::new(TransfersDeps {
            slskd: slskd.clone(),
            lifecycle: lifecycle.clone(),
            staging: staging.clone(),
            clock: Arc::clone(&dyn_clock),
            events: events.clone(),
            poll_interval,
            search_gate: SearchGate::new(Arc::clone(&dyn_clock)),
        });
        let page = DownloadsService::new(DownloadsDeps {
            slskd: slskd.clone(),
            lifecycle: lifecycle.clone(),
            staging,
            events: events.clone(),
        });
        // Canonical paths, because the services record canonical staging paths.
        let downloads = fs::canonicalize(&downloads).expect("canonical downloads");
        let incomplete = fs::canonicalize(&incomplete).expect("canonical incomplete");
        Self {
            _tmp: tmp,
            db,
            clock,
            slskd,
            events,
            lifecycle,
            downloads,
            incomplete,
            outside,
            service,
            page,
        }
    }

    fn store(&self) -> &SongStore {
        self.lifecycle.store()
    }

    fn song(&self, id: &SongId) -> SongRecord {
        self.store()
            .get_song(id)
            .expect("read song")
            .expect("song exists")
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

    async fn poll(&self) -> Result<PollCycleOutcome, TransferError> {
        let service = self.service.clone();
        self.drive(async move { service.run_poll_cycle(&CancelToken::new()).await })
            .await
    }

    async fn poll_ok(&self) -> PollCycleOutcome {
        self.poll().await.expect("poll cycle")
    }

    /// Add a track song and move it to `queued` from `peer` for `remote`, of [`SIZE`].
    fn queued_track(&self, id: &str, peer: &str, remote: &str, format: &str) -> SongId {
        self.queued_track_of(id, peer, remote, format, SIZE)
    }

    /// Add a track song queued from `peer` for `remote` with the transfer size `size` recorded.
    fn queued_track_of(
        &self,
        id: &str,
        peer: &str,
        remote: &str,
        format: &str,
        size: u64,
    ) -> SongId {
        let sid = self.add_song(id, SearchMode::Track, None);
        self.lifecycle.begin_search(&sid).expect("begin search");
        let mut queued = selection(peer, remote, format);
        queued.size = NonZeroU64::new(size).expect("size");
        self.lifecycle
            .mark_queued_from_search(&sid, &queued)
            .expect("queue");
        sid
    }

    /// Add a song held by `source`, or by an enabled source the harness creates once, because
    /// the poller leaves alone the downloads of a song that no enabled source holds.
    fn add_song(&self, id: &str, mode: SearchMode, source: Option<SourcePk>) -> SongId {
        let source = Some(source.unwrap_or_else(|| self.default_source()));
        let sid = SongId::new(id).expect("song id");
        self.store()
            .add_songs(
                &[NewSong {
                    source_id: sid.clone(),
                    source_type: SourceType::Textfile,
                    search_mode: mode,
                    raw_title: format!("{ARTIST} - {TITLE}"),
                    artist: ARTIST.to_string(),
                    title: TITLE.to_string(),
                    version: None,
                    source_table_id: source,
                }],
                source,
            )
            .expect("add song");
        sid
    }

    /// Enqueue `remote` from `peer` on the fake slskd and return the new row's ID.
    async fn enqueue(&self, peer: &str, remote: &str, size: u64) -> TransferId {
        let outcome = self
            .slskd
            .enqueue(
                &username(peer),
                &[EnqueueFileRequest {
                    filename: remote_path(remote),
                    size: NonZeroU64::new(size).expect("size"),
                }],
            )
            .await
            .expect("enqueue");
        outcome.enqueued[0].id.clone()
    }

    fn drive_transfer(&self, id: &TransferId, step: TransferStep) -> DownloadTransfer {
        self.slskd.drive_transfer(id, step).expect("drive transfer")
    }

    fn row(&self, id: &TransferId) -> DownloadTransfer {
        self.slskd
            .transfer(id)
            .expect("read row")
            .expect("row exists")
    }

    /// Write a staged file as slskd would after a finished move.
    fn stage(&self, relative: &str, size: u64) -> PathBuf {
        let path = self.downloads.join(relative);
        fs::create_dir_all(path.parent().expect("parent")).expect("staging subfolder");
        fs::write(&path, vec![7u8; usize::try_from(size).expect("size")]).expect("staged file");
        path
    }

    /// Offer `peer`'s file for every search.
    fn offer(&self, peer: &str, remote: &str, extension: &str) {
        self.slskd
            .set_default_search_responses(vec![response(peer, remote, extension)])
            .expect("search responses");
    }

    fn default_source(&self) -> SourcePk {
        let exists = self
            .db
            .read(|conn| {
                conn.query_row("SELECT COUNT(*) FROM sources WHERE id = 99", [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(AppDbError::from)
            })
            .expect("read sources");
        if exists == 0 {
            self.seed_source(99, "Harness Default")
        } else {
            SourcePk::new(99).expect("source pk")
        }
    }

    fn seed_source(&self, id: i64, folder: &str) -> SourcePk {
        self.db
            .transaction(|tx| {
                tx.execute(
                    "INSERT INTO sources (id, type, name, folder_name, folder_key, config_json, enabled, date_added)
                     VALUES (?1, 'textfile', ?2, ?2, ?3, '{}', 1, '2026-12-07T00:00:00Z')",
                    params![id, folder, folder.to_ascii_lowercase()],
                )?;
                Ok::<_, AppDbError>(())
            })
            .expect("seed source");
        SourcePk::new(id).expect("source pk")
    }
}

fn username(raw: &str) -> PeerUsername {
    PeerUsername::new(raw).expect("username")
}

fn remote_path(raw: &str) -> RemotePath {
    RemotePath::new(raw).expect("remote path")
}

fn selection(peer: &str, remote: &str, format: &str) -> QueueTrackSelection {
    QueueTrackSelection {
        username: username(peer),
        filename: remote_path(remote),
        size: NonZeroU64::new(SIZE).expect("size"),
        format: Some(format.to_string()),
        bitrate: Some(320),
    }
}

fn response(peer: &str, remote: &str, extension: &str) -> SearchResponse {
    SearchResponse {
        username: username(peer),
        token: 1,
        has_free_upload_slot: true,
        upload_speed: 1_000_000,
        queue_length: 0,
        files: vec![SearchFile {
            filename: remote_path(remote),
            size: SIZE,
            extension: extension.to_string(),
            bit_rate: Some(320),
            bit_depth: None,
            sample_rate: None,
            length: Some(240),
            is_variable_bit_rate: Some(false),
            code: 1,
        }],
        locked_file_count: 0,
    }
}

fn failed_peers(h: &Harness, sid: &SongId) -> Vec<String> {
    let mut peers: Vec<String> = h
        .store()
        .get_failed_peers(sid)
        .expect("failed peers")
        .into_iter()
        .map(|peer| peer.as_str().to_string())
        .collect();
    peers.sort();
    peers
}

fn removals_of(h: &Harness, id: &TransferId) -> usize {
    h.slskd
        .recorded_removals()
        .expect("removals")
        .iter()
        .filter(|removal| removal.transfer_id == *id && removal.remove)
        .count()
}

fn enqueues_from(h: &Harness, peer: &str) -> usize {
    h.slskd
        .recorded_enqueues()
        .expect("enqueues")
        .iter()
        .filter(|enqueue| enqueue.username.as_str() == peer)
        .count()
}

// ---------------------------------------------------------------------------------------------
// Completions and staging paths
// ---------------------------------------------------------------------------------------------

/// A failed slskd remove reaches `engine.log` (INFO and above) once per outage, not once per
/// poll, and a line says when removes work again.
#[tokio::test]
async fn a_failing_slskd_remove_is_logged_once_per_outage() {
    let h = Harness::new();
    let first = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let id = h.enqueue(PEER, REMOTE, SIZE).await;
    h.drive_transfer(
        &id,
        TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
    );
    h.stage("Pablo Honey/02 - Creep.mp3", SIZE);
    h.slskd.refuse_every_call(
        SlskdCall::RemoveDownload,
        Some(SlskdError::Unavailable {
            reason: UnavailableReason::TimedOut,
            detail: "DELETE timed out after 15 s".to_string(),
        }),
    );

    // Polled on this task, so the capture sees the cycle's events.
    let ((), events) = capture_tracing_async(async {
        for _ in 0..3 {
            h.service
                .run_poll_cycle(&CancelToken::new())
                .await
                .expect("poll cycle");
        }
    })
    .await;
    assert_eq!(h.song(&first).status, SongStatus::Downloaded);
    assert!(!h.row(&id).removed);
    let warnings: Vec<&String> = events
        .iter()
        .filter(|line| {
            line.starts_with("WARN ") && line.contains("did not remove a finished transfer")
        })
        .collect();
    assert_eq!(warnings.len(), 1, "{events:#?}");

    h.slskd.refuse_every_call(SlskdCall::RemoveDownload, None);
    let ((), events) = capture_tracing_async(async {
        h.service
            .run_poll_cycle(&CancelToken::new())
            .await
            .expect("poll cycle");
    })
    .await;
    assert!(h.row(&id).removed);
    assert!(
        events
            .iter()
            .any(|line| line.starts_with("INFO ")
                && line.contains("removes finished transfers again")),
        "{events:#?}"
    );
}

#[tokio::test]
async fn a_succeeded_track_is_marked_downloaded_with_its_staging_path_and_removed_from_slskd() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let id = h.enqueue(PEER, REMOTE, SIZE).await;
    for state in [
        TransferState::Requested,
        TransferState::QueuedRemotely,
        TransferState::Initializing,
    ] {
        h.drive_transfer(&id, TransferStep::State(state));
        let outcome = h.poll_ok().await;
        assert_eq!(outcome.tracks_downloaded, 0);
        assert_eq!(h.song(&sid).status, SongStatus::Queued);
    }
    h.drive_transfer(
        &id,
        TransferStep::Progress {
            bytes_transferred: SIZE / 2,
        },
    );
    h.poll_ok().await;
    h.drive_transfer(
        &id,
        TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
    );
    let staged = h.stage("Pablo Honey/02 - Creep.mp3", SIZE);

    let outcome = h.poll_ok().await;

    assert_eq!(outcome.tracks_downloaded, 1);
    let song = h.song(&sid);
    assert_eq!(song.status, SongStatus::Downloaded);
    assert_eq!(
        song.local_path.as_deref(),
        Some(staged.to_str().expect("utf8"))
    );
    assert!(
        h.row(&id).removed,
        "the recorded transfer is removed from slskd"
    );
    assert!(
        staged.exists(),
        "removing a transfer never deletes its file"
    );
    let changes = h.events.changes();
    assert!(changes
        .iter()
        .any(|change| change.domains.contains(&SyncDomain::Songs)));
    let progress = h.events.snapshots();
    assert!(!progress.is_empty(), "every tick sends downloads:progress");
}

#[tokio::test]
async fn a_succeeded_track_waits_across_polls_until_its_file_appears() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let id = h.enqueue(PEER, REMOTE, SIZE).await;
    h.drive_transfer(
        &id,
        TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
    );

    for _ in 0..3 {
        let outcome = h.poll_ok().await;
        assert_eq!(outcome.tracks_downloaded, 0);
        assert_eq!(
            h.song(&sid).status,
            SongStatus::Queued,
            "never failed before the move"
        );
        assert!(
            !h.row(&id).removed,
            "the row stays until its outcome is recorded"
        );
        h.clock.advance(pacing::ACTIVE_POLL_INTERVAL);
    }

    h.stage("Pablo Honey/02 - Creep.mp3", SIZE);
    assert_eq!(h.poll_ok().await.tracks_downloaded, 1);
    assert_eq!(h.song(&sid).status, SongStatus::Downloaded);
}

#[tokio::test]
async fn files_without_a_remote_folder_and_collision_suffixed_files_are_found_by_size() {
    let h = Harness::new();
    let flat_remote = r"@@peer1\Creep (flat).mp3";
    let flat = h.queued_track("tf:flat", PEER, flat_remote, "mp3");
    let flat_id = h.enqueue(PEER, flat_remote, SIZE).await;
    let suffixed = h.queued_track_of("tf:suffixed", ALT_PEER, REMOTE, "mp3", SIZE + 1);
    let suffixed_id = h.enqueue(ALT_PEER, REMOTE, SIZE + 1).await;
    for id in [&flat_id, &suffixed_id] {
        h.drive_transfer(
            id,
            TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
        );
    }
    let flat_file = h.stage("Creep (flat).mp3", SIZE);
    // Another download already took the plain name, so slskd appended its tick count.
    h.stage("Pablo Honey/02 - Creep.mp3", SIZE);
    let renamed = h.stage("Pablo Honey/02 - Creep_639012345678901234.mp3", SIZE + 1);

    let outcome = h.poll_ok().await;

    assert_eq!(outcome.tracks_downloaded, 2);
    assert_eq!(h.song(&flat).local_path.as_deref(), flat_file.to_str());
    assert_eq!(h.song(&suffixed).local_path.as_deref(), renamed.to_str());
}

#[tokio::test]
async fn a_succeeded_download_whose_move_failed_is_taken_from_incomplete() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let id = h.enqueue(PEER, REMOTE, SIZE).await;
    h.drive_transfer(
        &id,
        TransferStep::Fail {
            end: TransferEnd::Succeeded,
            exception: "No space left on device".to_string(),
        },
    );
    let partial_dir = h.incomplete.join("peer one/Music/Radiohead/Pablo Honey");
    fs::create_dir_all(&partial_dir).expect("incomplete folder");
    let complete = partial_dir.join("02 - Creep.mp3");
    fs::write(&complete, vec![1u8; SIZE as usize]).expect("complete file in incomplete");

    assert_eq!(h.poll_ok().await.tracks_downloaded, 1);
    assert_eq!(h.song(&sid).local_path.as_deref(), complete.to_str());
}

#[tokio::test]
async fn a_track_that_finished_while_slskd_lost_its_row_is_recovered_from_staging() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    // slskd lists nothing for the song, but the file is staged.
    let staged = h.stage("Pablo Honey/02 - Creep.mp3", SIZE);

    let outcome = h.poll_ok().await;

    assert_eq!(outcome.tracks_downloaded, 1);
    assert_eq!(h.song(&sid).local_path.as_deref(), staged.to_str());
}

#[tokio::test]
async fn a_downloaded_track_without_a_local_path_gets_it_recovered() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    h.lifecycle
        .mark_downloaded(&sid, None)
        .expect("downloaded without a path");
    let staged = h.stage("Pablo Honey/02 - Creep.mp3", SIZE);

    let outcome = h.poll_ok().await;

    assert_eq!(outcome.local_paths_recovered, 1);
    let song = h.song(&sid);
    assert_eq!(song.status, SongStatus::Downloaded);
    assert_eq!(song.local_path.as_deref(), staged.to_str());
}

// ---------------------------------------------------------------------------------------------
// Failures and alternative peers
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn rejected_aborted_and_cancelled_fail_at_once_and_queue_an_alternative_peer() {
    for end in [
        TransferEnd::Rejected,
        TransferEnd::Aborted,
        TransferEnd::Cancelled,
    ] {
        let h = Harness::new();
        let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
        let id = h.enqueue(PEER, REMOTE, SIZE).await;
        h.offer(ALT_PEER, ALT_REMOTE, "mp3");
        h.drive_transfer(&id, TransferStep::State(TransferState::Requested));
        h.drive_transfer(
            &id,
            TransferStep::Fail {
                end,
                exception: "Transfer rejected: File not shared.".to_string(),
            },
        );

        let outcome = h.poll_ok().await;

        assert_eq!(outcome.alternatives_queued, 1, "{end:?}");
        let song = h.song(&sid);
        assert_eq!(song.status, SongStatus::Queued);
        assert_eq!(
            song.slsk_username.as_ref().map(PeerUsername::as_str),
            Some(ALT_PEER)
        );
        assert_eq!(
            song.selected_filename.as_ref().map(RemotePath::as_str),
            Some(ALT_REMOTE)
        );
        assert_eq!(song.alt_source_count, 1);
        assert_eq!(failed_peers(&h, &sid), [PEER]);
        assert_eq!(enqueues_from(&h, ALT_PEER), 1);
        assert_eq!(removals_of(&h, &id), 1, "the failed row is removed");
    }
}

#[tokio::test]
async fn errored_and_timed_out_fail_at_once_on_the_third_attempt() {
    for end in [TransferEnd::Errored, TransferEnd::TimedOut] {
        let h = Harness::new();
        let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
        let id = h.enqueue(PEER, REMOTE, SIZE).await;
        h.offer(ALT_PEER, ALT_REMOTE, "mp3");
        h.drive_transfer(&id, TransferStep::State(TransferState::Requested));
        for _ in 0..2 {
            h.drive_transfer(
                &id,
                TransferStep::Fail {
                    end,
                    exception: "boom".to_string(),
                },
            );
            h.drive_transfer(&id, TransferStep::RetryWait);
        }
        h.drive_transfer(
            &id,
            TransferStep::Fail {
                end,
                exception: "boom".to_string(),
            },
        );
        assert_eq!(h.row(&id).attempts, 3);

        assert_eq!(h.poll_ok().await.alternatives_queued, 1, "{end:?}");
        assert_eq!(failed_peers(&h, &sid), [PEER]);
    }
}

#[tokio::test]
async fn a_retry_flash_below_three_attempts_is_confirmed_on_the_next_poll_before_it_fails() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let id = h.enqueue(PEER, REMOTE, SIZE).await;
    h.offer(ALT_PEER, ALT_REMOTE, "mp3");
    h.drive_transfer(&id, TransferStep::State(TransferState::Requested));
    h.drive_transfer(
        &id,
        TransferStep::Fail {
            end: TransferEnd::Errored,
            exception: "peer offline".to_string(),
        },
    );

    // The flash: seen once, then slskd's onRetry puts it back in its queue.
    assert_eq!(h.poll_ok().await.alternatives_queued, 0);
    h.drive_transfer(&id, TransferStep::RetryWait);
    assert_eq!(h.poll_ok().await.alternatives_queued, 0);
    assert_eq!(
        h.song(&sid)
            .slsk_username
            .as_ref()
            .map(PeerUsername::as_str),
        Some(PEER)
    );
    assert!(failed_peers(&h, &sid).is_empty());

    // A pre-retry failure (attempt 0 or 1) that stays put is terminal on the next poll.
    h.drive_transfer(
        &id,
        TransferStep::Fail {
            end: TransferEnd::TimedOut,
            exception: "timeout".to_string(),
        },
    );
    assert_eq!(
        h.poll_ok().await.alternatives_queued,
        0,
        "first sighting waits"
    );
    assert_eq!(
        h.poll_ok().await.alternatives_queued,
        1,
        "second sighting fails"
    );
    assert_eq!(failed_peers(&h, &sid), [PEER]);
}

#[tokio::test]
async fn failures_wait_while_slskd_is_logged_out() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let id = h.enqueue(PEER, REMOTE, SIZE).await;
    h.offer(ALT_PEER, ALT_REMOTE, "mp3");
    h.drive_transfer(
        &id,
        TransferStep::Fail {
            end: TransferEnd::Rejected,
            exception: "denied".to_string(),
        },
    );
    h.slskd
        .set_server_state(ServerState::disconnected())
        .expect("logged out");

    let outcome = h.poll_ok().await;
    assert!(!outcome.stall_counters_advanced);
    assert_eq!(outcome.alternatives_queued, 0);
    assert_eq!(h.song(&sid).status, SongStatus::Queued);
    assert_eq!(
        removals_of(&h, &id),
        0,
        "the row of a waiting song stays listed"
    );

    h.slskd
        .set_server_state(ServerState::logged_in())
        .expect("logged in");
    assert_eq!(h.poll_ok().await.alternatives_queued, 1);
}

#[tokio::test]
async fn an_alternative_for_a_lossless_target_skips_lossy_results() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE_FLAC, "flac");
    let id = h.enqueue(PEER, REMOTE_FLAC, SIZE).await;
    h.offer(ALT_PEER, ALT_REMOTE, "mp3");
    h.drive_transfer(
        &id,
        TransferStep::Fail {
            end: TransferEnd::Rejected,
            exception: "denied".to_string(),
        },
    );

    let started = h.clock.now_utc();
    let outcome = h.poll_ok().await;

    assert_eq!(outcome.alternatives_queued, 0);
    assert_eq!(outcome.stalled, 1);
    assert_eq!(h.song(&sid).status, SongStatus::Stalled);
    let searches = h.slskd.recorded_searches().expect("searches");
    assert_eq!(
        searches.len(),
        2,
        "two queries for a title without parentheses: {searches:?}"
    );
    // Pacing contract rule 3: 2 s after each query that found no usable match.
    assert!(h.clock.now_utc() - started >= chrono::TimeDelta::seconds(4));
}

#[tokio::test]
async fn the_alternative_peer_cap_ends_in_stalled_waiting_and_every_failed_peer_is_excluded() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let mut id = h.enqueue(PEER, REMOTE, SIZE).await;
    let peers = ["alt-a", "alt-b", "alt-c"];
    for (round, peer) in peers.iter().enumerate() {
        // Every failed peer stays in the results, so only exclusion keeps it from coming back.
        let mut responses: Vec<SearchResponse> = std::iter::once(PEER)
            .chain(peers[..round].iter().copied())
            .map(|failed| response(failed, ALT_REMOTE, "mp3"))
            .collect();
        responses.push(response(peer, ALT_REMOTE, "mp3"));
        h.slskd
            .set_default_search_responses(responses)
            .expect("responses");
        h.drive_transfer(
            &id,
            TransferStep::Fail {
                end: TransferEnd::Rejected,
                exception: "denied".to_string(),
            },
        );
        assert_eq!(h.poll_ok().await.alternatives_queued, 1);
        let song = h.song(&sid);
        assert_eq!(
            song.slsk_username.as_ref().map(PeerUsername::as_str),
            Some(*peer)
        );
        id = h
            .slskd
            .active_transfers()
            .expect("active")
            .into_iter()
            .find(|row| row.username.as_str() == *peer)
            .expect("alternative transfer")
            .id;
    }
    h.drive_transfer(
        &id,
        TransferStep::Fail {
            end: TransferEnd::Rejected,
            exception: "denied".to_string(),
        },
    );

    let outcome = h.poll_ok().await;

    assert_eq!(outcome.alternatives_queued, 0);
    assert_eq!(outcome.stalled, 1);
    let song = h.song(&sid);
    assert_eq!(song.status, SongStatus::StalledWaiting);
    assert_eq!(
        song.alt_source_count,
        i64::from(pacing::MAX_ALTERNATIVE_SOURCES)
    );
    assert_eq!(failed_peers(&h, &sid), ["alt-a", "alt-b", "alt-c", PEER]);
}

// ---------------------------------------------------------------------------------------------
// Active-time stall counters
// ---------------------------------------------------------------------------------------------

/// Bare `"Queued"` and bare `"Completed"` are slskd's
/// fallbacks for a malfunction. Every queued or in-progress state without byte progress adds
/// active time; bare `"Completed"` has no disposition, so it is logged and left alone.
#[tokio::test]
async fn every_active_state_without_progress_adds_active_time_and_bare_completed_is_left_alone() {
    let interval = Duration::from_secs(60);
    let h = Harness::with_poll_interval(interval);
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let id = h.enqueue(PEER, REMOTE, SIZE).await;
    h.drive_transfer(&id, TransferStep::State(TransferState::Requested));
    h.poll_ok().await; // Records the starting byte count.

    let mut expected: i64 = 0;
    for state in [
        TransferState::QueuedLocally,
        TransferState::QueuedRemotely,
        TransferState::Queued,
        TransferState::Initializing,
        TransferState::InProgress,
    ] {
        h.drive_transfer(&id, TransferStep::State(state.clone()));
        h.clock.advance(interval);
        h.poll_ok().await;
        expected += 60;
        let song = h.song(&sid);
        assert_eq!(song.stall_active_secs, expected, "{state:?}");
        assert_eq!(song.status, SongStatus::Queued, "{state:?}");
    }

    h.drive_transfer(
        &id,
        TransferStep::State(TransferState::Completed(TransferEnd::Unspecified)),
    );
    h.clock.advance(interval);
    let service = h.service.clone();
    let (result, lines) = soulsync_test_support::capture_tracing_async(async move {
        service.run_poll_cycle(&CancelToken::new()).await
    })
    .await;

    let outcome = result.expect("poll");
    assert!(!lines.is_empty(), "captured at least one line");
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("WARN soulsync_sync::transfers")
                && line.contains("Completed")),
        "{lines:?}"
    );
    assert_eq!(outcome.alternatives_queued, 0);
    assert_eq!(h.song(&sid).status, SongStatus::Queued);
    assert_eq!(removals_of(&h, &id), 0);
}

#[tokio::test]
async fn a_track_without_byte_progress_for_24_hours_of_active_time_is_cancelled_and_replaced() {
    let interval = Duration::from_secs(60 * 60);
    let h = Harness::with_poll_interval(interval);
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let id = h.enqueue(PEER, REMOTE, SIZE).await;
    // The alternative shares the remote path, so the cancelled row stays a tracked file name and
    // only SoulSync's record of its own cancel removes it.
    h.offer(ALT_PEER, REMOTE, "mp3");
    h.drive_transfer(&id, TransferStep::State(TransferState::QueuedRemotely));

    h.poll_ok().await; // Records the starting byte count.
    for hour in 1..24 {
        h.clock.advance(interval);
        assert_eq!(h.poll_ok().await.alternatives_queued, 0, "hour {hour}");
        assert_eq!(h.song(&sid).stall_active_secs, hour * 3600);
    }
    // Byte progress resets the counter.
    h.drive_transfer(
        &id,
        TransferStep::Progress {
            bytes_transferred: 10,
        },
    );
    h.clock.advance(interval);
    h.poll_ok().await;
    assert_eq!(h.song(&sid).stall_active_secs, 0);
    for _ in 1..24 {
        h.clock.advance(interval);
        h.poll_ok().await;
    }
    assert_eq!(enqueues_from(&h, ALT_PEER), 0);

    h.clock.advance(interval);
    let outcome = h.poll_ok().await;

    assert_eq!(outcome.alternatives_queued, 1);
    let old = h.row(&id);
    assert_eq!(
        old.state, "Completed, Cancelled",
        "SoulSync cancelled the stalled transfer"
    );
    assert_eq!(removals_of(&h, &id), 1);
    let song = h.song(&sid);
    assert_eq!(
        song.slsk_username.as_ref().map(PeerUsername::as_str),
        Some(ALT_PEER)
    );
    assert_eq!(song.stall_active_secs, 0);

    // slskd lists the cancelled row until a second remove.
    h.clock.advance(interval);
    h.poll_ok().await;
    assert_eq!(removals_of(&h, &id), 2);
    assert!(h.row(&id).removed);
}

#[tokio::test]
async fn sleep_restart_and_logged_out_gaps_add_at_most_one_poll_interval() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let id = h.enqueue(PEER, REMOTE, SIZE).await;
    h.drive_transfer(&id, TransferStep::State(TransferState::QueuedRemotely));
    let interval_secs = i64::try_from(pacing::ACTIVE_POLL_INTERVAL.as_secs()).expect("secs");

    h.poll_ok().await;
    h.clock.advance(pacing::ACTIVE_POLL_INTERVAL);
    h.poll_ok().await;
    assert_eq!(h.song(&sid).stall_active_secs, interval_secs);

    // The Mac sleeps for 48 hours.
    h.clock.advance(Duration::from_secs(48 * 60 * 60));
    assert!(h.poll_ok().await.stall_counters_advanced);
    assert_eq!(
        h.song(&sid).stall_active_secs,
        2 * interval_secs,
        "a sleep adds one tick"
    );

    // slskd is logged out for 30 hours of ticks.
    h.slskd
        .set_server_state(ServerState::disconnected())
        .expect("logged out");
    for _ in 0..30 {
        h.clock.advance(Duration::from_secs(60 * 60));
        assert!(!h.poll_ok().await.stall_counters_advanced);
    }
    assert_eq!(
        h.song(&sid).stall_active_secs,
        2 * interval_secs,
        "frozen while logged out"
    );
    h.slskd
        .set_server_state(ServerState::logged_in())
        .expect("logged in");
    h.clock.advance(pacing::ACTIVE_POLL_INTERVAL);
    h.poll_ok().await;
    assert_eq!(h.song(&sid).stall_active_secs, 3 * interval_secs);

    // A new service is the app after a restart: it reads the counter back.
    let restarted = TransfersService::new(TransfersDeps {
        slskd: h.slskd.clone(),
        lifecycle: h.lifecycle.clone(),
        staging: StagingIndex::new(StagingRoot::open(&h.downloads).expect("root"), None),
        clock: h.clock.clone(),
        events: h.events.clone(),
        poll_interval: pacing::ACTIVE_POLL_INTERVAL,
        search_gate: SearchGate::new(h.clock.clone()),
    });
    h.clock.advance(Duration::from_secs(5 * 24 * 60 * 60));
    h.drive(async move { restarted.run_poll_cycle(&CancelToken::new()).await })
        .await
        .expect("poll after restart");
    assert_eq!(h.song(&sid).stall_active_secs, 4 * interval_secs);
    assert_eq!(h.song(&sid).status, SongStatus::Queued);
}

// ---------------------------------------------------------------------------------------------
// slskd restarts
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn downloads_survive_an_slskd_restart_and_resume_under_their_new_ids() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let id = h.enqueue(PEER, REMOTE, SIZE).await;
    h.drive_transfer(
        &id,
        TransferStep::Progress {
            bytes_transferred: 1_000,
        },
    );
    h.poll_ok().await;

    h.slskd.simulate_restart().expect("restart");
    assert_eq!(
        h.row(&id).exception.as_deref(),
        Some("Application shut down")
    );
    for _ in 0..3 {
        let outcome = h.poll_ok().await;
        assert!(!outcome.stall_counters_advanced);
        assert_eq!(
            h.song(&sid).status,
            SongStatus::Queued,
            "a restart artifact is not a failure"
        );
    }
    assert_eq!(
        removals_of(&h, &id),
        0,
        "SoulSync leaves the row for slskd's re-enqueue"
    );

    assert_eq!(h.slskd.simulate_login_after_restart(&[]).expect("login"), 1);
    let new_id = h.slskd.active_transfers().expect("active")[0].id.clone();
    assert_ne!(new_id, id);
    h.poll_ok().await;
    assert_eq!(h.song(&sid).status, SongStatus::Queued);

    h.drive_transfer(
        &new_id,
        TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
    );
    h.stage("Pablo Honey/02 - Creep.mp3", SIZE);
    assert_eq!(h.poll_ok().await.tracks_downloaded, 1);
    assert!(h.row(&new_id).removed);
}

#[tokio::test]
async fn a_download_slskd_never_resumes_after_its_restart_is_enqueued_again_or_replaced() {
    let h = Harness::new();
    let resumed = h.queued_track("tf:resumed", PEER, REMOTE, "mp3");
    let resumed_id = h.enqueue(PEER, REMOTE, SIZE).await;
    let replaced = h.queued_track("tf:replaced", "offline-peer", REMOTE_FLAC, "mp3");
    let replaced_id = h.enqueue("offline-peer", REMOTE_FLAC, SIZE).await;
    h.offer(ALT_PEER, ALT_REMOTE, "mp3");
    h.slskd.simulate_restart().expect("restart");
    // Both peers were offline at slskd's first login, so slskd re-enqueued nothing.
    assert_eq!(
        h.slskd
            .simulate_login_after_restart(&[username(PEER), username("offline-peer")])
            .expect("login"),
        0
    );

    assert_eq!(
        h.poll_ok().await.alternatives_queued,
        0,
        "first sighting waits for slskd"
    );
    assert_eq!(
        enqueues_from(&h, PEER),
        1,
        "only the original enqueue so far"
    );

    // The second sighting: SoulSync enqueues the same file again. slskd refuses the second one.
    let base_enqueues = h.slskd.call_count(SlskdCall::Enqueue);
    h.slskd.refuse_next_call(
        SlskdCall::Enqueue,
        SlskdError::unavailable(UnavailableReason::HttpStatus(500), "peer offline"),
    );
    let outcome = h.poll_ok().await;

    assert!(h.slskd.call_count(SlskdCall::Enqueue) >= base_enqueues + 2);
    let songs = [(&resumed, &resumed_id), (&replaced, &replaced_id)];
    let reenqueued: Vec<_> = songs
        .iter()
        .filter(|(sid, _)| h.song(sid).alt_source_count == 0)
        .collect();
    let moved: Vec<_> = songs
        .iter()
        .filter(|(sid, _)| h.song(sid).alt_source_count == 1)
        .collect();
    assert_eq!(reenqueued.len(), 1, "one song resumed from its own peer");
    assert_eq!(
        moved.len(),
        1,
        "the refused one moved to an alternative peer"
    );
    assert_eq!(outcome.alternatives_queued, 1);
    let (moved_sid, _) = moved[0];
    assert_eq!(
        h.song(moved_sid)
            .slsk_username
            .as_ref()
            .map(PeerUsername::as_str),
        Some(ALT_PEER)
    );
    let (kept_sid, _) = reenqueued[0];
    let kept = h.song(kept_sid);
    assert_eq!(kept.status, SongStatus::Queued);
    let kept_peer = kept.slsk_username.expect("peer");
    assert!(h
        .slskd
        .active_transfers()
        .expect("active")
        .iter()
        .any(|row| row.username == kept_peer));
}

// ---------------------------------------------------------------------------------------------
// Albums
// ---------------------------------------------------------------------------------------------

fn album_files(names: &[&str]) -> Vec<NewAlbumFile> {
    names
        .iter()
        .map(|name| NewAlbumFile {
            filename: remote_path(&format!(r"@@peer1\Music\Radiohead\Pablo Honey\{name}")),
            size: NonZeroU64::new(SIZE).expect("size"),
            extension: "flac".to_string(),
        })
        .collect()
}

async fn downloading_album(h: &Harness, id: &str, names: &[&str]) -> (SongId, Vec<TransferId>) {
    let sid = h.add_song(id, SearchMode::Album, None);
    h.lifecycle.begin_search(&sid).expect("begin search");
    let files = album_files(names);
    h.lifecycle
        .mark_downloading_album_from_search(&sid, &username(PEER), &files)
        .expect("downloading album");
    let mut ids = Vec::new();
    for file in &files {
        ids.push(h.enqueue(PEER, file.filename.as_str(), SIZE).await);
    }
    (sid, ids)
}

#[tokio::test]
async fn an_album_is_downloaded_once_every_file_is_staged_in_one_folder() {
    let h = Harness::new();
    let names = ["01 - You.flac", "02 - Creep.flac"];
    let (sid, ids) = downloading_album(&h, "dc:pablo", &names).await;
    h.drive_transfer(
        &ids[0],
        TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
    );
    h.stage("Pablo Honey/01 - You.flac", SIZE);
    h.drive_transfer(
        &ids[1],
        TransferStep::Progress {
            bytes_transferred: 5,
        },
    );

    assert_eq!(h.poll_ok().await.albums_downloaded, 0);
    assert_eq!(h.song(&sid).status, SongStatus::Downloading);
    assert!(h.row(&ids[0]).removed);

    h.drive_transfer(
        &ids[1],
        TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
    );
    h.stage("Pablo Honey/02 - Creep.flac", SIZE);
    assert_eq!(h.poll_ok().await.albums_downloaded, 1);

    let song = h.song(&sid);
    assert_eq!(song.status, SongStatus::Downloaded);
    let folder = h.downloads.join("Pablo Honey");
    assert_eq!(song.local_path.as_deref(), folder.to_str());
}

#[tokio::test]
async fn an_album_whose_files_sit_in_the_staging_root_is_never_marked_ready() {
    let h = Harness::new();
    let sid = h.add_song("dc:flat", SearchMode::Album, None);
    h.lifecycle.begin_search(&sid).expect("begin search");
    let files: Vec<NewAlbumFile> = ["01 - You.flac", "02 - Creep.flac"]
        .iter()
        .map(|name| NewAlbumFile {
            filename: remote_path(&format!(r"@@peer1\{name}")),
            size: NonZeroU64::new(SIZE).expect("size"),
            extension: "flac".to_string(),
        })
        .collect();
    h.lifecycle
        .mark_downloading_album_from_search(&sid, &username(PEER), &files)
        .expect("downloading album");
    for file in &files {
        let id = h.enqueue(PEER, file.filename.as_str(), SIZE).await;
        h.drive_transfer(
            &id,
            TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
        );
    }
    h.stage("01 - You.flac", SIZE);
    h.stage("02 - Creep.flac", SIZE);

    assert_eq!(h.poll_ok().await.albums_downloaded, 0);
    assert_eq!(h.song(&sid).status, SongStatus::Downloading);
}

fn fail_transfer(h: &Harness, id: &TransferId) {
    h.drive_transfer(
        id,
        TransferStep::Fail {
            end: TransferEnd::Aborted,
            exception: "Transfer aborted: size".to_string(),
        },
    );
}

fn album_file_rows(h: &Harness, sid: &SongId) -> Vec<AlbumFileRecord> {
    h.store().get_album_files(sid).expect("album files")
}

#[tokio::test]
async fn a_failed_album_file_waits_for_its_retry_and_the_album_keeps_its_other_files() {
    let h = Harness::new();
    let names = ["01 - You.flac", "02 - Creep.flac", "03 - How Do You.flac"];
    let (sid, ids) = downloading_album(&h, "dc:pablo", &names).await;
    h.drive_transfer(
        &ids[0],
        TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
    );
    let finished = h.stage("Pablo Honey/01 - You.flac", SIZE);
    h.drive_transfer(
        &ids[1],
        TransferStep::Progress {
            bytes_transferred: 5,
        },
    );
    fail_transfer(&h, &ids[2]);

    h.poll_ok().await;

    let song = h.song(&sid);
    assert_eq!(song.status, SongStatus::Downloading);
    assert_eq!(song.alt_source_count, 0);
    assert!(failed_peers(&h, &sid).is_empty(), "no peer is failed");
    let files = album_file_rows(&h, &sid);
    let statuses: Vec<AlbumFileStatus> = files.iter().map(|file| file.status).collect();
    assert_eq!(
        statuses,
        [
            AlbumFileStatus::Downloaded,
            AlbumFileStatus::Queued,
            AlbumFileStatus::Failed
        ]
    );
    assert_eq!(
        files[0].local_path.as_deref(),
        finished.to_str(),
        "the finished file keeps its row"
    );
    assert_eq!(
        removals_of(&h, &ids[1]),
        0,
        "the running file is not cancelled"
    );
    assert_eq!(h.row(&ids[1]).state, "InProgress");
    assert_eq!(enqueues_from(&h, PEER), names.len(), "no retry yet");
}

fn recorded_enqueues(h: &Harness) -> Vec<(String, Vec<EnqueueFileRequest>)> {
    h.slskd
        .recorded_enqueues()
        .expect("enqueues")
        .into_iter()
        .map(|enqueue| (enqueue.username.as_str().to_string(), enqueue.files))
        .collect()
}

#[tokio::test]
async fn a_failed_album_file_is_enqueued_again_from_the_same_peer_one_hour_after_it_failed() {
    let h = Harness::new();
    let names = ["01 - You.flac", "02 - Creep.flac"];
    let (sid, ids) = downloading_album(&h, "dc:pablo", &names).await;
    h.drive_transfer(
        &ids[0],
        TransferStep::Progress {
            bytes_transferred: 5,
        },
    );
    fail_transfer(&h, &ids[1]);
    h.poll_ok().await;
    let failed_at = h.clock.now_utc();
    let before = recorded_enqueues(&h).len();

    h.clock
        .set(failed_at + chrono::TimeDelta::minutes(59) + chrono::TimeDelta::seconds(59));
    h.poll_ok().await;
    assert_eq!(
        recorded_enqueues(&h).len(),
        before,
        "no retry at 59 minutes 59 seconds"
    );
    assert_eq!(album_file_rows(&h, &sid)[1].status, AlbumFileStatus::Failed);

    h.clock.set(failed_at + chrono::TimeDelta::hours(1));
    h.poll_ok().await;

    let enqueues = recorded_enqueues(&h);
    assert_eq!(enqueues.len(), before + 1, "exactly one retry at 1 hour");
    let remote = remote_path(&format!(
        r"@@peer1\Music\Radiohead\Pablo Honey\{}",
        names[1]
    ));
    assert_eq!(
        enqueues[before],
        (
            PEER.to_string(),
            vec![EnqueueFileRequest {
                filename: remote.clone(),
                size: NonZeroU64::new(SIZE).expect("size"),
            }]
        ),
        "the same peer, the same file, the recorded size"
    );
    let retried = &album_file_rows(&h, &sid)[1];
    assert_eq!(retried.status, AlbumFileStatus::Queued);
    assert_eq!(retried.retry_count, 1);
    assert!(h
        .slskd
        .active_transfers()
        .expect("active")
        .iter()
        .any(|row| row.filename == remote && row.id != ids[1]));
    assert_eq!(h.song(&sid).status, SongStatus::Downloading);
}

fn album_remote(name: &str) -> RemotePath {
    remote_path(&format!(r"@@peer1\Music\Radiohead\Pablo Honey\{name}"))
}

fn current_transfer(h: &Harness, remote: &RemotePath) -> TransferId {
    h.slskd
        .active_transfers()
        .expect("active")
        .into_iter()
        .find(|row| row.username.as_str() == PEER && row.filename == *remote)
        .expect("a listed transfer")
        .id
}

async fn poll_an_hour_later(h: &Harness) {
    h.clock.advance(pacing::ALBUM_FILE_RETRY_WAIT);
    h.poll_ok().await;
}

#[tokio::test]
async fn an_album_file_that_fails_after_its_third_retry_cancels_the_rest_and_resets_the_album_for_another_peer(
) {
    let h = Harness::new();
    let names = ["01 - You.flac", "02 - Creep.flac"];
    let (sid, ids) = downloading_album(&h, "dc:pablo", &names).await;
    h.drive_transfer(
        &ids[0],
        TransferStep::Progress {
            bytes_transferred: 5,
        },
    );
    fail_transfer(&h, &ids[1]);
    h.poll_ok().await;
    for retry in 1..=3u32 {
        poll_an_hour_later(&h).await;
        assert_eq!(album_file_rows(&h, &sid)[1].retry_count, retry);
        fail_transfer(&h, &current_transfer(&h, &album_remote(names[1])));
        if retry < 3 {
            h.poll_ok().await;
            assert_eq!(
                h.song(&sid).status,
                SongStatus::Downloading,
                "retry {retry}"
            );
        }
    }

    let ((), lines) = capture_tracing_async(async {
        h.service
            .run_poll_cycle(&CancelToken::new())
            .await
            .expect("poll cycle");
    })
    .await;

    let song = h.song(&sid);
    assert_eq!(song.status, SongStatus::New);
    assert_eq!(song.alt_source_count, 1);
    assert_eq!(failed_peers(&h, &sid), [PEER]);
    assert!(album_file_rows(&h, &sid).is_empty());
    assert_eq!(
        h.row(&ids[0]).state,
        "Completed, Cancelled",
        "the running file is cancelled"
    );
    let reset: Vec<&String> = lines
        .iter()
        .filter(|line| line.contains("album failed or stalled"))
        .collect();
    assert_eq!(reset.len(), 1, "{lines:#?}");
    assert!(reset[0].starts_with("WARN "), "{}", reset[0]);
    assert!(
        reset[0].contains("reason=an album file failed after 3 retries"),
        "{}",
        reset[0]
    );
}

#[tokio::test]
async fn a_retried_album_file_that_finishes_completes_the_album_with_its_kept_files() {
    let h = Harness::new();
    let names = ["01 - You.flac", "02 - Creep.flac"];
    let (sid, ids) = downloading_album(&h, "dc:pablo", &names).await;
    h.drive_transfer(
        &ids[0],
        TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
    );
    let kept = h.stage("Pablo Honey/01 - You.flac", SIZE);
    fail_transfer(&h, &ids[1]);
    h.poll_ok().await;
    poll_an_hour_later(&h).await;

    let retried = current_transfer(&h, &album_remote(names[1]));
    h.drive_transfer(
        &retried,
        TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
    );
    let finished = h.stage("Pablo Honey/02 - Creep.flac", SIZE);
    assert_eq!(h.poll_ok().await.albums_downloaded, 1);

    let song = h.song(&sid);
    assert_eq!(song.status, SongStatus::Downloaded);
    assert_eq!(
        song.local_path.as_deref(),
        h.downloads.join("Pablo Honey").to_str()
    );
    let paths: Vec<Option<String>> = album_file_rows(&h, &sid)
        .into_iter()
        .map(|file| file.local_path)
        .collect();
    assert_eq!(
        paths,
        [
            kept.to_str().map(str::to_string),
            finished.to_str().map(str::to_string)
        ]
    );
}

#[tokio::test]
async fn each_album_file_counts_its_own_retries() {
    let h = Harness::new();
    let names = ["01 - You.flac", "02 - Creep.flac"];
    let (sid, ids) = downloading_album(&h, "dc:pablo", &names).await;
    fail_transfer(&h, &ids[0]);
    fail_transfer(&h, &ids[1]);
    h.poll_ok().await;
    poll_an_hour_later(&h).await;
    for _ in 0..2 {
        fail_transfer(&h, &current_transfer(&h, &album_remote(names[0])));
        h.poll_ok().await;
        poll_an_hour_later(&h).await;
    }
    let counts: Vec<u32> = album_file_rows(&h, &sid)
        .iter()
        .map(|file| file.retry_count)
        .collect();
    assert_eq!(counts, [3, 1]);

    fail_transfer(&h, &current_transfer(&h, &album_remote(names[1])));
    h.poll_ok().await;

    assert_eq!(
        h.song(&sid).status,
        SongStatus::Downloading,
        "the second file still has 2 retries"
    );
    let statuses: Vec<AlbumFileStatus> = album_file_rows(&h, &sid)
        .iter()
        .map(|file| file.status)
        .collect();
    assert_eq!(statuses, [AlbumFileStatus::Queued, AlbumFileStatus::Failed]);
}

async fn album_with_a_retry_due(h: &Harness) -> (SongId, RemotePath) {
    let names = ["01 - You.flac", "02 - Creep.flac"];
    let (sid, ids) = downloading_album(h, "dc:pablo", &names).await;
    h.drive_transfer(
        &ids[0],
        TransferStep::Progress {
            bytes_transferred: 5,
        },
    );
    fail_transfer(h, &ids[1]);
    h.poll_ok().await;
    h.clock.advance(pacing::ALBUM_FILE_RETRY_WAIT);
    (sid, album_remote(names[1]))
}

async fn poll_capturing(h: &Harness) -> Vec<String> {
    let ((), lines) = capture_tracing_async(async {
        h.service
            .run_poll_cycle(&CancelToken::new())
            .await
            .expect("poll cycle");
    })
    .await;
    lines
}

fn peer_offline() -> SlskdError {
    SlskdError::unavailable(UnavailableReason::HttpStatus(500), "peer offline")
}

#[tokio::test]
async fn no_album_file_retry_is_enqueued_while_slskd_is_logged_out() {
    let h = Harness::new();
    let (sid, _) = album_with_a_retry_due(&h).await;
    let before = recorded_enqueues(&h).len();
    h.slskd
        .set_server_state(ServerState::disconnected())
        .expect("logged out");

    h.poll_ok().await;
    poll_an_hour_later(&h).await;

    assert_eq!(
        recorded_enqueues(&h).len(),
        before,
        "no retry while logged out"
    );
    let waiting = &album_file_rows(&h, &sid)[1];
    assert_eq!(waiting.status, AlbumFileStatus::Failed);
    assert_eq!(waiting.retry_count, 0);

    h.slskd
        .set_server_state(ServerState::logged_in())
        .expect("logged in");
    h.poll_ok().await;

    assert_eq!(
        recorded_enqueues(&h).len(),
        before + 1,
        "the retry after login"
    );
    let retried = &album_file_rows(&h, &sid)[1];
    assert_eq!(retried.status, AlbumFileStatus::Queued);
    assert_eq!(retried.retry_count, 1);
}

#[tokio::test]
async fn a_retry_slskd_refuses_while_logged_in_is_used() {
    let h = Harness::new();
    let (sid, remote) = album_with_a_retry_due(&h).await;
    h.slskd.refuse_next_call(SlskdCall::Enqueue, peer_offline());

    let lines = poll_capturing(&h).await;

    let refused = &album_file_rows(&h, &sid)[1];
    assert_eq!(refused.status, AlbumFileStatus::Failed);
    assert_eq!(refused.retry_count, 1, "the refused retry is used");
    assert_eq!(h.song(&sid).status, SongStatus::Downloading);
    let warn: Vec<&String> = lines
        .iter()
        .filter(|line| line.contains("album file retry refused"))
        .collect();
    assert_eq!(warn.len(), 1, "{lines:#?}");
    for field in [
        "WARN ",
        "song_id=dc:pablo",
        "peer=peer one",
        "file=02 - Creep.flac",
        "retry=1",
        "of=3",
        "cause=",
    ] {
        assert!(warn[0].contains(field), "{field} in {}", warn[0]);
    }

    let scheduled = lines_with(&lines, "album file retry scheduled");
    assert_eq!(scheduled.len(), 1, "{lines:#?}");
    assert_fields(scheduled[0], &["INFO ", "retry=2", "of=3", "not_before="]);

    let before = recorded_enqueues(&h).len();
    h.poll_ok().await;
    assert_eq!(
        recorded_enqueues(&h).len(),
        before,
        "the wait starts again after a refused retry"
    );
    poll_an_hour_later(&h).await;
    let retried = &album_file_rows(&h, &sid)[1];
    assert_eq!(retried.status, AlbumFileStatus::Queued);
    assert_eq!(retried.retry_count, 2);
    current_transfer(&h, &remote);
}

#[tokio::test]
async fn a_retry_enqueue_error_that_does_not_come_from_the_peer_is_not_used() {
    let errors = [
        SlskdError::rate_limited(Some(Duration::from_secs(1)), "Too Many Requests"),
        SlskdError::unavailable(UnavailableReason::TimedOut, "timed out"),
        SlskdError::unavailable(UnavailableReason::Unreachable, "connection refused"),
        SlskdError::unavailable(
            UnavailableReason::LoggedOut { server_state: None },
            "logged out",
        ),
        SlskdError::Protocol {
            endpoint: "POST /api/v0/transfers/downloads/{username}",
            detail: "unexpected body".to_string(),
        },
    ];
    for error in errors {
        let h = Harness::new();
        let (sid, remote) = album_with_a_retry_due(&h).await;
        let failed_at = album_file_rows(&h, &sid)[1].date_failed.clone();
        h.slskd.refuse_next_call(SlskdCall::Enqueue, error.clone());

        h.poll_ok().await;

        let waiting = &album_file_rows(&h, &sid)[1];
        assert_eq!(waiting.status, AlbumFileStatus::Failed, "{error}");
        assert_eq!(waiting.retry_count, 0, "the retry is not used: {error}");
        assert_eq!(waiting.date_failed, failed_at, "{error}");

        h.poll_ok().await;
        let retried = &album_file_rows(&h, &sid)[1];
        assert_eq!(retried.status, AlbumFileStatus::Queued, "{error}");
        assert_eq!(retried.retry_count, 1, "the file stayed due: {error}");
        current_transfer(&h, &remote);
    }
}

fn bad_request() -> SlskdError {
    SlskdError::Rejected {
        status: Some(400),
        detail: "bad request".to_string(),
    }
}

#[tokio::test]
async fn a_retry_slskd_rejects_as_a_bad_request_while_logged_in_is_used() {
    let h = Harness::new();
    let (sid, _) = album_with_a_retry_due(&h).await;
    h.slskd.refuse_next_call(SlskdCall::Enqueue, bad_request());

    let lines = poll_capturing(&h).await;

    let refused = &album_file_rows(&h, &sid)[1];
    assert_eq!(refused.status, AlbumFileStatus::Failed);
    assert_eq!(refused.retry_count, 1, "the rejected retry is used");
    assert_eq!(lines_with(&lines, "album file retry refused").len(), 1);
    let before = recorded_enqueues(&h).len();
    h.poll_ok().await;
    assert_eq!(
        recorded_enqueues(&h).len(),
        before,
        "the wait starts again after a rejected retry"
    );
}

#[tokio::test]
async fn an_album_whose_every_retry_slskd_rejects_as_a_bad_request_resets_after_3_retries() {
    let h = Harness::new();
    let (sid, _) = album_with_a_retry_due(&h).await;
    h.slskd
        .refuse_every_call(SlskdCall::Enqueue, Some(bad_request()));
    let before = h.slskd.call_count(SlskdCall::Enqueue);

    h.poll_ok().await;
    for retry in 2..=3u32 {
        assert_eq!(
            h.song(&sid).status,
            SongStatus::Downloading,
            "retry {retry}"
        );
        poll_an_hour_later(&h).await;
    }

    assert_eq!(h.slskd.call_count(SlskdCall::Enqueue) - before, 3);
    let song = h.song(&sid);
    assert_eq!(song.status, SongStatus::New);
    assert_eq!(failed_peers(&h, &sid), [PEER]);
    assert!(album_file_rows(&h, &sid).is_empty());
}

#[tokio::test]
async fn a_retry_slskd_lists_as_failed_in_its_enqueue_answer_is_used() {
    let h = Harness::new();
    let (sid, remote) = album_with_a_retry_due(&h).await;
    h.slskd
        .fail_enqueues_of(username(PEER), remote.clone())
        .expect("fail enqueues");

    let lines = poll_capturing(&h).await;

    let refused = &album_file_rows(&h, &sid)[1];
    assert_eq!(refused.status, AlbumFileStatus::Failed);
    assert_eq!(refused.retry_count, 1, "the failed retry is used");
    assert_eq!(lines_with(&lines, "album file retry refused").len(), 1);
    assert!(h
        .slskd
        .active_transfers()
        .expect("active")
        .iter()
        .all(|row| row.filename != remote));
}

#[tokio::test]
async fn a_skipped_retry_whose_download_list_cannot_be_read_stays_due() {
    let h = Harness::new();
    let (sid, remote) = album_with_a_retry_due(&h).await;
    h.enqueue(PEER, remote.as_str(), SIZE).await;
    h.slskd
        .set_call_delay(SlskdCall::Enqueue, Some(Duration::from_secs(1)));
    let service = h.service.clone();
    let cycle = tokio::spawn(async move { service.run_poll_cycle(&CancelToken::new()).await });
    while h.clock.pending_waiters() == 0 {
        tokio::task::yield_now().await;
    }
    h.slskd.refuse_next_call(
        SlskdCall::GetDownloads,
        SlskdError::unavailable(UnavailableReason::TimedOut, "timed out"),
    );
    h.clock.advance_to_next_deadline();
    cycle.await.expect("task").expect("poll cycle");

    let waiting = &album_file_rows(&h, &sid)[1];
    assert_eq!(waiting.status, AlbumFileStatus::Failed);
    assert_eq!(waiting.retry_count, 0);
    assert!(waiting.retry().is_some());

    h.poll_ok().await;

    let retried = &album_file_rows(&h, &sid)[1];
    assert_eq!(retried.status, AlbumFileStatus::Queued);
    assert_eq!(retried.retry_count, 1);
}

#[tokio::test]
async fn a_retry_slskd_skips_because_the_file_is_already_in_progress_is_recorded() {
    let h = Harness::new();
    let (sid, remote) = album_with_a_retry_due(&h).await;
    h.enqueue(PEER, remote.as_str(), SIZE).await;

    let lines = poll_capturing(&h).await;

    let retried = &album_file_rows(&h, &sid)[1];
    assert_eq!(retried.status, AlbumFileStatus::Queued);
    assert_eq!(retried.retry_count, 1);
    assert_eq!(h.song(&sid).status, SongStatus::Downloading);
    let enqueued = lines_with(&lines, "album file retry enqueued");
    assert_eq!(enqueued.len(), 1, "{lines:#?}");
    assert_fields(enqueued[0], &["retry=1", "joined=true"]);
}

#[tokio::test]
async fn a_retry_refused_because_slskd_lost_its_login_is_not_used() {
    let h = Harness::new();
    let (sid, _) = album_with_a_retry_due(&h).await;
    h.slskd
        .set_call_delay(SlskdCall::Enqueue, Some(Duration::from_secs(1)));
    let service = h.service.clone();
    let cycle = tokio::spawn(async move { service.run_poll_cycle(&CancelToken::new()).await });
    while h.clock.pending_waiters() == 0 {
        tokio::task::yield_now().await;
    }
    h.slskd
        .set_server_state(ServerState::disconnected())
        .expect("logged out");
    h.clock.advance_to_next_deadline();
    cycle.await.expect("task").expect("poll cycle");

    let waiting = &album_file_rows(&h, &sid)[1];
    assert_eq!(waiting.status, AlbumFileStatus::Failed);
    assert_eq!(waiting.retry_count, 0, "the retry is not used");

    h.slskd.set_call_delay(SlskdCall::Enqueue, None);
    h.slskd
        .set_server_state(ServerState::logged_in())
        .expect("logged in");
    h.poll_ok().await;
    let retried = &album_file_rows(&h, &sid)[1];
    assert_eq!(retried.status, AlbumFileStatus::Queued);
    assert_eq!(retried.retry_count, 1, "the file stayed due");
}

#[tokio::test]
async fn a_retry_slskd_answers_with_http_500_after_it_lost_its_login_is_not_used() {
    let h = Harness::new();
    let (sid, _) = album_with_a_retry_due(&h).await;
    h.slskd
        .set_call_delay(SlskdCall::Enqueue, Some(Duration::from_secs(1)));
    h.slskd.refuse_next_call(SlskdCall::Enqueue, peer_offline());
    let service = h.service.clone();
    let cycle = tokio::spawn(async move { service.run_poll_cycle(&CancelToken::new()).await });
    while h.clock.pending_waiters() == 0 {
        tokio::task::yield_now().await;
    }
    h.slskd
        .set_server_state(ServerState::disconnected())
        .expect("logged out");
    h.clock.advance_to_next_deadline();
    cycle.await.expect("task").expect("poll cycle");

    let waiting = &album_file_rows(&h, &sid)[1];
    assert_eq!(waiting.status, AlbumFileStatus::Failed);
    assert_eq!(waiting.retry_count, 0, "the retry is not used");

    h.slskd.set_call_delay(SlskdCall::Enqueue, None);
    h.slskd
        .set_server_state(ServerState::logged_in())
        .expect("logged in");
    h.poll_ok().await;
    let retried = &album_file_rows(&h, &sid)[1];
    assert_eq!(retried.status, AlbumFileStatus::Queued);
    assert_eq!(retried.retry_count, 1, "the file stayed due");
}

#[tokio::test]
async fn an_album_file_slskd_refuses_to_enqueue_again_after_its_restart_waits_for_its_first_retry()
{
    let h = Harness::new();
    let names = ["01 - You.flac", "02 - Creep.flac"];
    let (sid, _) = downloading_album(&h, "dc:pablo", &names).await;
    h.slskd.simulate_restart().expect("restart");
    assert_eq!(
        h.slskd
            .simulate_login_after_restart(&[username(PEER)])
            .expect("login"),
        0
    );
    h.poll_ok().await;
    h.slskd.refuse_next_call(SlskdCall::Enqueue, peer_offline());

    let lines = poll_capturing(&h).await;

    let failed_at = h.clock.now_utc();
    let song = h.song(&sid);
    assert_eq!(song.status, SongStatus::Downloading);
    assert_eq!(song.alt_source_count, 0);
    assert!(failed_peers(&h, &sid).is_empty(), "no peer is failed");
    let files = album_file_rows(&h, &sid);
    let statuses: Vec<AlbumFileStatus> = files.iter().map(|file| file.status).collect();
    assert_eq!(statuses, [AlbumFileStatus::Failed, AlbumFileStatus::Queued]);
    assert!(
        files[0].date_failed.is_some(),
        "the failure time is recorded"
    );
    assert_eq!(
        files[0].retry(),
        Some(AlbumFileRetry::Scheduled {
            number: 1,
            not_before: failed_at + chrono::TimeDelta::hours(1),
        })
    );
    let scheduled = lines_with(&lines, "album file retry scheduled");
    assert_eq!(scheduled.len(), 1, "{lines:#?}");
    assert_fields(
        scheduled[0],
        &["INFO ", "file=01 - You.flac", "retry=1", "of=3"],
    );

    let before = recorded_enqueues(&h).len();
    poll_an_hour_later(&h).await;

    let enqueues = recorded_enqueues(&h);
    assert_eq!(enqueues.len(), before + 1, "retry 1 an hour later");
    assert_eq!(
        enqueues[before],
        (
            PEER.to_string(),
            vec![EnqueueFileRequest {
                filename: album_remote(names[0]),
                size: NonZeroU64::new(SIZE).expect("size"),
            }]
        )
    );
    let retried = &album_file_rows(&h, &sid)[0];
    assert_eq!(retried.status, AlbumFileStatus::Queued);
    assert_eq!(retried.retry_count, 1);
    assert_eq!(h.song(&sid).status, SongStatus::Downloading);
}

#[tokio::test]
async fn a_retry_enqueued_for_an_album_that_lost_its_files_meanwhile_is_cancelled() {
    let h = Harness::new();
    let (sid, remote) = album_with_a_retry_due(&h).await;
    h.slskd
        .set_call_delay(SlskdCall::Enqueue, Some(Duration::from_secs(1)));
    let service = h.service.clone();
    let cycle = tokio::spawn(async move { service.run_poll_cycle(&CancelToken::new()).await });
    while h.clock.pending_waiters() == 0 {
        tokio::task::yield_now().await;
    }
    h.lifecycle.retry_song(&sid).expect("retry");
    h.clock.advance_to_next_deadline();
    cycle.await.expect("task").expect("poll cycle");

    assert_eq!(h.song(&sid).status, SongStatus::New);
    assert!(album_file_rows(&h, &sid).is_empty());
    assert!(
        h.slskd
            .active_transfers()
            .expect("active")
            .iter()
            .all(|row| row.filename != remote),
        "the retry's new transfer is cancelled"
    );
}

#[tokio::test]
async fn a_retry_enqueued_for_an_album_removed_meanwhile_is_cancelled() {
    let h = Harness::new();
    let (sid, remote) = album_with_a_retry_due(&h).await;
    h.slskd
        .set_call_delay(SlskdCall::Enqueue, Some(Duration::from_secs(1)));
    let service = h.service.clone();
    let cycle = tokio::spawn(async move { service.run_poll_cycle(&CancelToken::new()).await });
    while h.clock.pending_waiters() == 0 {
        tokio::task::yield_now().await;
    }
    h.page.delete_download(&sid).await.expect("remove");
    h.clock.advance_to_next_deadline();
    cycle.await.expect("task").expect("poll cycle");

    assert_eq!(h.song(&sid).status, SongStatus::Removed);
    assert!(
        h.slskd
            .active_transfers()
            .expect("active")
            .iter()
            .all(|row| row.filename != remote),
        "the retry's new transfer is cancelled"
    );
}

fn record_no_size(h: &Harness, sid: &SongId, remote: &RemotePath) {
    h.db.transaction(|tx| {
        tx.execute(
            "UPDATE album_files SET size = 0 WHERE source_id = ?1 AND filename = ?2",
            params![sid.as_str(), remote.as_str()],
        )?;
        Ok::<_, AppDbError>(())
    })
    .expect("no recorded size");
}

fn clear_failure_time(h: &Harness, sid: &SongId, remote: &RemotePath) {
    h.db.transaction(|tx| {
        tx.execute(
            "UPDATE album_files SET date_failed = NULL WHERE source_id = ?1 AND filename = ?2",
            params![sid.as_str(), remote.as_str()],
        )?;
        Ok::<_, AppDbError>(())
    })
    .expect("no failure time");
}

#[tokio::test]
async fn a_refused_last_retry_resets_the_album_without_enqueueing_its_other_due_file() {
    let h = Harness::new();
    let names = ["01 - You.flac", "02 - Creep.flac"];
    let (sid, ids) = downloading_album(&h, "dc:pablo", &names).await;
    fail_transfer(&h, &ids[0]);
    fail_transfer(&h, &ids[1]);
    h.poll_ok().await;
    for _ in 0..2 {
        poll_an_hour_later(&h).await;
        for name in names {
            fail_transfer(&h, &current_transfer(&h, &album_remote(name)));
        }
        h.poll_ok().await;
    }
    let counts: Vec<u32> = album_file_rows(&h, &sid)
        .iter()
        .map(|file| file.retry_count)
        .collect();
    assert_eq!(counts, [2, 2], "both files wait for their third retry");
    let calls = h.slskd.call_count(SlskdCall::Enqueue);
    h.slskd.refuse_next_call(SlskdCall::Enqueue, peer_offline());

    poll_an_hour_later(&h).await;

    assert_eq!(
        h.slskd.call_count(SlskdCall::Enqueue),
        calls + 1,
        "only the refused enqueue; the second file is not enqueued for the reset to cancel"
    );
    let song = h.song(&sid);
    assert_eq!(song.status, SongStatus::New);
    assert_eq!(failed_peers(&h, &sid), [PEER]);
}

#[tokio::test]
async fn a_reset_after_a_refused_last_retry_cancels_a_retry_enqueued_in_the_same_poll() {
    let h = Harness::new();
    let names = ["01 - You.flac", "02 - Creep.flac"];
    let (sid, ids) = downloading_album(&h, "dc:pablo", &names).await;
    fail_transfer(&h, &ids[1]);
    h.poll_ok().await;
    for _ in 0..2 {
        poll_an_hour_later(&h).await;
        fail_transfer(&h, &current_transfer(&h, &album_remote(names[1])));
        h.poll_ok().await;
    }
    fail_transfer(&h, &ids[0]);
    h.poll_ok().await;
    let counts: Vec<u32> = album_file_rows(&h, &sid)
        .iter()
        .map(|file| file.retry_count)
        .collect();
    assert_eq!(counts, [0, 2]);
    h.clock.advance(pacing::ALBUM_FILE_RETRY_WAIT);
    let calls = h.slskd.call_count(SlskdCall::Enqueue);
    h.slskd
        .set_call_delay(SlskdCall::Enqueue, Some(Duration::from_secs(1)));
    let service = h.service.clone();
    let cycle = tokio::spawn(async move { service.run_poll_cycle(&CancelToken::new()).await });
    while h.clock.pending_waiters() == 0 {
        tokio::task::yield_now().await;
    }
    h.slskd.refuse_next_call(SlskdCall::Enqueue, peer_offline());
    while !cycle.is_finished() {
        if h.clock.pending_waiters() > 0 {
            h.clock.advance_to_next_deadline();
        }
        tokio::task::yield_now().await;
    }
    cycle.await.expect("task").expect("poll cycle");

    assert_eq!(
        h.slskd.call_count(SlskdCall::Enqueue),
        calls + 2,
        "the first file's retry is enqueued, the second file's last retry is refused"
    );
    assert_eq!(h.song(&sid).status, SongStatus::New);
    assert!(
        h.slskd
            .active_transfers()
            .expect("active")
            .iter()
            .all(|row| row.filename != album_remote(names[0])),
        "the reset cancels the first file's new transfer"
    );
}

#[tokio::test]
async fn a_crash_while_a_retry_is_enqueued_leaves_the_file_due() {
    let h = Harness::new();
    let (sid, remote) = album_with_a_retry_due(&h).await;
    h.slskd
        .set_call_delay(SlskdCall::Enqueue, Some(Duration::from_secs(1)));
    let service = h.service.clone();
    let cycle = tokio::spawn(async move { service.run_poll_cycle(&CancelToken::new()).await });
    while h.clock.pending_waiters() == 0 {
        tokio::task::yield_now().await;
    }
    cycle.abort();
    assert!(cycle.await.expect_err("aborted").is_cancelled());

    let waiting = &album_file_rows(&h, &sid)[1];
    assert_eq!(waiting.status, AlbumFileStatus::Failed);
    assert_eq!(waiting.retry_count, 0, "no retry is recorded");

    h.slskd.set_call_delay(SlskdCall::Enqueue, None);
    h.poll_ok().await;
    let retried = &album_file_rows(&h, &sid)[1];
    assert_eq!(retried.status, AlbumFileStatus::Queued);
    assert_eq!(retried.retry_count, 1, "the file stayed due");
    current_transfer(&h, &remote);
}

#[tokio::test]
async fn a_failed_album_file_from_before_sync_schema_v4_is_retried_an_hour_after_its_queue_time() {
    let h = Harness::new();
    let names = ["01 - You.flac", "02 - Creep.flac"];
    let queued_at = h.clock.now_utc();
    let (sid, ids) = downloading_album(&h, "dc:pablo", &names).await;
    h.drive_transfer(
        &ids[0],
        TransferStep::Progress {
            bytes_transferred: 5,
        },
    );
    h.clock.advance(Duration::from_secs(30 * 60));
    fail_transfer(&h, &ids[1]);
    h.poll_ok().await;
    clear_failure_time(&h, &sid, &album_remote(names[1]));
    let before = recorded_enqueues(&h).len();

    h.clock
        .set(queued_at + chrono::TimeDelta::minutes(59) + chrono::TimeDelta::seconds(59));
    h.poll_ok().await;
    assert_eq!(
        recorded_enqueues(&h).len(),
        before,
        "the queue time is not an hour old"
    );

    h.clock.set(queued_at + chrono::TimeDelta::hours(1));
    h.slskd
        .set_server_state(ServerState::disconnected())
        .expect("logged out");
    h.poll_ok().await;
    assert_eq!(
        recorded_enqueues(&h).len(),
        before,
        "no retry while logged out"
    );

    h.slskd
        .set_server_state(ServerState::logged_in())
        .expect("logged in");
    h.poll_ok().await;

    let enqueues = recorded_enqueues(&h);
    assert_eq!(
        enqueues.len(),
        before + 1,
        "the retry at the next logged-in cycle, 30 minutes after the failure"
    );
    assert_eq!(
        enqueues[before],
        (
            PEER.to_string(),
            vec![EnqueueFileRequest {
                filename: album_remote(names[1]),
                size: NonZeroU64::new(SIZE).expect("size"),
            }]
        )
    );
    let retried = &album_file_rows(&h, &sid)[1];
    assert_eq!(retried.status, AlbumFileStatus::Queued);
    assert_eq!(retried.retry_count, 1);
}

fn lines_with<'a>(lines: &'a [String], message: &str) -> Vec<&'a String> {
    lines.iter().filter(|line| line.contains(message)).collect()
}

fn assert_fields(line: &str, fields: &[&str]) {
    for field in fields {
        assert!(line.contains(field), "{field} in {line}");
    }
}

#[tokio::test]
async fn a_scheduled_and_an_enqueued_album_file_retry_each_write_one_info_line() {
    let h = Harness::new();
    let names = ["01 - You.flac", "02 - Creep.flac"];
    let (_, ids) = downloading_album(&h, "dc:pablo", &names).await;
    fail_transfer(&h, &ids[1]);

    let lines = poll_capturing(&h).await;

    let failed = lines_with(&lines, "album file failed");
    assert_eq!(failed.len(), 1, "{lines:#?}");
    assert_fields(
        failed[0],
        &[
            "WARN ",
            "song_id=dc:pablo",
            "peer=peer one",
            "file=02 - Creep.flac",
        ],
    );
    let scheduled = lines_with(&lines, "album file retry scheduled");
    assert_eq!(scheduled.len(), 1, "{lines:#?}");
    assert_fields(
        scheduled[0],
        &[
            "INFO ",
            "song_id=dc:pablo",
            "peer=peer one",
            "file=02 - Creep.flac",
            "retry=1",
            "of=3",
            "not_before=2026-12-07T13:00:00Z",
        ],
    );

    h.clock.advance(pacing::ALBUM_FILE_RETRY_WAIT);
    let lines = poll_capturing(&h).await;

    let enqueued = lines_with(&lines, "album file retry enqueued");
    assert_eq!(enqueued.len(), 1, "{lines:#?}");
    assert_fields(
        enqueued[0],
        &[
            "INFO ",
            "song_id=dc:pablo",
            "peer=peer one",
            "file=02 - Creep.flac",
            "retry=1",
            "of=3",
            "joined=false",
        ],
    );
    assert!(lines_with(&lines, "album file retry scheduled").is_empty());
}

#[tokio::test]
async fn an_album_without_byte_progress_for_7_days_of_active_time_is_reset() {
    let interval = Duration::from_secs(6 * 60 * 60);
    let h = Harness::with_poll_interval(interval);
    let (sid, ids) = downloading_album(&h, "dc:pablo", &["01 - You.flac"]).await;
    h.drive_transfer(&ids[0], TransferStep::State(TransferState::QueuedRemotely));

    h.poll_ok().await;
    // 24 hours of tracks would have stalled by now; an album waits 7 days.
    for _ in 0..(7 * 4 - 1) {
        h.clock.advance(interval);
        h.poll_ok().await;
        assert_eq!(h.song(&sid).status, SongStatus::Downloading);
    }
    h.clock.advance(interval);
    h.poll_ok().await;

    let song = h.song(&sid);
    assert_eq!(song.status, SongStatus::New);
    assert_eq!(failed_peers(&h, &sid), [PEER]);
    assert_eq!(h.row(&ids[0]).state, "Completed, Cancelled");
}

#[tokio::test]
async fn an_album_whose_failed_file_has_no_recorded_size_to_retry_still_resets_by_the_stall_rule() {
    let interval = Duration::from_secs(6 * 60 * 60);
    let h = Harness::with_poll_interval(interval);
    let names = ["01 - You.flac", "02 - Creep.flac"];
    let (sid, ids) = downloading_album(&h, "dc:pablo", &names).await;
    h.drive_transfer(&ids[0], TransferStep::State(TransferState::QueuedRemotely));
    fail_transfer(&h, &ids[1]);
    h.poll_ok().await;
    record_no_size(&h, &sid, &album_remote(names[1]));
    let enqueues = recorded_enqueues(&h).len();
    for _ in 0..(7 * 4 - 1) {
        h.clock.advance(interval);
        h.poll_ok().await;
        assert_eq!(h.song(&sid).status, SongStatus::Downloading);
        let waiting = &album_file_rows(&h, &sid)[1];
        assert_eq!(waiting.status, AlbumFileStatus::Failed);
        assert_eq!(waiting.retry_count, 0);
    }
    assert_eq!(recorded_enqueues(&h).len(), enqueues, "no retry went out");
    h.clock.advance(interval);

    let lines = poll_capturing(&h).await;

    assert_eq!(h.song(&sid).status, SongStatus::New);
    assert_eq!(failed_peers(&h, &sid), [PEER]);
    assert_eq!(h.row(&ids[0]).state, "Completed, Cancelled");
    let reset = lines_with(&lines, "album failed or stalled");
    assert_eq!(reset.len(), 1, "{lines:#?}");
    assert!(reset[0].contains("reason=no byte progress"), "{}", reset[0]);
}

fn set_default_source(h: &Harness, enabled: bool, deleted_at: Option<&str>) {
    h.db.transaction(|tx| {
        tx.execute(
            "UPDATE sources SET enabled = ?1, deleted_at = ?2 WHERE id = 99",
            params![enabled, deleted_at],
        )?;
        Ok::<_, AppDbError>(())
    })
    .expect("update source");
}

#[tokio::test]
async fn an_album_with_no_active_source_gets_no_album_file_retry() {
    for (enabled, deleted_at) in [(false, None), (true, Some("2026-12-07T12:30:00Z"))] {
        let h = Harness::new();
        let (sid, _) = album_with_a_retry_due(&h).await;
        set_default_source(&h, enabled, deleted_at);
        let before = recorded_enqueues(&h).len();

        h.poll_ok().await;
        poll_an_hour_later(&h).await;

        assert_eq!(
            recorded_enqueues(&h).len(),
            before,
            "enabled {enabled}, deleted {deleted_at:?}"
        );
        assert!(album_file_rows(&h, &sid)
            .iter()
            .all(|file| file.retry_count == 0));
    }
}

fn status_note_on_default_source(h: &Harness, sid: &SongId) -> Option<SongStatusNote> {
    h.store()
        .get_source_songs(h.default_source(), &SourceSongsQuery::default())
        .expect("source songs")
        .songs
        .into_iter()
        .find(|row| &row.song_id == sid)
        .expect("album row")
        .status_note
}

#[tokio::test]
async fn an_album_with_no_active_source_shows_no_album_file_retry_note() {
    for (enabled, deleted_at) in [(false, None), (true, Some("2026-12-07T12:30:00Z"))] {
        let h = Harness::new();
        let (sid, _) = album_with_a_retry_due(&h).await;
        assert!(
            matches!(
                status_note_on_default_source(&h, &sid),
                Some(SongStatusNote::AlbumFileRetry { .. })
            ),
            "an album with an active source shows the note"
        );
        set_default_source(&h, enabled, deleted_at);

        h.poll_ok().await;
        poll_an_hour_later(&h).await;

        let note = status_note_on_default_source(&h, &sid);
        assert!(
            !matches!(note, Some(SongStatusNote::AlbumFileRetry { .. })),
            "enabled {enabled}, deleted {deleted_at:?}: {note:?}"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Upgrades
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn a_failed_flac_upgrade_restores_the_delivered_mp3_and_its_record() {
    let h = Harness::new();
    let src = h.seed_source(1, "Warmup");
    let sid = h.add_song("tf:creep", SearchMode::Track, Some(src));
    h.lifecycle.begin_search(&sid).expect("begin search");
    h.lifecycle
        .mark_queued_from_search(&sid, &selection(PEER, REMOTE, "mp3"))
        .expect("queue");
    let staged = h.stage("Pablo Honey/02 - Creep.mp3", SIZE);
    h.lifecycle
        .mark_downloaded(&sid, staged.to_str())
        .expect("downloaded");
    let delivered_mp3 = h.outside.join("Warmup/Radiohead - Creep.mp3");
    fs::create_dir_all(delivered_mp3.parent().expect("parent")).expect("dest folder");
    fs::write(&delivered_mp3, b"the delivered mp3").expect("delivered mp3");
    let committed = h
        .lifecycle
        .commit_track_delivery(&TrackDeliveryCommit {
            song_id: sid.clone(),
            kind: TrackDeliveryKind::First,
            mirror_path: "Warmup/Radiohead - Creep.mp3".to_string(),
            placements: vec![TrackPlacement {
                source_pk: src,
                delivered_path: "Warmup/Radiohead - Creep.mp3".to_string(),
                file: SeenFile {
                    abs_path: delivered_mp3.to_string_lossy().into_owned(),
                    inode: 42,
                    size_bytes: 17,
                    mtime_ns: 1,
                },
                delivered_size: 17,
            }],
        })
        .expect("deliver");
    let record_before = h.store().get_memberships(&sid).expect("memberships");
    h.lifecycle
        .queue_upgrade(&sid, &selection(ALT_PEER, REMOTE_FLAC, "flac"))
        .expect("queue upgrade");
    let id = h.enqueue(ALT_PEER, REMOTE_FLAC, SIZE).await;
    // Only an MP3 is on offer, so no lossless alternative exists.
    h.offer("peer three", ALT_REMOTE, "mp3");
    h.drive_transfer(
        &id,
        TransferStep::Fail {
            end: TransferEnd::Rejected,
            exception: "denied".to_string(),
        },
    );

    let outcome = h.poll_ok().await;

    assert_eq!(outcome.upgrades_restored, 1);
    assert_eq!(outcome.alternatives_queued, 0);
    let song = h.song(&sid);
    assert_eq!(song.status, SongStatus::Delivered);
    assert_eq!(song.selected_format.as_deref(), Some("mp3"));
    assert_eq!(fs::read(&delivered_mp3).expect("mp3"), b"the delivered mp3");
    assert_eq!(
        h.store().get_memberships(&sid).expect("memberships"),
        record_before
    );
    assert_eq!(
        record_before[0].delivered_file_id,
        Some(committed.placements[0].file_id),
        "the delivery record still points at the MP3"
    );
}

#[tokio::test]
async fn a_finished_flac_upgrade_reaches_upgraded() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let mp3 = h.stage("Pablo Honey/02 - Creep.mp3", SIZE);
    h.lifecycle
        .mark_downloaded(&sid, mp3.to_str())
        .expect("downloaded");
    h.lifecycle
        .queue_upgrade(&sid, &selection(ALT_PEER, REMOTE_FLAC, "flac"))
        .expect("queue upgrade");
    let id = h.enqueue(ALT_PEER, REMOTE_FLAC, SIZE).await;
    h.drive_transfer(
        &id,
        TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
    );
    let flac = h.stage("Pablo Honey/02 - Creep.flac", SIZE);

    let outcome = h.poll_ok().await;

    assert_eq!(outcome.upgrades_downloaded, 1);
    let song = h.song(&sid);
    assert_eq!(song.status, SongStatus::Upgraded);
    assert_eq!(song.local_path.as_deref(), flac.to_str());
    assert!(mp3.exists(), "the poll never touches the MP3");
}

// ---------------------------------------------------------------------------------------------
// Unknown states, refusals, delays
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn an_unknown_state_is_logged_with_its_raw_text_and_left_untouched() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let id = h.enqueue(PEER, REMOTE, SIZE).await;
    h.drive_transfer(
        &id,
        TransferStep::State(TransferState::Unknown("Paused, Teleported".into())),
    );

    let service = h.service.clone();
    let (result, lines) = soulsync_test_support::capture_tracing_async(async move {
        service.run_poll_cycle(&CancelToken::new()).await
    })
    .await;

    result.expect("poll");
    assert!(!lines.is_empty(), "captured at least one line");
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("WARN soulsync_sync::transfers")
                && line.contains("Paused, Teleported")),
        "{lines:?}"
    );
    assert_eq!(h.song(&sid).status, SongStatus::Queued);
    assert_eq!(removals_of(&h, &id), 0);
}

#[tokio::test]
async fn an_unreachable_slskd_is_an_error_and_changes_nothing() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    h.stage("Pablo Honey/02 - Creep.mp3", SIZE);
    h.slskd.refuse_next_call(
        SlskdCall::GetDownloads,
        SlskdError::unavailable(UnavailableReason::Unreachable, "slskd stopped"),
    );

    let result = h.poll().await;

    assert!(matches!(
        result,
        Err(TransferError::Slskd(SlskdError::Unavailable { .. }))
    ));
    assert_eq!(h.song(&sid).status, SongStatus::Queued);
    assert!(h.events.changes().is_empty());
    // The next cycle recovers.
    assert_eq!(h.poll_ok().await.tracks_downloaded, 1);
}

#[tokio::test]
async fn delayed_slskd_calls_wait_on_the_clock_and_a_rate_limited_search_keeps_the_song() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let id = h.enqueue(PEER, REMOTE, SIZE).await;
    h.offer(ALT_PEER, ALT_REMOTE, "mp3");
    h.drive_transfer(
        &id,
        TransferStep::Fail {
            end: TransferEnd::Rejected,
            exception: "denied".to_string(),
        },
    );
    for call in [
        SlskdCall::ServerState,
        SlskdCall::GetDownloads,
        SlskdCall::RemoveDownload,
    ] {
        h.slskd.set_call_delay(call, Some(Duration::from_secs(3)));
    }
    h.slskd
        .set_rate_limited(Some(Duration::from_secs(30)), "too many searches")
        .expect("rate limited");

    let started = h.clock.now_utc();
    let outcome = h.poll_ok().await;

    assert!(h.clock.now_utc() - started >= chrono::TimeDelta::seconds(9));
    assert_eq!(outcome.alternatives_queued, 0);
    let song = h.song(&sid);
    assert_eq!(
        song.status,
        SongStatus::Queued,
        "a refused search changes no status"
    );
    assert_eq!(failed_peers(&h, &sid), [PEER]);

    // The removed row is gone, so the song's transfer is missing: confirmed on the next poll,
    // then searched again once slskd answers.
    h.slskd.clear_rate_limited().expect("clear");
    assert_eq!(h.poll_ok().await.alternatives_queued, 0);
    assert_eq!(h.poll_ok().await.alternatives_queued, 1);
}

#[tokio::test]
async fn delayed_and_refused_events_never_stall_or_undo_the_cycle() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let id = h.enqueue(PEER, REMOTE, SIZE).await;
    h.drive_transfer(
        &id,
        TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
    );
    h.stage("Pablo Honey/02 - Creep.mp3", SIZE);
    h.events.set_delay(Some(Duration::from_secs(5)));
    h.events.refuse_always(Some(SyncEventError::Refused {
        detail: "webview closed".to_string(),
    }));

    let outcome = h.poll_ok().await;

    assert_eq!(outcome.tracks_downloaded, 1);
    assert_eq!(h.song(&sid).status, SongStatus::Downloaded);
    assert!(h.events.change_calls() >= 1);
    assert!(h.events.progress_calls() >= 1);
}

#[tokio::test]
async fn a_cancelled_cycle_stops_before_touching_songs() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    h.stage("Pablo Honey/02 - Creep.mp3", SIZE);
    let cancel = CancelToken::new();
    cancel.cancel();

    let outcome = h
        .service
        .run_poll_cycle(&cancel)
        .await
        .expect("cancelled poll");

    assert!(outcome.cancelled);
    assert_eq!(h.song(&sid).status, SongStatus::Queued);
}

#[tokio::test]
async fn overlapping_cycles_queue_one_alternative_peer_for_one_failure() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let id = h.enqueue(PEER, REMOTE, SIZE).await;
    h.offer(ALT_PEER, ALT_REMOTE, "mp3");
    h.drive_transfer(
        &id,
        TransferStep::Fail {
            end: TransferEnd::Rejected,
            exception: "denied".to_string(),
        },
    );
    // The cancel waits on the clock, so without serialization the second cycle reads the same
    // snapshot before the first one removes the failed row.
    h.slskd
        .set_call_delay(SlskdCall::RemoveDownload, Some(Duration::from_secs(1)));
    let (first, second) = (h.service.clone(), h.service.clone());

    let (a, b) = h
        .drive(async move {
            let cancel = CancelToken::new();
            tokio::join!(
                first.run_poll_cycle(&cancel),
                second.run_poll_cycle(&cancel)
            )
        })
        .await;

    let queued = a.expect("first").alternatives_queued + b.expect("second").alternatives_queued;
    assert_eq!(queued, 1);
    assert_eq!(enqueues_from(&h, ALT_PEER), 1);
    assert_eq!(h.song(&sid).alt_source_count, 1);
}

// ---------------------------------------------------------------------------------------------
// Untracked transfers and staged files no song names
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn finished_transfers_no_song_tracks_are_removed_and_active_ones_kept() {
    let h = Harness::new();
    let untracked_failed = h.enqueue("stranger", r"@@x12345\a.mp3", SIZE).await;
    h.drive_transfer(
        &untracked_failed,
        TransferStep::Fail {
            end: TransferEnd::Rejected,
            exception: "denied".to_string(),
        },
    );
    let untracked_done = h.enqueue("stranger", r"@@x12345\b.mp3", SIZE).await;
    h.drive_transfer(
        &untracked_done,
        TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
    );
    let untracked_active = h.enqueue("stranger", r"@@x12345\c.mp3", SIZE).await;

    h.poll_ok().await;

    assert!(h.row(&untracked_failed).removed);
    assert!(h.row(&untracked_done).removed);
    assert!(!h.row(&untracked_active).removed);
}

/// A poll deletes no file no song names: only the staging delete rule's reasons delete a staged
/// file, and a file no staged binding names has none.
#[tokio::test]
async fn a_file_no_song_names_stays_in_staging_after_a_poll() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let unnamed = h.stage("Old Album/01 - Gone.flac", SIZE);
    let bytes = fs::read(&unnamed).expect("unnamed bytes");

    h.poll_ok().await;

    assert_eq!(fs::read(&unnamed).expect("unnamed kept"), bytes);
    assert_eq!(h.song(&sid).status, SongStatus::Queued);
}

// ---------------------------------------------------------------------------------------------
// DownloadsService
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn get_downloads_lists_transfers_with_their_songs_and_needs_attention_rows() {
    let h = Harness::new();
    let src = h.seed_source(1, "Warmup");
    let active = h.add_song("tf:active", SearchMode::Track, Some(src));
    h.lifecycle.begin_search(&active).expect("begin");
    h.lifecycle
        .mark_queued_from_search(&active, &selection(PEER, REMOTE, "mp3"))
        .expect("queue");
    let id = h.enqueue(PEER, REMOTE, SIZE).await;
    h.drive_transfer(
        &id,
        TransferStep::Progress {
            bytes_transferred: SIZE / 4,
        },
    );
    // Queued with no slskd transfer: Needs Attention.
    let orphaned = h.queued_track("tf:orphaned", PEER, REMOTE_FLAC, "flac");
    // Downloaded with no local path and not delivered: Needs Attention.
    let lost = h.queued_track("tf:lost", "x", r"@@x12345\lost.mp3", "mp3");
    h.lifecycle
        .mark_downloaded(&lost, None)
        .expect("downloaded");

    let view = h.page.get_downloads().await.expect("downloads");

    assert!(view.configured);
    assert_eq!(view.slskd_connected, Some(true));
    assert_eq!(view.downloads.len(), 1);
    let row = &view.downloads[0];
    assert_eq!(row.category, DownloadCategory::Downloading);
    assert_eq!(row.song_id.as_deref(), Some("tf:active"));
    assert_eq!(row.source_name, "Warmup");
    assert_eq!(row.source_type, "textfile");
    assert_eq!(row.basename, "02 - Creep.mp3");
    assert_eq!(row.percent, 25.0);
    assert_eq!(row.size_display, "4.0 MB");
    assert_eq!(view.counts.downloading, 1);
    let stuck: Vec<&str> = view
        .db_stuck
        .iter()
        .map(|item| item.song_id.as_str())
        .collect();
    assert_eq!(stuck.len(), 2, "{stuck:?}");
    assert!(stuck.contains(&orphaned.as_str()));
    assert!(stuck.contains(&lost.as_str()));
    assert!(
        !stuck.contains(&active.as_str()),
        "a song with a listed transfer is not stuck"
    );
    assert_eq!(view.counts.stuck, 2);
}

#[tokio::test]
async fn get_downloads_sends_every_time_in_utc_with_its_zone() {
    let h = Harness::new();
    let active = h.queued_track("tf:active", PEER, REMOTE, "mp3");
    // slskd writes `requestedAt` in UTC without a `Z`, at the fake clock's 12:00:00.
    let id = h.enqueue(PEER, REMOTE, SIZE).await;
    h.clock.advance(std::time::Duration::from_secs(5 * 60));
    // `endedAt` carries a `Z` and seven fraction digits.
    h.drive_transfer(
        &id,
        TransferStep::Fail {
            end: TransferEnd::Rejected,
            exception: "Rejected".to_string(),
        },
    );
    let orphaned = h.queued_track("tf:orphaned", PEER, REMOTE_FLAC, "flac");
    let stored_queued_at = |sid: &SongId| {
        h.store()
            .get_song(sid)
            .expect("read")
            .expect("song")
            .date_queued
            .expect("date_queued")
    };

    let view = h.page.get_downloads().await.expect("downloads");

    let row = &view.downloads[0];
    assert_eq!(row.requested_at, "2026-12-07T12:00:00Z");
    assert_eq!(row.ended_at, "2026-12-07T12:05:00Z");
    assert!(stored_queued_at(&active).ends_with('Z'));
    assert_eq!(row.date_queued, stored_queued_at(&active));
    let stuck = view
        .db_stuck
        .iter()
        .find(|item| item.song_id == orphaned.as_str())
        .expect("orphaned row");
    assert_eq!(stuck.date_queued, stored_queued_at(&orphaned));
}

#[tokio::test]
async fn get_downloads_without_slskd_still_lists_needs_attention_rows() {
    let h = Harness::new();
    h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    h.slskd
        .set_global_error(Some(SlskdError::unavailable(
            UnavailableReason::Unreachable,
            "slskd stopped",
        )))
        .expect("global error");

    let view = h.page.get_downloads().await.expect("downloads");

    assert_eq!(view.slskd_connected, Some(false));
    assert!(view.downloads.is_empty());
    assert_eq!(view.db_stuck.len(), 1);
    assert_eq!(view.counts.stuck, 1);
}

#[tokio::test]
async fn retry_cancels_the_transfer_and_keeps_the_file_id_delivery_records() {
    let h = Harness::new();
    let src = h.seed_source(1, "Warmup");
    let sid = h.add_song("tf:creep", SearchMode::Track, Some(src));
    h.lifecycle.begin_search(&sid).expect("begin");
    h.lifecycle
        .mark_queued_from_search(&sid, &selection(PEER, REMOTE, "mp3"))
        .expect("queue");
    let staged = h.stage("Pablo Honey/02 - Creep.mp3", SIZE);
    h.lifecycle
        .mark_downloaded(&sid, staged.to_str())
        .expect("downloaded");
    let dest = h.outside.join("Warmup/Radiohead - Creep.mp3");
    fs::create_dir_all(dest.parent().expect("parent")).expect("dest");
    fs::write(&dest, b"mp3").expect("dest file");
    h.lifecycle
        .commit_track_delivery(&TrackDeliveryCommit {
            song_id: sid.clone(),
            kind: TrackDeliveryKind::First,
            mirror_path: "Warmup/Radiohead - Creep.mp3".to_string(),
            placements: vec![TrackPlacement {
                source_pk: src,
                delivered_path: "Warmup/Radiohead - Creep.mp3".to_string(),
                file: SeenFile {
                    abs_path: dest.to_string_lossy().into_owned(),
                    inode: 7,
                    size_bytes: 3,
                    mtime_ns: 1,
                },
                delivered_size: 3,
            }],
        })
        .expect("deliver");
    h.lifecycle
        .queue_upgrade(&sid, &selection(ALT_PEER, REMOTE_FLAC, "flac"))
        .expect("queue upgrade");
    let id = h.enqueue(ALT_PEER, REMOTE_FLAC, SIZE).await;
    let before = h.store().get_memberships(&sid).expect("memberships")[0].clone();
    h.slskd
        .set_call_delay(SlskdCall::RemoveDownload, Some(Duration::from_secs(1)));

    let page = h.page.clone();
    let retry_id = sid.clone();
    h.drive(async move { page.retry_download(&retry_id).await })
        .await
        .expect("retry");

    assert_eq!(h.row(&id).state, "Completed, Cancelled");
    let song = h.song(&sid);
    assert_eq!(song.status, SongStatus::New);
    assert_eq!(song.selected_filename, None);
    let after = h.store().get_memberships(&sid).expect("memberships")[0].clone();
    assert_eq!(after.delivered_file_id, before.delivered_file_id);
    assert_eq!(after.delivered_size, before.delivered_size);
    assert_eq!(after.delivered_path, before.delivered_path);
    assert!(h
        .events
        .changes()
        .iter()
        .any(|c| c.domains.contains(&SyncDomain::Downloads)));
}

#[tokio::test]
async fn retry_still_resets_the_song_when_slskd_refuses_the_cancel() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    h.enqueue(PEER, REMOTE, SIZE).await;
    h.slskd.refuse_every_call(
        SlskdCall::RemoveDownload,
        Some(SlskdError::unavailable(
            UnavailableReason::Unreachable,
            "down",
        )),
    );

    h.page
        .retry_download(&sid)
        .await
        .expect("retry is best effort on slskd");

    assert_eq!(h.song(&sid).status, SongStatus::New);
    let missing = SongId::new("tf:missing").expect("id");
    assert!(matches!(
        h.page.retry_download(&missing).await,
        Err(TransferError::Song(_))
    ));
}

#[tokio::test]
async fn delete_cancels_the_transfer_deletes_only_the_songs_staging_files_and_marks_it_removed() {
    let h = Harness::new();
    let sid = h.queued_track("tf:creep", PEER, REMOTE, "mp3");
    let id = h.enqueue(PEER, REMOTE, SIZE).await;
    h.drive_transfer(
        &id,
        TransferStep::Progress {
            bytes_transferred: 100,
        },
    );
    let partial_dir = h.incomplete.join("peer one/Music/Radiohead/Pablo Honey");
    fs::create_dir_all(&partial_dir).expect("incomplete folder");
    let partial = partial_dir.join("02 - Creep.mp3");
    fs::write(&partial, b"partial").expect("partial");
    let other_song = h.queued_track("tf:other", PEER, r"@@peer1\Other\x.mp3", "mp3");
    let other_file = h.stage("Other/x.mp3", SIZE);
    let outside_file = h.outside.join("02 - Creep.mp3");
    fs::write(&outside_file, b"keep").expect("outside");

    // A song whose recorded path points outside staging, for example into the library.
    let delivered = h.queued_track("tf:delivered", PEER, r"@@peer1\Lib\y.mp3", "mp3");
    let library_file = h.outside.join("y.mp3");
    fs::write(&library_file, b"library").expect("library file");
    h.lifecycle
        .mark_downloaded(&delivered, library_file.to_str())
        .expect("downloaded");

    h.page.delete_download(&sid).await.expect("delete");
    h.page
        .delete_download(&delivered)
        .await
        .expect("delete outside");

    assert_eq!(h.song(&delivered).status, SongStatus::Removed);
    assert_eq!(fs::read(&library_file).expect("library file"), b"library");
    assert_eq!(h.song(&sid).status, SongStatus::Removed);
    assert_eq!(h.row(&id).state, "Completed, Cancelled");
    assert!(!partial.exists(), "the song's partial file is deleted");
    assert!(other_file.exists());
    assert!(outside_file.exists());
    assert_eq!(h.song(&other_song).status, SongStatus::Queued);
}

/// The staging delete rule keeps a finished download on Remove: only a partial file whose
/// transfer slskd lists as not completed goes.
#[tokio::test]
async fn delete_of_a_downloaded_album_keeps_its_finished_files() {
    let h = Harness::new();
    let names = ["01 - You.flac", "02 - Creep.flac"];
    let (sid, ids) = downloading_album(&h, "dc:pablo", &names).await;
    let mut staged = Vec::new();
    for (id, name) in ids.iter().zip(names) {
        h.drive_transfer(
            id,
            TransferStep::State(TransferState::Completed(TransferEnd::Succeeded)),
        );
        let path = h.stage(&format!("Pablo Honey/{name}"), SIZE);
        staged.push((path.clone(), fs::read(&path).expect("staged bytes")));
    }
    assert_eq!(h.poll_ok().await.albums_downloaded, 1);
    let sibling = h.stage("Pablo Honey Live/01 - You.flac", SIZE);

    h.page.delete_download(&sid).await.expect("delete");

    assert_eq!(h.song(&sid).status, SongStatus::Removed);
    for (path, bytes) in &staged {
        assert_eq!(&fs::read(path).expect("finished file kept"), bytes);
    }
    assert!(sibling.exists());
}
