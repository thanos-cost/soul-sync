//! Shared fixture for the delivery integration tests: a temp dest root with a real sentinel, a
//! temp staging folder, a file-backed WAL `AppDb`, and delayable, refusable fakes. Everything is
//! written inside one `tempfile::TempDir` that the test owns.

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use soulsync_core::app_db::AppDb;
use soulsync_core::app_paths::DestRootPath;
use soulsync_core::core_migrations;
use soulsync_core::dest_sentinel::{adopt_or_create, SentinelOutcome};
use soulsync_core::library_db::LibraryDb;
use soulsync_core::settings::SettingsStore;
use soulsync_sync::delivery::{
    DeliveryBatchOutcome, DeliveryDeps, DeliveryError, DeliveryFaults, DeliveryService,
    FakeRescanTrigger,
};
use soulsync_sync::events::FakeSyncEventObserver;
use soulsync_sync::slskd::{PeerUsername, RemotePath};
use soulsync_sync::songs::{
    AlbumFileRecord, LibraryFileId, MembershipStatus, NewAlbumFile, NewSong, QueueTrackSelection,
    SearchMode, SongId, SongLifecycle, SongMembership, SongRecord, SongStore, SourcePk, SourceType,
};
use soulsync_sync::sources::{CreateSourceInput, SourceConfig, Sources};
use soulsync_sync::status::{EngineStatus, EngineStatusStore, IgnoringEngineStatusObserver};
use soulsync_sync::{sync_migrations, CancelToken, FakeClock, StagingIndex, StagingRoot};
use tempfile::TempDir;

pub struct Env {
    pub tmp: TempDir,
    /// Canonical dest root holding `.soulsync-dest`.
    pub dest: PathBuf,
    /// Canonical staging folder.
    pub staging: PathBuf,
    pub db: Arc<AppDb>,
    pub store: SongStore,
    pub lifecycle: SongLifecycle,
    pub sources: Sources,
    pub library: LibraryDb,
    pub settings: SettingsStore,
    pub status: Arc<EngineStatusStore>,
    pub clock: FakeClock,
    pub rescan: Arc<FakeRescanTrigger>,
    pub events: Arc<FakeSyncEventObserver>,
    pub faults: DeliveryFaults,
    pub service: DeliveryService,
}

pub fn start_time() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-12-08T00:00:00Z")
        .expect("timestamp")
        .with_timezone(&Utc)
}

/// Bytes that stand in for an audio file of `len` bytes.
pub fn audio(tag: u8, len: usize) -> Vec<u8> {
    let mut bytes = vec![tag; len];
    bytes[0] = b'A';
    bytes
}

impl Env {
    pub fn new() -> Self {
        let tmp = tempfile::tempdir().expect("tempdir");
        let root = fs::canonicalize(tmp.path()).expect("canonical tempdir");
        let dest = root.join("vol").join("MUSIC").join("SoulseekSync");
        let staging = root.join("stage");
        fs::create_dir_all(&dest).expect("dest");
        fs::create_dir_all(&staging).expect("staging");
        let dest_path = DestRootPath::from_path(dest.clone()).expect("dest root path");
        let sentinel = match adopt_or_create(&dest_path).expect("sentinel") {
            SentinelOutcome::Created(sentinel) | SentinelOutcome::Adopted(sentinel) => sentinel,
        };

        let db = Arc::new(
            AppDb::open(
                &root.join("app.db"),
                &[core_migrations(), sync_migrations()],
            )
            .expect("app db"),
        );
        let settings = SettingsStore::new(Arc::clone(&db));
        settings
            .set_dest_root(&dest_path, &sentinel.volume_uuid)
            .expect("dest root setting");
        let store = SongStore::new(Arc::clone(&db));
        let lifecycle = SongLifecycle::new(store.clone());
        let sources = Sources::new(Arc::clone(&db), store.clone(), lifecycle.clone());
        let status = Arc::new(EngineStatusStore::new_disabled(Arc::new(
            IgnoringEngineStatusObserver,
        )));
        status
            .set_slskd_state(soulsync_sync::status::SlskdHelperState::Stopped)
            .expect("enable engine status");
        let clock = FakeClock::new(start_time());
        let rescan = Arc::new(FakeRescanTrigger::new(Arc::new(clock.clone())));
        let events = Arc::new(FakeSyncEventObserver::new(Arc::new(clock.clone())));
        let faults = DeliveryFaults::new();
        let service = DeliveryService::new(DeliveryDeps {
            db: Arc::clone(&db),
            lifecycle: lifecycle.clone(),
            sources: sources.clone(),
            settings: settings.clone(),
            status: Arc::clone(&status),
            staging: StagingIndex::new(StagingRoot::open(&staging).expect("staging root"), None),
            rescan: rescan.clone(),
            events: events.clone(),
            clock: Arc::new(clock.clone()),
        })
        .with_faults(faults.clone());
        Self {
            library: LibraryDb::new(Arc::clone(&db)),
            tmp,
            dest,
            staging,
            db,
            store,
            lifecycle,
            sources,
            settings,
            status,
            clock,
            rescan,
            events,
            faults,
            service,
        }
    }

    /// A text file source named `name` (its folder name is `name`). Its placeholder line adds
    /// one unrelated `new` song.
    pub async fn source(&self, name: &str) -> SourcePk {
        self.source_with_mode(name, SearchMode::Track).await
    }

    pub async fn source_with_mode(&self, name: &str, mode: SearchMode) -> SourcePk {
        self.sources
            .create_source_async(CreateSourceInput {
                name: name.to_string(),
                config: SourceConfig::Textfile { mode },
                songs_text: Some(format!("Placeholder - {name}")),
            })
            .await
            .expect("create source")
            .id
    }

    /// Add `song_id` as a track song to each of `sources`.
    pub fn song(&self, song_id: &str, artist: &str, title: &str, sources: &[SourcePk]) -> SongId {
        self.song_with_mode(song_id, artist, title, SearchMode::Track, sources)
    }

    pub fn song_with_mode(
        &self,
        song_id: &str,
        artist: &str,
        title: &str,
        mode: SearchMode,
        sources: &[SourcePk],
    ) -> SongId {
        let id = SongId::new(song_id).expect("song id");
        for source in sources {
            self.store
                .add_songs(
                    &[NewSong {
                        source_id: id.clone(),
                        source_type: SourceType::Textfile,
                        search_mode: mode,
                        raw_title: format!("{artist} - {title}"),
                        artist: artist.to_string(),
                        title: title.to_string(),
                        version: None,
                        source_table_id: Some(*source),
                    }],
                    Some(*source),
                )
                .expect("add song");
        }
        id
    }

    /// Write `bytes` into the staging folder as `name` and return its path.
    pub fn stage(&self, name: &str, bytes: &[u8]) -> PathBuf {
        let path = self.staging.join(name);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("staging parent");
        }
        fs::write(&path, bytes).expect("stage file");
        path
    }

    fn selection(&self, name: &str) -> QueueTrackSelection {
        QueueTrackSelection {
            username: PeerUsername::new("peer").expect("peer"),
            filename: RemotePath::new(format!("@@peer\\Music\\{name}")).expect("remote path"),
            size: std::num::NonZeroU64::new(1_000).expect("size"),
            format: name.rsplit('.').next().map(str::to_string),
            bitrate: None,
        }
    }

    /// Drive a `new` track song to `downloaded` with `local_path`.
    pub fn mark_downloaded(&self, song: &SongId, local_path: &Path) {
        let name = local_path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .into_owned();
        self.lifecycle.begin_search(song).expect("begin search");
        self.lifecycle
            .mark_queued_from_search(song, &self.selection(&name))
            .expect("queue");
        self.lifecycle
            .mark_downloaded(song, Some(local_path.to_str().unwrap()))
            .expect("downloaded");
    }

    /// Drive a `new` album song to `downloaded` with its staged folder, as the poller records it:
    /// one `album_files` row per audio file under `folder`, each downloaded at its staged path.
    /// Only audio files are recorded, because album search enqueues only audio files.
    pub fn mark_album_downloaded(&self, song: &SongId, folder: &Path) {
        let mut rels = Vec::new();
        collect_audio(folder, folder, &mut rels);
        rels.sort();
        let folder_name = folder.file_name().unwrap().to_string_lossy().into_owned();
        let files: Vec<(String, u64)> = rels
            .iter()
            .map(|rel| {
                let size = fs::metadata(folder.join(rel))
                    .expect("staged album file")
                    .len();
                (rel.clone(), size)
            })
            .collect();
        let records = self.start_album_download(song, "peer", &folder_name, &files);
        for (record, rel) in records.iter().zip(&rels) {
            self.finish_album_file(record, &folder.join(rel));
        }
        self.lifecycle
            .mark_downloaded(song, Some(folder.to_str().unwrap()))
            .expect("downloaded");
    }

    /// Drive a `new` album song to `downloading` from `peer`'s remote folder
    /// `@@peer\Music\<remote_folder>`, one `album_files` row per `(rel, size)`. Returns the rows
    /// in `files` order.
    pub fn start_album_download(
        &self,
        song: &SongId,
        peer: &str,
        remote_folder: &str,
        files: &[(String, u64)],
    ) -> Vec<AlbumFileRecord> {
        self.lifecycle.begin_search(song).expect("begin search");
        let rows: Vec<NewAlbumFile> = files
            .iter()
            .map(|(rel, size)| NewAlbumFile {
                filename: RemotePath::new(format!(
                    "@@{peer}\\Music\\{remote_folder}\\{}",
                    rel.replace('/', "\\")
                ))
                .expect("remote"),
                size: std::num::NonZeroU64::new(*size).expect("size"),
                extension: rel.rsplit('.').next().unwrap_or_default().to_string(),
            })
            .collect();
        self.lifecycle
            .mark_downloading_album_from_search(song, &PeerUsername::new(peer).unwrap(), &rows)
            .expect("downloading");
        self.store.get_album_files(song).expect("album files")
    }

    /// Record one album file as downloaded at `path`, as the poller does.
    pub fn finish_album_file(&self, record: &AlbumFileRecord, path: &Path) {
        self.lifecycle
            .mark_album_file_downloaded(record.id, Some(path.to_str().unwrap()))
            .expect("album file downloaded");
    }

    /// Drive a `delivered` track song to `upgraded` with a staged FLAC.
    pub fn mark_upgraded(&self, song: &SongId, local_path: &Path) {
        let name = local_path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .into_owned();
        self.lifecycle
            .queue_upgrade(song, &self.selection(&name))
            .expect("queue upgrade");
        self.lifecycle
            .mark_upgraded(song, Some(local_path.to_str().unwrap()))
            .expect("upgraded");
    }

    pub async fn deliver(&self) -> DeliveryBatchOutcome {
        self.try_deliver().await.expect("delivery batch")
    }

    pub async fn try_deliver(&self) -> Result<DeliveryBatchOutcome, DeliveryError> {
        self.service.deliver_ready(&CancelToken::new()).await
    }

    /// Stage `bytes` as `name`, mark `song` downloaded, and run one batch.
    pub async fn deliver_new(
        &self,
        song: &SongId,
        name: &str,
        bytes: &[u8],
    ) -> DeliveryBatchOutcome {
        let staged = self.stage(name, bytes);
        self.mark_downloaded(song, &staged);
        self.deliver().await
    }

    pub fn song_record(&self, song: &SongId) -> SongRecord {
        self.store
            .get_song(song)
            .expect("get song")
            .expect("song exists")
    }

    pub fn memberships(&self, song: &SongId) -> Vec<SongMembership> {
        self.store.get_memberships(song).expect("memberships")
    }

    pub fn membership(&self, song: &SongId, source: SourcePk) -> SongMembership {
        self.memberships(song)
            .into_iter()
            .find(|membership| membership.source_pk == source)
            .expect("membership")
    }

    pub fn membership_status(&self, song: &SongId, source: SourcePk) -> MembershipStatus {
        self.membership(song, source).status
    }

    pub fn file_id(&self, song: &SongId, source: SourcePk) -> LibraryFileId {
        self.membership(song, source)
            .delivered_file_id
            .expect("delivered file id")
    }

    /// The live path of `file_id`, or `None` for a vanished file.
    pub fn live_path(&self, file_id: LibraryFileId) -> Option<PathBuf> {
        self.db
            .read(|conn| LibraryDb::live_file_path_in_tx(conn, file_id.get()))
            .expect("live path")
            .map(PathBuf::from)
    }

    /// The file ID of the live `files` row at `path`.
    pub fn file_id_at(&self, path: &Path) -> Option<i64> {
        self.db
            .read(|conn| LibraryDb::live_file_by_path_in_tx(conn, path.to_str().unwrap()))
            .expect("live file")
            .map(|live| live.file_id)
    }

    /// Create the custom tag `name` and add it to `file_id`.
    pub fn tag(&self, file_id: LibraryFileId, name: &str) -> i64 {
        let tag = self.library.create_tag(name, None).expect("create tag");
        self.library
            .set_file_tags(&[file_id.get()], &[tag.id], &[])
            .expect("tag file");
        tag.id
    }

    pub fn tags_of(&self, file_id: i64) -> Vec<i64> {
        let mut tags = self
            .library
            .file_tag_ids()
            .expect("file tags")
            .remove(&file_id)
            .unwrap_or_default();
        tags.sort_unstable();
        tags
    }

    /// Move a delivered file in the app: rename on disk and follow it in `files`.
    pub fn app_move(&self, file_id: LibraryFileId, to: &Path) {
        let from = self.live_path(file_id).expect("live file");
        if let Some(parent) = to.parent() {
            fs::create_dir_all(parent).expect("move target folder");
        }
        fs::rename(&from, to).expect("move on disk");
        self.library
            .set_file_path(file_id.get(), to.to_str().unwrap())
            .expect("set file path");
    }

    /// Write tags into a file the way the app's fill-empty write does: write a clone, rename it
    /// over the original, and store the new inode, size and mtime on the file's `files` row.
    pub fn fill_empty_write(&self, path: &Path, extra: usize) {
        let mut bytes = fs::read(path).expect("read for the fill-empty write");
        bytes.extend(std::iter::repeat_n(b'T', extra));
        let clone = path.with_extension("fill-clone");
        fs::write(&clone, &bytes).expect("write clone");
        fs::rename(&clone, path).expect("rename clone over original");
        if let Some(file_id) = self.file_id_at(path) {
            use std::os::unix::fs::MetadataExt;
            let meta = fs::metadata(path).expect("stat the written file");
            self.library
                .set_file_identity(
                    file_id,
                    meta.ino(),
                    meta.len(),
                    meta.mtime() * 1_000_000_000 + meta.mtime_nsec(),
                )
                .expect("file identity");
        }
    }

    pub fn status(&self) -> EngineStatus {
        self.status.snapshot().expect("status snapshot")
    }

    /// Every file under the dest root and the staging folder with its bytes, keyed by the path
    /// relative to the temp root.
    pub fn disk(&self) -> BTreeMap<String, Vec<u8>> {
        fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
            let Ok(entries) = fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(root, &path, out);
                } else {
                    let rel = path
                        .strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .into_owned();
                    out.insert(rel, fs::read(&path).unwrap_or_default());
                }
            }
        }
        let root = fs::canonicalize(self.tmp.path()).unwrap();
        let mut out = BTreeMap::new();
        walk(&root, &self.dest, &mut out);
        walk(&root, &self.staging, &mut out);
        out
    }

    /// File names in `dir` (sorted), hidden files included.
    pub fn names_in(&self, dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(dir)
            .map(|entries| {
                entries
                    .flatten()
                    .map(|entry| entry.file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default();
        names.sort();
        names
    }
}

fn collect_audio(root: &Path, dir: &Path, out: &mut Vec<String>) {
    for entry in fs::read_dir(dir)
        .expect("read staged album folder")
        .flatten()
    {
        let path = entry.path();
        if path.is_dir() {
            collect_audio(root, &path, out);
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        let audio = [".flac", ".mp3", ".m4a", ".ogg", ".wav", ".aiff"]
            .iter()
            .any(|ext| name.to_lowercase().ends_with(ext));
        if audio && !name.starts_with('.') {
            let rel = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .into_owned();
            out.push(rel);
        }
    }
}
