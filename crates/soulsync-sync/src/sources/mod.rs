//! Source CRUD, folder allocation, and source syncing for all four source types.
//!
//! # Architecture and design choice
//!
//! Two shapes were compared before committing this module.
//!
//! 1. Put source CRUD, folder allocation, text-file parsing, and direct SQL joins on song and
//!    membership tables into one `sources` store. That shape violates `CODING_STANDARDS.md`
//!    rule 1 (song tables would be mutated outside `songs/`) and duplicates `SongStore` query
//!    logic.
//! 2. Give private [`store::SourceStore`] exclusive ownership of SQL on the `sources` table,
//!    isolate pure text-file parsing in [`TextFileSource`] and folder allocation in [`folder`],
//!    and compose `SourceStore`, [`crate::songs::SongStore`], and [`crate::songs::SongLifecycle`]
//!    behind one deep [`Sources`] facade. Remote source fetchers in Phase 4 (YouTube, Spotify,
//!    Discogs) plug into the same [`SourceConfig`], [`SourceEntry`], [`FetchContext`], and
//!    [`Sources`] facade without changing CRUD or song membership semantics.
//!
//! This module uses shape 2.

mod discogs;
mod folder;
mod probe;
mod spotify;
mod store;
mod textfile;
mod types;
mod youtube;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use soulsync_core::app_db::AppDb;
use tokio::sync::watch;

use crate::delivery::{DestFolderRenameCheck, DestFolderRenameRefusal, DestFolderRenameRequest};
use crate::discogs::DiscogsError;
use crate::songs::{NewSong, SongLifecycle, SongStore, SourcePk, SourceType};
use crate::spotify::SpotifyError;
use crate::title_parser::{TitleParser, TitleParserError};
use crate::yt_dlp::YtDlpError;

pub use crate::songs::{SourceMetrics, SourceSongRow, SourceSongsQuery};
pub use discogs::DiscogsSource;
pub use folder::{
    is_reserved_source_folder_key, sanitize_source_segment, source_folder_key,
    SOURCE_FOLDER_FALLBACK, SOURCE_FOLDER_MAX_BYTES,
};
pub use probe::{
    FakeOEmbedClient, HttpOEmbedClient, HttpOEmbedConfig, OEmbedClient, OEmbedFuture,
    OEmbedMetadata, OEmbedProvider, ProbeError, ProbeSourceInput, ProbeSourceResult, SourceProbe,
    DEFAULT_PROBE_TIMEOUT, DEFAULT_SPOTIFY_OEMBED_URL, DEFAULT_YOUTUBE_OEMBED_URL,
    OEMBED_USER_AGENT,
};
pub use spotify::SpotifySource;
pub use textfile::{make_raw_line_source_id, make_track_source_id, TextFileSource};
pub use types::{
    CreateSourceInput, DiscogsListType, FetchContext, FolderKey, FolderName, SourceConfig,
    SourceEntry, SourceError, SourceRecord, SourceSongsPage, SyncSourceResult, UpdateSourceInput,
};
pub use youtube::YoutubeSource;

use store::SourceStore;

/// Cloneable projection of [`SourceError`] used to fan out a leader's failure to every joined
/// caller on the same per-source single-flight sync.
#[derive(Clone)]
enum ClonedSourceError {
    NotFound(SourcePk),
    Validation(Vec<String>),
    CorruptConfig {
        detail: String,
    },
    ProvidersNotConfigured(SourceType),
    MissingCredentials {
        provider: &'static str,
        detail: String,
    },
    YtDlp(YtDlpError),
    TitleParser(TitleParserError),
    Discogs(DiscogsError),
    Spotify(SpotifyError),
    Probe(ProbeError),
    FetchFailed(String),
    LockPoisoned,
}

impl ClonedSourceError {
    fn from_source_error(err: &SourceError) -> Self {
        match err {
            SourceError::NotFound(id) => Self::NotFound(*id),
            SourceError::Validation(errors) => Self::Validation(errors.clone()),
            SourceError::CorruptConfig { detail } => Self::CorruptConfig {
                detail: detail.clone(),
            },
            SourceError::ProvidersNotConfigured(ty) => Self::ProvidersNotConfigured(*ty),
            SourceError::MissingCredentials { provider, detail } => Self::MissingCredentials {
                provider,
                detail: detail.clone(),
            },
            SourceError::YtDlp(inner) => Self::YtDlp(inner.clone()),
            SourceError::TitleParser(inner) => Self::TitleParser(inner.clone()),
            SourceError::Discogs(inner) => Self::Discogs(inner.clone()),
            SourceError::Spotify(inner) => Self::Spotify(inner.clone()),
            SourceError::Probe(inner) => Self::Probe(inner.clone()),
            SourceError::FetchFailed(detail) => Self::FetchFailed(detail.clone()),
            SourceError::LockPoisoned => Self::LockPoisoned,
            SourceError::Db(_)
            | SourceError::Sql(_)
            | SourceError::Song(_)
            | SourceError::Settings(_) => Self::FetchFailed(err.to_string()),
        }
    }

    fn into_source_error(self) -> SourceError {
        match self {
            Self::NotFound(id) => SourceError::NotFound(id),
            Self::Validation(errors) => SourceError::Validation(errors),
            Self::CorruptConfig { detail } => SourceError::CorruptConfig { detail },
            Self::ProvidersNotConfigured(ty) => SourceError::ProvidersNotConfigured(ty),
            Self::MissingCredentials { provider, detail } => {
                SourceError::MissingCredentials { provider, detail }
            }
            Self::YtDlp(inner) => SourceError::YtDlp(inner),
            Self::TitleParser(inner) => SourceError::TitleParser(inner),
            Self::Discogs(inner) => SourceError::Discogs(inner),
            Self::Spotify(inner) => SourceError::Spotify(inner),
            Self::Probe(inner) => SourceError::Probe(inner),
            Self::FetchFailed(detail) => SourceError::FetchFailed(detail),
            Self::LockPoisoned => SourceError::LockPoisoned,
        }
    }
}

#[derive(Clone)]
enum SharedFlightOutcome {
    Ok(SyncSourceResult),
    Err(ClonedSourceError),
}

#[derive(Clone)]
enum FlightState {
    Running,
    Done(SharedFlightOutcome),
    LeaderCancelled,
}

struct InFlightEntry {
    flight_id: u64,
    tx: watch::Sender<FlightState>,
}

#[derive(Default)]
struct SingleFlightTable {
    next_flight_id: u64,
    by_source: HashMap<SourcePk, InFlightEntry>,
}

struct LeaderGuard {
    table: Arc<Mutex<SingleFlightTable>>,
    source_id: SourcePk,
    flight_id: u64,
    tx: watch::Sender<FlightState>,
    completed: bool,
}

impl LeaderGuard {
    fn remove_if_current(&self) {
        if let Ok(mut guard) = self.table.lock() {
            if guard
                .by_source
                .get(&self.source_id)
                .is_some_and(|entry| entry.flight_id == self.flight_id)
            {
                guard.by_source.remove(&self.source_id);
            }
        }
    }

    fn finish(mut self, outcome: SharedFlightOutcome) {
        self.completed = true;
        // Remove the slot before broadcasting so any caller waking up and immediately starting a
        // subsequent sync sees a cleared table and never rejoins the finished flight.
        self.remove_if_current();
        self.tx.send_replace(FlightState::Done(outcome));
    }
}

impl Drop for LeaderGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        // Leader was cancelled, dropped, or unwound before completion: clear the slot before
        // waking waiters so a waiting caller can immediately promote to leader or a future sync
        // can run cleanly.
        self.remove_if_current();
        self.tx.send_replace(FlightState::LeaderCancelled);
    }
}

enum FlightTicket {
    Leader(LeaderGuard),
    Join {
        rx: watch::Receiver<FlightState>,
        satisfies_min_flight: bool,
    },
}

/// Per-source async single-flight coalescing table shared across all clones of [`Sources`].
///
/// Concurrent `sync_source_async` calls on the same `SourcePk` share one provider fetch and one
/// DB commit, delivering the leader's result or error to all callers without blocking unrelated
/// sources and without holding any `std::sync::Mutex` across an `.await`. Dropping or failing
/// the leader clears the slot immediately.
#[derive(Clone, Default)]
struct SingleFlightLocks {
    table: Arc<Mutex<SingleFlightTable>>,
}

impl SingleFlightLocks {
    fn current_flight_id(&self) -> Result<u64, SourceError> {
        let guard = self.table.lock().map_err(|_| SourceError::LockPoisoned)?;
        Ok(guard.next_flight_id)
    }

    fn acquire_or_join(
        &self,
        id: SourcePk,
        min_flight_id: u64,
    ) -> Result<FlightTicket, SourceError> {
        let mut guard = self.table.lock().map_err(|_| SourceError::LockPoisoned)?;
        if let Some(existing) = guard.by_source.get(&id) {
            let rx = existing.tx.subscribe();
            let satisfies_min_flight = existing.flight_id > min_flight_id;
            return Ok(FlightTicket::Join {
                rx,
                satisfies_min_flight,
            });
        }

        guard.next_flight_id = guard.next_flight_id.saturating_add(1);
        let flight_id = guard.next_flight_id;
        let (tx, _unused_rx) = watch::channel(FlightState::Running);
        guard.by_source.insert(
            id,
            InFlightEntry {
                flight_id,
                tx: tx.clone(),
            },
        );
        Ok(FlightTicket::Leader(LeaderGuard {
            table: Arc::clone(&self.table),
            source_id: id,
            flight_id,
            tx,
            completed: false,
        }))
    }
}

/// Phase 4 external source adapters and [`TitleParser`] wired into [`Sources::with_providers`].
#[derive(Clone)]
pub struct SourceProviders {
    pub youtube: YoutubeSource,
    pub discogs: DiscogsSource,
    pub spotify: SpotifySource,
    pub title_parser: TitleParser,
}

/// Deep facade owning source CRUD, folder allocation, source syncing across all four source types,
/// and source-scoped song queries.
#[derive(Clone)]
pub struct Sources {
    db: Arc<AppDb>,
    source_store: SourceStore,
    song_store: SongStore,
    _lifecycle: SongLifecycle,
    providers: Option<SourceProviders>,
    sync_locks: SingleFlightLocks,
}

impl Sources {
    /// Construct a [`Sources`] facade backed by [`AppDb`], [`SongStore`], and [`SongLifecycle`]
    /// without remote provider adapters. It supports CRUD and text file syncs with the heuristic
    /// parser; syncing a remote source returns [`SourceError::ProvidersNotConfigured`].
    pub fn new(db: Arc<AppDb>, song_store: SongStore, lifecycle: SongLifecycle) -> Self {
        Self {
            source_store: SourceStore::new(Arc::clone(&db)),
            db,
            song_store,
            _lifecycle: lifecycle,
            providers: None,
            sync_locks: SingleFlightLocks::default(),
        }
    }

    /// Construct a [`Sources`] facade wired with Phase 4 external source providers and
    /// [`TitleParser`] for unified async syncing across YouTube, Discogs, Spotify, and Textfile
    /// sources.
    pub fn with_providers(
        db: Arc<AppDb>,
        song_store: SongStore,
        lifecycle: SongLifecycle,
        providers: SourceProviders,
    ) -> Self {
        Self {
            source_store: SourceStore::new(Arc::clone(&db)),
            db,
            song_store,
            _lifecycle: lifecycle,
            providers: Some(providers),
            sync_locks: SingleFlightLocks::default(),
        }
    }

    /// List all non-deleted sources with per-source metrics populated via [`SongStore`].
    pub fn list_sources(&self) -> Result<Vec<SourceRecord>, SourceError> {
        let mut sources = self.source_store.list_sources()?;
        let metrics_map = self.song_store.compute_metrics_for_all_sources()?;
        for source in &mut sources {
            let metrics = metrics_map.get(&source.id).copied().unwrap_or_default();
            source.metrics = Some(metrics);
        }
        Ok(sources)
    }

    /// Fetch one non-deleted source with metrics populated, or [`SourceError::NotFound`].
    pub fn get_source(&self, id: SourcePk) -> Result<SourceRecord, SourceError> {
        let mut source = self
            .source_store
            .get_source(id)?
            .ok_or(SourceError::NotFound(id))?;
        source.metrics = Some(self.song_store.compute_source_metrics(id)?);
        Ok(source)
    }

    /// Soft-delete a source (`deleted_at = <now>`) while keeping its `folder_key` reserved.
    pub fn delete_source(&self, id: SourcePk) -> Result<(), SourceError> {
        self.source_store.soft_delete_source(id)
    }

    /// Validate input, allocate a unique folder name, and create a new source row asynchronously.
    ///
    /// `Textfile` sources sync inline via [`Self::sync_source_async`] (falling back to
    /// `parse_heuristic` on Anthropic errors so saving never fails on network). Remote sources
    /// (`Youtube`, `Discogs`, `Spotify`) save immediately with 0 tracks without live network I/O
    /// and sync on demand via [`Self::sync_source_async`].
    pub async fn create_source_async(
        &self,
        input: CreateSourceInput,
    ) -> Result<SourceRecord, SourceError> {
        let mut record = self.source_store.create_source(&input)?;
        if record.source_type == SourceType::Textfile {
            self.sync_source_async(record.id).await?;
        }
        record.metrics = Some(self.song_store.compute_source_metrics(record.id)?);
        Ok(record)
    }

    /// Validate and apply a partial update to an existing source asynchronously (keeping
    /// `folder_name` and `folder_key` frozen).
    ///
    /// `Textfile` content or mode edits sync inline via [`Self::sync_source_async`]; remote
    /// sources save immediately without live network I/O.
    pub async fn update_source_async(
        &self,
        id: SourcePk,
        input: UpdateSourceInput,
    ) -> Result<SourceRecord, SourceError> {
        let (mut updated, should_resync) = self.source_store.update_source(id, &input)?;
        if should_resync {
            let min_flight_id = self.sync_locks.current_flight_id()?;
            self.sync_source_async_after(id, min_flight_id).await?;
        }
        updated.metrics = Some(self.song_store.compute_source_metrics(id)?);
        Ok(updated)
    }

    /// Fetch entries for any source type (`Textfile`, `Youtube`, `Discogs`, `Spotify`) without
    /// persisting changes and without holding any [`AppDb`] lock across network, subprocess, or
    /// `TitleParser` calls (`CODING_STANDARDS.md` rule 3).
    pub async fn fetch_async(&self, id: SourcePk) -> Result<Vec<SourceEntry>, SourceError> {
        let source = self
            .source_store
            .get_source(id)?
            .ok_or(SourceError::NotFound(id))?;

        let ctx = match source.config {
            SourceConfig::Textfile { .. } => FetchContext {
                known_ids: self.song_store.get_known_ids()?,
                known_raw_titles: self
                    .song_store
                    .get_known_raw_titles(Some(SourceType::Textfile))?,
            },
            SourceConfig::Youtube { .. }
            | SourceConfig::Discogs { .. }
            | SourceConfig::Spotify { .. } => FetchContext {
                known_ids: self.song_store.get_known_ids()?,
                known_raw_titles: HashMap::new(),
            },
        };

        // Zero AppDb locks are held beyond this point while running provider I/O, yt-dlp, oEmbed,
        // or TitleParser calls.
        match source.config {
            SourceConfig::Textfile { mode } => {
                let content = source.songs_text.as_deref().unwrap_or("");
                match &self.providers {
                    Some(providers) => {
                        TextFileSource::new()
                            .fetch_with_parser(content, mode, &ctx, &providers.title_parser)
                            .await
                    }
                    None => TextFileSource::new().fetch(content, mode, &ctx),
                }
            }
            SourceConfig::Youtube { ref playlist_url } => {
                let providers = self
                    .providers
                    .as_ref()
                    .ok_or(SourceError::ProvidersNotConfigured(SourceType::Youtube))?;
                providers.youtube.fetch(playlist_url, &ctx).await
            }
            SourceConfig::Discogs {
                ref username,
                list_type,
            } => {
                let providers = self
                    .providers
                    .as_ref()
                    .ok_or(SourceError::ProvidersNotConfigured(SourceType::Discogs))?;
                providers.discogs.fetch(username, list_type, &ctx).await
            }
            SourceConfig::Spotify { ref playlist_url } => {
                let providers = self
                    .providers
                    .as_ref()
                    .ok_or(SourceError::ProvidersNotConfigured(SourceType::Spotify))?;
                providers.spotify.fetch(playlist_url, &ctx).await
            }
        }
    }

    /// Fetch and ingest entries for any source type under the per-source single-flight coalescing
    /// lock, committing via [`SongStore::add_songs`] in one short transaction
    /// (`CODING_STANDARDS.md` rules 1 and 3).
    ///
    /// Concurrent syncs on the same `id` execute one fetch and deliver its result or error to all
    /// callers; syncs on different sources run concurrently; failed, cancelled, or dropped syncs
    /// clear their lock immediately.
    pub async fn sync_source_async(&self, id: SourcePk) -> Result<SyncSourceResult, SourceError> {
        self.sync_source_async_after(id, 0).await
    }

    async fn sync_source_async_after(
        &self,
        id: SourcePk,
        min_flight_id: u64,
    ) -> Result<SyncSourceResult, SourceError> {
        loop {
            match self.sync_locks.acquire_or_join(id, min_flight_id)? {
                FlightTicket::Leader(guard) => {
                    let result = self.run_sync_source_once(id).await;
                    let shared = match &result {
                        Ok(summary) => SharedFlightOutcome::Ok(*summary),
                        Err(err) => {
                            SharedFlightOutcome::Err(ClonedSourceError::from_source_error(err))
                        }
                    };
                    guard.finish(shared);
                    return result;
                }
                FlightTicket::Join {
                    mut rx,
                    satisfies_min_flight,
                } => {
                    let state = match rx
                        .wait_for(|state| !matches!(state, FlightState::Running))
                        .await
                    {
                        Ok(guard) => guard.clone(),
                        Err(_) => FlightState::LeaderCancelled,
                    };
                    match state {
                        FlightState::Done(outcome) if satisfies_min_flight => {
                            return match outcome {
                                SharedFlightOutcome::Ok(summary) => Ok(summary),
                                SharedFlightOutcome::Err(err) => Err(err.into_source_error()),
                            };
                        }
                        FlightState::Done(_)
                        | FlightState::LeaderCancelled
                        | FlightState::Running => {
                            continue;
                        }
                    }
                }
            }
        }
    }

    async fn run_sync_source_once(&self, id: SourcePk) -> Result<SyncSourceResult, SourceError> {
        let entries = self.fetch_async(id).await?;
        let fetched = entries.len();
        let new_songs: Vec<NewSong> = entries
            .into_iter()
            .map(|entry| entry.into_new_song(id))
            .collect();

        if self.source_store.get_source(id)?.is_none() {
            return Err(SourceError::NotFound(id));
        }

        let added = self.song_store.add_songs(&new_songs, Some(id))?;
        let metrics = self.song_store.compute_source_metrics(id)?;
        let total_memberships = usize::try_from(metrics.total).unwrap_or(usize::MAX);
        Ok(SyncSourceResult {
            source_id: id,
            fetched,
            added,
            total_memberships,
        })
    }

    #[cfg(test)]
    fn in_flight_count(&self) -> usize {
        self.sync_locks
            .table
            .lock()
            .map(|guard| guard.by_source.len())
            .unwrap_or(0)
    }

    #[cfg(test)]
    fn in_flight_joiner_count(&self, id: SourcePk) -> usize {
        self.sync_locks
            .table
            .lock()
            .ok()
            .and_then(|guard| {
                guard
                    .by_source
                    .get(&id)
                    .map(|entry| entry.tx.receiver_count())
            })
            .unwrap_or(0)
    }

    /// Load one paginated page of songs and metrics for `id` via [`SongStore::get_source_songs`].
    pub fn get_source_songs(
        &self,
        id: SourcePk,
        query: &SourceSongsQuery,
    ) -> Result<SourceSongsPage, SourceError> {
        let mut source = self
            .source_store
            .get_source(id)?
            .ok_or(SourceError::NotFound(id))?;
        let page_data = self.song_store.get_source_songs(id, query)?;
        source.metrics = Some(page_data.metrics);
        Ok(SourceSongsPage {
            source,
            songs: page_data.songs,
            metrics: page_data.metrics,
            statuses: page_data.statuses,
            page: page_data.page,
            per_page: page_data.per_page,
            total: page_data.total,
            total_pages: page_data.total_pages,
        })
    }

    /// Check a proposed rename of a folder directly under the dest root (ADR-0005). The new
    /// name is refused when it is reserved (`Unsorted`, `YYYY-MM`), when it is not a usable
    /// folder name, or when its `folder_key` equals the folder of a source other than the one
    /// that owns `old_name`, soft-deleted sources included. A case-only rename of a source's own
    /// folder is allowed. Subfolders and share root folders never reach this check.
    pub fn validate_dest_folder_rename(
        &self,
        request: &DestFolderRenameRequest,
    ) -> Result<DestFolderRenameCheck, SourceError> {
        let rows = self.db.read(source_folder_rows)?;
        Ok(check_dest_folder_rename(&rows, request))
    }

    /// Every source's folder, soft-deleted sources included, ordered by id.
    pub(crate) fn source_folders(&self) -> Result<Vec<SourceFolderRow>, SourceError> {
        self.db.read(source_folder_rows)
    }

    /// Every source's `folder_key`, soft-deleted sources included.
    pub(crate) fn source_folder_keys(&self) -> Result<Vec<String>, SourceError> {
        Ok(self
            .source_folders()?
            .into_iter()
            .map(|row| row.folder_key)
            .collect())
    }

    /// Point the source whose folder is `old_name` at `new_name` after a top-level dest folder
    /// rename, in one transaction. Returns the updated source, or `None` when no source owns
    /// `old_name`. Applies the checks of [`Self::validate_dest_folder_rename`] and refuses with
    /// [`SourceError::Validation`] when they fail. Repeating a rename already applied writes
    /// nothing.
    pub fn update_source_folder_name(
        &self,
        old_name: &str,
        new_name: &str,
    ) -> Result<Option<SourcePk>, SourceError> {
        let request = DestFolderRenameRequest {
            old_name: old_name.to_string(),
            new_name: new_name.to_string(),
        };
        let old_key = source_folder_key(old_name);
        let new_key = source_folder_key(new_name);
        self.db.transaction(|tx| {
            let rows = source_folder_rows(tx)?;
            let Some(owner) = rows.iter().find(|row| row.folder_key == old_key.as_str()) else {
                return Ok(None);
            };
            if owner.folder_name == new_name {
                return Ok(Some(owner.id));
            }
            if let DestFolderRenameCheck::Refused(refusal) =
                check_dest_folder_rename(&rows, &request)
            {
                return Err(SourceError::Validation(vec![format!(
                    "source folder rename refused: {refusal:?}"
                )]));
            }
            let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
            tx.execute(
                "UPDATE sources
                 SET folder_name = ?1, folder_key = ?2, date_updated = ?3
                 WHERE id = ?4",
                rusqlite::params![new_name, new_key.as_str(), now, owner.id.get()],
            )?;
            Ok(Some(owner.id))
        })
    }
}

/// One `sources` row as the folder rename checks read it, soft-deleted rows included.
pub(crate) struct SourceFolderRow {
    pub(crate) id: SourcePk,
    name: String,
    pub(crate) folder_name: String,
    folder_key: String,
    pub(crate) soft_deleted: bool,
}

fn source_folder_rows(conn: &rusqlite::Connection) -> Result<Vec<SourceFolderRow>, SourceError> {
    let mut stmt = conn.prepare(
        "SELECT id, name, folder_name, folder_key, deleted_at IS NOT NULL
         FROM sources
         ORDER BY id ASC",
    )?;
    let raw = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, bool>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    raw.into_iter()
        .map(|(id, name, folder_name, folder_key, soft_deleted)| {
            Ok(SourceFolderRow {
                id: SourcePk::new(id)?,
                name,
                folder_name,
                folder_key,
                soft_deleted,
            })
        })
        .collect()
}

/// The rename rules of [`Sources::validate_dest_folder_rename`] over already loaded rows.
fn check_dest_folder_rename(
    rows: &[SourceFolderRow],
    request: &DestFolderRenameRequest,
) -> DestFolderRenameCheck {
    let new_name = request.new_name.as_str();
    if let Some(reason) = invalid_folder_name_reason(new_name) {
        return DestFolderRenameCheck::Refused(DestFolderRenameRefusal::Invalid { reason });
    }
    let new_key = source_folder_key(new_name);
    if is_reserved_source_folder_key(&new_key) {
        return DestFolderRenameCheck::Refused(DestFolderRenameRefusal::Reserved {
            name: new_name.to_string(),
        });
    }
    let old_key = source_folder_key(&request.old_name);
    let renames_source_folder = rows.iter().any(|row| row.folder_key == old_key.as_str());
    if renames_source_folder
        && sanitize_source_segment(new_name, SOURCE_FOLDER_MAX_BYTES) != new_name
    {
        return DestFolderRenameCheck::Refused(DestFolderRenameRefusal::Invalid {
            reason: format!(
                "a source folder name must stay within the source folder rules ({SOURCE_FOLDER_MAX_BYTES} bytes, no reserved characters)"
            ),
        });
    }
    if new_key != old_key {
        if let Some(row) = rows.iter().find(|row| row.folder_key == new_key.as_str()) {
            return DestFolderRenameCheck::Refused(DestFolderRenameRefusal::CollidesWithSource {
                source_name: row.name.clone(),
                soft_deleted: row.soft_deleted,
            });
        }
    }
    DestFolderRenameCheck::Allowed
}

fn invalid_folder_name_reason(name: &str) -> Option<String> {
    if name.trim().is_empty() {
        return Some("the folder name is empty".to_string());
    }
    if name.contains('/') || name.contains('\0') {
        return Some("the folder name holds a slash or a NUL byte".to_string());
    }
    if name.starts_with('.') {
        return Some("the folder name starts with a dot".to_string());
    }
    None
}

#[cfg(test)]
mod tests {
    use soulsync_core::app_db::AppDb;
    use soulsync_core::core_migrations;

    use crate::migrations::sync_migrations;
    use crate::slskd::{PeerUsername, RemotePath};
    use crate::songs::{
        DeliveryCommitTarget, MembershipStatus, QueueTrackSelection, SearchMode, SongStatus,
        SortDirection, SourceSongStatusFilter, SourceSongsSort, SourceType,
    };

    use super::*;

    struct SourcesFixture {
        db: Arc<AppDb>,
        song_store: SongStore,
        lifecycle: SongLifecycle,
        sources: Sources,
    }

    fn fixture() -> SourcesFixture {
        let db = Arc::new(
            AppDb::open_in_memory(&[core_migrations(), sync_migrations()])
                .expect("open in-memory app db"),
        );
        let song_store = SongStore::new(Arc::clone(&db));
        let lifecycle = SongLifecycle::new(song_store.clone());
        let sources = Sources::new(Arc::clone(&db), song_store.clone(), lifecycle.clone());
        SourcesFixture {
            db,
            song_store,
            lifecycle,
            sources,
        }
    }

    #[tokio::test]
    async fn crud_validation_frozen_folders_and_soft_delete_reservation() {
        let f = fixture();

        // Validation rejects blank names, missing URLs/usernames, and empty textfiles on create.
        assert!(matches!(
            f.sources
                .create_source_async(CreateSourceInput {
                    name: "   ".to_string(),
                    config: SourceConfig::Youtube {
                        playlist_url: "https://youtube.com/playlist?list=1".to_string(),
                    },
                    songs_text: None,
                })
                .await,
            Err(SourceError::Validation(_))
        ));
        assert!(matches!(
            f.sources
                .create_source_async(CreateSourceInput {
                    name: "No URL".to_string(),
                    config: SourceConfig::Youtube {
                        playlist_url: "  ".to_string(),
                    },
                    songs_text: None,
                })
                .await,
            Err(SourceError::Validation(_))
        ));
        assert!(matches!(
            f.sources
                .create_source_async(CreateSourceInput {
                    name: "No Spotify URL".to_string(),
                    config: SourceConfig::Spotify {
                        playlist_url: "".to_string(),
                    },
                    songs_text: None,
                })
                .await,
            Err(SourceError::Validation(_))
        ));
        assert!(matches!(
            f.sources
                .create_source_async(CreateSourceInput {
                    name: "No User".to_string(),
                    config: SourceConfig::Discogs {
                        username: " ".to_string(),
                        list_type: DiscogsListType::Collection,
                    },
                    songs_text: None,
                })
                .await,
            Err(SourceError::Validation(_))
        ));
        assert!(matches!(
            f.sources
                .create_source_async(CreateSourceInput {
                    name: "Empty Text".to_string(),
                    config: SourceConfig::Textfile {
                        mode: SearchMode::Track,
                    },
                    songs_text: Some("   \n  ".to_string()),
                })
                .await,
            Err(SourceError::Validation(_))
        ));

        // Create YouTube and Spotify sources colliding on folder_key -> -2 suffix.
        let yt = f
            .sources
            .create_source_async(CreateSourceInput {
                name: "  Pikes 20 ".to_string(),
                config: SourceConfig::Youtube {
                    playlist_url: " https://www.youtube.com/playlist?list=PL1 ".to_string(),
                },
                songs_text: None,
            })
            .await
            .expect("create youtube source");
        assert_eq!(yt.name, "Pikes 20");
        assert_eq!(yt.folder_name.as_str(), "Pikes 20");
        assert_eq!(yt.folder_key.as_str(), "pikes 20");
        assert!(yt.enabled);
        assert_eq!(yt.songs_text, None);
        assert_eq!(
            yt.config,
            SourceConfig::Youtube {
                playlist_url: "https://www.youtube.com/playlist?list=PL1".to_string(),
            }
        );

        let sp = f
            .sources
            .create_source_async(CreateSourceInput {
                name: "pikes 20".to_string(),
                config: SourceConfig::Spotify {
                    playlist_url: "https://open.spotify.com/playlist/abc".to_string(),
                },
                songs_text: None,
            })
            .await
            .expect("create spotify source");
        assert_eq!(sp.folder_name.as_str(), "pikes 20-2");
        assert_eq!(sp.folder_key.as_str(), "pikes 20-2");

        // Disable Spotify and verify list_sources returns both enabled and disabled rows.
        let sp_disabled = f
            .sources
            .update_source_async(
                sp.id,
                UpdateSourceInput {
                    enabled: Some(false),
                    ..Default::default()
                },
            )
            .await
            .expect("disable spotify");
        assert!(!sp_disabled.enabled);
        assert_eq!(sp_disabled.folder_name.as_str(), "pikes 20-2");

        let listed = f.sources.list_sources().expect("list sources");
        assert_eq!(listed.len(), 2);

        // Rename YouTube source: folder_name and folder_key stay frozen.
        let yt_renamed = f
            .sources
            .update_source_async(
                yt.id,
                UpdateSourceInput {
                    name: Some("Pikes Renamed 2026".to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("rename youtube");
        assert_eq!(yt_renamed.name, "Pikes Renamed 2026");
        assert_eq!(yt_renamed.folder_name.as_str(), "Pikes 20");
        assert_eq!(yt_renamed.folder_key.as_str(), "pikes 20");

        // Reject blank name on update.
        assert!(matches!(
            f.sources
                .update_source_async(
                    yt.id,
                    UpdateSourceInput {
                        name: Some("   ".to_string()),
                        ..Default::default()
                    },
                )
                .await,
            Err(SourceError::Validation(_))
        ));

        // Soft-delete YouTube source: hidden from reads, folder_key stays reserved.
        f.sources.delete_source(yt.id).expect("soft delete youtube");
        assert!(matches!(
            f.sources.get_source(yt.id),
            Err(SourceError::NotFound(id)) if id == yt.id
        ));
        assert!(matches!(
            f.sources.delete_source(yt.id),
            Err(SourceError::NotFound(id)) if id == yt.id
        ));
        let listed_after_delete = f.sources.list_sources().expect("list after delete");
        assert_eq!(listed_after_delete.len(), 1);
        assert_eq!(listed_after_delete[0].id, sp.id);

        // Creating another "Pikes 20" gets "-3", never reusing soft-deleted "pikes 20".
        let discogs = f
            .sources
            .create_source_async(CreateSourceInput {
                name: "Pikes 20".to_string(),
                config: SourceConfig::Discogs {
                    username: "crate_digger".to_string(),
                    list_type: DiscogsListType::Wantlist,
                },
                songs_text: None,
            })
            .await
            .expect("create discogs source");
        assert_eq!(discogs.folder_name.as_str(), "Pikes 20-3");
        assert_eq!(discogs.folder_key.as_str(), "pikes 20-3");
    }

    #[tokio::test]
    async fn textfile_source_stores_content_auto_syncs_handles_duplicates_edits_removed_lines_and_preserves_delivered(
    ) {
        let f = fixture();

        let created = f
            .sources
            .create_source_async(CreateSourceInput {
                name: "Warmup List".to_string(),
                config: SourceConfig::Textfile {
                    mode: SearchMode::Track,
                },
                songs_text: Some(
                    "# comment\nFour Tet - Baby\nBurial \u{2013} Archangel\nFour Tet - Baby\nUntitled Raw Cut\n"
                        .to_string(),
                ),
            }).await
            .expect("create textfile source");

        // Content stored in DB (no disk path in config) and exposed as songs_text.
        assert_eq!(
            created.songs_text.as_deref(),
            Some("# comment\nFour Tet - Baby\nBurial \u{2013} Archangel\nFour Tet - Baby\nUntitled Raw Cut")
        );
        assert_eq!(
            created.config,
            SourceConfig::Textfile {
                mode: SearchMode::Track,
            }
        );
        // Auto-sync on create ingested 3 unique songs (duplicate Four Tet deduplicated).
        let metrics = created.metrics.expect("metrics populated on create");
        assert_eq!(metrics.total, 3);
        assert_eq!(metrics.pending, 3);
        assert_eq!(metrics.delivered, 0);

        let baby_id = make_track_source_id("Four Tet", "Baby").expect("baby id");
        let burial_id = make_track_source_id("Burial", "Archangel").expect("burial id");
        let raw_id = make_raw_line_source_id("Untitled Raw Cut").expect("raw id");

        let raw_song = f
            .song_store
            .get_song(&raw_id)
            .expect("get raw song")
            .expect("raw song exists");
        assert_eq!(raw_song.artist, "");
        assert_eq!(raw_song.title, "Untitled Raw Cut");

        // Transition Four Tet - Baby to Delivered through SongLifecycle.
        f.lifecycle.begin_search(&baby_id).expect("begin search");
        f.lifecycle
            .mark_queued_from_search(
                &baby_id,
                &QueueTrackSelection {
                    username: PeerUsername::new("peer1").expect("peer"),
                    filename: RemotePath::new("Music\\Four Tet - Baby.flac").expect("path"),
                    size: std::num::NonZeroU64::new(1_000).expect("size"),
                    format: Some("flac".to_string()),
                    bitrate: Some(1000),
                },
            )
            .expect("queue");
        f.lifecycle
            .mark_downloaded(&baby_id, Some("/staging/baby.flac"))
            .expect("download");
        f.lifecycle
            .mark_delivered(
                &baby_id,
                "Warmup List/Four Tet - Baby.flac",
                &[DeliveryCommitTarget {
                    source_pk: created.id,
                    delivered_path: "Warmup List/Four Tet - Baby.flac".to_string(),
                    delivered_file_id: None,
                    delivered_size: Some(30_000_000),
                }],
            )
            .expect("deliver");

        // On-demand sync_source is idempotent and never resets delivered status.
        let resync = f
            .sources
            .sync_source_async(created.id)
            .await
            .expect("sync_source");
        assert_eq!(resync.source_id, created.id);
        assert_eq!(resync.fetched, 4); // 4 valid lines including duplicate
        assert_eq!(resync.added, 0);
        assert_eq!(resync.total_memberships, 3);

        let baby_after = f
            .song_store
            .get_song(&baby_id)
            .expect("get baby")
            .expect("baby exists");
        assert_eq!(baby_after.status, SongStatus::Delivered);
        let memberships = f
            .song_store
            .get_memberships(&baby_id)
            .expect("get memberships");
        assert_eq!(memberships.len(), 1);
        assert_eq!(memberships[0].status, MembershipStatus::Delivered);

        // Edit textfile: remove "Burial – Archangel" and add "Floating Points - Birth4000".
        // Auto-sync adds the new song while preserving the removed song's existing record and membership.
        let edited = f
            .sources
            .update_source_async(
                created.id,
                UpdateSourceInput {
                    songs_text: Some("Four Tet - Baby\nFloating Points - Birth4000\n".to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("edit textfile");
        assert_eq!(
            edited.songs_text.as_deref(),
            Some("Four Tet - Baby\nFloating Points - Birth4000")
        );
        assert_eq!(edited.metrics.expect("metrics after edit").total, 4);
        assert_eq!(edited.metrics.expect("metrics after edit").delivered, 1);

        // Removed line stays in DB (additive ingestion matching automator/main.py).
        assert!(f
            .song_store
            .get_song(&burial_id)
            .expect("get removed line song")
            .is_some());
        let fp_id = make_track_source_id("Floating Points", "Birth4000").expect("fp id");
        assert!(f
            .song_store
            .get_song(&fp_id)
            .expect("get newly added song")
            .is_some());

        // Second textfile source sharing "Four Tet - Baby" gets a pending membership without resetting delivered song.
        let second = f
            .sources
            .create_source_async(CreateSourceInput {
                name: "Second Crate".to_string(),
                config: SourceConfig::Textfile {
                    mode: SearchMode::Track,
                },
                songs_text: Some("Four Tet - Baby".to_string()),
            })
            .await
            .expect("create second source");
        assert_eq!(second.metrics.expect("second metrics").total, 1);
        let shared_memberships = f
            .song_store
            .get_memberships(&baby_id)
            .expect("shared memberships");
        assert_eq!(shared_memberships.len(), 2);
        assert_eq!(
            f.song_store
                .get_song(&baby_id)
                .expect("get shared baby")
                .expect("baby exists")
                .status,
            SongStatus::Delivered
        );
    }

    #[tokio::test]
    async fn textfile_album_mode_and_mode_switch_on_edit() {
        let f = fixture();

        let album_src = f
            .sources
            .create_source_async(CreateSourceInput {
                name: "Albums".to_string(),
                config: SourceConfig::Textfile {
                    mode: SearchMode::Album,
                },
                songs_text: Some(
                    "Boards of Canada - Geogaddi\nMalformed Line\nDaft Punk - Discovery\n"
                        .to_string(),
                ),
            })
            .await
            .expect("create album textfile source");
        assert_eq!(album_src.metrics.expect("album metrics").total, 2);

        let page = f
            .sources
            .get_source_songs(
                album_src.id,
                &SourceSongsQuery {
                    sort: SourceSongsSort::Artist,
                    dir: SortDirection::Asc,
                    ..Default::default()
                },
            )
            .expect("get album source songs");
        assert_eq!(page.total, 2);
        assert_eq!(
            page.songs[0].song_id.as_str(),
            "Boards of Canada - Geogaddi"
        );
        assert_eq!(page.songs[0].artist, "Boards of Canada");
        assert_eq!(page.songs[0].title, "Geogaddi");
        assert_eq!(page.songs[0].search_mode, SearchMode::Album);
        assert_eq!(page.songs[1].song_id.as_str(), "Daft Punk - Discovery");

        // Switching mode from Album -> Track via update_source auto-resyncs and ingests track entries.
        let switched = f
            .sources
            .update_source_async(
                album_src.id,
                UpdateSourceInput {
                    mode: Some(SearchMode::Track),
                    ..Default::default()
                },
            )
            .await
            .expect("switch mode to track");
        assert_eq!(
            switched.config,
            SourceConfig::Textfile {
                mode: SearchMode::Track,
            }
        );
        // Existing 2 album rows + 3 new track rows (including "Malformed Line") = 5.
        assert_eq!(
            switched.metrics.expect("metrics after mode switch").total,
            5
        );
    }

    #[tokio::test]
    async fn sync_and_fetch_without_providers_reject_remote_source_types_with_typed_error() {
        let f = fixture();

        let yt = f
            .sources
            .create_source_async(CreateSourceInput {
                name: "YT".to_string(),
                config: SourceConfig::Youtube {
                    playlist_url: "https://youtube.com/playlist?list=PL1".to_string(),
                },
                songs_text: None,
            })
            .await
            .expect("create yt");
        let sp = f
            .sources
            .create_source_async(CreateSourceInput {
                name: "SP".to_string(),
                config: SourceConfig::Spotify {
                    playlist_url: "https://open.spotify.com/playlist/1".to_string(),
                },
                songs_text: None,
            })
            .await
            .expect("create sp");
        let dc = f
            .sources
            .create_source_async(CreateSourceInput {
                name: "DC".to_string(),
                config: SourceConfig::Discogs {
                    username: "user".to_string(),
                    list_type: DiscogsListType::Collection,
                },
                songs_text: None,
            })
            .await
            .expect("create dc");

        for (id, expected_type) in [
            (yt.id, SourceType::Youtube),
            (sp.id, SourceType::Spotify),
            (dc.id, SourceType::Discogs),
        ] {
            assert!(matches!(
                f.sources.fetch_async(id).await,
                Err(SourceError::ProvidersNotConfigured(ty)) if ty == expected_type
            ));
            assert!(matches!(
                f.sources.sync_source_async(id).await,
                Err(SourceError::ProvidersNotConfigured(ty)) if ty == expected_type
            ));
        }
    }

    #[tokio::test]
    async fn get_source_songs_supports_pagination_filtering_sorting_and_imported_source_ids() {
        let f = fixture();

        let src = f
            .sources
            .create_source_async(CreateSourceInput {
                name: "Club Cuts".to_string(),
                config: SourceConfig::Textfile {
                    mode: SearchMode::Track,
                },
                songs_text: Some("Alpha - One\nBeta - Two\nGamma - Three\n".to_string()),
            })
            .await
            .expect("create source");

        let page1 = f
            .sources
            .get_source_songs(
                src.id,
                &SourceSongsQuery {
                    q: None,
                    status: Some(SourceSongStatusFilter::Song(SongStatus::New)),
                    sort: SourceSongsSort::Artist,
                    dir: SortDirection::Asc,
                    page: 1,
                    per_page: 2,
                },
            )
            .expect("page 1");
        assert_eq!(page1.source.id, src.id);
        assert_eq!(
            page1.source.songs_text.as_deref(),
            Some("Alpha - One\nBeta - Two\nGamma - Three")
        );
        assert_eq!(page1.songs.len(), 2);
        assert_eq!(page1.songs[0].artist, "Alpha");
        assert_eq!(page1.songs[1].artist, "Beta");
        assert_eq!(page1.page, 1);
        assert_eq!(page1.per_page, 2);
        assert_eq!(page1.total, 3);
        assert_eq!(page1.total_pages, 2);
        assert_eq!(page1.statuses, vec![SongStatus::New]);

        let filtered = f
            .sources
            .get_source_songs(
                src.id,
                &SourceSongsQuery {
                    q: Some("Gam".to_string()),
                    ..Default::default()
                },
            )
            .expect("filtered");
        assert_eq!(filtered.total, 1);
        assert_eq!(filtered.songs[0].artist, "Gamma");

        // Phase 6 importer compatibility: explicit source ID (e.g. 12), legacy `path` in config_json,
        // and NULL `content` (like an imported source whose disk textfile was missing).
        f.db.transaction(|tx| -> Result<(), SourceError> {
            tx.execute(
                "INSERT INTO sources (id, type, name, folder_name, folder_key, config_json, content, enabled, date_added)
                 VALUES (12, 'textfile', 'Theo', 'Theo', 'theo', '{\"mode\":\"track\",\"path\":\"/data/textfiles/source-12.txt\"}', NULL, 1, '2026-01-01T00:00:00Z')",
                [],
            )?;
            Ok(())
        })
        .expect("insert imported source 12");

        let imported_pk = SourcePk::new(12).expect("pk 12");
        let imported = f
            .sources
            .get_source(imported_pk)
            .expect("get imported source");
        assert_eq!(imported.id, imported_pk);
        assert_eq!(imported.name, "Theo");
        assert_eq!(imported.songs_text.as_deref(), Some(""));
        assert_eq!(
            imported.config,
            SourceConfig::Textfile {
                mode: SearchMode::Track,
            }
        );
        let imported_sync = f
            .sources
            .sync_source_async(imported_pk)
            .await
            .expect("sync empty imported source");
        assert_eq!(imported_sync.fetched, 0);
        assert_eq!(imported_sync.added, 0);
        assert_eq!(imported_sync.total_memberships, 0);
    }

    // -----------------------------------------------------------------------
    // Phase 4 async Sources, unified dispatch, DB lock freedom & single-flight tests
    // -----------------------------------------------------------------------

    use std::collections::VecDeque;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use soulsync_core::secrets::{InMemorySecretStore, SecretValue};
    use soulsync_core::settings::SettingsStore;
    use tempfile::TempDir;
    use tokio::sync::Barrier;

    /// Level-triggered async latch backed by `tokio::sync::watch` so signaling before or after
    /// `wait()` never drops a wakeup under parallel test scheduling or CPU load.
    #[derive(Clone)]
    struct Latch {
        tx: watch::Sender<bool>,
    }

    impl Latch {
        fn new() -> Self {
            let (tx, _rx) = watch::channel(false);
            Self { tx }
        }

        fn signal(&self) {
            self.tx.send_replace(true);
        }

        async fn wait(&self) {
            let mut rx = self.tx.subscribe();
            let _ = rx.wait_for(|&fired| fired).await;
        }
    }

    use crate::discogs::{
        DiscogsArtist, DiscogsBasicInformation, DiscogsPagination, DiscogsReleaseItem,
        DiscogsReleasePage, FakeDiscogsClient,
    };
    use crate::settings::EngineSettings;
    use crate::songs::SongId;
    use crate::spotify::{FakeSpotifyClient, SpotifyError, SpotifyPlaylistId, SpotifyTrack};
    use crate::title_parser::{
        AnthropicClient, AnthropicFuture, FakeAnthropicClient, ParsedTitle, TitleParseInput,
        TitleParserError,
    };
    use crate::yt_dlp::{FakeYtDlpRunner, FlatPlaylistEntry, YtDlpError, YtDlpFuture, YtDlpRunner};

    struct Phase4Fixture {
        _tmp: TempDir,
        db: Arc<AppDb>,
        song_store: SongStore,
        settings: EngineSettings,
        yt_dlp: Arc<FakeYtDlpRunner>,
        oembed: Arc<FakeOEmbedClient>,
        anthropic: Arc<FakeAnthropicClient>,
        discogs_client: Arc<FakeDiscogsClient>,
        spotify_client: Arc<FakeSpotifyClient>,
        sources: Sources,
    }

    fn phase4_fixture() -> Phase4Fixture {
        let tmp = tempfile::tempdir().expect("tempdir for AppDb");
        let db_path = tmp.path().join("library.db");
        let db = Arc::new(
            AppDb::open(&db_path, &[core_migrations(), sync_migrations()])
                .expect("open temp file AppDb"),
        );
        let song_store = SongStore::new(Arc::clone(&db));
        let lifecycle = SongLifecycle::new(song_store.clone());
        let settings = EngineSettings::new(
            SettingsStore::new(Arc::clone(&db)),
            Arc::new(InMemorySecretStore::new()),
        );
        let yt_dlp = Arc::new(FakeYtDlpRunner::new());
        let oembed = Arc::new(FakeOEmbedClient::new());
        let anthropic = Arc::new(FakeAnthropicClient::new());
        let discogs_client = Arc::new(FakeDiscogsClient::new());
        let spotify_client = Arc::new(FakeSpotifyClient::new());

        let title_parser = TitleParser::new(settings.clone(), anthropic.clone());
        let providers = SourceProviders {
            youtube: YoutubeSource::new(yt_dlp.clone(), title_parser.clone(), oembed.clone()),
            discogs: DiscogsSource::new(settings.clone(), discogs_client.clone()),
            spotify: SpotifySource::new(settings.clone(), spotify_client.clone()),
            title_parser,
        };
        let sources =
            Sources::with_providers(Arc::clone(&db), song_store.clone(), lifecycle, providers);

        Phase4Fixture {
            _tmp: tmp,
            db,
            song_store,
            settings,
            yt_dlp,
            oembed,
            anthropic,
            discogs_client,
            spotify_client,
            sources,
        }
    }

    struct ScriptedYtDlpCall {
        entered: Option<Latch>,
        release: Option<Latch>,
        barrier: Option<Arc<Barrier>>,
        outcome: Result<Vec<FlatPlaylistEntry>, YtDlpError>,
    }

    struct ControlledYtDlpRunner {
        queue: Mutex<VecDeque<ScriptedYtDlpCall>>,
        starts: AtomicUsize,
        active: AtomicUsize,
        max_active: AtomicUsize,
    }

    impl ControlledYtDlpRunner {
        fn new(calls: Vec<ScriptedYtDlpCall>) -> Self {
            Self {
                queue: Mutex::new(VecDeque::from(calls)),
                starts: AtomicUsize::new(0),
                active: AtomicUsize::new(0),
                max_active: AtomicUsize::new(0),
            }
        }

        fn push(&self, call: ScriptedYtDlpCall) {
            self.queue.lock().expect("lock queue").push_back(call);
        }

        fn start_count(&self) -> usize {
            self.starts.load(Ordering::SeqCst)
        }

        fn max_concurrent(&self) -> usize {
            self.max_active.load(Ordering::SeqCst)
        }
    }

    impl YtDlpRunner for ControlledYtDlpRunner {
        fn fetch_flat_playlist<'a>(
            &'a self,
            _playlist_url: &'a str,
        ) -> YtDlpFuture<'a, Vec<FlatPlaylistEntry>> {
            self.starts.fetch_add(1, Ordering::SeqCst);
            let scripted = self.queue.lock().expect("lock queue").pop_front();
            Box::pin(async move {
                let now_active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
                self.max_active.fetch_max(now_active, Ordering::SeqCst);

                struct ActiveDec<'b>(&'b AtomicUsize);
                impl Drop for ActiveDec<'_> {
                    fn drop(&mut self) {
                        self.0.fetch_sub(1, Ordering::SeqCst);
                    }
                }
                let _dec = ActiveDec(&self.active);

                let Some(call) = scripted else {
                    return Err(YtDlpError::InvalidJson {
                        detail: "no scripted yt-dlp call left".to_string(),
                    });
                };

                if let Some(entered) = call.entered {
                    entered.signal();
                }
                if let Some(barrier) = call.barrier {
                    barrier.wait().await;
                }
                if let Some(release) = call.release {
                    release.wait().await;
                }
                call.outcome
            })
        }
    }

    struct GatedAnthropicClient {
        entered: Latch,
        release: Latch,
        gate_once: std::sync::atomic::AtomicBool,
        calls: AtomicUsize,
    }

    impl GatedAnthropicClient {
        fn new(entered: Latch, release: Latch) -> Self {
            Self {
                entered,
                release,
                gate_once: std::sync::atomic::AtomicBool::new(true),
                calls: AtomicUsize::new(0),
            }
        }
    }

    impl AnthropicClient for GatedAnthropicClient {
        fn parse_title<'a>(
            &'a self,
            _api_key: &'a SecretValue,
            input: &'a TitleParseInput,
        ) -> AnthropicFuture<'a, ParsedTitle> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let raw = input.raw_title().to_string();
            let should_gate = self.gate_once.swap(false, Ordering::SeqCst);
            let entered = self.entered.clone();
            let release = self.release.clone();
            Box::pin(async move {
                if should_gate {
                    entered.signal();
                    release.wait().await;
                }
                Ok(ParsedTitle::normalized("Parsed Artist", raw, None))
            })
        }
    }

    async fn wait_for_joiners(sources: &Sources, id: SourcePk, expected: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while sources.in_flight_joiner_count(id) != expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("timed out waiting for single-flight joiners");
    }

    fn build_sources_with_controlled(
        yt_dlp: Arc<dyn YtDlpRunner>,
        anthropic: Arc<dyn AnthropicClient>,
    ) -> (TempDir, Arc<AppDb>, SongStore, EngineSettings, Sources) {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db = Arc::new(
            AppDb::open(
                &tmp.path().join("library.db"),
                &[core_migrations(), sync_migrations()],
            )
            .expect("open temp AppDb"),
        );
        let song_store = SongStore::new(Arc::clone(&db));
        let lifecycle = SongLifecycle::new(song_store.clone());
        let settings = EngineSettings::new(
            SettingsStore::new(Arc::clone(&db)),
            Arc::new(InMemorySecretStore::new()),
        );
        let oembed = Arc::new(FakeOEmbedClient::new());
        let title_parser = TitleParser::new(settings.clone(), anthropic);
        let providers = SourceProviders {
            youtube: YoutubeSource::new(yt_dlp, title_parser.clone(), oembed),
            discogs: DiscogsSource::new(settings.clone(), Arc::new(FakeDiscogsClient::new())),
            spotify: SpotifySource::new(settings.clone(), Arc::new(FakeSpotifyClient::new())),
            title_parser,
        };
        let sources =
            Sources::with_providers(Arc::clone(&db), song_store.clone(), lifecycle, providers);
        (tmp, db, song_store, settings, sources)
    }

    #[tokio::test]
    async fn remote_create_and_update_do_not_fetch_and_failed_first_sync_is_retryable_without_duplicate_folder(
    ) {
        let f = phase4_fixture();

        // Simulate missing yt-dlp and unconfigured Discogs/Spotify credentials.
        let missing_bin = PathBuf::from("/tmp/data/yt-dlp/active/yt-dlp_macos");
        f.yt_dlp
            .set_error(Some(YtDlpError::Missing {
                path: missing_bin.clone(),
            }))
            .expect("set yt-dlp missing");

        // Saving remote sources succeeds immediately with 0 tracks and zero provider calls.
        let yt = f
            .sources
            .create_source_async(CreateSourceInput {
                name: "Late Night".to_string(),
                config: SourceConfig::Youtube {
                    playlist_url: "https://www.youtube.com/watch?v=abc&list=PLlate95".to_string(),
                },
                songs_text: None,
            })
            .await
            .expect("create youtube offline");
        let dc = f
            .sources
            .create_source_async(CreateSourceInput {
                name: "Vinyl Crate".to_string(),
                config: SourceConfig::Discogs {
                    username: "crate_digger".to_string(),
                    list_type: DiscogsListType::Collection,
                },
                songs_text: None,
            })
            .await
            .expect("create discogs without token");
        let sp = f
            .sources
            .create_source_async(CreateSourceInput {
                name: "Friday Club".to_string(),
                config: SourceConfig::Spotify {
                    playlist_url: "https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M"
                        .to_string(),
                },
                songs_text: None,
            })
            .await
            .expect("create spotify without credentials");

        assert_eq!(yt.folder_name.as_str(), "Late Night");
        assert_eq!(yt.metrics.expect("yt metrics").total, 0);
        assert_eq!(dc.folder_name.as_str(), "Vinyl Crate");
        assert_eq!(dc.metrics.expect("dc metrics").total, 0);
        assert_eq!(sp.folder_name.as_str(), "Friday Club");
        assert_eq!(sp.metrics.expect("sp metrics").total, 0);

        // Editing remote sources also makes zero provider calls and keeps folder_name frozen.
        let yt_edited = f
            .sources
            .update_source_async(
                yt.id,
                UpdateSourceInput {
                    name: Some("Late Night Renamed".to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("update youtube without fetching");
        assert_eq!(yt_edited.folder_name.as_str(), "Late Night");

        assert!(f.yt_dlp.recorded_urls().expect("yt urls").is_empty());
        assert_eq!(f.discogs_client.page_call_count().expect("dc calls"), 0);
        assert!(f
            .spotify_client
            .recorded_playlist_ids()
            .expect("sp calls")
            .is_empty());
        assert_eq!(f.anthropic.call_count().expect("anthropic calls"), 0);

        // First sync fails on each with the exact typed error the UI needs, leaving sources intact.
        let yt_err = f
            .sources
            .sync_source_async(yt.id)
            .await
            .expect_err("youtube first sync fails when yt-dlp missing");
        assert!(matches!(
            yt_err,
            SourceError::YtDlp(YtDlpError::Missing { path }) if path == missing_bin
        ));

        let dc_err = f
            .sources
            .sync_source_async(dc.id)
            .await
            .expect_err("discogs first sync fails without token");
        assert!(matches!(
            dc_err,
            SourceError::MissingCredentials {
                provider: "Discogs",
                ..
            }
        ));

        let sp_err = f
            .sources
            .sync_source_async(sp.id)
            .await
            .expect_err("spotify first sync fails without credentials");
        assert!(matches!(
            sp_err,
            SourceError::MissingCredentials {
                provider: "Spotify",
                ..
            }
        ));

        // All 3 saved sources remain intact with original folder names and 0 tracks.
        let saved = f
            .sources
            .list_sources()
            .expect("list sources after failures");
        assert_eq!(saved.len(), 3);
        assert_eq!(
            f.sources
                .get_source(yt.id)
                .expect("yt intact")
                .folder_name
                .as_str(),
            "Late Night"
        );
        assert_eq!(
            f.sources
                .get_source(dc.id)
                .expect("dc intact")
                .folder_name
                .as_str(),
            "Vinyl Crate"
        );
        assert_eq!(
            f.sources
                .get_source(sp.id)
                .expect("sp intact")
                .folder_name
                .as_str(),
            "Friday Club"
        );

        // Configure Spotify credentials but simulate 403 Development Mode refusal first.
        f.settings
            .set_spotify_app_credentials(Some("sp-client"), Some("sp-secret"))
            .expect("set sp creds");
        f.settings
            .set_spotify_refresh_token("sp-refresh")
            .expect("set sp refresh");
        f.spotify_client
            .set_error(Some(SpotifyError::PlaylistForbidden {
                message: "Forbidden".to_string(),
            }))
            .expect("set 403");
        let sp_403 = f
            .sources
            .sync_source_async(sp.id)
            .await
            .expect_err("spotify 403 surfaces typed error");
        assert!(matches!(
            sp_403,
            SourceError::Spotify(SpotifyError::PlaylistForbidden { .. })
        ));

        // Now fix yt-dlp, Discogs token, and Spotify response and retry the SAME saved sources.
        f.yt_dlp.set_error(None).expect("clear yt error");
        f.yt_dlp
            .set_playlist_entries(
                "https://www.youtube.com/playlist?list=PLlate95",
                vec![FlatPlaylistEntry::new(
                    "vid_retry_1",
                    Some("Move D - Silica".to_string()),
                )],
            )
            .expect("set yt playlist");

        f.settings
            .set_discogs_token(Some("TEST_DISCOGS_TOK_95"))
            .expect("set discogs token");
        f.discogs_client
            .set_collection_page(
                "crate_digger",
                1,
                DiscogsReleasePage {
                    pagination: DiscogsPagination {
                        page: 1,
                        pages: 1,
                        per_page: 100,
                        items: 1,
                    },
                    items: vec![DiscogsReleaseItem {
                        id: Some(777),
                        status: None,
                        unavailable: None,
                        locked: None,
                        basic_information: Some(DiscogsBasicInformation {
                            id: Some(777),
                            title: Some("Geogaddi".to_string()),
                            artists: vec![DiscogsArtist {
                                name: "Boards of Canada (2)".to_string(),
                            }],
                            status: Some("Accepted".to_string()),
                            unavailable: None,
                            locked: None,
                        }),
                    }],
                    malformed_items: 0,
                },
            )
            .expect("set discogs page");

        f.spotify_client.set_error(None).expect("clear sp error");
        f.spotify_client
            .set_playlist_tracks(
                SpotifyPlaylistId::new("37i9dQZF1DXcBWIGoYBM5M").expect("sp id"),
                vec![SpotifyTrack {
                    id: "track11111111111111111".to_string(),
                    name: "Baby".to_string(),
                    artists: vec!["Four Tet".to_string()],
                }],
            )
            .expect("set sp tracks");

        let yt_sync = f.sources.sync_source_async(yt.id).await.expect("yt retry");
        let dc_sync = f.sources.sync_source_async(dc.id).await.expect("dc retry");
        let sp_sync = f.sources.sync_source_async(sp.id).await.expect("sp retry");

        assert_eq!(
            (yt_sync.fetched, yt_sync.added, yt_sync.total_memberships),
            (1, 1, 1)
        );
        assert_eq!(
            (dc_sync.fetched, dc_sync.added, dc_sync.total_memberships),
            (1, 1, 1)
        );
        assert_eq!(
            (sp_sync.fetched, sp_sync.added, sp_sync.total_memberships),
            (1, 1, 1)
        );

        // Still exactly 3 sources with zero duplicate `-2` folders.
        let after_retry = f.sources.list_sources().expect("list after retry");
        assert_eq!(after_retry.len(), 3);
        for rec in &after_retry {
            assert!(
                !rec.folder_name.as_str().ends_with("-2"),
                "retry must never produce a -2 duplicate folder: {}",
                rec.folder_name
            );
        }
    }

    #[tokio::test]
    async fn textfile_create_and_edit_async_sync_inline_with_title_parser_and_preserve_known_ids() {
        let f = phase4_fixture();
        f.settings
            .set_anthropic_api_key(Some("TEST_ANTHROPIC_KEY_SYNC_95"))
            .expect("set anthropic key");

        f.anthropic
            .set_response(
                TitleParseInput::textfile_line("01. Aphex Twin Xtal"),
                ParsedTitle::normalized("Aphex Twin", "Xtal", None),
            )
            .expect("set xtal");
        f.anthropic
            .set_input_error(
                TitleParseInput::textfile_line("Say It by Flume (Illenium Remix)"),
                TitleParserError::Transport("network down".to_string()),
            )
            .expect("set flume fallback");
        f.anthropic
            .set_response(
                TitleParseInput::textfile_line("02. Burial Untrue"),
                ParsedTitle::normalized("Burial", "Untrue", None),
            )
            .expect("set untrue");

        let created = f
            .sources
            .create_source_async(CreateSourceInput {
                name: "Crate Notes".to_string(),
                config: SourceConfig::Textfile {
                    mode: SearchMode::Track,
                },
                songs_text: Some(
                    "Four Tet - Baby\n01. Aphex Twin Xtal\nSay It by Flume (Illenium Remix)\n"
                        .to_string(),
                ),
            })
            .await
            .expect("textfile create_source_async succeeds with heuristic fallback");

        assert_eq!(created.metrics.expect("metrics").total, 3);
        assert_eq!(f.anthropic.call_count().expect("calls"), 2);

        let xtal_id = make_raw_line_source_id("01. Aphex Twin Xtal").expect("xtal id");
        let xtal = f
            .song_store
            .get_song(&xtal_id)
            .expect("get xtal")
            .expect("xtal stored");
        assert_eq!(xtal.artist, "Aphex Twin");
        assert_eq!(xtal.title, "Xtal");

        let flume_id =
            make_raw_line_source_id("Say It by Flume (Illenium Remix)").expect("flume id");
        let flume = f
            .song_store
            .get_song(&flume_id)
            .expect("get flume")
            .expect("flume stored");
        assert_eq!(flume.artist, "Flume");
        assert_eq!(flume.title, "Say It");
        assert_eq!(flume.version.as_deref(), Some("Illenium Remix"));

        // Renaming without content/mode change does not trigger a resync or Anthropic call.
        let renamed = f
            .sources
            .update_source_async(
                created.id,
                UpdateSourceInput {
                    name: Some("Crate Notes Updated".to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("rename textfile");
        assert_eq!(renamed.name, "Crate Notes Updated");
        assert_eq!(f.anthropic.call_count().expect("calls after rename"), 2);

        // Editing content triggers inline sync and only parses the ONE newly added malformed line.
        let edited = f
            .sources
            .update_source_async(
                created.id,
                UpdateSourceInput {
                    songs_text: Some(
                        "Four Tet - Baby\n01. Aphex Twin Xtal\n02. Burial Untrue\n".to_string(),
                    ),
                    ..Default::default()
                },
            )
            .await
            .expect("edit textfile content");
        assert_eq!(edited.metrics.expect("metrics after edit").total, 4);
        assert_eq!(f.anthropic.call_count().expect("calls after edit"), 3);

        // Creating a second textfile with the same malformed line makes ZERO repeat Anthropic calls
        // while still creating the second source's membership.
        let second = f
            .sources
            .create_source_async(CreateSourceInput {
                name: "Shared Crate".to_string(),
                config: SourceConfig::Textfile {
                    mode: SearchMode::Track,
                },
                songs_text: Some("01. Aphex Twin Xtal\n".to_string()),
            })
            .await
            .expect("create second textfile");
        assert_eq!(second.metrics.expect("second metrics").total, 1);
        assert_eq!(f.anthropic.call_count().expect("no repeat calls"), 3);
        let memberships = f
            .song_store
            .get_memberships(&xtal_id)
            .expect("xtal memberships");
        assert_eq!(memberships.len(), 2);
    }

    #[tokio::test]
    async fn unified_sync_preserves_youtube_known_ids_without_reparse_and_errors_without_providers()
    {
        let f = phase4_fixture();
        f.settings
            .set_anthropic_api_key(Some("TEST_ANTHROPIC_YT_SYNC_95"))
            .expect("set key");

        f.yt_dlp
            .set_playlist_entries(
                "https://www.youtube.com/playlist?list=PL_A",
                vec![
                    FlatPlaylistEntry::new("vid_shared", Some("Move D - Silica".to_string())),
                    FlatPlaylistEntry::new("vid_priv", Some("[Private video]".to_string())),
                ],
            )
            .expect("set PL_A");
        f.yt_dlp
            .set_playlist_entries(
                "https://www.youtube.com/playlist?list=PL_B",
                vec![
                    FlatPlaylistEntry::new("vid_shared", Some("Move D - Silica".to_string())),
                    FlatPlaylistEntry::new("vid_topic", Some("Back Around".to_string())),
                ],
            )
            .expect("set PL_B");

        f.anthropic
            .set_response(
                TitleParseInput::youtube_title("Move D - Silica"),
                ParsedTitle::normalized("Move D", "Silica", None),
            )
            .expect("set shared parse");
        f.anthropic
            .set_response(
                TitleParseInput::youtube_title("Back Around"),
                ParsedTitle::normalized("", "Back Around", None),
            )
            .expect("set topic pass 1");
        f.oembed
            .set_response(
                OEmbedProvider::Youtube,
                "https://www.youtube.com/watch?v=vid_topic",
                Ok(OEmbedMetadata {
                    title: Some("Back Around".to_string()),
                    author_name: Some("half\u{00b7}alive - Topic".to_string()),
                }),
            )
            .expect("set topic oembed");
        f.anthropic
            .set_response(
                TitleParseInput::youtube_title_with_context(
                    "Back Around",
                    "half\u{00b7}alive - Topic",
                    "",
                ),
                ParsedTitle::normalized("half\u{00b7}alive", "Back Around", None),
            )
            .expect("set topic pass 2");

        let src_a = f
            .sources
            .create_source_async(CreateSourceInput {
                name: "Playlist A".to_string(),
                config: SourceConfig::Youtube {
                    playlist_url: "https://www.youtube.com/playlist?list=PL_A".to_string(),
                },
                songs_text: None,
            })
            .await
            .expect("create PL_A");
        let src_b = f
            .sources
            .create_source_async(CreateSourceInput {
                name: "Playlist B".to_string(),
                config: SourceConfig::Youtube {
                    playlist_url: "https://www.youtube.com/playlist?list=PL_B".to_string(),
                },
                songs_text: None,
            })
            .await
            .expect("create PL_B");

        let res_a = f.sources.sync_source_async(src_a.id).await.expect("sync A");
        assert_eq!(
            (res_a.fetched, res_a.added, res_a.total_memberships),
            (1, 1, 1)
        );
        assert_eq!(f.anthropic.call_count().expect("after A"), 1);

        let res_b = f.sources.sync_source_async(src_b.id).await.expect("sync B");
        assert_eq!(
            (res_b.fetched, res_b.added, res_b.total_memberships),
            (2, 1, 2)
        );
        // vid_shared was skipped via known_ids; only vid_topic ran pass 1 + pass 2 (+2 calls = 3 total).
        assert_eq!(f.anthropic.call_count().expect("after B"), 3);

        // Re-syncing both playlists makes ZERO additional Anthropic or oEmbed calls.
        let _ = f
            .sources
            .sync_source_async(src_a.id)
            .await
            .expect("resync A");
        let _ = f
            .sources
            .sync_source_async(src_b.id)
            .await
            .expect("resync B");
        assert_eq!(f.anthropic.call_count().expect("after resyncs"), 3);
        assert_eq!(f.oembed.recorded_calls().expect("oembed calls").len(), 1);

        // Shared song kept its original parsed fields and holds memberships for both playlists.
        let shared_id = SongId::new("vid_shared").expect("song id");
        let shared = f
            .song_store
            .get_song(&shared_id)
            .expect("get shared")
            .expect("shared exists");
        assert_eq!(shared.artist, "Move D");
        assert_eq!(shared.title, "Silica");
        assert_eq!(
            f.song_store
                .get_memberships(&shared_id)
                .expect("memberships")
                .len(),
            2
        );

        let topic_id = SongId::new("vid_topic").expect("topic id");
        let topic = f
            .song_store
            .get_song(&topic_id)
            .expect("get topic")
            .expect("topic exists");
        assert_eq!(topic.artist, "half\u{00b7}alive");
        assert_eq!(topic.title, "Back Around");

        // Sources::new without providers returns ProvidersNotConfigured for remote sources
        // while still syncing Textfile sources.
        let bare = Sources::new(
            Arc::clone(&f.db),
            f.song_store.clone(),
            SongLifecycle::new(f.song_store.clone()),
        );
        assert!(matches!(
            bare.fetch_async(src_a.id).await,
            Err(SourceError::ProvidersNotConfigured(SourceType::Youtube))
        ));
        let bare_tf = bare
            .create_source_async(CreateSourceInput {
                name: "Bare Textfile".to_string(),
                config: SourceConfig::Textfile {
                    mode: SearchMode::Track,
                },
                songs_text: Some("Burial - Archangel".to_string()),
            })
            .await
            .expect("bare textfile works without remote providers");
        assert_eq!(bare_tf.metrics.expect("metrics").total, 1);
    }

    #[tokio::test]
    async fn sync_source_async_holds_no_app_db_lock_during_fetch_io() {
        let entered = Latch::new();
        let release = Latch::new();
        let runner = Arc::new(ControlledYtDlpRunner::new(vec![ScriptedYtDlpCall {
            entered: Some(entered.clone()),
            release: Some(release.clone()),
            barrier: None,
            outcome: Ok(vec![FlatPlaylistEntry::new(
                "vid_lock_free",
                Some("Four Tet - Baby".to_string()),
            )]),
        }]));
        let anthropic = Arc::new(FakeAnthropicClient::new());
        let (_tmp, _db, song_store, _settings, sources) =
            build_sources_with_controlled(runner, anthropic);

        let yt = sources
            .create_source_async(CreateSourceInput {
                name: "Lock Check YT".to_string(),
                config: SourceConfig::Youtube {
                    playlist_url: "https://www.youtube.com/playlist?list=PLlock".to_string(),
                },
                songs_text: None,
            })
            .await
            .expect("create yt");

        let sources_sync = sources.clone();
        let sync_task = tokio::spawn(async move { sources_sync.sync_source_async(yt.id).await });

        tokio::time::timeout(Duration::from_secs(5), entered.wait())
            .await
            .expect("sync should enter yt-dlp fetch");

        // While sync_source_async is mid-fetch, BOTH reader and writer AppDb operations must
        // complete immediately without blocking or deadlocking.
        let other = tokio::time::timeout(Duration::from_secs(2), async {
            let listed = sources.list_sources().expect("read while syncing");
            assert_eq!(listed.len(), 1);
            let created = sources
                .create_source_async(CreateSourceInput {
                    name: "Concurrent Write Source".to_string(),
                    config: SourceConfig::Discogs {
                        username: "digger".to_string(),
                        list_type: DiscogsListType::Collection,
                    },
                    songs_text: None,
                })
                .await
                .expect("write source while syncing");
            let inserted = song_store
                .add_songs(
                    &[NewSong {
                        source_id: SongId::new("dc:999").expect("song id"),
                        source_type: SourceType::Discogs,
                        search_mode: SearchMode::Album,
                        raw_title: "Artist - Album".to_string(),
                        artist: "Artist".to_string(),
                        title: "Album".to_string(),
                        version: None,
                        source_table_id: Some(created.id),
                    }],
                    Some(created.id),
                )
                .expect("write songs while syncing");
            assert_eq!(inserted, 1);
            created
        })
        .await
        .expect("AppDb must not be locked during async fetch I/O");

        assert_eq!(other.folder_name.as_str(), "Concurrent Write Source");

        release.signal();
        let sync_res = sync_task
            .await
            .expect("join sync task")
            .expect("sync succeeds after release");
        assert_eq!(sync_res.added, 1);
        assert_eq!(sources.in_flight_count(), 0);
    }

    #[tokio::test]
    async fn single_flight_same_source_twice_runs_one_fetch_and_one_parse_for_both_callers() {
        let entered = Latch::new();
        let release = Latch::new();
        let runner = Arc::new(ControlledYtDlpRunner::new(vec![ScriptedYtDlpCall {
            entered: Some(entered.clone()),
            release: Some(release.clone()),
            barrier: None,
            outcome: Ok(vec![
                FlatPlaylistEntry::new("vid_sf_1", Some("Artist One - Track One".to_string())),
                FlatPlaylistEntry::new("vid_sf_2", Some("Artist Two - Track Two".to_string())),
            ]),
        }]));
        let anthropic = Arc::new(FakeAnthropicClient::new());
        anthropic
            .set_response(
                TitleParseInput::youtube_title("Artist One - Track One"),
                ParsedTitle::normalized("Artist One", "Track One", None),
            )
            .expect("set 1");
        anthropic
            .set_response(
                TitleParseInput::youtube_title("Artist Two - Track Two"),
                ParsedTitle::normalized("Artist Two", "Track Two", None),
            )
            .expect("set 2");

        let (_tmp, _db, _song_store, settings, sources) =
            build_sources_with_controlled(runner.clone(), anthropic.clone());
        settings
            .set_anthropic_api_key(Some("TEST_ANTHROPIC_SF_95"))
            .expect("set key");

        let yt = sources
            .create_source_async(CreateSourceInput {
                name: "Single Flight YT".to_string(),
                config: SourceConfig::Youtube {
                    playlist_url: "https://www.youtube.com/playlist?list=PLsf1".to_string(),
                },
                songs_text: None,
            })
            .await
            .expect("create yt");

        let s1 = sources.clone();
        let t1 = tokio::spawn(async move { s1.sync_source_async(yt.id).await });
        tokio::time::timeout(Duration::from_secs(5), entered.wait())
            .await
            .expect("leader entered");

        let s2 = sources.clone();
        let t2 = tokio::spawn(async move { s2.sync_source_async(yt.id).await });
        wait_for_joiners(&sources, yt.id, 1).await;

        release.signal();

        let (r1, r2) = tokio::join!(t1, t2);
        let r1 = r1.expect("join t1").expect("leader succeeds");
        let r2 = r2.expect("join t2").expect("waiter succeeds");

        assert_eq!(r1, r2);
        assert_eq!((r1.fetched, r1.added, r1.total_memberships), (2, 2, 2));
        assert_eq!(runner.start_count(), 1);
        assert_eq!(anthropic.call_count().expect("anthropic calls"), 2);
        assert_eq!(sources.in_flight_count(), 0);
    }

    #[tokio::test]
    async fn single_flight_three_callers_share_error_and_release_lock_for_retry() {
        let entered = Latch::new();
        let release = Latch::new();
        let missing = PathBuf::from("/tmp/yt-dlp/active/yt-dlp_macos");
        let runner = Arc::new(ControlledYtDlpRunner::new(vec![
            ScriptedYtDlpCall {
                entered: Some(entered.clone()),
                release: Some(release.clone()),
                barrier: None,
                outcome: Err(YtDlpError::Missing {
                    path: missing.clone(),
                }),
            },
            ScriptedYtDlpCall {
                entered: None,
                release: None,
                barrier: None,
                outcome: Ok(vec![FlatPlaylistEntry::new(
                    "vid_after_err",
                    Some("Burial - Archangel".to_string()),
                )]),
            },
        ]));
        let anthropic = Arc::new(FakeAnthropicClient::new());
        let (_tmp, _db, _song_store, _settings, sources) =
            build_sources_with_controlled(runner.clone(), anthropic);

        let yt = sources
            .create_source_async(CreateSourceInput {
                name: "Error Fanout YT".to_string(),
                config: SourceConfig::Youtube {
                    playlist_url: "https://www.youtube.com/playlist?list=PLerr3".to_string(),
                },
                songs_text: None,
            })
            .await
            .expect("create yt");

        let s1 = sources.clone();
        let t1 = tokio::spawn(async move { s1.sync_source_async(yt.id).await });
        tokio::time::timeout(Duration::from_secs(5), entered.wait())
            .await
            .expect("leader entered");

        let s2 = sources.clone();
        let t2 = tokio::spawn(async move { s2.sync_source_async(yt.id).await });
        let s3 = sources.clone();
        let t3 = tokio::spawn(async move { s3.sync_source_async(yt.id).await });
        wait_for_joiners(&sources, yt.id, 2).await;

        release.signal();

        let (r1, r2, r3) = tokio::join!(t1, t2, t3);
        for (idx, res) in [r1, r2, r3].into_iter().enumerate() {
            let err = res
                .expect("join task")
                .expect_err("all 3 callers must receive leader error");
            assert!(
                matches!(err, SourceError::YtDlp(YtDlpError::Missing { ref path }) if path == &missing),
                "caller {idx} received wrong error: {err:?}"
            );
        }
        assert_eq!(runner.start_count(), 1);
        assert_eq!(sources.in_flight_count(), 0);

        // Next sync runs cleanly because the error cleared the lock.
        let retry = sources
            .sync_source_async(yt.id)
            .await
            .expect("retry succeeds after error");
        assert_eq!(
            (retry.fetched, retry.added, retry.total_memberships),
            (1, 1, 1)
        );
        assert_eq!(runner.start_count(), 2);
        assert_eq!(sources.in_flight_count(), 0);
    }

    #[tokio::test]
    async fn single_flight_different_sources_run_concurrently_side_by_side() {
        let barrier = Arc::new(Barrier::new(2));
        let runner = Arc::new(ControlledYtDlpRunner::new(vec![
            ScriptedYtDlpCall {
                entered: None,
                release: None,
                barrier: Some(Arc::clone(&barrier)),
                outcome: Ok(vec![FlatPlaylistEntry::new(
                    "vid_side_a",
                    Some("Artist A - Song A".to_string()),
                )]),
            },
            ScriptedYtDlpCall {
                entered: None,
                release: None,
                barrier: Some(Arc::clone(&barrier)),
                outcome: Ok(vec![FlatPlaylistEntry::new(
                    "vid_side_b",
                    Some("Artist B - Song B".to_string()),
                )]),
            },
        ]));
        let anthropic = Arc::new(FakeAnthropicClient::new());
        let (_tmp, _db, _song_store, _settings, sources) =
            build_sources_with_controlled(runner.clone(), anthropic);

        let src_a = sources
            .create_source_async(CreateSourceInput {
                name: "Side A".to_string(),
                config: SourceConfig::Youtube {
                    playlist_url: "https://www.youtube.com/playlist?list=PLsideA".to_string(),
                },
                songs_text: None,
            })
            .await
            .expect("create A");
        let src_b = sources
            .create_source_async(CreateSourceInput {
                name: "Side B".to_string(),
                config: SourceConfig::Youtube {
                    playlist_url: "https://www.youtube.com/playlist?list=PLsideB".to_string(),
                },
                songs_text: None,
            })
            .await
            .expect("create B");

        let s_a = sources.clone();
        let s_b = sources.clone();
        let (res_a, res_b) = tokio::time::timeout(Duration::from_secs(5), async {
            let ta = tokio::spawn(async move { s_a.sync_source_async(src_a.id).await });
            let tb = tokio::spawn(async move { s_b.sync_source_async(src_b.id).await });
            tokio::join!(ta, tb)
        })
        .await
        .expect("different sources must cross Barrier(2) concurrently without blocking each other");

        assert_eq!(res_a.expect("join A").expect("sync A").added, 1);
        assert_eq!(res_b.expect("join B").expect("sync B").added, 1);
        assert_eq!(runner.start_count(), 2);
        assert_eq!(runner.max_concurrent(), 2);
        assert_eq!(sources.in_flight_count(), 0);
    }

    #[tokio::test]
    async fn single_flight_dropping_one_waiter_does_not_cancel_leader_or_other_waiter() {
        let entered = Latch::new();
        let release = Latch::new();
        let runner = Arc::new(ControlledYtDlpRunner::new(vec![ScriptedYtDlpCall {
            entered: Some(entered.clone()),
            release: Some(release.clone()),
            barrier: None,
            outcome: Ok(vec![FlatPlaylistEntry::new(
                "vid_w_drop",
                Some("Artist - Track".to_string()),
            )]),
        }]));
        let anthropic = Arc::new(FakeAnthropicClient::new());
        let (_tmp, _db, _song_store, _settings, sources) =
            build_sources_with_controlled(runner.clone(), anthropic);

        let yt = sources
            .create_source_async(CreateSourceInput {
                name: "Waiter Drop YT".to_string(),
                config: SourceConfig::Youtube {
                    playlist_url: "https://www.youtube.com/playlist?list=PLwdrop".to_string(),
                },
                songs_text: None,
            })
            .await
            .expect("create yt");

        let s1 = sources.clone();
        let t1 = tokio::spawn(async move { s1.sync_source_async(yt.id).await });
        tokio::time::timeout(Duration::from_secs(5), entered.wait())
            .await
            .expect("leader entered");

        let s2 = sources.clone();
        let t2 = tokio::spawn(async move { s2.sync_source_async(yt.id).await });
        let s3 = sources.clone();
        let t3 = tokio::spawn(async move { s3.sync_source_async(yt.id).await });
        wait_for_joiners(&sources, yt.id, 2).await;

        t2.abort();
        let _ = t2.await;
        wait_for_joiners(&sources, yt.id, 1).await;

        release.signal();

        let r1 = t1.await.expect("join t1").expect("leader succeeds");
        let r3 = t3
            .await
            .expect("join t3")
            .expect("surviving waiter succeeds");
        assert_eq!(r1, r3);
        assert_eq!(runner.start_count(), 1);
        assert_eq!(sources.in_flight_count(), 0);
    }

    #[tokio::test]
    async fn single_flight_leader_dropped_midway_clears_lock_and_promotes_waiting_callers() {
        // Subcase 1: solo leader dropped midway clears its lock for the next caller.
        let entered_solo = Latch::new();
        let release_solo = Latch::new();
        let entered_promo = Latch::new();
        let release_promo = Latch::new();
        let entered_promo_2 = Latch::new();
        let release_promo_2 = Latch::new();

        let runner = Arc::new(ControlledYtDlpRunner::new(vec![
            ScriptedYtDlpCall {
                entered: Some(entered_solo.clone()),
                release: Some(release_solo.clone()),
                barrier: None,
                outcome: Ok(vec![]),
            },
            ScriptedYtDlpCall {
                entered: None,
                release: None,
                barrier: None,
                outcome: Ok(vec![FlatPlaylistEntry::new(
                    "vid_solo_after",
                    Some("Move D - Silica".to_string()),
                )]),
            },
            ScriptedYtDlpCall {
                entered: Some(entered_promo.clone()),
                release: Some(release_promo.clone()),
                barrier: None,
                outcome: Ok(vec![]),
            },
            ScriptedYtDlpCall {
                entered: Some(entered_promo_2.clone()),
                release: Some(release_promo_2.clone()),
                barrier: None,
                outcome: Ok(vec![FlatPlaylistEntry::new(
                    "vid_promo_ok",
                    Some("Burial - Archangel".to_string()),
                )]),
            },
        ]));
        let anthropic = Arc::new(FakeAnthropicClient::new());
        let (_tmp, _db, _song_store, _settings, sources) =
            build_sources_with_controlled(runner.clone(), anthropic);

        let src1 = sources
            .create_source_async(CreateSourceInput {
                name: "Solo Drop".to_string(),
                config: SourceConfig::Youtube {
                    playlist_url: "https://www.youtube.com/playlist?list=PLdrop1".to_string(),
                },
                songs_text: None,
            })
            .await
            .expect("create src1");

        let s_leader = sources.clone();
        let leader = tokio::spawn(async move { s_leader.sync_source_async(src1.id).await });
        tokio::time::timeout(Duration::from_secs(5), entered_solo.wait())
            .await
            .expect("solo leader entered");

        leader.abort();
        let _ = leader.await;
        assert_eq!(sources.in_flight_count(), 0);

        let next = sources
            .sync_source_async(src1.id)
            .await
            .expect("sync after solo drop succeeds");
        assert_eq!(next.added, 1);

        // Subcase 2: leader dropped midway while TWO waiters are blocked on it.
        let src2 = sources
            .create_source_async(CreateSourceInput {
                name: "Waiter Promotion".to_string(),
                config: SourceConfig::Youtube {
                    playlist_url: "https://www.youtube.com/playlist?list=PLdrop2".to_string(),
                },
                songs_text: None,
            })
            .await
            .expect("create src2");

        let s_l2 = sources.clone();
        let leader2 = tokio::spawn(async move { s_l2.sync_source_async(src2.id).await });
        tokio::time::timeout(Duration::from_secs(5), entered_promo.wait())
            .await
            .expect("leader2 entered");

        let s_w1 = sources.clone();
        let w1 = tokio::spawn(async move { s_w1.sync_source_async(src2.id).await });
        let s_w2 = sources.clone();
        let w2 = tokio::spawn(async move { s_w2.sync_source_async(src2.id).await });
        wait_for_joiners(&sources, src2.id, 2).await;

        // Abort leader2; one waiter must promote to leader and the other join it.
        leader2.abort();
        let _ = leader2.await;

        tokio::time::timeout(Duration::from_secs(5), entered_promo_2.wait())
            .await
            .expect("promoted waiter entered fetch");
        wait_for_joiners(&sources, src2.id, 1).await;

        release_promo_2.signal();
        let (rw1, rw2) = tokio::join!(w1, w2);
        let rw1 = rw1.expect("join w1").expect("w1 succeeds after promotion");
        let rw2 = rw2.expect("join w2").expect("w2 succeeds after promotion");
        assert_eq!(rw1, rw2);
        assert_eq!(rw1.added, 1);
        assert_eq!(runner.start_count(), 4);
        assert_eq!(sources.in_flight_count(), 0);
    }

    #[tokio::test]
    async fn single_flight_join_arriving_as_leader_finishes_never_deadlocks_or_double_parses() {
        let runner = Arc::new(ControlledYtDlpRunner::new(vec![]));
        let anthropic = Arc::new(FakeAnthropicClient::new());
        let (_tmp, _db, _song_store, settings, sources) =
            build_sources_with_controlled(runner.clone(), anthropic.clone());
        settings
            .set_anthropic_api_key(Some("TEST_ANTHROPIC_RACE_95"))
            .expect("set key");

        let iterations = 25usize;
        for i in 0..iterations {
            let vid = format!("vid_race_{i}");
            let title = format!("Race Artist {i} - Race Track {i}");
            anthropic
                .set_response(
                    TitleParseInput::youtube_title(&title),
                    ParsedTitle::normalized(
                        format!("Race Artist {i}"),
                        format!("Race Track {i}"),
                        None,
                    ),
                )
                .expect("set response");

            let src = sources
                .create_source_async(CreateSourceInput {
                    name: format!("Race Source {i}"),
                    config: SourceConfig::Youtube {
                        playlist_url: format!("https://www.youtube.com/playlist?list=PLrace{i}"),
                    },
                    songs_text: None,
                })
                .await
                .expect("create race source");

            let entered = Latch::new();
            let release = Latch::new();
            // Push two scripted entries in case the joiner arrives right after leader clears slot.
            runner.push(ScriptedYtDlpCall {
                entered: Some(entered.clone()),
                release: Some(release.clone()),
                barrier: None,
                outcome: Ok(vec![FlatPlaylistEntry::new(
                    vid.clone(),
                    Some(title.clone()),
                )]),
            });
            runner.push(ScriptedYtDlpCall {
                entered: None,
                release: None,
                barrier: None,
                outcome: Ok(vec![FlatPlaylistEntry::new(vid, Some(title))]),
            });

            let s_leader = sources.clone();
            let t_leader = tokio::spawn(async move { s_leader.sync_source_async(src.id).await });
            tokio::time::timeout(Duration::from_secs(5), entered.wait())
                .await
                .expect("leader entered");

            // Release leader and immediately launch joiner at the exact finish boundary.
            release.signal();
            let s_joiner = sources.clone();
            let t_joiner = tokio::spawn(async move { s_joiner.sync_source_async(src.id).await });

            let (r_leader, r_joiner) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(t_leader, t_joiner)
            })
            .await
            .expect("boundary race must never deadlock");

            let r_leader = r_leader.expect("join leader").expect("leader succeeds");
            let r_joiner = r_joiner.expect("join joiner").expect("joiner succeeds");
            assert_eq!(r_leader.total_memberships, 1);
            assert_eq!(r_joiner.total_memberships, 1);

            // Clear any unused second scripted call so the next iteration stays aligned.
            runner.queue.lock().expect("lock queue").clear();
        }

        // Whether joiner coalesced OR arrived right after leader committed, every unique video was
        // billed to Anthropic AT MOST ONCE (exactly `iterations` calls total).
        assert_eq!(anthropic.call_count().expect("anthropic calls"), iterations);
        assert_eq!(sources.in_flight_count(), 0);
    }

    #[tokio::test]
    async fn textfile_update_while_sync_in_flight_ingests_updated_content() {
        let entered = Latch::new();
        let release = Latch::new();
        let gated_anthropic = Arc::new(GatedAnthropicClient::new(entered.clone(), release.clone()));
        let (_tmp, _db, song_store, settings, sources) = build_sources_with_controlled(
            Arc::new(FakeYtDlpRunner::new()),
            gated_anthropic.clone(),
        );
        settings
            .set_anthropic_api_key(Some("TEST_ANTHROPIC_EDIT_RACE_95"))
            .expect("set key");

        // Create textfile with an initial standard line (no Anthropic call on create).
        let tf = sources
            .create_source_async(CreateSourceInput {
                name: "Live Edit List".to_string(),
                config: SourceConfig::Textfile {
                    mode: SearchMode::Track,
                },
                songs_text: Some("Four Tet - Baby".to_string()),
            })
            .await
            .expect("create textfile");

        // Trigger the first edit with a malformed line so the inline sync pauses inside Anthropic.
        let s1 = sources.clone();
        let edit1 = tokio::spawn(async move {
            s1.update_source_async(
                tf.id,
                UpdateSourceInput {
                    songs_text: Some("Four Tet - Baby\n01. Slow Malformed Cut".to_string()),
                    ..Default::default()
                },
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(5), entered.wait())
            .await
            .expect("edit1 entered Anthropic");

        // While the first edit's sync is still in flight, apply a second edit adding a new track.
        let s2 = sources.clone();
        let edit2 = tokio::spawn(async move {
            s2.update_source_async(
                tf.id,
                UpdateSourceInput {
                    songs_text: Some(
                        "Four Tet - Baby\n01. Slow Malformed Cut\nBurial - Archangel".to_string(),
                    ),
                    ..Default::default()
                },
            )
            .await
        });
        wait_for_joiners(&sources, tf.id, 1).await;

        release.signal();
        let (r1, r2) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(edit1, edit2) })
                .await
                .expect("overlapping textfile edits must complete");

        let _ = r1.expect("join edit1").expect("edit1 succeeds");
        let rec2 = r2.expect("join edit2").expect("edit2 succeeds");
        assert_eq!(rec2.metrics.expect("metrics").total, 3);
        // The second edit's follow-up sync saw the first edit's committed known_ids and did not re-bill Anthropic.
        assert_eq!(gated_anthropic.calls.load(Ordering::SeqCst), 1);

        let archangel_id = make_track_source_id("Burial", "Archangel").expect("archangel id");
        assert!(song_store
            .get_song(&archangel_id)
            .expect("get archangel")
            .is_some());
        assert_eq!(sources.in_flight_count(), 0);
    }
}
