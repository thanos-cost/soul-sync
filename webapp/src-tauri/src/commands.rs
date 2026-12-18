//! Tauri v2 IPC command surface matching `webapp/src/adapters/libraryAdapter.ts`
//! and `webapp/src/adapters/desktopShell.ts`.

use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use soulsync_core::analysis::{AnalysisProgress, AnalysisService};
use soulsync_core::app_paths::AppPaths;
use soulsync_core::library::{
    CustomTag, FolderNode, FolderRenameOutcome, LibraryRoot, LibraryRootConfig, LibraryState,
    MoveOutcome, PlaylistDetail, PlaylistSummary, RescanResult, Track,
};
use soulsync_core::secrets::SecretStore;
use soulsync_core::settings::{SettingsError, SettingsStore};
use soulsync_core::waveform::{WaveformCacheKey, WaveformResponse, WaveformService};
use soulsync_sync::discogs::{DiscogsTracklistService, TracklistResponse};
use soulsync_sync::manual_search::{
    EnqueueFileInput, EnqueueFileResult, EnqueueFolderFileInput, EnqueueFolderInput,
    EnqueueFolderResult, ManualSearchError, ManualSearchResponse, ManualSearchService,
    PeerFolderListing,
};
use soulsync_sync::pipeline::RunTrigger;
use soulsync_sync::runtime::EngineRuntime;
use soulsync_sync::scheduler::{ActivitySnapshot, PipelineStatus, TriggerOutcome};
use soulsync_sync::settings::{
    EngineSettingsSnapshot, ProviderCredentialsStatus, ScheduledTime, SoulseekAccountStatus,
};
use soulsync_sync::slskd::{PeerUsername, RemoteDirectory, RemotePath};
use soulsync_sync::songs::{
    SearchMode, SongId, SongLifecycle, SongStore, SortDirection, SourcePk, SourceSongStatusFilter,
    SourceSongsSort, SourceType,
};
use soulsync_sync::sources::{
    CreateSourceInput, DiscogsListType, ProbeError, ProbeSourceInput, SourceConfig, SourceError,
    SourceProbe, SourceRecord, SourceSongsPage, SourceSongsQuery, Sources, SyncSourceResult,
    UpdateSourceInput,
};
use soulsync_sync::spotify::{SpotifyAuth, SpotifyError};
use soulsync_sync::status::EngineStatus;
use soulsync_sync::transfers::DownloadsResponse;
use tauri::{AppHandle, State};
use tauri_plugin_dialog::DialogExt;
use tauri_plugin_opener::OpenerExt;

use crate::audio_server::StreamEndpoint;
use crate::engine_shell::{RunningEngine, SlskdHelperSupervisor, SyncEngineController};
use crate::login_item::{LoginItem, LoginItemStatus};

pub struct AppState {
    pub library: Arc<LibraryState>,
    pub settings: SettingsStore,
    pub secrets: Arc<dyn SecretStore>,
    pub engine_runtime: Arc<EngineRuntime>,
    pub sync_engine: Arc<SyncEngineController>,
    pub song_store: SongStore,
    pub song_lifecycle: SongLifecycle,
    pub sources: Sources,
    pub source_probe: SourceProbe,
    pub tracklists: DiscogsTracklistService,
    pub spotify_auth: Arc<SpotifyAuth>,
    pub manual_search: ManualSearchService,
    pub waveforms: Arc<WaveformService>,
    pub analysis: Arc<AnalysisService>,
    pub stream_endpoint: StreamEndpoint,
    /// The data folder, for the default staging folder `<data folder>/slskd/downloads`.
    pub data_dir: std::path::PathBuf,
}

/// Run a blocking IPC command closure on Tauri's blocking pool and map both task join errors and
/// domain errors implementing [`fmt::Display`] to `String` at the IPC boundary.
pub(crate) async fn run_blocking_command<T, E, F>(task_label: &str, work: F) -> Result<T, String>
where
    T: Send + 'static,
    E: fmt::Display + Send + 'static,
    F: FnOnce() -> Result<T, E> + Send + 'static,
{
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|err| format!("{task_label}: {err}"))?
        .map_err(|err| err.to_string())
}

/// Run a blocking sync engine command on [`EngineRuntime`]'s utility-QoS pool and map runtime,
/// join, and domain errors to `String` at the IPC boundary.
pub(crate) async fn run_engine_blocking_command<T, E, F>(
    runtime: &EngineRuntime,
    task_label: &str,
    work: F,
) -> Result<T, String>
where
    T: Send + 'static,
    E: fmt::Display + Send + 'static,
    F: FnOnce() -> Result<T, E> + Send + 'static,
{
    let handle = runtime
        .spawn_blocking(work)
        .map_err(|err| format!("{task_label}: {err}"))?;
    handle
        .await
        .map_err(|err| format!("{task_label}: {err}"))?
        .map_err(|err| err.to_string())
}

/// Run an async sync engine command on [`EngineRuntime`]'s utility-QoS worker pool and map
/// runtime, join, and domain errors to `String` at the IPC boundary.
pub(crate) async fn run_engine_command<T, E, F>(
    runtime: &EngineRuntime,
    task_label: &str,
    future: F,
) -> Result<T, String>
where
    T: Send + 'static,
    E: fmt::Display + Send + 'static,
    F: Future<Output = Result<T, E>> + Send + 'static,
{
    let handle = runtime
        .spawn(future)
        .map_err(|err| format!("{task_label}: {err}"))?;
    handle
        .await
        .map_err(|err| format!("{task_label}: {err}"))?
        .map_err(|err| err.to_string())
}

#[tauri::command]
pub async fn list_roots(state: State<'_, AppState>) -> Result<Vec<LibraryRoot>, String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("library task failed", move || lib.list_roots()).await
}

#[tauri::command]
pub async fn list_playlists(
    state: State<'_, AppState>,
    root_key: Option<String>,
) -> Result<Vec<PlaylistSummary>, String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("library task failed", move || {
        lib.list_playlists(root_key.as_deref())
    })
    .await
}

#[tauri::command]
pub async fn get_playlist(
    state: State<'_, AppState>,
    playlist_id: String,
) -> Result<PlaylistDetail, String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("library task failed", move || {
        lib.get_playlist(&playlist_id)
    })
    .await
}

#[tauri::command]
pub async fn get_track(
    state: State<'_, AppState>,
    track_id: String,
) -> Result<Option<Track>, String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("library task failed", move || lib.get_track(&track_id)).await
}

#[tauri::command]
pub async fn search_tracks(
    state: State<'_, AppState>,
    query: String,
    root_key: Option<String>,
) -> Result<Vec<Track>, String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("library task failed", move || {
        lib.search_tracks(&query, root_key.as_deref())
    })
    .await
}

#[tauri::command]
pub async fn list_tracks(
    state: State<'_, AppState>,
    root_key: Option<String>,
) -> Result<Vec<Track>, String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("library task failed", move || {
        lib.list_tracks(root_key.as_deref())
    })
    .await
}

#[tauri::command]
pub async fn get_folder_tree(state: State<'_, AppState>) -> Result<Vec<FolderNode>, String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("library task failed", move || lib.folder_tree()).await
}

#[tauri::command]
pub async fn create_folder(
    state: State<'_, AppState>,
    parent_id: String,
    name: String,
) -> Result<FolderNode, String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("library task failed", move || {
        lib.create_folder(&parent_id, &name)
    })
    .await
}

/// Rename a folder. While the built-in engine is on, a folder directly under the dest root is
/// checked against the source folders first; every other rename, and every rename while the
/// switch is off, runs exactly as before.
pub(crate) async fn run_rename_folder<S: SlskdHelperSupervisor + 'static>(
    library: Arc<LibraryState>,
    sync_engine: Arc<SyncEngineController<S>>,
    folder_id: String,
    name: String,
) -> Result<FolderRenameOutcome, String> {
    run_blocking_command("library task failed", move || {
        if sync_engine.guards_folder_renames() {
            if let Ok(location) = library.resolve_folder_location(&folder_id) {
                sync_engine
                    .check_folder_rename(&location, &name)
                    .map_err(|refused| refused.to_string())?;
            }
        }
        library.rename_folder(&folder_id, &name)
    })
    .await
}

#[tauri::command]
pub async fn rename_folder(
    state: State<'_, AppState>,
    folder_id: String,
    name: String,
) -> Result<FolderRenameOutcome, String> {
    run_rename_folder(
        Arc::clone(&state.library),
        Arc::clone(&state.sync_engine),
        folder_id,
        name,
    )
    .await
}

#[tauri::command]
pub async fn move_tracks(
    state: State<'_, AppState>,
    track_ids: Vec<String>,
    target_folder_id: String,
) -> Result<MoveOutcome, String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("library task failed", move || {
        lib.move_tracks(&track_ids, &target_folder_id)
    })
    .await
}

#[tauri::command]
pub async fn delete_track(state: State<'_, AppState>, track_id: String) -> Result<(), String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("library task failed", move || lib.delete_track(&track_id)).await
}

#[tauri::command]
pub async fn list_tags(state: State<'_, AppState>) -> Result<Vec<CustomTag>, String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("library task failed", move || lib.list_tags()).await
}

#[tauri::command]
pub async fn create_tag(
    state: State<'_, AppState>,
    name: String,
    colour: Option<String>,
) -> Result<CustomTag, String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("library task failed", move || {
        lib.create_tag(&name, colour.as_deref())
    })
    .await
}

#[tauri::command]
pub async fn recolour_tag(
    state: State<'_, AppState>,
    tag_id: i64,
    colour: String,
) -> Result<CustomTag, String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("library task failed", move || {
        lib.recolour_tag(tag_id, &colour)
    })
    .await
}

#[tauri::command]
pub async fn rename_tag(
    state: State<'_, AppState>,
    tag_id: i64,
    name: String,
) -> Result<CustomTag, String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("library task failed", move || lib.rename_tag(tag_id, &name)).await
}

#[tauri::command]
pub async fn delete_tag(state: State<'_, AppState>, tag_id: i64) -> Result<(), String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("library task failed", move || lib.delete_tag(tag_id)).await
}

#[tauri::command]
pub async fn set_track_tags(
    state: State<'_, AppState>,
    track_ids: Vec<String>,
    add: Vec<i64>,
    remove: Vec<i64>,
) -> Result<Vec<Track>, String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("library task failed", move || {
        lib.set_track_tags(&track_ids, &add, &remove)
    })
    .await
}

#[tauri::command]
pub async fn rescan_library(
    state: State<'_, AppState>,
    root_key: Option<String>,
) -> Result<RescanResult, String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("rescan task failed", move || {
        lib.rescan(root_key.as_deref())
    })
    .await
}

#[tauri::command]
pub async fn get_track_waveform(
    state: State<'_, AppState>,
    track_id: String,
) -> Result<WaveformResponse, String> {
    let lib = Arc::clone(&state.library);
    let wf = Arc::clone(&state.waveforms);

    run_blocking_command("waveform lookup failed", move || {
        let Some(resolved) = lib.resolve_track_path(&track_id) else {
            return Ok::<_, Infallible>(WaveformResponse::Unavailable);
        };
        let key = WaveformCacheKey {
            root_key: resolved.root_key,
            rel_path: resolved.rel_path,
            size_bytes: resolved.size_bytes,
            mtime_ns: resolved.mtime_ns,
        };
        Ok(wf.get_or_enqueue(key, resolved.abs_path))
    })
    .await
}

/// How far analysis has come through the analysis backlog. It reads a stored value, so it
/// needs no blocking task.
#[tauri::command]
pub async fn get_analysis_progress(state: State<'_, AppState>) -> Result<AnalysisProgress, String> {
    Ok(state.analysis.progress())
}

#[tauri::command]
pub fn get_stream_base_url(state: State<'_, AppState>) -> StreamEndpoint {
    state.stream_endpoint.clone()
}

#[tauri::command]
pub async fn pick_folder(app: AppHandle) -> Result<Option<String>, String> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    app.dialog()
        .file()
        .set_title("Choose Local Music Library Folder")
        .pick_folder(move |folder| {
            let _ = tx.send(folder);
        });

    let selected = rx
        .await
        .map_err(|_| "Folder picker dialog cancelled unexpectedly".to_string())?;

    match selected {
        Some(file_path) => {
            let pb = file_path
                .into_path()
                .map_err(|e| format!("Selected path is not a local filesystem path: {e}"))?;
            Ok(Some(pb.to_string_lossy().into_owned()))
        }
        None => Ok(None),
    }
}

#[tauri::command]
pub async fn reveal_in_finder(
    app: AppHandle,
    state: State<'_, AppState>,
    target_path: Option<String>,
    path: Option<String>,
) -> Result<(), String> {
    let raw_target = target_path
        .or(path)
        .ok_or_else(|| "Missing target_path for reveal_in_finder".to_string())?;

    let lib = Arc::clone(&state.library);
    let resolved = run_blocking_command("reveal lookup failed", move || {
        lib.resolve_reveal_path(&raw_target)
            .ok_or("Target folder or track was not found on disk")
    })
    .await?;

    app.opener()
        .reveal_item_in_dir(&resolved)
        .map_err(|e| format!("Failed to reveal item in Finder: {e}"))
}

#[tauri::command]
pub async fn get_library_root_config(
    state: State<'_, AppState>,
) -> Result<LibraryRootConfig, String> {
    let lib = Arc::clone(&state.library);
    run_blocking_command("get_library_root_config task failed", move || {
        lib.get_root_config()
    })
    .await
}

/// Run a library root change, then, only while the built-in engine is on, refresh the dest
/// availability and restart the slskd helper when its rendered share list changed.
pub(crate) async fn run_library_root_change<S, F>(
    sync_engine: Arc<SyncEngineController<S>>,
    task_label: &'static str,
    change: F,
) -> Result<(), String>
where
    S: SlskdHelperSupervisor + 'static,
    F: FnOnce() -> Result<(), String> + Send + 'static,
{
    run_blocking_command(task_label, move || {
        let before = sync_engine.shares_before_root_change();
        change()?;
        if let Some(before) = before {
            if let Err(err) = sync_engine.library_roots_changed(before) {
                tracing::warn!("library roots changed but the sync engine did not follow: {err}");
            }
        }
        Ok::<(), String>(())
    })
    .await
}

pub(crate) async fn run_set_library_root<S: SlskdHelperSupervisor + 'static>(
    library: Arc<LibraryState>,
    sync_engine: Arc<SyncEngineController<S>>,
    path: String,
) -> Result<(), String> {
    run_library_root_change(sync_engine, "set_library_root task failed", move || {
        library
            .set_library_root(path)
            .map(|_| ())
            .map_err(|err| err.to_string())
    })
    .await
}

pub(crate) async fn run_set_share_root<S: SlskdHelperSupervisor + 'static>(
    library: Arc<LibraryState>,
    sync_engine: Arc<SyncEngineController<S>>,
    path: Option<String>,
) -> Result<(), String> {
    run_library_root_change(sync_engine, "set_share_root task failed", move || {
        library
            .set_share_root(path)
            .map(|_| ())
            .map_err(|err| err.to_string())
    })
    .await
}

#[tauri::command]
pub async fn set_library_root(state: State<'_, AppState>, path: String) -> Result<(), String> {
    run_set_library_root(
        Arc::clone(&state.library),
        Arc::clone(&state.sync_engine),
        path,
    )
    .await
}

#[tauri::command]
pub async fn set_share_root(
    state: State<'_, AppState>,
    path: Option<String>,
) -> Result<(), String> {
    run_set_share_root(
        Arc::clone(&state.library),
        Arc::clone(&state.sync_engine),
        path,
    )
    .await
}

/// Refuse with Phase 3's typed "built-in engine is off" refusal, in the text the manual search
/// commands return, unless the built-in engine is on. Commands that would start network traffic,
/// a listener, a browser or a child process call this before anything else.
fn refuse_unless_built_in_engine<S: SlskdHelperSupervisor>(
    sync_engine: &SyncEngineController<S>,
) -> Result<(), String> {
    sync_engine
        .require_built_in_engine()
        .map_err(|err| ManualSearchError::from(err).to_string())
}

pub(crate) fn run_get_engine_status<S: SlskdHelperSupervisor>(
    sync_engine: &SyncEngineController<S>,
) -> Result<EngineStatus, String> {
    sync_engine.engine_status().map_err(|err| err.to_string())
}

pub(crate) async fn run_get_engine_settings<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
) -> Result<EngineSettingsSnapshot, String> {
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_blocking_command(&runtime, "get_engine_settings task failed", move || {
        sync_engine.engine_settings()
    })
    .await
}

pub(crate) async fn run_set_built_in_engine<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    enabled: bool,
) -> Result<EngineStatus, String> {
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_blocking_command(&runtime, "set_built_in_engine task failed", move || {
        sync_engine.set_built_in_engine(enabled)
    })
    .await
}

pub(crate) async fn run_get_soulseek_account_status<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
) -> Result<SoulseekAccountStatus, String> {
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_blocking_command(
        &runtime,
        "get_soulseek_account_status task failed",
        move || sync_engine.soulseek_account_status(),
    )
    .await
}

pub(crate) async fn run_set_soulseek_credentials<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    username: String,
    password: String,
) -> Result<EngineStatus, String> {
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_blocking_command(
        &runtime,
        "set_soulseek_credentials task failed",
        move || sync_engine.set_soulseek_credentials(&username, &password),
    )
    .await
}

/// Live snapshot of sync engine status. Reads an in-memory snapshot, so it needs no blocking task.
#[tauri::command]
pub async fn get_engine_status(state: State<'_, AppState>) -> Result<EngineStatus, String> {
    run_get_engine_status(&state.sync_engine)
}

#[tauri::command]
pub async fn get_engine_settings(
    state: State<'_, AppState>,
) -> Result<EngineSettingsSnapshot, String> {
    run_get_engine_settings(Arc::clone(&state.sync_engine)).await
}

/// Flip the built-in engine switch. Turning it off also cancels a waiting Spotify sign-in, so
/// its loopback listener closes with the rest of the engine instead of waiting out its timeout.
/// The cancel runs even when stopping the engine fails.
pub(crate) async fn run_switch_built_in_engine<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    spotify_auth: Arc<SpotifyAuth>,
    enabled: bool,
) -> Result<EngineStatus, String> {
    let runtime = Arc::clone(sync_engine.runtime());
    let switched = run_set_built_in_engine(sync_engine, enabled).await;
    if !enabled {
        if let Err(err) = run_cancel_spotify_auth(runtime, spotify_auth).await {
            tracing::warn!("could not cancel the pending Spotify sign-in: {err}");
        }
    }
    switched
}

#[tauri::command]
pub async fn set_built_in_engine(
    state: State<'_, AppState>,
    enabled: bool,
) -> Result<EngineStatus, String> {
    run_switch_built_in_engine(
        Arc::clone(&state.sync_engine),
        Arc::clone(&state.spotify_auth),
        enabled,
    )
    .await
}

#[tauri::command]
pub async fn get_soulseek_account_status(
    state: State<'_, AppState>,
) -> Result<SoulseekAccountStatus, String> {
    run_get_soulseek_account_status(Arc::clone(&state.sync_engine)).await
}

#[tauri::command]
pub async fn set_soulseek_credentials(
    state: State<'_, AppState>,
    username: String,
    password: String,
) -> Result<EngineStatus, String> {
    run_set_soulseek_credentials(Arc::clone(&state.sync_engine), username, password).await
}

/// Wire payload for [`create_source`], matching `CreateSourcePayload` in `webapp/src/types/sync.ts`.
#[derive(Debug, Clone, Deserialize)]
pub struct CreateSourcePayload {
    #[serde(rename = "type")]
    pub source_type: String,
    pub name: String,
    pub playlist_url: Option<String>,
    pub username: Option<String>,
    pub list_type: Option<String>,
    pub mode: Option<String>,
    pub songs_text: Option<String>,
}

/// Wire payload for [`update_source`], matching `UpdateSourcePayload` in `webapp/src/types/sync.ts`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct UpdateSourcePayload {
    pub name: Option<String>,
    pub enabled: Option<bool>,
    pub playlist_url: Option<String>,
    pub username: Option<String>,
    pub list_type: Option<String>,
    pub mode: Option<String>,
    pub songs_text: Option<String>,
}

/// Wire payload for [`get_source_songs`], matching `SourceSongsQuery` in `webapp/src/types/sync.ts`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct SourceSongsQueryPayload {
    pub q: Option<String>,
    pub status: Option<String>,
    pub sort: Option<String>,
    pub dir: Option<String>,
    pub page: Option<u32>,
    pub per_page: Option<u32>,
}

fn parse_source_pk(raw: i64) -> Result<SourcePk, SourceError> {
    SourcePk::new(raw).map_err(|err| SourceError::Validation(vec![err.to_string()]))
}

fn parse_search_mode(raw: &str) -> Result<SearchMode, SourceError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "track" => Ok(SearchMode::Track),
        "album" => Ok(SearchMode::Album),
        other => Err(SourceError::Validation(vec![format!(
            "mode must be 'track' or 'album', got {other:?}"
        )])),
    }
}

fn parse_create_source_payload(
    payload: CreateSourcePayload,
) -> Result<CreateSourceInput, SourceError> {
    let source_type = SourceType::parse(&payload.source_type).map_err(|_| {
        SourceError::Validation(vec![format!(
            "Unsupported source type: {:?}",
            payload.source_type
        )])
    })?;

    let config = match source_type {
        SourceType::Youtube => SourceConfig::Youtube {
            playlist_url: payload.playlist_url.unwrap_or_default(),
        },
        SourceType::Spotify => SourceConfig::Spotify {
            playlist_url: payload.playlist_url.unwrap_or_default(),
        },
        SourceType::Discogs => {
            let list_type = match payload.list_type.as_deref() {
                Some(raw) => DiscogsListType::parse(raw)?,
                None => DiscogsListType::Collection,
            };
            SourceConfig::Discogs {
                username: payload.username.unwrap_or_default(),
                list_type,
            }
        }
        SourceType::Textfile => {
            let mode = match payload.mode.as_deref() {
                Some(raw) => parse_search_mode(raw)?,
                None => SearchMode::Track,
            };
            SourceConfig::Textfile { mode }
        }
    };

    Ok(CreateSourceInput {
        name: payload.name,
        config,
        songs_text: payload.songs_text,
    })
}

fn parse_update_source_payload(
    payload: UpdateSourcePayload,
) -> Result<UpdateSourceInput, SourceError> {
    let list_type = payload
        .list_type
        .as_deref()
        .map(DiscogsListType::parse)
        .transpose()?;
    let mode = payload.mode.as_deref().map(parse_search_mode).transpose()?;

    Ok(UpdateSourceInput {
        name: payload.name,
        enabled: payload.enabled,
        playlist_url: payload.playlist_url,
        username: payload.username,
        list_type,
        mode,
        songs_text: payload.songs_text,
    })
}

fn parse_source_songs_query(
    payload: Option<SourceSongsQueryPayload>,
) -> Result<SourceSongsQuery, SourceError> {
    let Some(raw) = payload else {
        return Ok(SourceSongsQuery::default());
    };

    let q = raw
        .q
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let status = match raw.status.as_deref().map(str::trim) {
        Some(val) if !val.is_empty() => Some(
            SourceSongStatusFilter::parse(val)
                .map_err(|err| SourceError::Validation(vec![err.to_string()]))?,
        ),
        _ => None,
    };

    let sort = match raw
        .sort
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .as_deref()
    {
        Some("artist") => SourceSongsSort::Artist,
        Some("title") => SourceSongsSort::Title,
        Some("status") => SourceSongsSort::Status,
        Some("date_delivered") => SourceSongsSort::DateDelivered,
        Some("date_queued") => SourceSongsSort::DateQueued,
        _ => SourceSongsSort::DateAdded,
    };

    let dir = match raw
        .dir
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .as_deref()
    {
        Some("asc") => SortDirection::Asc,
        _ => SortDirection::Desc,
    };

    Ok(SourceSongsQuery {
        q,
        status,
        sort,
        dir,
        page: raw.page.unwrap_or(1).max(1),
        per_page: raw.per_page.unwrap_or(50).clamp(1, 200),
    })
}

pub(crate) async fn run_list_sources(
    runtime: Arc<EngineRuntime>,
    sources: Sources,
) -> Result<Vec<SourceRecord>, String> {
    run_engine_blocking_command(&runtime, "list_sources task failed", move || {
        sources.list_sources()
    })
    .await
}

pub(crate) async fn run_create_source<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    sources: Sources,
    payload: CreateSourcePayload,
) -> Result<SourceRecord, String> {
    refuse_unless_built_in_engine(&sync_engine)?;
    let runtime = Arc::clone(sync_engine.runtime());
    let input = parse_create_source_payload(payload).map_err(|err| err.to_string())?;
    run_engine_command(&runtime, "create_source task failed", async move {
        sources.create_source_async(input).await
    })
    .await
}

pub(crate) async fn run_update_source<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    sources: Sources,
    source_id: i64,
    payload: UpdateSourcePayload,
) -> Result<SourceRecord, String> {
    refuse_unless_built_in_engine(&sync_engine)?;
    let runtime = Arc::clone(sync_engine.runtime());
    let pk = parse_source_pk(source_id).map_err(|err| err.to_string())?;
    let input = parse_update_source_payload(payload).map_err(|err| err.to_string())?;
    run_engine_command(&runtime, "update_source task failed", async move {
        sources.update_source_async(pk, input).await
    })
    .await
}

pub(crate) async fn run_delete_source(
    runtime: Arc<EngineRuntime>,
    sources: Sources,
    source_id: i64,
) -> Result<(), String> {
    let pk = parse_source_pk(source_id).map_err(|err| err.to_string())?;
    run_engine_blocking_command(&runtime, "delete_source task failed", move || {
        sources.delete_source(pk)
    })
    .await
}

pub(crate) async fn run_sync_source<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    sources: Sources,
    source_id: i64,
) -> Result<SyncSourceResult, String> {
    refuse_unless_built_in_engine(&sync_engine)?;
    let runtime = Arc::clone(sync_engine.runtime());
    let pk = parse_source_pk(source_id).map_err(|err| err.to_string())?;
    run_engine_command(&runtime, "sync_source task failed", async move {
        sources.sync_source_async(pk).await
    })
    .await
}

pub(crate) async fn run_get_source_songs<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    sources: Sources,
    source_id: i64,
    query: Option<SourceSongsQueryPayload>,
) -> Result<SourceSongsPage, String> {
    refuse_unless_built_in_engine(&sync_engine)?;
    let runtime = Arc::clone(sync_engine.runtime());
    let pk = parse_source_pk(source_id).map_err(|err| err.to_string())?;
    let parsed_query = parse_source_songs_query(query).map_err(|err| err.to_string())?;
    run_engine_blocking_command(&runtime, "get_source_songs task failed", move || {
        sources.get_source_songs(pk, &parsed_query)
    })
    .await
}

#[tauri::command]
pub async fn list_sources(state: State<'_, AppState>) -> Result<Vec<SourceRecord>, String> {
    run_list_sources(Arc::clone(&state.engine_runtime), state.sources.clone()).await
}

#[tauri::command]
pub async fn create_source(
    state: State<'_, AppState>,
    payload: CreateSourcePayload,
) -> Result<SourceRecord, String> {
    run_create_source(
        Arc::clone(&state.sync_engine),
        state.sources.clone(),
        payload,
    )
    .await
}

#[tauri::command]
pub async fn update_source(
    state: State<'_, AppState>,
    source_id: i64,
    payload: UpdateSourcePayload,
) -> Result<SourceRecord, String> {
    run_update_source(
        Arc::clone(&state.sync_engine),
        state.sources.clone(),
        source_id,
        payload,
    )
    .await
}

#[tauri::command]
pub async fn delete_source(state: State<'_, AppState>, source_id: i64) -> Result<(), String> {
    run_delete_source(
        Arc::clone(&state.engine_runtime),
        state.sources.clone(),
        source_id,
    )
    .await
}

#[tauri::command]
pub async fn sync_source(
    state: State<'_, AppState>,
    source_id: i64,
) -> Result<SyncSourceResult, String> {
    run_sync_source(
        Arc::clone(&state.sync_engine),
        state.sources.clone(),
        source_id,
    )
    .await
}

#[tauri::command]
pub async fn get_source_songs(
    state: State<'_, AppState>,
    source_id: i64,
    query: Option<SourceSongsQueryPayload>,
) -> Result<SourceSongsPage, String> {
    run_get_source_songs(
        Arc::clone(&state.sync_engine),
        state.sources.clone(),
        source_id,
        query,
    )
    .await
}

/// Wire payload for [`probe_source`], matching `ProbeSourcePayload` in `webapp/src/types/sync.ts`.
#[derive(Debug, Clone, Deserialize)]
pub struct ProbeSourcePayload {
    #[serde(rename = "type")]
    pub source_type: String,
    pub playlist_url: Option<String>,
    pub username: Option<String>,
    pub list_type: Option<String>,
}

/// Response of [`probe_source`], matching `ProbeSourceResponse` in `webapp/src/types/sync.ts`.
///
/// A provider failure (network, HTTP status, unreadable reply, no title) comes back as `error`
/// with empty `name` and `title`, as the old Python dashboard's `POST /api/sources/probe` did. Invalid
/// input comes back as a command error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ProbeSourceResponse {
    pub name: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub track_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

fn parse_probe_source_payload(payload: ProbeSourcePayload) -> Result<ProbeSourceInput, ProbeError> {
    let source_type = SourceType::parse(&payload.source_type).map_err(|_| {
        ProbeError::Validation(format!(
            "Unsupported source type: {:?}",
            payload.source_type
        ))
    })?;
    Ok(match source_type {
        SourceType::Youtube => ProbeSourceInput::Youtube {
            playlist_url: payload.playlist_url.unwrap_or_default(),
        },
        SourceType::Spotify => ProbeSourceInput::Spotify {
            playlist_url: payload.playlist_url.unwrap_or_default(),
        },
        SourceType::Discogs => {
            // The dashboard defaults a missing list type to "collection".
            let list_type = match payload.list_type.as_deref() {
                Some(raw) => DiscogsListType::parse(raw)
                    .map_err(|err| ProbeError::Validation(err.to_string()))?,
                None => DiscogsListType::Collection,
            };
            ProbeSourceInput::Discogs {
                username: payload.username.unwrap_or_default(),
                list_type,
            }
        }
        SourceType::Textfile => ProbeSourceInput::Textfile,
    })
}

pub(crate) async fn run_probe_source<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    probe: SourceProbe,
    payload: ProbeSourcePayload,
) -> Result<ProbeSourceResponse, String> {
    refuse_unless_built_in_engine(&sync_engine)?;
    let runtime = Arc::clone(sync_engine.runtime());
    let input = parse_probe_source_payload(payload).map_err(|err| err.to_string())?;
    run_engine_command(&runtime, "probe_source task failed", async move {
        match probe.probe(&input).await {
            Ok(found) => Ok(ProbeSourceResponse {
                name: found.name,
                title: found.title,
                track_count: found.track_count,
                error: None,
            }),
            Err(
                err @ (ProbeError::Transport(_)
                | ProbeError::UpstreamHttp { .. }
                | ProbeError::InvalidResponse(_)
                | ProbeError::TitleNotFound),
            ) => Ok(ProbeSourceResponse {
                name: String::new(),
                title: String::new(),
                track_count: None,
                error: Some(err.to_string()),
            }),
            Err(err) => Err(err),
        }
    })
    .await
}

pub(crate) async fn run_get_song_tracklist<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    tracklists: DiscogsTracklistService,
    song_id: String,
) -> Result<TracklistResponse, String> {
    refuse_unless_built_in_engine(&sync_engine)?;
    let runtime = Arc::clone(sync_engine.runtime());
    let song_id = SongId::new(song_id).map_err(|err| err.to_string())?;
    run_engine_command(&runtime, "get_song_tracklist task failed", async move {
        tracklists.get_tracklist(&song_id).await
    })
    .await
}

#[tauri::command]
pub async fn probe_source(
    state: State<'_, AppState>,
    payload: ProbeSourcePayload,
) -> Result<ProbeSourceResponse, String> {
    run_probe_source(
        Arc::clone(&state.sync_engine),
        state.source_probe.clone(),
        payload,
    )
    .await
}

#[tauri::command]
pub async fn get_song_tracklist(
    state: State<'_, AppState>,
    song_id: String,
) -> Result<TracklistResponse, String> {
    run_get_song_tracklist(
        Arc::clone(&state.sync_engine),
        state.tracklists.clone(),
        song_id,
    )
    .await
}

/// How long the Spotify loopback listener waits for the browser redirect before it closes.
pub(crate) const SPOTIFY_CALLBACK_TIMEOUT: Duration = Duration::from_secs(5 * 60);

/// Response of [`start_spotify_auth`]. It holds no token, code, client ID, client secret or
/// CSRF `state`: the shell opens the authorization URL itself, so the page never sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StartSpotifyAuthResponse {
    pub redirect_uri: String,
    pub loopback_listening: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub loopback_warning: Option<String>,
}

const SPOTIFY_BROWSER_OPEN_FAILED: &str =
    "Could not open the system browser for Spotify sign-in. Try again.";

pub(crate) async fn run_get_provider_credentials_status<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
) -> Result<ProviderCredentialsStatus, String> {
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_blocking_command(
        &runtime,
        "get_provider_credentials_status task failed",
        move || sync_engine.settings().provider_credentials_status(),
    )
    .await
}

pub(crate) async fn run_set_anthropic_api_key<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    api_key: Option<String>,
) -> Result<ProviderCredentialsStatus, String> {
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_blocking_command(&runtime, "set_anthropic_api_key task failed", move || {
        sync_engine
            .settings()
            .set_anthropic_api_key(api_key.as_deref())
    })
    .await
}

pub(crate) async fn run_set_discogs_token<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    token: Option<String>,
) -> Result<ProviderCredentialsStatus, String> {
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_blocking_command(&runtime, "set_discogs_token task failed", move || {
        sync_engine.settings().set_discogs_token(token.as_deref())
    })
    .await
}

pub(crate) async fn run_set_spotify_app_credentials<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    client_id: Option<String>,
    client_secret: Option<String>,
) -> Result<ProviderCredentialsStatus, String> {
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_blocking_command(
        &runtime,
        "set_spotify_app_credentials task failed",
        move || {
            sync_engine
                .settings()
                .set_spotify_app_credentials(client_id.as_deref(), client_secret.as_deref())
        },
    )
    .await
}

/// Start a Spotify sign-in: build the authorization URL with a fresh CSRF `state`, bind the
/// loopback listener on `127.0.0.1:8888` when the port is free, open the URL in the system
/// browser through `open_url`, and return only what the page shows.
///
/// The listener waits on [`EngineRuntime`] for one callback, a cancel or `callback_timeout`, then
/// closes. A second call cancels the first listener and its `state`. When `open_url` fails, the
/// pending sign-in is cancelled. The switch is checked again after the bind: when it went off in
/// between, after the switch-off cancel found nothing pending, the new sign-in is cancelled and
/// the browser never opens.
pub(crate) async fn run_start_spotify_auth<S, F>(
    sync_engine: Arc<SyncEngineController<S>>,
    auth: Arc<SpotifyAuth>,
    callback_timeout: Duration,
    open_url: F,
) -> Result<StartSpotifyAuthResponse, String>
where
    S: SlskdHelperSupervisor + 'static,
    F: FnOnce(&str) -> Result<(), String>,
{
    refuse_unless_built_in_engine(&sync_engine)?;
    let runtime = Arc::clone(sync_engine.runtime());
    let begin_auth = Arc::clone(&auth);
    let begin_runtime = Arc::clone(&runtime);
    let started = run_engine_command(&runtime, "start_spotify_auth task failed", async move {
        let (started, listener) = begin_auth.begin_authorization().await?;
        if let Some(listener) = listener {
            let wait_auth = Arc::clone(&begin_auth);
            let spawned = begin_runtime.spawn(async move {
                match wait_auth
                    .wait_for_loopback_callback(listener, callback_timeout)
                    .await
                {
                    Ok(_) => {
                        tracing::info!("Spotify sign-in completed through the loopback callback")
                    }
                    Err(soulsync_sync::spotify::SpotifyError::CallbackCancelled) => {
                        tracing::info!("Spotify loopback listener cancelled");
                    }
                    Err(err) => tracing::warn!("Spotify loopback sign-in failed: {err}"),
                }
            });
            if spawned.is_err() {
                begin_auth.cancel_pending_authorization().await?;
                return Err(soulsync_sync::spotify::SpotifyError::LoopbackIo(
                    "the sync engine runtime has shut down".to_string(),
                ));
            }
        }
        Ok(started)
    })
    .await?;

    if let Err(refusal) = refuse_unless_built_in_engine(&sync_engine) {
        let cancel_auth = Arc::clone(&auth);
        let _ = run_engine_command(&runtime, "start_spotify_auth task failed", async move {
            cancel_auth.cancel_pending_authorization().await
        })
        .await;
        return Err(refusal);
    }

    if open_url(&started.authorize_url).is_err() {
        let cancel_auth = Arc::clone(&auth);
        let _ = run_engine_command(&runtime, "start_spotify_auth task failed", async move {
            cancel_auth.cancel_pending_authorization().await
        })
        .await;
        return Err(SPOTIFY_BROWSER_OPEN_FAILED.to_string());
    }

    Ok(StartSpotifyAuthResponse {
        redirect_uri: started.redirect_uri,
        loopback_listening: started.loopback_listening,
        loopback_warning: started.loopback_warning,
    })
}

/// Stable code in [`SpotifyRedirectError`] for a paste with no waiting sign-in.
pub(crate) const SPOTIFY_REDIRECT_NO_PENDING_AUTHORIZATION: &str = "no_pending_authorization";
/// Stable code in [`SpotifyRedirectError`] for a redirect where Spotify refused access.
pub(crate) const SPOTIFY_REDIRECT_AUTHORIZATION_DENIED: &str = "authorization_denied";
/// Stable code in [`SpotifyRedirectError`] for a redirect from an earlier sign-in.
pub(crate) const SPOTIFY_REDIRECT_STATE_MISMATCH: &str = "state_mismatch";

/// Error of [`complete_spotify_auth_url`], matching `SpotifyRedirectError` in
/// `webapp/src/adapters/desktopShell.ts`. `code` names the three outcomes the page words itself,
/// so the page never matches on message text. `message` holds no token, code or `state`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SpotifyRedirectError {
    pub code: Option<&'static str>,
    pub message: String,
}

impl SpotifyRedirectError {
    fn uncoded(message: String) -> Self {
        Self {
            code: None,
            message,
        }
    }
}

impl From<SpotifyError> for SpotifyRedirectError {
    fn from(err: SpotifyError) -> Self {
        let code = match err {
            SpotifyError::NoPendingAuthorization => Some(SPOTIFY_REDIRECT_NO_PENDING_AUTHORIZATION),
            SpotifyError::AuthorizationDenied { .. } => Some(SPOTIFY_REDIRECT_AUTHORIZATION_DENIED),
            SpotifyError::CsrfStateMismatch => Some(SPOTIFY_REDIRECT_STATE_MISMATCH),
            _ => None,
        };
        Self {
            code,
            message: err.to_string(),
        }
    }
}

pub(crate) async fn run_complete_spotify_auth_url<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    auth: Arc<SpotifyAuth>,
    redirect_url: String,
) -> Result<ProviderCredentialsStatus, SpotifyRedirectError> {
    refuse_unless_built_in_engine(&sync_engine).map_err(SpotifyRedirectError::uncoded)?;
    let task_failed = |err: &dyn fmt::Display| {
        SpotifyRedirectError::uncoded(format!("complete_spotify_auth_url task failed: {err}"))
    };
    let handle = sync_engine
        .runtime()
        .spawn(async move { auth.complete_pending_redirect_url(&redirect_url).await })
        .map_err(|err| task_failed(&err))?;
    handle
        .await
        .map_err(|err| task_failed(&err))?
        .map_err(SpotifyRedirectError::from)
}

/// Cancel a pending Spotify sign-in and wait for its loopback listener to close. A no-op when no
/// sign-in is pending. It never touches the app credentials or the refresh token, and it starts
/// nothing, so it runs with the built-in engine switch in either state.
pub(crate) async fn run_cancel_spotify_auth(
    runtime: Arc<EngineRuntime>,
    auth: Arc<SpotifyAuth>,
) -> Result<(), String> {
    run_engine_command(&runtime, "cancel_spotify_auth task failed", async move {
        auth.cancel_pending_authorization().await
    })
    .await
}

pub(crate) async fn run_disconnect_spotify(
    runtime: Arc<EngineRuntime>,
    auth: Arc<SpotifyAuth>,
) -> Result<ProviderCredentialsStatus, String> {
    run_engine_command(&runtime, "disconnect_spotify task failed", async move {
        auth.disconnect().await
    })
    .await
}

#[tauri::command]
pub async fn get_provider_credentials_status(
    state: State<'_, AppState>,
) -> Result<ProviderCredentialsStatus, String> {
    run_get_provider_credentials_status(Arc::clone(&state.sync_engine)).await
}

#[tauri::command]
pub async fn set_anthropic_api_key(
    state: State<'_, AppState>,
    api_key: Option<String>,
) -> Result<ProviderCredentialsStatus, String> {
    run_set_anthropic_api_key(Arc::clone(&state.sync_engine), api_key).await
}

#[tauri::command]
pub async fn set_discogs_token(
    state: State<'_, AppState>,
    token: Option<String>,
) -> Result<ProviderCredentialsStatus, String> {
    run_set_discogs_token(Arc::clone(&state.sync_engine), token).await
}

#[tauri::command]
pub async fn set_spotify_app_credentials(
    state: State<'_, AppState>,
    client_id: Option<String>,
    client_secret: Option<String>,
) -> Result<ProviderCredentialsStatus, String> {
    run_set_spotify_app_credentials(Arc::clone(&state.sync_engine), client_id, client_secret).await
}

/// Runs only when the user clicks "Connect Spotify": the page calls it, and nothing else does.
#[tauri::command]
pub async fn start_spotify_auth(
    app: AppHandle,
    state: State<'_, AppState>,
) -> Result<StartSpotifyAuthResponse, String> {
    run_start_spotify_auth(
        Arc::clone(&state.sync_engine),
        Arc::clone(&state.spotify_auth),
        SPOTIFY_CALLBACK_TIMEOUT,
        |url| {
            app.opener()
                .open_url(url, None::<&str>)
                .map_err(|_| SPOTIFY_BROWSER_OPEN_FAILED.to_string())
        },
    )
    .await
}

#[tauri::command]
pub async fn complete_spotify_auth_url(
    state: State<'_, AppState>,
    redirect_url: String,
) -> Result<ProviderCredentialsStatus, SpotifyRedirectError> {
    run_complete_spotify_auth_url(
        Arc::clone(&state.sync_engine),
        Arc::clone(&state.spotify_auth),
        redirect_url,
    )
    .await
}

/// Runs only when the user clicks "Cancel" on a waiting Spotify sign-in.
#[tauri::command]
pub async fn cancel_spotify_auth(state: State<'_, AppState>) -> Result<(), String> {
    run_cancel_spotify_auth(
        Arc::clone(&state.engine_runtime),
        Arc::clone(&state.spotify_auth),
    )
    .await
}

#[tauri::command]
pub async fn disconnect_spotify(
    state: State<'_, AppState>,
) -> Result<ProviderCredentialsStatus, String> {
    run_disconnect_spotify(
        Arc::clone(&state.engine_runtime),
        Arc::clone(&state.spotify_auth),
    )
    .await
}

/// Wire payload for [`enqueue_search_result`], matching `SyncApi.enqueueSearchResult`.
#[derive(Debug, Clone, Deserialize)]
pub struct EnqueueSearchResultPayload {
    pub username: String,
    pub filename: String,
    pub size: u64,
}

/// One file inside [`EnqueuePeerFolderPayload`].
#[derive(Debug, Clone, Deserialize)]
pub struct EnqueuePeerFolderFilePayload {
    pub filename: String,
    pub size: u64,
}

/// Wire payload for [`enqueue_peer_folder`], matching `SyncApi.enqueuePeerFolder`.
#[derive(Debug, Clone, Deserialize)]
pub struct EnqueuePeerFolderPayload {
    pub username: String,
    pub files: Vec<EnqueuePeerFolderFilePayload>,
}

fn parse_song_id(raw: &str) -> Result<SongId, ManualSearchError> {
    SongId::new(raw).map_err(ManualSearchError::from)
}

fn parse_enqueue_file_payload(
    payload: EnqueueSearchResultPayload,
) -> Result<EnqueueFileInput, ManualSearchError> {
    let username = PeerUsername::new(payload.username)?;
    let filename = RemotePath::new(payload.filename)?;
    let size = NonZeroU64::new(payload.size).ok_or_else(|| {
        ManualSearchError::Validation("file size must be greater than zero".to_string())
    })?;
    Ok(EnqueueFileInput {
        username,
        filename,
        size,
    })
}

fn parse_enqueue_folder_payload(
    payload: EnqueuePeerFolderPayload,
) -> Result<EnqueueFolderInput, ManualSearchError> {
    let username = PeerUsername::new(payload.username)?;
    if payload.files.is_empty() {
        return Err(ManualSearchError::Validation(
            "files list must not be empty".to_string(),
        ));
    }
    let mut files = Vec::with_capacity(payload.files.len());
    for file in payload.files {
        let filename = RemotePath::new(file.filename)?;
        let size = NonZeroU64::new(file.size).ok_or_else(|| {
            ManualSearchError::Validation("file size must be greater than zero".to_string())
        })?;
        files.push(EnqueueFolderFileInput { filename, size });
    }
    Ok(EnqueueFolderInput { username, files })
}

pub(crate) async fn run_manual_search_song<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    manual_search: ManualSearchService,
    song_id: String,
    query: Option<String>,
) -> Result<ManualSearchResponse, String> {
    let song_id = parse_song_id(&song_id).map_err(|err| err.to_string())?;
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_command(&runtime, "manual_search_song task failed", async move {
        let slskd = sync_engine
            .manual_search_slskd()
            .map_err(ManualSearchError::from)?;
        manual_search
            .search_song(slskd.as_ref(), &song_id, query.as_deref())
            .await
    })
    .await
}

pub(crate) async fn run_browse_peer_folder<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    manual_search: ManualSearchService,
    song_id: String,
    username: String,
    directory: String,
) -> Result<PeerFolderListing, String> {
    let song_id = parse_song_id(&song_id).map_err(|err| err.to_string())?;
    let username = PeerUsername::new(username)
        .map_err(ManualSearchError::from)
        .map_err(|err| err.to_string())?;
    let directory = RemoteDirectory::new(directory)
        .map_err(ManualSearchError::from)
        .map_err(|err| err.to_string())?;
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_command(&runtime, "browse_peer_folder task failed", async move {
        let slskd = sync_engine
            .manual_search_slskd()
            .map_err(ManualSearchError::from)?;
        manual_search
            .browse_peer_folder(slskd.as_ref(), &song_id, &username, &directory)
            .await
    })
    .await
}

pub(crate) async fn run_enqueue_search_result<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    manual_search: ManualSearchService,
    song_id: String,
    payload: EnqueueSearchResultPayload,
) -> Result<EnqueueFileResult, String> {
    let song_id = parse_song_id(&song_id).map_err(|err| err.to_string())?;
    let input = parse_enqueue_file_payload(payload).map_err(|err| err.to_string())?;
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_command(&runtime, "enqueue_search_result task failed", async move {
        let slskd = sync_engine
            .manual_search_slskd()
            .map_err(ManualSearchError::from)?;
        manual_search
            .enqueue_file(slskd.as_ref(), &song_id, input)
            .await
    })
    .await
}

pub(crate) async fn run_enqueue_peer_folder<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    manual_search: ManualSearchService,
    song_id: String,
    payload: EnqueuePeerFolderPayload,
) -> Result<EnqueueFolderResult, String> {
    let song_id = parse_song_id(&song_id).map_err(|err| err.to_string())?;
    let input = parse_enqueue_folder_payload(payload).map_err(|err| err.to_string())?;
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_command(&runtime, "enqueue_peer_folder task failed", async move {
        let slskd = sync_engine
            .manual_search_slskd()
            .map_err(ManualSearchError::from)?;
        manual_search
            .enqueue_folder(slskd.as_ref(), &song_id, input)
            .await
    })
    .await
}

#[tauri::command]
pub async fn manual_search_song(
    state: State<'_, AppState>,
    song_id: String,
    query: Option<String>,
) -> Result<ManualSearchResponse, String> {
    run_manual_search_song(
        Arc::clone(&state.sync_engine),
        state.manual_search.clone(),
        song_id,
        query,
    )
    .await
}

#[tauri::command]
pub async fn browse_peer_folder(
    state: State<'_, AppState>,
    song_id: String,
    username: String,
    directory: String,
) -> Result<PeerFolderListing, String> {
    run_browse_peer_folder(
        Arc::clone(&state.sync_engine),
        state.manual_search.clone(),
        song_id,
        username,
        directory,
    )
    .await
}

#[tauri::command]
pub async fn enqueue_search_result(
    state: State<'_, AppState>,
    song_id: String,
    payload: EnqueueSearchResultPayload,
) -> Result<EnqueueFileResult, String> {
    run_enqueue_search_result(
        Arc::clone(&state.sync_engine),
        state.manual_search.clone(),
        song_id,
        payload,
    )
    .await
}

#[tauri::command]
pub async fn enqueue_peer_folder(
    state: State<'_, AppState>,
    song_id: String,
    payload: EnqueuePeerFolderPayload,
) -> Result<EnqueueFolderResult, String> {
    run_enqueue_peer_folder(
        Arc::clone(&state.sync_engine),
        state.manual_search.clone(),
        song_id,
        payload,
    )
    .await
}

// ---- Phase 5: Downloads, Activity and the sync schedule ----

/// `{ ok, message? }`, the answer of the Downloads and Activity actions in
/// `webapp/src/adapters/syncApi.ts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ActionResponse {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl ActionResponse {
    fn ok(message: Option<&str>) -> Self {
        Self {
            ok: true,
            message: message.map(str::to_string),
        }
    }

    fn refused(message: &str) -> Self {
        Self {
            ok: false,
            message: Some(message.to_string()),
        }
    }
}

/// `SettingsData` in `webapp/src/types/sync.ts`, on the built-in engine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SyncSettingsData {
    pub scheduled_time: String,
    /// The staging folder: `engine.download_dir`, or slskd's `<data folder>/slskd/downloads`.
    pub staging_dir: String,
    /// The dest root, or `""` when none is set.
    pub final_dir: String,
    /// The share root, or `""` when none is set.
    pub share_dir: String,
}

/// `UpdateSettingsPayload` in `webapp/src/types/sync.ts`.
#[derive(Debug, Clone, Deserialize)]
pub struct UpdateSyncSettingsPayload {
    pub scheduled_time: String,
    pub staging_dir: String,
    pub final_dir: String,
    pub share_dir: String,
}

/// `UpdateSettingsResponse` in `webapp/src/types/sync.ts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UpdateSyncSettingsResponse {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    pub restart_required: bool,
    pub settings: SyncSettingsData,
}

/// The running services, after the switch check every engine command makes.
fn running_engine<S: SlskdHelperSupervisor + 'static>(
    sync_engine: &SyncEngineController<S>,
) -> Result<RunningEngine, String> {
    refuse_unless_built_in_engine(sync_engine)?;
    sync_engine.running_engine().map_err(|err| err.to_string())
}

fn parse_download_song_id(raw: &str) -> Result<SongId, String> {
    SongId::new(raw).map_err(|err| err.to_string())
}

pub(crate) async fn run_get_downloads<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
) -> Result<DownloadsResponse, String> {
    let engine = running_engine(&sync_engine)?;
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_command(&runtime, "get_downloads task failed", async move {
        engine.downloads.get_downloads().await
    })
    .await
}

pub(crate) async fn run_retry_download<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    song_id: String,
) -> Result<ActionResponse, String> {
    let engine = running_engine(&sync_engine)?;
    let song_id = parse_download_song_id(&song_id)?;
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_command(&runtime, "retry_download task failed", async move {
        engine.downloads.retry_download(&song_id).await
    })
    .await?;
    Ok(ActionResponse::ok(None))
}

pub(crate) async fn run_delete_download<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    song_id: String,
) -> Result<ActionResponse, String> {
    let engine = running_engine(&sync_engine)?;
    let song_id = parse_download_song_id(&song_id)?;
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_command(&runtime, "delete_download task failed", async move {
        engine.downloads.delete_download(&song_id).await
    })
    .await?;
    Ok(ActionResponse::ok(None))
}

pub(crate) async fn run_get_activity<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
) -> Result<ActivitySnapshot, String> {
    let engine = running_engine(&sync_engine)?;
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_blocking_command(&runtime, "get_activity task failed", move || {
        engine.activity.get_activity()
    })
    .await
}

const ALREADY_RUNNING_MESSAGE: &str = "A pipeline run is already in progress.";
const DEFERRED_MESSAGE: &str =
    "The run starts once the engine has finished starting and slskd is logged in.";
const PAUSED_MESSAGE: &str =
    "The engine is paused. The run starts after you choose Resume in the menu bar.";

pub(crate) async fn run_trigger_pipeline<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
) -> Result<ActionResponse, String> {
    let engine = running_engine(&sync_engine)?;
    let runtime = Arc::clone(sync_engine.runtime());
    let outcome =
        run_engine_blocking_command(&runtime, "trigger_pipeline task failed", move || {
            engine.activity.trigger_pipeline(RunTrigger::Manual)
        })
        .await?;
    Ok(match outcome {
        TriggerOutcome::Started => ActionResponse::ok(None),
        TriggerOutcome::Deferred => ActionResponse::ok(Some(DEFERRED_MESSAGE)),
        TriggerOutcome::Paused => ActionResponse::ok(Some(PAUSED_MESSAGE)),
        TriggerOutcome::AlreadyRunning => ActionResponse::refused(ALREADY_RUNNING_MESSAGE),
    })
}

/// Deliver Now. Delivery waits for a run in progress, which can take hours, so the command
/// starts it on the engine runtime and returns at once; the page learns the result through
/// `sync:changed` and `engine:status`, and a failure is logged to `engine.log`.
pub(crate) async fn run_trigger_delivery<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
) -> Result<ActionResponse, String> {
    let engine = running_engine(&sync_engine)?;
    let run_in_progress = {
        let activity = engine.activity.clone();
        let runtime = Arc::clone(sync_engine.runtime());
        run_engine_blocking_command(&runtime, "trigger_delivery task failed", move || {
            activity.get_activity()
        })
        .await?
        .pipeline_status
            == PipelineStatus::Running
    };
    let activity = engine.activity;
    sync_engine
        .runtime()
        .spawn(async move {
            match activity.trigger_delivery().await {
                Ok(outcome) => tracing::info!(
                    target: "soulsync_desktop_lib::engine_shell",
                    outcome = ?outcome,
                    "deliver now finished"
                ),
                Err(err) => tracing::error!(
                    target: "soulsync_desktop_lib::engine_shell",
                    cause = %err,
                    "deliver now failed"
                ),
            }
        })
        .map_err(|err| format!("trigger_delivery task failed: {err}"))?;
    Ok(if run_in_progress {
        ActionResponse::ok(Some(
            "Delivery starts when the pipeline run in progress finishes.",
        ))
    } else {
        ActionResponse::ok(Some("Delivery started."))
    })
}

fn current_sync_settings<S: SlskdHelperSupervisor>(
    sync_engine: &SyncEngineController<S>,
    settings: &SettingsStore,
    data_dir: &std::path::Path,
) -> Result<SyncSettingsData, String> {
    let engine_settings = sync_engine.settings();
    let scheduled_time = engine_settings
        .scheduled_time()
        .map_err(|err| err.to_string())?;
    let staging_dir = engine_settings
        .download_dir()
        .map_err(|err| err.to_string())?
        .unwrap_or_else(|| data_dir.join("slskd").join("downloads"));
    let roots = settings.library_roots().map_err(|err| err.to_string())?;
    let path_text = |path: Option<&std::path::Path>| {
        path.map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_default()
    };
    Ok(SyncSettingsData {
        scheduled_time: scheduled_time.to_string(),
        staging_dir: staging_dir.to_string_lossy().into_owned(),
        final_dir: path_text(roots.dest_path().map(|path| path.as_path())),
        share_dir: path_text(roots.share_path().map(|path| path.as_path())),
    })
}

pub(crate) async fn run_get_sync_settings<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    settings: SettingsStore,
    data_dir: std::path::PathBuf,
) -> Result<SyncSettingsData, String> {
    refuse_unless_built_in_engine(&sync_engine)?;
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_blocking_command(&runtime, "get_sync_settings task failed", move || {
        current_sync_settings(&sync_engine, &settings, &data_dir)
    })
    .await
}

/// Save the daily schedule and the staging folder, then reschedule at once. The dest and share
/// roots change through `set_library_root` and `set_share_root`, which adopt the dest sentinel,
/// so a different `final_dir` or `share_dir` is refused here.
pub(crate) async fn run_update_sync_settings<S: SlskdHelperSupervisor + 'static>(
    sync_engine: Arc<SyncEngineController<S>>,
    settings: SettingsStore,
    data_dir: std::path::PathBuf,
    payload: UpdateSyncSettingsPayload,
) -> Result<UpdateSyncSettingsResponse, String> {
    let engine = running_engine(&sync_engine)?;
    let time = ScheduledTime::parse(&payload.scheduled_time).map_err(|err| err.to_string())?;
    let runtime = Arc::clone(sync_engine.runtime());
    run_engine_blocking_command(&runtime, "update_sync_settings task failed", move || {
        let current = current_sync_settings(&sync_engine, &settings, &data_dir)?;
        if payload.final_dir.trim() != current.final_dir
            || payload.share_dir.trim() != current.share_dir
        {
            return Err(
                "Change the library folders under Settings > Library; they cannot change here."
                    .to_string(),
            );
        }
        let staging = payload.staging_dir.trim();
        let staging_changed = !staging.is_empty() && staging != current.staging_dir;
        if staging_changed {
            sync_engine
                .settings()
                .set_download_dir(Some(std::path::Path::new(staging)))
                .map_err(|err| err.to_string())?;
        }
        engine
            .scheduler
            .reschedule(time)
            .map_err(|err| err.to_string())?;
        Ok(UpdateSyncSettingsResponse {
            ok: true,
            message: staging_changed.then(|| {
                "The new staging folder is used after the built-in engine restarts.".to_string()
            }),
            restart_required: staging_changed,
            settings: current_sync_settings(&sync_engine, &settings, &data_dir)?,
        })
    })
    .await
}

/// Debug builds only: feed a sleep or wake into the scheduler through the same
/// `PowerEventSender` the macOS observers use.
#[cfg(debug_assertions)]
pub(crate) fn run_simulate_power_event<S: SlskdHelperSupervisor + 'static>(
    sync_engine: &SyncEngineController<S>,
    event: &str,
) -> Result<(), String> {
    let event = crate::power::parse_power_event(event)
        .ok_or_else(|| format!("unknown power event {event:?}; use \"sleep\" or \"wake\""))?;
    refuse_unless_built_in_engine(sync_engine)?;
    sync_engine
        .handle_power_event(event)
        .map_err(|err| err.to_string())
}

#[tauri::command]
pub async fn get_downloads(state: State<'_, AppState>) -> Result<DownloadsResponse, String> {
    run_get_downloads(Arc::clone(&state.sync_engine)).await
}

#[tauri::command]
pub async fn retry_download(
    state: State<'_, AppState>,
    song_id: String,
) -> Result<ActionResponse, String> {
    run_retry_download(Arc::clone(&state.sync_engine), song_id).await
}

#[tauri::command]
pub async fn delete_download(
    state: State<'_, AppState>,
    song_id: String,
) -> Result<ActionResponse, String> {
    run_delete_download(Arc::clone(&state.sync_engine), song_id).await
}

#[tauri::command]
pub async fn get_activity(state: State<'_, AppState>) -> Result<ActivitySnapshot, String> {
    run_get_activity(Arc::clone(&state.sync_engine)).await
}

#[tauri::command]
pub async fn trigger_pipeline(state: State<'_, AppState>) -> Result<ActionResponse, String> {
    run_trigger_pipeline(Arc::clone(&state.sync_engine)).await
}

#[tauri::command]
pub async fn trigger_delivery(state: State<'_, AppState>) -> Result<ActionResponse, String> {
    run_trigger_delivery(Arc::clone(&state.sync_engine)).await
}

/// The page reports each route it shows, so a recreated main window opens on the last one.
#[tauri::command]
pub fn report_window_route(app: AppHandle, route: String) {
    crate::window_lifecycle::report_route(&app, &route);
}

/// The page reports what its player does, once per change and once when it starts. Tauri refuses
/// a state other than `playing`, `paused`, `stopped` or `ended` before this runs.
#[tauri::command]
pub(crate) fn report_playback_state(
    app: AppHandle,
    state: crate::window_lifecycle::PlaybackStateReport,
) {
    crate::window_lifecycle::report_playback_state(&app, state);
}

/// Read the `ui.hide_dock_icon_when_closed` setting. False when unset.
pub(crate) async fn run_get_hide_dock_icon_when_closed(
    settings: SettingsStore,
) -> Result<bool, String> {
    run_blocking_command("get_hide_dock_icon_when_closed task failed", move || {
        settings.hide_dock_icon_when_closed()
    })
    .await
}

/// Save the setting, then run `apply` with the saved value. A save that fails applies nothing, so
/// the Dock icon never follows a value the next launch would not read back.
pub(crate) async fn run_set_hide_dock_icon_when_closed(
    settings: SettingsStore,
    hide: bool,
    apply: impl FnOnce(bool) + Send + 'static,
) -> Result<(), String> {
    run_blocking_command("set_hide_dock_icon_when_closed task failed", move || {
        settings.set_hide_dock_icon_when_closed(hide)?;
        apply(hide);
        Ok::<(), SettingsError>(())
    })
    .await
}

#[tauri::command]
pub async fn get_hide_dock_icon_when_closed(state: State<'_, AppState>) -> Result<bool, String> {
    run_get_hide_dock_icon_when_closed(state.settings.clone()).await
}

/// Turn the Dock icon setting on or off. With the window closed the icon changes at once.
#[tauri::command]
pub async fn set_hide_dock_icon_when_closed(
    app: AppHandle,
    state: State<'_, AppState>,
    hide: bool,
) -> Result<(), String> {
    run_set_hide_dock_icon_when_closed(state.settings.clone(), hide, move |hide| {
        crate::window_lifecycle::hide_dock_icon_setting_changed(&app, hide)
    })
    .await
}

/// Whether the main window shows onboarding in place of the app shell.
pub(crate) async fn run_get_onboarding_due(settings: SettingsStore) -> Result<bool, String> {
    run_blocking_command("get_onboarding_due task failed", move || {
        settings.onboarding_due()
    })
    .await
}

/// Record that onboarding finished, so it never shows again.
pub(crate) async fn run_complete_onboarding(settings: SettingsStore) -> Result<(), String> {
    run_blocking_command("complete_onboarding task failed", move || {
        settings.record_onboarding_completed()
    })
    .await
}

#[tauri::command]
pub async fn get_onboarding_due(state: State<'_, AppState>) -> Result<bool, String> {
    run_get_onboarding_due(state.settings.clone()).await
}

#[tauri::command]
pub async fn complete_onboarding(state: State<'_, AppState>) -> Result<(), String> {
    run_complete_onboarding(state.settings.clone()).await
}

/// Whether `SOULSYNC_DATA_DIR` relocates the data folder. Under it the slskd helper picks a free
/// Soulseek listen port, so the onboarding port forwarding step cannot show the default port.
pub(crate) fn data_folder_override_active(app_paths: &AppPaths) -> bool {
    app_paths.is_overridden
}

#[tauri::command]
pub fn get_data_folder_override_active(app_paths: State<'_, AppPaths>) -> bool {
    data_folder_override_active(&app_paths)
}

/// The "Open at login" status the Settings toggle shows.
#[tauri::command]
pub(crate) async fn get_open_at_login(
    login_item: State<'_, LoginItem>,
) -> Result<LoginItemStatus, String> {
    let login_item = login_item.inner().clone();
    run_blocking_command("get_open_at_login task failed", move || {
        Ok::<_, Infallible>(login_item.status())
    })
    .await
}

/// Turn "Open at login" on or off and return the new status. Debug builds change only the
/// recording fake.
#[tauri::command]
pub(crate) async fn set_open_at_login(
    login_item: State<'_, LoginItem>,
    enabled: bool,
) -> Result<LoginItemStatus, String> {
    let login_item = login_item.inner().clone();
    run_blocking_command("set_open_at_login task failed", move || {
        login_item.set_enabled(enabled)
    })
    .await
}

/// Open System Settings, Login Items, where the user approves SoulSync.
#[tauri::command]
pub(crate) fn open_login_items_settings(login_item: State<'_, LoginItem>) {
    login_item.open_login_items();
}

#[tauri::command]
pub async fn get_sync_settings(state: State<'_, AppState>) -> Result<SyncSettingsData, String> {
    run_get_sync_settings(
        Arc::clone(&state.sync_engine),
        state.settings.clone(),
        state.data_dir.clone(),
    )
    .await
}

#[tauri::command]
pub async fn update_sync_settings(
    state: State<'_, AppState>,
    payload: UpdateSyncSettingsPayload,
) -> Result<UpdateSyncSettingsResponse, String> {
    run_update_sync_settings(
        Arc::clone(&state.sync_engine),
        state.settings.clone(),
        state.data_dir.clone(),
        payload,
    )
    .await
}

#[cfg(debug_assertions)]
#[tauri::command]
pub async fn simulate_power_event(state: State<'_, AppState>, event: String) -> Result<(), String> {
    run_simulate_power_event(&state.sync_engine, &event)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroU16;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;

    use soulsync_core::app_db::AppDb;
    use soulsync_core::secrets::{InMemorySecretStore, SecretValue, Secrets};
    use soulsync_core::settings::{SettingKey, SettingWrite, SettingsStore};
    use soulsync_sync::settings::EngineSettings;
    use soulsync_sync::status::{
        EngineError, EngineStatus, EngineStatusStore, IgnoringEngineStatusObserver,
        SlskdHelperState,
    };

    use crate::engine_shell::{SlskdHelperSupervisor, SyncEngineController};
    use crate::slskd_supervisor::{ReapOutcome, SlskdSupervisorError, StopOutcome};

    struct StubSupervisor {
        status_store: Arc<EngineStatusStore>,
        running: AtomicBool,
        next_state: Mutex<SlskdHelperState>,
        fail_stop: AtomicBool,
    }

    impl StubSupervisor {
        fn new(status_store: Arc<EngineStatusStore>) -> Arc<Self> {
            Arc::new(Self {
                status_store,
                running: AtomicBool::new(false),
                next_state: Mutex::new(SlskdHelperState::Starting),
                fail_stop: AtomicBool::new(false),
            })
        }

        fn set_next_state(&self, state: SlskdHelperState) {
            *self.next_state.lock().expect("next_state lock") = state;
        }
    }

    impl SlskdHelperSupervisor for StubSupervisor {
        fn reap_stale_helper(&self) -> Result<ReapOutcome, SlskdSupervisorError> {
            Ok(ReapOutcome::NoPidFile)
        }

        fn start(&self) -> Result<EngineStatus, SlskdSupervisorError> {
            let next = self.next_state.lock().expect("next_state lock").clone();
            self.running.store(
                matches!(
                    next,
                    SlskdHelperState::Starting
                        | SlskdHelperState::Connecting
                        | SlskdHelperState::Disconnected { .. }
                        | SlskdHelperState::LoggedIn { .. }
                        | SlskdHelperState::Restarting { .. }
                ),
                Ordering::SeqCst,
            );
            Ok(self.status_store.set_slskd_state(next)?)
        }

        fn stop(&self) -> Result<StopOutcome, SlskdSupervisorError> {
            if self.fail_stop.load(Ordering::SeqCst) {
                return Err(SlskdSupervisorError::ReapIncomplete { pid: 4242 });
            }
            let was_running = self.running.swap(false, Ordering::SeqCst);
            if self.status_store.snapshot()?.built_in_engine() {
                let _ = self
                    .status_store
                    .set_slskd_state(SlskdHelperState::Stopped)?;
            }
            Ok(if was_running {
                StopOutcome::StoppedCleanly
            } else {
                StopOutcome::AlreadyStopped
            })
        }

        fn restart(&self) -> Result<EngineStatus, SlskdSupervisorError> {
            self.stop()?;
            self.start()
        }

        fn is_running(&self) -> bool {
            self.running.load(Ordering::SeqCst)
        }
    }

    struct CommandFixture {
        secrets: Arc<InMemorySecretStore>,
        supervisor: Arc<StubSupervisor>,
        engine_runtime: Arc<EngineRuntime>,
        controller: Arc<SyncEngineController<Arc<StubSupervisor>>>,
    }

    fn command_fixture() -> CommandFixture {
        let db = Arc::new(
            AppDb::open_in_memory(&[soulsync_core::core_migrations()])
                .expect("open in-memory app db"),
        );
        let settings = SettingsStore::new(db);
        let secrets = Arc::new(InMemorySecretStore::new());
        let engine_settings = EngineSettings::new(settings, secrets.clone());
        let status_store = Arc::new(EngineStatusStore::new_disabled(Arc::new(
            IgnoringEngineStatusObserver,
        )));
        let supervisor = StubSupervisor::new(Arc::clone(&status_store));
        let engine_runtime = Arc::new(EngineRuntime::new().expect("build engine runtime"));
        let controller = Arc::new(SyncEngineController::new(
            engine_settings,
            status_store,
            Arc::clone(&supervisor),
            Arc::clone(&engine_runtime),
        ));
        CommandFixture {
            secrets,
            supervisor,
            engine_runtime,
            controller,
        }
    }

    fn tauri_like_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("test-tauri-runtime")
            .enable_all()
            .build()
            .expect("build tauri-like test runtime")
    }

    #[test]
    fn engine_command_bodies_expose_expected_json_and_never_leak_secrets() {
        let tauri_rt = tauri_like_runtime();
        let CommandFixture {
            secrets,
            supervisor,
            engine_runtime,
            controller,
        } = command_fixture();

        // Initial defaults via command bodies.
        let status = run_get_engine_status(&controller).expect("get_engine_status");
        assert_eq!(
            serde_json::to_value(&status).expect("serialize status"),
            serde_json::json!({
                "built_in_engine": false,
                "slskd": { "state": "disabled" },
                "current_run": null,
                "errors": [],
                "paused": false,
            })
        );

        let settings = tauri_rt
            .block_on(run_get_engine_settings(Arc::clone(&controller)))
            .expect("get_engine_settings");
        assert_eq!(
            serde_json::to_value(&settings).expect("serialize settings"),
            serde_json::json!({ "built_in_engine": false })
        );

        let empty_account = tauri_rt
            .block_on(run_get_soulseek_account_status(Arc::clone(&controller)))
            .expect("get_soulseek_account_status");
        assert_eq!(
            serde_json::to_value(&empty_account).expect("serialize empty account"),
            serde_json::json!({
                "username": null,
                "password_configured": false,
            })
        );

        // Seed an API key alongside saved Soulseek credentials; account status JSON must contain
        // neither the password nor the slskd API key.
        let secret_password = "ultra-secret-slsk-password-8844";
        let secret_api_key = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        secrets
            .save(&Secrets {
                slskd_api_key: SecretValue::new(secret_api_key),
                ..Default::default()
            })
            .expect("seed api key");

        let after_creds_off = tauri_rt
            .block_on(run_set_soulseek_credentials(
                Arc::clone(&controller),
                "  crate_digger  ".to_string(),
                secret_password.to_string(),
            ))
            .expect("set_soulseek_credentials while disabled");
        assert_eq!(after_creds_off, EngineStatus::disabled());

        let account = tauri_rt
            .block_on(run_get_soulseek_account_status(Arc::clone(&controller)))
            .expect("get_soulseek_account_status");
        let account_json = serde_json::to_string(&account).expect("serialize account status");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&account_json).expect("parse account json"),
            serde_json::json!({
                "username": "crate_digger",
                "password_configured": true,
            })
        );
        assert!(!account_json.contains(secret_password));
        assert!(!account_json.contains(secret_api_key));

        // Enabling the built-in engine updates settings and returns the new EngineStatus.
        let port = NonZeroU16::new(50312).expect("non-zero port");
        supervisor.set_next_state(SlskdHelperState::LoggedIn { listen_port: port });
        let enabled_status = tauri_rt
            .block_on(run_set_built_in_engine(Arc::clone(&controller), true))
            .expect("set_built_in_engine(true)");
        assert_eq!(
            serde_json::to_value(&enabled_status).expect("serialize enabled status"),
            serde_json::json!({
                "built_in_engine": true,
                "slskd": { "state": "logged_in", "listen_port": 50312 },
                "current_run": null,
                "errors": [],
                "paused": false,
            })
        );
        assert_eq!(
            tauri_rt
                .block_on(run_get_engine_settings(Arc::clone(&controller)))
                .expect("settings after enable"),
            soulsync_sync::settings::EngineSettingsSnapshot {
                built_in_engine: true
            }
        );

        // Updating credentials while enabled restarts and returns the refreshed EngineStatus.
        supervisor.set_next_state(SlskdHelperState::Refused {
            reason: EngineError::OtherSlskdRunning { detail: None },
        });
        let after_creds_on = tauri_rt
            .block_on(run_set_soulseek_credentials(
                Arc::clone(&controller),
                "second_user".to_string(),
                "another-secret-pw-9911".to_string(),
            ))
            .expect("set_soulseek_credentials while enabled");
        assert_eq!(
            serde_json::to_value(&after_creds_on).expect("serialize refused status"),
            serde_json::json!({
                "built_in_engine": true,
                "slskd": {
                    "state": "refused",
                    "reason": {
                        "code": "other_slskd_running",
                        "message": "Another slskd process is already running on this Mac. Stop it before using the built-in engine.",
                    }
                },
                "current_run": null,
                "errors": [],
                "paused": false,
            })
        );

        // Validation errors convert to String at the IPC boundary without leaking secret values.
        let err = tauri_rt
            .block_on(run_set_soulseek_credentials(
                Arc::clone(&controller),
                "   ".to_string(),
                "do-not-leak-this-password".to_string(),
            ))
            .expect_err("blank username must return IPC string error");
        assert!(err.contains("username"));
        assert!(!err.contains("do-not-leak-this-password"));

        // Turning built-in engine off returns Disabled.
        let disabled = tauri_rt
            .block_on(run_set_built_in_engine(Arc::clone(&controller), false))
            .expect("set_built_in_engine(false)");
        assert_eq!(disabled, EngineStatus::disabled());
        assert_eq!(
            run_get_engine_status(&controller).expect("status after disable"),
            EngineStatus::disabled()
        );

        // Once EngineRuntime shuts down, engine commands report a clear IPC string error.
        engine_runtime
            .shutdown_timeout(std::time::Duration::from_secs(2))
            .expect("shutdown engine runtime");
        let after_shutdown = tauri_rt
            .block_on(run_get_engine_settings(Arc::clone(&controller)))
            .expect_err("engine command after runtime shutdown must fail");
        assert!(
            after_shutdown.starts_with("get_engine_settings task failed:"),
            "unexpected error: {after_shutdown}"
        );
        assert!(
            after_shutdown.contains("shut down"),
            "unexpected error: {after_shutdown}"
        );
        tauri_rt.shutdown_timeout(std::time::Duration::from_secs(2));
    }

    #[test]
    fn blocking_command_helper_runs_converted_command_and_maps_error_path() {
        let tauri_rt = tauri_like_runtime();
        let tmp = tempfile::tempdir().expect("tempdir");
        let data_dir = tmp.path().join("data");
        let cache_db_path = tmp.path().join("cache.db");
        let dest_dir = tmp.path().join("dest-library");
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        std::fs::create_dir_all(&dest_dir).expect("create dest dir");

        let app_db = Arc::new(
            AppDb::open(
                &data_dir.join("library.db"),
                &[
                    soulsync_core::core_migrations(),
                    soulsync_sync::sync_migrations(),
                ],
            )
            .expect("open file-backed app db"),
        );
        let library = LibraryState::new(
            data_dir,
            cache_db_path,
            Arc::clone(&app_db),
            Arc::new(soulsync_core::events::IgnoringObserver),
        )
        .expect("build library state");
        let fixture = command_fixture();

        // Converted command succeeds through `run_blocking_command`.
        tauri_rt
            .block_on(run_set_library_root(
                Arc::clone(&library),
                Arc::clone(&fixture.controller),
                dest_dir.to_string_lossy().into_owned(),
            ))
            .expect("set_library_root succeeds on valid directory");
        let cfg = library.get_root_config().expect("root config");
        assert!(cfg.dest_root.is_some());

        // Error path maps typed LibraryRootError through Display to String at the IPC boundary.
        let missing = tmp.path().join("does-not-exist-root");
        let err = tauri_rt
            .block_on(run_set_library_root(
                Arc::clone(&library),
                Arc::clone(&fixture.controller),
                missing.to_string_lossy().into_owned(),
            ))
            .expect_err("nonexistent library root must fail");
        assert!(
            !err.is_empty(),
            "converted command must surface a non-empty IPC error string"
        );
        assert!(
            err.to_lowercase().contains("exist")
                || err.to_lowercase().contains("folder")
                || err.to_lowercase().contains("directory"),
            "expected descriptive library root error, got: {err}"
        );

        tauri_rt.shutdown_timeout(std::time::Duration::from_secs(2));
    }

    #[test]
    fn engine_command_helper_runs_async_work_on_engine_runtime_and_maps_errors() {
        #[derive(Debug)]
        enum DemoError {
            InvalidInput(&'static str),
        }
        impl fmt::Display for DemoError {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                match self {
                    Self::InvalidInput(msg) => write!(f, "invalid demo input: {msg}"),
                }
            }
        }

        let tauri_rt = tauri_like_runtime();
        let engine_runtime = EngineRuntime::new().expect("build engine runtime");

        let worker_name = tauri_rt
            .block_on(run_engine_command(
                &engine_runtime,
                "demo_async task failed",
                async {
                    let name = std::thread::current()
                        .name()
                        .unwrap_or_default()
                        .to_string();
                    Ok::<_, DemoError>(name)
                },
            ))
            .expect("async engine command succeeds");
        assert_eq!(
            worker_name,
            soulsync_sync::runtime::DEFAULT_ENGINE_THREAD_NAME
        );

        let domain_err = tauri_rt
            .block_on(run_engine_command(
                &engine_runtime,
                "demo_async task failed",
                async { Err::<(), _>(DemoError::InvalidInput("empty query")) },
            ))
            .expect_err("domain error maps through Display");
        assert_eq!(domain_err, "invalid demo input: empty query");

        engine_runtime
            .shutdown_timeout(std::time::Duration::from_secs(2))
            .expect("shutdown engine runtime");
        let shutdown_err = tauri_rt
            .block_on(run_engine_command(
                &engine_runtime,
                "demo_async task failed",
                async { Ok::<_, DemoError>(()) },
            ))
            .expect_err("shut-down engine runtime returns labeled IPC error");
        assert!(
            shutdown_err.starts_with("demo_async task failed:"),
            "unexpected error: {shutdown_err}"
        );
        assert!(
            shutdown_err.contains("shut down"),
            "unexpected error: {shutdown_err}"
        );

        tauri_rt.shutdown_timeout(std::time::Duration::from_secs(2));
    }

    #[test]
    fn source_command_bodies_expose_expected_json_and_map_typed_errors() {
        let tauri_rt = tauri_like_runtime();
        let db = Arc::new(
            AppDb::open_in_memory(&[
                soulsync_core::core_migrations(),
                soulsync_sync::sync_migrations(),
            ])
            .expect("open in-memory app db with core + sync"),
        );
        let song_store = SongStore::new(Arc::clone(&db));
        let song_lifecycle = SongLifecycle::new(song_store.clone());
        let sources = Sources::new(Arc::clone(&db), song_store, song_lifecycle);
        let engine_runtime = Arc::new(EngineRuntime::new().expect("build engine runtime"));
        let status_store = Arc::new(EngineStatusStore::new_disabled(Arc::new(
            IgnoringEngineStatusObserver,
        )));
        let controller = Arc::new(SyncEngineController::new(
            EngineSettings::new(
                SettingsStore::new(Arc::clone(&db)),
                Arc::new(InMemorySecretStore::new()),
            ),
            Arc::clone(&status_store),
            StubSupervisor::new(status_store),
            Arc::clone(&engine_runtime),
        ));
        controller.set_built_in_engine(true).expect("switch on");

        // Initially empty.
        let initial = tauri_rt
            .block_on(run_list_sources(
                Arc::clone(&engine_runtime),
                sources.clone(),
            ))
            .expect("list empty sources");
        assert!(initial.is_empty());

        // Create textfile source via command body and verify wire JSON shape.
        let created = tauri_rt
            .block_on(run_create_source(
                Arc::clone(&controller),
                sources.clone(),
                CreateSourcePayload {
                    source_type: "textfile".to_string(),
                    name: "Late Night".to_string(),
                    playlist_url: None,
                    username: None,
                    list_type: None,
                    mode: Some("track".to_string()),
                    songs_text: Some("Four Tet - Baby\nBurial - Archangel\n".to_string()),
                },
            ))
            .expect("create textfile source");
        let created_json = serde_json::to_value(&created).expect("serialize created source");
        assert_eq!(created_json["type"], "textfile");
        assert_eq!(created_json["name"], "Late Night");
        assert_eq!(created_json["folder_name"], "Late Night");
        assert!(created_json.get("folder_key").is_none());
        assert_eq!(created_json["enabled"], true);
        assert_eq!(
            created_json["config"],
            serde_json::json!({ "mode": "track" })
        );
        assert_eq!(
            created_json["songs_text"],
            "Four Tet - Baby\nBurial - Archangel"
        );
        assert_eq!(created_json["metrics"]["total"], 2);
        let source_id = created.id.get();

        // get_source_songs via command body with filtering and sorting.
        let page = tauri_rt
            .block_on(run_get_source_songs(
                Arc::clone(&controller),
                sources.clone(),
                source_id,
                Some(SourceSongsQueryPayload {
                    q: Some("Burial".to_string()),
                    status: Some("new".to_string()),
                    sort: Some("artist".to_string()),
                    dir: Some("asc".to_string()),
                    page: Some(1),
                    per_page: Some(25),
                }),
            ))
            .expect("get_source_songs");
        let page_json = serde_json::to_value(&page).expect("serialize source songs page");
        assert_eq!(page_json["total"], 1);
        assert_eq!(page_json["songs"][0]["artist"], "Burial");
        assert_eq!(page_json["songs"][0]["title"], "Archangel");
        assert_eq!(page_json["source"]["id"], source_id);

        // update_source edits name and adds a third line while freezing folder_name.
        let updated = tauri_rt
            .block_on(run_update_source(
                Arc::clone(&controller),
                sources.clone(),
                source_id,
                UpdateSourcePayload {
                    name: Some("Late Night Renamed".to_string()),
                    enabled: Some(false),
                    songs_text: Some(
                        "Four Tet - Baby\nBurial - Archangel\nFloating Points - Birth4000\n"
                            .to_string(),
                    ),
                    ..Default::default()
                },
            ))
            .expect("update_source");
        assert_eq!(updated.name, "Late Night Renamed");
        assert_eq!(updated.folder_name.as_str(), "Late Night");
        assert!(!updated.enabled);
        assert_eq!(updated.metrics.expect("metrics").total, 3);

        // sync_source on demand is idempotent.
        let synced = tauri_rt
            .block_on(run_sync_source(
                Arc::clone(&controller),
                sources.clone(),
                source_id,
            ))
            .expect("sync_source");
        let synced_json = serde_json::to_value(synced).expect("serialize sync result");
        assert_eq!(
            synced_json,
            serde_json::json!({
                "source_id": source_id,
                "fetched": 3,
                "added": 0,
                "total_memberships": 3,
            })
        );

        // Without providers, a remote source sync maps ProvidersNotConfigured to an IPC string.
        let yt = tauri_rt
            .block_on(run_create_source(
                Arc::clone(&controller),
                sources.clone(),
                CreateSourcePayload {
                    source_type: "youtube".to_string(),
                    name: "YT Mix".to_string(),
                    playlist_url: Some("https://youtube.com/playlist?list=PL1".to_string()),
                    username: None,
                    list_type: None,
                    mode: None,
                    songs_text: None,
                },
            ))
            .expect("create youtube source");
        let yt_sync_err = tauri_rt
            .block_on(run_sync_source(
                Arc::clone(&controller),
                sources.clone(),
                yt.id.get(),
            ))
            .expect_err("syncing a youtube source without providers must fail");
        assert!(yt_sync_err.contains("youtube"));

        // Invalid boundary payloads convert cleanly to String errors.
        let bad_type = tauri_rt
            .block_on(run_create_source(
                Arc::clone(&controller),
                sources.clone(),
                CreateSourcePayload {
                    source_type: "bandcamp".to_string(),
                    name: "Bad".to_string(),
                    playlist_url: None,
                    username: None,
                    list_type: None,
                    mode: None,
                    songs_text: None,
                },
            ))
            .expect_err("unknown source type must fail");
        assert!(bad_type.contains("Unsupported source type"));

        let bad_id = tauri_rt
            .block_on(run_delete_source(
                Arc::clone(&engine_runtime),
                sources.clone(),
                0,
            ))
            .expect_err("zero source_id must fail");
        assert!(!bad_id.is_empty());

        let bad_status = tauri_rt
            .block_on(run_get_source_songs(
                Arc::clone(&controller),
                sources.clone(),
                source_id,
                Some(SourceSongsQueryPayload {
                    status: Some("not_a_real_status".to_string()),
                    ..Default::default()
                }),
            ))
            .expect_err("invalid status filter must fail");
        assert!(bad_status.contains("not_a_real_status"));

        // delete_source soft-deletes and removes from list_sources.
        tauri_rt
            .block_on(run_delete_source(
                Arc::clone(&engine_runtime),
                sources.clone(),
                source_id,
            ))
            .expect("delete_source");
        let remaining = tauri_rt
            .block_on(run_list_sources(
                Arc::clone(&engine_runtime),
                sources.clone(),
            ))
            .expect("list remaining sources");
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].id, yt.id);

        // Shut-down EngineRuntime returns labeled IPC error.
        engine_runtime
            .shutdown_timeout(std::time::Duration::from_secs(2))
            .expect("shutdown engine runtime");
        let shutdown_err = tauri_rt
            .block_on(run_list_sources(Arc::clone(&engine_runtime), sources))
            .expect_err("list_sources after runtime shutdown must fail");
        assert!(shutdown_err.starts_with("list_sources task failed:"));

        tauri_rt.shutdown_timeout(std::time::Duration::from_secs(2));
    }

    #[test]
    fn manual_search_command_bodies_return_unavailable_when_slskd_client_absent_and_validate_inputs(
    ) {
        let tauri_rt = tauri_like_runtime();
        let db = Arc::new(
            AppDb::open_in_memory(&[
                soulsync_core::core_migrations(),
                soulsync_sync::sync_migrations(),
            ])
            .expect("open in-memory app db with core + sync"),
        );
        let settings = SettingsStore::new(Arc::clone(&db));
        let secrets = Arc::new(InMemorySecretStore::new());
        let engine_settings = EngineSettings::new(settings, secrets);
        let status_store = Arc::new(EngineStatusStore::new_disabled(Arc::new(
            IgnoringEngineStatusObserver,
        )));
        let supervisor = StubSupervisor::new(Arc::clone(&status_store));
        let engine_runtime = Arc::new(EngineRuntime::new().expect("build engine runtime"));
        let controller = Arc::new(SyncEngineController::new(
            engine_settings,
            status_store,
            Arc::clone(&supervisor),
            Arc::clone(&engine_runtime),
        ));
        let song_store = SongStore::new(Arc::clone(&db));
        let song_lifecycle = SongLifecycle::new(song_store.clone());
        let sources = Sources::new(Arc::clone(&db), song_store.clone(), song_lifecycle.clone());
        let manual_search = ManualSearchService::new(song_store, song_lifecycle);

        // Seed a real song in AppDb so every command call exercises the slskd availability gate,
        // never failing early on missing song metadata. Creating a source needs the switch on.
        controller
            .set_built_in_engine(true)
            .expect("switch on to seed");
        let created = tauri_rt
            .block_on(run_create_source(
                Arc::clone(&controller),
                sources.clone(),
                CreateSourcePayload {
                    source_type: "textfile".to_string(),
                    name: "Manual Search Seed".to_string(),
                    playlist_url: None,
                    username: None,
                    list_type: None,
                    mode: Some("track".to_string()),
                    songs_text: Some("Four Tet - Baby\n".to_string()),
                },
            ))
            .expect("seed textfile source");
        let seeded_page = tauri_rt
            .block_on(run_get_source_songs(
                Arc::clone(&controller),
                sources.clone(),
                created.id.get(),
                None,
            ))
            .expect("read seeded song");
        let song_id = seeded_page.songs[0].song_id.as_str().to_string();
        controller
            .set_built_in_engine(false)
            .expect("switch off after seeding");
        // get_source_songs has its own switch check, like every other engine command.
        let songs_off = tauri_rt
            .block_on(run_get_source_songs(
                Arc::clone(&controller),
                sources,
                created.id.get(),
                None,
            ))
            .expect_err("get_source_songs refuses while the switch is off");
        assert!(
            songs_off.contains("built-in sync engine is turned off"),
            "unexpected error: {songs_off}"
        );

        // 1. Engine disabled -> all 4 commands return plain-words unavailable error (never empty list).
        let search_off = tauri_rt
            .block_on(run_manual_search_song(
                Arc::clone(&controller),
                manual_search.clone(),
                song_id.clone(),
                None,
            ))
            .expect_err("manual_search_song must fail when engine disabled");
        assert!(
            search_off.starts_with("slskd is unavailable:"),
            "unexpected error: {search_off}"
        );
        assert!(
            search_off.contains("built-in sync engine is turned off"),
            "unexpected error: {search_off}"
        );

        let browse_off = tauri_rt
            .block_on(run_browse_peer_folder(
                Arc::clone(&controller),
                manual_search.clone(),
                song_id.clone(),
                "peer_one".to_string(),
                r"@@share\Four Tet".to_string(),
            ))
            .expect_err("browse_peer_folder must fail when engine disabled");
        assert!(browse_off.starts_with("slskd is unavailable:"));

        let enqueue_file_off = tauri_rt
            .block_on(run_enqueue_search_result(
                Arc::clone(&controller),
                manual_search.clone(),
                song_id.clone(),
                EnqueueSearchResultPayload {
                    username: "peer_one".to_string(),
                    filename: r"@@share\Four Tet\Baby.flac".to_string(),
                    size: 25_000_000,
                },
            ))
            .expect_err("enqueue_search_result must fail when engine disabled");
        assert!(enqueue_file_off.starts_with("slskd is unavailable:"));

        let enqueue_folder_off = tauri_rt
            .block_on(run_enqueue_peer_folder(
                Arc::clone(&controller),
                manual_search.clone(),
                song_id.clone(),
                EnqueuePeerFolderPayload {
                    username: "peer_one".to_string(),
                    files: vec![EnqueuePeerFolderFilePayload {
                        filename: r"@@share\Four Tet\Baby.flac".to_string(),
                        size: 25_000_000,
                    }],
                },
            ))
            .expect_err("enqueue_peer_folder must fail when engine disabled");
        assert!(enqueue_folder_off.starts_with("slskd is unavailable:"));

        // 2. Engine enabled, supervisor refused (another slskd running) -> unavailable error explains why.
        supervisor.set_next_state(SlskdHelperState::Refused {
            reason: EngineError::OtherSlskdRunning { detail: None },
        });
        tauri_rt
            .block_on(run_set_built_in_engine(Arc::clone(&controller), true))
            .expect("enable engine into refused state");
        let search_refused = tauri_rt
            .block_on(run_manual_search_song(
                Arc::clone(&controller),
                manual_search.clone(),
                song_id.clone(),
                Some("Four Tet Baby FLAC".to_string()),
            ))
            .expect_err("manual_search_song must fail when helper refused");
        assert!(
            search_refused.starts_with("slskd is unavailable:"),
            "unexpected error: {search_refused}"
        );
        assert!(
            search_refused.contains("Another slskd process is already running"),
            "unexpected error: {search_refused}"
        );

        // 3. Engine enabled, helper connecting (not logged in) -> unavailable error.
        supervisor.set_next_state(SlskdHelperState::Connecting);
        tauri_rt
            .block_on(run_set_built_in_engine(Arc::clone(&controller), false))
            .expect("disable engine");
        tauri_rt
            .block_on(run_set_built_in_engine(Arc::clone(&controller), true))
            .expect("enable engine into connecting state");
        let search_connecting = tauri_rt
            .block_on(run_manual_search_song(
                Arc::clone(&controller),
                manual_search.clone(),
                song_id.clone(),
                None,
            ))
            .expect_err("manual_search_song must fail when helper is not logged in");
        assert!(
            search_connecting.starts_with("slskd is unavailable:"),
            "unexpected error: {search_connecting}"
        );
        assert!(
            search_connecting.contains("connecting"),
            "unexpected error: {search_connecting}"
        );

        // 4. Boundary validation rejects malformed inputs before touching slskd.
        let empty_song = tauri_rt
            .block_on(run_manual_search_song(
                Arc::clone(&controller),
                manual_search.clone(),
                "   ".to_string(),
                None,
            ))
            .expect_err("blank song_id must fail validation");
        assert!(empty_song.contains("song ID"), "unexpected: {empty_song}");

        let empty_dir = tauri_rt
            .block_on(run_browse_peer_folder(
                Arc::clone(&controller),
                manual_search.clone(),
                song_id.clone(),
                "peer_one".to_string(),
                "   ".to_string(),
            ))
            .expect_err("blank directory must fail validation");
        assert!(empty_dir.contains("directory"), "unexpected: {empty_dir}");

        let zero_size = tauri_rt
            .block_on(run_enqueue_search_result(
                Arc::clone(&controller),
                manual_search.clone(),
                song_id.clone(),
                EnqueueSearchResultPayload {
                    username: "peer_one".to_string(),
                    filename: r"@@share\Four Tet\Baby.flac".to_string(),
                    size: 0,
                },
            ))
            .expect_err("zero-byte file enqueue must fail validation");
        assert!(zero_size.contains("size"), "unexpected: {zero_size}");

        let empty_files = tauri_rt
            .block_on(run_enqueue_peer_folder(
                Arc::clone(&controller),
                manual_search.clone(),
                song_id.clone(),
                EnqueuePeerFolderPayload {
                    username: "peer_one".to_string(),
                    files: vec![],
                },
            ))
            .expect_err("empty files folder enqueue must fail validation");
        assert!(
            empty_files.contains("files list"),
            "unexpected: {empty_files}"
        );

        // 5. Shut-down EngineRuntime returns labeled IPC error.
        engine_runtime
            .shutdown_timeout(std::time::Duration::from_secs(2))
            .expect("shutdown engine runtime");
        let after_shutdown = tauri_rt
            .block_on(run_manual_search_song(
                Arc::clone(&controller),
                manual_search,
                song_id,
                None,
            ))
            .expect_err("manual_search_song after runtime shutdown must fail");
        assert!(
            after_shutdown.starts_with("manual_search_song task failed:"),
            "unexpected: {after_shutdown}"
        );
        assert!(
            after_shutdown.contains("shut down"),
            "unexpected: {after_shutdown}"
        );

        tauri_rt.shutdown_timeout(std::time::Duration::from_secs(2));
    }

    // ---- Phase 4 commands ----

    use soulsync_sync::discogs::{
        DiscogsArtist, DiscogsBasicInformation, DiscogsPagination, DiscogsReleaseDetails,
        DiscogsReleaseItem, DiscogsReleasePage, DiscogsReleaseTrackEntry, FakeDiscogsClient,
    };
    use soulsync_sync::sources::{
        DiscogsSource, FakeOEmbedClient, OEmbedMetadata, OEmbedProvider, SourceProviders,
        SpotifySource, YoutubeSource,
    };
    use soulsync_sync::spotify::{
        FakeSpotifyClient, FakeSpotifyTokenEndpoint, SpotifyAuthConfig, SpotifyError,
        SpotifyPlaylistId, SpotifyTokenResponse, SpotifyTrack,
    };
    use soulsync_sync::title_parser::{FakeAnthropicClient, ParsedTitle, TitleParser};
    use soulsync_sync::yt_dlp::{FakeYtDlpRunner, FlatPlaylistEntry};

    const TEST_ANTHROPIC_KEY: &str = "sk-ant-test-key-7f3a91";
    const TEST_DISCOGS_TOKEN: &str = "discogs-test-token-5c2e";
    const TEST_SPOTIFY_CLIENT_ID: &str = "0123456789abcdef0123456789abcdef";
    const TEST_SPOTIFY_CLIENT_SECRET: &str = "spotify-test-secret-9b1d";
    const TEST_SPOTIFY_REFRESH_TOKEN: &str = "spotify-test-refresh-44aa";
    const TEST_SPOTIFY_CODE: &str = "spotify-test-code-8e8e";
    const TEST_SPOTIFY_ACCESS_TOKEN: &str = "spotify-test-access-31cd";
    const SPOTIFY_PLAYLIST_URL: &str = "https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M";
    const YOUTUBE_PLAYLIST_URL: &str = "https://www.youtube.com/playlist?list=PLtest";

    const ALL_TEST_SECRETS: [&str; 7] = [
        TEST_ANTHROPIC_KEY,
        TEST_DISCOGS_TOKEN,
        TEST_SPOTIFY_CLIENT_ID,
        TEST_SPOTIFY_CLIENT_SECRET,
        TEST_SPOTIFY_REFRESH_TOKEN,
        TEST_SPOTIFY_CODE,
        TEST_SPOTIFY_ACCESS_TOKEN,
    ];

    fn assert_no_test_secret(text: &str) {
        for secret in ALL_TEST_SECRETS {
            assert!(!text.contains(secret), "secret leaked into {text:?}");
        }
    }

    struct ProviderFixture {
        engine_settings: EngineSettings,
        supervisor: Arc<StubSupervisor>,
        controller: Arc<SyncEngineController<Arc<StubSupervisor>>>,
        engine_runtime: Arc<EngineRuntime>,
        sources: Sources,
        probe: SourceProbe,
        tracklists: DiscogsTracklistService,
        yt_dlp: Arc<FakeYtDlpRunner>,
        anthropic: Arc<FakeAnthropicClient>,
        discogs: Arc<FakeDiscogsClient>,
        spotify: Arc<FakeSpotifyClient>,
        oembed: Arc<FakeOEmbedClient>,
    }

    fn provider_fixture() -> ProviderFixture {
        let db = Arc::new(
            AppDb::open_in_memory(&[
                soulsync_core::core_migrations(),
                soulsync_sync::sync_migrations(),
            ])
            .expect("open in-memory app db with core + sync"),
        );
        let engine_settings = EngineSettings::new(
            SettingsStore::new(Arc::clone(&db)),
            Arc::new(InMemorySecretStore::new()),
        );
        let status_store = Arc::new(EngineStatusStore::new_disabled(Arc::new(
            IgnoringEngineStatusObserver,
        )));
        let engine_runtime = Arc::new(EngineRuntime::new().expect("build engine runtime"));
        let supervisor = StubSupervisor::new(Arc::clone(&status_store));
        let controller = Arc::new(SyncEngineController::new(
            engine_settings.clone(),
            status_store,
            Arc::clone(&supervisor),
            Arc::clone(&engine_runtime),
        ));
        controller
            .set_built_in_engine(true)
            .expect("Phase 4 commands run with the switch on");

        let yt_dlp = Arc::new(FakeYtDlpRunner::new());
        let anthropic = Arc::new(FakeAnthropicClient::new());
        let discogs = Arc::new(FakeDiscogsClient::new());
        let spotify = Arc::new(FakeSpotifyClient::new());
        let oembed = Arc::new(FakeOEmbedClient::new());
        let title_parser = TitleParser::new(engine_settings.clone(), anthropic.clone());
        let song_store = SongStore::new(Arc::clone(&db));
        let sources = Sources::with_providers(
            Arc::clone(&db),
            song_store.clone(),
            SongLifecycle::new(song_store.clone()),
            SourceProviders {
                youtube: YoutubeSource::new(yt_dlp.clone(), title_parser.clone(), oembed.clone()),
                discogs: DiscogsSource::new(engine_settings.clone(), discogs.clone()),
                spotify: SpotifySource::new(engine_settings.clone(), spotify.clone()),
                title_parser,
            },
        );
        let tracklists =
            DiscogsTracklistService::new(song_store, engine_settings.clone(), discogs.clone());
        let probe = SourceProbe::new(oembed.clone());
        ProviderFixture {
            engine_settings,
            supervisor,
            controller,
            engine_runtime,
            sources,
            probe,
            tracklists,
            yt_dlp,
            anthropic,
            discogs,
            spotify,
            oembed,
        }
    }

    fn remote_payload(source_type: &str, name: &str) -> CreateSourcePayload {
        CreateSourcePayload {
            source_type: source_type.to_string(),
            name: name.to_string(),
            playlist_url: None,
            username: None,
            list_type: None,
            mode: None,
            songs_text: None,
        }
    }

    #[test]
    fn source_commands_use_the_async_sources_path_with_the_title_parser_and_every_provider() {
        let tauri_rt = tauri_like_runtime();
        let f = provider_fixture();
        f.engine_settings
            .set_anthropic_api_key(Some(TEST_ANTHROPIC_KEY))
            .expect("store anthropic key");
        f.anthropic
            .set_default_response(Some(ParsedTitle::normalized("Burial", "Archangel", None)))
            .expect("program anthropic fake");

        // A text file line without " - " goes through TitleParser on create (finding S5).
        let created = tauri_rt
            .block_on(run_create_source(
                Arc::clone(&f.controller),
                f.sources.clone(),
                CreateSourcePayload {
                    mode: Some("track".to_string()),
                    songs_text: Some("Burial Archangel\nFour Tet - Baby\n".to_string()),
                    ..remote_payload("textfile", "Parsed")
                },
            ))
            .expect("create textfile source");
        assert_eq!(created.metrics.expect("metrics").total, 2);
        assert_eq!(f.anthropic.call_count().expect("call count"), 1);
        let page = tauri_rt
            .block_on(run_get_source_songs(
                Arc::clone(&f.controller),
                f.sources.clone(),
                created.id.get(),
                Some(SourceSongsQueryPayload {
                    q: Some("Archangel".to_string()),
                    ..Default::default()
                }),
            ))
            .expect("source songs");
        assert_eq!(page.songs[0].artist, "Burial");

        // Editing the text runs the parser again for the new line only.
        tauri_rt
            .block_on(run_update_source(
                Arc::clone(&f.controller),
                f.sources.clone(),
                created.id.get(),
                UpdateSourcePayload {
                    songs_text: Some(
                        "Burial Archangel\nFour Tet - Baby\nBurial Untrue\n".to_string(),
                    ),
                    ..Default::default()
                },
            ))
            .expect("update textfile source");
        assert_eq!(f.anthropic.call_count().expect("call count"), 2);

        // YouTube: saved without a fetch, then synced on demand through yt-dlp.
        f.yt_dlp
            .set_default_entries(vec![FlatPlaylistEntry::new(
                "dQw4w9WgXcQ",
                Some("Four Tet - Lush".to_string()),
            )])
            .expect("program yt-dlp fake");
        let yt = tauri_rt
            .block_on(run_create_source(
                Arc::clone(&f.controller),
                f.sources.clone(),
                CreateSourcePayload {
                    playlist_url: Some(YOUTUBE_PLAYLIST_URL.to_string()),
                    ..remote_payload("youtube", "YT")
                },
            ))
            .expect("create youtube source");
        assert!(f.yt_dlp.recorded_urls().expect("urls").is_empty());
        let yt_sync = tauri_rt
            .block_on(run_sync_source(
                Arc::clone(&f.controller),
                f.sources.clone(),
                yt.id.get(),
            ))
            .expect("sync youtube source");
        assert_eq!((yt_sync.fetched, yt_sync.added), (1, 1));

        // Discogs without a token: the typed error reaches the page as text.
        let dc = tauri_rt
            .block_on(run_create_source(
                Arc::clone(&f.controller),
                f.sources.clone(),
                CreateSourcePayload {
                    username: Some("digger".to_string()),
                    ..remote_payload("discogs", "DC")
                },
            ))
            .expect("create discogs source");
        let dc_err = tauri_rt
            .block_on(run_sync_source(
                Arc::clone(&f.controller),
                f.sources.clone(),
                dc.id.get(),
            ))
            .expect_err("discogs sync without a token fails");
        assert!(dc_err.to_lowercase().contains("discogs"), "{dc_err}");

        // Spotify: a rotated refresh token that failed to save is shown, never swallowed.
        f.engine_settings
            .set_spotify_app_credentials(
                Some(TEST_SPOTIFY_CLIENT_ID),
                Some(TEST_SPOTIFY_CLIENT_SECRET),
            )
            .expect("store spotify app credentials");
        f.engine_settings
            .set_spotify_refresh_token(TEST_SPOTIFY_REFRESH_TOKEN)
            .expect("store refresh token");
        f.spotify
            .set_error(Some(SpotifyError::RotatedRefreshTokenNotSaved {
                detail: "secret store I/O failed".to_string(),
            }))
            .expect("program spotify fake");
        let sp = tauri_rt
            .block_on(run_create_source(
                Arc::clone(&f.controller),
                f.sources.clone(),
                CreateSourcePayload {
                    playlist_url: Some(SPOTIFY_PLAYLIST_URL.to_string()),
                    ..remote_payload("spotify", "SP")
                },
            ))
            .expect("create spotify source");
        let sp_err = tauri_rt
            .block_on(run_sync_source(
                Arc::clone(&f.controller),
                f.sources.clone(),
                sp.id.get(),
            ))
            .expect_err("spotify sync surfaces the unsaved rotated token");
        assert!(sp_err.contains("could not be saved"), "{sp_err}");
        assert_no_test_secret(&sp_err);

        f.spotify.set_error(None).expect("clear spotify error");
        f.spotify
            .set_playlist_tracks(
                SpotifyPlaylistId::new("37i9dQZF1DXcBWIGoYBM5M").expect("playlist id"),
                vec![SpotifyTrack {
                    id: "4uLU6hMCjMI75M1A2tKUQC".to_string(),
                    name: "Archangel".to_string(),
                    artists: vec!["Burial".to_string()],
                }],
            )
            .expect("program spotify tracks");
        let sp_sync = tauri_rt
            .block_on(run_sync_source(
                Arc::clone(&f.controller),
                f.sources.clone(),
                sp.id.get(),
            ))
            .expect("spotify sync");
        assert_eq!(sp_sync.added, 1);

        let _ = f.engine_runtime.shutdown_timeout(Duration::from_secs(2));
        tauri_rt.shutdown_timeout(Duration::from_secs(2));
    }

    #[test]
    fn probe_source_returns_the_page_shape_and_reports_provider_failures_as_error_text() {
        let tauri_rt = tauri_like_runtime();
        let f = provider_fixture();
        f.oembed
            .set_response(
                OEmbedProvider::Youtube,
                YOUTUBE_PLAYLIST_URL,
                Ok(OEmbedMetadata {
                    title: Some("Late Night".to_string()),
                    author_name: None,
                }),
            )
            .expect("program oembed fake");
        let probe = |payload: ProbeSourcePayload| {
            tauri_rt.block_on(run_probe_source(
                Arc::clone(&f.controller),
                f.probe.clone(),
                payload,
            ))
        };
        let payload = |source_type: &str| ProbeSourcePayload {
            source_type: source_type.to_string(),
            playlist_url: None,
            username: None,
            list_type: None,
        };

        let found = probe(ProbeSourcePayload {
            playlist_url: Some(YOUTUBE_PLAYLIST_URL.to_string()),
            ..payload("youtube")
        })
        .expect("youtube probe");
        assert_eq!(
            serde_json::to_value(&found).expect("serialize"),
            serde_json::json!({ "name": "Late Night", "title": "Late Night" })
        );

        // The Discogs list type defaults to "collection" and needs no request.
        let discogs = probe(ProbeSourcePayload {
            username: Some("digger".to_string()),
            ..payload("discogs")
        })
        .expect("discogs probe");
        assert_eq!(discogs.name, "Discogs digger (collection)");

        // A provider failure is a result with `error`, as the dashboard returns it.
        f.oembed
            .set_error(Some(ProbeError::Transport(
                "connection refused".to_string(),
            )))
            .expect("program oembed failure");
        let failed = probe(ProbeSourcePayload {
            playlist_url: Some(SPOTIFY_PLAYLIST_URL.to_string()),
            ..payload("spotify")
        })
        .expect("a network failure is not a command error");
        let failed_json = serde_json::to_value(&failed).expect("serialize");
        assert_eq!(failed_json["name"], "");
        assert_eq!(failed_json["title"], "");
        assert!(failed_json["error"].as_str().is_some_and(|e| !e.is_empty()));
        assert!(failed_json.get("track_count").is_none());

        // Invalid input is a command error.
        let text = probe(payload("textfile")).expect_err("text file probe is refused");
        assert!(!text.is_empty());
        let unknown = probe(payload("bandcamp")).expect_err("unknown type is refused");
        assert!(unknown.contains("bandcamp"), "{unknown}");
        let blank = probe(payload("youtube")).expect_err("blank URL is refused");
        assert!(!blank.is_empty());
        let bad_list = probe(ProbeSourcePayload {
            username: Some("digger".to_string()),
            list_type: Some("favourites".to_string()),
            ..payload("discogs")
        })
        .expect_err("unknown list type is refused");
        assert!(!bad_list.is_empty());

        let _ = f.engine_runtime.shutdown_timeout(Duration::from_secs(2));
        tauri_rt.shutdown_timeout(Duration::from_secs(2));
    }

    #[test]
    fn get_song_tracklist_fetches_once_then_serves_the_cache_and_never_returns_the_token() {
        let tauri_rt = tauri_like_runtime();
        let f = provider_fixture();
        f.engine_settings
            .set_discogs_token(Some(TEST_DISCOGS_TOKEN))
            .expect("store discogs token");
        f.discogs
            .set_collection_page(
                "digger",
                1,
                DiscogsReleasePage {
                    pagination: DiscogsPagination {
                        page: 1,
                        pages: 1,
                        per_page: 100,
                        items: 1,
                    },
                    items: vec![DiscogsReleaseItem {
                        id: Some(101),
                        status: None,
                        unavailable: None,
                        locked: None,
                        basic_information: Some(DiscogsBasicInformation {
                            id: Some(101),
                            title: Some("Untrue".to_string()),
                            artists: vec![DiscogsArtist {
                                name: "Burial".to_string(),
                            }],
                            ..Default::default()
                        }),
                    }],
                    malformed_items: 0,
                },
            )
            .expect("program collection");
        f.discogs
            .set_release(
                "101",
                DiscogsReleaseDetails {
                    id: 101,
                    title: "Untrue".to_string(),
                    tracklist: vec![
                        DiscogsReleaseTrackEntry {
                            position: "".to_string(),
                            title: "Side A".to_string(),
                            duration: "".to_string(),
                            track_type: Some("heading".to_string()),
                        },
                        DiscogsReleaseTrackEntry {
                            position: "A1".to_string(),
                            title: "Archangel".to_string(),
                            duration: "3:58".to_string(),
                            track_type: Some("track".to_string()),
                        },
                    ],
                },
            )
            .expect("program release");
        let dc = tauri_rt
            .block_on(run_create_source(
                Arc::clone(&f.controller),
                f.sources.clone(),
                CreateSourcePayload {
                    username: Some("digger".to_string()),
                    ..remote_payload("discogs", "DC")
                },
            ))
            .expect("create discogs source");
        tauri_rt
            .block_on(run_sync_source(
                Arc::clone(&f.controller),
                f.sources.clone(),
                dc.id.get(),
            ))
            .expect("sync discogs source");

        for _ in 0..2 {
            let tracklist = tauri_rt
                .block_on(run_get_song_tracklist(
                    Arc::clone(&f.controller),
                    f.tracklists.clone(),
                    "dc:101".to_string(),
                ))
                .expect("tracklist");
            let json = serde_json::to_value(&tracklist).expect("serialize");
            assert_eq!(
                json,
                serde_json::json!({
                    "artist": "Burial",
                    "tracks": [{ "position": "A1", "title": "Archangel", "duration": "3:58" }],
                })
            );
            assert_no_test_secret(&json.to_string());
        }
        assert_eq!(f.discogs.release_call_count().expect("release calls"), 1);

        let blank = tauri_rt
            .block_on(run_get_song_tracklist(
                Arc::clone(&f.controller),
                f.tracklists.clone(),
                "  ".to_string(),
            ))
            .expect_err("blank song id is refused");
        assert!(!blank.is_empty());

        let _ = f.engine_runtime.shutdown_timeout(Duration::from_secs(2));
        tauri_rt.shutdown_timeout(Duration::from_secs(2));
    }

    #[test]
    fn provider_credential_commands_return_only_booleans_and_errors_hold_no_secret() {
        let tauri_rt = tauri_like_runtime();
        let f = provider_fixture();
        let controller = Arc::clone(&f.controller);

        let empty = tauri_rt
            .block_on(run_get_provider_credentials_status(Arc::clone(&controller)))
            .expect("status");
        assert_eq!(
            serde_json::to_value(&empty).expect("serialize"),
            serde_json::json!({
                "anthropic_configured": false,
                "discogs_configured": false,
                "spotify_client_id_configured": false,
                "spotify_client_secret_configured": false,
                "spotify_connected": false,
            })
        );

        let responses = vec![
            tauri_rt
                .block_on(run_set_anthropic_api_key(
                    Arc::clone(&controller),
                    Some(TEST_ANTHROPIC_KEY.to_string()),
                ))
                .expect("set anthropic key"),
            tauri_rt
                .block_on(run_set_discogs_token(
                    Arc::clone(&controller),
                    Some(TEST_DISCOGS_TOKEN.to_string()),
                ))
                .expect("set discogs token"),
            tauri_rt
                .block_on(run_set_spotify_app_credentials(
                    Arc::clone(&controller),
                    Some(TEST_SPOTIFY_CLIENT_ID.to_string()),
                    Some(TEST_SPOTIFY_CLIENT_SECRET.to_string()),
                ))
                .expect("set spotify app credentials"),
        ];
        let configured = responses.last().cloned().expect("last status");
        assert!(configured.anthropic_configured);
        assert!(configured.discogs_configured);
        assert!(configured.spotify_client_id_configured);
        assert!(configured.spotify_client_secret_configured);
        assert!(!configured.spotify_connected);
        for status in &responses {
            assert_no_test_secret(&serde_json::to_string(status).expect("serialize"));
        }

        // Invalid input: the error names the problem and never echoes what was typed.
        let one_sided = tauri_rt
            .block_on(run_set_spotify_app_credentials(
                Arc::clone(&controller),
                None,
                Some(TEST_SPOTIFY_CLIENT_SECRET.to_string()),
            ))
            .expect_err("a client secret without an ID is refused");
        assert_no_test_secret(&one_sided);
        let bad_key = format!("{TEST_ANTHROPIC_KEY}\nX-Injected: 1");
        let header_err = tauri_rt
            .block_on(run_set_anthropic_api_key(
                Arc::clone(&controller),
                Some(bad_key),
            ))
            .expect_err("a key with a line break is refused");
        assert_no_test_secret(&header_err);

        // Clearing works and leaves the other keys in place.
        let cleared = tauri_rt
            .block_on(run_set_discogs_token(Arc::clone(&controller), None))
            .expect("clear discogs token");
        assert!(!cleared.discogs_configured);
        assert!(cleared.anthropic_configured);
        let cleared = tauri_rt
            .block_on(run_set_spotify_app_credentials(
                Arc::clone(&controller),
                None,
                None,
            ))
            .expect("clear spotify app credentials");
        assert!(!cleared.spotify_client_id_configured);

        let _ = f.engine_runtime.shutdown_timeout(Duration::from_secs(2));
        tauri_rt.shutdown_timeout(Duration::from_secs(2));
    }

    /// The sign-in listener binds the fixed address in its config, as it binds 8888 in the app,
    /// so it cannot take a pre-bound listener or port 0.
    fn free_loopback_port() -> u16 {
        soulsync_test_support::fixed_loopback_test_port()
    }

    fn spotify_auth_for_test(
        f: &ProviderFixture,
        port: u16,
    ) -> (Arc<SpotifyAuth>, Arc<FakeSpotifyTokenEndpoint>) {
        let endpoint = Arc::new(FakeSpotifyTokenEndpoint::new());
        let auth = Arc::new(SpotifyAuth::with_config(
            f.engine_settings.clone(),
            endpoint.clone(),
            SpotifyAuthConfig {
                redirect_uri: format!("http://127.0.0.1:{port}/callback"),
                loopback_bind_addr: format!("127.0.0.1:{port}"),
                ..SpotifyAuthConfig::default()
            },
        ));
        (auth, endpoint)
    }

    fn exchange_response() -> Result<SpotifyTokenResponse, SpotifyError> {
        Ok(SpotifyTokenResponse {
            access_token: SecretValue::new(TEST_SPOTIFY_ACCESS_TOKEN).expect("access token"),
            token_type: "Bearer".to_string(),
            scope: None,
            expires_in_secs: 3600,
            refresh_token: Some(SecretValue::new(TEST_SPOTIFY_REFRESH_TOKEN).expect("refresh")),
        })
    }

    fn state_of(url: &str) -> String {
        url.split(['?', '&'])
            .find_map(|pair| pair.strip_prefix("state="))
            .expect("authorize URL carries a state")
            .to_string()
    }

    fn send_loopback_callback(port: u16, query: &str) -> String {
        use std::io::{Read, Write};
        let mut stream =
            std::net::TcpStream::connect(("127.0.0.1", port)).expect("connect to loopback");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("read timeout");
        write!(
            stream,
            "GET /callback?{query} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
        )
        .expect("send callback");
        let mut reply = String::new();
        let _ = stream.read_to_string(&mut reply);
        reply
    }

    fn wait_for_port_closed(port: u16) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            assert!(
                std::time::Instant::now() < deadline,
                "loopback listener on {port} stayed open"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn start_spotify_auth_opens_the_browser_returns_no_secret_and_closes_after_one_callback() {
        let tauri_rt = tauri_like_runtime();
        let f = provider_fixture();
        f.engine_settings
            .set_spotify_app_credentials(
                Some(TEST_SPOTIFY_CLIENT_ID),
                Some(TEST_SPOTIFY_CLIENT_SECRET),
            )
            .expect("store spotify app credentials");
        let port = free_loopback_port();
        let (auth, endpoint) = spotify_auth_for_test(&f, port);
        endpoint
            .push_exchange_response(exchange_response())
            .expect("queue exchange");

        let opened = Arc::new(Mutex::new(Vec::<String>::new()));
        let opened_by_shell = Arc::clone(&opened);
        let started = tauri_rt
            .block_on(run_start_spotify_auth(
                Arc::clone(&f.controller),
                Arc::clone(&auth),
                Duration::from_secs(30),
                move |url| {
                    opened_by_shell
                        .lock()
                        .expect("opened lock")
                        .push(url.to_string());
                    Ok(())
                },
            ))
            .expect("start spotify auth");
        let json = serde_json::to_value(&started).expect("serialize");
        assert_eq!(
            json,
            serde_json::json!({
                "redirect_uri": format!("http://127.0.0.1:{port}/callback"),
                "loopback_listening": true,
            })
        );
        let opened_urls = opened.lock().expect("opened lock").clone();
        assert_eq!(opened_urls.len(), 1, "the shell opens the browser once");
        let state = state_of(&opened_urls[0]);
        assert!(
            !json.to_string().contains(&state),
            "the page never sees the state"
        );
        assert_no_test_secret(&json.to_string());

        let reply =
            send_loopback_callback(port, &format!("code={TEST_SPOTIFY_CODE}&state={state}"));
        assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
        assert_no_test_secret(&reply);
        wait_for_port_closed(port);

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let status = tauri_rt
                .block_on(run_get_provider_credentials_status(Arc::clone(
                    &f.controller,
                )))
                .expect("status");
            if status.spotify_connected {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "sign-in never completed"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(endpoint.exchange_call_count().expect("exchange calls"), 1);

        let disconnected = tauri_rt
            .block_on(run_disconnect_spotify(
                Arc::clone(&f.engine_runtime),
                Arc::clone(&auth),
            ))
            .expect("disconnect");
        assert!(!disconnected.spotify_connected);
        assert!(disconnected.spotify_client_id_configured);

        let _ = f.engine_runtime.shutdown_timeout(Duration::from_secs(2));
        tauri_rt.shutdown_timeout(Duration::from_secs(2));
    }

    #[test]
    fn spotify_paste_fallback_second_click_cancel_and_browser_failure_follow_the_pending_rule() {
        let tauri_rt = tauri_like_runtime();
        let f = provider_fixture();
        let port = free_loopback_port();
        let (auth, endpoint) = spotify_auth_for_test(&f, port);
        let start = |open: &dyn Fn(&str) -> Result<(), String>| {
            tauri_rt.block_on(run_start_spotify_auth(
                Arc::clone(&f.controller),
                Arc::clone(&auth),
                Duration::from_secs(30),
                |url| open(url),
            ))
        };
        let complete = |url: String| {
            tauri_rt.block_on(run_complete_spotify_auth_url(
                Arc::clone(&f.controller),
                Arc::clone(&auth),
                url,
            ))
        };

        // No app credentials: a typed error, no browser.
        let opened = Mutex::new(0usize);
        let missing = start(&|_| {
            *opened.lock().expect("opened lock") += 1;
            Ok(())
        })
        .expect_err("no app credentials");
        assert!(missing.contains("Client ID"), "{missing}");
        assert_eq!(*opened.lock().expect("opened lock"), 0);

        f.engine_settings
            .set_spotify_app_credentials(
                Some(TEST_SPOTIFY_CLIENT_ID),
                Some(TEST_SPOTIFY_CLIENT_SECRET),
            )
            .expect("store spotify app credentials");

        // Paste with nothing pending: refused before any token request.
        let none_pending = complete(format!(
            "http://127.0.0.1:{port}/callback?code={TEST_SPOTIFY_CODE}&state=abc"
        ))
        .expect_err("nothing pending");
        assert_no_test_secret(&none_pending.message);

        // Second click: the first state stops working and its listener closes.
        let first_url = Mutex::new(String::new());
        start(&|url| {
            *first_url.lock().expect("url lock") = url.to_string();
            Ok(())
        })
        .expect("first start");
        let second_url = Mutex::new(String::new());
        start(&|url| {
            *second_url.lock().expect("url lock") = url.to_string();
            Ok(())
        })
        .expect("second start");
        let first_state = state_of(&first_url.lock().expect("url lock"));
        let second_state = state_of(&second_url.lock().expect("url lock"));
        assert_ne!(first_state, second_state);
        let stale = complete(format!(
            "http://127.0.0.1:{port}/callback?code={TEST_SPOTIFY_CODE}&state={first_state}"
        ))
        .expect_err("the first state is invalid after a second click");
        assert_no_test_secret(&stale.message);
        assert_eq!(endpoint.exchange_call_count().expect("exchange calls"), 0);

        // The pasted redirect for the current state completes the sign-in and closes the listener.
        endpoint
            .push_exchange_response(exchange_response())
            .expect("queue exchange");
        let connected = complete(format!(
            "http://127.0.0.1:{port}/callback?code={TEST_SPOTIFY_CODE}&state={second_state}"
        ))
        .expect("paste completes sign-in");
        assert!(connected.spotify_connected);
        assert_no_test_secret(&serde_json::to_string(&connected).expect("serialize"));
        wait_for_port_closed(port);
        let replay = complete(format!(
            "http://127.0.0.1:{port}/callback?code={TEST_SPOTIFY_CODE}&state={second_state}"
        ))
        .expect_err("a state works once");
        assert_no_test_secret(&replay.message);

        // A malformed paste is refused without echoing it.
        start(&|_| Ok(())).expect("third start");
        let garbage =
            complete(format!("not a url {TEST_SPOTIFY_CODE}")).expect_err("malformed paste");
        assert_no_test_secret(&garbage.message);

        // Browser failure: fixed text, and the pending sign-in is cancelled.
        let failed = start(&|_| Err("opener failed".to_string())).expect_err("browser failure");
        assert_eq!(failed, SPOTIFY_BROWSER_OPEN_FAILED);
        wait_for_port_closed(port);
        let after_failure = complete(format!(
            "http://127.0.0.1:{port}/callback?code={TEST_SPOTIFY_CODE}&state=abc"
        ))
        .expect_err("nothing pending after a browser failure");
        assert_eq!(
            after_failure.code,
            Some(SPOTIFY_REDIRECT_NO_PENDING_AUTHORIZATION)
        );
        assert_eq!(endpoint.exchange_call_count().expect("exchange calls"), 1);

        let _ = f.engine_runtime.shutdown_timeout(Duration::from_secs(2));
        tauri_rt.shutdown_timeout(Duration::from_secs(2));
    }

    fn port_is_listening(port: u16) -> bool {
        std::net::TcpStream::connect(("127.0.0.1", port)).is_ok()
    }

    /// Finding 2 of the Phase 4 switch-off review: every command that would start network
    /// traffic, a listener, a browser or a child process returns Phase 3's refusal with the switch
    /// off and does nothing else. The credential commands touch only the secret store and stay
    /// available in both states.
    #[test]
    fn engine_commands_refuse_with_the_switch_off_and_do_nothing_else_and_run_with_it_on() {
        let tauri_rt = tauri_like_runtime();
        let f = provider_fixture();
        f.engine_settings
            .set_discogs_token(Some(TEST_DISCOGS_TOKEN))
            .expect("store discogs token");
        f.engine_settings
            .set_spotify_app_credentials(
                Some(TEST_SPOTIFY_CLIENT_ID),
                Some(TEST_SPOTIFY_CLIENT_SECRET),
            )
            .expect("store spotify app credentials");
        f.oembed
            .set_response(
                OEmbedProvider::Youtube,
                YOUTUBE_PLAYLIST_URL,
                Ok(OEmbedMetadata {
                    title: Some("Late Night".to_string()),
                    author_name: None,
                }),
            )
            .expect("program oembed fake");
        let port = free_loopback_port();
        let (auth, endpoint) = spotify_auth_for_test(&f, port);
        let opened = Mutex::new(0usize);
        let open = |_: &str| {
            *opened.lock().expect("opened lock") += 1;
            Ok(())
        };

        f.controller.set_built_in_engine(false).expect("switch off");
        // Phase 3's refusal, exactly as the manual search commands return it.
        let phase_three_refusal = match f.controller.slskd_client() {
            Err(err) => ManualSearchError::from(err).to_string(),
            Ok(_) => panic!("slskd client must be refused with the switch off"),
        };
        assert_eq!(
            phase_three_refusal,
            "slskd is unavailable: The built-in sync engine is turned off."
        );

        let probe = |payload: ProbeSourcePayload| {
            tauri_rt.block_on(run_probe_source(
                Arc::clone(&f.controller),
                f.probe.clone(),
                payload,
            ))
        };
        let youtube_probe = || ProbeSourcePayload {
            source_type: "youtube".to_string(),
            playlist_url: Some(YOUTUBE_PLAYLIST_URL.to_string()),
            username: None,
            list_type: None,
        };
        let tracklist = |song_id: &str| {
            tauri_rt.block_on(run_get_song_tracklist(
                Arc::clone(&f.controller),
                f.tracklists.clone(),
                song_id.to_string(),
            ))
        };
        let start = || {
            tauri_rt.block_on(run_start_spotify_auth(
                Arc::clone(&f.controller),
                Arc::clone(&auth),
                Duration::from_secs(30),
                open,
            ))
        };
        let complete = |url: &str| {
            tauri_rt.block_on(run_complete_spotify_auth_url(
                Arc::clone(&f.controller),
                Arc::clone(&auth),
                url.to_string(),
            ))
        };
        let textfile = || CreateSourcePayload {
            mode: Some("track".to_string()),
            songs_text: Some("Burial - Archangel\n".to_string()),
            ..remote_payload("textfile", "Text list")
        };
        let create = |payload: CreateSourcePayload| {
            tauri_rt.block_on(run_create_source(
                Arc::clone(&f.controller),
                f.sources.clone(),
                payload,
            ))
        };
        let update = |source_id: i64| {
            tauri_rt.block_on(run_update_source(
                Arc::clone(&f.controller),
                f.sources.clone(),
                source_id,
                UpdateSourcePayload {
                    songs_text: Some("Burial - Archangel\nBurial - Near Dark\n".to_string()),
                    ..UpdateSourcePayload::default()
                },
            ))
        };
        let sync = |source_id: i64| {
            tauri_rt.block_on(run_sync_source(
                Arc::clone(&f.controller),
                f.sources.clone(),
                source_id,
            ))
        };
        let credentials_work = || {
            let status = tauri_rt
                .block_on(run_get_provider_credentials_status(Arc::clone(
                    &f.controller,
                )))
                .expect("credential status");
            assert!(status.discogs_configured);
            tauri_rt
                .block_on(run_set_anthropic_api_key(
                    Arc::clone(&f.controller),
                    Some(TEST_ANTHROPIC_KEY.to_string()),
                ))
                .expect("save anthropic key");
            tauri_rt
                .block_on(run_set_anthropic_api_key(Arc::clone(&f.controller), None))
                .expect("clear anthropic key");
            tauri_rt
                .block_on(run_set_discogs_token(
                    Arc::clone(&f.controller),
                    Some(TEST_DISCOGS_TOKEN.to_string()),
                ))
                .expect("save discogs token");
            tauri_rt
                .block_on(run_set_spotify_app_credentials(
                    Arc::clone(&f.controller),
                    Some(TEST_SPOTIFY_CLIENT_ID.to_string()),
                    Some(TEST_SPOTIFY_CLIENT_SECRET.to_string()),
                ))
                .expect("save spotify app credentials");
            tauri_rt
                .block_on(run_disconnect_spotify(
                    Arc::clone(&f.engine_runtime),
                    Arc::clone(&auth),
                ))
                .expect("disconnect spotify")
        };

        // Switch off: the refusal, whatever the input, and nothing else.
        assert_eq!(probe(youtube_probe()), Err(phase_three_refusal.clone()));
        assert_eq!(
            probe(ProbeSourcePayload {
                source_type: "bandcamp".to_string(),
                ..youtube_probe()
            }),
            Err(phase_three_refusal.clone())
        );
        assert_eq!(
            tracklist("any-song").map(|_| ()),
            Err(phase_three_refusal.clone())
        );
        assert_eq!(start().map(|_| ()), Err(phase_three_refusal.clone()));
        assert!(!port_is_listening(port), "no loopback listener");
        assert_eq!(
            complete(&format!(
                "http://127.0.0.1:{port}/callback?code={TEST_SPOTIFY_CODE}&state=abc"
            ))
            .map(|_| ()),
            Err(SpotifyRedirectError {
                code: None,
                message: phase_three_refusal.clone()
            })
        );
        assert_eq!(
            create(textfile()).map(|_| ()),
            Err(phase_three_refusal.clone())
        );
        assert_eq!(update(1).map(|_| ()), Err(phase_three_refusal.clone()));
        assert_eq!(sync(1).map(|_| ()), Err(phase_three_refusal.clone()));
        assert_eq!(*opened.lock().expect("opened lock"), 0, "no browser");
        assert!(f.oembed.recorded_calls().expect("oembed calls").is_empty());
        assert_eq!(f.discogs.release_call_count().expect("release calls"), 0);
        assert_eq!(f.discogs.page_call_count().expect("page calls"), 0);
        assert_eq!(endpoint.exchange_call_count().expect("exchange calls"), 0);
        assert_eq!(f.anthropic.call_count().expect("anthropic calls"), 0);
        assert!(
            tauri_rt
                .block_on(run_list_sources(
                    Arc::clone(&f.engine_runtime),
                    f.sources.clone()
                ))
                .expect("list sources")
                .is_empty(),
            "a refused create saves nothing"
        );
        let off_status = credentials_work();
        assert!(off_status.spotify_client_id_configured);

        // Switch on: each command runs.
        f.controller.set_built_in_engine(true).expect("switch on");
        assert_eq!(
            probe(youtube_probe()).expect("probe runs").title,
            "Late Night"
        );
        let not_found = tracklist("any-song").expect_err("no such song");
        assert_ne!(not_found, phase_three_refusal);
        let started = start().expect("sign-in starts");
        assert!(started.loopback_listening);
        assert_eq!(*opened.lock().expect("opened lock"), 1);
        let bad_paste = complete("not a url").expect_err("malformed paste");
        assert_ne!(bad_paste.message, phase_three_refusal);
        let created = create(textfile()).expect("create runs");
        assert_eq!(created.metrics.as_ref().expect("metrics").total, 1);
        let updated = update(created.id.get()).expect("update runs");
        assert_eq!(updated.metrics.as_ref().expect("metrics").total, 2);
        sync(created.id.get()).expect("sync runs");
        let on_status = credentials_work();
        assert!(!on_status.spotify_connected);
        wait_for_port_closed(port);

        let _ = f.engine_runtime.shutdown_timeout(Duration::from_secs(2));
        tauri_rt.shutdown_timeout(Duration::from_secs(2));
    }

    /// Finding 3 of the Phase 4 switch-off review: cancelling a waiting sign-in closes only that
    /// sign-in. The app credentials and a stored refresh token survive, and a cancel with nothing
    /// pending is a no-op, with the switch in either state.
    #[test]
    fn cancel_spotify_auth_closes_only_the_pending_sign_in_and_keeps_the_refresh_token() {
        let tauri_rt = tauri_like_runtime();
        let f = provider_fixture();
        f.engine_settings
            .set_spotify_app_credentials(
                Some(TEST_SPOTIFY_CLIENT_ID),
                Some(TEST_SPOTIFY_CLIENT_SECRET),
            )
            .expect("store spotify app credentials");
        f.engine_settings
            .set_spotify_refresh_token(TEST_SPOTIFY_REFRESH_TOKEN)
            .expect("store refresh token");
        let port = free_loopback_port();
        let (auth, endpoint) = spotify_auth_for_test(&f, port);
        let cancel = || {
            tauri_rt.block_on(run_cancel_spotify_auth(
                Arc::clone(&f.engine_runtime),
                Arc::clone(&auth),
            ))
        };
        let status = || {
            tauri_rt
                .block_on(run_get_provider_credentials_status(Arc::clone(
                    &f.controller,
                )))
                .expect("credential status")
        };
        let assert_account_kept = || {
            let kept = status();
            assert!(
                kept.spotify_connected,
                "the refresh token survives a cancel"
            );
            assert!(kept.spotify_client_id_configured);
            assert!(kept.spotify_client_secret_configured);
        };

        // Nothing pending: a no-op, with the switch on and off.
        cancel().expect("cancel with nothing pending");
        assert_account_kept();
        f.controller.set_built_in_engine(false).expect("switch off");
        cancel().expect("cancel with the switch off");
        assert_account_kept();
        f.controller.set_built_in_engine(true).expect("switch on");

        // A waiting sign-in: the cancel closes its listener and ends its state.
        let opened = Mutex::new(String::new());
        tauri_rt
            .block_on(run_start_spotify_auth(
                Arc::clone(&f.controller),
                Arc::clone(&auth),
                Duration::from_secs(30),
                |url| {
                    *opened.lock().expect("opened lock") = url.to_string();
                    Ok(())
                },
            ))
            .expect("start sign-in");
        assert!(port_is_listening(port), "the sign-in is waiting");
        cancel().expect("cancel the waiting sign-in");
        wait_for_port_closed(port);
        assert_account_kept();
        let state = state_of(&opened.lock().expect("opened lock"));
        let after_cancel = tauri_rt
            .block_on(run_complete_spotify_auth_url(
                Arc::clone(&f.controller),
                Arc::clone(&auth),
                format!("http://127.0.0.1:{port}/callback?code={TEST_SPOTIFY_CODE}&state={state}"),
            ))
            .expect_err("a cancelled sign-in cannot be finished");
        assert_eq!(
            after_cancel.code,
            Some(SPOTIFY_REDIRECT_NO_PENDING_AUTHORIZATION)
        );
        assert_eq!(endpoint.exchange_call_count().expect("exchange calls"), 0);
        assert_eq!(
            f.engine_settings
                .spotify_credentials()
                .expect("read spotify credentials")
                .and_then(|creds| creds.refresh_token().map(|t| t.expose().to_string()))
                .as_deref(),
            Some(TEST_SPOTIFY_REFRESH_TOKEN)
        );

        let _ = f.engine_runtime.shutdown_timeout(Duration::from_secs(2));
        tauri_rt.shutdown_timeout(Duration::from_secs(2));
    }

    #[test]
    fn switching_the_built_in_engine_off_closes_a_waiting_spotify_sign_in_and_keeps_the_account() {
        let tauri_rt = tauri_like_runtime();
        let f = provider_fixture();
        f.engine_settings
            .set_spotify_app_credentials(
                Some(TEST_SPOTIFY_CLIENT_ID),
                Some(TEST_SPOTIFY_CLIENT_SECRET),
            )
            .expect("store spotify app credentials");
        f.engine_settings
            .set_spotify_refresh_token(TEST_SPOTIFY_REFRESH_TOKEN)
            .expect("store refresh token");
        let port = free_loopback_port();
        let (auth, _endpoint) = spotify_auth_for_test(&f, port);
        tauri_rt
            .block_on(run_start_spotify_auth(
                Arc::clone(&f.controller),
                Arc::clone(&auth),
                Duration::from_secs(30),
                |_| Ok(()),
            ))
            .expect("start sign-in");
        assert!(port_is_listening(port), "the sign-in is waiting");

        let off = tauri_rt
            .block_on(run_switch_built_in_engine(
                Arc::clone(&f.controller),
                Arc::clone(&auth),
                false,
            ))
            .expect("switch off");
        assert!(!off.built_in_engine());
        wait_for_port_closed(port);
        let kept = tauri_rt
            .block_on(run_get_provider_credentials_status(Arc::clone(
                &f.controller,
            )))
            .expect("credential status");
        assert!(kept.spotify_connected, "switching off keeps the account");

        let on = tauri_rt
            .block_on(run_switch_built_in_engine(
                Arc::clone(&f.controller),
                Arc::clone(&auth),
                true,
            ))
            .expect("switch on");
        assert!(on.built_in_engine());
        assert!(!port_is_listening(port), "switching on starts no sign-in");

        let _ = f.engine_runtime.shutdown_timeout(Duration::from_secs(2));
        tauri_rt.shutdown_timeout(Duration::from_secs(2));
    }

    /// Review round 1, S1: after Spotify answers `invalid_grant`, the status read that the
    /// accounts panel shows reports the account as not connected, and the app credentials stay.
    #[test]
    fn credential_status_reads_not_connected_after_spotify_rejects_the_refresh_token() {
        let tauri_rt = tauri_like_runtime();
        let f = provider_fixture();
        f.engine_settings
            .set_spotify_app_credentials(
                Some(TEST_SPOTIFY_CLIENT_ID),
                Some(TEST_SPOTIFY_CLIENT_SECRET),
            )
            .expect("store spotify app credentials");
        f.engine_settings
            .set_spotify_refresh_token(TEST_SPOTIFY_REFRESH_TOKEN)
            .expect("store refresh token");
        let (auth, endpoint) = spotify_auth_for_test(&f, free_loopback_port());
        let status = || {
            tauri_rt
                .block_on(run_get_provider_credentials_status(Arc::clone(
                    &f.controller,
                )))
                .expect("credential status")
        };
        assert!(status().spotify_connected);

        // A 5xx keeps the account connected.
        endpoint
            .push_refresh_response(Err(SpotifyError::TokenEndpointError {
                status: 503,
                error: "http_503".to_string(),
                description: None,
            }))
            .expect("queue 5xx");
        tauri_rt
            .block_on(auth.access_token())
            .expect_err("5xx fails");
        assert!(status().spotify_connected, "a 5xx keeps the account");

        endpoint
            .push_refresh_response(Err(SpotifyError::ReauthorizationRequired {
                detail: "Refresh token revoked".to_string(),
            }))
            .expect("queue invalid_grant");
        let err = tauri_rt
            .block_on(auth.access_token())
            .expect_err("invalid_grant fails");
        assert!(matches!(err, SpotifyError::ReauthorizationRequired { .. }));

        let after = status();
        assert_eq!(
            serde_json::to_value(&after).expect("serialize"),
            serde_json::json!({
                "anthropic_configured": false,
                "discogs_configured": false,
                "spotify_client_id_configured": true,
                "spotify_client_secret_configured": true,
                "spotify_connected": false,
            })
        );

        let _ = f.engine_runtime.shutdown_timeout(Duration::from_secs(2));
        tauri_rt.shutdown_timeout(Duration::from_secs(2));
    }

    /// Review round 1, nit 1: the switch-off cancel runs even when stopping the engine fails.
    #[test]
    fn switching_off_closes_a_waiting_spotify_sign_in_even_when_stopping_the_engine_fails() {
        let tauri_rt = tauri_like_runtime();
        let f = provider_fixture();
        f.engine_settings
            .set_spotify_app_credentials(
                Some(TEST_SPOTIFY_CLIENT_ID),
                Some(TEST_SPOTIFY_CLIENT_SECRET),
            )
            .expect("store spotify app credentials");
        let port = free_loopback_port();
        let (auth, _endpoint) = spotify_auth_for_test(&f, port);
        tauri_rt
            .block_on(run_start_spotify_auth(
                Arc::clone(&f.controller),
                Arc::clone(&auth),
                Duration::from_secs(30),
                |_| Ok(()),
            ))
            .expect("start sign-in");
        assert!(port_is_listening(port), "the sign-in is waiting");

        f.supervisor.fail_stop.store(true, Ordering::SeqCst);
        tauri_rt
            .block_on(run_switch_built_in_engine(
                Arc::clone(&f.controller),
                Arc::clone(&auth),
                false,
            ))
            .expect_err("stopping the engine fails");
        wait_for_port_closed(port);

        let _ = f.engine_runtime.shutdown_timeout(Duration::from_secs(2));
        tauri_rt.shutdown_timeout(Duration::from_secs(2));
    }

    /// Secret store whose first `load` waits until the test releases it, so a test can act while
    /// `SpotifyAuth::begin_authorization` reads the app credentials.
    struct GatedSecretStore {
        inner: InMemorySecretStore,
        entered: Mutex<Option<std::sync::mpsc::Sender<()>>>,
        release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    impl soulsync_core::secrets::SecretStore for GatedSecretStore {
        fn load(&self) -> Result<Secrets, soulsync_core::secrets::SecretStoreError> {
            let entered = self.entered.lock().expect("entered lock").take();
            if let Some(entered) = entered {
                let release = self.release.lock().expect("release lock").take();
                let _ = entered.send(());
                if let Some(release) = release {
                    let _ = release.recv_timeout(Duration::from_secs(10));
                }
            }
            self.inner.load()
        }

        fn save(&self, secrets: &Secrets) -> Result<(), soulsync_core::secrets::SecretStoreError> {
            self.inner.save(secrets)
        }

        fn update(
            &self,
            mutate: &mut dyn FnMut(&mut Secrets),
        ) -> Result<Secrets, soulsync_core::secrets::SecretStoreError> {
            self.inner.update(mutate)
        }
    }

    /// Review round 1, nit 1: when the switch goes off after "Connect Spotify" checked it and
    /// before the listener binds, the switch-off cancel finds nothing pending. The start command
    /// checks the switch again after the bind, cancels its own sign-in and opens no browser.
    #[test]
    fn a_spotify_sign_in_started_as_the_switch_goes_off_closes_and_opens_no_browser() {
        let tauri_rt = tauri_like_runtime();
        let f = provider_fixture();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let gated = Arc::new(GatedSecretStore {
            inner: InMemorySecretStore::with_secrets(Secrets {
                spotify_client_id: SecretValue::new(TEST_SPOTIFY_CLIENT_ID),
                spotify_client_secret: SecretValue::new(TEST_SPOTIFY_CLIENT_SECRET),
                ..Default::default()
            }),
            entered: Mutex::new(Some(entered_tx)),
            release: Mutex::new(Some(release_rx)),
        });
        let auth_settings = EngineSettings::new(
            SettingsStore::new(Arc::new(
                AppDb::open_in_memory(&[soulsync_core::core_migrations()])
                    .expect("open in-memory app db"),
            )),
            gated,
        );
        let port = free_loopback_port();
        let auth = Arc::new(SpotifyAuth::with_config(
            auth_settings,
            Arc::new(FakeSpotifyTokenEndpoint::new()),
            SpotifyAuthConfig {
                redirect_uri: format!("http://127.0.0.1:{port}/callback"),
                loopback_bind_addr: format!("127.0.0.1:{port}"),
                ..SpotifyAuthConfig::default()
            },
        ));

        let opened = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let start = {
            let controller = Arc::clone(&f.controller);
            let auth = Arc::clone(&auth);
            let opened = Arc::clone(&opened);
            tauri_rt.spawn(async move {
                run_start_spotify_auth(controller, auth, Duration::from_secs(30), move |_| {
                    opened.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                })
                .await
            })
        };

        // The start command passed its first check and has not bound the listener yet. The switch
        // goes off now. The switch-off cancel is left out on purpose: in the race it ran before
        // the sign-in existed and closed nothing.
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("the start command reads the app credentials");
        let off = f.controller.set_built_in_engine(false).expect("switch off");
        assert!(!off.built_in_engine());
        release_tx.send(()).expect("release the credential read");

        let refused = tauri_rt
            .block_on(start)
            .expect("join start")
            .expect_err("the start command sees the switch off after the bind");
        assert_eq!(
            refused,
            "slskd is unavailable: The built-in sync engine is turned off."
        );
        wait_for_port_closed(port);
        assert_eq!(opened.load(Ordering::SeqCst), 0, "no browser opens");

        let _ = f.engine_runtime.shutdown_timeout(Duration::from_secs(2));
        tauri_rt.shutdown_timeout(Duration::from_secs(2));
    }

    /// The page words three paste outcomes itself and reads them from `code`, never from the
    /// message text.
    #[test]
    fn complete_spotify_auth_url_returns_a_stable_code_for_the_outcomes_the_page_words() {
        let tauri_rt = tauri_like_runtime();
        let f = provider_fixture();
        f.engine_settings
            .set_spotify_app_credentials(
                Some(TEST_SPOTIFY_CLIENT_ID),
                Some(TEST_SPOTIFY_CLIENT_SECRET),
            )
            .expect("store spotify app credentials");
        let port = free_loopback_port();
        let (auth, _endpoint) = spotify_auth_for_test(&f, port);
        let complete = |url: String| {
            tauri_rt
                .block_on(run_complete_spotify_auth_url(
                    Arc::clone(&f.controller),
                    Arc::clone(&auth),
                    url,
                ))
                .expect_err("each paste here fails")
        };
        let start = || {
            let opened = Mutex::new(String::new());
            tauri_rt
                .block_on(run_start_spotify_auth(
                    Arc::clone(&f.controller),
                    Arc::clone(&auth),
                    Duration::from_secs(30),
                    |url| {
                        *opened.lock().expect("opened lock") = url.to_string();
                        Ok(())
                    },
                ))
                .expect("start sign-in");
            let url = opened.lock().expect("opened lock").clone();
            state_of(&url)
        };
        let callback = |query: &str| format!("http://127.0.0.1:{port}/callback?{query}");

        let none_pending = complete(callback(&format!("code={TEST_SPOTIFY_CODE}&state=abc")));
        assert_eq!(
            serde_json::to_value(&none_pending).expect("serialize"),
            serde_json::json!({
                "code": "no_pending_authorization",
                "message": "no Spotify authorization flow is currently in progress",
            })
        );

        let state = start();
        let mismatch = complete(callback(&format!(
            "code={TEST_SPOTIFY_CODE}&state=not-{state}"
        )));
        assert_eq!(mismatch.code, Some(SPOTIFY_REDIRECT_STATE_MISMATCH));
        assert_no_test_secret(&mismatch.message);

        let state = start();
        let denied = complete(callback(&format!("error=access_denied&state={state}")));
        assert_eq!(denied.code, Some(SPOTIFY_REDIRECT_AUTHORIZATION_DENIED));

        start();
        let malformed = complete(format!("not a url {TEST_SPOTIFY_CODE}"));
        assert_eq!(malformed.code, None);
        assert_no_test_secret(&malformed.message);

        tauri_rt
            .block_on(run_cancel_spotify_auth(
                Arc::clone(&f.engine_runtime),
                Arc::clone(&auth),
            ))
            .expect("cancel");
        f.controller.set_built_in_engine(false).expect("switch off");
        let refused = complete(callback(&format!("code={TEST_SPOTIFY_CODE}&state=abc")));
        assert_eq!(
            serde_json::to_value(&refused).expect("serialize"),
            serde_json::json!({
                "code": null,
                "message": "slskd is unavailable: The built-in sync engine is turned off.",
            })
        );

        let _ = f.engine_runtime.shutdown_timeout(Duration::from_secs(2));
        tauri_rt.shutdown_timeout(Duration::from_secs(2));
    }

    #[test]
    fn the_dock_icon_setting_is_saved_before_it_is_applied() {
        let db = Arc::new(
            AppDb::open_in_memory(&[soulsync_core::core_migrations()]).expect("open mem db"),
        );
        let settings = SettingsStore::new(db);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");

        assert!(!runtime
            .block_on(run_get_hide_dock_icon_when_closed(settings.clone()))
            .expect("read unset"));

        let applied = Arc::new(Mutex::new(Vec::new()));
        for hide in [true, true, false] {
            let seen = Arc::clone(&applied);
            let read_back = settings.clone();
            runtime
                .block_on(run_set_hide_dock_icon_when_closed(
                    settings.clone(),
                    hide,
                    move |value| {
                        let saved = read_back.hide_dock_icon_when_closed().expect("read saved");
                        seen.lock().expect("lock").push((value, saved));
                    },
                ))
                .expect("set");
            assert_eq!(
                runtime
                    .block_on(run_get_hide_dock_icon_when_closed(settings.clone()))
                    .expect("read"),
                hide
            );
        }
        assert_eq!(
            *applied.lock().expect("lock"),
            vec![(true, true), (true, true), (false, false)]
        );
    }

    #[test]
    fn completing_onboarding_ends_it_for_a_fresh_install() {
        let db = Arc::new(
            AppDb::open_in_memory(&[soulsync_core::core_migrations()]).expect("open mem db"),
        );
        let settings = SettingsStore::new(db);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");

        assert!(runtime
            .block_on(run_get_onboarding_due(settings.clone()))
            .expect("read fresh"));
        for _ in 0..2 {
            runtime
                .block_on(run_complete_onboarding(settings.clone()))
                .expect("complete");
            assert!(!runtime
                .block_on(run_get_onboarding_due(settings.clone()))
                .expect("read completed"));
        }
    }

    #[test]
    fn the_data_folder_override_is_reported_only_while_it_is_set() {
        let defaults = || soulsync_core::app_paths::DefaultAppDirs {
            data_dir: std::path::PathBuf::from("/Users/me/Library/Application Support/SoulSync"),
            cache_dir: std::path::PathBuf::from("/Users/me/Library/Caches/SoulSync"),
        };
        let resolve = |override_dir: Option<&str>| AppPaths::resolve(defaults(), override_dir);

        assert!(data_folder_override_active(&resolve(Some(
            "/Volumes/External/scratch-data"
        ))));
        assert!(!data_folder_override_active(&resolve(None)));
        // A blank value counts as unset, so the helper keeps the default listen port.
        assert!(!data_folder_override_active(&resolve(Some("  "))));
    }

    #[test]
    fn a_data_folder_with_a_dest_root_and_no_completion_skips_onboarding() {
        let temp = tempfile::tempdir().expect("tempdir");
        let data_dir = temp.path().join("data");
        let dest = temp.path().join("music");
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        std::fs::create_dir_all(&dest).expect("create dest");
        let app_db = Arc::new(
            AppDb::open_in_memory(&[
                soulsync_core::core_migrations(),
                soulsync_sync::sync_migrations(),
            ])
            .expect("open mem db"),
        );
        let library = LibraryState::new(
            data_dir,
            temp.path().join("cache.db"),
            Arc::clone(&app_db),
            Arc::new(soulsync_core::events::IgnoringObserver),
        )
        .expect("build library state");
        library
            .set_library_root(dest.to_string_lossy().into_owned())
            .expect("set the dest root through the app");
        let settings = SettingsStore::new(app_db);
        assert!(!settings.onboarding_completed().expect("read completion"));

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        assert!(!runtime
            .block_on(run_get_onboarding_due(settings))
            .expect("read the rule"));
    }

    #[test]
    fn a_dock_icon_setting_that_is_not_a_boolean_is_an_error_and_applies_nothing() {
        let db = Arc::new(
            AppDb::open_in_memory(&[soulsync_core::core_migrations()]).expect("open mem db"),
        );
        let settings = SettingsStore::new(db);
        settings
            .apply_writes(&[SettingWrite::Set {
                key: SettingKey::ui("hide_dock_icon_when_closed").expect("key"),
                value: "maybe".to_string(),
            }])
            .expect("store a bad value");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let err = runtime
            .block_on(run_get_hide_dock_icon_when_closed(settings.clone()))
            .expect_err("a corrupt value is an error, not false");
        assert!(err.contains("ui.hide_dock_icon_when_closed"), "{err}");

        // Setting it again repairs the value.
        runtime
            .block_on(run_set_hide_dock_icon_when_closed(
                settings.clone(),
                true,
                |_| {},
            ))
            .expect("set");
        assert!(settings.hide_dock_icon_when_closed().expect("read"));
    }
}

#[cfg(test)]
mod phase_5_command_tests {
    use super::*;

    use soulsync_core::events::IgnoringObserver;
    use soulsync_sync::slskd::SlskdCall;

    use crate::engine_shell::test_engine::{track_remote, wait_for, TestEngine, PEER, SIZE};
    use crate::events::EngineLibraryObserver;

    const BOC: (&str, &str, &str) = (
        "Boards of Canada",
        "Roygbiv",
        "Music Has the Right to Children",
    );

    fn payload(engine: &TestEngine, scheduled_time: &str) -> UpdateSyncSettingsPayload {
        let current = current_sync_settings(&engine.controller, &engine.settings, &engine.data_dir)
            .expect("current settings");
        UpdateSyncSettingsPayload {
            scheduled_time: scheduled_time.to_string(),
            staging_dir: current.staging_dir,
            final_dir: current.final_dir,
            share_dir: current.share_dir,
        }
    }

    #[test]
    fn phase_5_commands_refuse_with_the_switch_off_and_do_nothing_else() {
        let engine = TestEngine::new();
        engine.controller.startup().expect("startup");
        let c = || Arc::clone(&engine.controller);
        let off = "built-in sync engine is turned off";
        let errors = [
            engine.block_on(run_get_downloads(c())).err(),
            engine
                .block_on(run_retry_download(c(), "song-1".to_string()))
                .err(),
            engine
                .block_on(run_delete_download(c(), "song-1".to_string()))
                .err(),
            engine.block_on(run_get_activity(c())).err(),
            engine.block_on(run_trigger_pipeline(c())).err(),
            engine.block_on(run_trigger_delivery(c())).err(),
            engine
                .block_on(run_get_sync_settings(
                    c(),
                    engine.settings.clone(),
                    engine.data_dir.clone(),
                ))
                .err(),
            engine
                .block_on(run_update_sync_settings(
                    c(),
                    engine.settings.clone(),
                    engine.data_dir.clone(),
                    payload(&engine, "06:30"),
                ))
                .err(),
            #[cfg(debug_assertions)]
            run_simulate_power_event(&engine.controller, "sleep").err(),
        ];
        for (index, error) in errors.iter().enumerate() {
            let error = error
                .as_deref()
                .unwrap_or_else(|| panic!("command {index} ran"));
            assert!(error.contains(off), "command {index}: {error}");
        }
        assert_eq!(
            engine
                .engine_settings
                .scheduled_time()
                .expect("time")
                .to_string(),
            "00:00",
            "nothing was saved"
        );
        assert!(engine
            .store
            .recent_pipeline_runs(10)
            .expect("runs")
            .is_empty());
        assert!(!engine.data_dir.join("logs").exists());
    }

    #[test]
    fn run_now_while_paused_says_the_run_waits_for_resume_not_for_startup_or_slskd() {
        let engine = TestEngine::new();
        engine.start_switched_on();
        engine.controller.set_paused(true).expect("pause");

        let paused = engine
            .block_on(run_trigger_pipeline(Arc::clone(&engine.controller)))
            .expect("trigger");

        assert_eq!(
            serde_json::to_value(&paused).expect("json"),
            serde_json::json!({
                "ok": true,
                "message": "The engine is paused. The run starts after you choose Resume in the menu bar."
            })
        );
    }

    #[test]
    fn phase_5_commands_answer_with_the_engine_on() {
        let engine = TestEngine::new();
        engine.text_source("Crate A", &[&format!("{} - {}", BOC.0, BOC.1)]);
        engine.offer_track(BOC.0, BOC.1, BOC.2);
        // Hold the run in its search so a second trigger finds it running.
        engine
            .slskd
            .set_call_delay(SlskdCall::StartSearch, Some(Duration::from_secs(3600)));
        engine.start_switched_on();
        let c = || Arc::clone(&engine.controller);

        let downloads = engine.block_on(run_get_downloads(c())).expect("downloads");
        let json = serde_json::to_value(&downloads).expect("downloads json");
        assert!(json.get("downloads").is_some(), "{json}");
        assert!(json.get("counts").is_some(), "{json}");

        let activity = engine.block_on(run_get_activity(c())).expect("activity");
        assert_eq!(activity.scheduled_time, "00:00");
        assert_eq!(activity.pipeline_status, PipelineStatus::Idle);

        let started = engine.block_on(run_trigger_pipeline(c())).expect("trigger");
        assert!(started.ok, "{started:?}");
        wait_for(
            || engine.slskd.call_count(SlskdCall::StartSearch) > 0,
            "the run to reach its search",
        );
        let again = engine
            .block_on(run_trigger_pipeline(c()))
            .expect("trigger again");
        assert_eq!(
            serde_json::to_value(&again).expect("json"),
            serde_json::json!({ "ok": false, "message": "A pipeline run is already in progress." })
        );
        let running = engine.block_on(run_get_activity(c())).expect("activity");
        assert_eq!(running.pipeline_status, PipelineStatus::Running);

        // Deliver Now answers at once even though delivery waits for the run.
        let delivery = engine
            .block_on(run_trigger_delivery(c()))
            .expect("deliver now");
        assert!(delivery.ok);
        assert!(
            delivery
                .message
                .as_deref()
                .is_some_and(|message| message.contains("finishes")),
            "{delivery:?}"
        );

        // Settings: the schedule is saved and rescheduled at once.
        let settings = engine
            .block_on(run_get_sync_settings(
                c(),
                engine.settings.clone(),
                engine.data_dir.clone(),
            ))
            .expect("settings");
        assert_eq!(settings.scheduled_time, "00:00");
        assert_eq!(settings.final_dir, engine.dest.to_string_lossy());
        assert_eq!(settings.share_dir, "");
        assert!(settings.staging_dir.ends_with("slskd/downloads"));
        let saved = engine
            .block_on(run_update_sync_settings(
                c(),
                engine.settings.clone(),
                engine.data_dir.clone(),
                payload(&engine, "06:30"),
            ))
            .expect("update settings");
        assert!(saved.ok && !saved.restart_required);
        assert_eq!(saved.settings.scheduled_time, "06:30");
        assert_eq!(
            engine
                .engine_settings
                .scheduled_time()
                .expect("time")
                .to_string(),
            "06:30"
        );
        let bad_time = engine
            .block_on(run_update_sync_settings(
                c(),
                engine.settings.clone(),
                engine.data_dir.clone(),
                payload(&engine, "25:00"),
            ))
            .expect_err("invalid time");
        assert!(!bad_time.is_empty());
        let mut moved_root = payload(&engine, "07:00");
        moved_root.final_dir = "/Volumes/Elsewhere".to_string();
        let refused = engine
            .block_on(run_update_sync_settings(
                c(),
                engine.settings.clone(),
                engine.data_dir.clone(),
                moved_root,
            ))
            .expect_err("roots change elsewhere");
        assert!(refused.contains("Settings > Library"), "{refused}");
        assert_eq!(
            engine
                .engine_settings
                .scheduled_time()
                .expect("time")
                .to_string(),
            "06:30"
        );

        // Retry and Remove validate the song ID and answer `{ ok }`.
        assert!(engine
            .block_on(run_retry_download(c(), String::new()))
            .is_err());
        assert!(engine
            .block_on(run_delete_download(c(), String::new()))
            .is_err());

        // The debug power path.
        #[cfg(debug_assertions)]
        {
            assert!(run_simulate_power_event(&engine.controller, "hibernate")
                .expect_err("unknown event")
                .contains("hibernate"));
            run_simulate_power_event(&engine.controller, "sleep").expect("simulated sleep");
            let runs = engine.wait_for_finished_runs(1);
            assert_eq!(
                runs[0].status,
                soulsync_sync::pipeline::PipelineRunStatus::Interrupted
            );
        }
        engine
            .controller
            .set_built_in_engine(false)
            .expect("switch off");
    }

    #[test]
    fn a_manual_enqueue_succeeds_in_a_normal_build_through_the_engine_slskd() {
        let engine = TestEngine::new();
        engine.text_source("Crate A", &[&format!("{} - {}", BOC.0, BOC.1)]);
        engine.start_switched_on();
        let song_id = engine
            .block_on(run_get_source_songs(
                Arc::clone(&engine.controller),
                engine.sources.clone(),
                engine.sources.list_sources().expect("sources")[0].id.get(),
                None,
            ))
            .expect("songs")
            .songs[0]
            .song_id
            .as_str()
            .to_string();
        let manual_search = ManualSearchService::with_search_gate(
            engine.store.clone(),
            engine.lifecycle.clone(),
            engine.search_gate.clone(),
        );

        let result = engine
            .block_on(run_enqueue_search_result(
                Arc::clone(&engine.controller),
                manual_search,
                song_id,
                EnqueueSearchResultPayload {
                    username: PEER.to_string(),
                    filename: track_remote(BOC.0, BOC.1, BOC.2),
                    size: SIZE,
                },
            ))
            .expect("manual enqueue");
        let json = serde_json::to_value(&result).expect("json");
        assert!(json.is_object(), "{json}");
        let enqueues = engine.slskd.recorded_enqueues().expect("enqueues");
        assert_eq!(enqueues.len(), 1);
        assert_eq!(enqueues[0].username.as_str(), PEER);
        engine
            .controller
            .set_built_in_engine(false)
            .expect("switch off");
    }

    struct LibraryFixture {
        library: Arc<LibraryState>,
    }

    fn library_for(engine: &TestEngine) -> LibraryFixture {
        for folder in ["Crate A/Sub", "Loose"] {
            std::fs::create_dir_all(engine.dest.join(folder)).expect("dest folder");
        }
        std::fs::create_dir_all(engine.share.join("Shared")).expect("share folder");
        let share = soulsync_core::app_paths::ShareRootPath::from_path(engine.share.clone())
            .expect("share root");
        engine
            .settings
            .set_share_root(Some(&share))
            .expect("share root setting");
        let library = LibraryState::new(
            engine.data_dir.join("library-data"),
            engine.data_dir.join("cache").join("cache.db"),
            Arc::clone(&engine.db),
            Arc::new(EngineLibraryObserver::new(
                Arc::new(IgnoringObserver),
                engine.controller.clone(),
            )),
        )
        .expect("library");
        library.ensure_scanned().expect("scan");
        LibraryFixture { library }
    }

    fn folder_id(library: &LibraryState, root_key: &str, rel_path: &str) -> String {
        library
            .folder_tree()
            .expect("folder tree")
            .into_iter()
            .find(|node| node.root_key == root_key && node.rel_path == rel_path)
            .unwrap_or_else(|| panic!("folder {root_key}/{rel_path}"))
            .id
    }

    fn source_folder(engine: &TestEngine, name: &str) -> String {
        engine
            .sources
            .list_sources()
            .expect("sources")
            .into_iter()
            .find(|record| record.name == name)
            .expect("source")
            .folder_name
            .as_str()
            .to_string()
    }

    fn rename(
        engine: &TestEngine,
        fixture: &LibraryFixture,
        root_key: &str,
        rel_path: &str,
        name: &str,
    ) -> Result<FolderRenameOutcome, String> {
        let id = folder_id(&fixture.library, root_key, rel_path);
        engine.block_on(run_rename_folder(
            Arc::clone(&fixture.library),
            Arc::clone(&engine.controller),
            id,
            name.to_string(),
        ))
    }

    #[test]
    fn rename_folder_with_the_engine_on_refuses_reserved_and_colliding_top_level_dest_names() {
        let engine = TestEngine::new();
        engine.text_source("Crate A", &["Burial - Archangel"]);
        let old = engine.text_source("Old Crate", &["Four Tet - Baby"]);
        engine.sources.delete_source(old.id).expect("soft delete");
        std::fs::create_dir_all(engine.dest.join("Crate A")).expect("source folder");
        engine.start_switched_on();
        let fixture = library_for(&engine);

        for (name, needle) in [
            ("Unsorted", "reserved"),
            ("2026-01", "reserved"),
            ("Crate A", "Crate A"),
            ("Old Crate", "deleted source"),
        ] {
            let refused = rename(&engine, &fixture, "dest", "Loose", name).expect_err(name);
            assert!(refused.contains(needle), "{name}: {refused}");
            assert!(engine.dest.join("Loose").is_dir(), "{name}: nothing moved");
        }
        // Subfolders and share folders keep their old rules.
        rename(&engine, &fixture, "dest", "Crate A/Sub", "Unsorted").expect("subfolder");
        rename(&engine, &fixture, "share", "Shared", "Unsorted").expect("share folder");
        // A source folder rename is followed into the source through the library observer.
        rename(&engine, &fixture, "dest", "Crate A", "Crate B").expect("source folder");
        assert_eq!(source_folder(&engine, "Crate A"), "Crate B");
        engine
            .controller
            .set_built_in_engine(false)
            .expect("switch off");
    }

    #[test]
    fn rename_folder_with_the_engine_off_runs_unchanged_and_never_touches_sources() {
        let engine = TestEngine::new();
        engine.text_source("Crate A", &["Burial - Archangel"]);
        let old = engine.text_source("Old Crate", &["Four Tet - Baby"]);
        engine.sources.delete_source(old.id).expect("soft delete");
        std::fs::create_dir_all(engine.dest.join("Crate A")).expect("source folder");
        engine
            .controller
            .startup()
            .expect("startup with the switch off");
        let fixture = library_for(&engine);

        rename(&engine, &fixture, "dest", "Loose", "Unsorted").expect("Unsorted");
        rename(&engine, &fixture, "dest", "Unsorted", "2026-01").expect("2026-01");
        rename(&engine, &fixture, "dest", "2026-01", "Old Crate").expect("soft-deleted name");
        assert!(engine.dest.join("Old Crate").is_dir());
        rename(&engine, &fixture, "dest", "Crate A", "Crate B").expect("source folder");
        assert!(engine.dest.join("Crate B").is_dir());
        assert_eq!(
            source_folder(&engine, "Crate A"),
            "Crate A",
            "the observer forwards nothing while the switch is off"
        );
        assert!(!engine.controller.engine_services_running());
        assert!(!engine.data_dir.join("logs").exists());
    }

    #[test]
    fn set_share_root_restarts_slskd_only_when_the_shares_change_and_only_with_the_engine_on() {
        let engine = TestEngine::new();
        let fixture = library_for(&engine);
        let restarts = |engine: &TestEngine| {
            engine
                .journal()
                .iter()
                .filter(|entry| *entry == "slskd restart")
                .count()
        };
        let other_share = engine.dest.parent().expect("vol").join("Other Share");
        std::fs::create_dir_all(&other_share).expect("other share");

        // Switch off: the root changes and nothing else happens.
        engine.controller.startup().expect("startup off");
        engine
            .block_on(run_set_share_root(
                Arc::clone(&fixture.library),
                Arc::clone(&engine.controller),
                Some(other_share.to_string_lossy().into_owned()),
            ))
            .expect("share root off");
        assert_eq!(restarts(&engine), 0);
        assert!(engine.journal().is_empty());

        engine
            .controller
            .set_built_in_engine(true)
            .expect("switch on");
        engine
            .block_on(run_set_share_root(
                Arc::clone(&fixture.library),
                Arc::clone(&engine.controller),
                Some(other_share.to_string_lossy().into_owned()),
            ))
            .expect("same share root");
        assert_eq!(restarts(&engine), 0, "unchanged shares: no restart");
        engine
            .block_on(run_set_share_root(
                Arc::clone(&fixture.library),
                Arc::clone(&engine.controller),
                None,
            ))
            .expect("clear share root");
        assert_eq!(restarts(&engine), 1, "changed shares: one restart");
        engine
            .controller
            .set_built_in_engine(false)
            .expect("switch off");
    }
}
