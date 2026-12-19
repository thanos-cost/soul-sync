//! Library facade: `LibraryState` owns the public library API, the library index snapshot
//! and the index lock. It runs the library walk (`scan`), the index build (`index`) and the
//! metadata cache (`meta_cache`), and reports each change to its `LibraryObserver` after it
//! releases its locks. Persisted library roots live in `SettingsStore`, and dest root availability
//! is checked against the `.soulsync-dest` dest sentinel.
//!
//! NEVER opens `songs.db` — caches scanned metadata exclusively in `<app_cache_dir>/library_cache.db`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::error::Error;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::{Duration, Instant};

use lofty::file::TaggedFileExt;
use lofty::picture::PictureType;
use lofty::probe::Probe;
use serde::{Deserialize, Serialize};
use unicode_normalization::UnicodeNormalization;

use crate::analysis::keyfinder::KEY_ANALYZER_ID;
use crate::analysis::tempo::BPM_ANALYZER_ID;
use crate::analysis::{AnalysisJob, AnalysisOutcome};
use crate::app_db::AppDb;
use crate::app_paths::{DestRootPath, RootPathError, ShareRootPath};
use crate::dest_sentinel::{self, DestSentinelError};
use crate::events::{ChangeReason, IdChange, LibraryChange, LibraryObserver};
use crate::file_ops;
pub use crate::library_db::CustomTag;
use crate::library_db::{
    AnalysisRecord, AnalysisStatus, FillEmptyWrite, LibraryDb, SeenFile, WalkedRoot,
};
#[cfg(debug_assertions)]
use crate::root_limit::{RootLimitError, VerifyRootLimit, VerifyRootLimitStatus};
use crate::settings::{LibraryRoots, SettingsError, SettingsStore};
use crate::track_id::is_valid_hex_id;

mod aliases;
mod fill_empty;
mod index;
mod meta_cache;
mod mutate;
mod scan;

use aliases::IdAliases;
use index::{build_index, AnalysisByFile, FileFacts, IndexedTrack, LibraryIndex, TagIdsByFile};
use meta_cache::init_meta_cache_db;
pub use scan::{audio_format_for_ext, should_skip_entry_name};
use scan::{walk_root, RootWalk};

#[cfg(test)]
use crate::track_id::compute_folder_id;
#[cfg(test)]
use index::IndexedPlaylist;
#[cfg(test)]
use scan::parse_filename_fallback;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LibraryRootConfig {
    pub dest_root: Option<String>,
    pub share_root: Option<String>,
    pub dest_available: bool,
}

/// Typed errors returned by [`LibraryState::get_root_config`],
/// [`LibraryState::set_library_root`], and [`LibraryState::set_share_root`].
#[derive(Debug)]
pub enum LibraryRootError {
    /// A supplied library root path was empty or not absolute.
    InvalidPath(RootPathError),
    /// The selected library root sits on an external volume that is not mounted.
    VolumeNotMounted { mount_point: PathBuf, path: PathBuf },
    /// The selected library root does not exist or is not a folder.
    NotADirectory { path: PathBuf },
    /// Adopting or creating `.soulsync-dest` failed.
    Sentinel(DestSentinelError),
    /// Reading or persisting library roots in the settings store failed.
    Settings(SettingsError),
    /// Debug-only: `SOULSYNC_VERIFY_ROOT_LIMIT` refused the selected library root.
    #[cfg(debug_assertions)]
    RootLimit(RootLimitError),
    /// Rescanning the library after updating roots failed.
    Rescan(String),
}

impl From<RootPathError> for LibraryRootError {
    fn from(source: RootPathError) -> Self {
        Self::InvalidPath(source)
    }
}

impl From<DestSentinelError> for LibraryRootError {
    fn from(source: DestSentinelError) -> Self {
        Self::Sentinel(source)
    }
}

impl From<SettingsError> for LibraryRootError {
    fn from(source: SettingsError) -> Self {
        #[cfg(debug_assertions)]
        if let SettingsError::RootLimit(limit_err) = source {
            return Self::RootLimit(limit_err);
        }
        Self::Settings(source)
    }
}

#[cfg(debug_assertions)]
impl From<RootLimitError> for LibraryRootError {
    fn from(source: RootLimitError) -> Self {
        Self::RootLimit(source)
    }
}

impl fmt::Display for LibraryRootError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPath(source) => write!(f, "{source}"),
            Self::VolumeNotMounted { mount_point, .. } => write!(
                f,
                "External volume {} is not currently mounted",
                mount_point.display()
            ),
            Self::NotADirectory { path } => write!(
                f,
                "Selected folder does not exist or is not a directory: {}",
                path.display()
            ),
            Self::Sentinel(source) => write!(f, "{source}"),
            Self::Settings(source) => write!(f, "{source}"),
            #[cfg(debug_assertions)]
            Self::RootLimit(source) => write!(f, "{source}"),
            Self::Rescan(message) => write!(f, "library rescan failed: {message}"),
        }
    }
}

impl Error for LibraryRootError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::InvalidPath(source) => Some(source),
            Self::Sentinel(source) => Some(source),
            Self::Settings(source) => Some(source),
            #[cfg(debug_assertions)]
            Self::RootLimit(source) => Some(source),
            Self::VolumeNotMounted { .. } | Self::NotADirectory { .. } | Self::Rescan(_) => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LibraryRoot {
    pub key: String,
    pub label: String,
    pub path: String,
    pub available: bool,
    pub playlist_count: usize,
    pub track_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlaylistSummary {
    pub id: String,
    pub root_key: String,
    pub name: String,
    pub rel_path: String,
    pub track_count: usize,
    pub total_duration_secs: f64,
    pub total_size_bytes: u64,
    pub lossless_count: usize,
    pub lossless_pct: u32,
    pub updated_at: Option<String>,
    pub artwork_track_ids: Vec<String>,
    pub formats: BTreeMap<String, usize>,
}

/// Whether a shown key or BPM came from the file's tag or from analysis.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ValueSource {
    Tag,
    Analysis,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackKey {
    /// Camelot key, "1A" to "12B".
    pub camelot: String,
    pub source: ValueSource,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TrackBpm {
    /// Unrounded; the webview rounds it for display.
    pub value: f32,
    pub source: ValueSource,
}

/// Whether a track needs analysis for its key or BPM, and how its last analysis ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AnalysisState {
    /// Both a key tag and a BPM tag parse.
    NotNeeded,
    Queued,
    Done,
    Failed,
    Unsupported,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Track {
    pub id: String,
    pub root_key: String,
    pub playlist_id: String,
    pub playlist_name: String,
    pub rel_path: String,
    pub filename: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub track_number: Option<u32>,
    pub duration_secs: f64,
    pub size_bytes: u64,
    pub format: String,
    pub mime_type: String,
    pub bitrate: Option<u32>,
    pub sample_rate: Option<u32>,
    pub bit_depth: Option<u32>,
    pub has_artwork: bool,
    pub lossless: bool,
    pub mtime_ns: i64,
    pub added_at: Option<String>,
    pub key: Option<TrackKey>,
    pub bpm: Option<TrackBpm>,
    pub analysis: AnalysisState,
    /// Custom tag IDs in tag ID order.
    pub tag_ids: Vec<i64>,
}

/// One folder of the folder tree. A library root's own node has `rel_path` "" and an ID equal
/// to its loose tracks playlist ID.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FolderNode {
    pub id: String,
    pub root_key: String,
    pub parent_id: Option<String>,
    pub name: String,
    pub rel_path: String,
    /// Audio files directly inside the folder.
    pub track_count: usize,
    /// Audio files inside the folder and its subfolders.
    pub total_track_count: usize,
    pub is_root: bool,
}

/// A renamed folder and the ID changes of every folder and track inside it, itself included.
#[derive(Debug, Clone, Serialize)]
pub struct FolderRenameOutcome {
    pub folder: FolderNode,
    pub folder_ids: Vec<IdChange>,
    pub track_ids: Vec<IdChange>,
}

/// The library root a folder belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LibraryRootKind {
    Dest,
    Share,
}

/// Where an indexed folder is, from [`LibraryState::resolve_folder_location`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedFolderLocation {
    pub root_kind: LibraryRootKind,
    pub root_key: String,
    /// The folder's path relative to its library root, "" for the root itself.
    pub rel_path: String,
    /// Whether the folder sits directly under the dest root, where source folders live.
    pub is_top_level_dest_folder: bool,
    /// Path on disk, with the file system's own Unicode form.
    pub abs_path: PathBuf,
}

/// Errors of [`LibraryState::resolve_folder_location`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LibraryFolderError {
    /// No indexed folder has this folder ID, and no folder rename replaced it. A library
    /// that has not been scanned yet has no indexed folders.
    FolderNotFound { folder_id: String },
    /// A panic poisoned the library snapshot lock.
    SnapshotLockPoisoned,
}

impl fmt::Display for LibraryFolderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FolderNotFound { folder_id } => write!(f, "Folder not found: {folder_id}"),
            Self::SnapshotLockPoisoned => write!(f, "library snapshot lock poisoned"),
        }
    }
}

impl Error for LibraryFolderError {}

/// Why one track of a move stayed where it was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MoveFailureReason {
    NameTaken,
    CrossVolume,
    NotFound,
    PermissionDenied,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MoveFailure {
    pub track_id: String,
    pub reason: MoveFailureReason,
    pub message: String,
}

/// The tracks a move put in the target folder, with their new track IDs, and the tracks it
/// could not move. A track already in the target folder is in neither list.
#[derive(Debug, Clone, Serialize)]
pub struct MoveOutcome {
    pub moved: Vec<IdChange>,
    pub failed: Vec<MoveFailure>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlaylistDetail {
    pub playlist: PlaylistSummary,
    pub tracks: Vec<Track>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RescanResult {
    pub playlists: usize,
    pub tracks: usize,
}

#[derive(Debug, Clone)]
pub struct ResolvedTrackFile {
    pub abs_path: PathBuf,
    pub mime_type: String,
    pub root_key: String,
    pub rel_path: String,
    pub size_bytes: u64,
    pub mtime_ns: i64,
}

#[derive(Debug, Clone)]
struct RootSpec {
    key: String,
    label: String,
    path: PathBuf,
    exclude_dir_name_ci: Option<String>,
    exclude_abs_path: Option<PathBuf>,
}

#[derive(Debug, Default)]
struct LibrarySnapshot {
    scanned: bool,
    last_scan: Option<Instant>,
    /// The last walk of each library root, kept so the index can be rebuilt without a disk walk.
    walks: Vec<RootWalk>,
    index: LibraryIndex,
    /// Track IDs and folder IDs that folder renames replaced. Scans keep them.
    aliases: IdAliases,
}

impl LibrarySnapshot {
    /// The current ID of a track ID or folder ID: the ID itself, or the ID a rename replaced
    /// it with.
    fn current_id<'a>(&'a self, id: &'a str) -> &'a str {
        self.aliases.resolve(id).unwrap_or(id)
    }

    /// The indexed track of a track ID, checking the index first, then the ID aliases.
    fn track(&self, track_id: &str) -> Option<&IndexedTrack> {
        self.index
            .tracks_by_id
            .get(track_id)
            .or_else(|| self.index.tracks_by_id.get(self.current_id(track_id)))
    }
}

/// Returns whether a configured root directory is actually available to scan.
/// For paths under `/Volumes/<vol>`, requires BOTH the external volume to be genuinely mounted
/// (`st_dev != /`) AND the target directory to exist.
pub fn is_root_available(path: &Path) -> bool {
    if let Some(vol_root) = file_ops::volume_mount_point(path) {
        if !file_ops::is_volume_mounted(&vol_root) {
            return false;
        }
    }
    if !path.is_dir() {
        return false;
    }
    if let Ok(canonical) = fs::canonicalize(path) {
        if let Some(vol_root) = file_ops::volume_mount_point(&canonical) {
            if !file_ops::is_volume_mounted(&vol_root) {
                return false;
            }
        }
    }
    true
}

/// Sniff strictly allowed raster image magic bytes (JPEG, PNG, GIF87a/89a, WebP).
/// Never trusts tag-declared MIME types and returns `None` for HTML, SVG, or unknown bytes.
pub fn sniff_safe_image_mime(bytes: &[u8]) -> Option<&'static str> {
    if bytes.len() >= 3 && bytes[0] == 0xFF && bytes[1] == 0xD8 && bytes[2] == 0xFF {
        Some("image/jpeg")
    } else if bytes.len() >= 8 && &bytes[..8] == b"\x89PNG\r\n\x1a\n" {
        Some("image/png")
    } else if bytes.len() >= 6 && (&bytes[..6] == b"GIF87a" || &bytes[..6] == b"GIF89a") {
        Some("image/gif")
    } else if bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        Some("image/webp")
    } else {
        None
    }
}

fn root_label(path: &Path) -> String {
    path.file_name()
        .and_then(|n| n.to_str())
        .filter(|n| !n.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| path.to_string_lossy().into_owned())
}

fn root_specs_from(roots: &LibraryRoots) -> Vec<RootSpec> {
    let mut specs = Vec::new();
    let mut dest_canon_and_name: Option<(PathBuf, String)> = None;

    if let Some(dest) = &roots.dest {
        let dest_path = dest.path.as_path().to_path_buf();
        let dest_label = root_label(&dest_path);
        let dest_canon = dest_path
            .canonicalize()
            .unwrap_or_else(|_| dest_path.clone());
        dest_canon_and_name = Some((dest_canon, dest_label.clone()));
        specs.push(RootSpec {
            key: "dest".to_string(),
            label: dest_label,
            path: dest_path,
            exclude_dir_name_ci: None,
            exclude_abs_path: None,
        });
    }

    if let Some(share) = &roots.share {
        let share_path = share.as_path().to_path_buf();
        let share_canon = share_path
            .canonicalize()
            .unwrap_or_else(|_| share_path.clone());

        let same_as_dest = dest_canon_and_name
            .as_ref()
            .is_some_and(|(dest_canon, _)| *dest_canon == share_canon);
        if !same_as_dest {
            let (exclude_dir_name_ci, exclude_abs_path) = match &dest_canon_and_name {
                Some((dest_canon, dest_name)) if dest_canon.starts_with(&share_canon) => {
                    let direct_child = dest_canon.parent() == Some(share_canon.as_path());
                    (
                        direct_child.then(|| dest_name.to_lowercase()),
                        Some(dest_canon.clone()),
                    )
                }
                _ => (None, None),
            };
            specs.push(RootSpec {
                key: "share".to_string(),
                label: root_label(&share_path),
                path: share_path,
                exclude_dir_name_ci,
                exclude_abs_path,
            });
        }
    }

    specs
}

/// Thread-safe local library manager for the Tauri desktop app.
pub struct LibraryState {
    data_dir: PathBuf,
    cache_db_path: PathBuf,
    settings: SettingsStore,
    snapshot: RwLock<LibrarySnapshot>,
    index_lock: Mutex<()>,
    observer: Arc<dyn LibraryObserver>,
    db: LibraryDb,
    /// The file ID the audio server last resolved a stream for, or 0. A fill-empty write never
    /// replaces this file. The pin moves only when another track streams.
    playback_pin: AtomicI64,
    temp_dirs: RwLock<TempDirs>,
    /// None sends tracks moved to the Trash to the macOS Trash. Tests point it into their own temp folder.
    trash_dir: RwLock<Option<PathBuf>>,
}

/// Where fill-empty writes put their clones, and how old a leftover clone must be before the
/// startup scan deletes it.
#[derive(Debug, Clone)]
struct TempDirs {
    /// None puts clones in the resolved fill-empty temp folder for the file's volume and
    /// `data_dir`. Tests point it into their own temp folder.
    #[cfg(any(test, feature = "test-support"))]
    dir: Option<PathBuf>,
    stale_after: Duration,
}

/// Leftover clones older than this are deleted at startup. A write takes well under a second.
const STALE_TEMP_AGE: Duration = Duration::from_secs(10 * 60);

impl LibraryState {
    /// `app_db` is the shared app database, which lives in `data_dir` because custom tags and
    /// settings cannot be rebuilt. `cache_db_path` holds only rebuildable caches.
    pub fn new(
        data_dir: PathBuf,
        cache_db_path: PathBuf,
        app_db: Arc<AppDb>,
        observer: Arc<dyn LibraryObserver>,
    ) -> Result<Arc<Self>, String> {
        let settings = SettingsStore::new(Arc::clone(&app_db));
        Self::new_with_settings(data_dir, cache_db_path, app_db, settings, observer)
    }

    #[cfg(all(debug_assertions, test))]
    fn new_with_root_limit(
        data_dir: PathBuf,
        cache_db_path: PathBuf,
        app_db: Arc<AppDb>,
        observer: Arc<dyn LibraryObserver>,
        root_limit: Option<VerifyRootLimit>,
    ) -> Result<Arc<Self>, String> {
        let settings = SettingsStore::new_with_root_limit(Arc::clone(&app_db), root_limit);
        Self::new_with_settings(data_dir, cache_db_path, app_db, settings, observer)
    }

    fn new_with_settings(
        data_dir: PathBuf,
        cache_db_path: PathBuf,
        app_db: Arc<AppDb>,
        settings: SettingsStore,
        observer: Arc<dyn LibraryObserver>,
    ) -> Result<Arc<Self>, String> {
        fs::create_dir_all(&data_dir)
            .map_err(|e| format!("failed to create data dir {}: {e}", data_dir.display()))?;
        if let Some(parent) = cache_db_path.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| format!("failed to create cache dir {}: {e}", parent.display()))?;
        }

        init_meta_cache_db(&cache_db_path)?;
        let db = LibraryDb::new(app_db);

        Ok(Arc::new(Self {
            data_dir,
            cache_db_path,
            settings,
            snapshot: RwLock::new(LibrarySnapshot::default()),
            index_lock: Mutex::new(()),
            observer,
            db,
            playback_pin: AtomicI64::new(0),
            temp_dirs: RwLock::new(TempDirs {
                #[cfg(any(test, feature = "test-support"))]
                dir: None,
                stale_after: STALE_TEMP_AGE,
            }),
            trash_dir: RwLock::new(None),
        }))
    }

    #[cfg(debug_assertions)]
    pub fn verify_root_limit_status(&self) -> VerifyRootLimitStatus {
        self.settings
            .verify_root_limit()
            .map(VerifyRootLimit::status_snapshot)
            .unwrap_or_else(VerifyRootLimitStatus::inactive)
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn get_root_config(&self) -> Result<LibraryRootConfig, LibraryRootError> {
        let roots = self.settings.library_roots()?;
        let dest_available = roots.is_dest_available();
        Ok(LibraryRootConfig {
            dest_root: roots
                .dest_path()
                .map(|p| p.as_path().to_string_lossy().into_owned()),
            share_root: roots
                .share_path()
                .map(|p| p.as_path().to_string_lossy().into_owned()),
            dest_available,
        })
    }

    fn resolve_checked_root_path(&self, candidate: PathBuf) -> Result<PathBuf, LibraryRootError> {
        #[cfg(debug_assertions)]
        let limit_canonical = self.settings.check_root_limit_path(&candidate)?;
        if let Some(mount_point) = file_ops::volume_mount_point(&candidate) {
            if !file_ops::is_volume_mounted(&mount_point) {
                return Err(LibraryRootError::VolumeNotMounted {
                    mount_point,
                    path: candidate,
                });
            }
        }
        if !candidate.is_dir() {
            return Err(LibraryRootError::NotADirectory { path: candidate });
        }

        #[cfg(debug_assertions)]
        let canonical = match limit_canonical {
            Some(path) => path,
            None => candidate.canonicalize().unwrap_or(candidate),
        };
        #[cfg(not(debug_assertions))]
        let canonical = candidate.canonicalize().unwrap_or(candidate);

        if let Some(mount_point) = file_ops::volume_mount_point(&canonical) {
            if !file_ops::is_volume_mounted(&mount_point) {
                return Err(LibraryRootError::VolumeNotMounted {
                    mount_point,
                    path: canonical,
                });
            }
        }
        Ok(canonical)
    }

    pub fn set_library_root(&self, new_path: String) -> Result<RescanResult, LibraryRootError> {
        #[cfg(debug_assertions)]
        self.settings.check_root_limit_valid()?;
        let candidate = DestRootPath::parse(&new_path)?;
        let canonical = self.resolve_checked_root_path(candidate.into_path_buf())?;
        let dest_root = DestRootPath::from_path(canonical)?;
        let sentinel = dest_sentinel::adopt_or_create(&dest_root)?.into_sentinel();

        self.settings
            .set_dest_root(&dest_root, &sentinel.volume_uuid)?;

        self.rescan(None).map_err(LibraryRootError::Rescan)
    }

    pub fn set_share_root(
        &self,
        new_path: Option<String>,
    ) -> Result<RescanResult, LibraryRootError> {
        #[cfg(debug_assertions)]
        self.settings.check_root_limit_valid()?;
        let share_root = match new_path {
            None => None,
            Some(raw) => {
                let candidate = ShareRootPath::parse(&raw)?;
                let canonical = self.resolve_checked_root_path(candidate.into_path_buf())?;
                Some(ShareRootPath::from_path(canonical)?)
            }
        };

        self.settings.set_share_root(share_root.as_ref())?;

        self.rescan(None).map_err(LibraryRootError::Rescan)
    }

    pub fn ensure_scanned(&self) -> Result<(), String> {
        if self.snapshot.read().map(|s| s.scanned).unwrap_or(false) {
            return Ok(());
        }
        let guard = self
            .index_lock
            .lock()
            .map_err(|_| "library index lock poisoned".to_string())?;
        // Double-check after acquiring index_lock so concurrent startup callers never duplicate the walk.
        if self.snapshot.read().map(|s| s.scanned).unwrap_or(false) {
            return Ok(());
        }
        self.rescan_locked(&guard, None).map(|_| ())
    }

    /// Walk the library roots again and report a `rescan` change once the index lock is free.
    pub fn rescan(&self, root_key_filter: Option<&str>) -> Result<RescanResult, String> {
        let result = {
            let guard = self
                .index_lock
                .lock()
                .map_err(|_| "library index lock poisoned".to_string())?;
            self.rescan_locked(&guard, root_key_filter)?
        };
        self.observer.changed(LibraryChange::rescan());
        Ok(result)
    }

    fn rescan_locked(
        &self,
        _index_guard: &MutexGuard<'_, ()>,
        root_key_filter: Option<&str>,
    ) -> Result<RescanResult, String> {
        let is_scanned = |key: &str| root_key_filter.map(|k| k == key).unwrap_or(true);

        // Preserve untouched roots when a single root_key is explicitly requested:
        // their last walk is indexed again without a disk walk.
        let mut previous_walks: HashMap<String, RootWalk> = HashMap::new();
        if root_key_filter.is_some() {
            if let Ok(prev) = self.snapshot.read() {
                for walk in prev.walks.iter().filter(|w| !is_scanned(&w.spec.key)) {
                    previous_walks.insert(walk.spec.key.clone(), walk.clone());
                }
            }
        }

        let roots = self.settings.library_roots().map_err(|e| e.to_string())?;
        let dest_available = roots.is_dest_available();
        let specs_with_avail: Vec<(RootSpec, bool)> = root_specs_from(&roots)
            .into_iter()
            .map(|spec| {
                let available = if spec.key == "dest" {
                    dest_available
                } else {
                    is_root_available(&spec.path)
                };
                (spec, available)
            })
            .collect();

        let first_scan = !self.snapshot.read().map(|s| s.scanned).unwrap_or(false);
        if first_scan {
            let available_specs: Vec<&RootSpec> = specs_with_avail
                .iter()
                .filter_map(|(spec, available)| available.then_some(spec))
                .collect();
            self.sweep_temp_dirs(&available_specs);
        }

        let mut walks = Vec::with_capacity(specs_with_avail.len());
        let mut walked_now = Vec::with_capacity(specs_with_avail.len());
        for (spec, available) in specs_with_avail {
            walked_now.push(available && is_scanned(&spec.key));
            let walk = if !is_scanned(&spec.key) {
                let (files, folders) = previous_walks
                    .remove(&spec.key)
                    .map(|w| (w.files, w.folders))
                    .unwrap_or_default();
                RootWalk {
                    spec,
                    available,
                    files,
                    folders,
                }
            } else if available {
                walk_root(&spec, &self.cache_db_path)
            } else {
                RootWalk {
                    spec,
                    available: false,
                    files: Vec::new(),
                    folders: Vec::new(),
                }
            };
            walks.push(walk);
        }

        self.assign_file_ids(&mut walks, &walked_now);
        let facts = if walks.is_empty() {
            FileFacts::default()
        } else {
            self.file_facts()
        };
        let index = build_index(&walks, facts);
        let mut result = RescanResult {
            playlists: 0,
            tracks: 0,
        };
        for root in index.roots.iter().filter(|r| is_scanned(&r.key)) {
            result.playlists += root.playlist_count;
            result.tracks += root.track_count;
        }

        if let Ok(mut snap) = self.snapshot.write() {
            snap.scanned = true;
            snap.last_scan = Some(Instant::now());
            snap.walks = walks;
            snap.index = index;
        }

        Ok(result)
    }

    /// The stored analysis result of every file, for an index build. A failed read gives none.
    fn analysis_records(&self) -> AnalysisByFile {
        self.db.analysis_records().unwrap_or_else(|err| {
            tracing::warn!("analysis results not loaded: {err}");
            AnalysisByFile::new()
        })
    }

    /// Reconcile the roots walked just now against the app database and store each walked
    /// file's file ID. A failed reconcile leaves file IDs unset and the next scan retries.
    fn assign_file_ids(&self, walks: &mut [RootWalk], walked_now: &[bool]) {
        let root_paths: Vec<PathBuf> = walks.iter().map(|w| w.spec.path.clone()).collect();
        let walked: Vec<&mut RootWalk> = walks
            .iter_mut()
            .zip(walked_now)
            .filter_map(|(walk, &now)| now.then_some(walk))
            .collect();
        if walked.is_empty() {
            return;
        }

        let roots: Vec<WalkedRoot> = walked
            .iter()
            .map(|walk| {
                // Another library root inside this one, such as the dest root inside the share
                // root, is skipped by this root's walk.
                let mut excluded_dirs: Vec<String> = root_paths
                    .iter()
                    .filter(|p| **p != walk.spec.path && p.starts_with(&walk.spec.path))
                    .map(|p| nfc_path(p))
                    .collect();
                excluded_dirs.extend(walk.spec.exclude_abs_path.as_deref().map(nfc_path));
                WalkedRoot {
                    path: nfc_path(&walk.spec.path),
                    excluded_dirs,
                    files: walk
                        .files
                        .iter()
                        .map(|f| SeenFile {
                            abs_path: nfc_path(&f.abs_path),
                            inode: f.inode,
                            size_bytes: f.size_bytes,
                            mtime_ns: f.mtime_ns,
                        })
                        .collect(),
                }
            })
            .collect();

        match self.db.reconcile(&roots) {
            Ok(ids) => {
                for (walk, ids) in walked.into_iter().zip(ids) {
                    for (file, id) in walk.files.iter_mut().zip(ids) {
                        file.file_id = Some(id);
                    }
                }
            }
            Err(err) => tracing::warn!("file identity reconcile failed: {err}"),
        }
    }

    /// The custom tags of every file. A failed read shows no custom tags until the next
    /// index build.
    fn file_tag_ids(&self) -> TagIdsByFile {
        self.db.file_tag_ids().unwrap_or_else(|err| {
            tracing::warn!("custom tag read failed: {err}");
            TagIdsByFile::new()
        })
    }

    /// The custom tags and stored analysis results of every file, for an index build. Every
    /// rebuild loads both here.
    fn file_facts(&self) -> FileFacts {
        FileFacts {
            tag_ids: self.file_tag_ids(),
            analysis: self.analysis_records(),
        }
    }

    /// Build the index again from the last walks, without a disk walk, so tracks show the
    /// custom tags the app database holds now. Detected values come along from the stored
    /// analysis results.
    fn rebuild_index_locked(&self, _index_guard: &MutexGuard<'_, ()>) -> Result<(), String> {
        let facts = FileFacts {
            tag_ids: self.db.file_tag_ids()?,
            analysis: self.analysis_records(),
        };
        let index = {
            let snap = self
                .snapshot
                .read()
                .map_err(|_| "library snapshot lock poisoned".to_string())?;
            build_index(&snap.walks, facts)
        };
        self.snapshot
            .write()
            .map_err(|_| "library snapshot lock poisoned".to_string())?
            .index = index;
        Ok(())
    }

    /// Every custom tag with its track count, in name order.
    pub fn list_tags(&self) -> Result<Vec<CustomTag>, String> {
        self.db.list_tags()
    }

    pub fn create_tag(&self, name: &str, colour: Option<&str>) -> Result<CustomTag, String> {
        let tag = {
            let _index = self.lock_index()?;
            self.db.create_tag(name, colour)?
        };
        self.observer.changed(LibraryChange::tags(Vec::new()));
        Ok(tag)
    }

    pub fn rename_tag(&self, tag_id: i64, name: &str) -> Result<CustomTag, String> {
        let tag = {
            let _index = self.lock_index()?;
            self.db.rename_tag(tag_id, name)?
        };
        self.observer.changed(LibraryChange::tags(Vec::new()));
        Ok(tag)
    }

    pub fn recolour_tag(&self, tag_id: i64, colour: &str) -> Result<CustomTag, String> {
        let tag = {
            let _index = self.lock_index()?;
            self.db.recolour_tag(tag_id, colour)?
        };
        self.observer.changed(LibraryChange::tags(Vec::new()));
        Ok(tag)
    }

    /// Delete a custom tag and remove it from every track. The change carries the fresh
    /// records of the tracks that had it.
    pub fn delete_tag(&self, tag_id: i64) -> Result<(), String> {
        let untagged = {
            let guard = self.lock_index()?;
            let file_ids = self.db.delete_tag(tag_id)?;
            if file_ids.is_empty() {
                Vec::new()
            } else {
                self.rebuild_index_locked(&guard)?;
                let snap = self
                    .snapshot
                    .read()
                    .map_err(|_| "library snapshot lock poisoned".to_string())?;
                let mut tracks: Vec<Track> = snap
                    .index
                    .tracks_by_id
                    .values()
                    .filter(|it| it.file_id.is_some_and(|id| file_ids.contains(&id)))
                    .map(|it| it.track.clone())
                    .collect();
                tracks.sort_by(|a, b| a.id.cmp(&b.id));
                tracks
            }
        };
        self.observer.changed(LibraryChange::tags(untagged));
        Ok(())
    }

    /// Add the custom tags `add` to every track of `track_ids` and remove the custom tags
    /// `remove`, in one step, and return the fresh records in the order of `track_ids`. The
    /// change carries the records of the tracks whose custom tags changed. A track ID that a
    /// move or folder rename replaced finds the track through its ID alias. An unknown track
    /// or custom tag changes nothing.
    pub fn set_track_tags(
        &self,
        track_ids: &[String],
        add: &[i64],
        remove: &[i64],
    ) -> Result<Vec<Track>, String> {
        self.ensure_scanned()?;
        let (fresh, changed) = {
            let guard = self.lock_index()?;
            let (file_ids, before) = {
                let snap = self
                    .snapshot
                    .read()
                    .map_err(|_| "library snapshot lock poisoned".to_string())?;
                let mut file_ids = Vec::with_capacity(track_ids.len());
                let mut before = HashMap::with_capacity(track_ids.len());
                for track_id in track_ids {
                    let it = is_valid_hex_id(track_id)
                        .then(|| snap.track(track_id))
                        .flatten()
                        .ok_or_else(|| format!("Track not found: {track_id}"))?;
                    let file_id = it.file_id.ok_or_else(|| {
                        format!(
                            "\"{}\" is not ready for custom tags yet. Rescan the library and try again",
                            it.track.title
                        )
                    })?;
                    file_ids.push(file_id);
                    before.insert(it.track.id.clone(), it.track.tag_ids.clone());
                }
                (file_ids, before)
            };
            self.db.set_file_tags(&file_ids, add, remove)?;
            self.rebuild_index_locked(&guard)?;

            let snap = self
                .snapshot
                .read()
                .map_err(|_| "library snapshot lock poisoned".to_string())?;
            let fresh: Vec<Track> = track_ids
                .iter()
                .filter_map(|id| snap.track(id))
                .map(|it| it.track.clone())
                .collect();
            let changed = fresh
                .iter()
                .filter(|t| before.get(t.id.as_str()) != Some(&t.tag_ids))
                .cloned()
                .collect();
            (fresh, changed)
        };
        self.observer.changed(LibraryChange::tags(changed));
        Ok(fresh)
    }

    /// Files that need analysis, in library order: playlist order, then track order. A file
    /// needs analysis when its analysis state is `queued`, or when its stored analyzer ID for a
    /// value it lacks a tag for differs from the current one. A BPM tag that still holds the
    /// BPM the app wrote counts as lacking while that BPM came from an older analyzer, so a
    /// new tempo-cnn may replace it (ADR 0003). File IDs in `exclude` are left out.
    pub fn analysis_backlog(&self, limit: usize, exclude: &HashSet<i64>) -> Vec<AnalysisJob> {
        let _ = self.ensure_scanned();
        let Ok(snap) = self.snapshot.read() else {
            return Vec::new();
        };
        let index = &snap.index;
        index
            .playlist_order
            .iter()
            .filter_map(|id| index.playlists_by_id.get(id))
            .flat_map(|pl| &pl.track_ids)
            .filter_map(|tid| index.tracks_by_id.get(tid))
            .filter_map(|it| {
                let file_id = it.file_id.filter(|id| !exclude.contains(id))?;
                let (needs_key, lacks_bpm) = lacks_tags(it);
                let record = index.analysis.get(&file_id);
                let rewrite_bpm = record.is_some_and(|r| {
                    r.bpm_analyzer != BPM_ANALYZER_ID && holds_written_bpm(it, r.written_bpm)
                });
                let needs_bpm = lacks_bpm || rewrite_bpm;
                let stale = |needed: bool, stored: &str, current: &str| needed && stored != current;
                let in_backlog = match record {
                    _ if !needs_key && !needs_bpm => false,
                    None => true,
                    Some(r) => {
                        stale(needs_key, &r.key_analyzer, KEY_ANALYZER_ID)
                            || stale(needs_bpm, &r.bpm_analyzer, BPM_ANALYZER_ID)
                    }
                };
                in_backlog.then(|| AnalysisJob {
                    file_id,
                    abs_path: it.abs_path.clone(),
                    needs_key,
                    needs_bpm,
                })
            })
            .take(limit)
            .collect()
    }

    /// Store an analysis result by file ID and report an `analysis` change with the fresh
    /// track. `Retry` stores nothing. A file moved after the job started keeps the result. The
    /// fill-empty write turns pending when analysis found a value the file has no tag for, or a
    /// BPM for a BPM tag that still holds the BPM the app wrote.
    pub fn record_analysis(
        &self,
        job: &AnalysisJob,
        outcome: AnalysisOutcome,
    ) -> Result<(), String> {
        let (status, key, bpm, error) = match outcome {
            AnalysisOutcome::Retry => return Ok(()),
            AnalysisOutcome::Done { key, bpm } => (AnalysisStatus::Done, key, bpm, None),
            AnalysisOutcome::Failed(message) => (AnalysisStatus::Failed, None, None, Some(message)),
            AnalysisOutcome::Unsupported => (AnalysisStatus::Unsupported, None, None, None),
        };
        let analyzer_id = |needed: bool, id: &str| {
            if needed {
                id.to_string()
            } else {
                String::new()
            }
        };
        let mut record = AnalysisRecord {
            status,
            key_camelot: key.map(|k| k.code()),
            bpm,
            key_analyzer: analyzer_id(job.needs_key, KEY_ANALYZER_ID),
            bpm_analyzer: analyzer_id(job.needs_bpm, BPM_ANALYZER_ID),
            written_bpm: None,
        };

        let track = {
            let _index = self.lock_index()?;
            let (lacks_key, takes_bpm) = match self.snapshot.read() {
                Ok(snap) => {
                    record.written_bpm = snap
                        .index
                        .analysis
                        .get(&job.file_id)
                        .and_then(|r| r.written_bpm);
                    snap.index
                        .tracks_by_id
                        .values()
                        .find(|it| it.file_id == Some(job.file_id))
                        .map(|it| {
                            let (lacks_key, lacks_bpm) = lacks_tags(it);
                            (
                                lacks_key,
                                lacks_bpm || holds_written_bpm(it, record.written_bpm),
                            )
                        })
                        .unwrap_or((job.needs_key, job.needs_bpm))
                }
                Err(_) => (job.needs_key, job.needs_bpm),
            };
            let fill_empty_write = if (lacks_key && record.key_camelot.is_some())
                || (takes_bpm && record.bpm.is_some())
            {
                FillEmptyWrite::Pending
            } else {
                FillEmptyWrite::NotNeeded
            };
            self.db
                .store_analysis(job.file_id, &record, error.as_deref(), fill_empty_write)?;
            let mut snap = self
                .snapshot
                .write()
                .map_err(|_| "library snapshot lock poisoned".to_string())?;
            snap.index.record_analysis(job.file_id, record)
        };

        if let Some(track) = track {
            self.observer.changed(LibraryChange {
                reason: ChangeReason::Analysis,
                track_ids: Vec::new(),
                folder_ids: Vec::new(),
                tracks: vec![track],
                folder_renames: Vec::new(),
            });
        }
        Ok(())
    }

    fn lock_index(&self) -> Result<MutexGuard<'_, ()>, String> {
        self.index_lock
            .lock()
            .map_err(|_| "library index lock poisoned".to_string())
    }

    /// The file ID of a track, for tests that check file identity.
    #[cfg(test)]
    fn file_id(&self, track_id: &str) -> Option<i64> {
        let snap = self.snapshot.read().ok()?;
        snap.index.tracks_by_id.get(track_id)?.file_id
    }

    /// File IDs of vanished files, for tests that check file identity.
    #[cfg(test)]
    fn vanished_file_ids(&self) -> Vec<i64> {
        self.db.vanished_file_ids().unwrap()
    }

    /// Where the folder `folder_id`, or the folder a rename gave a new ID, is now: its library
    /// root, its relative and absolute path, and whether it sits directly under the dest root.
    /// It reads the library index only: it never scans, takes the index lock, or writes to
    /// disk or a database.
    pub fn resolve_folder_location(
        &self,
        folder_id: &str,
    ) -> Result<ResolvedFolderLocation, LibraryFolderError> {
        let not_found = || LibraryFolderError::FolderNotFound {
            folder_id: folder_id.to_string(),
        };
        if !is_valid_hex_id(folder_id) {
            return Err(not_found());
        }
        let snap = self
            .snapshot
            .read()
            .map_err(|_| LibraryFolderError::SnapshotLockPoisoned)?;
        let folders = &snap.index.folders_by_id;
        let folder = folders
            .get(folder_id)
            .or_else(|| folders.get(snap.current_id(folder_id)))
            .ok_or_else(not_found)?;
        let root_kind = match folder.root_key.as_str() {
            "dest" => LibraryRootKind::Dest,
            "share" => LibraryRootKind::Share,
            _ => return Err(not_found()),
        };
        Ok(ResolvedFolderLocation {
            root_kind,
            root_key: folder.root_key.clone(),
            rel_path: folder.rel_path.clone(),
            is_top_level_dest_folder: root_kind == LibraryRootKind::Dest
                && !folder.rel_path.is_empty()
                && !folder.rel_path.contains('/'),
            abs_path: folder.abs_dir.clone(),
        })
    }

    pub fn list_roots(&self) -> Result<Vec<LibraryRoot>, String> {
        self.ensure_scanned()?;
        let snap = self
            .snapshot
            .read()
            .map_err(|_| "library snapshot lock poisoned".to_string())?;
        Ok(snap.index.roots.clone())
    }

    pub fn list_playlists(&self, root_key: Option<&str>) -> Result<Vec<PlaylistSummary>, String> {
        self.ensure_scanned()?;
        let snap = self
            .snapshot
            .read()
            .map_err(|_| "library snapshot lock poisoned".to_string())?;
        let out = snap
            .index
            .playlist_order
            .iter()
            .filter_map(|id| snap.index.playlists_by_id.get(id))
            .filter(|pl| root_key.map(|k| pl.summary.root_key == k).unwrap_or(true))
            .map(|pl| pl.summary.clone())
            .collect();
        Ok(out)
    }

    /// Every track in crate order, or only the tracks of the library root `root_key`.
    pub fn list_tracks(&self, root_key: Option<&str>) -> Result<Vec<Track>, String> {
        self.ensure_scanned()?;
        let snap = self
            .snapshot
            .read()
            .map_err(|_| "library snapshot lock poisoned".to_string())?;
        let out = snap
            .index
            .playlist_order
            .iter()
            .filter_map(|id| snap.index.playlists_by_id.get(id))
            .filter(|pl| root_key.map(|k| pl.summary.root_key == k).unwrap_or(true))
            .flat_map(|pl| &pl.track_ids)
            .filter_map(|tid| snap.index.tracks_by_id.get(tid))
            .map(|it| it.track.clone())
            .collect();
        Ok(out)
    }

    /// Every folder of both library roots, including empty ones: each root's node, then its
    /// folders by path, in root order.
    pub fn folder_tree(&self) -> Result<Vec<FolderNode>, String> {
        self.ensure_scanned()?;
        let snap = self
            .snapshot
            .read()
            .map_err(|_| "library snapshot lock poisoned".to_string())?;
        Ok(snap.index.folder_tree())
    }

    /// The playlist of a folder ID. A renamed folder's old ID returns the folder under its
    /// new ID.
    pub fn get_playlist(&self, playlist_id: &str) -> Result<PlaylistDetail, String> {
        if !is_valid_hex_id(playlist_id) {
            return Err(format!("Playlist not found: {playlist_id}"));
        }
        self.ensure_scanned()?;
        if let Some(detail) = self.lookup_playlist_in_snapshot(playlist_id) {
            return Ok(detail);
        }

        // Cache-miss fallback: if not scanned recently, try one fresh rescan before returning error.
        let should_rescan = self
            .snapshot
            .read()
            .ok()
            .and_then(|s| s.last_scan)
            .map(|t| t.elapsed().as_secs() >= 5)
            .unwrap_or(true);
        if should_rescan {
            let _ = self.rescan(None);
            if let Some(detail) = self.lookup_playlist_in_snapshot(playlist_id) {
                return Ok(detail);
            }
        }

        Err(format!("Playlist not found: {playlist_id}"))
    }

    fn lookup_playlist_in_snapshot(&self, playlist_id: &str) -> Option<PlaylistDetail> {
        let snap = self.snapshot.read().ok()?;
        Self::playlist_in_index(&snap.index, playlist_id)
            .or_else(|| Self::playlist_in_index(&snap.index, snap.current_id(playlist_id)))
    }

    fn playlist_in_index(index: &LibraryIndex, playlist_id: &str) -> Option<PlaylistDetail> {
        let Some(pl) = index
            .playlists_by_id
            .get(playlist_id)
            .or_else(|| index.nested_playlists_by_id.get(playlist_id))
        else {
            // A folder with no audio is not a playlist yet, so it opens as an empty one.
            return index
                .empty_folder_playlist(playlist_id)
                .map(|playlist| PlaylistDetail {
                    playlist,
                    tracks: Vec::new(),
                });
        };
        let tracks = pl
            .track_ids
            .iter()
            .filter_map(|tid| index.tracks_by_id.get(tid).map(|it| it.track.clone()))
            .collect();
        Some(PlaylistDetail {
            playlist: pl.summary.clone(),
            tracks,
        })
    }

    /// The track of a track ID. A renamed folder's track also answers to its old ID.
    pub fn get_track(&self, track_id: &str) -> Result<Option<Track>, String> {
        if !is_valid_hex_id(track_id) {
            return Ok(None);
        }
        self.ensure_scanned()?;
        if let Ok(snap) = self.snapshot.read() {
            if let Some(it) = snap.track(track_id) {
                return Ok(Some(it.track.clone()));
            }
        }

        // On miss (e.g. freshly delivered track), rescan if snapshot is > 5s old
        let should_rescan = self
            .snapshot
            .read()
            .ok()
            .and_then(|s| s.last_scan)
            .map(|t| t.elapsed().as_secs() >= 5)
            .unwrap_or(true);
        if should_rescan {
            let _ = self.rescan(None);
            if let Ok(snap) = self.snapshot.read() {
                if let Some(it) = snap.track(track_id) {
                    return Ok(Some(it.track.clone()));
                }
            }
        }

        Ok(None)
    }

    pub fn search_tracks(&self, query: &str, root_key: Option<&str>) -> Result<Vec<Track>, String> {
        self.ensure_scanned()?;
        let q = query.trim().to_lowercase();
        if q.is_empty() {
            return Ok(Vec::new());
        }

        let terms: Vec<&str> = q.split_whitespace().collect();
        let snap = self
            .snapshot
            .read()
            .map_err(|_| "library snapshot lock poisoned".to_string())?;

        let mut matches: Vec<Track> = snap
            .index
            .tracks_by_id
            .values()
            .filter(|it| root_key.map(|k| it.track.root_key == k).unwrap_or(true))
            .filter(|it| {
                let hay = format!(
                    "{} {} {} {} {}",
                    it.track.title.to_lowercase(),
                    it.track.artist.to_lowercase(),
                    it.track.album.to_lowercase(),
                    it.track.playlist_name.to_lowercase(),
                    it.track.filename.to_lowercase()
                );
                terms.iter().all(|term| hay.contains(term))
            })
            .map(|it| it.track.clone())
            .collect();

        matches.sort_by(|a, b| {
            a.artist
                .to_lowercase()
                .cmp(&b.artist.to_lowercase())
                .then_with(|| a.title.to_lowercase().cmp(&b.title.to_lowercase()))
        });
        matches.truncate(200);
        Ok(matches)
    }

    /// Resolve a `track_id`, or the old ID of a track whose folder was renamed, to its on-disk
    /// file path and explicit audio MIME type.
    pub fn resolve_track_path(&self, track_id: &str) -> Option<ResolvedTrackFile> {
        if !is_valid_hex_id(track_id) {
            return None;
        }
        let _ = self.ensure_scanned();
        let snap = self.snapshot.read().ok()?;
        snap.track(track_id).map(resolved_file)
    }

    /// Resolve a track ID for the audio server's stream route. It follows ID aliases, so the
    /// audio element keeps playing from the URL it started with after a folder rename. The
    /// audio server ONLY ever calls this; it never accepts raw paths from HTTP clients.
    ///
    /// It also moves the playback pin to the track's file. The pin is stored while the
    /// snapshot read lock is held, and a fill-empty commit reads it under the write lock, so
    /// no stream can resolve the file between that check and the rename.
    pub fn resolve_stream(&self, track_id: &str) -> Option<ResolvedTrackFile> {
        if !is_valid_hex_id(track_id) {
            return None;
        }
        let _ = self.ensure_scanned();
        let snap = self.snapshot.read().ok()?;
        let it = snap.track(track_id)?;
        if let Some(file_id) = it.file_id {
            self.playback_pin.store(file_id, Ordering::SeqCst);
        }
        Some(resolved_file(it))
    }

    /// Extract embedded cover artwork bytes + confirmed magic-byte MIME type on demand.
    /// NEVER trusts the tag's declared MIME type; returns `None` if bytes fail magic-byte validation.
    pub fn read_artwork(&self, track_id: &str) -> Option<(Vec<u8>, String)> {
        let resolved = self.resolve_track_path(track_id)?;
        let tagged = Probe::open(&resolved.abs_path)
            .ok()
            .and_then(|p| p.guess_file_type().ok())
            .and_then(|p| p.read().ok())
            .or_else(|| lofty::read_from_path(&resolved.abs_path).ok())?;

        // Prefer Front Cover with valid image magic bytes; fall back to first valid embedded picture.
        let mut front_candidate: Option<(Vec<u8>, &'static str)> = None;
        let mut fallback_candidate: Option<(Vec<u8>, &'static str)> = None;

        for picture in tagged.tags().iter().flat_map(|t| t.pictures().iter()) {
            let data = picture.data();
            let Some(mime) = sniff_safe_image_mime(data) else {
                continue;
            };
            if picture.pic_type() == PictureType::CoverFront {
                front_candidate = Some((data.to_vec(), mime));
                break;
            }
            if fallback_candidate.is_none() {
                fallback_candidate = Some((data.to_vec(), mime));
            }
        }

        front_candidate
            .or(fallback_candidate)
            .map(|(data, mime)| (data, mime.to_string()))
    }

    /// Resolve a Finder reveal target strictly from an indexed 16-hex `playlist_id`
    /// (top-level crate, nested album folder or any folder, including an empty one) or
    /// `track_id`.
    /// Never accepts arbitrary filesystem paths or ambiguous bare folder names.
    pub fn resolve_reveal_path(&self, target: &str) -> Option<PathBuf> {
        let trimmed = target.trim();
        if !is_valid_hex_id(trimmed) {
            return None;
        }

        let _ = self.ensure_scanned();

        let snap = self.snapshot.read().ok()?;
        let trimmed = if snap.index.playlists_by_id.contains_key(trimmed)
            || snap.index.nested_playlists_by_id.contains_key(trimmed)
            || snap.index.folders_by_id.contains_key(trimmed)
            || snap.index.tracks_by_id.contains_key(trimmed)
        {
            trimmed
        } else {
            snap.current_id(trimmed)
        };
        if let Some(pl) = snap.index.playlists_by_id.get(trimmed) {
            if pl.abs_dir.exists() {
                return Some(pl.abs_dir.clone());
            }
        }
        if let Some(pl) = snap.index.nested_playlists_by_id.get(trimmed) {
            if pl.abs_dir.exists() {
                return Some(pl.abs_dir.clone());
            }
        }
        if let Some(folder) = snap.index.folders_by_id.get(trimmed) {
            if folder.abs_dir.exists() {
                return Some(folder.abs_dir.clone());
            }
        }
        if let Some(tr) = snap.index.tracks_by_id.get(trimmed) {
            if tr.abs_path.exists() {
                return Some(tr.abs_path.clone());
            }
        }
        None
    }
}

fn resolved_file(it: &IndexedTrack) -> ResolvedTrackFile {
    ResolvedTrackFile {
        abs_path: it.abs_path.clone(),
        mime_type: it.track.mime_type.clone(),
        root_key: it.track.root_key.clone(),
        rel_path: it.track.rel_path.clone(),
        size_bytes: it.track.size_bytes,
        mtime_ns: it.track.mtime_ns,
    }
}

/// Whether a track lacks a parseable key tag and a parseable BPM tag.
fn lacks_tags(it: &IndexedTrack) -> (bool, bool) {
    let from_tag = |source: Option<ValueSource>| source == Some(ValueSource::Tag);
    (
        !from_tag(it.track.key.as_ref().map(|k| k.source)),
        !from_tag(it.track.bpm.as_ref().map(|b| b.source)),
    )
}

/// Whether the track's BPM tag still holds `written_bpm`, the BPM the app wrote into the file.
fn holds_written_bpm(it: &IndexedTrack, written_bpm: Option<u16>) -> bool {
    let tag_bpm = it
        .track
        .bpm
        .as_ref()
        .filter(|b| b.source == ValueSource::Tag);
    matches!((tag_bpm, written_bpm), (Some(b), Some(w)) if b.value == f32::from(w))
}

/// A path as an NFC POSIX string, the form the app database stores.
fn nfc_path(path: &Path) -> String {
    path.to_string_lossy().nfc().collect()
}

#[cfg(test)]
type SingleRootScan = (
    Vec<IndexedPlaylist>,
    Vec<IndexedPlaylist>,
    Vec<IndexedTrack>,
);

/// Walk and index one library root, for tests that check a single root's playlists.
#[cfg(test)]
fn scan_single_root(spec: &RootSpec, cache_db_path: &Path) -> Result<SingleRootScan, String> {
    let index = build_index(&[walk_root(spec, cache_db_path)], FileFacts::default());
    Ok((
        index.playlists_by_id.into_values().collect(),
        index.nested_playlists_by_id.into_values().collect(),
        index.tracks_by_id.into_values().collect(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::{ChangeReason, IgnoringObserver, LibraryChange, LibraryObserver};
    use std::sync::{OnceLock, Weak};

    /// A library state whose app database sits inside `data_dir`.
    fn test_state(data_dir: PathBuf, cache_db_path: PathBuf) -> Arc<LibraryState> {
        let library_db_path = data_dir.join("library.db");
        let app_db = Arc::new(AppDb::open(&library_db_path, &[crate::core_migrations()]).unwrap());
        LibraryState::new(data_dir, cache_db_path, app_db, Arc::new(IgnoringObserver)).unwrap()
    }

    fn golden_wav() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav")
    }

    /// The file ID of every track, keyed by the track's relative path.
    fn file_ids(state: &LibraryState) -> BTreeMap<String, i64> {
        state
            .list_tracks(None)
            .unwrap()
            .into_iter()
            .map(|t| {
                let file_id = state.file_id(&t.id).expect("every track has a file ID");
                (t.rel_path, file_id)
            })
            .collect()
    }

    /// A temp folder with a dest root holding copies of the golden WAV at `rel_paths`.
    fn library_with(rel_paths: &[&str]) -> (tempfile::TempDir, PathBuf) {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_dir = tmp.path().join("MUSIC").join("SoulseekSync");
        for rel in rel_paths {
            let path = dest_dir.join(rel);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::copy(golden_wav(), path).unwrap();
        }
        fs::create_dir_all(&dest_dir).unwrap();
        (tmp, dest_dir)
    }

    fn state_in(tmp: &tempfile::TempDir) -> Arc<LibraryState> {
        test_state(
            tmp.path().to_path_buf(),
            tmp.path().join("library_cache.db"),
        )
    }

    #[test]
    fn a_file_keeps_its_file_id_across_rescans_and_restarts() {
        let (tmp, dest_dir) = library_with(&[
            "Harvey Bali/Alan Dixon - Street Player.wav",
            "Loose Artist - Root Cut.wav",
        ]);
        let state = state_in(&tmp);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();

        let first = file_ids(&state);
        assert_eq!(first.len(), 2);
        assert_ne!(
            first["Harvey Bali/Alan Dixon - Street Player.wav"],
            first["Loose Artist - Root Cut.wav"]
        );

        state.rescan(None).unwrap();
        assert_eq!(file_ids(&state), first);

        drop(state);
        let restarted = state_in(&tmp);
        assert_eq!(file_ids(&restarted), first);
    }

    #[test]
    fn a_file_moved_or_a_folder_renamed_outside_the_app_relinks_to_its_file_id() {
        let (tmp, dest_dir) = library_with(&[
            "Harvey Bali/Alan Dixon - Street Player.wav",
            "Harvey Bali/Folamour - Ono Waterfall.wav",
            "Loose Artist - Root Cut.wav",
        ]);
        // Each file needs its own size, so inode plus size tells them apart.
        for (i, rel) in [
            "Harvey Bali/Folamour - Ono Waterfall.wav",
            "Loose Artist - Root Cut.wav",
        ]
        .iter()
        .enumerate()
        {
            let mut file = fs::OpenOptions::new()
                .append(true)
                .open(dest_dir.join(rel))
                .unwrap();
            std::io::Write::write_all(&mut file, &vec![0u8; i + 1]).unwrap();
        }
        let state = state_in(&tmp);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        let before = file_ids(&state);

        // Stand-ins for macOS Finder: move a loose file into a crate, then rename the crate.
        fs::rename(
            dest_dir.join("Loose Artist - Root Cut.wav"),
            dest_dir.join("Harvey Bali/Loose Artist - Root Cut.wav"),
        )
        .unwrap();
        fs::rename(
            dest_dir.join("Harvey Bali"),
            dest_dir.join("Harvey Bali Edits"),
        )
        .unwrap();
        state.rescan(None).unwrap();

        let after = file_ids(&state);
        assert_eq!(
            after.keys().map(String::as_str).collect::<Vec<_>>(),
            vec![
                "Harvey Bali Edits/Alan Dixon - Street Player.wav",
                "Harvey Bali Edits/Folamour - Ono Waterfall.wav",
                "Harvey Bali Edits/Loose Artist - Root Cut.wav",
            ]
        );
        for name in [
            "Alan Dixon - Street Player.wav",
            "Folamour - Ono Waterfall.wav",
        ] {
            assert_eq!(
                after[&format!("Harvey Bali Edits/{name}")],
                before[&format!("Harvey Bali/{name}")],
                "{name}"
            );
        }
        assert_eq!(
            after["Harvey Bali Edits/Loose Artist - Root Cut.wav"],
            before["Loose Artist - Root Cut.wav"]
        );
    }

    #[test]
    fn a_copy_gets_a_new_file_id_even_when_the_original_is_gone() {
        let (tmp, dest_dir) = library_with(&["Harvey Bali/Alan Dixon - Street Player.wav"]);
        let state = state_in(&tmp);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        let original = file_ids(&state)["Harvey Bali/Alan Dixon - Street Player.wav"];

        fs::create_dir_all(dest_dir.join("Copies")).unwrap();
        fs::copy(
            dest_dir.join("Harvey Bali/Alan Dixon - Street Player.wav"),
            dest_dir.join("Copies/Copy One.wav"),
        )
        .unwrap();
        state.rescan(None).unwrap();
        let with_copy = file_ids(&state);
        assert_eq!(
            with_copy["Harvey Bali/Alan Dixon - Street Player.wav"],
            original
        );
        assert_ne!(with_copy["Copies/Copy One.wav"], original);

        // A copy elsewhere, then the original deleted: same size, new inode, so no relink.
        fs::copy(
            dest_dir.join("Harvey Bali/Alan Dixon - Street Player.wav"),
            dest_dir.join("Copies/Copy Two.wav"),
        )
        .unwrap();
        fs::remove_file(dest_dir.join("Harvey Bali/Alan Dixon - Street Player.wav")).unwrap();
        state.rescan(None).unwrap();
        let after = file_ids(&state);
        assert_eq!(
            after["Copies/Copy One.wav"],
            with_copy["Copies/Copy One.wav"]
        );
        assert_ne!(after["Copies/Copy Two.wav"], original);
        assert_ne!(after["Copies/Copy Two.wav"], after["Copies/Copy One.wav"]);
    }

    #[test]
    fn an_unavailable_library_root_marks_nothing_vanished() {
        let (tmp, dest_dir) = library_with(&[
            "Harvey Bali/Alan Dixon - Street Player.wav",
            "Harvey Bali/Folamour - Ono Waterfall.wav",
        ]);
        let state = state_in(&tmp);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        let before = file_ids(&state);
        assert!(state.vanished_file_ids().is_empty());

        fs::remove_file(dest_dir.join("Harvey Bali/Folamour - Ono Waterfall.wav")).unwrap();
        state.rescan(None).unwrap();
        let deleted = before["Harvey Bali/Folamour - Ono Waterfall.wav"];
        assert_eq!(state.vanished_file_ids(), vec![deleted]);

        // The drive is unplugged: the root folder is gone, so the scan cannot walk it.
        let offline_dir = tmp.path().join("SoulseekSync offline");
        fs::rename(&dest_dir, &offline_dir).unwrap();
        state.rescan(None).unwrap();
        assert!(state.list_tracks(None).unwrap().is_empty());
        assert_eq!(state.vanished_file_ids(), vec![deleted]);

        fs::rename(&offline_dir, &dest_dir).unwrap();
        state.rescan(None).unwrap();
        assert_eq!(state.vanished_file_ids(), vec![deleted]);
        assert_eq!(
            file_ids(&state)["Harvey Bali/Alan Dixon - Street Player.wav"],
            before["Harvey Bali/Alan Dixon - Street Player.wav"]
        );
    }

    #[test]
    fn setting_the_library_root_to_its_parent_folder_keeps_file_ids() {
        let (tmp, dest_dir) = library_with(&[
            "Harvey Bali/Alan Dixon - Street Player.wav",
            "Loose Artist - Root Cut.wav",
        ]);
        let state = state_in(&tmp);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        let before = file_ids(&state);

        let music_dir = dest_dir.parent().unwrap();
        state
            .set_library_root(music_dir.to_string_lossy().into_owned())
            .unwrap();
        let after = file_ids(&state);

        assert_eq!(
            after,
            BTreeMap::from([
                (
                    "SoulseekSync/Harvey Bali/Alan Dixon - Street Player.wav".to_string(),
                    before["Harvey Bali/Alan Dixon - Street Player.wav"]
                ),
                (
                    "SoulseekSync/Loose Artist - Root Cut.wav".to_string(),
                    before["Loose Artist - Root Cut.wav"]
                ),
            ])
        );
        assert!(state.vanished_file_ids().is_empty());
    }

    #[test]
    fn a_moved_file_matching_two_vanished_files_gets_a_new_file_id() {
        let (tmp, dest_dir) = library_with(&["Harvey Bali/Alan Dixon - Street Player.wav"]);
        // A hard link shares the inode and size, so the two files look alike to relink.
        fs::hard_link(
            dest_dir.join("Harvey Bali/Alan Dixon - Street Player.wav"),
            dest_dir.join("Harvey Bali/Alan Dixon - Street Player (link).wav"),
        )
        .unwrap();
        let state = state_in(&tmp);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        let before = file_ids(&state);

        fs::rename(
            dest_dir.join("Harvey Bali/Alan Dixon - Street Player.wav"),
            dest_dir.join("Moved.wav"),
        )
        .unwrap();
        fs::remove_file(dest_dir.join("Harvey Bali/Alan Dixon - Street Player (link).wav"))
            .unwrap();
        state.rescan(None).unwrap();

        let moved = file_ids(&state)["Moved.wav"];
        assert!(!before.values().any(|&id| id == moved));
        let mut vanished: Vec<i64> = before.values().copied().collect();
        vanished.sort();
        assert_eq!(state.vanished_file_ids(), vanished);
    }

    use crate::library_db::TAG_PALETTE;

    fn tag(id: i64, name: &str, colour: &str) -> CustomTag {
        CustomTag {
            id,
            name: name.to_string(),
            colour: colour.to_string(),
            track_count: 0,
        }
    }

    #[test]
    fn the_tag_catalog_creates_renames_and_deletes_custom_tags_and_survives_a_restart() {
        let (tmp, _dest_dir) = library_with(&[]);
        let state = state_in(&tmp);
        assert!(state.list_tags().unwrap().is_empty());

        let house = state.create_tag("  House ", None).unwrap();
        assert_eq!(house, tag(house.id, "House", TAG_PALETTE[0]));
        // Typed in decomposed form, stored in NFC.
        let cafe = state.create_tag("Cafe\u{301} Bar", None).unwrap();
        assert_eq!(cafe, tag(cafe.id, "Caf\u{e9} Bar", TAG_PALETTE[1]));
        assert_eq!(
            state.list_tags().unwrap(),
            vec![cafe.clone(), house.clone()]
        );

        assert_eq!(
            state.rename_tag(house.id, "Deep House").unwrap(),
            tag(house.id, "Deep House", TAG_PALETTE[0])
        );
        // A rename that changes only the case of the tag's own name is fine.
        assert_eq!(
            state.rename_tag(house.id, "deep house").unwrap(),
            tag(house.id, "deep house", TAG_PALETTE[0])
        );
        assert_eq!(
            state.recolour_tag(house.id, TAG_PALETTE[6]).unwrap(),
            tag(house.id, "deep house", TAG_PALETTE[6])
        );
        state.delete_tag(cafe.id).unwrap();
        assert_eq!(
            state.list_tags().unwrap(),
            vec![tag(house.id, "deep house", TAG_PALETTE[6])]
        );

        drop(state);
        let restarted = state_in(&tmp);
        assert_eq!(
            restarted.list_tags().unwrap(),
            vec![tag(house.id, "deep house", TAG_PALETTE[6])]
        );
    }

    #[test]
    fn custom_tag_names_that_clash_by_case_or_unicode_form_or_are_empty_are_rejected() {
        let (tmp, _dest_dir) = library_with(&[]);
        let state = state_in(&tmp);
        let house = state.create_tag("House", None).unwrap();
        let cafe = state.create_tag("Caf\u{e9}", None).unwrap();
        let strasse = state.create_tag("Stra\u{df}e", None).unwrap();

        for clash in ["house", " HOUSE ", "Cafe\u{301}", "CAF\u{c9}", "STRASSE"] {
            assert!(
                state.create_tag(clash, None).is_err(),
                "{clash:?} was accepted"
            );
        }
        for empty in ["", "   ", "\t\n"] {
            assert!(
                state.create_tag(empty, None).is_err(),
                "{empty:?} was accepted"
            );
        }

        let disco = state.create_tag("Disco", None).unwrap();
        assert!(state.rename_tag(disco.id, "hOuSe").is_err());
        assert!(state.rename_tag(disco.id, "  ").is_err());
        assert!(state.rename_tag(9_999, "Balearic").is_err());
        assert!(state.delete_tag(9_999).is_err());

        let names: Vec<String> = state
            .list_tags()
            .unwrap()
            .into_iter()
            .map(|t| t.name)
            .collect();
        assert_eq!(names, vec!["Caf\u{e9}", "Disco", "House", "Stra\u{df}e"]);
        assert_ne!(house.id, cafe.id);
        assert_ne!(cafe.id, strasse.id);
    }

    /// Records every change it hears.
    #[derive(Default)]
    struct RecordingObserver {
        heard: Mutex<Vec<LibraryChange>>,
    }

    impl LibraryObserver for RecordingObserver {
        fn changed(&self, change: LibraryChange) {
            self.heard.lock().unwrap().push(change);
        }
    }

    impl RecordingObserver {
        fn take(&self) -> Vec<LibraryChange> {
            std::mem::take(&mut *self.heard.lock().unwrap())
        }
    }

    fn recorded_state_in(tmp: &tempfile::TempDir) -> (Arc<LibraryState>, Arc<RecordingObserver>) {
        let observer = Arc::new(RecordingObserver::default());
        let app_db = Arc::new(
            AppDb::open(&tmp.path().join("library.db"), &[crate::core_migrations()]).unwrap(),
        );
        let state = LibraryState::new(
            tmp.path().to_path_buf(),
            tmp.path().join("library_cache.db"),
            app_db,
            observer.clone(),
        )
        .unwrap();
        (state, observer)
    }

    /// The track ID of the track at `rel_path`.
    fn track_id_at(state: &LibraryState, rel_path: &str) -> String {
        state
            .list_tracks(None)
            .unwrap()
            .into_iter()
            .find(|t| t.rel_path == rel_path)
            .unwrap_or_else(|| panic!("no track at {rel_path}"))
            .id
    }

    /// The custom tag IDs of every track, keyed by the track's relative path.
    fn tag_ids_by_path(state: &LibraryState) -> BTreeMap<String, Vec<i64>> {
        state
            .list_tracks(None)
            .unwrap()
            .into_iter()
            .map(|t| (t.rel_path, t.tag_ids))
            .collect()
    }

    fn ids_and_tags(tracks: &[Track]) -> Vec<(String, Vec<i64>)> {
        tracks
            .iter()
            .map(|t| (t.id.clone(), t.tag_ids.clone()))
            .collect()
    }

    #[test]
    fn custom_tags_survive_a_rescan_a_restart_and_a_relink_after_an_outside_rename() {
        let (tmp, dest_dir) = library_with(&[
            "Harvey Bali/Alan Dixon - Street Player.wav",
            "Loose Artist - Root Cut.wav",
        ]);
        let state = state_in(&tmp);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        let house = state.create_tag("House", None).unwrap();
        let disco = state.create_tag("Disco", None).unwrap();
        let street = track_id_at(&state, "Harvey Bali/Alan Dixon - Street Player.wav");
        let loose = track_id_at(&state, "Loose Artist - Root Cut.wav");

        state
            .set_track_tags(&[street, loose.clone()], &[house.id, disco.id], &[])
            .unwrap();
        state.set_track_tags(&[loose], &[], &[disco.id]).unwrap();
        let tagged = BTreeMap::from([
            (
                "Harvey Bali/Alan Dixon - Street Player.wav".to_string(),
                vec![house.id, disco.id],
            ),
            ("Loose Artist - Root Cut.wav".to_string(), vec![house.id]),
        ]);
        assert_eq!(tag_ids_by_path(&state), tagged);

        state.rescan(None).unwrap();
        assert_eq!(tag_ids_by_path(&state), tagged);

        drop(state);
        let restarted = state_in(&tmp);
        assert_eq!(tag_ids_by_path(&restarted), tagged);

        // A stand-in for macOS Finder renames the crate folder.
        fs::rename(
            dest_dir.join("Harvey Bali"),
            dest_dir.join("Harvey Bali Edits"),
        )
        .unwrap();
        restarted.rescan(None).unwrap();
        assert_eq!(
            tag_ids_by_path(&restarted),
            BTreeMap::from([
                (
                    "Harvey Bali Edits/Alan Dixon - Street Player.wav".to_string(),
                    vec![house.id, disco.id],
                ),
                ("Loose Artist - Root Cut.wav".to_string(), vec![house.id]),
            ])
        );
        let counts: Vec<(String, usize)> = restarted
            .list_tags()
            .unwrap()
            .into_iter()
            .map(|t| (t.name, t.track_count))
            .collect();
        assert_eq!(
            counts,
            vec![("Disco".to_string(), 1), ("House".to_string(), 2)]
        );
    }

    #[test]
    fn set_track_tags_returns_fresh_records_and_reports_a_tags_change_carrying_them() {
        let (tmp, dest_dir) = library_with(&[
            "Harvey Bali/Alan Dixon - Street Player.wav",
            "Harvey Bali/Folamour - Ono Waterfall.wav",
            "Loose Artist - Root Cut.wav",
        ]);
        let (state, observer) = recorded_state_in(&tmp);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        let house = state.create_tag("House", None).unwrap();
        let disco = state.create_tag("Disco", None).unwrap();
        let street = track_id_at(&state, "Harvey Bali/Alan Dixon - Street Player.wav");
        let ono = track_id_at(&state, "Harvey Bali/Folamour - Ono Waterfall.wav");
        state
            .set_track_tags(std::slice::from_ref(&street), &[disco.id], &[])
            .unwrap();
        observer.take();

        // A mixed selection: Street Player has Disco, Ono Waterfall has nothing.
        let fresh = state
            .set_track_tags(&[street.clone(), ono.clone()], &[house.id], &[disco.id])
            .unwrap();

        assert_eq!(
            ids_and_tags(&fresh),
            vec![
                (street.clone(), vec![house.id]),
                (ono.clone(), vec![house.id])
            ]
        );
        let heard = observer.take();
        assert_eq!(heard.len(), 1);
        assert_eq!(heard[0].reason, ChangeReason::Tags);
        assert!(heard[0].track_ids.is_empty() && heard[0].folder_ids.is_empty());
        assert_eq!(heard[0].tracks, fresh);

        // Read commands show the same records.
        let playlist_id = fresh[0].playlist_id.clone();
        let detail = state.get_playlist(&playlist_id).unwrap();
        assert_eq!(detail.tracks, fresh);
        assert_eq!(state.get_track(&street).unwrap().as_ref(), Some(&fresh[0]));

        // A change that leaves a track as it was reports only the tracks that changed.
        let again = state
            .set_track_tags(&[street.clone(), ono.clone()], &[], &[house.id])
            .unwrap();
        assert_eq!(
            ids_and_tags(&again),
            vec![(street.clone(), vec![]), (ono.clone(), vec![])]
        );
        state
            .set_track_tags(&[street.clone(), ono.clone()], &[disco.id], &[])
            .unwrap();
        observer.take();
        let partly = state
            .set_track_tags(std::slice::from_ref(&street), &[disco.id], &[house.id])
            .unwrap();
        assert_eq!(
            ids_and_tags(&partly),
            vec![(street.clone(), vec![disco.id])]
        );
        let heard = observer.take();
        assert_eq!(heard.len(), 1);
        assert!(heard[0].tracks.is_empty());
    }

    #[test]
    fn set_track_tags_rejects_unknown_tracks_and_custom_tags_and_changes_nothing() {
        let (tmp, dest_dir) = library_with(&["Harvey Bali/Alan Dixon - Street Player.wav"]);
        let (state, observer) = recorded_state_in(&tmp);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        let house = state.create_tag("House", None).unwrap();
        let street = track_id_at(&state, "Harvey Bali/Alan Dixon - Street Player.wav");
        observer.take();

        let attempts: Vec<(Vec<String>, Vec<i64>, Vec<i64>)> = vec![
            (
                vec![street.clone(), "0123456789abcdef".into()],
                vec![house.id],
                vec![],
            ),
            (
                vec![street.clone(), "../../etc/passwd".into()],
                vec![house.id],
                vec![],
            ),
            (vec![street.clone()], vec![house.id, 9_999], vec![]),
            (vec![street.clone()], vec![], vec![9_999]),
            (vec![street.clone()], vec![house.id], vec![house.id]),
        ];
        for (track_ids, add, remove) in attempts {
            assert!(
                state.set_track_tags(&track_ids, &add, &remove).is_err(),
                "{track_ids:?} add {add:?} remove {remove:?} was accepted"
            );
        }

        assert_eq!(
            tag_ids_by_path(&state),
            BTreeMap::from([(
                "Harvey Bali/Alan Dixon - Street Player.wav".to_string(),
                vec![]
            )])
        );
        assert_eq!(state.list_tags().unwrap()[0].track_count, 0);
        assert!(observer.take().is_empty());
    }

    #[test]
    fn tag_create_rename_and_delete_report_tags_changes_and_a_delete_carries_the_untagged_tracks() {
        let (tmp, dest_dir) = library_with(&[
            "Harvey Bali/Alan Dixon - Street Player.wav",
            "Loose Artist - Root Cut.wav",
        ]);
        let (state, observer) = recorded_state_in(&tmp);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        observer.take();

        let house = state.create_tag("House", None).unwrap();
        let disco = state.create_tag("Disco", None).unwrap();
        state.rename_tag(disco.id, "Italo Disco").unwrap();
        let heard = observer.take();
        assert_eq!(
            heard.iter().map(|c| c.reason).collect::<Vec<_>>(),
            vec![ChangeReason::Tags; 3]
        );
        assert!(heard.iter().all(|c| c.tracks.is_empty()));

        let street = track_id_at(&state, "Harvey Bali/Alan Dixon - Street Player.wav");
        let loose = track_id_at(&state, "Loose Artist - Root Cut.wav");
        state
            .set_track_tags(std::slice::from_ref(&street), &[house.id, disco.id], &[])
            .unwrap();
        state
            .set_track_tags(std::slice::from_ref(&loose), &[disco.id], &[])
            .unwrap();
        observer.take();

        state.delete_tag(house.id).unwrap();

        let heard = observer.take();
        assert_eq!(heard.len(), 1);
        assert_eq!(heard[0].reason, ChangeReason::Tags);
        assert_eq!(
            ids_and_tags(&heard[0].tracks),
            vec![(street, vec![disco.id])]
        );
        assert_eq!(
            tag_ids_by_path(&state),
            BTreeMap::from([
                (
                    "Harvey Bali/Alan Dixon - Street Player.wav".to_string(),
                    vec![disco.id]
                ),
                ("Loose Artist - Root Cut.wav".to_string(), vec![disco.id]),
            ])
        );
    }

    /// Records each change with the track count the library shows when the change arrives.
    #[derive(Default)]
    struct CountingObserver {
        state: OnceLock<Weak<LibraryState>>,
        heard: Mutex<Vec<(ChangeReason, usize)>>,
    }

    impl LibraryObserver for CountingObserver {
        fn changed(&self, change: LibraryChange) {
            assert!(change.track_ids.is_empty() && change.folder_ids.is_empty());
            assert!(change.tracks.is_empty());
            let state = self
                .state
                .get()
                .and_then(Weak::upgrade)
                .expect("library state");
            let tracks = state.list_tracks(None).unwrap().len();
            self.heard.lock().unwrap().push((change.reason, tracks));
        }
    }

    #[test]
    fn set_library_root_and_rescan_report_a_rescan_change_after_the_library_updates() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_dir = tmp.path().join("SoulseekSync");
        let crate_dir = dest_dir.join("Harvey Bali");
        fs::create_dir_all(&crate_dir).unwrap();
        fs::copy(
            golden_wav(),
            crate_dir.join("Alan Dixon - Street Player.wav"),
        )
        .unwrap();

        let observer = Arc::new(CountingObserver::default());
        let app_db = Arc::new(
            AppDb::open(&tmp.path().join("library.db"), &[crate::core_migrations()]).unwrap(),
        );
        let state = LibraryState::new(
            tmp.path().to_path_buf(),
            tmp.path().join("library_cache.db"),
            app_db,
            observer.clone(),
        )
        .unwrap();
        observer.state.set(Arc::downgrade(&state)).unwrap();

        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        assert_eq!(
            *observer.heard.lock().unwrap(),
            vec![(ChangeReason::Rescan, 1)]
        );

        fs::copy(golden_wav(), crate_dir.join("Folamour - Ono Waterfall.wav")).unwrap();
        state.rescan(None).unwrap();
        assert_eq!(
            *observer.heard.lock().unwrap(),
            vec![(ChangeReason::Rescan, 1), (ChangeReason::Rescan, 2)]
        );
    }

    #[test]
    fn list_tracks_returns_every_track_or_one_library_roots_tracks() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let music_dir = tmp.path().join("MUSIC");
        let dest_dir = music_dir.join("SoulseekSync");
        fs::create_dir_all(dest_dir.join("Harvey Bali")).unwrap();
        fs::create_dir_all(music_dir.join("Balearic")).unwrap();
        for rel in [
            "SoulseekSync/Harvey Bali/Alan Dixon - Street Player.wav",
            "SoulseekSync/Loose Artist - Root Cut.wav",
            "Balearic/Folamour - Ono Waterfall.wav",
        ] {
            fs::copy(golden_wav(), music_dir.join(rel)).unwrap();
        }

        let cache_db = tmp.path().join("library_cache.db");
        let state = test_state(tmp.path().to_path_buf(), cache_db);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        state
            .set_share_root(Some(music_dir.to_string_lossy().into_owned()))
            .unwrap();

        let rel_paths = |root_key: Option<&str>| -> Vec<(String, String)> {
            let mut out: Vec<(String, String)> = state
                .list_tracks(root_key)
                .unwrap()
                .into_iter()
                .map(|t| (t.root_key, t.rel_path))
                .collect();
            out.sort();
            out
        };
        let pair = |root: &str, rel: &str| (root.to_string(), rel.to_string());

        assert_eq!(
            rel_paths(None),
            vec![
                pair("dest", "Harvey Bali/Alan Dixon - Street Player.wav"),
                pair("dest", "Loose Artist - Root Cut.wav"),
                pair("share", "Balearic/Folamour - Ono Waterfall.wav"),
            ]
        );
        assert_eq!(
            rel_paths(Some("dest")),
            vec![
                pair("dest", "Harvey Bali/Alan Dixon - Street Player.wav"),
                pair("dest", "Loose Artist - Root Cut.wav"),
            ]
        );
        assert_eq!(
            rel_paths(Some("share")),
            vec![pair("share", "Balearic/Folamour - Ono Waterfall.wav")]
        );
        assert!(rel_paths(Some("elsewhere")).is_empty());
    }

    #[test]
    fn audio_extensions_return_explicit_audio_mime_types() {
        let cases = [
            ("flac", "audio/flac", true),
            ("mp3", "audio/mpeg", false),
            ("aiff", "audio/aiff", true),
            ("aif", "audio/aiff", true),
            ("wav", "audio/wav", true),
            ("m4a", "audio/mp4", false),
            ("alac", "audio/mp4", true),
            ("aac", "audio/aac", false),
            ("ogg", "audio/ogg", false),
            ("opus", "audio/opus", false),
        ];
        for (ext, expected_mime, expected_lossless) in cases {
            let (_, mime, lossless) = audio_format_for_ext(ext).expect("supported ext");
            assert_eq!(mime, expected_mime);
            assert_ne!(mime, "application/octet-stream");
            assert_eq!(lossless, expected_lossless);
        }
        assert!(audio_format_for_ext("txt").is_none());
        assert!(audio_format_for_ext("jpg").is_none());
    }

    #[test]
    fn filename_fallback_parses_artist_title_and_track_number() {
        assert_eq!(
            parse_filename_fallback("Folamour - Ono Waterfall"),
            ("Folamour".into(), "Ono Waterfall".into(), None)
        );
        assert_eq!(
            parse_filename_fallback("01. Move D - Golden Pudelizer"),
            ("Move D".into(), "Golden Pudelizer".into(), Some(1))
        );
        assert_eq!(
            parse_filename_fallback("03 - Airbag"),
            ("Unknown Artist".into(), "Airbag".into(), Some(3))
        );
        assert_eq!(
            parse_filename_fallback("Standalone Track"),
            ("Unknown Artist".into(), "Standalone Track".into(), None)
        );
    }

    #[test]
    fn scan_skips_hidden_temp_files_and_excludes_dest_from_share() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let music_dir = tmp.path().join("MUSIC");
        let dest_dir = music_dir.join("SoulseekSync");
        let playlist_a = dest_dir.join("Harvey Bali");
        let share_crate = music_dir.join("Balearic");
        fs::create_dir_all(&playlist_a).unwrap();
        fs::create_dir_all(&share_crate).unwrap();

        let golden_wav =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav");

        // Real tracks in dest and share
        fs::copy(
            &golden_wav,
            playlist_a.join("Alan Dixon - Street Player.wav"),
        )
        .unwrap();
        fs::copy(
            &golden_wav,
            share_crate.join("Folamour - Ono Waterfall.wav"),
        )
        .unwrap();

        // Hidden/temp files that MUST be skipped (valid sentinel is adopted without being listed)
        fs::write(playlist_a.join(".DS_Store"), b"junk").unwrap();
        fs::write(
            playlist_a.join("._Alan Dixon - Street Player.wav"),
            b"appledouble",
        )
        .unwrap();
        fs::write(playlist_a.join(".soulsync.tmp.1234.wav"), b"partial").unwrap();
        fs::write(
            dest_dir.join(".soulsync-dest"),
            "{\"volume_uuid\":\"scan-test-uuid\",\"created_at\":\"2026-12-06T00:00:00Z\"}\n",
        )
        .unwrap();

        let cache_db = tmp.path().join("library_cache.db");
        let state = test_state(tmp.path().to_path_buf(), cache_db.clone());

        // Setting dest root alone MUST NOT auto-attach parent as "share"
        let res = state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        assert_eq!(res.playlists, 1);
        assert_eq!(res.tracks, 1);

        let dest_playlists = state.list_playlists(Some("dest")).unwrap();
        assert_eq!(dest_playlists.len(), 1);
        assert_eq!(dest_playlists[0].name, "Harvey Bali");
        assert_eq!(dest_playlists[0].track_count, 1);
        assert!(state.list_playlists(Some("share")).unwrap().is_empty());

        // Verify share scanner explicitly excludes SoulseekSync (zero duplicates!)
        let share_spec = RootSpec {
            key: "share".to_string(),
            label: "MUSIC".to_string(),
            path: music_dir.clone(),
            exclude_dir_name_ci: Some("soulseeksync".to_string()),
            exclude_abs_path: Some(dest_dir.canonicalize().unwrap()),
        };
        let (share_playlists, _nested, share_tracks) =
            scan_single_root(&share_spec, &cache_db).unwrap();
        assert_eq!(share_playlists.len(), 1);
        assert_eq!(share_playlists[0].summary.name, "Balearic");
        assert_eq!(share_tracks.len(), 1);
        assert!(share_tracks
            .iter()
            .all(|t| !t.track.artist.contains("Alan Dixon")));

        // Verify strict 16-hex reveal resolution (CR1-I6)
        let detail = state.get_playlist(&dest_playlists[0].id).unwrap();
        assert!(state.resolve_reveal_path(&dest_playlists[0].id).is_some());
        assert!(state.resolve_reveal_path(&detail.tracks[0].id).is_some());
        assert!(state.resolve_reveal_path("Harvey Bali").is_none());
        assert!(state.resolve_reveal_path("../etc/passwd").is_none());
        assert!(state.resolve_reveal_path("/tmp").is_none());
        assert!(state.resolve_reveal_path("0000000000000000").is_none());
    }

    #[test]
    fn sniff_safe_image_mime_validates_magic_bytes_only() {
        assert_eq!(
            sniff_safe_image_mime(&[0xFF, 0xD8, 0xFF, 0xE0]),
            Some("image/jpeg")
        );
        assert_eq!(
            sniff_safe_image_mime(b"\x89PNG\r\n\x1a\n\x00\x00"),
            Some("image/png")
        );
        assert_eq!(sniff_safe_image_mime(b"GIF87a..."), Some("image/gif"));
        assert_eq!(sniff_safe_image_mime(b"GIF89a..."), Some("image/gif"));
        assert_eq!(
            sniff_safe_image_mime(b"RIFF\x24\x00\x00\x00WEBP"),
            Some("image/webp")
        );
        assert_eq!(
            sniff_safe_image_mime(b"<html><script>alert(1)</script></html>"),
            None
        );
        assert_eq!(
            sniff_safe_image_mime(b"<svg xmlns='http://www.w3.org/2000/svg'/>"),
            None
        );
        assert_eq!(sniff_safe_image_mime(b""), None);
        assert_eq!(sniff_safe_image_mime(b"GIF8"), None);
    }

    #[test]
    fn top_level_crates_aggregate_nested_albums_and_sort_multi_disc_in_order() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_dir = tmp.path().join("SoulseekSync");
        let cd1 = dest_dir
            .join("Discogs")
            .join("Artist - Double LP")
            .join("CD1");
        let cd2 = dest_dir
            .join("Discogs")
            .join("Artist - Double LP")
            .join("CD2");
        fs::create_dir_all(&cd1).unwrap();
        fs::create_dir_all(&cd2).unwrap();

        let golden_wav =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav");

        // Loose track directly in root
        fs::copy(&golden_wav, dest_dir.join("Loose Artist - Root Cut.wav")).unwrap();
        // Multi-disc album inside top-level crate "Discogs"
        fs::copy(&golden_wav, cd2.join("02 - Disc2 Track2.wav")).unwrap();
        fs::copy(&golden_wav, cd1.join("02 - Disc1 Track2.wav")).unwrap();
        fs::copy(&golden_wav, cd2.join("01 - Disc2 Track1.wav")).unwrap();
        fs::copy(&golden_wav, cd1.join("01 - Disc1 Track1.wav")).unwrap();

        let state = test_state(
            tmp.path().to_path_buf(),
            tmp.path().join("library_cache.db"),
        );
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();

        // Top-level playlists MUST contain exactly 2 crates: "Discogs" and "Loose Tracks"
        let playlists = state.list_playlists(Some("dest")).unwrap();
        assert_eq!(playlists.len(), 2);
        let discogs = playlists
            .iter()
            .find(|p| p.name == "Discogs")
            .expect("Discogs crate");
        let loose = playlists
            .iter()
            .find(|p| p.name == "Loose Tracks")
            .expect("Loose Tracks crate");
        assert_eq!(discogs.track_count, 4);
        assert_eq!(loose.track_count, 1);

        // Multi-disc tracks inside Discogs crate MUST be sorted CD1/01, CD1/02, CD2/01, CD2/02
        let discogs_detail = state.get_playlist(&discogs.id).unwrap();
        let rels: Vec<&str> = discogs_detail
            .tracks
            .iter()
            .map(|t| t.rel_path.as_str())
            .collect();
        assert_eq!(
            rels,
            vec![
                "Discogs/Artist - Double LP/CD1/01 - Disc1 Track1.wav",
                "Discogs/Artist - Double LP/CD1/02 - Disc1 Track2.wav",
                "Discogs/Artist - Double LP/CD2/01 - Disc2 Track1.wav",
                "Discogs/Artist - Double LP/CD2/02 - Disc2 Track2.wav",
            ]
        );

        // Nested album folder MUST ALSO be directly addressable by compute_folder_id(root, album_rel_path)
        let album_id = compute_folder_id("dest", "Discogs/Artist - Double LP");
        let album_detail = state.get_playlist(&album_id).expect("nested album lookup");
        assert_eq!(album_detail.playlist.name, "Artist - Double LP");
        assert_eq!(album_detail.tracks.len(), 4);
        assert_eq!(
            album_detail.tracks[0].rel_path,
            "Discogs/Artist - Double LP/CD1/01 - Disc1 Track1.wav"
        );
        assert_eq!(
            album_detail.tracks[2].rel_path,
            "Discogs/Artist - Double LP/CD2/01 - Disc2 Track1.wav"
        );

        // Nested album ID is also revealable via resolve_reveal_path
        let reveal_album = state
            .resolve_reveal_path(&album_id)
            .expect("nested album reveal");
        assert!(reveal_album.ends_with("Artist - Double LP"));
    }

    #[test]
    fn ensure_scanned_double_checked_lock_handles_concurrent_callers() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_dir = tmp.path().join("SoulseekSync");
        let crate_dir = dest_dir.join("Concurrent Crate");
        fs::create_dir_all(&crate_dir).unwrap();

        let golden_wav =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav");
        fs::copy(&golden_wav, crate_dir.join("01 - Track.wav")).unwrap();

        let app_db = Arc::new(
            AppDb::open(&tmp.path().join("library.db"), &[crate::core_migrations()]).unwrap(),
        );
        let dest_path = DestRootPath::from_path(dest_dir.canonicalize().unwrap()).unwrap();
        let sentinel = dest_sentinel::adopt_or_create(&dest_path)
            .unwrap()
            .into_sentinel();
        SettingsStore::new(Arc::clone(&app_db))
            .set_dest_root(&dest_path, &sentinel.volume_uuid)
            .unwrap();

        let state = LibraryState::new(
            tmp.path().to_path_buf(),
            tmp.path().join("library_cache.db"),
            app_db,
            Arc::new(IgnoringObserver),
        )
        .unwrap();

        let mut handles = Vec::new();
        for _ in 0..6 {
            let lib = Arc::clone(&state);
            handles.push(std::thread::spawn(move || {
                lib.ensure_scanned().unwrap();
                lib.list_playlists(Some("dest")).unwrap().len()
            }));
        }
        for h in handles {
            assert_eq!(h.join().unwrap(), 1);
        }
    }

    #[test]
    fn folder_map_holds_empty_folders_and_leaves_out_dot_folders_and_dest_inside_share() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let music_dir = tmp.path().join("MUSIC");
        let dest_dir = music_dir.join("SoulseekSync");
        let golden_wav =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav");

        // Dest: a crate with a track and an empty album, an empty crate, and a dot folder.
        fs::create_dir_all(dest_dir.join("Harvey Bali").join("Empty Album")).unwrap();
        fs::create_dir_all(dest_dir.join("Empty Crate")).unwrap();
        fs::create_dir_all(dest_dir.join(".hidden").join("Hidden Crate")).unwrap();
        fs::copy(
            &golden_wav,
            dest_dir
                .join("Harvey Bali")
                .join("Alan Dixon - Street Player.wav"),
        )
        .unwrap();
        fs::copy(
            &golden_wav,
            dest_dir
                .join(".hidden")
                .join("Hidden Crate")
                .join("Hidden.wav"),
        )
        .unwrap();
        // Share: a crate with a track, an empty crate, and a dot folder.
        fs::create_dir_all(music_dir.join("Balearic")).unwrap();
        fs::create_dir_all(music_dir.join("Empty Share Crate")).unwrap();
        fs::create_dir_all(music_dir.join(".Trashes").join("Old Crate")).unwrap();
        fs::copy(
            &golden_wav,
            music_dir
                .join("Balearic")
                .join("Folamour - Ono Waterfall.wav"),
        )
        .unwrap();

        let dest_spec = RootSpec {
            key: "dest".to_string(),
            label: "SoulseekSync".to_string(),
            path: dest_dir.clone(),
            exclude_dir_name_ci: None,
            exclude_abs_path: None,
        };
        let share_spec = RootSpec {
            key: "share".to_string(),
            label: "MUSIC".to_string(),
            path: music_dir.clone(),
            exclude_dir_name_ci: Some("soulseeksync".to_string()),
            exclude_abs_path: Some(dest_dir.canonicalize().unwrap()),
        };
        let cache_db = tmp.path().join("library_cache.db");
        init_meta_cache_db(&cache_db).unwrap();
        let index = build_index(
            &[
                walk_root(&dest_spec, &cache_db),
                walk_root(&share_spec, &cache_db),
            ],
            FileFacts::default(),
        );

        let mut folders: Vec<(String, String)> = index
            .folders_by_id
            .values()
            .map(|f| (f.root_key.clone(), f.rel_path.clone()))
            .collect();
        folders.sort();
        let expected: Vec<(String, String)> = [
            ("dest", ""),
            ("dest", "Empty Crate"),
            ("dest", "Harvey Bali"),
            ("dest", "Harvey Bali/Empty Album"),
            ("share", ""),
            ("share", "Balearic"),
            ("share", "Empty Share Crate"),
        ]
        .iter()
        .map(|(root, rel)| (root.to_string(), rel.to_string()))
        .collect();
        assert_eq!(folders, expected);
        for (id, folder) in &index.folders_by_id {
            assert_eq!(*id, compute_folder_id(&folder.root_key, &folder.rel_path));
        }
        let empty_album =
            &index.folders_by_id[&compute_folder_id("dest", "Harvey Bali/Empty Album")];
        assert_eq!(
            empty_album.abs_dir,
            dest_dir.join("Harvey Bali").join("Empty Album")
        );

        // Empty folders are never playlists.
        for (root, rel) in [
            ("dest", "Empty Crate"),
            ("dest", "Harvey Bali/Empty Album"),
            ("share", "Empty Share Crate"),
        ] {
            let id = compute_folder_id(root, rel);
            assert!(
                !index.playlists_by_id.contains_key(&id),
                "{rel} is a playlist"
            );
            assert!(
                !index.nested_playlists_by_id.contains_key(&id),
                "{rel} is a nested playlist"
            );
        }
        let mut playlists: Vec<&str> = index
            .playlists_by_id
            .values()
            .map(|p| p.summary.rel_path.as_str())
            .collect();
        playlists.sort();
        assert_eq!(playlists, vec!["Balearic", "Harvey Bali"]);
        assert!(index.nested_playlists_by_id.is_empty());

        // A scan keeps the folder map in the snapshot.
        let state = test_state(tmp.path().to_path_buf(), cache_db);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        let names: Vec<String> = state
            .list_playlists(None)
            .unwrap()
            .into_iter()
            .map(|p| p.name)
            .collect();
        assert_eq!(names, vec!["Harvey Bali"]);
        let snap = state.snapshot.read().unwrap();
        assert!(snap
            .index
            .folders_by_id
            .contains_key(&compute_folder_id("dest", "Empty Crate")));
        assert_eq!(snap.index.folders_by_id.len(), 4);
    }

    /// A dest root inside a share root, both configured explicitly and scanned. The dest root has
    /// loose tracks, nested and empty folders and a dot folder. The share root has a track,
    /// an empty folder and a dot folder.
    fn two_root_library(tmp: &Path) -> Arc<LibraryState> {
        let music_dir = tmp.join("MUSIC");
        let dest_dir = music_dir.join("SoulseekSync");
        for dir in [
            "SoulseekSync/Harvey Bali/Empty Album",
            "SoulseekSync/Discogs/Artist - Double LP/CD1",
            "SoulseekSync/Empty Crate",
            "SoulseekSync/.hidden/Hidden Crate",
            "Balearic",
            "Empty Share Crate",
            ".Trashes/Old Crate",
        ] {
            fs::create_dir_all(music_dir.join(dir)).unwrap();
        }
        for rel in [
            "SoulseekSync/Loose Artist - Root Cut.wav",
            "SoulseekSync/Harvey Bali/Alan Dixon - Street Player.wav",
            "SoulseekSync/Discogs/Artist - Double LP/CD1/01 - Disc1 Track1.wav",
            "SoulseekSync/Discogs/Artist - Double LP/CD1/02 - Disc1 Track2.wav",
            "SoulseekSync/.hidden/Hidden Crate/Hidden.wav",
            "Balearic/Folamour - Ono Waterfall.wav",
        ] {
            fs::copy(golden_wav(), music_dir.join(rel)).unwrap();
        }

        let cache_db = tmp.join("library_cache.db");
        let state = test_state(tmp.to_path_buf(), cache_db);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        state
            .set_share_root(Some(music_dir.to_string_lossy().into_owned()))
            .unwrap();
        state
    }

    #[test]
    fn folder_tree_holds_both_library_roots_nested_and_empty_folders_without_dot_folders_or_dest_inside_share(
    ) {
        let tmp = tempfile::tempdir().expect("tempdir");
        let state = two_root_library(tmp.path());

        let tree = state.folder_tree().unwrap();

        // (root_key, rel_path, name, parent rel_path, track_count, total_track_count, is_root)
        type Row = (String, String, String, Option<String>, usize, usize, bool);
        let rows: Vec<Row> = tree
            .iter()
            .map(|node| {
                assert_eq!(node.id, compute_folder_id(&node.root_key, &node.rel_path));
                let parent_rel = node.parent_id.as_ref().map(|pid| {
                    let parent = tree
                        .iter()
                        .find(|n| &n.id == pid)
                        .unwrap_or_else(|| panic!("{} has no parent node", node.rel_path));
                    assert_eq!(parent.root_key, node.root_key);
                    parent.rel_path.clone()
                });
                (
                    node.root_key.clone(),
                    node.rel_path.clone(),
                    node.name.clone(),
                    parent_rel,
                    node.track_count,
                    node.total_track_count,
                    node.is_root,
                )
            })
            .collect();
        let row = |root: &str,
                   rel: &str,
                   name: &str,
                   parent: Option<&str>,
                   direct: usize,
                   total: usize,
                   is_root: bool|
         -> Row {
            (
                root.to_string(),
                rel.to_string(),
                name.to_string(),
                parent.map(str::to_string),
                direct,
                total,
                is_root,
            )
        };
        let album = "Discogs/Artist - Double LP";
        assert_eq!(
            rows,
            vec![
                row("dest", "", "SoulseekSync", None, 1, 4, true),
                row("dest", "Discogs", "Discogs", Some(""), 0, 2, false),
                row(
                    "dest",
                    album,
                    "Artist - Double LP",
                    Some("Discogs"),
                    0,
                    2,
                    false
                ),
                row(
                    "dest",
                    &format!("{album}/CD1"),
                    "CD1",
                    Some(album),
                    2,
                    2,
                    false
                ),
                row("dest", "Empty Crate", "Empty Crate", Some(""), 0, 0, false),
                row("dest", "Harvey Bali", "Harvey Bali", Some(""), 1, 1, false),
                row(
                    "dest",
                    "Harvey Bali/Empty Album",
                    "Empty Album",
                    Some("Harvey Bali"),
                    0,
                    0,
                    false
                ),
                row("share", "", "MUSIC", None, 0, 1, true),
                row("share", "Balearic", "Balearic", Some(""), 1, 1, false),
                row(
                    "share",
                    "Empty Share Crate",
                    "Empty Share Crate",
                    Some(""),
                    0,
                    0,
                    false
                ),
            ]
        );

        // A library root's own folder ID is its loose tracks playlist ID.
        let loose = state
            .list_playlists(Some("dest"))
            .unwrap()
            .into_iter()
            .find(|p| p.rel_path.is_empty())
            .expect("loose tracks playlist");
        assert_eq!(tree[0].id, loose.id);
    }

    #[test]
    fn get_playlist_returns_an_empty_playlist_for_an_empty_folder() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let state = two_root_library(tmp.path());

        for (root, rel, name) in [
            ("dest", "Empty Crate", "Empty Crate"),
            ("dest", "Harvey Bali/Empty Album", "Empty Album"),
            ("share", "Empty Share Crate", "Empty Share Crate"),
            ("share", "", "Loose Tracks"),
        ] {
            let id = compute_folder_id(root, rel);
            let detail = state
                .get_playlist(&id)
                .unwrap_or_else(|e| panic!("{root}:{rel} {e}"));
            assert!(detail.tracks.is_empty(), "{root}:{rel} has tracks");
            let pl = &detail.playlist;
            assert_eq!(
                (
                    pl.id.as_str(),
                    pl.root_key.as_str(),
                    pl.rel_path.as_str(),
                    pl.name.as_str()
                ),
                (id.as_str(), root, rel, name)
            );
            assert_eq!(pl.track_count, 0);
            assert_eq!(pl.total_size_bytes, 0);
            assert!(pl.artwork_track_ids.is_empty());
        }

        // An empty folder stays out of the playlist grid and the sidebar.
        let mut names: Vec<String> = state
            .list_playlists(None)
            .unwrap()
            .into_iter()
            .map(|p| format!("{}:{}", p.root_key, p.name))
            .collect();
        names.sort();
        assert_eq!(
            names,
            vec![
                "dest:Discogs",
                "dest:Harvey Bali",
                "dest:Loose Tracks",
                "share:Balearic"
            ]
        );

        // A dot folder is not indexed, so it has no playlist.
        let hidden = compute_folder_id("dest", ".hidden/Hidden Crate");
        assert!(state.get_playlist(&hidden).is_err());
    }

    #[test]
    fn an_empty_folder_reveals_in_finder_by_its_folder_id_and_by_the_id_a_rename_replaced() {
        let (tmp, dest_dir) = library_with(&["Crate/01 - One.wav"]);
        fs::create_dir_all(dest_dir.join("Empty Crate")).unwrap();
        let state = state_in(&tmp);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        let empty = compute_folder_id("dest", "Empty Crate");

        let revealed = state
            .resolve_reveal_path(&empty)
            .expect("empty folder reveal");
        assert!(
            revealed.ends_with("SoulseekSync/Empty Crate"),
            "{revealed:?}"
        );

        state.rename_folder(&empty, "Warmup").unwrap();
        let revealed = state
            .resolve_reveal_path(&empty)
            .expect("renamed folder reveal");
        assert!(revealed.ends_with("SoulseekSync/Warmup"), "{revealed:?}");
    }

    #[test]
    fn version_0_cache_db_is_rebuilt_to_version_1_and_keeps_its_waveform_rows() {
        use crate::waveform::{WaveformCacheKey, WaveformResponse, WaveformService};
        use rusqlite::Connection;

        let tmp = tempfile::tempdir().expect("tempdir");
        let cache_db = tmp.path().join("library_cache.db");
        let waveform_key = WaveformCacheKey {
            root_key: "dest".to_string(),
            rel_path: "Crate/Track.wav".to_string(),
            size_bytes: 1_000,
            mtime_ns: 7,
        };
        {
            // The tables as the app created them before the cache had a schema version.
            let conn = Connection::open(&cache_db).unwrap();
            conn.execute_batch(
                "CREATE TABLE track_meta_cache (
                    root_key TEXT NOT NULL, rel_path TEXT NOT NULL, size_bytes INTEGER NOT NULL,
                    mtime_ns INTEGER NOT NULL, title TEXT NOT NULL, artist TEXT NOT NULL,
                    album TEXT NOT NULL, track_number INTEGER, duration_secs REAL NOT NULL,
                    format TEXT NOT NULL, mime_type TEXT NOT NULL, bitrate INTEGER,
                    sample_rate INTEGER, bit_depth INTEGER, has_artwork INTEGER NOT NULL,
                    lossless INTEGER NOT NULL,
                    PRIMARY KEY (root_key, rel_path, size_bytes, mtime_ns));
                 INSERT INTO track_meta_cache VALUES
                    ('dest', 'Crate/Track.wav', 1000, 7, 'Stale', 'Stale', '', NULL, 1.0,
                     'WAV', 'audio/wav', NULL, NULL, NULL, 0, 1);
                 CREATE TABLE waveform_cache (
                    root_key TEXT NOT NULL, rel_path TEXT NOT NULL, size_bytes INTEGER NOT NULL,
                    mtime_ns INTEGER NOT NULL, peaks_json TEXT NOT NULL, updated_at TEXT NOT NULL,
                    PRIMARY KEY (root_key, rel_path, size_bytes, mtime_ns));
                 INSERT INTO waveform_cache VALUES
                    ('dest', 'Crate/Track.wav', 1000, 7, '[0.25,1.0]', '2026-12-01T00:00:00Z');",
            )
            .unwrap();
        }

        test_state(tmp.path().to_path_buf(), cache_db.clone());

        let conn = Connection::open(&cache_db).unwrap();
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, 1);
        let columns: Vec<String> = conn
            .prepare("SELECT name FROM pragma_table_info('track_meta_cache')")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert!(columns.contains(&"tag_key_raw".to_string()), "{columns:?}");
        assert!(columns.contains(&"tag_bpm_raw".to_string()), "{columns:?}");
        let meta_rows: i64 = conn
            .query_row("SELECT COUNT(*) FROM track_meta_cache", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(
            meta_rows, 0,
            "version 0 metadata rows lack key and BPM text"
        );

        let waveforms = WaveformService::new(cache_db.clone()).unwrap();
        assert_eq!(
            waveforms.get_or_enqueue(waveform_key, tmp.path().join("missing.wav")),
            WaveformResponse::Ready {
                peaks: vec![0.25, 1.0]
            }
        );

        // At version 1, opening the cache again keeps the metadata rows a scan wrote.
        let dest_dir = tmp.path().join("SoulseekSync");
        fs::create_dir_all(dest_dir.join("Crate")).unwrap();
        fs::copy(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav"),
            dest_dir.join("Crate").join("Track.wav"),
        )
        .unwrap();
        let state = test_state(tmp.path().to_path_buf(), cache_db.clone());
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        test_state(tmp.path().to_path_buf(), cache_db);
        let meta_rows: i64 = conn
            .query_row("SELECT COUNT(*) FROM track_meta_cache", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(meta_rows, 1);
    }

    #[test]
    fn scan_shows_key_and_bpm_tags_as_camelot_key_and_bpm_with_value_source_tag() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_dir = tmp.path().join("SoulseekSync");
        let crate_dir = dest_dir.join("Crate");
        fs::create_dir_all(&crate_dir).unwrap();
        let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures");
        // TKEY "7m" and TBPM "124", written by mutagen (shared/fixtures/tags/make_key_bpm_fixtures.py).
        fs::copy(
            fixtures.join("tags/golden_tkey_7m_tbpm_124.wav"),
            crate_dir.join("01 - Tagged.wav"),
        )
        .unwrap();
        fs::copy(
            fixtures.join("waveform_golden.wav"),
            crate_dir.join("02 - Untagged.wav"),
        )
        .unwrap();

        let state = test_state(
            tmp.path().to_path_buf(),
            tmp.path().join("library_cache.db"),
        );
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        let playlist = &state.list_playlists(Some("dest")).unwrap()[0];
        let tracks = state.get_playlist(&playlist.id).unwrap().tracks;

        let tagged = &tracks[0];
        assert_eq!(tagged.filename, "01 - Tagged.wav");
        assert_eq!(
            tagged.key,
            Some(TrackKey {
                camelot: "2A".to_string(),
                source: ValueSource::Tag
            })
        );
        assert_eq!(
            tagged.bpm,
            Some(TrackBpm {
                value: 124.0,
                source: ValueSource::Tag
            })
        );
        assert_eq!(tagged.analysis, AnalysisState::NotNeeded);
        let json = serde_json::to_value(tagged).unwrap();
        assert_eq!(
            json["key"],
            serde_json::json!({ "camelot": "2A", "source": "tag" })
        );
        assert_eq!(
            json["bpm"],
            serde_json::json!({ "value": 124.0, "source": "tag" })
        );
        assert_eq!(json["analysis"], "not_needed");

        let untagged = &tracks[1];
        assert_eq!(untagged.key, None);
        assert_eq!(untagged.bpm, None);
        assert_eq!(untagged.analysis, AnalysisState::Queued);
        assert_eq!(
            serde_json::to_value(untagged).unwrap()["analysis"],
            "queued"
        );

        // A second scan reads the key and BPM text back from the metadata cache.
        state.rescan(None).unwrap();
        let cached = state.get_track(&tagged.id).unwrap().unwrap();
        assert_eq!(cached.key, tagged.key);
        assert_eq!(cached.bpm, tagged.bpm);
    }

    #[test]
    fn scan_reads_flac_and_mp4_key_fields_in_priority_order() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_dir = tmp.path().join("SoulseekSync");
        let crate_dir = dest_dir.join("Crate");
        fs::create_dir_all(&crate_dir).unwrap();
        // Built by shared/fixtures/tags/make_key_bpm_fixtures.py.
        let tags = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/tags");
        for (fixture, name) in [
            (
                "golden_initialkey_10m_key_gm_bpm_122_5.flac",
                "01 - Initial Key.flac",
            ),
            (
                "golden_mik_key_fsharpm_bpm_0.flac",
                "02 - Mixed In Key.flac",
            ),
            ("golden_initialkey_abm_tmpo_126.m4a", "03 - iTunes.m4a"),
        ] {
            fs::copy(tags.join(fixture), crate_dir.join(name)).unwrap();
        }

        let state = test_state(
            tmp.path().to_path_buf(),
            tmp.path().join("library_cache.db"),
        );
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        let playlist = &state.list_playlists(Some("dest")).unwrap()[0];
        let shown: Vec<(String, Option<String>, Option<f32>, AnalysisState)> = state
            .get_playlist(&playlist.id)
            .unwrap()
            .tracks
            .into_iter()
            .map(|t| {
                (
                    t.filename,
                    t.key.map(|k| k.camelot),
                    t.bpm.map(|b| b.value),
                    t.analysis,
                )
            })
            .collect();

        assert_eq!(
            shown,
            vec![
                // INITIALKEY "10m" wins over Mixed In Key's KEY for "Gm".
                (
                    "01 - Initial Key.flac".to_string(),
                    Some("5A".to_string()),
                    Some(122.5),
                    AnalysisState::NotNeeded
                ),
                // Only Mixed In Key's KEY for "F#m"; BPM "0" is an empty field.
                (
                    "02 - Mixed In Key.flac".to_string(),
                    Some("11A".to_string()),
                    None,
                    AnalysisState::Queued
                ),
                // ----:com.apple.iTunes:initialkey "Abm" and tmpo 126.
                (
                    "03 - iTunes.m4a".to_string(),
                    Some("1A".to_string()),
                    Some(126.0),
                    AnalysisState::NotNeeded
                ),
            ]
        );
    }

    #[test]
    fn a_fill_empty_write_in_every_writer_format_reads_back_as_file_tags_and_keeps_the_other_fields(
    ) {
        use crate::fill_empty_writer::{prepare_fill_empty, PrepareOutcome};

        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_dir = tmp.path().join("SoulseekSync");
        let crate_dir = dest_dir.join("Crate");
        fs::create_dir_all(&crate_dir).unwrap();
        // Built by shared/fixtures/tags/make_fill_empty_writer_fixtures.py.
        let tags = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/tags");
        let fixtures = [
            "writer_empty.aiff",
            "writer_empty.flac",
            "writer_empty.m4a",
            "writer_empty.wav",
            "writer_empty_v23.mp3",
        ];
        for fixture in fixtures {
            fs::copy(tags.join(fixture), crate_dir.join(fixture)).unwrap();
        }
        let state = test_state(
            tmp.path().to_path_buf(),
            tmp.path().join("library_cache.db"),
        );
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        let dest_dir = dest_dir.canonicalize().unwrap();

        // Every field the scan reads from a file, except the key, the BPM and the size and
        // mtime the write changes.
        let fields = |t: &Track| {
            format!(
                "{} | {} | {} | {} | {:?} | {} | {} | {} | {:?} | {:?} | {:?} | {} | {}",
                t.filename,
                t.title,
                t.artist,
                t.album,
                t.track_number,
                t.duration_secs,
                t.format,
                t.mime_type,
                t.bitrate,
                t.sample_rate,
                t.bit_depth,
                t.has_artwork,
                t.lossless,
            )
        };
        let before = state.list_tracks(Some("dest")).unwrap();
        assert_eq!(before.len(), fixtures.len());
        assert!(before.iter().all(|t| t.key.is_none() && t.bpm.is_none()));

        let temp_dir = tmp.path().join(".soulsync-desktop-tmp");
        for track in &before {
            let path = dest_dir.join(&track.rel_path);
            match prepare_fill_empty(&path, &temp_dir, Some(a_minor()), Some(123.4), None).unwrap()
            {
                PrepareOutcome::Ready(prepared) => prepared.commit_over(&path).unwrap(),
                other => panic!(
                    "{}: expected a prepared write, got {other:?}",
                    track.filename
                ),
            }
        }
        state.rescan(None).unwrap();
        let after = state.list_tracks(Some("dest")).unwrap();

        assert_eq!(
            after.iter().map(fields).collect::<Vec<_>>(),
            before.iter().map(fields).collect::<Vec<_>>()
        );
        for track in &after {
            assert_eq!(
                (track.key.clone(), track.bpm.clone()),
                (
                    Some(TrackKey {
                        camelot: "8A".to_string(),
                        source: ValueSource::Tag
                    }),
                    Some(TrackBpm {
                        value: 123.0,
                        source: ValueSource::Tag
                    })
                ),
                "{}",
                track.filename
            );
        }
    }

    #[test]
    fn an_mp3_with_a_broken_lyrics3_tag_scans_with_its_file_tags_and_takes_a_fill_empty_write() {
        use crate::fill_empty_writer::{prepare_fill_empty, PrepareOutcome};

        // An ID3v1 tag, which follows a Lyrics3 tag at the end of an MP3.
        let mut id3v1 = b"TAG".to_vec();
        for field in [&b"V1 Title"[..], b"V1 Artist", b"V1 Album"] {
            id3v1.extend_from_slice(field);
            id3v1.resize(id3v1.len() + 30 - field.len(), 0);
        }
        id3v1.extend_from_slice(b"2001");
        id3v1.resize(127, 0);
        id3v1.push(0xff);
        assert_eq!(id3v1.len(), 128);

        // A Lyrics3 v2 tag: the body, its 6-digit size and the LYRICS200 footer.
        let lyrics3v2 = |body: &[u8]| {
            let mut tag = body.to_vec();
            tag.extend_from_slice(format!("{:06}", body.len()).as_bytes());
            tag.extend_from_slice(b"LYRICS200");
            tag
        };
        let broken_lyrics3 = [
            (
                "field size past the end",
                lyrics3v2(b"LYRICSBEGININD00003110LYR00500short"),
            ),
            (
                "LYRICSEND footer with no LYRICSBEGIN",
                b"LYRICSEND".to_vec(),
            ),
            (
                "LYRICS200 footer with no header",
                b"000000LYRICS200".to_vec(),
            ),
            (
                "non-numeric field size",
                lyrics3v2(b"LYRICSBEGININD00003110LYR0001xabc"),
            ),
        ];

        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_dir = tmp.path().join("SoulseekSync");
        let folder = dest_dir.join("Lyrics3");
        fs::create_dir_all(&folder).unwrap();
        // Tagged "Silent Tune" by "Fixture Artist" in ID3v2.3.
        let mp3 = fs::read(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../shared/fixtures/tags/writer_empty_v23.mp3"),
        )
        .unwrap();
        // The control file has the same ID3v1 tag and no Lyrics3 tag.
        fs::write(folder.join("control.mp3"), [&mp3[..], &id3v1].concat()).unwrap();
        for (n, (_, lyrics3)) in broken_lyrics3.iter().enumerate() {
            fs::write(
                folder.join(format!("broken {n}.mp3")),
                [&mp3[..], lyrics3, &id3v1].concat(),
            )
            .unwrap();
        }
        let state = test_state(
            tmp.path().to_path_buf(),
            tmp.path().join("library_cache.db"),
        );
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        let dest_dir = dest_dir.canonicalize().unwrap();

        let fields = |t: &Track| {
            format!(
                "{} | {} | {} | {:?} | {:?} | {}",
                t.title, t.artist, t.duration_secs, t.bitrate, t.sample_rate, t.format,
            )
        };
        let before = state.list_tracks(Some("dest")).unwrap();
        let control = before
            .iter()
            .find(|t| t.filename == "control.mp3")
            .expect("control track");
        assert_eq!(
            (control.title.as_str(), control.artist.as_str()),
            ("Silent Tune", "Fixture Artist")
        );
        assert!(control.duration_secs > 0.0);
        let temp_dir = tmp.path().join(".soulsync-desktop-tmp");
        for (n, (form, _)) in broken_lyrics3.iter().enumerate() {
            let filename = format!("broken {n}.mp3");
            let track = before
                .iter()
                .find(|t| t.filename == filename)
                .unwrap_or_else(|| panic!("{form}: no track"));
            assert_eq!(fields(track), fields(control), "{form}");

            let path = dest_dir.join(&track.rel_path);
            match prepare_fill_empty(&path, &temp_dir, Some(a_minor()), Some(123.4), None) {
                Ok(PrepareOutcome::Ready(prepared)) => prepared.commit_over(&path).unwrap(),
                other => panic!("{form}: expected a prepared write, got {other:?}"),
            }
        }

        state.rescan(None).unwrap();
        let after = state.list_tracks(Some("dest")).unwrap();
        for (n, (form, _)) in broken_lyrics3.iter().enumerate() {
            let filename = format!("broken {n}.mp3");
            let track = after
                .iter()
                .find(|t| t.filename == filename)
                .unwrap_or_else(|| panic!("{form}: no track after the write"));
            assert_eq!(fields(track), fields(control), "{form}");
            assert_eq!(
                (
                    track.key.as_ref().map(|k| k.camelot.as_str()),
                    track.bpm.as_ref().map(|b| b.value)
                ),
                (Some("8A"), Some(123.0)),
                "{form}"
            );
        }
    }

    /// A dest root holding an untagged WAV and a FLAC with a key tag and BPM "0".
    fn library_with_key_only_flac() -> (tempfile::TempDir, PathBuf) {
        let (tmp, dest_dir) = library_with(&["Crate/01 - Untagged.wav"]);
        let tags = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/tags");
        fs::copy(
            tags.join("golden_mik_key_fsharpm_bpm_0.flac"),
            dest_dir.join("Crate/02 - Key only.flac"),
        )
        .unwrap();
        (tmp, dest_dir)
    }

    fn backlog_names(state: &LibraryState) -> Vec<String> {
        state
            .analysis_backlog(usize::MAX, &HashSet::new())
            .iter()
            .map(|job| {
                job.abs_path
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect()
    }

    fn a_minor() -> crate::harmonic::CamelotKey {
        crate::harmonic::CamelotKey {
            number: 8,
            mode: crate::harmonic::KeyMode::Minor,
        }
    }

    #[test]
    fn a_new_analyzer_id_re_queues_only_values_a_file_still_needs_from_analysis() {
        let (tmp, dest_dir) = library_with_key_only_flac();
        let state = state_in(&tmp);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        for job in state.analysis_backlog(usize::MAX, &HashSet::new()) {
            let outcome = AnalysisOutcome::Done {
                key: Some(a_minor()),
                bpm: Some(120.0),
            };
            state.record_analysis(&job, outcome).unwrap();
        }
        assert!(backlog_names(&state).is_empty());

        // An older key analyzer analyzed both files.
        let ids = file_ids(&state);
        for rel in ["Crate/01 - Untagged.wav", "Crate/02 - Key only.flac"] {
            let mut record = state.db.analysis_records().unwrap()[&ids[rel]].clone();
            record.key_analyzer = "libkeyfinder-2.2.7".to_string();
            state
                .db
                .store_analysis(ids[rel], &record, None, FillEmptyWrite::Pending)
                .unwrap();
        }
        drop(state);

        // The FLAC has a key tag, so only the untagged WAV needs its key again.
        let restarted = state_in(&tmp);
        assert_eq!(backlog_names(&restarted), vec!["01 - Untagged.wav"]);
    }

    #[test]
    fn bpms_that_stratum_dsp_detected_are_re_queued_and_current_ones_are_not() {
        let (tmp, dest_dir) = library_with_key_only_flac();
        let state = state_in(&tmp);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        for job in state.analysis_backlog(usize::MAX, &HashSet::new()) {
            let outcome = AnalysisOutcome::Done {
                key: Some(a_minor()),
                bpm: Some(120.0),
            };
            state.record_analysis(&job, outcome).unwrap();
        }
        assert!(backlog_names(&state).is_empty());

        // stratum-dsp, the BPM analyzer before tempo-cnn, detected the WAV's BPM.
        let wav = file_ids(&state)["Crate/01 - Untagged.wav"];
        let mut record = state.db.analysis_records().unwrap()[&wav].clone();
        record.bpm_analyzer = "stratum-dsp-2.2.0".to_string();
        state
            .db
            .store_analysis(wav, &record, None, FillEmptyWrite::Pending)
            .unwrap();
        drop(state);

        // The FLAC's BPM came from the current analyzer, so only the WAV runs again.
        let restarted = state_in(&tmp);
        let backlog = restarted.analysis_backlog(usize::MAX, &HashSet::new());
        assert_eq!(backlog_names(&restarted), vec!["01 - Untagged.wav"]);
        assert!(backlog[0].needs_bpm);
    }

    #[test]
    fn record_analysis_marks_a_fill_empty_write_pending_only_for_values_the_file_lacks_a_tag_for() {
        let (tmp, dest_dir) = library_with_key_only_flac();
        let state = state_in(&tmp);
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        let ids = file_ids(&state);
        let jobs: HashMap<String, AnalysisJob> = state
            .analysis_backlog(usize::MAX, &HashSet::new())
            .into_iter()
            .map(|job| {
                (
                    job.abs_path
                        .file_name()
                        .unwrap()
                        .to_string_lossy()
                        .into_owned(),
                    job,
                )
            })
            .collect();
        let fill_empty_write = |rel: &str| state.db.analysis_fill_empty_write(ids[rel]).unwrap();
        let record = |name: &str, outcome| state.record_analysis(&jobs[name], outcome).unwrap();
        let done =
            |key: Option<crate::harmonic::CamelotKey>, bpm| AnalysisOutcome::Done { key, bpm };

        // The FLAC has a key tag: a detected key alone writes nothing, a detected BPM does.
        record("02 - Key only.flac", done(Some(a_minor()), None));
        assert_eq!(
            fill_empty_write("Crate/02 - Key only.flac").as_deref(),
            Some("not_needed")
        );
        record("02 - Key only.flac", done(Some(a_minor()), Some(120.0)));
        assert_eq!(
            fill_empty_write("Crate/02 - Key only.flac").as_deref(),
            Some("pending")
        );

        // The WAV has no tags: any detected value is pending; nothing detected is not needed.
        record("01 - Untagged.wav", done(None, None));
        assert_eq!(
            fill_empty_write("Crate/01 - Untagged.wav").as_deref(),
            Some("not_needed")
        );
        record("01 - Untagged.wav", done(Some(a_minor()), None));
        assert_eq!(
            fill_empty_write("Crate/01 - Untagged.wav").as_deref(),
            Some("pending")
        );
    }

    #[test]
    fn unconfigured_library_scans_nothing_queues_no_analysis_and_writes_nothing_outside_data_and_cache(
    ) {
        let sandbox = tempfile::tempdir().expect("sandbox tempdir");
        let data_dir = sandbox.path().join("data");
        let cache_dir = sandbox.path().join("caches");
        let cache_db = cache_dir.join("library_cache.db");
        let db_path = data_dir.join("library.db");

        // Unrelated audio folder outside data/cache must never be scanned or touched.
        let bystander_dir = sandbox.path().join("bystander");
        fs::create_dir_all(&bystander_dir).unwrap();
        let bystander_wav = bystander_dir.join("01 - Bystander.wav");
        fs::copy(golden_wav(), &bystander_wav).unwrap();
        let bystander_bytes = fs::read(&bystander_wav).unwrap();

        let app_db = Arc::new(AppDb::open(&db_path, &[crate::core_migrations()]).unwrap());
        let settings = crate::settings::SettingsStore::new(Arc::clone(&app_db));
        let plan = crate::settings::LegacyMigrationPlan::new(
            data_dir.join("config.json"),
            crate::app_paths::DestRootPath::from_path(bystander_dir.clone()).unwrap(),
        );
        assert_eq!(
            settings
                .migrate_legacy_library_roots_with(&plan, |_| {
                    panic!("fresh launch must not probe any sentinel")
                })
                .unwrap(),
            crate::settings::LibraryRootMigrationOutcome::InitializedUnset
        );

        let state = LibraryState::new(
            data_dir.clone(),
            cache_db,
            Arc::clone(&app_db),
            Arc::new(IgnoringObserver),
        )
        .unwrap();

        assert_eq!(
            state.get_root_config().unwrap(),
            LibraryRootConfig {
                dest_root: None,
                share_root: None,
                dest_available: false,
            }
        );

        state.ensure_scanned().unwrap();
        let rescan = state.rescan(None).unwrap();
        assert_eq!((rescan.playlists, rescan.tracks), (0, 0));
        assert!(state.list_roots().unwrap().is_empty());
        assert!(state.list_playlists(None).unwrap().is_empty());
        assert!(state.list_tracks(None).unwrap().is_empty());
        assert!(state.folder_tree().unwrap().is_empty());
        assert!(state
            .analysis_backlog(usize::MAX, &HashSet::new())
            .is_empty());

        let file_count: i64 = app_db
            .read(|conn| {
                let count = conn.query_row("SELECT COUNT(*) FROM files", [], |r| r.get(0))?;
                Ok::<_, crate::app_db::AppDbError>(count)
            })
            .unwrap();
        assert_eq!(file_count, 0);

        assert!(!data_dir.join("config.json").exists());
        assert!(!bystander_dir.join(".soulsync-dest").exists());
        assert_eq!(fs::read(&bystander_wav).unwrap(), bystander_bytes);
        let mut top_entries: Vec<String> = fs::read_dir(sandbox.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        top_entries.sort();
        assert_eq!(top_entries, vec!["bystander", "caches", "data"]);
    }

    #[test]
    fn set_library_root_adopts_or_creates_sentinel_persists_in_settings_and_tracks_dest_available()
    {
        use std::os::unix::fs::MetadataExt;

        let tmp = tempfile::tempdir().expect("tempdir");
        let data_dir = tmp.path().join("data");
        let cache_db = tmp.path().join("caches").join("library_cache.db");
        let db_path = data_dir.join("library.db");

        // Folder A: no sentinel yet -> set_library_root creates one and persists UUID.
        let dest_a = tmp.path().join("LibraryA");
        fs::create_dir_all(dest_a.join("CrateA")).unwrap();
        fs::copy(golden_wav(), dest_a.join("CrateA/01 - One.wav")).unwrap();

        let app_db = Arc::new(AppDb::open(&db_path, &[crate::core_migrations()]).unwrap());
        let state = LibraryState::new(
            data_dir.clone(),
            cache_db.clone(),
            Arc::clone(&app_db),
            Arc::new(IgnoringObserver),
        )
        .unwrap();

        let res_a = state
            .set_library_root(dest_a.to_string_lossy().into_owned())
            .unwrap();
        assert_eq!((res_a.playlists, res_a.tracks), (1, 1));
        assert!(!data_dir.join("config.json").exists());

        let dest_a_canon = dest_a.canonicalize().unwrap();
        assert_eq!(
            state.get_root_config().unwrap(),
            LibraryRootConfig {
                dest_root: Some(dest_a_canon.to_string_lossy().into_owned()),
                share_root: None,
                dest_available: true,
            }
        );
        let sentinel_a = dest_a_canon.join(".soulsync-dest");
        assert!(sentinel_a.is_file());
        let settings = crate::settings::SettingsStore::new(Arc::clone(&app_db));
        let stored_uuid_a = settings
            .library_roots()
            .unwrap()
            .dest_sentinel_uuid()
            .cloned()
            .expect("sentinel uuid persisted in settings store");
        assert!(crate::dest_sentinel::is_dest_available(
            &crate::app_paths::DestRootPath::from_path(dest_a_canon.clone()).unwrap(),
            &stored_uuid_a,
        ));

        // Corrupt or mismatched sentinel flips dest_available to false and marks nothing vanished.
        let before_ids = file_ids(&state);
        fs::write(
            &sentinel_a,
            "{\n  \"volume_uuid\": \"DIFFERENT-UUID\",\n  \"created_at\": \"2026-12-06T00:00:00Z\"\n}\n",
        )
        .unwrap();
        assert!(!state.get_root_config().unwrap().dest_available);
        state.rescan(None).unwrap();
        let roots = state.list_roots().unwrap();
        assert_eq!(roots.len(), 1);
        assert_eq!(roots[0].label, "LibraryA");
        assert!(!roots[0].available);
        assert!(state.list_tracks(None).unwrap().is_empty());
        assert!(state.vanished_file_ids().is_empty());

        // Restoring the matching sentinel makes dest available again with file IDs preserved.
        fs::write(
            &sentinel_a,
            format!(
                "{{\n  \"volume_uuid\": \"{}\",\n  \"created_at\": \"2026-12-06T00:00:00Z\"\n}}\n",
                stored_uuid_a.as_str()
            ),
        )
        .unwrap();
        assert!(state.get_root_config().unwrap().dest_available);
        state.rescan(None).unwrap();
        assert_eq!(file_ids(&state), before_ids);

        // Folder B: pre-existing valid sentinel -> adopted without overwriting bytes or inode.
        let dest_b = tmp.path().join("LibraryB");
        fs::create_dir_all(dest_b.join("CrateB")).unwrap();
        fs::copy(golden_wav(), dest_b.join("CrateB/02 - Two.wav")).unwrap();
        let sentinel_b = dest_b.join(".soulsync-dest");
        let original_b = "{\n  \"volume_uuid\": \"PRE-EXISTING-UUID-B\",\n  \"created_at\": \"2026-01-01T00:00:00Z\"\n}\n";
        fs::write(&sentinel_b, original_b).unwrap();
        let ino_before = fs::metadata(&sentinel_b).unwrap().ino();

        state
            .set_library_root(dest_b.to_string_lossy().into_owned())
            .unwrap();
        assert_eq!(fs::read_to_string(&sentinel_b).unwrap(), original_b);
        assert_eq!(fs::metadata(&sentinel_b).unwrap().ino(), ino_before);
        assert_eq!(
            settings
                .library_roots()
                .unwrap()
                .dest_sentinel_uuid()
                .map(|u| u.as_str().to_string()),
            Some("PRE-EXISTING-UUID-B".to_string())
        );

        // Folder C: corrupt sentinel -> rejected with Sentinel(Corrupt) without modifying disk or persisted settings.
        let dest_c = tmp.path().join("LibraryC");
        fs::create_dir_all(&dest_c).unwrap();
        fs::write(dest_c.join(".soulsync-dest"), b"not-json").unwrap();
        assert!(matches!(
            state.set_library_root(dest_c.to_string_lossy().into_owned()),
            Err(LibraryRootError::Sentinel(
                DestSentinelError::Corrupt { .. }
            ))
        ));
        assert_eq!(
            fs::read(dest_c.join(".soulsync-dest")).unwrap(),
            b"not-json"
        );
        assert_eq!(
            state.get_root_config().unwrap().dest_root,
            Some(
                dest_b
                    .canonicalize()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned()
            )
        );

        // Unmounted /Volumes path -> rejected with VolumeNotMounted without creating stub folders.
        let unmounted = PathBuf::from("/Volumes/__soulsync_test_unmounted_vol__/Dest");
        assert!(matches!(
            state.set_library_root(unmounted.to_string_lossy().into_owned()),
            Err(LibraryRootError::VolumeNotMounted { .. })
        ));
        assert!(!unmounted.exists());

        // Persists across LibraryState restart using the same AppDb.
        drop(state);
        let restarted =
            LibraryState::new(data_dir, cache_db, app_db, Arc::new(IgnoringObserver)).unwrap();
        let cfg = restarted.get_root_config().unwrap();
        assert_eq!(
            cfg.dest_root,
            Some(
                dest_b
                    .canonicalize()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned()
            )
        );
        assert!(cfg.dest_available);
        assert_eq!(restarted.list_tracks(Some("dest")).unwrap().len(), 1);
    }

    #[test]
    fn set_share_root_persists_excludes_dest_avoids_duplicates_uses_folder_names_and_clears() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let data_dir = tmp.path().join("data");
        let cache_db = tmp.path().join("caches").join("library_cache.db");
        let db_path = data_dir.join("library.db");

        // Parent folder named "Music" (previously special-cased to "SSD Music") containing dest
        // both directly and in a nested layout, plus an unrelated sibling share folder.
        let music_dir = tmp.path().join("Music");
        let nested_dest = music_dir.join("Nested").join("Drops");
        let direct_dest = music_dir.join("SoulseekSync");
        let sibling_share = tmp.path().join("ExtraCrate");
        fs::create_dir_all(direct_dest.join("DestCrate")).unwrap();
        fs::create_dir_all(nested_dest.join("NestedCrate")).unwrap();
        fs::create_dir_all(music_dir.join("ShareCrate")).unwrap();
        fs::create_dir_all(sibling_share.join("Vinyl")).unwrap();
        fs::copy(golden_wav(), direct_dest.join("DestCrate/01 - Dest.wav")).unwrap();
        fs::copy(
            golden_wav(),
            nested_dest.join("NestedCrate/02 - Nested.wav"),
        )
        .unwrap();
        fs::copy(golden_wav(), music_dir.join("ShareCrate/03 - Share.wav")).unwrap();
        fs::copy(golden_wav(), sibling_share.join("Vinyl/04 - Sibling.wav")).unwrap();

        let app_db = Arc::new(AppDb::open(&db_path, &[crate::core_migrations()]).unwrap());
        let state = LibraryState::new(
            data_dir.clone(),
            cache_db.clone(),
            Arc::clone(&app_db),
            Arc::new(IgnoringObserver),
        )
        .unwrap();

        // 1. Direct parent share root: uses folder's own name "Music" (never "SSD Music") and
        // excludes dest_root so dest tracks never appear twice.
        state
            .set_library_root(direct_dest.to_string_lossy().into_owned())
            .unwrap();
        state
            .set_share_root(Some(music_dir.to_string_lossy().into_owned()))
            .unwrap();

        let roots = state.list_roots().unwrap();
        let root_labels: Vec<(&str, &str)> = roots
            .iter()
            .map(|r| (r.key.as_str(), r.label.as_str()))
            .collect();
        assert_eq!(
            root_labels,
            vec![("dest", "SoulseekSync"), ("share", "Music")]
        );
        assert_eq!(
            state
                .list_tracks(Some("dest"))
                .unwrap()
                .iter()
                .map(|t| t.rel_path.as_str())
                .collect::<Vec<_>>(),
            vec!["DestCrate/01 - Dest.wav"]
        );
        let share_rels: Vec<String> = state
            .list_tracks(Some("share"))
            .unwrap()
            .into_iter()
            .map(|t| t.rel_path)
            .collect();
        assert!(share_rels.contains(&"ShareCrate/03 - Share.wav".to_string()));
        assert!(
            share_rels.iter().all(|r| !r.contains("SoulseekSync")),
            "share root must exclude direct child dest_root: {share_rels:?}"
        );

        // 2. Nested dest_root inside share_root: excludes only nested_dest, NOT sibling folder
        // named "SoulseekSync" or "Drops".
        state
            .set_library_root(nested_dest.to_string_lossy().into_owned())
            .unwrap();
        let nested_share_rels: Vec<String> = state
            .list_tracks(Some("share"))
            .unwrap()
            .into_iter()
            .map(|t| t.rel_path)
            .collect();
        assert!(
            nested_share_rels
                .iter()
                .all(|r| !r.contains("Nested/Drops")),
            "share root must exclude nested dest_root: {nested_share_rels:?}"
        );
        assert!(nested_share_rels.contains(&"SoulseekSync/DestCrate/01 - Dest.wav".to_string()));
        assert!(nested_share_rels.contains(&"ShareCrate/03 - Share.wav".to_string()));

        // 3. Same folder for both dest and share: avoids duplicate roots and tracks.
        state
            .set_library_root(direct_dest.to_string_lossy().into_owned())
            .unwrap();
        state
            .set_share_root(Some(direct_dest.to_string_lossy().into_owned()))
            .unwrap();
        let same_roots = state.list_roots().unwrap();
        assert_eq!(same_roots.len(), 1);
        assert_eq!(same_roots[0].key, "dest");
        assert_eq!(state.list_tracks(None).unwrap().len(), 1);
        assert_eq!(
            state.get_root_config().unwrap(),
            LibraryRootConfig {
                dest_root: Some(
                    direct_dest
                        .canonicalize()
                        .unwrap()
                        .to_string_lossy()
                        .into_owned()
                ),
                share_root: Some(
                    direct_dest
                        .canonicalize()
                        .unwrap()
                        .to_string_lossy()
                        .into_owned()
                ),
                dest_available: true,
            }
        );

        // 4. Separate sibling share root persists across restart.
        state
            .set_share_root(Some(sibling_share.to_string_lossy().into_owned()))
            .unwrap();
        drop(state);
        let restarted =
            LibraryState::new(data_dir, cache_db, app_db, Arc::new(IgnoringObserver)).unwrap();
        let restarted_roots = restarted.list_roots().unwrap();
        assert_eq!(
            restarted_roots
                .iter()
                .map(|r| (r.key.as_str(), r.label.as_str(), r.track_count))
                .collect::<Vec<_>>(),
            vec![("dest", "SoulseekSync", 1), ("share", "ExtraCrate", 1)]
        );

        // 5. Clearing share root removes only the share root and keeps dest intact.
        restarted.set_share_root(None).unwrap();
        assert_eq!(
            restarted.get_root_config().unwrap(),
            LibraryRootConfig {
                dest_root: Some(
                    direct_dest
                        .canonicalize()
                        .unwrap()
                        .to_string_lossy()
                        .into_owned()
                ),
                share_root: None,
                dest_available: true,
            }
        );
        let after_clear = restarted.list_roots().unwrap();
        assert_eq!(after_clear.len(), 1);
        assert_eq!(after_clear[0].key, "dest");
        assert_eq!(restarted.list_tracks(None).unwrap().len(), 1);

        // Rejects invalid share paths with typed error variants without altering saved share root.
        assert!(matches!(
            restarted.set_share_root(Some("   ".to_string())),
            Err(LibraryRootError::InvalidPath(RootPathError::Empty))
        ));
        assert!(matches!(
            restarted.set_share_root(Some("relative/share".to_string())),
            Err(LibraryRootError::InvalidPath(
                RootPathError::NotAbsolute { .. }
            ))
        ));
        assert!(matches!(
            restarted.set_share_root(Some(
                "/Volumes/__soulsync_test_unmounted_vol__/Share".to_string()
            )),
            Err(LibraryRootError::VolumeNotMounted { .. })
        ));
    }

    #[test]
    fn library_root_methods_return_typed_errors_preserving_sources() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let data_dir = tmp.path().join("data");
        let cache_db = tmp.path().join("caches").join("library_cache.db");
        let db_path = data_dir.join("library.db");

        let app_db = Arc::new(AppDb::open(&db_path, &[crate::core_migrations()]).unwrap());
        let state = LibraryState::new(
            data_dir,
            cache_db,
            Arc::clone(&app_db),
            Arc::new(IgnoringObserver),
        )
        .unwrap();

        // 1. Invalid path variants preserve RootPathError as source.
        let empty_err = state.set_library_root("   ".to_string()).unwrap_err();
        assert!(matches!(
            empty_err,
            LibraryRootError::InvalidPath(RootPathError::Empty)
        ));
        assert!(empty_err
            .source()
            .and_then(|s| s.downcast_ref::<RootPathError>())
            .is_some());

        let rel_err = state
            .set_library_root("relative/dest".to_string())
            .unwrap_err();
        assert!(matches!(
            rel_err,
            LibraryRootError::InvalidPath(RootPathError::NotAbsolute { ref path })
                if path == Path::new("relative/dest")
        ));

        let share_rel_err = state
            .set_share_root(Some("relative/share".to_string()))
            .unwrap_err();
        assert!(matches!(
            share_rel_err,
            LibraryRootError::InvalidPath(RootPathError::NotAbsolute { ref path })
                if path == Path::new("relative/share")
        ));
        assert!(share_rel_err
            .source()
            .and_then(|s| s.downcast_ref::<RootPathError>())
            .is_some());

        // 2. Unmounted external volume returns VolumeNotMounted for both dest and share.
        let unmounted_dest = PathBuf::from("/Volumes/__soulsync_test_unmounted_vol__/Dest");
        let vol_dest_err = state
            .set_library_root(unmounted_dest.to_string_lossy().into_owned())
            .unwrap_err();
        assert!(matches!(
            vol_dest_err,
            LibraryRootError::VolumeNotMounted { ref mount_point, ref path }
                if mount_point == Path::new("/Volumes/__soulsync_test_unmounted_vol__")
                    && path == &unmounted_dest
        ));

        let unmounted_share = PathBuf::from("/Volumes/__soulsync_test_unmounted_vol__/Share");
        let vol_share_err = state
            .set_share_root(Some(unmounted_share.to_string_lossy().into_owned()))
            .unwrap_err();
        assert!(matches!(
            vol_share_err,
            LibraryRootError::VolumeNotMounted { ref mount_point, ref path }
                if mount_point == Path::new("/Volumes/__soulsync_test_unmounted_vol__")
                    && path == &unmounted_share
        ));

        // 3. Missing folder or regular file returns NotADirectory for both dest and share.
        let missing_dir = tmp.path().join("does-not-exist");
        let missing_dest_err = state
            .set_library_root(missing_dir.to_string_lossy().into_owned())
            .unwrap_err();
        assert!(matches!(
            missing_dest_err,
            LibraryRootError::NotADirectory { ref path } if path == &missing_dir
        ));

        let regular_file = tmp.path().join("not-a-dir.txt");
        fs::write(&regular_file, b"hello").unwrap();
        let file_share_err = state
            .set_share_root(Some(regular_file.to_string_lossy().into_owned()))
            .unwrap_err();
        assert!(matches!(
            file_share_err,
            LibraryRootError::NotADirectory { ref path } if path == &regular_file
        ));

        // 4. Corrupt .soulsync-dest returns Sentinel(DestSentinelError::Corrupt) with source preserved.
        let corrupt_dest = tmp.path().join("CorruptSentinelDest");
        fs::create_dir_all(&corrupt_dest).unwrap();
        fs::write(corrupt_dest.join(".soulsync-dest"), b"{broken json").unwrap();
        let sentinel_err = state
            .set_library_root(corrupt_dest.to_string_lossy().into_owned())
            .unwrap_err();
        assert!(matches!(
            sentinel_err,
            LibraryRootError::Sentinel(DestSentinelError::Corrupt { .. })
        ));
        assert!(sentinel_err
            .source()
            .and_then(|s| s.downcast_ref::<DestSentinelError>())
            .is_some());

        // 5. Corrupt settings row surfaces Settings(SettingsError::CorruptValue) from get_root_config
        // with SettingsError preserved as source.
        app_db
            .transaction(|tx| {
                tx.execute(
                    "INSERT INTO settings (key, value, updated_at) VALUES (?1, ?2, ?3)",
                    (
                        "library.dest_sentinel_uuid",
                        "ORPHAN-UUID-WITHOUT-DEST",
                        "2026-12-06T00:00:00Z",
                    ),
                )?;
                Ok::<_, crate::app_db::AppDbError>(())
            })
            .unwrap();
        let settings_err = state.get_root_config().unwrap_err();
        assert!(matches!(
            settings_err,
            LibraryRootError::Settings(SettingsError::CorruptValue { ref key, .. })
                if key == "library.dest_sentinel_uuid"
        ));
        assert!(settings_err
            .source()
            .and_then(|s| s.downcast_ref::<SettingsError>())
            .is_some());
    }

    #[test]
    fn verify_root_limit_refuses_outside_and_unresolvable_writes_without_touching_settings_or_disk()
    {
        use std::os::unix::fs::symlink;

        let sandbox = tempfile::tempdir().expect("sandbox tempdir");
        let verify_dir = sandbox.path().join("verify-area");
        let inside_dest = verify_dir.join("library");
        let inside_share = verify_dir.join("share-crate");
        let outside_dir = sandbox.path().join("outside-music");
        fs::create_dir_all(inside_dest.join("Crate")).unwrap();
        fs::create_dir_all(inside_share.join("Extra")).unwrap();
        fs::create_dir_all(&outside_dir).unwrap();
        fs::copy(golden_wav(), inside_dest.join("Crate/01 - Inside.wav")).unwrap();
        fs::copy(golden_wav(), inside_share.join("Extra/02 - Share.wav")).unwrap();

        let escape_link = verify_dir.join("escape-link");
        symlink(&outside_dir, &escape_link).unwrap();
        let inside_file = verify_dir.join("not-a-dir.txt");
        fs::write(&inside_file, b"text").unwrap();

        let data_dir = verify_dir.join("data");
        let cache_db = verify_dir.join("caches").join("library_cache.db");
        let db_path = data_dir.join("library.db");
        let app_db = Arc::new(AppDb::open(&db_path, &[crate::core_migrations()]).unwrap());

        let limit = VerifyRootLimit::from_raw(verify_dir.to_string_lossy().into_owned());
        let state = LibraryState::new_with_root_limit(
            data_dir,
            cache_db,
            Arc::clone(&app_db),
            Arc::new(IgnoringObserver),
            Some(limit),
        )
        .unwrap();

        let settings_row_count = || -> i64 {
            app_db
                .read(|conn| {
                    let count =
                        conn.query_row("SELECT COUNT(*) FROM settings", [], |row| row.get(0))?;
                    Ok::<_, crate::app_db::AppDbError>(count)
                })
                .unwrap()
        };

        // Outside dest root refused before creating .soulsync-dest or writing settings.
        let outside_dest_err = state
            .set_library_root(outside_dir.to_string_lossy().into_owned())
            .unwrap_err();
        assert!(matches!(
            outside_dest_err,
            LibraryRootError::RootLimit(RootLimitError::OutsideLimit { .. })
        ));
        assert!(outside_dest_err
            .source()
            .and_then(|s| s.downcast_ref::<RootLimitError>())
            .is_some());
        assert!(!outside_dir.join(".soulsync-dest").exists());
        assert_eq!(settings_row_count(), 0);

        // Symlink escape, dot-dot escape, limit dir itself, missing dir, and file all refused.
        for bad in [
            escape_link.clone(),
            verify_dir.join("..").join("outside-music"),
            verify_dir.clone(),
        ] {
            let err = state
                .set_share_root(Some(bad.to_string_lossy().into_owned()))
                .unwrap_err();
            assert!(
                matches!(
                    err,
                    LibraryRootError::RootLimit(RootLimitError::OutsideLimit { .. })
                ),
                "expected OutsideLimit for {}, got {err:?}",
                bad.display()
            );
            assert_eq!(settings_row_count(), 0);
        }
        for unresolvable in [verify_dir.join("does-not-exist"), inside_file.clone()] {
            let err = state
                .set_library_root(unresolvable.to_string_lossy().into_owned())
                .unwrap_err();
            assert!(
                matches!(
                    err,
                    LibraryRootError::RootLimit(RootLimitError::UnresolvablePath { .. })
                ),
                "expected UnresolvablePath for {}, got {err:?}",
                unresolvable.display()
            );
            assert_eq!(settings_row_count(), 0);
        }

        // Valid inside dest and share roots succeed and persist.
        let dest_res = state
            .set_library_root(inside_dest.to_string_lossy().into_owned())
            .unwrap();
        assert_eq!((dest_res.playlists, dest_res.tracks), (1, 1));
        let share_res = state
            .set_share_root(Some(inside_share.to_string_lossy().into_owned()))
            .unwrap();
        assert_eq!((share_res.playlists, share_res.tracks), (2, 2));

        let before_cfg = state.get_root_config().unwrap();
        // A later outside attempt leaves the existing valid settings untouched.
        assert!(matches!(
            state.set_library_root(outside_dir.to_string_lossy().into_owned()),
            Err(LibraryRootError::RootLimit(
                RootLimitError::OutsideLimit { .. }
            ))
        ));
        assert!(matches!(
            state.set_share_root(Some(outside_dir.to_string_lossy().into_owned())),
            Err(LibraryRootError::RootLimit(
                RootLimitError::OutsideLimit { .. }
            ))
        ));
        assert_eq!(state.get_root_config().unwrap(), before_cfg);
        assert!(!outside_dir.join(".soulsync-dest").exists());

        // Clearing share root remains allowed while the limit is valid.
        state.set_share_root(None).unwrap();
        assert_eq!(state.get_root_config().unwrap().share_root, None);
    }

    #[test]
    fn verify_root_limit_starts_with_no_roots_loaded_when_stored_or_migrated_roots_escape_limit() {
        let sandbox = tempfile::tempdir().expect("sandbox tempdir");
        let verify_dir = sandbox.path().join("verify-area");
        let inside_dest = verify_dir.join("library");
        let outside_dest = sandbox.path().join("real-music-dest");
        let outside_share = sandbox.path().join("real-music-share");
        fs::create_dir_all(inside_dest.join("InsideCrate")).unwrap();
        fs::create_dir_all(outside_dest.join("OutsideCrate")).unwrap();
        fs::create_dir_all(outside_share.join("ShareCrate")).unwrap();
        let outside_wav = outside_dest.join("OutsideCrate/01 - Untagged.wav");
        fs::copy(golden_wav(), &outside_wav).unwrap();
        let outside_wav_bytes = fs::read(&outside_wav).unwrap();
        let outside_share_wav = outside_share.join("ShareCrate/02 - Share.wav");
        fs::copy(golden_wav(), &outside_share_wav).unwrap();
        let outside_share_bytes = fs::read(&outside_share_wav).unwrap();
        fs::copy(
            golden_wav(),
            inside_dest.join("InsideCrate/03 - Inside.wav"),
        )
        .unwrap();

        let limit = VerifyRootLimit::from_raw(verify_dir.to_string_lossy().into_owned());

        // Case 1: settings table already holds a dest_root outside the limit AND a pending
        // fill-empty write in library.db. Nothing may be scanned, queued, or written.
        {
            let data_dir = verify_dir.join("case1-data");
            let cache_db = verify_dir.join("case1-caches").join("library_cache.db");
            let app_db = Arc::new(
                AppDb::open(&data_dir.join("library.db"), &[crate::core_migrations()]).unwrap(),
            );
            // Seed outside dest_root without a limit (simulating a copied real app database).
            let raw_settings = SettingsStore::new_with_root_limit(Arc::clone(&app_db), None);
            let outside_dest_path =
                DestRootPath::from_path(outside_dest.canonicalize().unwrap()).unwrap();
            let uuid = crate::dest_sentinel::SentinelUuid::parse("OUTSIDE-UUID-1").unwrap();
            raw_settings
                .set_dest_root(&outside_dest_path, &uuid)
                .unwrap();

            // Also seed a files row + pending fill-empty write pointing at outside_wav.
            let outside_wav_canon = outside_wav.canonicalize().unwrap();
            let lib_db = LibraryDb::new(Arc::clone(&app_db));
            let file_ids = lib_db
                .reconcile(&[WalkedRoot {
                    path: outside_dest_path.as_path().to_string_lossy().into_owned(),
                    excluded_dirs: Vec::new(),
                    files: vec![SeenFile {
                        abs_path: outside_wav_canon.to_string_lossy().into_owned(),
                        inode: 1,
                        size_bytes: outside_wav_bytes.len() as u64,
                        mtime_ns: 1,
                    }],
                }])
                .unwrap();
            let file_id = file_ids[0][0];
            lib_db
                .store_analysis(
                    file_id,
                    &AnalysisRecord {
                        status: AnalysisStatus::Done,
                        key_camelot: Some("9B".to_string()),
                        bpm: Some(150.0),
                        key_analyzer: KEY_ANALYZER_ID.to_string(),
                        bpm_analyzer: BPM_ANALYZER_ID.to_string(),
                        written_bpm: None,
                    },
                    None,
                    FillEmptyWrite::Pending,
                )
                .unwrap();

            let state = LibraryState::new_with_root_limit(
                data_dir,
                cache_db,
                Arc::clone(&app_db),
                Arc::new(IgnoringObserver),
                Some(limit.clone()),
            )
            .unwrap();

            assert_eq!(
                state.get_root_config().unwrap(),
                LibraryRootConfig {
                    dest_root: None,
                    share_root: None,
                    dest_available: false,
                }
            );
            state.ensure_scanned().unwrap();
            let rescan = state.rescan(None).unwrap();
            assert_eq!((rescan.playlists, rescan.tracks), (0, 0));
            assert!(state.list_roots().unwrap().is_empty());
            assert!(state.list_tracks(None).unwrap().is_empty());
            assert!(state
                .analysis_backlog(usize::MAX, &HashSet::new())
                .is_empty());
            assert_eq!(state.flush_pending_fill_empty_writes().unwrap(), 0);
            assert_eq!(fs::read(&outside_wav).unwrap(), outside_wav_bytes);
            assert!(!outside_dest.join(".soulsync-dest").exists());
        }

        // Case 2: dest_root is inside limit, but share_root in settings lies outside -> no roots loaded.
        {
            let data_dir = verify_dir.join("case2-data");
            let cache_db = verify_dir.join("case2-caches").join("library_cache.db");
            let app_db = Arc::new(
                AppDb::open(&data_dir.join("library.db"), &[crate::core_migrations()]).unwrap(),
            );
            let raw_settings = SettingsStore::new_with_root_limit(Arc::clone(&app_db), None);
            let inside_dest_path =
                DestRootPath::from_path(inside_dest.canonicalize().unwrap()).unwrap();
            let sentinel = crate::dest_sentinel::adopt_or_create(&inside_dest_path)
                .unwrap()
                .into_sentinel();
            raw_settings
                .set_dest_root(&inside_dest_path, &sentinel.volume_uuid)
                .unwrap();
            let outside_share_path =
                ShareRootPath::from_path(outside_share.canonicalize().unwrap()).unwrap();
            raw_settings
                .set_share_root(Some(&outside_share_path))
                .unwrap();

            let state = LibraryState::new_with_root_limit(
                data_dir,
                cache_db,
                Arc::clone(&app_db),
                Arc::new(IgnoringObserver),
                Some(limit.clone()),
            )
            .unwrap();

            assert_eq!(
                state.get_root_config().unwrap(),
                LibraryRootConfig {
                    dest_root: None,
                    share_root: None,
                    dest_available: false,
                }
            );
            state.ensure_scanned().unwrap();
            assert!(state.list_roots().unwrap().is_empty());
            assert!(state.list_tracks(None).unwrap().is_empty());
            assert!(state
                .analysis_backlog(usize::MAX, &HashSet::new())
                .is_empty());
            assert_eq!(fs::read(&outside_share_wav).unwrap(), outside_share_bytes);
        }

        // Case 3: legacy migration from config.json pointing outside the limit refuses without
        // probing sentinel or recording roots, and LibraryState loads nothing.
        {
            let data_dir = verify_dir.join("case3-data");
            fs::create_dir_all(&data_dir).unwrap();
            let config_path = data_dir.join("config.json");
            fs::write(
                &config_path,
                serde_json::json!({ "root_path": outside_dest.to_string_lossy() }).to_string(),
            )
            .unwrap();
            let cache_db = verify_dir.join("case3-caches").join("library_cache.db");
            let app_db = Arc::new(
                AppDb::open(&data_dir.join("library.db"), &[crate::core_migrations()]).unwrap(),
            );
            let settings =
                SettingsStore::new_with_root_limit(Arc::clone(&app_db), Some(limit.clone()));
            let plan = crate::settings::LegacyMigrationPlan::new(
                config_path,
                DestRootPath::from_path(outside_dest.clone()).unwrap(),
            );
            let outcome = settings
                .migrate_legacy_library_roots_with(&plan, |_| {
                    panic!("migration refused by root limit must not probe sentinel on disk")
                })
                .unwrap();
            assert_eq!(
                outcome,
                crate::settings::LibraryRootMigrationOutcome::RefusedByRootLimit
            );

            let state = LibraryState::new_with_root_limit(
                data_dir,
                cache_db,
                Arc::clone(&app_db),
                Arc::new(IgnoringObserver),
                Some(limit.clone()),
            )
            .unwrap();
            assert_eq!(state.get_root_config().unwrap().dest_root, None);
            state.ensure_scanned().unwrap();
            assert!(state.list_tracks(None).unwrap().is_empty());
            assert!(state
                .analysis_backlog(usize::MAX, &HashSet::new())
                .is_empty());
        }

        // Case 4: legacy migration Case 2 (no config.json, existing files rows, legacy default
        // outside limit) refuses without probing sentinel or recording roots.
        {
            let data_dir = verify_dir.join("case4-data");
            let cache_db = verify_dir.join("case4-caches").join("library_cache.db");
            let app_db = Arc::new(
                AppDb::open(&data_dir.join("library.db"), &[crate::core_migrations()]).unwrap(),
            );
            let lib_db = LibraryDb::new(Arc::clone(&app_db));
            lib_db
                .reconcile(&[WalkedRoot {
                    path: "/synthetic/outside".to_string(),
                    excluded_dirs: Vec::new(),
                    files: vec![SeenFile {
                        abs_path: "/synthetic/outside/a.wav".to_string(),
                        inode: 1,
                        size_bytes: 10,
                        mtime_ns: 1,
                    }],
                }])
                .unwrap();

            let settings =
                SettingsStore::new_with_root_limit(Arc::clone(&app_db), Some(limit.clone()));
            let plan = crate::settings::LegacyMigrationPlan::new(
                data_dir.join("config.json"),
                DestRootPath::from_path(outside_dest.clone()).unwrap(),
            );
            let outcome = settings
                .migrate_legacy_library_roots_with(&plan, |_| {
                    panic!("legacy default migration outside limit must not probe sentinel")
                })
                .unwrap();
            assert_eq!(
                outcome,
                crate::settings::LibraryRootMigrationOutcome::RefusedByRootLimit
            );

            let state = LibraryState::new_with_root_limit(
                data_dir,
                cache_db,
                Arc::clone(&app_db),
                Arc::new(IgnoringObserver),
                Some(limit.clone()),
            )
            .unwrap();
            assert_eq!(state.get_root_config().unwrap().dest_root, None);
            state.ensure_scanned().unwrap();
            assert!(state.list_tracks(None).unwrap().is_empty());
            assert!(state
                .analysis_backlog(usize::MAX, &HashSet::new())
                .is_empty());
        }

        // Case 5: legacy migration from config.json pointing INSIDE the limit succeeds and loads
        // the test library normally (matching verify skill up.sh startup).
        {
            let data_dir = verify_dir.join("case5-data");
            fs::create_dir_all(&data_dir).unwrap();
            let inside_dest_path =
                DestRootPath::from_path(inside_dest.canonicalize().unwrap()).unwrap();
            let _ = crate::dest_sentinel::adopt_or_create(&inside_dest_path).unwrap();
            let config_path = data_dir.join("config.json");
            fs::write(
                &config_path,
                serde_json::json!({ "root_path": inside_dest.to_string_lossy() }).to_string(),
            )
            .unwrap();
            let cache_db = verify_dir.join("case5-caches").join("library_cache.db");
            let app_db = Arc::new(
                AppDb::open(&data_dir.join("library.db"), &[crate::core_migrations()]).unwrap(),
            );
            let settings =
                SettingsStore::new_with_root_limit(Arc::clone(&app_db), Some(limit.clone()));
            let plan = crate::settings::LegacyMigrationPlan::new(
                config_path,
                DestRootPath::from_path(outside_dest).unwrap(),
            );
            let outcome = settings.migrate_legacy_library_roots(&plan).unwrap();
            assert!(matches!(
                outcome,
                crate::settings::LibraryRootMigrationOutcome::MigratedFromConfigJson(_)
            ));

            let state = LibraryState::new_with_root_limit(
                data_dir,
                cache_db,
                Arc::clone(&app_db),
                Arc::new(IgnoringObserver),
                Some(limit),
            )
            .unwrap();
            let cfg = state.get_root_config().unwrap();
            assert_eq!(
                cfg.dest_root,
                Some(
                    inside_dest
                        .canonicalize()
                        .unwrap()
                        .to_string_lossy()
                        .into_owned()
                )
            );
            assert!(cfg.dest_available);
            state.ensure_scanned().unwrap();
            assert_eq!(state.list_tracks(None).unwrap().len(), 1);
        }
    }

    #[test]
    fn verify_root_limit_fails_closed_when_limit_is_empty_relative_or_unresolvable() {
        let sandbox = tempfile::tempdir().expect("sandbox tempdir");
        let dest_dir = sandbox.path().join("library");
        fs::create_dir_all(dest_dir.join("Crate")).unwrap();
        fs::copy(golden_wav(), dest_dir.join("Crate/01 - Tone.wav")).unwrap();

        let data_dir = sandbox.path().join("data");
        let cache_db = sandbox.path().join("caches").join("library_cache.db");
        let app_db = Arc::new(
            AppDb::open(&data_dir.join("library.db"), &[crate::core_migrations()]).unwrap(),
        );
        // Pre-populate a valid dest_root before opening with invalid limits.
        let raw_settings = SettingsStore::new_with_root_limit(Arc::clone(&app_db), None);
        let dest_path = DestRootPath::from_path(dest_dir.canonicalize().unwrap()).unwrap();
        let sentinel = crate::dest_sentinel::adopt_or_create(&dest_path)
            .unwrap()
            .into_sentinel();
        raw_settings
            .set_dest_root(&dest_path, &sentinel.volume_uuid)
            .unwrap();

        for raw_bad in [
            String::new(),
            "   ".to_string(),
            "relative/verify-dir".to_string(),
            sandbox
                .path()
                .join("missing-limit")
                .to_string_lossy()
                .into_owned(),
        ] {
            let bad_limit = VerifyRootLimit::from_raw(raw_bad);
            assert!(matches!(bad_limit, VerifyRootLimit::Invalid { .. }));

            let state = LibraryState::new_with_root_limit(
                data_dir.clone(),
                cache_db.clone(),
                Arc::clone(&app_db),
                Arc::new(IgnoringObserver),
                Some(bad_limit),
            )
            .unwrap();

            assert_eq!(
                state.get_root_config().unwrap(),
                LibraryRootConfig {
                    dest_root: None,
                    share_root: None,
                    dest_available: false,
                }
            );
            state.ensure_scanned().unwrap();
            assert!(state.list_roots().unwrap().is_empty());
            assert!(state.list_tracks(None).unwrap().is_empty());
            assert!(state
                .analysis_backlog(usize::MAX, &HashSet::new())
                .is_empty());

            assert!(matches!(
                state.set_library_root(dest_dir.to_string_lossy().into_owned()),
                Err(LibraryRootError::RootLimit(
                    RootLimitError::InvalidLimit { .. }
                ))
            ));
            assert!(matches!(
                state.set_share_root(Some(dest_dir.to_string_lossy().into_owned())),
                Err(LibraryRootError::RootLimit(
                    RootLimitError::InvalidLimit { .. }
                ))
            ));
            assert!(matches!(
                state.set_share_root(None),
                Err(LibraryRootError::RootLimit(
                    RootLimitError::InvalidLimit { .. }
                ))
            ));
        }
    }

    #[cfg(debug_assertions)]
    #[test]
    fn verify_root_limit_migrates_and_persists_canonical_target_for_internal_symlink() {
        use std::os::unix::fs::symlink;

        let sandbox = tempfile::tempdir().expect("sandbox tempdir");
        let verify_dir = sandbox.path().join("verify-area");
        let actual_dest = verify_dir.join("actual-library");
        let actual_share = verify_dir.join("actual-share");
        fs::create_dir_all(actual_dest.join("Crate")).unwrap();
        fs::create_dir_all(&actual_share).unwrap();
        fs::copy(golden_wav(), actual_dest.join("Crate/01 - Tone.wav")).unwrap();

        let canonical_dest = actual_dest.canonicalize().unwrap();
        let canonical_share = actual_share.canonicalize().unwrap();
        let _ = crate::dest_sentinel::adopt_or_create(
            &DestRootPath::from_path(canonical_dest.clone()).unwrap(),
        )
        .unwrap();

        let link_dest = verify_dir.join("link-library");
        let link_share = verify_dir.join("link-share");
        symlink(&actual_dest, &link_dest).unwrap();
        symlink(&actual_share, &link_share).unwrap();
        assert_ne!(link_dest, canonical_dest);
        assert_ne!(link_share, canonical_share);

        let data_dir = verify_dir.join("data");
        fs::create_dir_all(&data_dir).unwrap();
        let config_path = data_dir.join("config.json");
        fs::write(
            &config_path,
            serde_json::json!({ "root_path": link_dest.to_string_lossy() }).to_string(),
        )
        .unwrap();

        let cache_db = verify_dir.join("caches").join("library_cache.db");
        let app_db = Arc::new(
            AppDb::open(&data_dir.join("library.db"), &[crate::core_migrations()]).unwrap(),
        );
        let limit = VerifyRootLimit::from_raw(verify_dir.to_string_lossy().into_owned());
        let limited_settings =
            SettingsStore::new_with_root_limit(Arc::clone(&app_db), Some(limit.clone()));
        let unlimited_settings = SettingsStore::new(Arc::clone(&app_db));

        // 1. Legacy migration from config.json containing an internal symlink persists the canonical target.
        let plan = crate::settings::LegacyMigrationPlan::new(
            config_path,
            DestRootPath::from_path(sandbox.path().join("unused-default")).unwrap(),
        );
        let outcome = limited_settings
            .migrate_legacy_library_roots(&plan)
            .unwrap();
        match outcome {
            crate::settings::LibraryRootMigrationOutcome::MigratedFromConfigJson(roots) => {
                assert_eq!(
                    roots.dest_path().map(DestRootPath::as_path),
                    Some(canonical_dest.as_path())
                );
            }
            other => panic!("expected MigratedFromConfigJson, got {other:?}"),
        }
        assert_eq!(
            limited_settings
                .library_roots()
                .unwrap()
                .dest_path()
                .map(DestRootPath::as_path),
            Some(canonical_dest.as_path())
        );
        assert_eq!(
            unlimited_settings
                .library_roots()
                .unwrap()
                .dest_path()
                .map(DestRootPath::as_path),
            Some(canonical_dest.as_path()),
            "canonical path must be persisted in the settings table, not just canonicalized on read"
        );

        let state = LibraryState::new_with_root_limit(
            data_dir,
            cache_db,
            Arc::clone(&app_db),
            Arc::new(IgnoringObserver),
            Some(limit.clone()),
        )
        .unwrap();
        let cfg = state.get_root_config().unwrap();
        assert_eq!(
            cfg.dest_root,
            Some(canonical_dest.to_string_lossy().into_owned())
        );
        assert!(cfg.dest_available);
        state.ensure_scanned().unwrap();
        assert_eq!(state.list_tracks(None).unwrap().len(), 1);

        // 2. Direct SettingsStore writes through an active limit persist canonical target paths.
        let sentinel_uuid = crate::dest_sentinel::read_sentinel(
            &DestRootPath::from_path(canonical_dest.clone()).unwrap(),
        )
        .unwrap()
        .unwrap()
        .volume_uuid;
        let raw_link_dest = DestRootPath::from_path(link_dest.clone()).unwrap();
        let raw_link_share = ShareRootPath::from_path(link_share.clone()).unwrap();

        limited_settings
            .set_dest_root(&raw_link_dest, &sentinel_uuid)
            .unwrap();
        limited_settings
            .set_share_root(Some(&raw_link_share))
            .unwrap();
        let persisted_after_single_writes = unlimited_settings.library_roots().unwrap();
        assert_eq!(
            persisted_after_single_writes
                .dest_path()
                .map(DestRootPath::as_path),
            Some(canonical_dest.as_path())
        );
        assert_eq!(
            persisted_after_single_writes
                .share_path()
                .map(ShareRootPath::as_path),
            Some(canonical_share.as_path())
        );

        limited_settings
            .set_library_roots(&LibraryRoots {
                dest: Some(crate::settings::ConfiguredDestRoot {
                    path: raw_link_dest.clone(),
                    sentinel_uuid: Some(sentinel_uuid.clone()),
                }),
                share: Some(raw_link_share.clone()),
            })
            .unwrap();
        let persisted_after_batch = unlimited_settings.library_roots().unwrap();
        assert_eq!(
            persisted_after_batch.dest_path().map(DestRootPath::as_path),
            Some(canonical_dest.as_path())
        );
        assert_eq!(
            persisted_after_batch
                .share_path()
                .map(ShareRootPath::as_path),
            Some(canonical_share.as_path())
        );

        // 3. Even if an internal symlink row was already stored in settings, reading under an
        // active limit returns the canonical checked paths.
        unlimited_settings
            .set_library_roots(&LibraryRoots {
                dest: Some(crate::settings::ConfiguredDestRoot {
                    path: raw_link_dest,
                    sentinel_uuid: Some(sentinel_uuid),
                }),
                share: Some(raw_link_share),
            })
            .unwrap();
        let loaded_under_limit = limited_settings.library_roots().unwrap();
        assert_eq!(
            loaded_under_limit.dest_path().map(DestRootPath::as_path),
            Some(canonical_dest.as_path())
        );
        assert_eq!(
            loaded_under_limit.share_path().map(ShareRootPath::as_path),
            Some(canonical_share.as_path())
        );
    }

    #[test]
    fn without_root_limit_library_state_preserves_existing_read_and_write_behavior() {
        use std::os::unix::fs::symlink;

        let sandbox = tempfile::tempdir().expect("sandbox tempdir");
        let actual_dest = sandbox.path().join("actual-dest");
        let actual_share = sandbox.path().join("actual-share");
        fs::create_dir_all(actual_dest.join("DestCrate")).unwrap();
        fs::create_dir_all(actual_share.join("ShareCrate")).unwrap();
        fs::copy(golden_wav(), actual_dest.join("DestCrate/01 - Dest.wav")).unwrap();
        fs::copy(golden_wav(), actual_share.join("ShareCrate/02 - Share.wav")).unwrap();

        let canonical_dest = actual_dest.canonicalize().unwrap();
        let canonical_share = actual_share.canonicalize().unwrap();
        let sentinel = crate::dest_sentinel::adopt_or_create(
            &DestRootPath::from_path(canonical_dest.clone()).unwrap(),
        )
        .unwrap()
        .into_sentinel();

        let link_dest = sandbox.path().join("link-dest");
        let link_share = sandbox.path().join("link-share");
        symlink(&actual_dest, &link_dest).unwrap();
        symlink(&actual_share, &link_share).unwrap();
        assert_ne!(link_dest, canonical_dest);
        assert_ne!(link_share, canonical_share);

        let data_dir = sandbox.path().join("data");
        let cache_db = sandbox.path().join("caches").join("library_cache.db");
        let app_db = Arc::new(
            AppDb::open(&data_dir.join("library.db"), &[crate::core_migrations()]).unwrap(),
        );
        let settings = SettingsStore::new(Arc::clone(&app_db));
        settings
            .set_dest_root(
                &DestRootPath::from_path(link_dest.clone()).unwrap(),
                &sentinel.volume_uuid,
            )
            .unwrap();
        settings
            .set_share_root(Some(&ShareRootPath::from_path(link_share.clone()).unwrap()))
            .unwrap();

        let state = LibraryState::new(
            data_dir,
            cache_db,
            Arc::clone(&app_db),
            Arc::new(IgnoringObserver),
        )
        .unwrap();

        // Without a root limit, get_root_config returns the stored paths unmodified.
        assert_eq!(
            state.get_root_config().unwrap(),
            LibraryRootConfig {
                dest_root: Some(link_dest.to_string_lossy().into_owned()),
                share_root: Some(link_share.to_string_lossy().into_owned()),
                dest_available: true,
            }
        );
        state.ensure_scanned().unwrap();
        assert_eq!(state.list_tracks(None).unwrap().len(), 2);

        // User root setters still canonicalize and return the same RescanResult and config.
        let dest_res = state
            .set_library_root(link_dest.to_string_lossy().into_owned())
            .unwrap();
        assert_eq!((dest_res.playlists, dest_res.tracks), (2, 2));
        let share_res = state
            .set_share_root(Some(link_share.to_string_lossy().into_owned()))
            .unwrap();
        assert_eq!((share_res.playlists, share_res.tracks), (2, 2));
        assert_eq!(
            state.get_root_config().unwrap(),
            LibraryRootConfig {
                dest_root: Some(canonical_dest.to_string_lossy().into_owned()),
                share_root: Some(canonical_share.to_string_lossy().into_owned()),
                dest_available: true,
            }
        );
        state.set_share_root(None).unwrap();
        assert_eq!(state.get_root_config().unwrap().share_root, None);
    }
}
