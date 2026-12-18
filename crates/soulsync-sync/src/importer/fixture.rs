//! The legacy fixture builder: synthetic files of the legacy setup for importer tests.
//!
//! Compiled only with the `test-support` feature, which release builds never enable. Every
//! fixture lives in a folder the caller gives, normally a `tempfile` folder, and holds fake values
//! only. The layout matches the owner's real one:
//!
//! - `<folder>/repo/.env`, `<folder>/repo/data/songs.db`, `<folder>/repo/data/.spotify_cache` and
//!   `<folder>/repo/data/textfiles/`
//! - a share root `<library>/MUSIC` and a dest root `<library>/MUSIC/SoulseekSync` with a dest
//!   sentinel, where `<library>` is `<folder>/library` unless the caller names another folder
//! - a downloads folder `<folder>/downloads/`
//! - a data folder `<folder>/data-folder/` once [`LegacyFixture::prepare_data_folder`] ran
//!
//! Later importer tickets use these helpers and add only local helpers in their own test files.

use std::error::Error;
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rusqlite::{params, Connection};
use soulsync_core::app_db::{AppDb, AppDbError};
use soulsync_core::app_paths::{AppPaths, DestRootPath, ShareRootPath};
use soulsync_core::dest_sentinel::{self, DestSentinelError, SentinelUuid};
use soulsync_core::secrets::{FileSecretStore, SecretStore};
use soulsync_core::settings::{
    ConfiguredDestRoot, LegacyMigrationPlan, LibraryRoots, SettingsError, SettingsStore,
};

use super::{ImportDeps, ImportOptions};
use crate::songs::{AlbumFileStatus, MembershipStatus, SearchMode, SongStatus, SourceType};

/// The legacy setup's v2 schema, copied from `shared/soulsync_core/db.py`.
pub const LEGACY_SCHEMA_SQL: &str =
    include_str!("../../../../shared/fixtures/legacy_songs_db_v2.sql");

/// Fake secret values the fixture `.env` and `.spotify_cache` hold. Tests assert none of them
/// appears in output, reports or logs.
pub const FIXTURE_ANTHROPIC_KEY: &str = "sk-ant-fixture-import-1f2e";
pub const FIXTURE_DISCOGS_TOKEN: &str = "discogs-fixture-import-3d4c";
pub const FIXTURE_SPOTIFY_CLIENT_ID: &str = "fixtureclientid00import5b6a";
pub const FIXTURE_SPOTIFY_CLIENT_SECRET: &str = "fixture-client-secret-7980";
pub const FIXTURE_SPOTIFY_REFRESH_TOKEN: &str = "fixture-refresh-token-a1b2";
pub const FIXTURE_SPOTIFY_ACCESS_TOKEN: &str = "fixture-access-token-c3d4";
pub const FIXTURE_SLSK_USERNAME: &str = "fixture-slsk-user-e5f6";
pub const FIXTURE_SLSK_PASSWORD: &str = "fixture-slsk-pass-0718";

/// Every fake secret value of the fixture.
pub const FIXTURE_SECRET_VALUES: [&str; 8] = [
    FIXTURE_ANTHROPIC_KEY,
    FIXTURE_DISCOGS_TOKEN,
    FIXTURE_SPOTIFY_CLIENT_ID,
    FIXTURE_SPOTIFY_CLIENT_SECRET,
    FIXTURE_SPOTIFY_REFRESH_TOKEN,
    FIXTURE_SPOTIFY_ACCESS_TOKEN,
    FIXTURE_SLSK_USERNAME,
    FIXTURE_SLSK_PASSWORD,
];

const FIXTURE_DATE: &str = "2026-12-01T10:00:00+00:00";

/// Typed errors of the legacy fixture builder.
#[derive(Debug)]
pub enum LegacyFixtureError {
    /// The folder given for a new fixture is not empty.
    FolderNotEmpty { path: PathBuf },
    /// A file system call failed.
    Io { path: PathBuf, source: io::Error },
    /// A write to the fixture `songs.db` failed.
    SongsDb(rusqlite::Error),
    /// Writing the dest sentinel failed.
    Sentinel(DestSentinelError),
    /// Preparing the data folder's app database failed.
    AppDb(AppDbError),
    /// Recording the library roots in the data folder failed.
    Settings(SettingsError),
    /// A path is not valid for a library root.
    InvalidRoot { path: PathBuf },
}

impl fmt::Display for LegacyFixtureError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FolderNotEmpty { path } => {
                write!(f, "fixture folder {} is not empty", path.display())
            }
            Self::Io { path, source } => {
                write!(f, "fixture I/O failed at {}: {source}", path.display())
            }
            Self::SongsDb(source) => write!(f, "fixture songs.db write failed: {source}"),
            Self::Sentinel(source) => write!(f, "fixture dest sentinel failed: {source}"),
            Self::AppDb(source) => write!(f, "fixture app database failed: {source}"),
            Self::Settings(source) => write!(f, "fixture library roots failed: {source}"),
            Self::InvalidRoot { path } => {
                write!(f, "fixture library root {} is not absolute", path.display())
            }
        }
    }
}

impl Error for LegacyFixtureError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            Self::SongsDb(source) => Some(source),
            Self::Sentinel(source) => Some(source),
            Self::AppDb(source) => Some(source),
            Self::Settings(source) => Some(source),
            Self::FolderNotEmpty { .. } | Self::InvalidRoot { .. } => None,
        }
    }
}

impl From<rusqlite::Error> for LegacyFixtureError {
    fn from(source: rusqlite::Error) -> Self {
        Self::SongsDb(source)
    }
}

fn io_error(path: &Path) -> impl FnOnce(io::Error) -> LegacyFixtureError + '_ {
    move |source| LegacyFixtureError::Io {
        path: path.to_path_buf(),
        source,
    }
}

/// Every path of one fixture.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyFixtureLayout {
    pub folder: PathBuf,
    pub repo_dir: PathBuf,
    pub env_file: PathBuf,
    pub repo_data_dir: PathBuf,
    pub songs_db: PathBuf,
    pub spotify_cache: PathBuf,
    pub textfiles_dir: PathBuf,
    pub library_dir: PathBuf,
    pub share_root: PathBuf,
    pub dest_root: PathBuf,
    pub downloads_dir: PathBuf,
    pub data_folder: PathBuf,
}

impl LegacyFixtureLayout {
    fn new(folder: &Path, library_dir: Option<&Path>) -> Self {
        let repo_dir = folder.join("repo");
        let repo_data_dir = repo_dir.join("data");
        let library_dir = library_dir
            .map(Path::to_path_buf)
            .unwrap_or_else(|| folder.join("library"));
        let share_root = library_dir.join("MUSIC");
        Self {
            folder: folder.to_path_buf(),
            env_file: repo_dir.join(".env"),
            songs_db: repo_data_dir.join("songs.db"),
            spotify_cache: repo_data_dir.join(".spotify_cache"),
            textfiles_dir: repo_data_dir.join("textfiles"),
            dest_root: share_root.join("SoulseekSync"),
            share_root,
            library_dir,
            downloads_dir: folder.join("downloads"),
            data_folder: folder.join("data-folder"),
            repo_data_dir,
            repo_dir,
        }
    }
}

/// Which library root a fixture audio file goes under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FixtureRoot {
    Dest,
    Share,
}

/// One `sources` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FixtureSource {
    pub id: i64,
    pub source_type: SourceType,
    pub name: String,
    pub config_json: String,
    pub enabled: bool,
    pub deleted_at: Option<String>,
    pub folder_name: String,
    pub folder_key: String,
}

impl FixtureSource {
    /// An enabled source whose folder name is its name.
    pub fn new(id: i64, source_type: SourceType, name: &str, config_json: &str) -> Self {
        Self {
            id,
            source_type,
            name: name.to_string(),
            config_json: config_json.to_string(),
            enabled: true,
            deleted_at: None,
            folder_name: name.to_string(),
            folder_key: name.to_lowercase(),
        }
    }
}

/// One `songs` row. Fields left `None` stay NULL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FixtureSong {
    pub source_id: String,
    pub source_type: SourceType,
    pub search_mode: SearchMode,
    pub artist: String,
    pub title: String,
    pub status: SongStatus,
    pub source_table_id: Option<i64>,
    pub slsk_username: Option<String>,
    pub selected_filename: Option<String>,
    pub selected_format: Option<String>,
    pub date_downloaded: Option<String>,
    pub date_queued: Option<String>,
    pub local_path: Option<String>,
    pub date_delivered: Option<String>,
    pub delivered_path: Option<String>,
    pub stall_check_bytes: Option<i64>,
    pub alt_source_count: Option<i64>,
    pub search_attempts: Option<i64>,
}

impl FixtureSong {
    /// A track song of a YouTube source with the given status.
    pub fn new(source_id: &str, status: SongStatus, source_table_id: Option<i64>) -> Self {
        Self {
            source_id: source_id.to_string(),
            source_type: SourceType::Youtube,
            search_mode: SearchMode::Track,
            artist: "Fixture Artist".to_string(),
            title: format!("Song {source_id}"),
            status,
            source_table_id,
            slsk_username: None,
            selected_filename: None,
            selected_format: None,
            date_downloaded: None,
            date_queued: None,
            local_path: None,
            date_delivered: None,
            delivered_path: None,
            stall_check_bytes: None,
            alt_source_count: Some(0),
            search_attempts: Some(0),
        }
    }
}

/// One `album_files` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FixtureAlbumFile {
    pub source_id: String,
    pub filename: String,
    pub size: i64,
    pub extension: String,
    pub status: AlbumFileStatus,
    pub local_path: Option<String>,
}

/// One `pipeline_runs` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FixturePipelineRun {
    pub run_number: i64,
    /// Stored as is, so a test can write a status outside the sync schema's list.
    pub status: String,
    pub finished: bool,
    pub headline: Option<String>,
    /// Stored as is, so a test can write a level outside the engine's list.
    pub headline_level: Option<String>,
}

/// The fixture `.env`. Path keys left `None` are omitted from the file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FixtureEnv {
    pub dest_dir: Option<PathBuf>,
    pub share_dir: Option<PathBuf>,
    pub download_dir: Option<PathBuf>,
    pub soulseek_credentials: bool,
    pub provider_keys: bool,
}

/// One fixture: its folders and its `songs.db`.
#[derive(Debug, Clone)]
pub struct LegacyFixture {
    layout: LegacyFixtureLayout,
    sentinel_uuid: SentinelUuid,
}

impl LegacyFixture {
    /// Create an empty fixture in the empty folder `folder`: the folders, a `songs.db` at
    /// `user_version` 2 with no rows, and a dest root with a dest sentinel. `library_dir` puts the
    /// dest and share roots in another folder, which must be empty or absent.
    pub fn create(folder: &Path, library_dir: Option<&Path>) -> Result<Self, LegacyFixtureError> {
        require_empty(folder)?;
        if let Some(library_dir) = library_dir {
            require_empty(library_dir)?;
        }
        let layout = LegacyFixtureLayout::new(folder, library_dir);
        for dir in [
            &layout.textfiles_dir,
            &layout.dest_root,
            &layout.downloads_dir,
        ] {
            fs::create_dir_all(dir).map_err(io_error(dir))?;
        }
        let conn = Connection::open(&layout.songs_db)?;
        conn.execute_batch(LEGACY_SCHEMA_SQL)?;
        conn.close().map_err(|(_, source)| source)?;
        let dest = DestRootPath::from_path(layout.dest_root.clone()).map_err(|_| {
            LegacyFixtureError::InvalidRoot {
                path: layout.dest_root.clone(),
            }
        })?;
        let sentinel_uuid = dest_sentinel::adopt_or_create(&dest)
            .map_err(LegacyFixtureError::Sentinel)?
            .into_sentinel()
            .volume_uuid;
        Ok(Self {
            layout,
            sentinel_uuid,
        })
    }

    pub fn layout(&self) -> &LegacyFixtureLayout {
        &self.layout
    }

    /// The dest sentinel identifier written into the dest root.
    pub fn sentinel_uuid(&self) -> &SentinelUuid {
        &self.sentinel_uuid
    }

    /// The `soulsync import` options for this fixture.
    pub fn import_options(&self) -> ImportOptions {
        ImportOptions {
            songs_db: self.layout.songs_db.clone(),
            env_file: self.layout.env_file.clone(),
            spotify_cache: self.layout.spotify_cache.clone(),
        }
    }

    /// Run `f` on a read-write connection to the fixture `songs.db`, closed afterwards.
    pub fn with_songs_db<T>(
        &self,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> Result<T, LegacyFixtureError> {
        let conn = Connection::open(&self.layout.songs_db)?;
        let value = f(&conn)?;
        conn.close().map_err(|(_, source)| source)?;
        Ok(value)
    }

    pub fn add_source(&self, source: &FixtureSource) -> Result<(), LegacyFixtureError> {
        self.with_songs_db(|conn| {
            conn.execute(
                "INSERT INTO sources (id, type, name, config_json, enabled, date_added, deleted_at,
                                      folder_name, folder_key)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    source.id,
                    source.source_type.as_str(),
                    source.name,
                    source.config_json,
                    i64::from(source.enabled),
                    FIXTURE_DATE,
                    source.deleted_at,
                    source.folder_name,
                    source.folder_key,
                ],
            )
            .map(|_| ())
        })
    }

    pub fn add_song(&self, song: &FixtureSong) -> Result<(), LegacyFixtureError> {
        self.with_songs_db(|conn| {
            conn.execute(
                "INSERT INTO songs (source_id, source_type, search_mode, raw_title, artist, title,
                                    status, date_added, date_downloaded, slsk_username,
                                    selected_filename, selected_format, date_queued, local_path,
                                    date_delivered, delivered_path, stall_check_bytes,
                                    alt_source_count, search_attempts, source_table_id)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16,
                         ?17, ?18, ?19, ?20)",
                params![
                    song.source_id,
                    song.source_type.as_str(),
                    song.search_mode.as_str(),
                    format!("{} - {}", song.artist, song.title),
                    song.artist,
                    song.title,
                    song.status.as_str(),
                    FIXTURE_DATE,
                    song.date_downloaded,
                    song.slsk_username,
                    song.selected_filename,
                    song.selected_format,
                    song.date_queued,
                    song.local_path,
                    song.date_delivered,
                    song.delivered_path,
                    song.stall_check_bytes,
                    song.alt_source_count,
                    song.search_attempts,
                    song.source_table_id,
                ],
            )
            .map(|_| ())
        })
    }

    /// Write a raw `songs.status` value, for tests of values outside the sync schema's list.
    pub fn set_raw_song_status(
        &self,
        source_id: &str,
        status: &str,
    ) -> Result<(), LegacyFixtureError> {
        self.with_songs_db(|conn| {
            conn.execute(
                "UPDATE songs SET status = ?2 WHERE source_id = ?1",
                params![source_id, status],
            )
            .map(|_| ())
        })
    }

    pub fn add_membership(
        &self,
        song_id: &str,
        source_pk: i64,
        status: MembershipStatus,
        delivered_path: Option<&str>,
    ) -> Result<(), LegacyFixtureError> {
        self.with_songs_db(|conn| {
            conn.execute(
                "INSERT INTO source_songs (song_id, source_pk, status, date_added, delivered_path)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    song_id,
                    source_pk,
                    status.as_str(),
                    FIXTURE_DATE,
                    delivered_path
                ],
            )
            .map(|_| ())
        })
    }

    pub fn add_album_file(&self, file: &FixtureAlbumFile) -> Result<(), LegacyFixtureError> {
        self.with_songs_db(|conn| {
            conn.execute(
                "INSERT INTO album_files (source_id, slsk_username, filename, size, extension,
                                          status, date_queued, local_path)
                 VALUES (?1, 'fixture-peer', ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    file.source_id,
                    file.filename,
                    file.size,
                    file.extension,
                    file.status.as_str(),
                    FIXTURE_DATE,
                    file.local_path,
                ],
            )
            .map(|_| ())
        })
    }

    pub fn add_pipeline_run(&self, run: &FixturePipelineRun) -> Result<(), LegacyFixtureError> {
        self.with_songs_db(|conn| {
            conn.execute(
                "INSERT INTO pipeline_runs (run_number, started_at, finished_at, duration_secs,
                                            new_songs, downloads_queued, delivered, status,
                                            headline, headline_level)
                 VALUES (?1, ?2, ?3, ?4, 1, 1, 1, ?5, ?6, ?7)",
                params![
                    run.run_number,
                    FIXTURE_DATE,
                    run.finished.then_some(FIXTURE_DATE),
                    run.finished.then_some(42.0_f64),
                    run.status,
                    run.headline,
                    run.headline_level,
                ],
            )
            .map(|_| ())
        })
    }

    pub fn set_setting(&self, key: &str, value: &str) -> Result<(), LegacyFixtureError> {
        self.with_songs_db(|conn| {
            conn.execute(
                "INSERT INTO settings (key, value, updated_at) VALUES (?1, ?2, ?3)
                 ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                params![key, value, FIXTURE_DATE],
            )
            .map(|_| ())
        })
    }

    pub fn set_user_version(&self, version: i64) -> Result<(), LegacyFixtureError> {
        self.with_songs_db(|conn| conn.pragma_update(None, "user_version", version))
    }

    /// The `.env` of a standard fixture: the three paths and the provider keys, no Soulseek
    /// username or password.
    pub fn standard_env(&self) -> FixtureEnv {
        FixtureEnv {
            dest_dir: Some(self.layout.dest_root.clone()),
            share_dir: Some(self.layout.share_root.clone()),
            download_dir: Some(self.layout.downloads_dir.clone()),
            soulseek_credentials: false,
            provider_keys: true,
        }
    }

    pub fn write_env(&self, env: &FixtureEnv) -> Result<(), LegacyFixtureError> {
        let mut body =
            String::from("# fixture .env with fake values\nCOMPOSE_PROJECT_NAME=soulsync\n");
        for (key, path) in [
            ("DEST_DIR", &env.dest_dir),
            ("SHARE_DIR", &env.share_dir),
            ("DOWNLOAD_DIR", &env.download_dir),
        ] {
            if let Some(path) = path {
                body.push_str(&format!("{key}={}\n", path.display()));
            }
        }
        if env.soulseek_credentials {
            body.push_str(&format!("SLSK_USERNAME={FIXTURE_SLSK_USERNAME}\n"));
            body.push_str(&format!("SLSK_PASSWORD=\"{FIXTURE_SLSK_PASSWORD}\"\n"));
        }
        if env.provider_keys {
            body.push_str(&format!(
                "SOULSEEK_SYNC_ANTHROPIC_KEY={FIXTURE_ANTHROPIC_KEY}\n"
            ));
            body.push_str(&format!("export DISCOGS_TOKEN='{FIXTURE_DISCOGS_TOKEN}'\n"));
            body.push_str(&format!("SPOTIFY_CLIENT_ID={FIXTURE_SPOTIFY_CLIENT_ID}\n"));
            body.push_str(&format!(
                "SPOTIFY_CLIENT_SECRET={FIXTURE_SPOTIFY_CLIENT_SECRET} # app secret\n"
            ));
        }
        write_file(&self.layout.env_file, body.as_bytes())
    }

    /// Write a spotipy `.spotify_cache` with the fake refresh token.
    pub fn write_spotify_cache(&self) -> Result<(), LegacyFixtureError> {
        let body = format!(
            "{{\"access_token\": \"{FIXTURE_SPOTIFY_ACCESS_TOKEN}\", \"token_type\": \"Bearer\", \
             \"expires_in\": 3600, \"scope\": \"playlist-read-private\", \"expires_at\": 1765000000, \
             \"refresh_token\": \"{FIXTURE_SPOTIFY_REFRESH_TOKEN}\"}}"
        );
        write_file(&self.layout.spotify_cache, body.as_bytes())
    }

    /// Write an audio file of `size` bytes at `rel` under a library root.
    pub fn write_audio_file(
        &self,
        root: FixtureRoot,
        rel: &str,
        size: usize,
    ) -> Result<PathBuf, LegacyFixtureError> {
        let base = match root {
            FixtureRoot::Dest => &self.layout.dest_root,
            FixtureRoot::Share => &self.layout.share_root,
        };
        let path = base.join(rel);
        write_file(&path, &audio_bytes(size))?;
        Ok(path)
    }

    /// Write a staged download of `size` bytes at `rel` under the fixture downloads folder.
    pub fn write_staged_file(&self, rel: &str, size: usize) -> Result<PathBuf, LegacyFixtureError> {
        let path = self.layout.downloads_dir.join(rel);
        write_file(&path, &audio_bytes(size))?;
        Ok(path)
    }

    /// Write a text file source's file under the fixture `data/textfiles/`.
    pub fn write_text_file(
        &self,
        name: &str,
        contents: &str,
    ) -> Result<PathBuf, LegacyFixtureError> {
        let path = self.layout.textfiles_dir.join(name);
        write_file(&path, contents.as_bytes())?;
        Ok(path)
    }

    /// The data folder's paths, without the data folder override flag.
    pub fn app_paths(&self, is_overridden: bool) -> AppPaths {
        AppPaths {
            data_dir: self.layout.data_folder.clone(),
            cache_dir: self.layout.data_folder.join("Caches"),
            is_overridden,
        }
    }

    /// Create the data folder's app database with the core and sync migrations, run the roots
    /// migration as a launched app does on its first start, and record the fixture's dest root,
    /// its dest sentinel identifier and its share root, so the importer's roots migration finds
    /// it already ran. The database is closed afterwards.
    pub fn prepare_data_folder(&self) -> Result<(), LegacyFixtureError> {
        self.prepare_data_folder_with(|_| Ok(()))
    }

    /// [`Self::prepare_data_folder`], then run `f` on the open app database before it closes.
    pub fn prepare_data_folder_with(
        &self,
        f: impl FnOnce(&AppDb) -> Result<(), AppDbError>,
    ) -> Result<(), LegacyFixtureError> {
        let db = open_app_db(&self.app_paths(true))?;
        let roots = LibraryRoots {
            dest: Some(ConfiguredDestRoot {
                path: DestRootPath::from_path(self.layout.dest_root.clone()).map_err(|_| {
                    LegacyFixtureError::InvalidRoot {
                        path: self.layout.dest_root.clone(),
                    }
                })?,
                sentinel_uuid: Some(self.sentinel_uuid.clone()),
            }),
            share: Some(
                ShareRootPath::from_path(self.layout.share_root.clone()).map_err(|_| {
                    LegacyFixtureError::InvalidRoot {
                        path: self.layout.share_root.clone(),
                    }
                })?,
            ),
        };
        let settings = SettingsStore::new(Arc::clone(&db));
        // The app's launch runs the roots migration before any setting is saved. On a data folder
        // with no `config.json` and no `files` rows it records `library.roots_migrated` and no
        // root, so a real data folder carries the marker. The fixture's own dest root stands in
        // for the legacy default, which only a data folder with `files` rows would use.
        let plan = LegacyMigrationPlan::new(
            self.app_paths(true).config_path(),
            DestRootPath::from_path(self.layout.dest_root.clone()).map_err(|_| {
                LegacyFixtureError::InvalidRoot {
                    path: self.layout.dest_root.clone(),
                }
            })?,
        );
        settings
            .migrate_legacy_library_roots(&plan)
            .map_err(LegacyFixtureError::Settings)?;
        settings
            .set_library_roots(&roots)
            .map_err(LegacyFixtureError::Settings)?;
        f(&db).map_err(LegacyFixtureError::AppDb)?;
        db.close().map_err(LegacyFixtureError::AppDb)
    }

    /// The import dependencies the shell builds for this data folder.
    pub fn import_deps(&self) -> ImportDeps {
        let app_paths = self.app_paths(false);
        let secrets: Arc<dyn SecretStore> =
            Arc::new(FileSecretStore::new(app_paths.secrets_path()));
        ImportDeps { secrets, app_paths }
    }

    /// Open the data folder's app database with the core and sync migrations, for test reads.
    /// The caller closes it.
    pub fn open_app_db(&self) -> Result<Arc<AppDb>, LegacyFixtureError> {
        open_app_db(&self.app_paths(true))
    }

    /// Build the standard fixture set in the empty folder `folder`. See
    /// [`StandardFixtureCounts`] for what it holds.
    pub fn standard(
        folder: &Path,
        library_dir: Option<&Path>,
    ) -> Result<(Self, StandardFixtureCounts), LegacyFixtureError> {
        let fixture = Self::create(folder, library_dir)?;
        let counts = fixture.fill_standard()?;
        Ok((fixture, counts))
    }

    fn fill_standard(&self) -> Result<StandardFixtureCounts, LegacyFixtureError> {
        let mut counts = StandardFixtureCounts::default();

        // Sources of all four types, one soft-deleted, and a text file source whose file is
        // missing. Sources 6 and 11 are absent: their songs are orphans.
        let mut sources = vec![
            FixtureSource::new(
                1,
                SourceType::Youtube,
                "Chill",
                r#"{"playlist_id":"PLfixture1","mode":"track"}"#,
            ),
            FixtureSource::new(
                2,
                SourceType::Spotify,
                "Runs",
                r#"{"playlist_id":"37i9dQZFfixture","mode":"track"}"#,
            ),
            FixtureSource::new(
                3,
                SourceType::Discogs,
                "Crates",
                r#"{"list_id":"1234567","mode":"album"}"#,
            ),
            FixtureSource::new(
                4,
                SourceType::Textfile,
                "Notes",
                r#"{"path":"/data/textfiles/notes.txt","mode":"track"}"#,
            ),
            FixtureSource::new(
                5,
                SourceType::Textfile,
                "Theo",
                r#"{"path":"/data/textfiles/theo.txt","mode":"track"}"#,
            ),
        ];
        let mut deleted = FixtureSource::new(
            7,
            SourceType::Youtube,
            "Old",
            r#"{"playlist_id":"PLfixture7","mode":"track"}"#,
        );
        deleted.deleted_at = Some(FIXTURE_DATE.to_string());
        deleted.enabled = false;
        sources.push(deleted);
        for source in &sources {
            self.add_source(source)?;
        }
        counts.sources = sources.len();
        counts.soft_deleted_sources = 1;
        self.write_text_file("notes.txt", "Fixture Artist - Notes Song\n")?;
        counts.missing_text_files = 1;

        // Songs in all 13 statuses, each a member of source 1.
        for status in SongStatus::ALL {
            let id = format!("yt:status-{}", status.as_str());
            let mut song = FixtureSong::new(&id, status, Some(1));
            match status {
                SongStatus::Downloaded => {
                    self.write_staged_file("peer/Fixture Artist - downloaded.mp3", 4_000)?;
                    song.local_path =
                        Some("/downloads/peer/Fixture Artist - downloaded.mp3".to_string());
                    song.selected_format = Some("mp3".to_string());
                    counts.staged_files += 1;
                }
                SongStatus::Upgraded => {
                    self.write_staged_file("peer/Fixture Artist - upgraded.flac", 9_000)?;
                    song.local_path =
                        Some("/downloads/peer/Fixture Artist - upgraded.flac".to_string());
                    song.selected_format = Some("flac".to_string());
                    song.date_delivered = Some(FIXTURE_DATE.to_string());
                    counts.staged_files += 1;
                }
                SongStatus::UpgradeQueued => {
                    song.date_delivered = Some(FIXTURE_DATE.to_string());
                    song.selected_format = Some("flac".to_string());
                }
                SongStatus::Queued | SongStatus::Downloading => {
                    song.slsk_username = Some("fixture-peer".to_string());
                    song.selected_filename = Some(format!("@@peer\\{}.mp3", status.as_str()));
                }
                _ => {}
            }
            let membership = if status == SongStatus::Delivered {
                MembershipStatus::Delivered
            } else if status == SongStatus::Removed {
                MembershipStatus::Failed
            } else {
                MembershipStatus::Pending
            };
            if status == SongStatus::Delivered {
                // A delivered track at its recorded path.
                self.write_audio_file(
                    FixtureRoot::Dest,
                    "Chill/Fixture Artist - delivered.mp3",
                    5_000,
                )?;
                song.delivered_path =
                    Some("/dest/Chill/Fixture Artist - delivered.mp3".to_string());
                song.date_delivered = Some(FIXTURE_DATE.to_string());
                counts.delivered_tracks += 1;
            }
            self.add_song(&song)?;
            self.add_membership(&id, 1, membership, song.delivered_path.as_deref())?;
            counts.songs += 1;
            counts.memberships += 1;
        }

        // A moved track: delivered to Chill/, moved by the owner into Chill/Moved/.
        let mut moved = FixtureSong::new("yt:moved", SongStatus::Delivered, Some(1));
        moved.delivered_path = Some("/dest/Chill/Fixture Artist - moved.mp3".to_string());
        moved.date_delivered = Some(FIXTURE_DATE.to_string());
        self.write_audio_file(
            FixtureRoot::Dest,
            "Chill/Moved/Fixture Artist - moved.mp3",
            5_100,
        )?;
        self.add_song(&moved)?;
        self.add_membership(
            "yt:moved",
            1,
            MembershipStatus::Delivered,
            moved.delivered_path.as_deref(),
        )?;
        counts.songs += 1;
        counts.memberships += 1;
        counts.moved_tracks = 1;

        // A delivered album with CD1/ and CD2/, delivered for the Discogs source.
        let album_id = "dg:album-fixture";
        let mut album = FixtureSong::new(album_id, SongStatus::Delivered, Some(3));
        album.source_type = SourceType::Discogs;
        album.search_mode = SearchMode::Album;
        album.delivered_path = Some("/dest/Crates/Fixture Artist - Album".to_string());
        album.date_delivered = Some(FIXTURE_DATE.to_string());
        self.add_song(&album)?;
        self.add_membership(
            album_id,
            3,
            MembershipStatus::Delivered,
            album.delivered_path.as_deref(),
        )?;
        for (rel, size) in [
            ("CD1/01 - One.flac", 7_000_usize),
            ("CD2/01 - Two.flac", 7_200_usize),
        ] {
            self.write_audio_file(
                FixtureRoot::Dest,
                &format!("Crates/Fixture Artist - Album/{rel}"),
                size,
            )?;
            let filename = rel.rsplit('/').next().unwrap_or(rel);
            self.add_album_file(&FixtureAlbumFile {
                source_id: album_id.to_string(),
                filename: format!("@@peer\\Album\\{}", rel.replace('/', "\\")),
                size: i64::try_from(size).unwrap_or(i64::MAX),
                extension: "flac".to_string(),
                status: AlbumFileStatus::Downloaded,
                local_path: Some(format!("/downloads/peer/Album/{filename}")),
            })?;
            counts.album_audio_files += 1;
        }
        self.write_audio_file(
            FixtureRoot::Dest,
            "Crates/Fixture Artist - Album/cover.jpg",
            300,
        )?;
        counts.songs += 1;
        counts.memberships += 1;
        counts.delivered_albums = 1;

        // A delivered track that the app's fill-empty writer changed after delivery.
        let mut written = FixtureSong::new("sp:written", SongStatus::Delivered, Some(2));
        written.source_type = SourceType::Spotify;
        written.delivered_path = Some("/dest/Runs/Fixture Artist - written.mp3".to_string());
        written.date_delivered = Some(FIXTURE_DATE.to_string());
        let written_path = self.write_audio_file(
            FixtureRoot::Dest,
            "Runs/Fixture Artist - written.mp3",
            5_300,
        )?;
        self.add_song(&written)?;
        self.add_membership(
            "sp:written",
            2,
            MembershipStatus::Delivered,
            written.delivered_path.as_deref(),
        )?;
        counts.songs += 1;
        counts.memberships += 1;
        counts.fill_empty_written_files = 1;

        // Orphan songs of the hard-deleted source 6: no membership.
        for n in 0..3 {
            let id = format!("yt:orphan-{n}");
            self.add_song(&FixtureSong::new(&id, SongStatus::Delivered, Some(6)))?;
            counts.songs += 1;
            counts.orphan_songs += 1;
        }

        // Pipeline runs, one left `running`, with every status and headline level the legacy setup
        // writes (`automator/state.py`, `automator/main.py` `run_pipeline`).
        for (n, status, finished, level) in [
            (1, "completed", true, "info"),
            (2, "failed", true, "error"),
            (3, "running", false, "info"),
            (4, "completed", true, "success"),
            (5, "completed", true, "warning"),
            (6, "interrupted", true, "warning"),
        ] {
            self.add_pipeline_run(&FixturePipelineRun {
                run_number: n,
                status: status.to_string(),
                finished,
                headline: Some(format!("fixture run {n}")),
                headline_level: Some(level.to_string()),
            })?;
            counts.pipeline_runs += 1;
        }
        self.set_setting("scheduled_time", "04:30")?;

        self.write_env(&self.standard_env())?;
        self.write_spotify_cache()?;

        // The data folder records the roots, and the written file has a fill-empty write.
        let written_file = FileOnDisk::read(&written_path)?;
        self.prepare_data_folder_with(|db| record_fill_empty_write(db, &written_file))?;
        Ok(counts)
    }
}

/// What [`LegacyFixture::standard`] wrote, counted by the builder itself.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StandardFixtureCounts {
    pub sources: usize,
    pub soft_deleted_sources: usize,
    pub missing_text_files: usize,
    pub songs: usize,
    pub memberships: usize,
    pub orphan_songs: usize,
    pub delivered_tracks: usize,
    pub moved_tracks: usize,
    pub delivered_albums: usize,
    pub album_audio_files: usize,
    pub fill_empty_written_files: usize,
    pub staged_files: usize,
    pub pipeline_runs: usize,
}

impl fmt::Display for StandardFixtureCounts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "sources: {} ({} soft-deleted)",
            self.sources, self.soft_deleted_sources
        )?;
        writeln!(
            f,
            "text file sources with a missing file: {}",
            self.missing_text_files
        )?;
        writeln!(
            f,
            "songs: {} ({} orphans of a missing source)",
            self.songs, self.orphan_songs
        )?;
        writeln!(f, "memberships: {}", self.memberships)?;
        writeln!(
            f,
            "delivered tracks at their path: {}",
            self.delivered_tracks
        )?;
        writeln!(f, "moved tracks: {}", self.moved_tracks)?;
        writeln!(
            f,
            "delivered albums: {} ({} audio files in CD1/ and CD2/)",
            self.delivered_albums, self.album_audio_files
        )?;
        writeln!(
            f,
            "fill-empty-written files: {}",
            self.fill_empty_written_files
        )?;
        writeln!(f, "staged files: {}", self.staged_files)?;
        write!(f, "pipeline runs: {}", self.pipeline_runs)
    }
}

/// Record in the app database that the fill-empty writer wrote key and BPM into `path`: a live
/// `files` row with the file's inode, size and modified time, and an `analysis` row with
/// `fill_empty_write = 'done'` and the written values.
fn record_fill_empty_write(db: &AppDb, file: &FileOnDisk) -> Result<(), AppDbError> {
    db.transaction(|tx| {
        tx.execute(
            "INSERT INTO files (abs_path, inode, size_bytes, mtime_ns, last_seen_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                file.abs_path,
                file.inode,
                file.size,
                file.mtime_ns,
                FIXTURE_DATE
            ],
        )?;
        let file_id = tx.last_insert_rowid();
        tx.execute(
            "INSERT INTO analysis (file_id, status, key_camelot, bpm, key_analyzer, bpm_analyzer,
                                   analyzed_at, fill_empty_write, written_key, written_bpm)
             VALUES (?1, 'done', '8A', 124.0, 'fixture', 'fixture', ?2, 'done', '8A', 124)",
            params![file_id, FIXTURE_DATE],
        )?;
        Ok(())
    })
}

/// The identity fields of a file on disk, as a `files` row stores them.
struct FileOnDisk {
    abs_path: String,
    inode: i64,
    size: i64,
    mtime_ns: i64,
}

impl FileOnDisk {
    fn read(path: &Path) -> Result<Self, LegacyFixtureError> {
        use std::os::unix::fs::MetadataExt;
        let meta = fs::metadata(path).map_err(io_error(path))?;
        Ok(Self {
            abs_path: path.to_string_lossy().into_owned(),
            inode: i64::try_from(meta.ino()).unwrap_or(i64::MAX),
            size: i64::try_from(meta.len()).unwrap_or(i64::MAX),
            mtime_ns: meta.mtime() * 1_000_000_000 + meta.mtime_nsec(),
        })
    }
}

fn open_app_db(paths: &AppPaths) -> Result<Arc<AppDb>, LegacyFixtureError> {
    AppDb::open(
        &paths.app_db_path(),
        &[soulsync_core::core_migrations(), crate::sync_migrations()],
    )
    .map(Arc::new)
    .map_err(LegacyFixtureError::AppDb)
}

fn require_empty(folder: &Path) -> Result<(), LegacyFixtureError> {
    match fs::read_dir(folder) {
        Ok(mut entries) => {
            if entries.next().is_some() {
                Err(LegacyFixtureError::FolderNotEmpty {
                    path: folder.to_path_buf(),
                })
            } else {
                Ok(())
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            fs::create_dir_all(folder).map_err(io_error(folder))
        }
        Err(err) => Err(io_error(folder)(err)),
    }
}

fn write_file(path: &Path, bytes: &[u8]) -> Result<(), LegacyFixtureError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(io_error(parent))?;
    }
    fs::write(path, bytes).map_err(io_error(path))
}

/// Deterministic bytes that are not a real audio stream; the importer never decodes them.
fn audio_bytes(size: usize) -> Vec<u8> {
    (0..size).map(|i| (i % 251) as u8).collect()
}
