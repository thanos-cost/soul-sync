//! Domain types, branded folder names/keys, source configuration enums, and typed errors for
//! [`super`].

use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::fmt;

use serde::{Deserialize, Serialize};
use soulsync_core::app_db::AppDbError;

use crate::discogs::DiscogsError;
use crate::settings::EngineSettingsError;
use crate::songs::{
    NewSong, SearchMode, SongError, SongId, SongStatus, SourceMetrics, SourcePk, SourceSongRow,
    SourceType,
};
use crate::spotify::SpotifyError;
use crate::title_parser::TitleParserError;
use crate::yt_dlp::YtDlpError;

use super::probe::ProbeError;

/// Validated non-empty source folder display name (`sources.folder_name`).
///
/// Separate from [`FolderKey`] (case-folded uniqueness key) so callers cannot confuse display
/// names with comparison keys.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FolderName(String);

impl FolderName {
    /// Wrap a non-empty sanitized source folder name.
    pub fn new(raw: impl Into<String>) -> Result<Self, SourceError> {
        let value = raw.into();
        if value.trim().is_empty() {
            return Err(SourceError::Validation(vec![
                "folder name must not be empty".to_string(),
            ]));
        }
        if value.contains('\0') {
            return Err(SourceError::Validation(vec![
                "folder name must not contain NUL bytes".to_string(),
            ]));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for FolderName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Canonical case-folded key enforcing case-insensitive uniqueness across `sources.folder_key`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FolderKey(String);

impl FolderKey {
    /// Wrap a canonical folder key produced by [`super::source_folder_key`].
    pub(crate) fn from_canonical(canonical: String) -> Self {
        Self(canonical)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for FolderKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Which Discogs user list a Discogs source tracks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscogsListType {
    Collection,
    Wantlist,
}

impl DiscogsListType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Collection => "collection",
            Self::Wantlist => "wantlist",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, SourceError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "collection" => Ok(Self::Collection),
            "wantlist" => Ok(Self::Wantlist),
            other => Err(SourceError::Validation(vec![format!(
                "invalid Discogs list_type {other:?}; expected \"collection\" or \"wantlist\""
            )])),
        }
    }
}

impl fmt::Display for DiscogsListType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Per-source-type configuration stored in `sources.config_json` and exposed to the frontend as
/// `SourceConfig`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceConfig {
    Youtube {
        playlist_url: String,
    },
    Spotify {
        playlist_url: String,
    },
    Discogs {
        username: String,
        list_type: DiscogsListType,
    },
    Textfile {
        mode: SearchMode,
    },
}

#[derive(Debug, Serialize, Deserialize)]
struct SourceConfigWire {
    #[serde(skip_serializing_if = "Option::is_none")]
    playlist_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    username: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    list_type: Option<DiscogsListType>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mode: Option<SearchMode>,
}

impl SourceConfig {
    /// Return the [`SourceType`] matching this configuration variant.
    pub const fn source_type(&self) -> SourceType {
        match self {
            Self::Youtube { .. } => SourceType::Youtube,
            Self::Spotify { .. } => SourceType::Spotify,
            Self::Discogs { .. } => SourceType::Discogs,
            Self::Textfile { .. } => SourceType::Textfile,
        }
    }

    fn to_wire(&self) -> SourceConfigWire {
        match self {
            Self::Youtube { playlist_url } | Self::Spotify { playlist_url } => SourceConfigWire {
                playlist_url: Some(playlist_url.clone()),
                username: None,
                list_type: None,
                mode: None,
            },
            Self::Discogs {
                username,
                list_type,
            } => SourceConfigWire {
                playlist_url: None,
                username: Some(username.clone()),
                list_type: Some(*list_type),
                mode: None,
            },
            Self::Textfile { mode } => SourceConfigWire {
                playlist_url: None,
                username: None,
                list_type: None,
                mode: Some(*mode),
            },
        }
    }

    /// Serialize into the `sources.config_json` representation.
    pub fn to_config_json(&self) -> Result<String, SourceError> {
        serde_json::to_string(&self.to_wire()).map_err(|err| SourceError::CorruptConfig {
            detail: format!("failed to serialize source config: {err}"),
        })
    }

    /// Parse `sources.config_json` for a known [`SourceType`].
    pub fn from_config_json(source_type: SourceType, raw: &str) -> Result<Self, SourceError> {
        let wire: SourceConfigWire =
            serde_json::from_str(raw).map_err(|err| SourceError::CorruptConfig {
                detail: format!("invalid JSON for {source_type} source: {err}"),
            })?;

        match source_type {
            SourceType::Youtube => Ok(Self::Youtube {
                playlist_url: wire.playlist_url.unwrap_or_default(),
            }),
            SourceType::Spotify => Ok(Self::Spotify {
                playlist_url: wire.playlist_url.unwrap_or_default(),
            }),
            SourceType::Discogs => Ok(Self::Discogs {
                username: wire.username.unwrap_or_default(),
                list_type: wire.list_type.unwrap_or(DiscogsListType::Collection),
            }),
            SourceType::Textfile => Ok(Self::Textfile {
                mode: wire.mode.unwrap_or(SearchMode::Track),
            }),
        }
    }
}

impl Serialize for SourceConfig {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_wire().serialize(serializer)
    }
}

/// Stored source row returned to callers and serialized to match `SourceItem` in
/// `webapp/src/types/sync.ts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SourceRecord {
    pub id: SourcePk,
    #[serde(rename = "type")]
    pub source_type: SourceType,
    pub name: String,
    pub folder_name: FolderName,
    #[serde(skip_serializing)]
    pub folder_key: FolderKey,
    pub enabled: bool,
    pub config: SourceConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub songs_text: Option<String>,
    pub date_added: Option<String>,
    pub date_updated: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<SourceMetrics>,
}

/// One parsed entry emitted by a source fetcher (Phase 3 [`super::TextFileSource`] and Phase 4
/// YouTube, Spotify, and Discogs fetchers).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceEntry {
    pub source_id: SongId,
    pub source_type: SourceType,
    pub search_mode: SearchMode,
    pub raw_title: String,
    pub artist: String,
    pub title: String,
    pub version: Option<String>,
}

impl SourceEntry {
    /// Convert this fetched entry into a [`NewSong`] attached to `source_pk`.
    pub fn into_new_song(self, source_pk: SourcePk) -> NewSong {
        NewSong {
            source_id: self.source_id,
            source_type: self.source_type,
            search_mode: self.search_mode,
            raw_title: self.raw_title,
            artist: self.artist,
            title: self.title,
            version: self.version,
            source_table_id: Some(source_pk),
        }
    }
}

/// Previously known song IDs and raw titles passed into a source fetcher so already-known lines
/// keep their existing [`SongId`] without triggering re-parsing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FetchContext {
    pub known_ids: HashSet<SongId>,
    pub known_raw_titles: HashMap<String, SongId>,
}

/// Validated input for [`super::Sources::create_source`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateSourceInput {
    pub name: String,
    pub config: SourceConfig,
    /// Inline text body for `Textfile` sources (`sources.content`). Ignored for remote types.
    pub songs_text: Option<String>,
}

/// Partial update input for [`super::Sources::update_source`].
///
/// `folder_name` and `folder_key` are intentionally absent because source folders are immutable
/// once allocated.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UpdateSourceInput {
    pub name: Option<String>,
    pub enabled: Option<bool>,
    pub playlist_url: Option<String>,
    pub username: Option<String>,
    pub list_type: Option<DiscogsListType>,
    pub mode: Option<SearchMode>,
    pub songs_text: Option<String>,
}

/// Summary returned by [`super::Sources::sync_source`] matching `SyncSourceResponse` in
/// `webapp/src/types/sync.ts`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncSourceResult {
    pub source_id: SourcePk,
    pub fetched: usize,
    pub added: usize,
    pub total_memberships: usize,
}

/// Paginated Source Detail payload returned by [`super::Sources::get_source_songs`], matching
/// `SourceSongsResponse` in `webapp/src/types/sync.ts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SourceSongsPage {
    pub source: SourceRecord,
    pub songs: Vec<SourceSongRow>,
    pub metrics: SourceMetrics,
    pub statuses: Vec<SongStatus>,
    pub page: u32,
    pub per_page: u32,
    pub total: u64,
    pub total_pages: u32,
}

/// Typed errors returned by [`super::Sources`], [`super::TextFileSource`], remote source
/// fetchers, and source folder helpers.
///
/// Neither `Display` nor `Debug` ever emits any secret value.
#[derive(Debug)]
pub enum SourceError {
    /// Underlying [`soulsync_core::app_db::AppDb`] failure.
    Db(AppDbError),
    /// SQLite statement or row decoding failure on `sources`.
    Sql(rusqlite::Error),
    /// Delegated song store or lifecycle failure.
    Song(SongError),
    /// Reading provider settings or credentials via [`crate::settings::EngineSettings`] failed.
    Settings(EngineSettingsError),
    /// Requested source does not exist or is soft-deleted.
    NotFound(SourcePk),
    /// One or more validation rules failed on create, update, or source config input.
    Validation(Vec<String>),
    /// Stored `sources.config_json` or `sources.type` was corrupt or unparseable.
    CorruptConfig { detail: String },
    /// Async sync was requested for a remote source type on a [`super::Sources`] instance
    /// constructed without [`super::SourceProviders`].
    ProvidersNotConfigured(SourceType),
    /// Required provider credentials or OAuth sign-in are missing from the secret store.
    MissingCredentials {
        provider: &'static str,
        detail: String,
    },
    /// `yt-dlp` helper execution failed or the executable is missing.
    YtDlp(YtDlpError),
    /// Title parsing failed (for example reading a corrupt secret store).
    TitleParser(TitleParserError),
    /// Discogs API request failed.
    Discogs(DiscogsError),
    /// Spotify OAuth or Web API request failed.
    Spotify(SpotifyError),
    /// Source probe or oEmbed lookup failed.
    Probe(ProbeError),
    /// Fetching or parsing entries from a source failed.
    FetchFailed(String),
    /// An internal single-flight lock table mutex was poisoned.
    LockPoisoned,
}

impl From<AppDbError> for SourceError {
    fn from(source: AppDbError) -> Self {
        Self::Db(source)
    }
}

impl From<rusqlite::Error> for SourceError {
    fn from(source: rusqlite::Error) -> Self {
        Self::Sql(source)
    }
}

impl From<SongError> for SourceError {
    fn from(source: SongError) -> Self {
        Self::Song(source)
    }
}

impl From<EngineSettingsError> for SourceError {
    fn from(source: EngineSettingsError) -> Self {
        Self::Settings(source)
    }
}

impl From<YtDlpError> for SourceError {
    fn from(source: YtDlpError) -> Self {
        Self::YtDlp(source)
    }
}

impl From<TitleParserError> for SourceError {
    fn from(source: TitleParserError) -> Self {
        Self::TitleParser(source)
    }
}

impl From<DiscogsError> for SourceError {
    fn from(source: DiscogsError) -> Self {
        Self::Discogs(source)
    }
}

impl From<SpotifyError> for SourceError {
    fn from(source: SpotifyError) -> Self {
        Self::Spotify(source)
    }
}

impl From<ProbeError> for SourceError {
    fn from(source: ProbeError) -> Self {
        Self::Probe(source)
    }
}

impl fmt::Display for SourceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Db(source) => write!(f, "source database error: {source}"),
            Self::Sql(source) => write!(f, "source query failed: {source}"),
            Self::Song(source) => write!(f, "source song operation failed: {source}"),
            Self::Settings(source) => write!(f, "source settings error: {source}"),
            Self::NotFound(id) => write!(f, "source not found: {id}"),
            Self::Validation(errors) => {
                write!(f, "invalid source input: {}", errors.join("; "))
            }
            Self::CorruptConfig { detail } => write!(f, "corrupt source config: {detail}"),
            Self::ProvidersNotConfigured(source_type) => write!(
                f,
                "external source providers are not configured for {source_type} sources"
            ),
            Self::MissingCredentials { provider, detail } => {
                write!(f, "{provider} credentials missing: {detail}")
            }
            Self::YtDlp(source) => write!(f, "{source}"),
            Self::TitleParser(source) => write!(f, "{source}"),
            Self::Discogs(source) => write!(f, "{source}"),
            Self::Spotify(source) => write!(f, "{source}"),
            Self::Probe(source) => write!(f, "{source}"),
            Self::FetchFailed(detail) => write!(f, "failed to fetch source entries: {detail}"),
            Self::LockPoisoned => write!(f, "source single-flight lock poisoned"),
        }
    }
}

impl Error for SourceError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Db(source) => Some(source),
            Self::Sql(source) => Some(source),
            Self::Song(source) => Some(source),
            Self::Settings(source) => Some(source),
            Self::YtDlp(source) => Some(source),
            Self::TitleParser(source) => Some(source),
            Self::Discogs(source) => Some(source),
            Self::Spotify(source) => Some(source),
            Self::Probe(source) => Some(source),
            Self::NotFound(_)
            | Self::Validation(_)
            | Self::CorruptConfig { .. }
            | Self::ProvidersNotConfigured(_)
            | Self::MissingCredentials { .. }
            | Self::FetchFailed(_)
            | Self::LockPoisoned => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_config_round_trip_matches_frontend_shape() {
        let cases = [
            (
                SourceConfig::Youtube {
                    playlist_url: "https://www.youtube.com/playlist?list=PL123".to_string(),
                },
                r#"{"playlist_url":"https://www.youtube.com/playlist?list=PL123"}"#,
            ),
            (
                SourceConfig::Spotify {
                    playlist_url: "https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M"
                        .to_string(),
                },
                r#"{"playlist_url":"https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M"}"#,
            ),
            (
                SourceConfig::Discogs {
                    username: "crate_digger".to_string(),
                    list_type: DiscogsListType::Wantlist,
                },
                r#"{"username":"crate_digger","list_type":"wantlist"}"#,
            ),
            (
                SourceConfig::Textfile {
                    mode: SearchMode::Album,
                },
                r#"{"mode":"album"}"#,
            ),
        ];

        for (config, expected_json) in cases {
            let encoded = config.to_config_json().expect("serialize config");
            assert_eq!(encoded, expected_json);
            let decoded = SourceConfig::from_config_json(config.source_type(), &encoded)
                .expect("deserialize config");
            assert_eq!(decoded, config);
        }
    }
}
