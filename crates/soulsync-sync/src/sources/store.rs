//! SQLite persistence for the `sources` table ONLY.
//!
//! Never reads or writes song or delivery tables: all operations on song records and memberships
//! go through [`crate::songs::SongStore`] and [`crate::songs::SongLifecycle`] (`CODING_STANDARDS.md`
//! rule 1).

use std::sync::Arc;

use chrono::{SecondsFormat, Utc};
use rusqlite::{params, OptionalExtension, Row};
use soulsync_core::app_db::AppDb;

use crate::songs::{SourcePk, SourceType};

use super::folder::allocate_unique_folder;
use super::types::{
    CreateSourceInput, FolderKey, FolderName, SourceConfig, SourceError, SourceRecord,
    UpdateSourceInput,
};

const SOURCE_SELECT_COLUMNS: &str = "
    id,
    type,
    name,
    folder_name,
    folder_key,
    config_json,
    content,
    enabled,
    date_added,
    date_updated
";

fn utc_now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true)
}

struct RawSourceRow {
    id: i64,
    source_type: String,
    name: String,
    folder_name: String,
    folder_key: String,
    config_json: String,
    content: Option<String>,
    enabled: i64,
    date_added: Option<String>,
    date_updated: Option<String>,
}

impl RawSourceRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            source_type: row.get(1)?,
            name: row.get(2)?,
            folder_name: row.get(3)?,
            folder_key: row.get(4)?,
            config_json: row.get(5)?,
            content: row.get(6)?,
            enabled: row.get(7)?,
            date_added: row.get(8)?,
            date_updated: row.get(9)?,
        })
    }

    fn into_record(self) -> Result<SourceRecord, SourceError> {
        let id = SourcePk::new(self.id)?;
        let source_type =
            SourceType::parse(&self.source_type).map_err(|_| SourceError::CorruptConfig {
                detail: format!("unknown source type {:?}", self.source_type),
            })?;
        let config = SourceConfig::from_config_json(source_type, &self.config_json)?;
        let folder_name = FolderName::new(self.folder_name)?;
        let folder_key = FolderKey::from_canonical(self.folder_key);
        let songs_text = match source_type {
            SourceType::Textfile => Some(self.content.unwrap_or_default()),
            SourceType::Youtube | SourceType::Spotify | SourceType::Discogs => None,
        };

        Ok(SourceRecord {
            id,
            source_type,
            name: self.name,
            folder_name,
            folder_key,
            enabled: self.enabled != 0,
            config,
            songs_text,
            date_added: self.date_added,
            date_updated: self.date_updated,
            metrics: None,
        })
    }
}

fn normalize_and_validate_config(
    name: &str,
    config: &SourceConfig,
    songs_text: Option<&str>,
    is_create: bool,
) -> Result<(String, SourceConfig, Option<String>), SourceError> {
    let mut errors = Vec::new();

    let trimmed_name = name.trim().to_string();
    if trimmed_name.is_empty() {
        errors.push("Name is required.".to_string());
    }

    let normalized_config = match config {
        SourceConfig::Youtube { playlist_url } => {
            let trimmed = playlist_url.trim().to_string();
            if trimmed.is_empty() {
                errors.push("Playlist URL is required for YouTube sources.".to_string());
            }
            SourceConfig::Youtube {
                playlist_url: trimmed,
            }
        }
        SourceConfig::Spotify { playlist_url } => {
            let trimmed = playlist_url.trim().to_string();
            if trimmed.is_empty() {
                errors.push("Playlist URL is required for Spotify sources.".to_string());
            }
            SourceConfig::Spotify {
                playlist_url: trimmed,
            }
        }
        SourceConfig::Discogs {
            username,
            list_type,
        } => {
            let trimmed = username.trim().to_string();
            if trimmed.is_empty() {
                errors.push("Username is required for Discogs sources.".to_string());
            }
            SourceConfig::Discogs {
                username: trimmed,
                list_type: *list_type,
            }
        }
        SourceConfig::Textfile { mode } => SourceConfig::Textfile { mode: *mode },
    };

    let normalized_content = if matches!(normalized_config, SourceConfig::Textfile { .. }) {
        let trimmed = songs_text.unwrap_or("").trim().to_string();
        if is_create && trimmed.is_empty() {
            errors.push("At least one song is required for Text File sources.".to_string());
        }
        Some(trimmed)
    } else {
        None
    };

    if !errors.is_empty() {
        return Err(SourceError::Validation(errors));
    }

    Ok((trimmed_name, normalized_config, normalized_content))
}

/// Persistence handle for the `sources` table inside [`AppDb`].
#[derive(Clone)]
pub(crate) struct SourceStore {
    db: Arc<AppDb>,
}

impl SourceStore {
    pub(crate) fn new(db: Arc<AppDb>) -> Self {
        Self { db }
    }

    /// List all non-deleted sources ordered to match `api_sources.py` (`metrics` left `None` for
    /// caller to fill).
    pub(crate) fn list_sources(&self) -> Result<Vec<SourceRecord>, SourceError> {
        let sql = format!(
            "SELECT {SOURCE_SELECT_COLUMNS}
             FROM sources
             WHERE deleted_at IS NULL
             ORDER BY type ASC, enabled DESC, name COLLATE NOCASE ASC, id ASC"
        );
        self.db.read(|conn| {
            let mut stmt = conn.prepare(&sql)?;
            let raw_rows = stmt
                .query_map([], RawSourceRow::from_row)?
                .collect::<Result<Vec<_>, _>>()?;
            raw_rows
                .into_iter()
                .map(RawSourceRow::into_record)
                .collect()
        })
    }

    /// Fetch one non-deleted source by primary key, returning `Ok(None)` when missing or deleted.
    pub(crate) fn get_source(&self, id: SourcePk) -> Result<Option<SourceRecord>, SourceError> {
        let sql = format!(
            "SELECT {SOURCE_SELECT_COLUMNS}
             FROM sources
             WHERE id = ?1 AND deleted_at IS NULL"
        );
        self.db.read(|conn| {
            let raw = conn
                .query_row(&sql, [id.get()], RawSourceRow::from_row)
                .optional()?;
            raw.map(RawSourceRow::into_record).transpose()
        })
    }

    /// Validate input, allocate a collision-free folder inside one write transaction, and insert
    /// a new row into `sources`.
    pub(crate) fn create_source(
        &self,
        input: &CreateSourceInput,
    ) -> Result<SourceRecord, SourceError> {
        let (name, config, content) = normalize_and_validate_config(
            &input.name,
            &input.config,
            input.songs_text.as_deref(),
            true,
        )?;
        let config_json = config.to_config_json()?;
        let source_type = config.source_type();
        let now = utc_now();

        self.db.transaction(|tx| {
            let (folder_name, folder_key) = allocate_unique_folder(tx, &name)?;
            tx.execute(
                "INSERT INTO sources
                    (type, name, folder_name, folder_key, config_json, content, enabled, date_added, date_updated)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, ?7, ?7)",
                params![
                    source_type.as_str(),
                    name.as_str(),
                    folder_name.as_str(),
                    folder_key.as_str(),
                    config_json.as_str(),
                    content.as_deref(),
                    now.as_str(),
                ],
            )?;
            let id = SourcePk::new(tx.last_insert_rowid())?;
            Ok(SourceRecord {
                id,
                source_type,
                name,
                folder_name,
                folder_key,
                enabled: true,
                config,
                songs_text: content,
                date_added: Some(now.clone()),
                date_updated: Some(now),
                metrics: None,
            })
        })
    }

    /// Validate and apply a partial update to an existing non-deleted source while leaving
    /// `folder_name` and `folder_key` unchanged.
    ///
    /// Returns `(updated_record, textfile_content_or_mode_changed)`.
    pub(crate) fn update_source(
        &self,
        id: SourcePk,
        input: &UpdateSourceInput,
    ) -> Result<(SourceRecord, bool), SourceError> {
        let select_sql = format!(
            "SELECT {SOURCE_SELECT_COLUMNS}
             FROM sources
             WHERE id = ?1 AND deleted_at IS NULL"
        );
        let now = utc_now();

        self.db.transaction(|tx| {
            let existing = tx
                .query_row(&select_sql, [id.get()], RawSourceRow::from_row)
                .optional()?
                .map(RawSourceRow::into_record)
                .transpose()?
                .ok_or(SourceError::NotFound(id))?;

            let candidate_name = input.name.as_deref().unwrap_or(existing.name.as_str());
            let new_enabled = input.enabled.unwrap_or(existing.enabled);

            let candidate_config = match &existing.config {
                SourceConfig::Youtube { playlist_url } => SourceConfig::Youtube {
                    playlist_url: input
                        .playlist_url
                        .clone()
                        .unwrap_or_else(|| playlist_url.clone()),
                },
                SourceConfig::Spotify { playlist_url } => SourceConfig::Spotify {
                    playlist_url: input
                        .playlist_url
                        .clone()
                        .unwrap_or_else(|| playlist_url.clone()),
                },
                SourceConfig::Discogs {
                    username,
                    list_type,
                } => SourceConfig::Discogs {
                    username: input.username.clone().unwrap_or_else(|| username.clone()),
                    list_type: input.list_type.unwrap_or(*list_type),
                },
                SourceConfig::Textfile { mode } => SourceConfig::Textfile {
                    mode: input.mode.unwrap_or(*mode),
                },
            };

            let existing_content = existing.songs_text.as_deref();
            let candidate_content = match existing.source_type {
                SourceType::Textfile => input.songs_text.as_deref().or(existing_content),
                SourceType::Youtube | SourceType::Spotify | SourceType::Discogs => None,
            };

            let (new_name, new_config, new_content) = normalize_and_validate_config(
                candidate_name,
                &candidate_config,
                candidate_content,
                false,
            )?;
            let config_json = new_config.to_config_json()?;

            let should_resync = existing.source_type == SourceType::Textfile
                && (new_config != existing.config
                    || (input.songs_text.is_some()
                        && new_content.as_deref() != existing.songs_text.as_deref()));

            let changed = tx.execute(
                "UPDATE sources
                 SET name = ?1,
                     enabled = ?2,
                     config_json = ?3,
                     content = ?4,
                     date_updated = ?5
                 WHERE id = ?6 AND deleted_at IS NULL",
                params![
                    new_name.as_str(),
                    i64::from(new_enabled),
                    config_json.as_str(),
                    new_content.as_deref(),
                    now.as_str(),
                    id.get(),
                ],
            )?;
            if changed == 0 {
                return Err(SourceError::NotFound(id));
            }

            let updated = SourceRecord {
                id: existing.id,
                source_type: existing.source_type,
                name: new_name,
                folder_name: existing.folder_name,
                folder_key: existing.folder_key,
                enabled: new_enabled,
                config: new_config,
                songs_text: new_content,
                date_added: existing.date_added,
                date_updated: Some(now),
                metrics: None,
            };

            Ok((updated, should_resync))
        })
    }

    /// Soft-delete a source (`SET deleted_at = ?, date_updated = ?`) so its `folder_key` stays
    /// reserved.
    pub(crate) fn soft_delete_source(&self, id: SourcePk) -> Result<(), SourceError> {
        let now = utc_now();
        self.db.transaction(|tx| {
            let changed = tx.execute(
                "UPDATE sources
                 SET deleted_at = ?1, date_updated = ?1
                 WHERE id = ?2 AND deleted_at IS NULL",
                params![now.as_str(), id.get()],
            )?;
            if changed == 0 {
                return Err(SourceError::NotFound(id));
            }
            Ok(())
        })
    }
}
