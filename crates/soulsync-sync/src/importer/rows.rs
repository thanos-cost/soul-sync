//! Rows stage: sources, songs, memberships, album files and run history.
//!
//! [`plan_rows`] turns the legacy rows into the engine rows with the status rules of
//! the Phase 6 cutover. It holds no app database lock: it
//! reads text files and checks staged files on disk. [`insert_rows_in_tx`] writes the planned rows
//! inside the importer's one row transaction and is the only code of this stage that writes.
//!
//! Every path a planned row holds is in the form Phase 5's own writes produce: a staged
//! `local_path` is a host path under the canonical staging folder, and a `delivered_path` is
//! relative to the dest root ([`ContainerPathRewrite::delivered_path`]).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use rusqlite::{params, Transaction};
use serde::Deserialize;

use super::error::ImportError;
use super::legacy::{
    LegacyAlbumFile, LegacyMembership, LegacyPipelineRun, LegacyRows, LegacySong, LegacySource,
};
use super::paths::ContainerPathRewrite;
use super::report::{ImportWarning, StatusRule};
use crate::pipeline::{HeadlineLevel, PipelineRunStatus};
use crate::songs::{AlbumFileStatus, SearchMode, SongId, SongStatus, SourcePk, SourceType};
use crate::sources::SourceConfig;

/// One engine `sources` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SourceRow {
    pub id: SourcePk,
    pub source_type: SourceType,
    pub name: String,
    pub folder_name: String,
    pub folder_key: String,
    /// Written by [`SourceConfig::to_config_json`]. A text file source keeps only its mode.
    pub config_json: String,
    /// The text file's contents for a text file source, empty when the file was missing, and
    /// `None` for every other source type.
    pub content: Option<String>,
    pub enabled: bool,
    pub date_added: String,
    pub date_updated: Option<String>,
    pub deleted_at: Option<String>,
}

/// Every engine row the import writes, planned before the row transaction.
///
/// Songs, memberships and album files reuse the legacy row types with the status rules applied
/// and every path in Phase 5's form. A song's `alt_source_count` and `search_attempts` are
/// never `None` here; `stall_active_secs` is written as 0.
#[derive(Debug, Default)]
pub(crate) struct RowsPlan {
    pub sources: Vec<SourceRow>,
    pub songs: Vec<LegacySong>,
    /// Without `delivered_file_id` and `delivered_size`, which the deliveries stage fills.
    pub memberships: Vec<LegacyMembership>,
    pub album_files: Vec<LegacyAlbumFile>,
    pub pipeline_runs: Vec<LegacyPipelineRun>,
    album_files_skipped: usize,
    status_changes: BTreeMap<StatusRule, usize>,
    warnings: Vec<ImportWarning>,
}

/// What a [`RowsPlan`] adds to the report.
#[derive(Debug, Default)]
pub(crate) struct RowCounts {
    pub sources: usize,
    pub songs: usize,
    pub memberships: usize,
    pub album_files: usize,
    /// Album files whose song row `songs.db` does not hold.
    pub album_files_skipped: usize,
    pub pipeline_runs: usize,
    pub status_changes: BTreeMap<StatusRule, usize>,
    pub warnings: Vec<ImportWarning>,
}

impl RowsPlan {
    pub(crate) fn counts(&self) -> RowCounts {
        RowCounts {
            sources: self.sources.len(),
            songs: self.songs.len(),
            memberships: self.memberships.len(),
            album_files: self.album_files.len(),
            album_files_skipped: self.album_files_skipped,
            pipeline_runs: self.pipeline_runs.len(),
            status_changes: self.status_changes.clone(),
            warnings: self.warnings.clone(),
        }
    }

    fn count(&mut self, rule: StatusRule) {
        *self.status_changes.entry(rule).or_insert(0) += 1;
    }
}

/// Plan every engine row from the legacy rows. Reads text files under the `data/` folder beside
/// `.env` and checks staged files under the downloads folder; writes nothing.
pub(crate) fn plan_rows(
    legacy: &LegacyRows,
    rewrite: &ContainerPathRewrite,
) -> Result<RowsPlan, ImportError> {
    let mut plan = RowsPlan::default();

    for source in &legacy.sources {
        let (row, warning) = plan_source(source, rewrite)?;
        plan.sources.push(row);
        plan.warnings.extend(warning);
    }

    let source_ids: HashSet<i64> = legacy
        .sources
        .iter()
        .map(|source| source.id.get())
        .collect();
    for membership in &legacy.memberships {
        if !source_ids.contains(&membership.source_pk) {
            return Err(ImportError::OrphanMembership {
                song_id: membership.song_id.as_str().to_string(),
                source_pk: membership.source_pk,
            });
        }
        let mut row = membership.clone();
        row.delivered_path = row
            .delivered_path
            .as_deref()
            .map(|path| rewrite.delivered_path(path));
        plan.memberships.push(row);
    }

    let mut album_files_by_song: HashMap<&SongId, Vec<&LegacyAlbumFile>> = HashMap::new();
    for file in &legacy.album_files {
        album_files_by_song
            .entry(&file.source_id)
            .or_default()
            .push(file);
    }

    // Songs whose album files a status rule deletes.
    let mut drop_album_files: HashSet<SongId> = HashSet::new();
    for song in &legacy.songs {
        let mut row = song.clone();
        row.local_path = rewrite_text(rewrite, row.local_path.as_deref());
        row.delivered_path = row
            .delivered_path
            .as_deref()
            .map(|path| rewrite.delivered_path(path));
        row.alt_source_count = Some(row.alt_source_count.unwrap_or(0));
        row.search_attempts = Some(row.search_attempts.unwrap_or(0));
        let album_files = album_files_by_song
            .get(&song.source_id)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let outcome = apply_status_rule(&mut row, album_files, rewrite);
        if let Some(rule) = outcome.rule {
            plan.count(rule);
        }
        if outcome.drop_album_files {
            drop_album_files.insert(song.source_id.clone());
        }
        plan.songs.push(row);
    }

    let song_ids: HashSet<&SongId> = legacy.songs.iter().map(|song| &song.source_id).collect();
    for file in &legacy.album_files {
        if !song_ids.contains(&file.source_id) {
            plan.album_files_skipped += 1;
            continue;
        }
        if drop_album_files.contains(&file.source_id) {
            continue;
        }
        let mut row = file.clone();
        row.local_path = rewrite_text(rewrite, row.local_path.as_deref());
        plan.album_files.push(row);
    }

    for run in &legacy.pipeline_runs {
        let mut row = run.clone();
        if row.status == PipelineRunStatus::Running {
            row.status = PipelineRunStatus::Interrupted;
            plan.count(StatusRule::RunningRunInterrupted);
        }
        row.headline_level = Some(row.headline_level.unwrap_or(HeadlineLevel::Info));
        plan.pipeline_runs.push(row);
    }

    Ok(plan)
}

/// The legacy text file source config: the file path besides the mode.
#[derive(Debug, Deserialize)]
struct LegacyTextFileConfig {
    #[serde(default)]
    path: Option<String>,
}

fn plan_source(
    source: &LegacySource,
    rewrite: &ContainerPathRewrite,
) -> Result<(SourceRow, Option<ImportWarning>), ImportError> {
    let unknown = |column: &'static str, value: &str| ImportError::UnknownLegacyValue {
        table: "sources",
        column,
        value: value.to_string(),
    };
    let config = SourceConfig::from_config_json(source.source_type, &source.config_json)
        .map_err(|_| unknown("config_json", &source.config_json))?;
    let config_json = config
        .to_config_json()
        .map_err(|_| unknown("config_json", &source.config_json))?;
    let folder_name = source
        .folder_name
        .clone()
        .ok_or_else(|| unknown("folder_name", "NULL"))?;
    let folder_key = source
        .folder_key
        .clone()
        .ok_or_else(|| unknown("folder_key", "NULL"))?;

    let (content, warning) = if source.source_type == SourceType::Textfile {
        let legacy: LegacyTextFileConfig = serde_json::from_str(&source.config_json)
            .map_err(|_| unknown("config_json", &source.config_json))?;
        let path = rewrite.rewrite(Path::new(legacy.path.as_deref().unwrap_or_default()));
        match fs::read_to_string(&path) {
            Ok(content) => (Some(content), None),
            // The legacy setup's text file adapter reads nothing on any read error, so every read
            // error imports empty contents with the same warning.
            Err(_) => (
                Some(String::new()),
                Some(ImportWarning::MissingTextFile {
                    source_pk: source.id,
                    path,
                }),
            ),
        }
    } else {
        (None, None)
    };

    Ok((
        SourceRow {
            id: source.id,
            source_type: source.source_type,
            name: source.name.clone(),
            folder_name,
            folder_key,
            config_json,
            content,
            enabled: source.enabled,
            date_added: source.date_added.clone(),
            date_updated: source.date_updated.clone(),
            deleted_at: source.deleted_at.clone(),
        },
        warning,
    ))
}

fn rewrite_text(rewrite: &ContainerPathRewrite, stored: Option<&str>) -> Option<String> {
    stored.map(|stored| {
        rewrite
            .rewrite(Path::new(stored))
            .to_string_lossy()
            .into_owned()
    })
}

/// What a status rule did to one song.
#[derive(Debug, Default)]
struct RuleOutcome {
    rule: Option<StatusRule>,
    drop_album_files: bool,
}

impl RuleOutcome {
    fn counted(rule: StatusRule) -> Self {
        Self {
            rule: Some(rule),
            drop_album_files: false,
        }
    }
}

/// Apply the import's status rules to `song`, whose `local_path` is already a host path.
/// `album_files` are the song's legacy album file rows, with container paths.
fn apply_status_rule(
    song: &mut LegacySong,
    album_files: &[&LegacyAlbumFile],
    rewrite: &ContainerPathRewrite,
) -> RuleOutcome {
    match song.status {
        // Rule 1: the new slskd starts with an empty transfer list.
        SongStatus::Queued | SongStatus::Downloading | SongStatus::Searching => {
            song.status = SongStatus::New;
            RuleOutcome {
                rule: Some(StatusRule::InFlightToNew),
                drop_album_files: true,
            }
        }
        // Rule 2.
        SongStatus::UpgradeQueued => {
            let staged = is_staged(song, album_files, rewrite);
            RuleOutcome::counted(restore_failed_upgrade(song, staged))
        }
        // Rules 3 and 4: the staged FLAC is the file at `local_path`.
        SongStatus::Upgraded => {
            if is_staged(song, album_files, rewrite) {
                RuleOutcome::counted(StatusRule::UpgradedKept)
            } else {
                RuleOutcome::counted(restore_failed_upgrade(song, false))
            }
        }
        // Rule 5.
        SongStatus::Downloaded => {
            if is_staged(song, album_files, rewrite) {
                RuleOutcome::counted(StatusRule::DownloadedKept)
            } else {
                song.status = SongStatus::New;
                song.local_path = None;
                RuleOutcome {
                    rule: Some(StatusRule::DownloadedToNew),
                    drop_album_files: true,
                }
            }
        }
        // Rule 6.
        SongStatus::New
        | SongStatus::Delivered
        | SongStatus::NotFound
        | SongStatus::NoMatch
        | SongStatus::Stalled
        | SongStatus::StalledWaiting
        | SongStatus::Removed => RuleOutcome::default(),
    }
}

/// `_restore_failed_upgrade_status` (`automator/poller.py:410-466`): back to `delivered` when the
/// song has `date_delivered`, else to `downloaded` when its staged file exists, else to `new`
/// (the legacy setup used `stalled` there). The `delivered` and `downloaded` branches
/// reset the upgrade fields as the Python does, plus `stall_active_secs`, which starts at 0 for
/// every imported song.
fn restore_failed_upgrade(song: &mut LegacySong, staged: bool) -> StatusRule {
    let rule = if song.date_delivered.is_some() {
        song.status = SongStatus::Delivered;
        StatusRule::UpgradeRestoredToDelivered
    } else if staged {
        song.status = SongStatus::Downloaded;
        StatusRule::UpgradeRestoredToDownloaded
    } else {
        song.status = SongStatus::New;
        return StatusRule::UpgradeRestoredToNew;
    };
    song.selected_format = Some("mp3".to_string());
    song.stall_check_bytes = None;
    song.stall_check_time = None;
    song.alt_source_count = Some(0);
    rule
}

/// Whether the song's staged download is still on disk. A track is staged when its `local_path`
/// is a file. An album is staged when its `local_path` exists and every `downloaded` album file's
/// `local_path` is a file.
fn is_staged(
    song: &LegacySong,
    album_files: &[&LegacyAlbumFile],
    rewrite: &ContainerPathRewrite,
) -> bool {
    let Some(local_path) = song.local_path.as_deref().map(PathBuf::from) else {
        return false;
    };
    match song.search_mode {
        SearchMode::Track => local_path.is_file(),
        SearchMode::Album => {
            local_path.exists()
                && album_files
                    .iter()
                    .filter(|file| file.status == AlbumFileStatus::Downloaded)
                    .all(|file| {
                        file.local_path
                            .as_deref()
                            .is_some_and(|stored| rewrite.rewrite(Path::new(stored)).is_file())
                    })
        }
    }
}

/// Insert the planned rows inside the importer's row transaction.
pub(crate) fn insert_rows_in_tx(tx: &Transaction<'_>, plan: &RowsPlan) -> Result<(), ImportError> {
    let mut insert_source = tx.prepare(
        "INSERT INTO sources (id, type, name, folder_name, folder_key, config_json, content,
                              enabled, date_added, date_updated, deleted_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
    )?;
    for source in &plan.sources {
        insert_source.execute(params![
            source.id.get(),
            source.source_type.as_str(),
            source.name,
            source.folder_name,
            source.folder_key,
            source.config_json,
            source.content,
            i64::from(source.enabled),
            source.date_added,
            source.date_updated,
            source.deleted_at,
        ])?;
    }

    let mut insert_song = tx.prepare(
        "INSERT INTO songs (source_id, source_type, search_mode, raw_title, artist, title, version,
                            status, date_added, date_downloaded, slsk_username, selected_filename,
                            selected_format, selected_bitrate, date_queued, local_path,
                            date_delivered, delivered_path, last_upgrade_check, stall_check_bytes,
                            stall_check_time, stall_active_secs, alt_source_count,
                            last_search_date, search_attempts, source_table_id, tracklist_json,
                            failed_peers_json)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18,
                 ?19, ?20, ?21, 0, ?22, ?23, ?24, ?25, ?26, ?27)",
    )?;
    for song in &plan.songs {
        insert_song.execute(params![
            song.source_id.as_str(),
            song.source_type.as_str(),
            song.search_mode.as_str(),
            song.raw_title,
            song.artist,
            song.title,
            song.version,
            song.status.as_str(),
            song.date_added,
            song.date_downloaded,
            song.slsk_username,
            song.selected_filename,
            song.selected_format,
            song.selected_bitrate,
            song.date_queued,
            song.local_path,
            song.date_delivered,
            song.delivered_path,
            song.last_upgrade_check,
            song.stall_check_bytes,
            song.stall_check_time,
            song.alt_source_count.unwrap_or(0),
            song.last_search_date,
            song.search_attempts.unwrap_or(0),
            song.source_table_id,
            song.tracklist_json,
            song.failed_peers_json,
        ])?;
    }

    let mut insert_membership = tx.prepare(
        "INSERT INTO source_songs (song_id, source_pk, status, date_added, delivered_path)
         VALUES (?1, ?2, ?3, ?4, ?5)",
    )?;
    for membership in &plan.memberships {
        insert_membership.execute(params![
            membership.song_id.as_str(),
            membership.source_pk,
            membership.status.as_str(),
            membership.date_added,
            membership.delivered_path,
        ])?;
    }

    let mut insert_album_file = tx.prepare(
        "INSERT INTO album_files (id, source_id, slsk_username, filename, size, extension, status,
                                  date_queued, date_downloaded, local_path)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
    )?;
    for file in &plan.album_files {
        insert_album_file.execute(params![
            file.id,
            file.source_id.as_str(),
            file.slsk_username,
            file.filename,
            file.size,
            file.extension,
            file.status.as_str(),
            file.date_queued,
            file.date_downloaded,
            file.local_path,
        ])?;
    }

    let mut insert_run = tx.prepare(
        "INSERT INTO pipeline_runs (id, run_number, started_at, finished_at, duration_secs,
                                    new_songs, downloads_queued, delivered, status, headline,
                                    headline_level)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
    )?;
    for run in &plan.pipeline_runs {
        insert_run.execute(params![
            run.id,
            run.run_number,
            run.started_at,
            run.finished_at,
            run.duration_secs,
            run.new_songs.unwrap_or(0),
            run.downloads_queued.unwrap_or(0),
            run.delivered.unwrap_or(0),
            run.status.as_str(),
            run.headline,
            run.headline_level.unwrap_or(HeadlineLevel::Info).as_str(),
        ])?;
    }
    Ok(())
}
