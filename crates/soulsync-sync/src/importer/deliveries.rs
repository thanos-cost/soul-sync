//! Deliveries stage: delivery records matched to file IDs through a scan.
//!
//! [`plan_deliveries`] scans the dest root and the share root with core's [`LibraryState`], so
//! `files` rows exist for every library file, then matches each delivered track and album audio
//! file to a live file ID and picks its delivered size by the size rules below. It holds no app
//! database lock across the scan. [`insert_delivery_records_in_tx`] writes the matches inside
//! the importer's one row transaction, after the rows stage.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use soulsync_core::app_db::AppDb;
use soulsync_core::events::IgnoringObserver;
use soulsync_core::library::LibraryState;
use unicode_normalization::UnicodeNormalization;

use super::error::ImportError;
use super::report::{DeliveryCounts, DeliveryKind, UnmatchedDelivery};
use super::rows::RowsPlan;
use super::PlanInputs;
use crate::songs::{MembershipStatus, SearchMode, SongId, SourcePk};

/// Every delivery record the import writes, planned before the row transaction.
#[derive(Debug, Default)]
pub(crate) struct DeliveriesPlan {
    tracks: Vec<TrackDeliveryRecord>,
    album_files: Vec<AlbumFileDeliveryRecord>,
    counts: DeliveryCounts,
    unmatched: Vec<UnmatchedDelivery>,
}

/// A delivered track membership matched to a live file.
#[derive(Debug)]
struct TrackDeliveryRecord {
    song_id: SongId,
    source_pk: i64,
    file_id: i64,
    /// `None` when the app database records a fill-empty write for the file.
    delivered_size: Option<i64>,
}

/// One live audio file of a delivered album membership.
#[derive(Debug)]
struct AlbumFileDeliveryRecord {
    song_id: SongId,
    source_pk: i64,
    file_id: i64,
    rel_in_album: String,
    delivered_size: Option<i64>,
}

/// What a [`DeliveriesPlan`] adds to the report.
#[derive(Debug, Default)]
pub(crate) struct DeliveryReport {
    pub counts: DeliveryCounts,
    pub unmatched: Vec<UnmatchedDelivery>,
}

impl DeliveriesPlan {
    /// Record a delivery of source `source_pk` with no live file at `path`, or with no recorded
    /// path at all. An album counts once, as one unmatched album membership.
    fn unmatched(
        &mut self,
        source_pk: i64,
        song_id: &SongId,
        kind: DeliveryKind,
        path: Option<PathBuf>,
    ) -> Result<(), ImportError> {
        let source_pk = SourcePk::new(source_pk).map_err(|_| ImportError::UnknownLegacyValue {
            table: "source_songs",
            column: "source_pk",
            value: source_pk.to_string(),
        })?;
        match kind {
            DeliveryKind::Track => self.counts.tracks_unmatched += 1,
            DeliveryKind::Album => self.counts.albums_unmatched += 1,
        }
        self.unmatched.push(UnmatchedDelivery {
            source_pk,
            song_id: song_id.clone(),
            kind,
            path: path.unwrap_or_default(),
        });
        Ok(())
    }

    /// The counts and the unmatched deliveries, ordered by source, then song.
    pub(crate) fn counts(&self) -> DeliveryReport {
        let mut unmatched = self.unmatched.clone();
        unmatched.sort_by(|a, b| (a.source_pk, &a.song_id).cmp(&(b.source_pk, &b.song_id)));
        DeliveryReport {
            counts: self.counts,
            unmatched,
        }
    }
}

/// Scan the library roots, then match each delivered membership in `rows` to a file ID.
pub(crate) fn plan_deliveries(
    inputs: &PlanInputs<'_>,
    rows: &RowsPlan,
) -> Result<DeliveriesPlan, ImportError> {
    scan_library_roots(inputs)?;

    let modes: HashMap<&SongId, (SearchMode, Option<&str>)> = rows
        .songs
        .iter()
        .map(|song| {
            (
                &song.source_id,
                (song.search_mode, song.delivered_path.as_deref()),
            )
        })
        .collect();

    let mut album_file_rows: HashMap<&SongId, Vec<AlbumFileRow>> = HashMap::new();
    for file in &rows.album_files {
        album_file_rows
            .entry(&file.source_id)
            .or_default()
            .push(AlbumFileRow {
                name: remote_file_name(&file.filename),
                size: file.size,
            });
    }

    let dest_dir = &inputs.env.dest_dir;
    let mut plan = DeliveriesPlan::default();
    inputs.db.read(|conn| {
        for membership in &rows.memberships {
            if membership.status != MembershipStatus::Delivered {
                continue;
            }
            let Some(&(mode, song_path)) = modes.get(&membership.song_id) else {
                continue;
            };
            let song_id = &membership.song_id;
            let path = membership
                .delivered_path
                .as_deref()
                .or(song_path)
                .map(|stored| delivered_host_path(dest_dir, stored));
            match mode {
                SearchMode::Track => {
                    match path
                        .as_deref()
                        .map(|path| live_file(conn, path))
                        .transpose()?
                        .flatten()
                    {
                        Some(file) => {
                            plan.tracks.push(TrackDeliveryRecord {
                                song_id: song_id.clone(),
                                source_pk: membership.source_pk,
                                file_id: file.file_id,
                                delivered_size: track_delivered_size(conn, &file)?,
                            });
                            plan.counts.tracks_matched += 1;
                        }
                        None => plan.unmatched(
                            membership.source_pk,
                            song_id,
                            DeliveryKind::Track,
                            path,
                        )?,
                    }
                }
                SearchMode::Album => {
                    // An album folder is strictly inside the dest root, so a bad path never
                    // takes files outside its album.
                    let files = match &path {
                        Some(folder) if folder.starts_with(dest_dir) && folder != dest_dir => {
                            live_files_under(conn, folder)?
                        }
                        _ => Vec::new(),
                    };
                    if files.is_empty() {
                        plan.unmatched(membership.source_pk, song_id, DeliveryKind::Album, path)?;
                        continue;
                    }
                    let rows_of_song = album_file_rows
                        .get(song_id)
                        .map(Vec::as_slice)
                        .unwrap_or_default();
                    for (rel_in_album, file) in files {
                        let delivered_size =
                            match unique_album_file_row_size(rows_of_song, &rel_in_album) {
                                Some(size) => Some(size),
                                None => track_delivered_size(conn, &file)?,
                            };
                        plan.album_files.push(AlbumFileDeliveryRecord {
                            song_id: song_id.clone(),
                            source_pk: membership.source_pk,
                            file_id: file.file_id,
                            rel_in_album,
                            delivered_size,
                        });
                        plan.counts.album_audio_files_matched += 1;
                    }
                    plan.counts.albums_matched += 1;
                }
            }
        }
        Ok::<_, ImportError>(())
    })?;
    Ok(plan)
}

/// One `album_files` row of an album song: the file name of its Soulseek path and its size.
#[derive(Debug)]
struct AlbumFileRow {
    name: String,
    size: i64,
}

/// The file name of a Soulseek path: the text after its last `\` or `/`, in NFC.
fn remote_file_name(remote: &str) -> String {
    remote
        .rsplit(['\\', '/'])
        .next()
        .unwrap_or(remote)
        .nfc()
        .collect()
}

/// Delivered size rule 1: the size of the one `album_files` row whose file name equals the album
/// file's name. `None` when no row or more than one row matches.
fn unique_album_file_row_size(rows_of_song: &[AlbumFileRow], rel_in_album: &str) -> Option<i64> {
    let name = remote_file_name(rel_in_album);
    let mut matches = rows_of_song.iter().filter(|file| file.name == name);
    match (matches.next(), matches.next()) {
        (Some(file), None) => Some(file.size),
        _ => None,
    }
}

/// Delivered size rules 3 and 4: the file's current size, or `None` when the app database records
/// a fill-empty write for it. A later analysis replaces `fill_empty_write` and keeps the written
/// values, so a non-empty `written_key` or `written_bpm` also counts as written.
fn track_delivered_size(conn: &Connection, file: &LiveFile) -> Result<Option<i64>, ImportError> {
    let written: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM analysis
                        WHERE file_id = ?1
                          AND (fill_empty_write = 'done'
                               OR COALESCE(written_key, '') <> ''
                               OR COALESCE(CAST(written_bpm AS TEXT), '') <> ''))",
        [file.file_id],
        |row| row.get(0),
    )?;
    Ok((!written).then_some(file.size_bytes))
}

/// Build core's [`LibraryState`] on the data folder with an observer that ignores changes and
/// rescan the dest root, then the share root, so every library file has a live `files` row and a
/// moved file keeps its file ID. The scan only reads library files.
///
/// Core's rescan logs a failed file identity reconcile and returns `Ok`, because the daily app
/// retries on the next scan. The importer runs once, so it checks that every file the scan found
/// has a live `files` row, and refuses with [`ImportError::Scan`] otherwise: every delivery would
/// otherwise import unmatched under a report that looks like a success.
fn scan_library_roots(inputs: &PlanInputs<'_>) -> Result<(), ImportError> {
    let dest = inputs.env.dest_dir.clone();
    let library = LibraryState::new(
        inputs.app_paths.data_dir.clone(),
        inputs.app_paths.cache_db_path(),
        Arc::clone(inputs.db),
        Arc::new(IgnoringObserver),
    )
    .map_err(|reason| ImportError::Scan {
        root: dest.clone(),
        reason,
    })?;
    let mut scanned = vec![("dest", dest)];
    if let Some(share) = inputs.roots.share_path() {
        scanned.push(("share", share.as_path().to_path_buf()));
    }
    for (root_key, root) in &scanned {
        library
            .rescan(Some(root_key))
            .map_err(|reason| ImportError::Scan {
                root: root.clone(),
                reason,
            })?;
    }

    let live = live_file_paths(inputs.db)?;
    for (root_key, root) in scanned {
        let scan_error = |reason: String| ImportError::Scan {
            root: root.clone(),
            reason,
        };
        let tracks = library.list_tracks(Some(root_key)).map_err(scan_error)?;
        let without_file_id = tracks
            .iter()
            .filter(|track| {
                library
                    .resolve_track_path(&track.id)
                    .and_then(|file| {
                        file.abs_path
                            .to_str()
                            .map(|path| path.nfc().collect::<String>())
                    })
                    .is_none_or(|path| !live.contains(&path))
            })
            .count();
        if without_file_id > 0 {
            return Err(scan_error(format!(
                "{without_file_id} of {} files the scan found have no file ID, so the file \
                 identity reconcile failed; see the log",
                tracks.len()
            )));
        }
    }
    Ok(())
}

/// The NFC absolute path of every live `files` row.
fn live_file_paths(db: &AppDb) -> Result<HashSet<String>, ImportError> {
    db.read(|conn| {
        let mut stmt = conn.prepare("SELECT abs_path FROM files WHERE vanished_at IS NULL")?;
        let paths = stmt
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<HashSet<String>>>()?;
        Ok::<_, ImportError>(paths)
    })
}

/// The host path of a planned delivered path: the rows stage made it relative to the dest root,
/// or kept a host path outside the dest root.
fn delivered_host_path(dest_dir: &Path, stored: &str) -> PathBuf {
    let stored = Path::new(stored);
    if stored.is_absolute() {
        stored.to_path_buf()
    } else {
        dest_dir.join(stored)
    }
}

/// A live `files` row.
#[derive(Debug)]
struct LiveFile {
    file_id: i64,
    /// NFC absolute POSIX path, as the scan stores it.
    abs_path: String,
    size_bytes: i64,
}

/// The live `files` row at `path`, or `None` when no live row holds it. `files` stores paths in
/// NFC, so the lookup normalizes `path` first.
fn live_file(conn: &Connection, path: &Path) -> Result<Option<LiveFile>, ImportError> {
    let Some(text) = path.to_str() else {
        return Ok(None);
    };
    let nfc: String = text.nfc().collect();
    Ok(conn
        .query_row(
            "SELECT file_id, abs_path, size_bytes FROM files
             WHERE abs_path = ?1 AND vanished_at IS NULL",
            [nfc],
            live_file_row,
        )
        .optional()?)
}

/// Every live `files` row strictly under the folder `folder`, with its path relative to the
/// folder in POSIX form, so disc subfolders such as `CD1/` stay in it. `files` holds only the
/// audio files a scan found, so `cover.jpg`, `.cue` and `.log` files are absent.
fn live_files_under(
    conn: &Connection,
    folder: &Path,
) -> Result<Vec<(String, LiveFile)>, ImportError> {
    let Some(text) = folder.to_str() else {
        return Ok(Vec::new());
    };
    let mut prefix: String = text.trim_end_matches('/').nfc().collect();
    prefix.push('/');
    // Every path that starts with `prefix` sorts at or after it and before `prefix` with its
    // last byte, '/', raised to '0'.
    let mut upper = prefix.clone();
    upper.pop();
    upper.push('0');
    let mut stmt = conn.prepare(
        "SELECT file_id, abs_path, size_bytes FROM files
         WHERE abs_path >= ?1 AND abs_path < ?2 AND vanished_at IS NULL
         ORDER BY abs_path",
    )?;
    let files = stmt
        .query_map(params![prefix, upper], live_file_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(files
        .into_iter()
        .filter_map(|file| {
            let rel = file.abs_path.strip_prefix(&prefix)?.to_string();
            Some((rel, file))
        })
        .collect())
}

fn live_file_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<LiveFile> {
    Ok(LiveFile {
        file_id: row.get(0)?,
        abs_path: row.get(1)?,
        size_bytes: row.get(2)?,
    })
}

/// Write the delivery records inside the importer's row transaction, after the rows.
pub(crate) fn insert_delivery_records_in_tx(
    tx: &Transaction<'_>,
    plan: &DeliveriesPlan,
) -> Result<(), ImportError> {
    let mut update_membership = tx.prepare(
        "UPDATE source_songs SET delivered_file_id = ?1, delivered_size = ?2
         WHERE song_id = ?3 AND source_pk = ?4",
    )?;
    for track in &plan.tracks {
        update_membership.execute(params![
            track.file_id,
            track.delivered_size,
            track.song_id.as_str(),
            track.source_pk,
        ])?;
    }
    let mut insert_album_file = tx.prepare(
        "INSERT INTO delivered_album_files (song_id, source_pk, file_id, rel_in_album, delivered_size)
         VALUES (?1, ?2, ?3, ?4, ?5)",
    )?;
    for file in &plan.album_files {
        insert_album_file.execute(params![
            file.song_id.as_str(),
            file.source_pk,
            file.file_id,
            file.rel_in_album,
            file.delivered_size,
        ])?;
    }
    Ok(())
}
