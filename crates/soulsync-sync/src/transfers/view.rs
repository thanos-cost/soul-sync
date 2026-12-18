//! The Downloads page view of one slskd snapshot, shared by `DownloadsService::get_downloads` and
//! the `downloads:progress` event of each poll cycle, ported from
//! `dashboard/routes/api_downloads.py`.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, NaiveDateTime, SecondsFormat, Utc};

use crate::search_strategy::get_basename;
use crate::slskd::{classify_transfer_state, DownloadTransfer, TransferCategory};
use crate::songs::{SongRecord, SongStatus, SongStore};

use super::{
    AttentionItem, DownloadCategory, DownloadCounts, DownloadRow, DownloadsResponse, TransferError,
};

/// Song statuses whose transfers the Downloads page attributes to a song
/// (`api_downloads.py`, `active_song_rows`).
const ATTRIBUTED_STATUSES: [SongStatus; 9] = [
    SongStatus::Queued,
    SongStatus::Downloading,
    SongStatus::Downloaded,
    SongStatus::Stalled,
    SongStatus::StalledWaiting,
    SongStatus::UpgradeQueued,
    SongStatus::Searching,
    SongStatus::NotFound,
    SongStatus::NoMatch,
];

/// Build the Downloads page payload. `transfers` is `None` when slskd could not be read; Needs
/// Attention rows are still listed then.
pub(super) fn downloads_view(
    store: &SongStore,
    transfers: Option<&[DownloadTransfer]>,
) -> Result<DownloadsResponse, TransferError> {
    let mut rows: Vec<DownloadRow> = transfers
        .unwrap_or_default()
        .iter()
        .map(flatten_transfer)
        .collect();
    rows.sort_by(|a, b| {
        category_order(a.category)
            .cmp(&category_order(b.category))
            .then_with(|| a.requested_at.cmp(&b.requested_at))
    });

    attribute_rows(store, &mut rows)?;

    let mut counts = DownloadCounts::default();
    for row in &rows {
        match row.category {
            DownloadCategory::Downloading => counts.downloading += 1,
            DownloadCategory::Queued => counts.queued += 1,
            DownloadCategory::Completed => counts.completed += 1,
            DownloadCategory::Failed => counts.failed += 1,
            DownloadCategory::Unknown => {}
        }
    }

    // `api_downloads.py:202-215`: Needs Attention skips songs whose selected file is in slskd's
    // transfer list.
    let transfer_filenames: HashSet<&str> = rows
        .iter()
        .filter(|row| !row.filename.is_empty())
        .map(|row| row.filename.as_str())
        .collect();
    let db_stuck: Vec<AttentionItem> = store
        .get_attention_songs()?
        .into_iter()
        .filter(|song| {
            song.selected_filename
                .as_ref()
                .is_none_or(|selected| !transfer_filenames.contains(selected.as_str()))
        })
        .map(|song| AttentionItem {
            date_queued: utc_time(song.date_queued.as_deref().unwrap_or_default()),
            song_id: song.source_id.as_str().to_string(),
            artist: song.artist,
            title: song.title,
            status: song.status.as_str().to_string(),
        })
        .collect();
    counts.stuck = db_stuck.len() as u64;

    Ok(DownloadsResponse {
        configured: true,
        slskd_connected: Some(transfers.is_some()),
        downloads: rows,
        counts,
        db_stuck,
    })
}

/// `_flatten_downloads` for one transfer.
fn flatten_transfer(transfer: &DownloadTransfer) -> DownloadRow {
    let filename = transfer.filename.as_str().to_string();
    let speed = transfer.average_speed;
    DownloadRow {
        username: transfer.username.as_str().to_string(),
        basename: get_basename(&filename).to_string(),
        filename,
        size: transfer.size,
        size_display: format_size(transfer.size as f64),
        transferred: transfer.bytes_transferred,
        transferred_display: format_size(transfer.bytes_transferred as f64),
        percent: (transfer.percent_complete * 10.0).round() / 10.0,
        speed,
        speed_display: if speed > 0.0 {
            format!("{}/s", format_size(speed))
        } else {
            String::new()
        },
        state_raw: transfer.state.clone(),
        category: map_category(classify_transfer_state(&transfer.state)),
        error: transfer.exception.clone().unwrap_or_default(),
        requested_at: utc_time(&transfer.requested_at),
        ended_at: utc_time(transfer.ended_at.as_deref().unwrap_or_default()),
        song_id: None,
        source_type: String::new(),
        source_name: String::new(),
        date_queued: String::new(),
    }
}

/// Fill `song_id`, `source_type`, `source_name`, and `date_queued` from the song whose selected
/// file (exact, then basename) or album file (basename) matches the transfer.
fn attribute_rows(store: &SongStore, rows: &mut [DownloadRow]) -> Result<(), TransferError> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut songs: Vec<SongRecord> = Vec::new();
    for status in ATTRIBUTED_STATUSES {
        songs.extend(store.get_songs_by_status(status)?);
    }
    let mut exact: HashMap<String, usize> = HashMap::new();
    let mut by_basename: HashMap<String, usize> = HashMap::new();
    for (index, song) in songs.iter().enumerate() {
        if let Some(selected) = &song.selected_filename {
            exact.insert(selected.as_str().to_string(), index);
            by_basename.insert(get_basename(selected.as_str()).to_string(), index);
        }
    }
    let mut album_basenames: HashMap<String, usize> = HashMap::new();
    for (index, song) in songs.iter().enumerate() {
        if song.status != SongStatus::Downloading {
            continue;
        }
        for file in store.get_album_files(&song.source_id)? {
            album_basenames.insert(get_basename(file.filename.as_str()).to_string(), index);
        }
    }

    let mut source_names: HashMap<usize, String> = HashMap::new();
    for row in rows.iter_mut() {
        let found = exact
            .get(&row.filename)
            .or_else(|| by_basename.get(&row.basename))
            .or_else(|| album_basenames.get(&row.basename))
            .copied();
        let Some(index) = found else {
            continue;
        };
        let song = &songs[index];
        row.song_id = Some(song.source_id.as_str().to_string());
        row.source_type = song.source_type.as_str().to_string();
        row.date_queued = utc_time(song.date_queued.as_deref().unwrap_or_default());
        let name = match source_names.get(&index) {
            Some(name) => name.clone(),
            None => {
                let name = source_name(store, song)?;
                source_names.insert(index, name.clone());
                name
            }
        };
        row.source_name = name;
    }
    Ok(())
}

/// The name of the source the song came from, when that source is still active.
fn source_name(store: &SongStore, song: &SongRecord) -> Result<String, TransferError> {
    let memberships = store.get_active_memberships(&song.source_id)?;
    let named = song
        .source_table_id
        .and_then(|pk| memberships.iter().find(|m| m.source_pk == pk))
        .or_else(|| memberships.first());
    Ok(named.map(|m| m.source_name.clone()).unwrap_or_default())
}

fn map_category(category: TransferCategory) -> DownloadCategory {
    match category {
        TransferCategory::Active => DownloadCategory::Downloading,
        TransferCategory::Queued => DownloadCategory::Queued,
        TransferCategory::Completed => DownloadCategory::Completed,
        TransferCategory::Failed => DownloadCategory::Failed,
        TransferCategory::Unknown => DownloadCategory::Unknown,
    }
}

/// `_CATEGORY_ORDER` in `api_downloads.py`.
fn category_order(category: DownloadCategory) -> u8 {
    match category {
        DownloadCategory::Downloading => 0,
        DownloadCategory::Queued => 1,
        DownloadCategory::Completed => 2,
        DownloadCategory::Failed => 3,
        DownloadCategory::Unknown => 4,
    }
}

/// A time as `YYYY-MM-DDTHH:MM:SSZ` in UTC, so the webview can show it in the local zone.
/// `api_downloads.py` cuts the zone off with `str(value)[:19]`. A time with no offset is UTC:
/// slskd stores `requestedAt` in UTC without a `Z`. Empty stays
/// empty, and text that is not a time passes through unchanged.
fn utc_time(raw: &str) -> String {
    if let Ok(at) = DateTime::parse_from_rfc3339(raw) {
        return format_utc(at.with_timezone(&Utc));
    }
    ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"]
        .iter()
        .find_map(|format| NaiveDateTime::parse_from_str(raw, format).ok())
        .map_or_else(|| raw.to_string(), |naive| format_utc(naive.and_utc()))
}

fn format_utc(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// `dashboard/services.py::format_size`.
fn format_size(bytes: f64) -> String {
    let value = if bytes.is_finite() {
        bytes.max(0.0)
    } else {
        0.0
    };
    if value >= 1_000_000_000.0 {
        format!("{:.1} GB", value / 1_000_000_000.0)
    } else if value >= 1_000_000.0 {
        format!("{:.1} MB", value / 1_000_000.0)
    } else if value >= 1_000.0 {
        format!("{:.0} KB", value / 1_000.0)
    } else {
        format!("{} B", value.trunc() as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::utc_time;

    #[test]
    fn utc_time_converts_offsets_and_keeps_text_that_is_not_a_time() {
        assert_eq!(
            utc_time("2026-12-07T14:30:00+02:00"),
            "2026-12-07T12:30:00Z"
        );
        assert_eq!(
            utc_time("2026-12-07T12:30:00.1234567"),
            "2026-12-07T12:30:00Z"
        );
        assert_eq!(utc_time("2026-12-07 12:30:00"), "2026-12-07T12:30:00Z");
        assert_eq!(utc_time(""), "");
        assert_eq!(utc_time("soon"), "soon");
    }
}
