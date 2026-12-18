//! Downloads page payloads and poll cycle results.
//!
//! The serialized field names match `webapp/src/types/sync.ts` (`DownloadsResponse`,
//! `DownloadTransfer`, `StuckSong`) so the webapp's `TauriSyncApi` parses the built-in engine's payload
//! with the same shapes the HTTP adapter uses.

use serde::{Deserialize, Serialize};

/// Downloads page category of one transfer (`DownloadCategory` in `sync.ts`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DownloadCategory {
    Downloading,
    Queued,
    Completed,
    Failed,
    Unknown,
}

/// One slskd download as the Downloads page shows it (`DownloadTransfer` in `sync.ts`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DownloadRow {
    pub username: String,
    pub filename: String,
    pub basename: String,
    pub size: u64,
    pub size_display: String,
    pub transferred: u64,
    pub transferred_display: String,
    pub percent: f64,
    pub speed: f64,
    pub speed_display: String,
    pub state_raw: String,
    pub category: DownloadCategory,
    pub error: String,
    /// UTC as `YYYY-MM-DDTHH:MM:SSZ`.
    pub requested_at: String,
    /// UTC as `YYYY-MM-DDTHH:MM:SSZ`, or empty.
    pub ended_at: String,
    pub song_id: Option<String>,
    pub source_type: String,
    pub source_name: String,
    /// UTC as `YYYY-MM-DDTHH:MM:SSZ`, or empty.
    pub date_queued: String,
}

/// Per-category counts on the Downloads page.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DownloadCounts {
    pub downloading: u64,
    pub queued: u64,
    pub completed: u64,
    pub failed: u64,
    pub stuck: u64,
}

/// One "Needs Attention" row (`StuckSong` in `sync.ts`): a song in `queued`, `stalled`, or
/// `stalled_waiting`, or `downloaded` with no `local_path` and no `date_delivered`, that has no
/// active slskd transfer (`dashboard/routes/api_downloads.py:202-215`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttentionItem {
    pub song_id: String,
    pub artist: String,
    pub title: String,
    pub status: String,
    /// UTC as `YYYY-MM-DDTHH:MM:SSZ`, or empty.
    pub date_queued: String,
}

/// Payload of `get_downloads` (`DownloadsResponse` in `sync.ts`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DownloadsResponse {
    pub configured: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slskd_connected: Option<bool>,
    pub downloads: Vec<DownloadRow>,
    pub counts: DownloadCounts,
    pub db_stuck: Vec<AttentionItem>,
}

/// What one [`super::TransfersService::run_poll_cycle`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PollCycleOutcome {
    /// `false` when slskd was not logged in, so no stall counter advanced this tick.
    pub stall_counters_advanced: bool,
    /// Track transfers that reached `downloaded`.
    pub tracks_downloaded: u32,
    /// Upgrade transfers that reached `upgraded`.
    pub upgrades_downloaded: u32,
    /// Albums whose files all finished and reached `downloaded`.
    pub albums_downloaded: u32,
    /// Failed upgrades restored so the delivered MP3 stays the delivered file.
    pub upgrades_restored: u32,
    /// Songs that reached `stalled` or `stalled_waiting`.
    pub stalled: u32,
    /// Alternative peers enqueued for stalled or failed songs.
    pub alternatives_queued: u32,
    /// `local_path` values recovered for transfers that finished across a restart.
    pub local_paths_recovered: u32,
    /// Transfers SoulSync removed from slskd after recording their outcome.
    pub transfers_removed: u32,
    /// `true` when the cycle stopped early because its `CancelToken` fired.
    pub cancelled: bool,
}
