use std::collections::HashSet;
use std::sync::Arc;

use crate::events::{SyncChange, SyncDomain, SyncEventObserver};
use crate::slskd::{DownloadTransfer, PeerUsername, RemotePath, Slskd};
use crate::songs::{SongError, SongId, SongLifecycle, SongRecord};
use crate::staging::StagingIndex;

use super::poll::{delete_partials, recorded_sizes};
use super::view::downloads_view;
use super::{DownloadsResponse, TransferError};

/// Everything [`DownloadsService`] depends on.
#[derive(Clone)]
pub struct DownloadsDeps {
    pub slskd: Arc<dyn Slskd>,
    pub lifecycle: SongLifecycle,
    pub staging: StagingIndex,
    pub events: Arc<dyn SyncEventObserver>,
}

/// The Downloads page on the built-in engine: live transfers, Needs Attention rows, Retry, and
/// Remove. The shell exposes it as the `get_downloads`, `retry_download`, and
/// `delete_download` commands.
#[derive(Clone)]
pub struct DownloadsService {
    deps: Arc<DownloadsDeps>,
}

impl DownloadsService {
    pub fn new(deps: DownloadsDeps) -> Self {
        Self {
            deps: Arc::new(deps),
        }
    }

    /// Fetch slskd's downloads first, then read songs, and cross-reference them
    /// (`dashboard/routes/api_downloads.py:202-215`). When slskd is unreachable the response
    /// says so with `slskd_connected: Some(false)` and still lists Needs Attention rows.
    pub async fn get_downloads(&self) -> Result<DownloadsResponse, TransferError> {
        let transfers = match self.deps.slskd.get_downloads(false).await {
            Ok(transfers) => Some(transfers),
            Err(err) => {
                tracing::info!(cause = %err, "slskd unavailable while loading downloads");
                None
            }
        };
        downloads_view(self.deps.lifecycle.store(), transfers.as_deref())
    }

    /// Cancel and remove the song's transfer on slskd (best effort), then reset it through
    /// `SongLifecycle::retry_song`, which keeps its delivery records.
    ///
    /// Returns [`TransferError::Song`] with `SongError::NotFound` for an unknown song.
    pub async fn retry_download(&self, song_id: &SongId) -> Result<(), TransferError> {
        let song = self.song(song_id)?;
        self.cancel_transfers(&song).await;
        self.deps.lifecycle.retry_song(song_id)?;
        tracing::info!(song_id = %song_id, "download retry requested");
        self.emit_change().await;
        Ok(())
    }

    /// Cancel and remove the song's transfer on slskd, mark it removed through
    /// `SongLifecycle::mark_removed`, and delete the partial files of its unfinished transfers.
    ///
    /// The slskd cancel is best effort. The staging delete rule (`crate::staging`) decides
    /// which files go, after the status change commits: a partial file in `incomplete/` whose
    /// transfer slskd listed as not completed, unless another kept song names the same remote
    /// file. A finished download stays in staging. Returns [`TransferError::Song`] for an unknown
    /// song or a refused transition.
    pub async fn delete_download(&self, song_id: &SongId) -> Result<(), TransferError> {
        let song = self.song(song_id)?;
        // What the engine recorded for each transfer, read before the removal changes it.
        let files = self.deps.lifecycle.store().get_album_files(song_id)?;
        let recorded = recorded_sizes(&song, &files);
        let rows = self.cancel_transfers(&song).await;
        self.deps.lifecycle.mark_removed(song_id, true)?;
        tracing::info!(song_id = %song_id, "download removed");
        delete_partials(
            &self.deps.staging,
            self.deps.lifecycle.store(),
            &song,
            &recorded,
            &rows,
        )?;
        self.emit_change().await;
        Ok(())
    }

    fn song(&self, song_id: &SongId) -> Result<SongRecord, TransferError> {
        self.deps
            .lifecycle
            .store()
            .get_song(song_id)?
            .ok_or_else(|| TransferError::Song(SongError::NotFound(song_id.clone())))
    }

    /// The `(peer, remote path)` of the song's track transfer and of each album file.
    fn transfer_keys(
        &self,
        song: &SongRecord,
    ) -> Result<Vec<(PeerUsername, RemotePath)>, TransferError> {
        let mut keys = Vec::new();
        if let (Some(username), Some(filename)) = (&song.slsk_username, &song.selected_filename) {
            keys.push((username.clone(), filename.clone()));
        }
        for file in self
            .deps
            .lifecycle
            .store()
            .get_album_files(&song.source_id)?
        {
            keys.push((file.slsk_username, file.filename));
        }
        Ok(keys)
    }

    /// Cancel and remove the song's listed transfers. Returns the rows as slskd listed them
    /// before the cancel, the record the staging delete rule reads; none when slskd is
    /// unreachable.
    async fn cancel_transfers(&self, song: &SongRecord) -> Vec<DownloadTransfer> {
        let keys: HashSet<(PeerUsername, RemotePath)> = match self.transfer_keys(song) {
            Ok(keys) => keys.into_iter().collect(),
            Err(err) => {
                tracing::warn!(song_id = %song.source_id, cause = %err, "could not read the song's transfers");
                return Vec::new();
            }
        };
        if keys.is_empty() {
            return Vec::new();
        }
        let transfers = match self.deps.slskd.get_downloads(false).await {
            Ok(transfers) => transfers,
            Err(err) => {
                tracing::warn!(song_id = %song.source_id, cause = %err, "could not cancel the song's transfer on slskd");
                return Vec::new();
            }
        };
        let mut listed = Vec::new();
        for row in transfers {
            if row.removed || !keys.contains(&(row.username.clone(), row.filename.clone())) {
                continue;
            }
            if let Err(err) = self
                .deps
                .slskd
                .remove_download(&row.username, &row.id, true)
                .await
            {
                tracing::warn!(song_id = %song.source_id, cause = %err, "could not cancel the song's transfer on slskd");
            }
            listed.push(row);
        }
        listed
    }

    async fn emit_change(&self) {
        let change = SyncChange::new([SyncDomain::Downloads, SyncDomain::Songs]);
        if let Err(err) = self.deps.events.sync_changed(change).await {
            tracing::warn!(cause = %err, "could not emit sync:changed");
        }
    }
}
