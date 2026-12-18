//! [`ImportReport`]: what one import run did, printed by `soulsync import`.

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;

use crate::songs::{SongId, SourcePk};

/// Whether the library roots migration ran during this import.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RootsMigrationState {
    /// The data folder's settings store already held library roots.
    AlreadyRan,
    /// The import ran the one-time library roots migration.
    RanNow,
}

/// One legacy status rule the import applies, as counted in [`ImportReport::status_changes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum StatusRule {
    /// `queued`, `downloading` or `searching` became `new`; its `album_files` rows were dropped.
    InFlightToNew,
    /// An interrupted upgrade with `date_delivered` set returned to `delivered`.
    UpgradeRestoredToDelivered,
    /// An interrupted upgrade without `date_delivered` became `downloaded`: its staged MP3 exists.
    UpgradeRestoredToDownloaded,
    /// An interrupted upgrade without `date_delivered` and without a staged MP3 became `new`.
    UpgradeRestoredToNew,
    /// `upgraded` stayed: its staged FLAC exists.
    UpgradedKept,
    /// `downloaded` stayed with its staged path rewritten: its staged file exists.
    DownloadedKept,
    /// `downloaded` became `new` with `local_path` cleared: its staged file is gone.
    DownloadedToNew,
    /// A leftover `running` pipeline run became `interrupted`.
    RunningRunInterrupted,
}

impl StatusRule {
    fn describe(self) -> &'static str {
        match self {
            Self::InFlightToNew => "queued, downloading or searching to new",
            Self::UpgradeRestoredToDelivered => "interrupted upgrade back to delivered",
            Self::UpgradeRestoredToDownloaded => "interrupted upgrade to downloaded",
            Self::UpgradeRestoredToNew => "interrupted upgrade to new",
            Self::UpgradedKept => "upgraded kept, staged FLAC present",
            Self::DownloadedKept => "downloaded kept, staged file present",
            Self::DownloadedToNew => "downloaded to new, staged file gone",
            Self::RunningRunInterrupted => "running pipeline run to interrupted",
        }
    }
}

/// A finding that did not stop the import.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImportWarning {
    /// A text file source's file was missing, so its contents imported empty.
    MissingTextFile { source_pk: SourcePk, path: PathBuf },
}

impl fmt::Display for ImportWarning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingTextFile { source_pk, path } => write!(
                f,
                "text file of source {} is missing at {}; its contents imported empty",
                source_pk.get(),
                path.display()
            ),
        }
    }
}

/// Whether an unmatched delivery was a track or an album with no live audio file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryKind {
    Track,
    Album,
}

/// A delivery the scan could not match to a file ID. Its membership stays `delivered` with no
/// file ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnmatchedDelivery {
    /// The source of the membership.
    pub source_pk: SourcePk,
    pub song_id: SongId,
    pub kind: DeliveryKind,
    /// The host path the legacy setup recorded, after the container path rewrite.
    pub path: PathBuf,
}

/// Delivered memberships matched to a live file and unmatched. Tracks and albums both count
/// delivered memberships, the unit `songs.db` holds, so the sum of each pair equals the count of
/// delivered `source_songs` rows of that search mode.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeliveryCounts {
    /// Delivered track memberships matched to a live file.
    pub tracks_matched: usize,
    /// Delivered track memberships with no live file.
    pub tracks_unmatched: usize,
    /// Delivered album memberships with at least one live audio file.
    pub albums_matched: usize,
    /// Delivered album memberships with no live audio file.
    pub albums_unmatched: usize,
    /// Live audio files of the matched albums, one delivery record each.
    pub album_audio_files_matched: usize,
}

/// Which secret store keys the import set. It holds no value.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SecretKeysSet {
    pub slsk_username: bool,
    pub slsk_password: bool,
    pub slskd_api_key: bool,
    pub anthropic_api_key: bool,
    pub discogs_token: bool,
    pub spotify_client_id: bool,
    pub spotify_client_secret: bool,
    pub spotify_refresh_token: bool,
}

/// Which engine settings the import set.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EngineSettingsSet {
    /// `engine.download_dir`, from `DOWNLOAD_DIR`.
    pub download_dir: bool,
    /// `engine.scheduled_time`, from `songs.db`'s `scheduled_time`.
    pub scheduled_time: bool,
    /// `engine.built_in_engine`, set to true after the row transaction committed.
    pub built_in_engine: bool,
}

/// What one [`super::run_import`] did. It holds no secret value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportReport {
    pub roots_migration: RootsMigrationState,
    pub sources: usize,
    pub songs: usize,
    pub memberships: usize,
    pub album_files: usize,
    /// `album_files` rows whose song row `songs.db` does not hold, left out of the import.
    pub album_files_skipped: usize,
    pub pipeline_runs: usize,
    pub deliveries: DeliveryCounts,
    /// Songs and runs whose status changed, by rule. Rules that changed nothing are absent.
    pub status_changes: BTreeMap<StatusRule, usize>,
    pub warnings: Vec<ImportWarning>,
    /// Ordered by source, then song.
    pub unmatched_deliveries: Vec<UnmatchedDelivery>,
    pub secrets_set: SecretKeysSet,
    pub engine_settings_set: EngineSettingsSet,
}

fn set_or_not(set: bool) -> &'static str {
    if set {
        "set"
    } else {
        "not set"
    }
}

impl fmt::Display for ImportReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "SoulSync import report")?;
        let migration = match self.roots_migration {
            RootsMigrationState::AlreadyRan => "already ran",
            RootsMigrationState::RanNow => "ran now",
        };
        writeln!(f, "library roots migration: {migration}")?;
        writeln!(f, "sources: {}", self.sources)?;
        writeln!(f, "songs: {}", self.songs)?;
        writeln!(f, "memberships: {}", self.memberships)?;
        writeln!(f, "album files: {}", self.album_files)?;
        writeln!(f, "album files skipped: {}", self.album_files_skipped)?;
        writeln!(f, "pipeline runs: {}", self.pipeline_runs)?;
        let d = &self.deliveries;
        writeln!(
            f,
            "track deliveries: {} matched, {} unmatched",
            d.tracks_matched, d.tracks_unmatched
        )?;
        writeln!(
            f,
            "album deliveries: {} matched, {} unmatched",
            d.albums_matched, d.albums_unmatched
        )?;
        writeln!(
            f,
            "album audio files matched: {}",
            d.album_audio_files_matched
        )?;
        if self.status_changes.is_empty() {
            writeln!(f, "status changes: none")?;
        } else {
            writeln!(f, "status changes:")?;
            for (rule, count) in &self.status_changes {
                writeln!(f, "  {}: {count}", rule.describe())?;
            }
        }
        if self.unmatched_deliveries.is_empty() {
            writeln!(f, "unmatched deliveries: none")?;
        } else {
            writeln!(f, "unmatched deliveries by source:")?;
            let mut source = None;
            for unmatched in &self.unmatched_deliveries {
                if source != Some(unmatched.source_pk) {
                    source = Some(unmatched.source_pk);
                    writeln!(f, "  source {}:", unmatched.source_pk.get())?;
                }
                let kind = match unmatched.kind {
                    DeliveryKind::Track => "track",
                    DeliveryKind::Album => "album",
                };
                writeln!(
                    f,
                    "    {} ({kind}): {}",
                    unmatched.song_id,
                    unmatched.path.display()
                )?;
            }
        }
        if self.warnings.is_empty() {
            writeln!(f, "warnings: none")?;
        } else {
            writeln!(f, "warnings:")?;
            for warning in &self.warnings {
                writeln!(f, "  {warning}")?;
            }
        }
        let s = &self.secrets_set;
        writeln!(f, "secrets:")?;
        for (key, set) in [
            ("slsk_username", s.slsk_username),
            ("slsk_password", s.slsk_password),
            ("slskd_api_key", s.slskd_api_key),
            ("anthropic_api_key", s.anthropic_api_key),
            ("discogs_token", s.discogs_token),
            ("spotify_client_id", s.spotify_client_id),
            ("spotify_client_secret", s.spotify_client_secret),
            ("spotify_refresh_token", s.spotify_refresh_token),
        ] {
            writeln!(f, "  {key}: {}", set_or_not(set))?;
        }
        let e = &self.engine_settings_set;
        writeln!(f, "engine settings:")?;
        writeln!(f, "  engine.download_dir: {}", set_or_not(e.download_dir))?;
        writeln!(
            f,
            "  engine.scheduled_time: {}",
            set_or_not(e.scheduled_time)
        )?;
        write!(
            f,
            "  engine.built_in_engine: {}",
            if e.built_in_engine {
                "turned on"
            } else {
                "not changed"
            }
        )
    }
}
