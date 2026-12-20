export type SourceType = "youtube" | "spotify" | "discogs" | "textfile";

export interface SourceConfig {
  playlist_url?: string;
  username?: string;
  list_type?: "collection" | "wantlist";
  mode?: "track" | "album";
  path?: string;
}

export interface SourceMetrics {
  total: number;
  delivered: number;
  pending: number;
  active?: number;
  failed: number;
}

export interface SourceItem {
  id: number;
  type: SourceType;
  name: string;
  folder_name?: string;
  enabled: boolean;
  config: SourceConfig;
  songs_text?: string;
  date_added?: string | null;
  date_updated?: string | null;
  metrics?: SourceMetrics;
}

export interface CreateSourcePayload {
  type: SourceType;
  name: string;
  playlist_url?: string;
  username?: string;
  list_type?: "collection" | "wantlist";
  mode?: "track" | "album";
  songs_text?: string;
}

export interface UpdateSourcePayload {
  name?: string;
  enabled?: boolean;
  playlist_url?: string;
  username?: string;
  list_type?: "collection" | "wantlist";
  mode?: "track" | "album";
  songs_text?: string;
}

export interface ProbeSourcePayload {
  type: SourceType;
  playlist_url?: string;
  username?: string;
  list_type?: "collection" | "wantlist";
}

export interface ProbeSourceResponse {
  name?: string;
  title?: string;
  track_count?: number;
  error?: string;
}

export interface SyncSourceResponse {
  source_id: number;
  fetched: number;
  added: number;
  total_memberships: number;
}

export interface SourceSong {
  song_id: string;
  rowid?: number;
  artist: string;
  title: string;
  status: string;
  membership_status?: string | null;
  source_type: SourceType | string;
  search_mode?: "track" | "album" | null;
  selected_format?: string | null;
  selected_bitrate?: number | null;
  delivered_path?: string | null;
  library_track_id?: string | null;
  library_playlist_id?: string | null;
  date_added?: string | null;
  date_queued?: string | null;
  date_downloaded?: string | null;
  date_delivered?: string | null;
  status_note?: SongStatusNote | null;
}

/**
 * Why an album row waits, decided by the sync engine. The page words it under the status badge.
 * `not_before` is RFC 3339 UTC.
 */
export type SongStatusNote =
  | {
      kind: "album_file_retry";
      failed_files: number;
      retry: number;
      retry_limit: number;
      not_before: string;
    }
  | {
      kind: "album_search";
      search_attempts: number;
      attempt_limit: number;
      failed_peers: number;
    };

export interface SourceSongsQuery {
  q?: string;
  status?: string;
  sort?: string;
  dir?: "asc" | "desc";
  page?: number;
  per_page?: number;
}

export interface SourceSongsResponse {
  source?: SourceItem;
  songs: SourceSong[];
  metrics: SourceMetrics;
  statuses: string[];
  page: number;
  per_page: number;
  total: number;
  total_pages: number;
}

export interface DiscogsTrack {
  position: string;
  title: string;
  duration: string;
}

export interface TracklistResponse {
  artist: string;
  tracks: DiscogsTrack[];
}

export interface SearchResultItem {
  username: string;
  filename: string;
  basename: string;
  folder: string;
  directory?: string;
  size: number;
  size_display: string;
  format: string;
  bitrate: number | null;
  tier: number;
  tier_label: string;
  upload_speed: number;
  speed_display: string;
  has_free_slot: boolean;
}

export interface SearchResponse {
  song?: Partial<SourceSong>;
  query?: string;
  results: SearchResultItem[];
  count: number;
}

export interface PeerFolderFile {
  filename: string;
  basename: string;
  size: number;
  size_display: string;
  extension: string;
}

export interface PeerFolderResponse {
  username?: string;
  directory?: string;
  files: PeerFolderFile[];
  count: number;
}

export type DownloadCategory = "downloading" | "queued" | "completed" | "failed" | "unknown";

export interface DownloadTransfer {
  username: string;
  filename: string;
  basename: string;
  size: number;
  size_display: string;
  transferred: number;
  transferred_display: string;
  percent: number;
  speed: number;
  speed_display: string;
  state_raw: string;
  category: DownloadCategory;
  error: string;
  requested_at: string;
  ended_at: string;
  song_id: string | null;
  source_type: string;
  source_name: string;
  date_queued: string;
}

export interface StuckSong {
  song_id: string;
  artist: string;
  title: string;
  status: string;
  date_queued: string;
}

export interface DownloadCounts {
  downloading: number;
  queued: number;
  completed: number;
  failed: number;
  stuck: number;
}

export interface DownloadsResponse {
  configured: boolean;
  slskd_connected?: boolean;
  downloads: DownloadTransfer[];
  counts: DownloadCounts;
  db_stuck: StuckSong[];
}

/**
 * Payload of the built-in engine's `downloads:progress` event: every slskd transfer and the
 * counts after one poll tick. It carries no Needs Attention rows.
 */
export interface DownloadsProgress {
  downloads: DownloadTransfer[];
  counts: DownloadCounts;
}

export const SYNC_DOMAINS = ["sources", "songs", "downloads", "activity", "settings"] as const;

export type SyncDomain = (typeof SYNC_DOMAINS)[number];

/** Payload of `sync:changed`. An empty `source_ids` means any source. */
export interface SyncChange {
  domains: SyncDomain[];
  source_ids: number[];
}

export interface PipelineRun {
  id: number;
  run_number: number;
  started_at: string;
  finished_at: string | null;
  duration_secs: number | null;
  new_songs: number;
  downloads_queued: number;
  delivered: number;
  status: string;
  headline: string | null;
  headline_level: string | null;
}

export interface ActivityResponse {
  runs: PipelineRun[];
  next_run_at: string | null;
  scheduled_time: string;
  pipeline_status: string;
  pipeline_stage: string;
  last_run: PipelineRun | null;
}

export interface SettingsData {
  scheduled_time: string;
  staging_dir: string;
  final_dir: string;
  share_dir: string;
}

export interface UpdateSettingsPayload {
  scheduled_time: string;
  staging_dir: string;
  final_dir: string;
  share_dir: string;
}

export interface UpdateSettingsResponse {
  ok: boolean;
  message?: string;
  restart_required?: boolean;
  settings?: SettingsData;
}
