export interface LibraryRoot {
  key: string;
  label: string;
  path?: string;
  available: boolean;
  playlist_count?: number;
  track_count?: number;
}

export interface PlaylistSummary {
  id: string;
  root_key: string;
  name: string;
  rel_path: string;
  track_count: number;
  total_duration_secs: number;
  total_size_bytes: number;
  lossless_count: number;
  lossless_pct: number;
  updated_at: string | null;
  artwork_track_ids: string[];
  formats?: Record<string, number>;
}

/** Whether a shown key or BPM came from the file's tag or from analysis. */
export type ValueSource = "tag" | "analysis";

export interface TrackKey {
  /** Camelot key, "1A" to "12B". */
  camelot: string;
  source: ValueSource;
}

export interface TrackBpm {
  /** Unrounded; shown rounded. */
  value: number;
  source: ValueSource;
}

/** "none" marks a library source with no analysis, such as the dashboard. Rust never sends it. */
export type AnalysisState = "none" | "not_needed" | "queued" | "done" | "failed" | "unsupported";

export interface Track {
  id: string;
  root_key: string;
  playlist_id: string;
  playlist_name?: string;
  rel_path: string;
  filename: string;
  title: string;
  artist: string;
  album: string;
  track_number: number | null;
  duration_secs: number;
  size_bytes: number;
  format: string;
  mime_type: string;
  bitrate: number | null;
  sample_rate: number | null;
  bit_depth: number | null;
  has_artwork: boolean;
  lossless: boolean;
  mtime_ns?: number;
  added_at?: string | null;
  key: TrackKey | null;
  bpm: TrackBpm | null;
  analysis: AnalysisState;
  /** Custom tag IDs. Empty outside the desktop app. */
  tag_ids: number[];
}

export interface PlaylistDetail {
  playlist: PlaylistSummary;
  tracks: Track[];
}

export type WaveformResponse =
  | { status: "ready"; peaks: number[] }
  | { status: "pending" }
  | { status: "unavailable" };

export interface RescanResult {
  playlists: number;
  tracks: number;
}

/** One folder of the folder tree. A library root's node has `rel_path` "" and `is_root` true. */
export interface FolderNode {
  id: string;
  root_key: string;
  parent_id: string | null;
  name: string;
  rel_path: string;
  /** Audio files directly inside the folder. */
  track_count: number;
  /** Audio files inside the folder and its subfolders. */
  total_track_count: number;
  is_root: boolean;
}

export type ChangeReason = "rescan" | "move" | "folder" | "tags" | "analysis" | "delete";

/** A track ID or folder ID that a change replaced, and the ID that replaced it. */
export interface IdChange {
  old_id: string;
  new_id: string;
}

/** A renamed folder and the ID changes of every folder and track inside it, itself included. */
export interface FolderRenameOutcome {
  folder: FolderNode;
  folder_ids: IdChange[];
  track_ids: IdChange[];
}

export type MoveFailureReason =
  | "name_taken"
  | "cross_volume"
  | "not_found"
  | "permission_denied"
  | "other";

/** A track that a move left where it was, and why. */
export interface MoveFailure {
  track_id: string;
  reason: MoveFailureReason;
  message: string;
}

/** The new IDs of moved tracks, and the tracks a move left behind. */
export interface MoveOutcome {
  moved: IdChange[];
  failed: MoveFailure[];
}

export interface LibraryChange {
  reason: ChangeReason;
  track_ids: IdChange[];
  folder_ids: IdChange[];
  /** Fresh records of the changed tracks. Empty for "rescan". */
  tracks: Track[];
}

/** How far analysis has come. `done` and `failed` count from when the backlog last started. */
export interface AnalysisProgress {
  /** Files still in the analysis backlog, including the ones being analyzed. */
  queued: number;
  done: number;
  failed: number;
  active: boolean;
}

/** The tracks the tag filter searches: "view" is the open playlist or library root, "library" is both library roots. */
export type TagFilterScope = "view" | "library";

/** A label the owner creates, kept only in the app database. */
export interface CustomTag {
  id: number;
  name: string;
  /** A hex colour from the tag palette, such as "#60A5FA". */
  colour: string;
  track_count: number;
}
