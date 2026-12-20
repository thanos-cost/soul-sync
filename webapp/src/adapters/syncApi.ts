import type {
  ActivityResponse,
  CreateSourcePayload,
  DownloadsResponse,
  PeerFolderResponse,
  PipelineRun,
  ProbeSourcePayload,
  ProbeSourceResponse,
  SearchResponse,
  SearchResultItem,
  SettingsData,
  SongStatusNote,
  SourceItem,
  SourceSongsQuery,
  SourceSongsResponse,
  StuckSong,
  SyncSourceResponse,
  TracklistResponse,
  UpdateSettingsPayload,
  UpdateSettingsResponse,
  UpdateSourcePayload,
} from "../types/sync";
import {
  asRecord,
  parseDownloadCounts,
  parseDownloadTransfer,
  parseOneOf,
  parseOptionalString,
  parseRequiredArray,
  parseRequiredBoolean,
  parseRequiredNumber,
  parseRequiredString,
} from "./desktopShell";
import { invokeWrapped, tauriInvoke, type TauriInvokeFn } from "./runtime";

/**
 * Frontend seam to the built-in sync engine. `TauriSyncApi` is its one adapter, and pages read
 * `getAdapters().syncApi`. Engine failures reject with `ApiRequestError`.
 */
export interface SyncApi {
  listSources(): Promise<SourceItem[]>;
  createSource(payload: CreateSourcePayload): Promise<SourceItem>;
  updateSource(id: number, payload: UpdateSourcePayload): Promise<SourceItem>;
  deleteSource(id: number): Promise<{ ok: boolean }>;
  probeSource(payload: ProbeSourcePayload): Promise<ProbeSourceResponse>;
  syncSource(id: number): Promise<SyncSourceResponse>;
  getSourceSongs(id: number, query?: SourceSongsQuery): Promise<SourceSongsResponse>;
  getTracklist(songId: string): Promise<TracklistResponse>;
  searchSong(songId: string, query?: string): Promise<SearchResponse>;
  enqueueSearchResult(
    songId: string,
    payload: { username: string; filename: string; size: number }
  ): Promise<{ ok: boolean; message?: string }>;
  browsePeerFolder(
    songId: string,
    username: string,
    directory: string
  ): Promise<PeerFolderResponse>;
  enqueuePeerFolder(
    songId: string,
    payload: { username: string; files: Array<{ filename: string; size: number }> }
  ): Promise<{ ok: boolean; count?: number; message?: string }>;
  getDownloads(): Promise<DownloadsResponse>;
  retryDownload(songId: string): Promise<{ ok: boolean; message?: string }>;
  deleteDownload(songId: string): Promise<{ ok: boolean; message?: string }>;
  getActivity(): Promise<ActivityResponse>;
  triggerPipeline(): Promise<{ ok: boolean; message?: string }>;
  triggerDelivery(): Promise<{ ok: boolean; message?: string }>;
  getSettings(): Promise<SettingsData>;
  updateSettings(payload: UpdateSettingsPayload): Promise<UpdateSettingsResponse>;
}

export class ApiRequestError extends Error {
  readonly status: number;
  readonly details?: unknown;
  constructor(status: number, message: string, details?: unknown) {
    super(message);
    this.name = "ApiRequestError";
    this.status = status;
    this.details = details;
  }
}

function normalizeSourceItem(raw: Record<string, unknown>): SourceItem {
  let config = (raw.config ?? {}) as Record<string, unknown>;
  if ((!raw.config || typeof raw.config !== "object") && typeof raw.config_json === "string") {
    try {
      config = JSON.parse(raw.config_json) as Record<string, unknown>;
    } catch {
      config = {};
    }
  }
  const metricsRaw = raw.metrics as Record<string, unknown> | undefined;
  return {
    id: Number(raw.id),
    type: String(raw.type) as SourceItem["type"],
    name: String(raw.name ?? ""),
    folder_name: raw.folder_name ? String(raw.folder_name) : undefined,
    enabled: Boolean(raw.enabled),
    config: {
      playlist_url: config.playlist_url ? String(config.playlist_url) : undefined,
      username: config.username ? String(config.username) : undefined,
      list_type: config.list_type as "collection" | "wantlist" | undefined,
      mode: config.mode as "track" | "album" | undefined,
      path: config.path ? String(config.path) : undefined,
    },
    songs_text: typeof raw.songs_text === "string" ? raw.songs_text : undefined,
    date_added: raw.date_added ? String(raw.date_added) : null,
    date_updated: raw.date_updated ? String(raw.date_updated) : null,
    metrics: metricsRaw
      ? {
          total: Number(metricsRaw.total ?? 0) || 0,
          delivered: Number(metricsRaw.delivered ?? metricsRaw.downloaded ?? 0) || 0,
          pending: Number(metricsRaw.pending ?? metricsRaw.active ?? 0) || 0,
          ...(metricsRaw.active !== undefined
            ? { active: Number(metricsRaw.active ?? 0) || 0 }
            : {}),
          failed: Number(metricsRaw.failed ?? metricsRaw.attention ?? 0) || 0,
        }
      : undefined,
  };
}

function normalizeSourceSongsResponse(
  data: Record<string, unknown>,
  query: SourceSongsQuery
): SourceSongsResponse {
  const rawSongs = Array.isArray(data.songs) ? data.songs : [];
  const songs = rawSongs.map((item) => {
    const s = item as Record<string, unknown>;
    return {
      song_id: String(s.song_id ?? s.source_id ?? ""),
      rowid: s.rowid != null ? Number(s.rowid) : undefined,
      artist: String(s.artist ?? ""),
      title: String(s.title ?? ""),
      status: String(s.status ?? "new"),
      membership_status: s.membership_status ? String(s.membership_status) : null,
      source_type: String(s.source_type ?? ""),
      search_mode: (s.search_mode as "track" | "album" | null) ?? null,
      selected_format: s.selected_format ? String(s.selected_format) : null,
      selected_bitrate: s.selected_bitrate != null ? Number(s.selected_bitrate) : null,
      delivered_path: s.delivered_path ? String(s.delivered_path) : null,
      library_track_id: s.library_track_id ? String(s.library_track_id) : null,
      library_playlist_id: s.library_playlist_id ? String(s.library_playlist_id) : null,
      date_added: s.date_added ? String(s.date_added) : null,
      date_queued: s.date_queued ? String(s.date_queued) : null,
      date_downloaded: s.date_downloaded ? String(s.date_downloaded) : null,
      date_delivered: s.date_delivered ? String(s.date_delivered) : null,
      status_note: (s.status_note as SongStatusNote | null | undefined) ?? null,
    };
  });

  const m = (data.metrics ?? {}) as Record<string, unknown>;
  const total = Number(data.total ?? m.total ?? songs.length) || 0;
  const perPage = Number(data.per_page ?? query.per_page ?? 50) || 50;
  const page = Number(data.page ?? query.page ?? 1) || 1;
  const totalPages =
    Number(data.total_pages ?? Math.max(1, Math.ceil(total / perPage))) || 1;

  return {
    source: data.source
      ? normalizeSourceItem(data.source as Record<string, unknown>)
      : undefined,
    songs,
    metrics: {
      total: Number(m.total ?? 0) || 0,
      delivered: Number(m.delivered ?? m.downloaded ?? 0) || 0,
      pending: Number(m.pending ?? m.active ?? 0) || 0,
      ...(m.active !== undefined ? { active: Number(m.active ?? 0) || 0 } : {}),
      failed: Number(m.failed ?? m.attention ?? 0) || 0,
    },
    statuses: Array.isArray(data.statuses)
      ? data.statuses.map(String)
      : Array.isArray(data.all_statuses)
        ? (data.all_statuses as unknown[]).map(String)
        : [],
    page,
    per_page: perPage,
    total,
    total_pages: totalPages,
  };
}

function expectRecord(value: unknown, cmd: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new ApiRequestError(500, `Invalid ${cmd} response from sync engine.`);
  }
  return value as Record<string, unknown>;
}

function normalizeSearchResultItem(raw: Record<string, unknown>): SearchResultItem {
  const rawTier = raw.tier != null ? Number(raw.tier) : 4;
  const tier = Number.isFinite(rawTier) ? rawTier : 4;
  return {
    username: String(raw.username ?? ""),
    filename: String(raw.filename ?? ""),
    basename: String(raw.basename ?? ""),
    folder: String(raw.folder ?? ""),
    directory: typeof raw.directory === "string" ? raw.directory : undefined,
    size: Number(raw.size ?? 0) || 0,
    size_display: String(raw.size_display ?? "0 B"),
    format: String(raw.format ?? ""),
    bitrate: raw.bitrate != null ? Number(raw.bitrate) : null,
    tier,
    tier_label: String(raw.tier_label ?? ""),
    upload_speed: Number(raw.upload_speed ?? 0) || 0,
    speed_display: String(raw.speed_display ?? "\u2014"),
    has_free_slot: Boolean(raw.has_free_slot),
  };
}

function normalizeSearchResponse(
  data: Record<string, unknown>,
  fallbackQuery?: string
): SearchResponse {
  const rawResults = Array.isArray(data.results) ? data.results : [];
  const results = rawResults.map((item) =>
    normalizeSearchResultItem(expectRecord(item, "manual_search_song"))
  );
  const rawSong =
    data.song && typeof data.song === "object" && !Array.isArray(data.song)
      ? (data.song as Record<string, unknown>)
      : null;
  const song: SearchResponse["song"] = rawSong
    ? {
        song_id: rawSong.song_id != null ? String(rawSong.song_id) : undefined,
        artist: rawSong.artist != null ? String(rawSong.artist) : undefined,
        title: rawSong.title != null ? String(rawSong.title) : undefined,
        status: rawSong.status != null ? String(rawSong.status) : undefined,
        source_type: rawSong.source_type != null ? String(rawSong.source_type) : undefined,
        search_mode:
          (rawSong.search_mode as "track" | "album" | null | undefined) ?? undefined,
      }
    : undefined;
  return {
    song,
    query: typeof data.query === "string" ? data.query : fallbackQuery,
    results,
    count: Number(data.count ?? results.length) || 0,
  };
}

function normalizePeerFolderResponse(
  data: Record<string, unknown>,
  fallbackUsername: string,
  fallbackDirectory: string
): PeerFolderResponse {
  const rawFiles = Array.isArray(data.files) ? data.files : [];
  const files = rawFiles.map((item) => {
    const f = expectRecord(item, "browse_peer_folder");
    return {
      filename: String(f.filename ?? ""),
      basename: String(f.basename ?? ""),
      size: Number(f.size ?? 0) || 0,
      size_display: String(f.size_display ?? "0 B"),
      extension: String(f.extension ?? ""),
    };
  });
  return {
    username: typeof data.username === "string" ? data.username : fallbackUsername,
    directory: typeof data.directory === "string" ? data.directory : fallbackDirectory,
    files,
    count: Number(data.count ?? files.length) || 0,
  };
}

// ---- Strict parsers for the built-in engine's Downloads, Activity, and schedule replies ----

type ActionReply = { ok: boolean; message?: string };

function parseActionReply(raw: unknown): ActionReply {
  const record = asRecord(raw, "action reply");
  const ok = parseRequiredBoolean(record.ok, "ok");
  const message = parseOptionalString(record.message, "message");
  return message === null ? { ok } : { ok, message };
}

function parseStuckSong(raw: unknown): StuckSong {
  const record = asRecord(raw, "attention row");
  const text = (key: string) => parseRequiredString(record[key], `attention ${key}`);
  return {
    song_id: text("song_id"),
    artist: text("artist"),
    title: text("title"),
    status: text("status"),
    date_queued: text("date_queued"),
  };
}

function parseDownloadsReply(raw: unknown): DownloadsResponse {
  const record = asRecord(raw, "downloads");
  return {
    configured: parseRequiredBoolean(record.configured, "configured"),
    ...(record.slskd_connected === undefined
      ? {}
      : {
          slskd_connected: parseRequiredBoolean(record.slskd_connected, "slskd_connected"),
        }),
    downloads: parseRequiredArray(record.downloads, "downloads", parseDownloadTransfer),
    counts: parseDownloadCounts(record.counts),
    db_stuck: parseRequiredArray(record.db_stuck, "db_stuck", parseStuckSong),
  };
}

function parsePipelineRun(raw: unknown): PipelineRun {
  const record = asRecord(raw, "pipeline run");
  const count = (key: string) => parseRequiredNumber(record[key], `run ${key}`);
  const optional = (key: string) => parseOptionalString(record[key], `run ${key}`);
  return {
    id: count("id"),
    run_number: count("run_number"),
    started_at: parseRequiredString(record.started_at, "run started_at"),
    finished_at: optional("finished_at"),
    duration_secs: record.duration_secs === null ? null : count("duration_secs"),
    new_songs: count("new_songs"),
    downloads_queued: count("downloads_queued"),
    delivered: count("delivered"),
    status: parseRequiredString(record.status, "run status"),
    headline: optional("headline"),
    headline_level: optional("headline_level"),
  };
}

function parseActivityReply(raw: unknown): ActivityResponse {
  const record = asRecord(raw, "activity");
  return {
    runs: parseRequiredArray(record.runs, "runs", parsePipelineRun),
    next_run_at: parseOptionalString(record.next_run_at, "next_run_at"),
    scheduled_time: parseRequiredString(record.scheduled_time, "scheduled_time"),
    pipeline_status: parseOneOf(record.pipeline_status, ["running", "idle"], "pipeline_status"),
    pipeline_stage: parseRequiredString(record.pipeline_stage, "pipeline_stage"),
    last_run: record.last_run === null ? null : parsePipelineRun(record.last_run),
  };
}

function parseSyncSettings(raw: unknown): SettingsData {
  const record = asRecord(raw, "sync settings");
  const text = (key: string) => parseRequiredString(record[key], key);
  return {
    scheduled_time: text("scheduled_time"),
    staging_dir: text("staging_dir"),
    final_dir: text("final_dir"),
    share_dir: text("share_dir"),
  };
}

function parseSettingsUpdateReply(raw: unknown): UpdateSettingsResponse {
  const record = asRecord(raw, "settings update");
  return {
    ...parseActionReply(record),
    restart_required: parseRequiredBoolean(record.restart_required, "restart_required"),
    settings: parseSyncSettings(record.settings),
  };
}

/**
 * Tauri IPC implementation of `SyncApi` for the built-in sync engine. Every method is one Tauri
 * command.
 */
export class TauriSyncApi implements SyncApi {
  private readonly invokeFn: TauriInvokeFn;

  constructor(invokeFn: TauriInvokeFn = tauriInvoke) {
    this.invokeFn = invokeFn;
  }

  protected async invokeCommand<T>(
    cmd: string,
    args?: Record<string, unknown>
  ): Promise<T> {
    try {
      return await invokeWrapped<T>(this.invokeFn, cmd, args);
    } catch (err) {
      if (err instanceof ApiRequestError) {
        throw err;
      }
      const message =
        err instanceof Error ? err.message : String(err ?? "Desktop sync engine command failed");
      throw new ApiRequestError(500, message, err);
    }
  }

  // ---- Sources ----
  async listSources(): Promise<SourceItem[]> {
    const data = await this.invokeCommand<unknown>("list_sources");
    if (!Array.isArray(data)) {
      throw new ApiRequestError(500, "Invalid list_sources response from sync engine.");
    }
    return data.map((item) => normalizeSourceItem(expectRecord(item, "list_sources")));
  }

  async createSource(payload: CreateSourcePayload): Promise<SourceItem> {
    const data = await this.invokeCommand<unknown>("create_source", { payload });
    return normalizeSourceItem(expectRecord(data, "create_source"));
  }

  async updateSource(id: number, payload: UpdateSourcePayload): Promise<SourceItem> {
    const data = await this.invokeCommand<unknown>("update_source", {
      sourceId: id,
      payload,
    });
    return normalizeSourceItem(expectRecord(data, "update_source"));
  }

  async deleteSource(id: number): Promise<{ ok: boolean }> {
    await this.invokeCommand<void>("delete_source", { sourceId: id });
    return { ok: true };
  }

  async probeSource(payload: ProbeSourcePayload): Promise<ProbeSourceResponse> {
    const raw = await this.invokeCommand<unknown>("probe_source", { payload });
    const data = expectRecord(raw, "probe_source");
    return {
      name: String(data.name ?? ""),
      title: String(data.title ?? ""),
      ...(typeof data.track_count === "number" ? { track_count: data.track_count } : {}),
      ...(typeof data.error === "string" ? { error: data.error } : {}),
    };
  }

  async syncSource(id: number): Promise<SyncSourceResponse> {
    const raw = await this.invokeCommand<unknown>("sync_source", {
      sourceId: id,
    });
    const data = expectRecord(raw, "sync_source");
    return {
      source_id: Number(data.source_id ?? id) || id,
      fetched: Number(data.fetched ?? 0) || 0,
      added: Number(data.added ?? 0) || 0,
      total_memberships: Number(data.total_memberships ?? 0) || 0,
    };
  }

  async getSourceSongs(id: number, query: SourceSongsQuery = {}): Promise<SourceSongsResponse> {
    const raw = await this.invokeCommand<unknown>("get_source_songs", {
      sourceId: id,
      query,
    });
    return normalizeSourceSongsResponse(expectRecord(raw, "get_source_songs"), query);
  }

  // ---- Discogs tracklist ----
  async getTracklist(songId: string): Promise<TracklistResponse> {
    const raw = await this.invokeCommand<unknown>("get_song_tracklist", { songId });
    const data = expectRecord(raw, "get_song_tracklist");
    if (!Array.isArray(data.tracks)) {
      throw new ApiRequestError(500, "Invalid get_song_tracklist response from sync engine.");
    }
    return {
      artist: String(data.artist ?? ""),
      tracks: data.tracks.map((item) => {
        const track = expectRecord(item, "get_song_tracklist");
        return {
          position: String(track.position ?? ""),
          title: String(track.title ?? ""),
          duration: String(track.duration ?? ""),
        };
      }),
    };
  }

  // ---- Manual Soulseek Search ----
  async searchSong(songId: string, query?: string): Promise<SearchResponse> {
    const trimmedQuery = query?.trim();
    const raw = await this.invokeCommand<unknown>("manual_search_song", {
      songId,
      query: trimmedQuery ? trimmedQuery : null,
    });
    return normalizeSearchResponse(
      expectRecord(raw, "manual_search_song"),
      trimmedQuery || undefined
    );
  }

  async enqueueSearchResult(
    songId: string,
    payload: { username: string; filename: string; size: number }
  ): Promise<{ ok: boolean; message?: string }> {
    const raw = await this.invokeCommand<unknown>("enqueue_search_result", {
      songId,
      payload,
    });
    const data = expectRecord(raw, "enqueue_search_result");
    return {
      ok: Boolean(data.ok ?? true),
      message: typeof data.message === "string" ? data.message : undefined,
    };
  }

  async browsePeerFolder(
    songId: string,
    username: string,
    directory: string
  ): Promise<PeerFolderResponse> {
    const raw = await this.invokeCommand<unknown>("browse_peer_folder", {
      songId,
      username,
      directory,
    });
    return normalizePeerFolderResponse(
      expectRecord(raw, "browse_peer_folder"),
      username,
      directory
    );
  }

  async enqueuePeerFolder(
    songId: string,
    payload: { username: string; files: Array<{ filename: string; size: number }> }
  ): Promise<{ ok: boolean; count?: number; message?: string }> {
    const raw = await this.invokeCommand<unknown>("enqueue_peer_folder", {
      songId,
      payload,
    });
    const data = expectRecord(raw, "enqueue_peer_folder");
    return {
      ok: Boolean(data.ok ?? true),
      count: data.count != null ? Number(data.count) || 0 : undefined,
      message: typeof data.message === "string" ? data.message : undefined,
    };
  }

  // ---- Downloads, Activity, Settings ----
  private async invokeParsed<T>(
    parse: (raw: unknown) => T,
    cmd: string,
    args?: Record<string, unknown>
  ): Promise<T> {
    const raw = await this.invokeCommand<unknown>(cmd, args);
    try {
      return parse(raw);
    } catch (err) {
      throw new ApiRequestError(500, `Invalid ${cmd} response from sync engine.`, err);
    }
  }

  async getDownloads(): Promise<DownloadsResponse> {
    return this.invokeParsed(parseDownloadsReply, "get_downloads");
  }

  async retryDownload(songId: string): Promise<{ ok: boolean; message?: string }> {
    return this.invokeParsed(parseActionReply, "retry_download", { songId });
  }

  async deleteDownload(songId: string): Promise<{ ok: boolean; message?: string }> {
    return this.invokeParsed(parseActionReply, "delete_download", { songId });
  }

  async getActivity(): Promise<ActivityResponse> {
    return this.invokeParsed(parseActivityReply, "get_activity");
  }

  async triggerPipeline(): Promise<{ ok: boolean; message?: string }> {
    return this.invokeParsed(parseActionReply, "trigger_pipeline");
  }

  async triggerDelivery(): Promise<{ ok: boolean; message?: string }> {
    return this.invokeParsed(parseActionReply, "trigger_delivery");
  }

  async getSettings(): Promise<SettingsData> {
    return this.invokeParsed(parseSyncSettings, "get_sync_settings");
  }

  async updateSettings(payload: UpdateSettingsPayload): Promise<UpdateSettingsResponse> {
    return this.invokeParsed(parseSettingsUpdateReply, "update_sync_settings", { payload });
  }
}

export function createTauriSyncApi(invokeFn: TauriInvokeFn = tauriInvoke): TauriSyncApi {
  return new TauriSyncApi(invokeFn);
}
