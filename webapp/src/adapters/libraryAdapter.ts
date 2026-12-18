import type {
  AnalysisState,
  LibraryRoot,
  Track,
  PlaylistDetail,
  PlaylistSummary,
  RescanResult,
  TrackBpm,
  TrackKey,
  ValueSource,
  WaveformResponse,
} from "../types/library";
import { invokeWrapped, tauriInvoke, type TauriInvokeFn } from "./runtime";
import { LOSSLESS_FORMATS } from "../utils/format";

export interface LibraryAdapter {
  readonly kind: "tauri";
  listRoots(): Promise<LibraryRoot[]>;
  listPlaylists(rootKey?: string): Promise<PlaylistSummary[]>;
  getPlaylist(playlistId: string): Promise<PlaylistDetail>;
  getTrack(trackId: string): Promise<Track | null>;
  searchTracks(query: string, rootKey?: string): Promise<Track[]>;
  rescan(rootKey?: string): Promise<RescanResult>;
  /**
   * Resolves a stream URL on demand at play time.
   * MUST NEVER be persisted to localStorage (Tauri rotates session tokens every launch).
   */
  getStreamUrl(trackId: string): Promise<string>;
  getArtworkUrl(trackId: string): Promise<string | null>;
  getWaveform(trackId: string): Promise<WaveformResponse>;
}

function guessMimeFromFormat(format: string): string {
  switch (format.toUpperCase()) {
    case "FLAC":
      return "audio/flac";
    case "MP3":
      return "audio/mpeg";
    case "AIFF":
    case "AIF":
      return "audio/aiff";
    case "WAV":
      return "audio/wav";
    case "M4A":
    case "ALAC":
    case "AAC":
      return "audio/mp4";
    case "OGG":
      return "audio/ogg";
    case "OPUS":
      return "audio/opus";
    default:
      return "audio/mpeg";
  }
}

const CAMELOT_CODE = /^(1[0-2]|[1-9])[AB]$/;
const ANALYSIS_STATES: readonly AnalysisState[] = [
  "none",
  "not_needed",
  "queued",
  "done",
  "failed",
  "unsupported",
];

function isValueSource(value: unknown): value is ValueSource {
  return value === "tag" || value === "analysis";
}

function normalizeKey(raw: unknown): TrackKey | null {
  if (!raw || typeof raw !== "object") return null;
  const { camelot, source } = raw as Record<string, unknown>;
  if (typeof camelot !== "string" || !CAMELOT_CODE.test(camelot) || !isValueSource(source)) {
    return null;
  }
  return { camelot, source };
}

function normalizeBpm(raw: unknown): TrackBpm | null {
  if (!raw || typeof raw !== "object") return null;
  const { value, source } = raw as Record<string, unknown>;
  if (typeof value !== "number" || !Number.isFinite(value) || value <= 0 || !isValueSource(source)) {
    return null;
  }
  return { value, source };
}

function normalizeAnalysis(raw: unknown): AnalysisState {
  return ANALYSIS_STATES.find((state) => state === raw) ?? "none";
}

function normalizeTagIds(raw: unknown): number[] {
  if (!Array.isArray(raw)) return [];
  return raw.filter((id): id is number => Number.isInteger(id));
}

export function normalizeTrack(raw: Record<string, unknown>): Track {
  const filename = String(raw.filename ?? raw.rel_path ?? "").split("/").pop() ?? "";
  const rawFormat = String(
    raw.format ?? (filename.includes(".") ? filename.split(".").pop() : "") ?? ""
  ).toUpperCase();
  const format = rawFormat || "AUDIO";
  const lossless =
    typeof raw.lossless === "boolean" ? raw.lossless : LOSSLESS_FORMATS.has(format);
  const mime = String(raw.mime_type ?? guessMimeFromFormat(format));

  return {
    id: String(raw.id ?? ""),
    root_key: String(raw.root_key ?? "dest"),
    playlist_id: String(raw.playlist_id ?? ""),
    playlist_name: raw.playlist_name ? String(raw.playlist_name) : undefined,
    rel_path: String(raw.rel_path ?? ""),
    filename,
    title: String(raw.title ?? filename.replace(/\.[^.]+$/, "")),
    artist: String(raw.artist ?? "Unknown Artist"),
    album: String(raw.album ?? ""),
    track_number: typeof raw.track_number === "number" ? raw.track_number : null,
    duration_secs: Number(raw.duration_secs ?? 0) || 0,
    size_bytes: Number(raw.size_bytes ?? 0) || 0,
    format,
    mime_type: mime,
    bitrate: raw.bitrate != null ? Number(raw.bitrate) || null : null,
    sample_rate: raw.sample_rate != null ? Number(raw.sample_rate) || null : null,
    bit_depth: raw.bit_depth != null ? Number(raw.bit_depth) || null : null,
    has_artwork: Boolean(raw.has_artwork ?? false),
    lossless,
    mtime_ns: typeof raw.mtime_ns === "number" ? raw.mtime_ns : undefined,
    added_at: raw.added_at ? String(raw.added_at) : null,
    key: normalizeKey(raw.key),
    bpm: normalizeBpm(raw.bpm),
    analysis: normalizeAnalysis(raw.analysis),
    tag_ids: normalizeTagIds(raw.tag_ids),
  };
}

export function normalizePlaylistSummary(raw: Record<string, unknown>): PlaylistSummary {
  const trackCount = Number(raw.track_count ?? 0) || 0;
  const losslessCount = Number(raw.lossless_count ?? 0) || 0;
  const computedPct =
    raw.lossless_pct != null
      ? Number(raw.lossless_pct)
      : trackCount > 0
        ? Math.round((losslessCount / trackCount) * 100)
        : 0;
  const artworkIds = Array.isArray(raw.artwork_track_ids)
    ? raw.artwork_track_ids.map((x) => String(x)).filter(Boolean)
    : [];

  return {
    id: String(raw.id ?? ""),
    root_key: String(raw.root_key ?? "dest"),
    name: String(raw.name ?? "Untitled Crate"),
    rel_path: String(raw.rel_path ?? ""),
    track_count: trackCount,
    total_duration_secs: Number(raw.total_duration_secs ?? 0) || 0,
    total_size_bytes: Number(raw.total_size_bytes ?? 0) || 0,
    lossless_count: losslessCount,
    lossless_pct: Number.isFinite(computedPct) ? Math.max(0, Math.min(100, Math.round(computedPct))) : 0,
    updated_at: raw.updated_at ? String(raw.updated_at) : null,
    artwork_track_ids: artworkIds.slice(0, 4),
    formats:
      raw.formats && typeof raw.formats === "object"
        ? (raw.formats as Record<string, number>)
        : undefined,
  };
}

function normalizeRoot(raw: Record<string, unknown>): LibraryRoot {
  return {
    key: String(raw.key ?? "dest"),
    label: String(raw.label ?? raw.key ?? "Library"),
    path: raw.path ? String(raw.path) : undefined,
    available: raw.available !== undefined ? Boolean(raw.available) : true,
    playlist_count: raw.playlist_count != null ? Number(raw.playlist_count) : undefined,
    track_count: raw.track_count != null ? Number(raw.track_count) : undefined,
  };
}

interface TauriStreamEndpoint {
  baseUrl: string;
  token: string;
}

export class TauriLibraryAdapter implements LibraryAdapter {
  readonly kind = "tauri" as const;
  private readonly invokeFn: TauriInvokeFn;
  // Ephemeral in-memory cache for current launch only — NEVER written to localStorage.
  private artworkEndpoint: TauriStreamEndpoint | null = null;

  constructor(invokeFn: TauriInvokeFn = tauriInvoke) {
    this.invokeFn = invokeFn;
  }

  private async resolveStreamEndpoint(): Promise<TauriStreamEndpoint> {
    const raw = await invokeWrapped<
      string | { base_url?: string; url?: string; token?: string }
    >(this.invokeFn, "get_stream_base_url");

    if (typeof raw === "string") {
      try {
        const parsed = new URL(raw);
        const token = parsed.searchParams.get("token") ?? "";
        parsed.search = "";
        return { baseUrl: parsed.toString().replace(/\/+$/, ""), token };
      } catch {
        return { baseUrl: raw.replace(/\/+$/, ""), token: "" };
      }
    }

    const baseUrl = String(raw.base_url ?? raw.url ?? "").replace(/\/+$/, "");
    const token = String(raw.token ?? "");
    return { baseUrl, token };
  }

  private buildLoopbackUrl(endpoint: TauriStreamEndpoint, path: string): string {
    const query = endpoint.token ? `?token=${encodeURIComponent(endpoint.token)}` : "";
    return `${endpoint.baseUrl}${path}${query}`;
  }

  async listRoots(): Promise<LibraryRoot[]> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, "list_roots");
    const list = Array.isArray(raw) ? raw : [];
    return list.map((item) => normalizeRoot(item as Record<string, unknown>));
  }

  async listPlaylists(rootKey?: string): Promise<PlaylistSummary[]> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, "list_playlists", {
      rootKey: rootKey ?? null,
    });
    const list = Array.isArray(raw) ? raw : [];
    return list.map((item) => normalizePlaylistSummary(item as Record<string, unknown>));
  }

  async getPlaylist(playlistId: string): Promise<PlaylistDetail> {
    const data = await invokeWrapped<Record<string, unknown>>(this.invokeFn, "get_playlist", {
      playlistId,
    });
    const playlist = normalizePlaylistSummary((data.playlist ?? data) as Record<string, unknown>);
    const tracks = Array.isArray(data.tracks)
      ? data.tracks.map((item) => {
          const normalized = normalizeTrack(item as Record<string, unknown>);
          return normalized.playlist_name
            ? normalized
            : { ...normalized, playlist_name: playlist.name };
        })
      : [];
    return { playlist, tracks };
  }

  async getTrack(trackId: string): Promise<Track | null> {
    const raw = await invokeWrapped<Record<string, unknown> | null>(
      this.invokeFn,
      "get_track",
      { trackId }
    );
    return raw ? normalizeTrack(raw) : null;
  }

  async searchTracks(query: string, rootKey?: string): Promise<Track[]> {
    const trimmed = query.trim();
    if (!trimmed) return [];
    const raw = await invokeWrapped<unknown>(this.invokeFn, "search_tracks", {
      query: trimmed,
      rootKey: rootKey ?? null,
    });
    const list = Array.isArray(raw) ? raw : [];
    return list.map((item) => normalizeTrack(item as Record<string, unknown>));
  }

  async rescan(rootKey?: string): Promise<RescanResult> {
    const raw = await invokeWrapped<Record<string, unknown>>(this.invokeFn, "rescan_library", {
      rootKey: rootKey ?? null,
    });
    return {
      playlists: Number(raw?.playlists ?? 0) || 0,
      tracks: Number(raw?.tracks ?? 0) || 0,
    };
  }

  async getStreamUrl(trackId: string): Promise<string> {
    // Always resolve fresh from Tauri IPC at play time so rotated session tokens are respected.
    const endpoint = await this.resolveStreamEndpoint();
    this.artworkEndpoint = endpoint;
    return this.buildLoopbackUrl(endpoint, `/tracks/${encodeURIComponent(trackId)}/stream`);
  }

  async getArtworkUrl(trackId: string): Promise<string | null> {
    if (!this.artworkEndpoint) {
      this.artworkEndpoint = await this.resolveStreamEndpoint();
    }
    return this.buildLoopbackUrl(
      this.artworkEndpoint,
      `/tracks/${encodeURIComponent(trackId)}/artwork`
    );
  }

  async getWaveform(trackId: string): Promise<WaveformResponse> {
    try {
      const raw = await invokeWrapped<Record<string, unknown>>(
        this.invokeFn,
        "get_track_waveform",
        { trackId }
      );
      if (raw?.status === "ready" && Array.isArray(raw.peaks)) {
        return {
          status: "ready",
          peaks: raw.peaks.map((p) => Math.max(0, Math.min(1, Number(p) || 0))),
        };
      }
      if (raw?.status === "pending") {
        return { status: "pending" };
      }
      return { status: "unavailable" };
    } catch {
      return { status: "unavailable" };
    }
  }
}
