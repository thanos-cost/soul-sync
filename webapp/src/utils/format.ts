import type { Track } from "../types/library";

export const LOSSLESS_FORMATS = new Set(["FLAC", "AIFF", "AIF", "WAV", "ALAC"]);

export const AUDIO_FILE_EXTENSIONS = new Set([
  "flac",
  "wav",
  "aiff",
  "aif",
  "alac",
  "ape",
  "wv",
  "mp3",
  "m4a",
  "aac",
  "ogg",
  "opus",
  "wma",
]);

export function isAudioFile(filename: string, extension?: string): boolean {
  const explicit = (extension ?? "").trim().toLowerCase().replace(/^\.+/, "");
  if (explicit) {
    return AUDIO_FILE_EXTENSIONS.has(explicit);
  }
  const base = filename.replace(/\//g, "\\").split("\\").pop() ?? "";
  const dotIdx = base.lastIndexOf(".");
  if (dotIdx <= 0 || dotIdx === base.length - 1) return false;
  return AUDIO_FILE_EXTENSIONS.has(base.slice(dotIdx + 1).toLowerCase());
}

export function formatDuration(seconds: number | null | undefined): string {
  if (seconds == null || !Number.isFinite(seconds) || seconds < 0) return "0:00";
  const total = Math.floor(seconds);
  const h = Math.floor(total / 3600);
  const m = Math.floor((total % 3600) / 60);
  const s = total % 60;
  if (h > 0) {
    return `${h}:${String(m).padStart(2, "0")}:${String(s).padStart(2, "0")}`;
  }
  return `${m}:${String(s).padStart(2, "0")}`;
}

export function formatTotalRuntime(seconds: number | null | undefined): string {
  if (!seconds || !Number.isFinite(seconds) || seconds <= 0) return "0m";
  const totalMins = Math.round(seconds / 60);
  const h = Math.floor(totalMins / 60);
  const m = totalMins % 60;
  if (h > 0) {
    return m > 0 ? `${h}h ${m}m` : `${h}h`;
  }
  return `${Math.max(1, m)}m`;
}

export function formatRunDuration(secs: number | null | undefined): string {
  if (secs == null || !Number.isFinite(secs)) return "—";
  if (secs < 60) return `${Math.round(secs)}s`;
  const m = Math.floor(secs / 60);
  const s = Math.round(secs % 60);
  if (m < 60) return `${m}m ${s}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

export function formatBytes(bytes: number | null | undefined): string {
  if (bytes == null || !Number.isFinite(bytes) || bytes <= 0) return "0 B";
  if (bytes >= 1_000_000_000) return `${(bytes / 1_000_000_000).toFixed(2)} GB`;
  if (bytes >= 1_000_000) return `${(bytes / 1_000_000).toFixed(1)} MB`;
  if (bytes >= 1_000) return `${Math.round(bytes / 1_000)} KB`;
  return `${Math.round(bytes)} B`;
}

export function formatSpeed(bytesPerSec: number | null | undefined): string {
  if (!bytesPerSec || !Number.isFinite(bytesPerSec) || bytesPerSec <= 0) return "—";
  return `${formatBytes(bytesPerSec)}/s`;
}

export function formatSampleRate(hz: number | null | undefined): string | null {
  if (!hz || !Number.isFinite(hz) || hz <= 0) return null;
  const khz = hz / 1000;
  return Number.isInteger(khz) ? `${khz} kHz` : `${khz.toFixed(1)} kHz`;
}

export function formatTechSpec(track: Pick<Track, "bit_depth" | "sample_rate" | "bitrate" | "lossless">): string | null {
  const parts: string[] = [];
  if (track.bit_depth && track.bit_depth > 0) {
    parts.push(`${track.bit_depth}-bit`);
  }
  const sr = formatSampleRate(track.sample_rate);
  if (sr) {
    parts.push(sr);
  }
  if (!track.lossless && track.bitrate && track.bitrate > 0) {
    parts.push(`${Math.round(track.bitrate)} kbps`);
  } else if (parts.length === 0 && track.bitrate && track.bitrate > 0) {
    parts.push(`${Math.round(track.bitrate)} kbps`);
  }
  return parts.length > 0 ? parts.join(" / ") : null;
}

export function formatDateShort(iso: string | null | undefined): string {
  if (!iso) return "—";
  return iso.slice(0, 10);
}

export function formatDateTime(iso: string | null | undefined): string {
  if (!iso) return "—";
  return iso.slice(0, 19).replace("T", " ");
}

/** The built-in engine sends times in UTC with their zone. Show them in this Mac's time zone. */
export function formatEngineTime(utc: string): string {
  const at = new Date(utc);
  if (!Number.isFinite(at.getTime())) return formatDateTime(utc);
  return formatDateTime(new Date(at.getTime() - at.getTimezoneOffset() * 60_000).toISOString());
}

export function extractSoulseekDirectory(filename: string): string {
  const lastBackslash = filename.lastIndexOf("\\");
  if (lastBackslash >= 0) return filename.slice(0, lastBackslash);
  const lastSlash = filename.lastIndexOf("/");
  if (lastSlash >= 0) return filename.slice(0, lastSlash);
  return filename;
}

export function extractFolderBasename(directory: string): string {
  const parts = directory.split(/[\\/]/).filter(Boolean);
  return parts[parts.length - 1] ?? directory;
}

export function hashString(input: string): number {
  let h = 2166136261;
  for (let i = 0; i < input.length; i += 1) {
    h ^= input.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return h >>> 0;
}
