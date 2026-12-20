import type { SongStatusNote } from "../types/sync";
import { formatEngineTime } from "./format";

/**
 * The line the source detail page shows under an album row's status badge, with times in this
 * Mac's time zone. A retry time that has passed or cannot be read says "due now", so the line
 * never shows a time in the past.
 */
export function formatSongStatusNote(note: SongStatusNote, nowMs: number): string {
  switch (note.kind) {
    case "album_search":
      return albumSearchNote(note);
    case "album_file_retry":
      return albumFileRetryNote(note, nowMs);
  }
}

function albumFileRetryNote(
  note: Extract<SongStatusNote, { kind: "album_file_retry" }>,
  nowMs: number
): string {
  const failed = `${plural(note.failed_files, "file")} failed`;
  const retry = `retry ${note.retry} of ${note.retry_limit}`;
  const notBeforeMs = new Date(note.not_before).getTime();
  if (!Number.isFinite(notBeforeMs) || notBeforeMs <= nowMs) {
    return `${failed}, ${retry} due now`;
  }
  return `${failed}, ${retry} after ${localTime(note.not_before, nowMs)}`;
}

/** `HH:MM` when the time falls on today's local date, else `YYYY-MM-DD HH:MM`. */
function localTime(utc: string, nowMs: number): string {
  const at = formatEngineTime(utc);
  const today = formatEngineTime(new Date(nowMs).toISOString());
  return at.slice(0, 10) === today.slice(0, 10) ? at.slice(11, 16) : at.slice(0, 16);
}

function albumSearchNote(note: Extract<SongStatusNote, { kind: "album_search" }>): string {
  const searched = `Searched ${note.search_attempts} of ${note.attempt_limit} times`;
  if (note.failed_peers === 0) return searched;
  const skips = `search skips ${plural(note.failed_peers, "failed peer")}`;
  return note.search_attempts === 0 ? `Next ${skips}` : `${searched}, next ${skips}`;
}

function plural(count: number, noun: string): string {
  return `${count} ${noun}${count === 1 ? "" : "s"}`;
}
