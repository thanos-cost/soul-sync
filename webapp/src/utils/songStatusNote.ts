import type { SongStatusNote } from "../types/sync";
import { formatEngineTime } from "./format";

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
  return `${failed}, ${retry} after ${timeTodayOrFullDate(note.not_before, nowMs)}`;
}

function timeTodayOrFullDate(utc: string, nowMs: number): string {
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
