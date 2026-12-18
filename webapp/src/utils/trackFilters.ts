import type { CustomTag, Track } from "../types/library";

export type FormatFilter = "all" | "flac" | "mp3" | "other";

/** The table view columns tracks sort by. "order" is the # column, the playlist order. */
export type SortColumn =
  | "order"
  | "title"
  | "artist"
  | "album"
  | "tags"
  | "format"
  | "key"
  | "bpm"
  | "duration";

export interface TrackSort {
  column: SortColumn;
  direction: "asc" | "desc";
}

export const PLAYLIST_ORDER: TrackSort = { column: "order", direction: "asc" };

/** The sort after a click on a column name: a new column sorts ascending, the active one reverses. */
export function nextSort(current: TrackSort, column: SortColumn): TrackSort {
  if (current.column !== column) return { column, direction: "asc" };
  return { column, direction: current.direction === "asc" ? "desc" : "asc" };
}

/** A Camelot key, "1A" to "12B", as a number in Camelot order: 1A, 1B, 2A, and so on. */
function camelotRank(camelot: string): number {
  const match = /^(\d+)([AB])$/i.exec(camelot.trim());
  if (!match) return Number.MAX_SAFE_INTEGER;
  return Number(match[1]) * 2 + (match[2].toUpperCase() === "B" ? 1 : 0);
}

/** The value a track sorts by in `column`, or null for a track without one. */
function sortValue(
  track: Track,
  column: SortColumn,
  tags: CustomTag[]
): string | number | null {
  switch (column) {
    case "title":
      return track.title;
    case "artist":
      return track.artist;
    case "album":
      return track.album;
    case "format":
      return track.format;
    case "duration":
      return track.duration_secs;
    case "key":
      return track.key ? camelotRank(track.key.camelot) : null;
    case "bpm":
      return track.bpm ? track.bpm.value : null;
    case "tags": {
      // The track's first custom tag in tag bar order, the first one the Tags column shows.
      const first = tags.find((tag) => track.tag_ids.includes(tag.id));
      return first ? first.name : null;
    }
    default:
      return null;
  }
}

function compareValues(a: string | number, b: string | number): number {
  if (typeof a === "number" && typeof b === "number") return a - b;
  return String(a).localeCompare(String(b), undefined, { sensitivity: "base" });
}

/**
 * `tracks` in `sort` order. Tracks without a key, BPM or custom tag go last in both
 * directions, and ties keep playlist order. `tags` is the tag catalog in tag bar order.
 */
export function sortTracks(
  tracks: Track[],
  sort: TrackSort,
  tags: CustomTag[] = []
): Track[] {
  const sign = sort.direction === "asc" ? 1 : -1;
  if (sort.column === "order") return sign === 1 ? tracks : [...tracks].reverse();
  const keyed = tracks.map((track, index) => ({
    track,
    index,
    value: sortValue(track, sort.column, tags),
  }));
  keyed.sort((a, b) => {
    if (a.value === null || b.value === null) {
      if (a.value === b.value) return a.index - b.index;
      return a.value === null ? 1 : -1;
    }
    return sign * compareValues(a.value, b.value) || a.index - b.index;
  });
  return keyed.map((k) => k.track);
}

/** How many of `tracks` each format pill covers. */
export function countFormats(tracks: Track[]) {
  const counts = { all: 0, flac: 0, mp3: 0, other: 0 };
  for (const t of tracks) {
    counts.all += 1;
    const fmt = t.format.toUpperCase();
    if (fmt === "FLAC") counts.flac += 1;
    else if (fmt === "MP3") counts.mp3 += 1;
    else counts.other += 1;
  }
  return counts;
}

/** `tracks` narrowed by the format filter and the text filter `search`, then sorted. */
export function filterTracks(
  tracks: Track[],
  search: string,
  formatFilter: FormatFilter,
  sort: TrackSort,
  tags: CustomTag[] = []
): Track[] {
  const q = search.trim().toLowerCase();
  const list = tracks.filter((t) => {
    if (formatFilter === "flac" && t.format.toUpperCase() !== "FLAC") return false;
    if (formatFilter === "mp3" && t.format.toUpperCase() !== "MP3") return false;
    if (
      formatFilter === "other" &&
      (t.format.toUpperCase() === "FLAC" || t.format.toUpperCase() === "MP3")
    ) {
      return false;
    }
    if (!q) return true;
    return (
      t.title.toLowerCase().includes(q) ||
      t.artist.toLowerCase().includes(q) ||
      t.album.toLowerCase().includes(q) ||
      t.filename.toLowerCase().includes(q)
    );
  });
  return sortTracks(list, sort, tags);
}
