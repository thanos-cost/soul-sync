import type { Track } from "../types/library";

/** The private drag data type. Its value is a JSON array of track IDs. */
export const TRACK_IDS_TYPE = "application/x-soulsync-track-ids";

/** Titles of the tracks in the current drag, so a failed move can name them. */
let draggedTitles: ReadonlyMap<string, string> = new Map();

/** Puts the IDs of `tracks` on a drag that a Finder pane folder row can take. */
export function startTrackDrag(dataTransfer: DataTransfer, tracks: Track[]): void {
  dataTransfer.setData(TRACK_IDS_TYPE, JSON.stringify(tracks.map((track) => track.id)));
  dataTransfer.effectAllowed = "move";
  draggedTitles = new Map(tracks.map((track) => [track.id, track.title]));
}

/** Whether a drag carries tracks. A drag from macOS Finder, for example, does not. */
export function isTrackDrag(dataTransfer: DataTransfer | null): boolean {
  return dataTransfer !== null && Array.from(dataTransfer.types).includes(TRACK_IDS_TYPE);
}

/** The track IDs a dropped drag carries. Readable only in the drop event. */
export function readTrackDrag(dataTransfer: DataTransfer): string[] {
  try {
    const parsed: unknown = JSON.parse(dataTransfer.getData(TRACK_IDS_TYPE));
    return Array.isArray(parsed)
      ? parsed.filter((id): id is string => typeof id === "string")
      : [];
  } catch {
    return [];
  }
}

export function draggedTrackTitle(trackId: string): string | undefined {
  return draggedTitles.get(trackId);
}
