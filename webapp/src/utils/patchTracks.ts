import type { Track } from "../types/library";

/**
 * Replaces each row of `list` that has a fresh record in `fresh`, matched by track ID.
 * Untouched rows stay the same objects, so memoized rows skip re-rendering. Returns `list`
 * itself when no row changed.
 */
export function patchTracks(list: Track[], fresh: Track[]): Track[] {
  if (fresh.length === 0) return list;
  const byId = new Map(fresh.map((track) => [track.id, track]));
  let changed = false;
  const patched = list.map((track) => {
    const next = byId.get(track.id);
    if (!next) return track;
    changed = true;
    return next;
  });
  return changed ? patched : list;
}
