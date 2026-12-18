import type { Track } from "../types/library";

/**
 * The tracks that have any of the selected custom tags, in their order. With no custom tag
 * selected there is no tag filter, so it returns `tracks` itself. The only tag filter.
 */
export function filterByTags(
  tracks: Track[],
  selectedIds: readonly number[]
): Track[] {
  if (selectedIds.length === 0) return tracks;
  const selected = new Set(selectedIds);
  return tracks.filter((track) => track.tag_ids.some((id) => selected.has(id)));
}
