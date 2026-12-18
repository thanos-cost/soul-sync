import { useState } from "react";
import { useTagStore } from "../stores/tagStore";
import type { Track } from "../types/library";

/**
 * One checkbox per custom tag for a set of tracks. A checkbox is checked when all of the
 * tracks have the tag, partly checked when some have it, and empty when none do. A click
 * gives the tag to all of them, or removes it from all when they all have it.
 */
export function TagPicker({
  tracks,
  onTracksChanged,
  filter = "",
}: {
  tracks: Track[];
  /** Receives the fresh records after a change. */
  onTracksChanged: (fresh: Track[]) => void;
  /** Lists only the custom tags whose name contains this text, ignoring case. */
  filter?: string;
}) {
  const tags = useTagStore((s) => s.tags);
  const setTrackTags = useTagStore((s) => s.setTrackTags);
  const [busy, setBusy] = useState(false);

  if (tags.length === 0) {
    return (
      <p className="px-2.5 py-1.5 text-xs text-[#66667A]">
        No custom tags yet. Create one in the tag bar.
      </p>
    );
  }

  const needle = filter.trim().toLowerCase();
  const shown = needle ? tags.filter((tag) => tag.name.toLowerCase().includes(needle)) : tags;
  if (shown.length === 0) return null;

  const toggle = async (tagId: number, allHaveIt: boolean) => {
    setBusy(true);
    const fresh = await setTrackTags(
      tracks.map((track) => track.id),
      allHaveIt ? { add: [], remove: [tagId] } : { add: [tagId], remove: [] }
    );
    setBusy(false);
    if (fresh) onTracksChanged(fresh);
  };

  return (
    <ul className="max-h-64 overflow-y-auto">
      {shown.map((tag) => {
        const count = tracks.filter((track) => track.tag_ids.includes(tag.id)).length;
        const all = count > 0 && count === tracks.length;
        const some = count > 0 && !all;
        return (
          <li key={tag.id}>
            <label className="flex w-full cursor-pointer items-center gap-2 rounded-md px-2.5 py-1.5 text-left text-xs text-[#A1A1B2] transition-colors hover:bg-white/[0.06] hover:text-[#F4F4F7]">
              <input
                type="checkbox"
                checked={all}
                ref={(el) => {
                  if (el) el.indeterminate = some;
                }}
                disabled={busy}
                onChange={() => void toggle(tag.id, all)}
                className="h-3.5 w-3.5 cursor-pointer accent-[#FF5500]"
              />
              <span className="truncate font-mono text-[11px]">{tag.name}</span>
            </label>
          </li>
        );
      })}
    </ul>
  );
}
