import { useEffect, useRef, useState } from "react";
import { Tags, X } from "lucide-react";
import type { Track } from "../types/library";
import { TagPicker } from "./TagPicker";

/** The bar above a track list while rows are selected: a count, a "Tag" popover and "Clear". */
export function SelectionBar({
  tracks,
  onClear,
  onTracksChanged,
}: {
  /** The selected tracks. */
  tracks: Track[];
  onClear: () => void;
  onTracksChanged: (fresh: Track[]) => void;
}) {
  const [pickerOpen, setPickerOpen] = useState(false);
  const tagRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!pickerOpen) return;
    const onPointerDown = (e: MouseEvent) => {
      if (!tagRef.current?.contains(e.target as Node)) setPickerOpen(false);
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") setPickerOpen(false);
    };
    document.addEventListener("mousedown", onPointerDown);
    window.addEventListener("keydown", onKey);
    return () => {
      document.removeEventListener("mousedown", onPointerDown);
      window.removeEventListener("keydown", onKey);
    };
  }, [pickerOpen]);

  return (
    <div
      role="toolbar"
      aria-label="Selected tracks"
      className="inline-flex items-center gap-1 rounded-lg border border-white/[0.07] bg-[#121216] p-1"
    >
      <span className="px-2.5 py-1 font-mono text-[11px] font-medium text-[#F4F4F7] tabular-nums">
        {tracks.length} selected
      </span>
      <div ref={tagRef} className="relative">
        <button
          type="button"
          onClick={() => setPickerOpen((open) => !open)}
          aria-haspopup="dialog"
          aria-expanded={pickerOpen}
          className={`inline-flex items-center gap-1.5 rounded-md px-2.5 py-1 font-mono text-[11px] font-medium transition-colors ${
            pickerOpen ? "bg-[#24242E] text-[#F4F4F7]" : "text-[#A1A1B2] hover:text-[#F4F4F7]"
          }`}
        >
          <Tags className="h-3.5 w-3.5 text-[#FF5500]" />
          Tag
        </button>
        {pickerOpen && (
          <div
            role="dialog"
            aria-label="Custom tags of the selected tracks"
            className="absolute top-full left-0 z-20 mt-1 w-56 rounded-lg border border-white/[0.1] bg-[#18181E] p-1 shadow-2xl"
          >
            <TagPicker tracks={tracks} onTracksChanged={onTracksChanged} />
          </div>
        )}
      </div>
      <button
        type="button"
        onClick={onClear}
        className="inline-flex items-center gap-1.5 rounded-md px-2.5 py-1 font-mono text-[11px] font-medium text-[#66667A] transition-colors hover:text-[#A1A1B2]"
      >
        <X className="h-3 w-3" />
        Clear
      </button>
    </div>
  );
}
