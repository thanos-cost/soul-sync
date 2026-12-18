import { useEffect, useRef, useState, type CSSProperties, type SyntheticEvent } from "react";
import { createPortal } from "react-dom";
import { Plus, Tags } from "lucide-react";
import { useTagStore } from "../stores/tagStore";
import type { CustomTag, Track } from "../types/library";
import { TAG_PALETTE } from "../utils/tagPalette";
import { ColourSwatches } from "./ColourSwatches";
import { TagPicker } from "./TagPicker";

const MENU_WIDTH = 224;

/** The palette colour the fewest custom tags use, the same default the app database picks. */
function leastUsedColour(tags: CustomTag[]): string {
  let best: string = TAG_PALETTE[0].hex;
  let bestCount = Infinity;
  for (const colour of TAG_PALETTE) {
    const count = tags.filter((tag) => tag.colour.toLowerCase() === colour.hex.toLowerCase()).length;
    if (count < bestCount) {
      best = colour.hex;
      bestCount = count;
    }
  }
  return best;
}

/**
 * The key two custom tag names collide by, close to the app database's NFC casefold. Upper then
 * lower case folds "ß" to "ss" as full case folding does.
 */
function tagNameKey(name: string): string {
  return name.normalize("NFC").trim().toUpperCase().toLowerCase().normalize("NFC");
}

/** Keeps an event inside the dropdown from reaching the row, so it never plays or selects. */
function stop(e: SyntheticEvent) {
  e.stopPropagation();
}

/**
 * A track row's tag button and its dropdown: a text box that filters the custom tag checklist
 * of this one track, and creates a new custom tag in the chosen palette colour and gives it to
 * the track. The dropdown renders above the page so the table's scroll box cannot clip it.
 */
export function RowTagMenu({
  track,
  onTracksChanged,
}: {
  track: Track;
  /** Receives the fresh record after a change. */
  onTracksChanged: (fresh: Track[]) => void;
}) {
  const tags = useTagStore((s) => s.tags);
  const createTag = useTagStore((s) => s.createTag);
  const setTrackTags = useTagStore((s) => s.setTrackTags);
  const [open, setOpen] = useState(false);
  const [position, setPosition] = useState<CSSProperties>({});
  const [query, setQuery] = useState("");
  const [colour, setColour] = useState<string>(TAG_PALETTE[0].hex);
  const [busy, setBusy] = useState(false);
  const buttonRef = useRef<HTMLButtonElement>(null);
  const menuRef = useRef<HTMLDivElement>(null);

  const hasTags = track.tag_ids.length > 0;
  const name = query.trim();
  const existing = tags.find((tag) => tagNameKey(tag.name) === tagNameKey(name));

  const close = () => {
    setOpen(false);
    setQuery("");
  };

  const toggleOpen = () => {
    if (open) {
      close();
      return;
    }
    const rect = buttonRef.current?.getBoundingClientRect();
    if (rect) {
      const left = Math.max(8, Math.min(rect.left, window.innerWidth - MENU_WIDTH - 8));
      setPosition({ top: rect.bottom + 4, left });
    }
    setColour(leastUsedColour(tags));
    setOpen(true);
  };

  useEffect(() => {
    if (!open) return;
    const inside = (target: EventTarget | null) =>
      target instanceof Node &&
      (menuRef.current?.contains(target) || buttonRef.current?.contains(target));
    const onPointerDown = (e: MouseEvent) => {
      if (!inside(e.target)) close();
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") close();
    };
    // The dropdown sits at a fixed place, so it closes when the page under it scrolls.
    const onScroll = (e: Event) => {
      if (!inside(e.target)) close();
    };
    document.addEventListener("mousedown", onPointerDown);
    window.addEventListener("keydown", onKey);
    window.addEventListener("scroll", onScroll, true);
    window.addEventListener("resize", close);
    return () => {
      document.removeEventListener("mousedown", onPointerDown);
      window.removeEventListener("keydown", onKey);
      window.removeEventListener("scroll", onScroll, true);
      window.removeEventListener("resize", close);
    };
  }, [open]);

  /** Gives the track the typed tag, creating it first when no custom tag has that name. */
  const submit = async () => {
    if (!name || busy) return;
    setBusy(true);
    const tag = existing ?? (await createTag(name, colour));
    if (tag && !track.tag_ids.includes(tag.id)) {
      const fresh = await setTrackTags([track.id], { add: [tag.id], remove: [] });
      if (fresh) onTracksChanged(fresh);
    }
    setBusy(false);
    if (tag) setQuery("");
  };

  return (
    <>
      <button
        ref={buttonRef}
        type="button"
        onClick={(e) => {
          e.stopPropagation();
          toggleOpen();
        }}
        aria-label={`Custom tags of ${track.title}`}
        aria-haspopup="dialog"
        aria-expanded={open}
        title="Custom tags"
        className={`inline-flex shrink-0 items-center rounded-md p-1 transition-colors hover:bg-white/[0.08] hover:text-[#F4F4F7] ${
          open ? "text-[#F4F4F7]" : "text-[#66667A]"
        } ${hasTags || open ? "" : "opacity-0 group-hover:opacity-100 focus-visible:opacity-100"}`}
      >
        <Tags className="h-3.5 w-3.5" />
      </button>
      {open &&
        createPortal(
          <div
            ref={menuRef}
            role="dialog"
            aria-label={`Custom tags of ${track.title}`}
            onClick={stop}
            onMouseDown={stop}
            onPointerDown={stop}
            onDragStart={stop}
            style={{ ...position, width: MENU_WIDTH }}
            className="fixed z-50 rounded-lg border border-white/[0.1] bg-[#18181E] p-1 font-sans shadow-2xl"
          >
            <input
              type="text"
              autoFocus
              value={query}
              onChange={(e) => setQuery(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === "Enter" && !e.nativeEvent.isComposing) void submit();
              }}
              aria-label="Find or create a custom tag"
              placeholder="Find or create tag..."
              className="mb-1 w-full rounded-md border border-white/[0.08] bg-[#121216] px-2.5 py-1.5 text-xs text-[#F4F4F7] placeholder:text-[#66667A] focus:border-[#FF5500]/50 focus:outline-none"
            />
            {tags.length > 0 && (
              <TagPicker tracks={[track]} onTracksChanged={onTracksChanged} filter={name} />
            )}
            {name && !existing && (
              <div className="mt-1 border-t border-white/[0.06] pt-1">
                <ColourSwatches
                  selected={colour}
                  onSelect={setColour}
                  label="Colour of the new tag"
                  className="grid grid-cols-8 gap-1.5 px-2.5 py-1.5"
                />
                <button
                  type="button"
                  disabled={busy}
                  onClick={() => void submit()}
                  className="flex w-full items-center gap-2 rounded-md px-2.5 py-1.5 text-left text-xs text-[#A1A1B2] transition-colors hover:bg-white/[0.06] hover:text-[#F4F4F7]"
                >
                  <Plus className="h-3.5 w-3.5" />
                  <span className="truncate">
                    Create <span className="font-mono text-[11px]" style={{ color: colour }}>{name}</span>
                  </span>
                </button>
              </div>
            )}
          </div>,
          document.body
        )}
    </>
  );
}
