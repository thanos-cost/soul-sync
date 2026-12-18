import { useEffect, useRef, useState, type KeyboardEvent } from "react";
import { MoreHorizontal, Pencil, Plus, Tags, Trash2 } from "lucide-react";
import { useTagStore } from "../stores/tagStore";
import type { CustomTag, TagFilterScope } from "../types/library";
import { ColourSwatches } from "./ColourSwatches";
import { ConfirmModal } from "./ConfirmModal";

/** Enter that is not finishing an input method composition, such as a Japanese IME. */
function isPlainEnter(e: KeyboardEvent<HTMLInputElement>): boolean {
  return e.key === "Enter" && !e.nativeEvent.isComposing;
}

const SCOPE_OPTIONS: ReadonlyArray<readonly [TagFilterScope, string]> = [
  ["view", "This view"],
  ["library", "Library"],
];

function trackCountText(count: number): string {
  return `${count} ${count === 1 ? "track" : "tracks"}`;
}

/**
 * The strip at the top of the track views: every custom tag with its track count, the tag
 * filter and its scope switch, a field for a new custom tag, and a menu per tag to rename it,
 * change its colour or delete it. Clicking a pill adds its custom tag to the tag filter. Desktop app only.
 */
export function TagBar() {
  const tags = useTagStore((s) => s.tags);
  const selectedTagIds = useTagStore((s) => s.selectedTagIds);
  const scope = useTagStore((s) => s.scope);
  const toggleTag = useTagStore((s) => s.toggleTag);
  const setScope = useTagStore((s) => s.setScope);
  const load = useTagStore((s) => s.load);
  const createTag = useTagStore((s) => s.createTag);
  const deleteTag = useTagStore((s) => s.deleteTag);
  const recolourTag = useTagStore((s) => s.recolourTag);

  const [newName, setNewName] = useState("");
  const [menuTagId, setMenuTagId] = useState<number | null>(null);
  const [renamingTagId, setRenamingTagId] = useState<number | null>(null);
  const [pendingDelete, setPendingDelete] = useState<CustomTag | null>(null);
  const [deleting, setDeleting] = useState(false);

  useEffect(() => {
    void load();
  }, [load]);

  const handleCreate = async () => {
    if (!newName.trim()) return;
    if (await createTag(newName)) setNewName("");
  };

  const handleConfirmDelete = async () => {
    if (!pendingDelete) return;
    setDeleting(true);
    await deleteTag(pendingDelete.id);
    setDeleting(false);
    setPendingDelete(null);
  };

  return (
    <div className="flex flex-wrap items-center gap-2.5">
      <div className="inline-flex flex-wrap items-center gap-1 rounded-lg border border-white/[0.07] bg-[#121216] p-1">
        <span className="inline-flex items-center gap-1.5 px-2 py-1 text-[11px] font-medium text-[#66667A]">
          <Tags className="h-3.5 w-3.5 text-[#FF5500]" />
          Tags
        </span>
        <ul aria-label="Custom tags" className="flex flex-wrap items-center gap-1">
          {tags.map((tag) =>
            renamingTagId === tag.id ? (
              <li key={tag.id} aria-label={tag.name}>
                <RenameField tag={tag} onDone={() => setRenamingTagId(null)} />
              </li>
            ) : (
              <TagPill
                key={tag.id}
                tag={tag}
                selected={selectedTagIds.includes(tag.id)}
                onToggleSelected={() => toggleTag(tag.id)}
                menuOpen={menuTagId === tag.id}
                onToggleMenu={() => setMenuTagId((id) => (id === tag.id ? null : tag.id))}
                onCloseMenu={() => setMenuTagId(null)}
                onRename={() => {
                  setMenuTagId(null);
                  setRenamingTagId(tag.id);
                }}
                onRecolour={(colour) => {
                  setMenuTagId(null);
                  if (colour !== tag.colour) void recolourTag(tag.id, colour);
                }}
                onDelete={() => {
                  setMenuTagId(null);
                  setPendingDelete(tag);
                }}
              />
            )
          )}
        </ul>
      </div>

      <div
        role="group"
        aria-label="Tag filter scope"
        className="inline-flex items-center rounded-lg border border-white/[0.07] bg-[#121216] p-1"
      >
        {SCOPE_OPTIONS.map(([value, label]) => (
          <button
            key={value}
            type="button"
            aria-pressed={scope === value}
            onClick={() => setScope(value)}
            className={`rounded-md px-2.5 py-1 font-mono text-[11px] font-medium transition-colors ${
              scope === value ? "bg-[#24242E] text-[#F4F4F7]" : "text-[#66667A] hover:text-[#A1A1B2]"
            }`}
          >
            {label}
          </button>
        ))}
      </div>

      <div className="relative w-full sm:w-48">
        <Plus className="pointer-events-none absolute top-1/2 left-3 h-3.5 w-3.5 -translate-y-1/2 text-[#66667A]" />
        <input
          type="text"
          value={newName}
          onChange={(e) => setNewName(e.target.value)}
          onKeyDown={(e) => {
            if (isPlainEnter(e)) void handleCreate();
          }}
          aria-label="New custom tag"
          placeholder="New tag..."
          className="w-full rounded-lg border border-white/[0.08] bg-[#18181E] py-2 pr-3 pl-8.5 text-xs text-[#F4F4F7] placeholder:text-[#66667A] focus:border-[#FF5500]/50 focus:outline-none"
        />
      </div>

      <ConfirmModal
        open={pendingDelete !== null}
        title={`Delete "${pendingDelete?.name ?? ""}"?`}
        description={
          pendingDelete && pendingDelete.track_count > 0
            ? `This removes the custom tag from ${trackCountText(pendingDelete.track_count)}. Your audio files stay as they are.`
            : "No tracks have this custom tag. Your audio files stay as they are."
        }
        confirmLabel="Delete tag"
        busy={deleting}
        onConfirm={() => void handleConfirmDelete()}
        onCancel={() => setPendingDelete(null)}
      />
    </div>
  );
}

function TagPill({
  tag,
  selected,
  onToggleSelected,
  menuOpen,
  onToggleMenu,
  onCloseMenu,
  onRename,
  onRecolour,
  onDelete,
}: {
  tag: CustomTag;
  selected: boolean;
  onToggleSelected: () => void;
  menuOpen: boolean;
  onToggleMenu: () => void;
  onCloseMenu: () => void;
  onRename: () => void;
  onRecolour: (colour: string) => void;
  onDelete: () => void;
}) {
  const pillRef = useRef<HTMLLIElement>(null);

  useEffect(() => {
    if (!menuOpen) return;
    const onPointerDown = (e: MouseEvent) => {
      if (!pillRef.current?.contains(e.target as Node)) onCloseMenu();
    };
    const onKey = (e: globalThis.KeyboardEvent) => {
      if (e.key === "Escape") onCloseMenu();
    };
    document.addEventListener("mousedown", onPointerDown);
    window.addEventListener("keydown", onKey);
    return () => {
      document.removeEventListener("mousedown", onPointerDown);
      window.removeEventListener("keydown", onKey);
    };
  }, [menuOpen, onCloseMenu]);

  return (
    <li
      ref={pillRef}
      aria-label={tag.name}
      className={`relative inline-flex items-center rounded-md py-1 pr-1 pl-2.5 font-mono text-[11px] font-medium tabular-nums transition-colors ${
        selected ? "bg-[#24242E] text-[#F4F4F7]" : "text-[#A1A1B2]"
      }`}
    >
      <button
        type="button"
        onClick={onToggleSelected}
        aria-pressed={selected}
        className="inline-flex items-center transition-colors hover:text-[#F4F4F7]"
      >
        <span>{tag.name}</span>
        <span className="ml-1.5 text-[#66667A]">{tag.track_count}</span>
      </button>
      <button
        type="button"
        onClick={onToggleMenu}
        aria-label={`Tag options for ${tag.name}`}
        aria-haspopup="menu"
        aria-expanded={menuOpen}
        className="ml-1 rounded p-0.5 text-[#66667A] transition-colors hover:bg-white/[0.06] hover:text-[#F4F4F7]"
      >
        <MoreHorizontal className="h-3 w-3" />
      </button>
      {menuOpen && (
        <div
          role="menu"
          aria-label={`${tag.name} options`}
          className="absolute top-full left-0 z-20 mt-1 w-32 rounded-lg border border-white/[0.1] bg-[#18181E] p-1 font-sans shadow-2xl"
        >
          <button
            type="button"
            role="menuitem"
            onClick={onRename}
            className="flex w-full items-center gap-2 rounded-md px-2.5 py-1.5 text-left text-xs text-[#A1A1B2] transition-colors hover:bg-white/[0.06] hover:text-[#F4F4F7]"
          >
            <Pencil className="h-3.5 w-3.5" />
            Rename
          </button>
          <ColourSwatches
            selected={tag.colour}
            onSelect={onRecolour}
            label="Colour"
            className="grid grid-cols-4 gap-1.5 px-2.5 py-1.5"
            groupRole="group"
            itemRole="menuitemradio"
          />
          <button
            type="button"
            role="menuitem"
            onClick={onDelete}
            className="flex w-full items-center gap-2 rounded-md px-2.5 py-1.5 text-left text-xs text-[#FB7185] transition-colors hover:bg-white/[0.06]"
          >
            <Trash2 className="h-3.5 w-3.5" />
            Delete
          </button>
        </div>
      )}
    </li>
  );
}

/** Inline rename: Enter saves, Escape or leaving the field keeps the old name. */
function RenameField({ tag, onDone }: { tag: CustomTag; onDone: () => void }) {
  const renameTag = useTagStore((s) => s.renameTag);
  const [draft, setDraft] = useState(tag.name);

  const save = async () => {
    if (draft === tag.name) {
      onDone();
      return;
    }
    // A failed rename keeps the field open with the typed name, so the owner can fix it.
    if (await renameTag(tag.id, draft)) onDone();
  };

  return (
    <input
      type="text"
      value={draft}
      autoFocus
      onChange={(e) => setDraft(e.target.value)}
      onKeyDown={(e) => {
        if (isPlainEnter(e)) void save();
        else if (e.key === "Escape") onDone();
      }}
      onBlur={onDone}
      aria-label={`Rename ${tag.name}`}
      className="w-36 rounded-md border border-white/[0.08] bg-[#18181E] px-2.5 py-1 font-mono text-[11px] text-[#F4F4F7] focus:border-[#FF5500]/50 focus:outline-none"
    />
  );
}
