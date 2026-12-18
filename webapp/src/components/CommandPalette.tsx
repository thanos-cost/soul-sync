import { useEffect, useMemo, useRef, useState } from "react";
import { useNavigate } from "react-router-dom";
import {
  Activity,
  Disc3,
  Download,
  Folder,
  Layers,
  Loader2,
  Play,
  Search,
  Settings,
  X,
} from "lucide-react";
import { getAdapters } from "../adapters";
import { useLibraryStore } from "../stores/libraryStore";
import { usePlayerStore } from "../stores/playerStore";
import type { Track } from "../types/library";
import type { SourceItem } from "../types/sync";
import { formatDuration } from "../utils/format";
import { TrackFormatBadge } from "./FormatBadge";

export interface CommandPaletteProps {
  open: boolean;
  onClose: () => void;
}

type PaletteEntry =
  | { kind: "track"; id: string; track: Track }
  | { kind: "playlist"; id: string; name: string; trackCount: number; playlistId: string }
  | { kind: "source"; id: string; source: SourceItem }
  | { kind: "nav"; id: string; label: string; to: string; icon: "listen" | "sources" | "downloads" | "activity" | "settings" };

const NAV_ITEMS: PaletteEntry[] = [
  { kind: "nav", id: "nav-listen", label: "Listen — All Crates", to: "/listen", icon: "listen" },
  { kind: "nav", id: "nav-sources", label: "Sync Sources", to: "/sources", icon: "sources" },
  { kind: "nav", id: "nav-downloads", label: "Live Downloads", to: "/downloads", icon: "downloads" },
  { kind: "nav", id: "nav-activity", label: "Pipeline Activity", to: "/activity", icon: "activity" },
  { kind: "nav", id: "nav-settings", label: "Settings", to: "/settings", icon: "settings" },
];

export function CommandPalette({ open, onClose }: CommandPaletteProps) {
  const navigate = useNavigate();
  const inputRef = useRef<HTMLInputElement | null>(null);
  const [query, setQuery] = useState("");
  const [tracks, setTracks] = useState<Track[]>([]);
  const [sources, setSources] = useState<SourceItem[]>([]);
  const [searchingTracks, setSearchingTracks] = useState(false);
  const [activeIdx, setActiveIdx] = useState(0);

  const playlists = useLibraryStore((s) => s.playlists);
  const selectedRootKey = useLibraryStore((s) => s.selectedRootKey);
  const playTrack = usePlayerStore((s) => s.playTrack);

  // Focus & load sources quietly when opened
  useEffect(() => {
    if (!open) {
      setQuery("");
      setTracks([]);
      setActiveIdx(0);
      return;
    }
    const timer = window.setTimeout(() => inputRef.current?.focus(), 20);
    void getAdapters()
      .syncApi.listSources()
      .then((list) => setSources(list))
      .catch(() => {
        // Offline backend is fine — palette still searches local library
      });
    return () => window.clearTimeout(timer);
  }, [open]);

  // Debounced track search against local LibraryAdapter
  useEffect(() => {
    if (!open) return;
    const trimmed = query.trim();
    if (trimmed.length < 2) {
      setTracks([]);
      setSearchingTracks(false);
      return;
    }
    setSearchingTracks(true);
    let cancelled = false;
    const timer = window.setTimeout(() => {
      void getAdapters()
        .library.searchTracks(trimmed, selectedRootKey)
        .then((res) => {
          if (!cancelled) {
            setTracks(res.slice(0, 12));
            setSearchingTracks(false);
          }
        })
        .catch(() => {
          if (!cancelled) {
            setTracks([]);
            setSearchingTracks(false);
          }
        });
    }, 180);

    return () => {
      cancelled = true;
      window.clearTimeout(timer);
    };
  }, [open, query, selectedRootKey]);

  const entries = useMemo<PaletteEntry[]>(() => {
    const q = query.trim().toLowerCase();
    const result: PaletteEntry[] = [];

    for (const track of tracks) {
      result.push({ kind: "track", id: `track-${track.id}`, track });
    }

    const matchingPlaylists = playlists
      .filter((p) => !q || p.name.toLowerCase().includes(q))
      .slice(0, q ? 8 : 5);
    for (const pl of matchingPlaylists) {
      result.push({
        kind: "playlist",
        id: `pl-${pl.id}`,
        name: pl.name,
        trackCount: pl.track_count,
        playlistId: pl.id,
      });
    }

    const matchingSources = sources
      .filter(
        (s) =>
          !q ||
          s.name.toLowerCase().includes(q) ||
          s.type.toLowerCase().includes(q)
      )
      .slice(0, q ? 6 : 3);
    for (const s of matchingSources) {
      result.push({ kind: "source", id: `src-${s.id}`, source: s });
    }

    const matchingNav = NAV_ITEMS.filter(
      (n) => n.kind === "nav" && (!q || n.label.toLowerCase().includes(q))
    );
    result.push(...matchingNav);

    return result;
  }, [playlists, query, sources, tracks]);

  useEffect(() => {
    setActiveIdx(0);
  }, [query, tracks.length]);

  const executeEntry = (entry: PaletteEntry) => {
    if (entry.kind === "track") {
      void playTrack(entry.track, tracks);
    } else if (entry.kind === "playlist") {
      navigate(`/listen/${encodeURIComponent(entry.playlistId)}`);
    } else if (entry.kind === "source") {
      navigate(`/sources/${entry.source.id}`);
    } else {
      navigate(entry.to);
    }
    onClose();
  };

  if (!open) return null;

  return (
    <div
      className="fixed inset-0 z-50 flex items-start justify-center bg-black/70 px-4 pt-[12vh] backdrop-blur-sm"
      role="dialog"
      aria-modal="true"
      aria-label="Command Palette"
      onClick={onClose}
    >
      <div
        className="w-full max-w-xl overflow-hidden rounded-xl border border-white/[0.1] bg-[#18181E] shadow-2xl"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="flex items-center gap-3 border-b border-white/[0.07] px-4 py-3">
          {searchingTracks ? (
            <Loader2 className="h-4 w-4 animate-spin text-[#FF5500]" />
          ) : (
            <Search className="h-4 w-4 text-[#66667A]" />
          )}
          <input
            ref={inputRef}
            type="text"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Escape") {
                e.preventDefault();
                onClose();
              } else if (e.key === "ArrowDown") {
                e.preventDefault();
                setActiveIdx((i) => (entries.length ? (i + 1) % entries.length : 0));
              } else if (e.key === "ArrowUp") {
                e.preventDefault();
                setActiveIdx((i) =>
                  entries.length ? (i - 1 + entries.length) % entries.length : 0
                );
              } else if (e.key === "Enter" && entries[activeIdx]) {
                e.preventDefault();
                executeEntry(entries[activeIdx]);
              }
            }}
            placeholder="Search tracks, playlists, sync sources, or jump to a view..."
            className="flex-1 bg-transparent text-sm text-[#F4F4F7] placeholder:text-[#66667A] focus:outline-none"
          />
          <button
            type="button"
            onClick={onClose}
            className="rounded p-1 text-[#66667A] hover:bg-white/[0.06] hover:text-[#F4F4F7]"
            aria-label="Close search"
          >
            <X className="h-4 w-4" />
          </button>
        </div>

        <div className="max-h-[420px] overflow-y-auto p-2">
          {entries.length === 0 ? (
            <div className="py-10 text-center text-xs text-[#66667A]">
              No matches for &ldquo;{query}&rdquo;
            </div>
          ) : (
            <ul className="space-y-0.5">
              {entries.map((entry, idx) => {
                const selected = idx === activeIdx;
                const rowClass = `flex w-full items-center justify-between gap-3 rounded-lg px-3 py-2 text-left text-xs transition-colors ${
                  selected
                    ? "bg-[#FF5500]/15 text-[#F4F4F7] ring-1 ring-inset ring-[#FF5500]/30"
                    : "text-[#A1A1B2] hover:bg-[#202028] hover:text-[#F4F4F7]"
                }`;

                if (entry.kind === "track") {
                  return (
                    <li key={entry.id}>
                      <button
                        type="button"
                        onMouseEnter={() => setActiveIdx(idx)}
                        onClick={() => executeEntry(entry)}
                        className={rowClass}
                      >
                        <span className="flex min-w-0 items-center gap-2.5">
                          <Play className="h-3.5 w-3.5 flex-shrink-0 fill-current text-[#FF5500]" />
                          <span className="min-w-0 truncate">
                            <span className="font-medium text-[#F4F4F7]">
                              {entry.track.title}
                            </span>
                            <span className="ml-1.5 text-[#A1A1B2]">
                              · {entry.track.artist}
                            </span>
                          </span>
                        </span>
                        <span className="flex flex-shrink-0 items-center gap-2">
                          <TrackFormatBadge track={entry.track} compact />
                          <span className="font-mono text-[10px] text-[#66667A] tabular-nums">
                            {formatDuration(entry.track.duration_secs)}
                          </span>
                        </span>
                      </button>
                    </li>
                  );
                }

                if (entry.kind === "playlist") {
                  return (
                    <li key={entry.id}>
                      <button
                        type="button"
                        onMouseEnter={() => setActiveIdx(idx)}
                        onClick={() => executeEntry(entry)}
                        className={rowClass}
                      >
                        <span className="flex min-w-0 items-center gap-2.5">
                          <Folder className="h-3.5 w-3.5 flex-shrink-0 text-[#2DD4BF]" />
                          <span className="truncate font-medium text-[#F4F4F7]">
                            {entry.name}
                          </span>
                        </span>
                        <span className="font-mono text-[10px] text-[#66667A] tabular-nums">
                          Crate · {entry.trackCount}
                        </span>
                      </button>
                    </li>
                  );
                }

                if (entry.kind === "source") {
                  return (
                    <li key={entry.id}>
                      <button
                        type="button"
                        onMouseEnter={() => setActiveIdx(idx)}
                        onClick={() => executeEntry(entry)}
                        className={rowClass}
                      >
                        <span className="flex min-w-0 items-center gap-2.5">
                          <Layers className="h-3.5 w-3.5 flex-shrink-0 text-[#60A5FA]" />
                          <span className="truncate font-medium text-[#F4F4F7]">
                            {entry.source.name}
                          </span>
                        </span>
                        <span className="rounded bg-white/[0.06] px-1.5 py-0.5 text-[10px] uppercase text-[#A1A1B2]">
                          {entry.source.type}
                        </span>
                      </button>
                    </li>
                  );
                }

                const NavIcon =
                  entry.icon === "listen"
                    ? Disc3
                    : entry.icon === "sources"
                      ? Layers
                      : entry.icon === "downloads"
                        ? Download
                        : entry.icon === "activity"
                          ? Activity
                          : Settings;

                return (
                  <li key={entry.id}>
                    <button
                      type="button"
                      onMouseEnter={() => setActiveIdx(idx)}
                      onClick={() => executeEntry(entry)}
                      className={rowClass}
                    >
                      <span className="flex items-center gap-2.5">
                        <NavIcon className="h-3.5 w-3.5 text-[#66667A]" />
                        <span>{entry.label}</span>
                      </span>
                      <span className="text-[10px] text-[#66667A]">View</span>
                    </button>
                  </li>
                );
              })}
            </ul>
          )}
        </div>

        <div className="flex items-center justify-between border-t border-white/[0.06] bg-[#121216] px-4 py-2 text-[10px] text-[#66667A]">
          <span>↑↓ Navigate · ↵ Select · Esc Close</span>
          <span className="font-mono">⌘K</span>
        </div>
      </div>
    </div>
  );
}
