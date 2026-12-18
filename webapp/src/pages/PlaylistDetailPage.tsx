import { useEffect, useMemo, useRef, useState } from "react";
import { Link, useNavigate, useParams } from "react-router-dom";
import {
  ArrowLeft,
  FolderOpen,
  LayoutList,
  Loader2,
  Play,
  Search,
  Shuffle,
  Tags,
  Waves,
  X,
} from "lucide-react";
import { getAdapters } from "../adapters";
import { MosaicCover } from "../components/CoverArt";
import { SelectionBar } from "../components/SelectionBar";
import { TagBar } from "../components/TagBar";
import { TrackList, type ViewMode } from "../components/TrackList";
import { STRUCTURAL_REASONS, useLibraryChange } from "../hooks/useLibraryChange";
import { useLibraryStore } from "../stores/libraryStore";
import { usePlayerStore } from "../stores/playerStore";
import { useTagStore } from "../stores/tagStore";
import { useToastStore } from "../stores/toastStore";
import { useTrackSortStore } from "../stores/trackSortStore";
import type { Track, PlaylistDetail } from "../types/library";
import { filterByTags } from "../utils/filterByTags";
import { formatBytes, formatTotalRuntime } from "../utils/format";
import { patchTracks } from "../utils/patchTracks";
import { countFormats, filterTracks, type FormatFilter } from "../utils/trackFilters";

const NO_SELECTION: ReadonlySet<string> = new Set();

/** `detail` with fresh records swapped in. The same object when no row changed. */
function patchDetail(detail: PlaylistDetail | null, fresh: Track[]): PlaylistDetail | null {
  if (!detail) return detail;
  const tracks = patchTracks(detail.tracks, fresh);
  return tracks === detail.tracks ? detail : { ...detail, tracks };
}

export function PlaylistDetailPage() {
  const { playlistId: rawPlaylistId } = useParams<{ playlistId: string }>();
  const playlistId = rawPlaylistId ?? "";
  const navigate = useNavigate();
  const { library, desktopShell } = getAdapters();
  const pushToast = useToastStore((s) => s.push);

  const [detail, setDetail] = useState<PlaylistDetail | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [search, setSearch] = useState("");
  const [formatFilter, setFormatFilter] = useState<FormatFilter>("all");
  const [viewMode, setViewMode] = useState<ViewMode>("stream");
  const [reloadCount, setReloadCount] = useState(0);
  const loadedPlaylistIdRef = useRef<string | null>(null);
  // The selection belongs to the playlist it was made in, so opening another one clears it.
  const [selection, setSelection] = useState<{ playlistId: string; ids: Set<string> }>(() => ({
    playlistId,
    ids: new Set(),
  }));
  const selectedIds = selection.playlistId === playlistId ? selection.ids : NO_SELECTION;
  const setSelectedIds = (ids: Set<string>) => setSelection({ playlistId, ids });

  const playTrack = usePlayerStore((s) => s.playTrack);
  const sort = useTrackSortStore((s) => s.sort);
  const setSort = useTrackSortStore((s) => s.setSort);
  const tags = useTagStore((s) => s.tags);
  const selectedTagIds = useTagStore((s) => s.selectedTagIds);
  const tagScope = useTagStore((s) => s.scope);
  const allTracks = useLibraryStore((s) => s.allTracks);
  const loadingAllTracks = useLibraryStore((s) => s.loadingAllTracks);
  const loadAllTracks = useLibraryStore((s) => s.loadAllTracks);
  // Library scope reaches past this playlist only while the tag filter is set.
  const libraryScope = selectedTagIds.length > 0 && tagScope === "library";

  const applyFreshTracks = (fresh: Track[]) => {
    setDetail((current) => patchDetail(current, fresh));
    // Library-scope rows come from the library's track list.
    useLibraryStore.getState().patchAllTracks(fresh);
  };

  useLibraryChange((change) => {
    if (STRUCTURAL_REASONS.has(change.reason)) setReloadCount((n) => n + 1);
    // Tag and analysis changes touch only facts of tracks already listed, so their rows
    // update in place. useLibraryEvents patches the library's track list.
    else setDetail((current) => patchDetail(current, change.tracks));
  });

  useEffect(() => {
    if (!playlistId) return;
    let cancelled = false;
    // A refetch of the playlist on screen keeps it visible instead of showing the spinner.
    if (loadedPlaylistIdRef.current !== playlistId) {
      setLoading(true);
      setError(null);
    }
    void library
      .getPlaylist(playlistId)
      .then((res) => {
        if (!cancelled) {
          loadedPlaylistIdRef.current = playlistId;
          setDetail(res);
          setError(null);
          setLoading(false);
          // A renamed folder answers to its old ID with its new one; follow it.
          if (res.playlist.id && res.playlist.id !== playlistId) {
            loadedPlaylistIdRef.current = res.playlist.id;
            navigate(`/listen/${encodeURIComponent(res.playlist.id)}`, { replace: true });
          }
        }
      })
      .catch((err) => {
        if (!cancelled) {
          loadedPlaylistIdRef.current = null;
          setError(err instanceof Error ? err.message : "Failed to load playlist");
          setLoading(false);
        }
      });
    return () => {
      cancelled = true;
    };
  }, [library, navigate, playlistId, reloadCount]);

  useEffect(() => {
    if (libraryScope && allTracks === null) void loadAllTracks();
  }, [libraryScope, allTracks, loadAllTracks]);

  const playlistFormatCounts = useMemo(() => countFormats(detail?.tracks ?? []), [detail]);

  /** The tracks the text filter, format filter and sort work on: the tag filter results. */
  const tagFilteredTracks = useMemo(
    () => filterByTags((libraryScope ? allTracks : detail?.tracks) ?? [], selectedTagIds),
    [libraryScope, allTracks, detail, selectedTagIds]
  );

  const formatCounts = useMemo(() => countFormats(tagFilteredTracks), [tagFilteredTracks]);

  const filteredTracks = useMemo(
    () => filterTracks(tagFilteredTracks, search, formatFilter, sort, tags),
    [tagFilteredTracks, formatFilter, search, sort, tags]
  );

  const selectedTracks = useMemo(
    () => filteredTracks.filter((track) => selectedIds.has(track.id)),
    [filteredTracks, selectedIds]
  );

  const handlePlayAll = () => {
    if (filteredTracks.length === 0) return;
    void playTrack(filteredTracks[0], filteredTracks);
  };

  const handleShufflePlay = () => {
    if (filteredTracks.length === 0) return;
    const shuffled = [...filteredTracks];
    for (let i = shuffled.length - 1; i > 0; i -= 1) {
      const j = Math.floor(Math.random() * (i + 1));
      [shuffled[i], shuffled[j]] = [shuffled[j], shuffled[i]];
    }
    void playTrack(shuffled[0], shuffled);
  };

  const handleRevealInFinder = async () => {
    if (!detail) return;
    try {
      await desktopShell.revealInFinder(detail.playlist.id);
    } catch (err) {
      pushToast(err instanceof Error ? err.message : "Could not open Finder", "error");
    }
  };

  if (loading) {
    return (
      <div className="flex items-center justify-center py-24">
        <Loader2 className="h-6 w-6 animate-spin text-[#FF5500]" />
      </div>
    );
  }

  if (error || !detail) {
    return (
      <div className="mx-auto max-w-3xl space-y-4">
        <Link
          to="/listen"
          className="inline-flex items-center gap-1.5 text-xs text-[#A1A1B2] hover:text-[#F4F4F7]"
        >
          <ArrowLeft className="h-3.5 w-3.5" />
          Back to Crates
        </Link>
        <div className="rounded-xl border border-[#F43F5E]/30 bg-[#18181E] p-6">
          <p className="text-sm font-semibold text-[#F4F4F7]">Crate unavailable</p>
          <p className="mt-1 text-xs text-[#A1A1B2]">{error ?? "Playlist not found"}</p>
        </div>
      </div>
    );
  }

  const { playlist } = detail;

  return (
    <div className="mx-auto max-w-7xl space-y-6">
      <TagBar />
      <Link
        to="/listen"
        className="inline-flex items-center gap-1.5 text-xs font-medium text-[#A1A1B2] transition-colors hover:text-[#F4F4F7]"
      >
        <ArrowLeft className="h-3.5 w-3.5" />
        All Crates
      </Link>

      {/* Editorial Hero Banner */}
      <section className="relative overflow-hidden rounded-2xl border border-white/[0.08] bg-[#18181E] p-6 shadow-xl">
        <div
          aria-hidden="true"
          className="pointer-events-none absolute -top-24 -right-24 h-72 w-72 rounded-full bg-[#FF5500]/10 blur-3xl"
        />
        <div
          aria-hidden="true"
          className="pointer-events-none absolute -bottom-24 left-1/3 h-60 w-60 rounded-full bg-[#2DD4BF]/8 blur-3xl"
        />

        <div className="relative flex flex-col gap-6 @xl:flex-row @xl:items-end">
          <MosaicCover
            trackIds={playlist.artwork_track_ids}
            seed={`${playlist.root_key}:${playlist.name}`}
            className="h-44 w-44 flex-shrink-0 rounded-xl shadow-2xl"
          />

          <div className="min-w-0 flex-1 space-y-3">
            <div className="flex flex-wrap items-center gap-2">
              <span className="rounded-md bg-white/[0.06] px-2 py-0.5 font-mono text-[10px] font-semibold tracking-wider text-[#A1A1B2] uppercase">
                {playlist.root_key}
              </span>
              {playlist.lossless_pct > 0 && (
                <span className="rounded-md bg-[#2DD4BF]/12 px-2 py-0.5 font-mono text-[10px] font-semibold text-[#2DD4BF] tabular-nums ring-1 ring-inset ring-[#2DD4BF]/25">
                  {playlist.lossless_pct}% LOSSLESS
                </span>
              )}
            </div>

            <h1 className="text-3xl font-bold tracking-tight text-[#F4F4F7] @lg:text-4xl">
              {playlist.name}
            </h1>

            <div className="flex flex-wrap items-center gap-x-4 gap-y-1 font-mono text-xs text-[#A1A1B2] tabular-nums">
              <span>{playlist.track_count} tracks</span>
              <span className="text-[#66667A]">·</span>
              <span>{formatTotalRuntime(playlist.total_duration_secs)}</span>
              {playlist.total_size_bytes > 0 && (
                <>
                  <span className="text-[#66667A]">·</span>
                  <span>{formatBytes(playlist.total_size_bytes)}</span>
                </>
              )}
              {playlistFormatCounts.flac > 0 && (
                <>
                  <span className="text-[#66667A]">·</span>
                  <span className="text-[#2DD4BF]">{playlistFormatCounts.flac} FLAC</span>
                </>
              )}
              {playlistFormatCounts.mp3 > 0 && (
                <>
                  <span className="text-[#66667A]">·</span>
                  <span>{playlistFormatCounts.mp3} MP3</span>
                </>
              )}
            </div>

            {/* Hero Action Buttons */}
            <div className="flex flex-wrap items-center gap-2.5 pt-2">
              <button
                type="button"
                onClick={handlePlayAll}
                disabled={filteredTracks.length === 0}
                className="inline-flex items-center gap-2 rounded-full bg-[#FF5500] px-5 py-2.5 text-xs font-semibold text-white shadow-lg shadow-[#FF5500]/25 transition-all hover:bg-[#FF6B1A] active:scale-95 disabled:opacity-40"
              >
                <Play className="h-4 w-4 fill-current" />
                Play All
              </button>

              <button
                type="button"
                onClick={handleShufflePlay}
                disabled={filteredTracks.length === 0}
                className="inline-flex items-center gap-2 rounded-full border border-white/[0.1] bg-[#202028] px-4 py-2.5 text-xs font-medium text-[#F4F4F7] transition-colors hover:bg-[#282834] disabled:opacity-40"
              >
                <Shuffle className="h-3.5 w-3.5 text-[#FF6B1A]" />
                Shuffle
              </button>

              <button
                type="button"
                onClick={() => void handleRevealInFinder()}
                className="inline-flex items-center gap-1.5 rounded-full border border-white/[0.08] bg-[#121216] px-4 py-2.5 text-xs font-medium text-[#A1A1B2] transition-colors hover:border-white/[0.16] hover:text-[#F4F4F7]"
              >
                <FolderOpen className="h-3.5 w-3.5 text-[#2DD4BF]" />
                Reveal in Finder
              </button>
            </div>
          </div>
        </div>
      </section>

      {/* Filter, Format Pills, Sort, and Stream/Table View Toggle */}
      <div className="flex flex-col gap-3 @2xl:flex-row @2xl:items-center @2xl:justify-between">
        <div className="flex flex-wrap items-center gap-2.5">
          <div className="relative w-full @sm:w-64">
            <Search className="pointer-events-none absolute top-1/2 left-3 h-3.5 w-3.5 -translate-y-1/2 text-[#66667A]" />
            <input
              type="text"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="Filter tracks in crate..."
              className="w-full rounded-lg border border-white/[0.08] bg-[#18181E] py-2 pr-8 pl-8.5 text-xs text-[#F4F4F7] placeholder:text-[#66667A] focus:border-[#FF5500]/50 focus:outline-none"
            />
            {search && (
              <button
                type="button"
                onClick={() => setSearch("")}
                className="absolute top-1/2 right-2.5 -translate-y-1/2 text-[#66667A] hover:text-[#F4F4F7]"
                aria-label="Clear filter"
              >
                <X className="h-3 w-3" />
              </button>
            )}
          </div>

          <div className="inline-flex items-center rounded-lg border border-white/[0.07] bg-[#121216] p-1">
            {(
              [
                ["all", `All (${formatCounts.all})`],
                ["flac", `FLAC (${formatCounts.flac})`],
                ["mp3", `MP3 (${formatCounts.mp3})`],
                ["other", `AIFF/Other (${formatCounts.other})`],
              ] as const
            ).map(([key, label]) => (
              <button
                key={key}
                type="button"
                onClick={() => setFormatFilter(key)}
                className={`rounded-md px-2.5 py-1 font-mono text-[11px] font-medium tabular-nums transition-colors ${
                  formatFilter === key
                    ? "bg-[#24242E] text-[#F4F4F7]"
                    : "text-[#66667A] hover:text-[#A1A1B2]"
                }`}
              >
                {label}
              </button>
            ))}
          </div>
        </div>

        <div className="flex items-center gap-2.5">
          <div
            className="inline-flex items-center rounded-lg border border-white/[0.08] bg-[#121216] p-1"
            role="group"
            aria-label="Playlist view mode"
          >
            <button
              type="button"
              onClick={() => setViewMode("stream")}
              className={`inline-flex items-center gap-1.5 rounded-md px-2.5 py-1.5 text-xs font-medium transition-colors ${
                viewMode === "stream"
                  ? "bg-[#FF5500] text-white"
                  : "text-[#A1A1B2] hover:text-[#F4F4F7]"
              }`}
            >
              <Waves className="h-3.5 w-3.5" />
              Stream
            </button>
            <button
              type="button"
              onClick={() => setViewMode("table")}
              className={`inline-flex items-center gap-1.5 rounded-md px-2.5 py-1.5 text-xs font-medium transition-colors ${
                viewMode === "table"
                  ? "bg-[#FF5500] text-white"
                  : "text-[#A1A1B2] hover:text-[#F4F4F7]"
              }`}
            >
              <LayoutList className="h-3.5 w-3.5" />
              Table
            </button>
          </div>
        </div>
      </div>

      {libraryScope && (
        <h2 className="flex items-center gap-2 text-xs font-semibold tracking-wider text-[#A1A1B2] uppercase">
          <Tags className="h-3.5 w-3.5 text-[#FF5500]" />
          Tagged across library
        </h2>
      )}

      {/* Track List */}
      {libraryScope && loadingAllTracks && allTracks === null ? (
        <div className="flex items-center justify-center py-14">
          <Loader2 className="h-5 w-5 animate-spin text-[#FF5500]" />
        </div>
      ) : filteredTracks.length === 0 ? (
        <div className="rounded-xl border border-dashed border-white/[0.1] bg-[#18181E]/50 px-6 py-14 text-center">
          <p className="text-sm font-medium text-[#F4F4F7]">No tracks match these filters</p>
          <p className="mt-1 text-xs text-[#66667A]">
            Try resetting the search box or switching format filter to All.
          </p>
        </div>
      ) : (
        <>
          {selectedTracks.length > 0 && (
            <SelectionBar
              tracks={selectedTracks}
              onClear={() => setSelectedIds(new Set())}
              onTracksChanged={applyFreshTracks}
            />
          )}
          <TrackList
            tracks={filteredTracks}
            viewMode={viewMode}
            selectedIds={selectedIds}
            onSelectionChange={setSelectedIds}
            sort={sort}
            onSortChange={setSort}
            onTracksChanged={applyFreshTracks}
          />
        </>
      )}
    </div>
  );
}
