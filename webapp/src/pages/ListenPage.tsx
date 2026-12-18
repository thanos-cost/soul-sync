import { useEffect, useMemo, useState } from "react";
import { Link, useNavigate } from "react-router-dom";
import {
  Disc3,
  FolderOpen,
  Loader2,
  Play,
  RefreshCw,
  Search,
  Sparkles,
  Tags,
  X,
} from "lucide-react";
import { getAdapters } from "../adapters";
import { CoverArt, MosaicCover } from "../components/CoverArt";
import { TrackFormatBadge } from "../components/FormatBadge";
import { SelectionBar } from "../components/SelectionBar";
import { TagBar } from "../components/TagBar";
import { TrackList } from "../components/TrackList";
import { useLibraryStore } from "../stores/libraryStore";
import { usePlayerStore } from "../stores/playerStore";
import { useTagStore } from "../stores/tagStore";
import { useToastStore } from "../stores/toastStore";
import { useTrackSortStore } from "../stores/trackSortStore";
import type { Track, PlaylistSummary } from "../types/library";
import { filterByTags } from "../utils/filterByTags";
import { formatBytes, formatDuration, formatTotalRuntime } from "../utils/format";
import { countFormats, filterTracks, type FormatFilter } from "../utils/trackFilters";

type CrateSort = "updated" | "tracks" | "name" | "lossless";

export function ListenPage() {
  const navigate = useNavigate();
  const { library, desktopShell } = getAdapters();
  const pushToast = useToastStore((s) => s.push);

  const roots = useLibraryStore((s) => s.roots);
  const selectedRootKey = useLibraryStore((s) => s.selectedRootKey);
  const playlists = useLibraryStore((s) => s.playlists);
  const loadingPlaylists = useLibraryStore((s) => s.loadingPlaylists);
  const loadingRoots = useLibraryStore((s) => s.loadingRoots);
  const rescanning = useLibraryStore((s) => s.rescanning);
  const error = useLibraryStore((s) => s.error);
  const initLibrary = useLibraryStore((s) => s.init);
  const selectRoot = useLibraryStore((s) => s.selectRoot);
  const rescan = useLibraryStore((s) => s.rescan);
  const allTracks = useLibraryStore((s) => s.allTracks);
  const loadingAllTracks = useLibraryStore((s) => s.loadingAllTracks);
  const loadAllTracks = useLibraryStore((s) => s.loadAllTracks);
  const patchAllTracks = useLibraryStore((s) => s.patchAllTracks);

  // The tag results show in stream view, which follows the sort chosen in a table view.
  const trackSort = useTrackSortStore((s) => s.sort);
  const tags = useTagStore((s) => s.tags);
  const selectedTagIds = useTagStore((s) => s.selectedTagIds);
  const tagScope = useTagStore((s) => s.scope);
  const tagFilterActive = selectedTagIds.length > 0;

  const playTrack = usePlayerStore((s) => s.playTrack);
  const currentTrack = usePlayerStore((s) => s.currentTrack);
  const playerStatus = usePlayerStore((s) => s.status);

  const [query, setQuery] = useState("");
  const [sort, setSort] = useState<CrateSort>("updated");
  const [formatFilter, setFormatFilter] = useState<FormatFilter>("all");
  const [matchingTracks, setMatchingTracks] = useState<Track[]>([]);
  const [searchingTracks, setSearchingTracks] = useState(false);
  const [startingPlaylistId, setStartingPlaylistId] = useState<string | null>(null);
  const [selectedIds, setSelectedIds] = useState<Set<string>>(() => new Set());

  // Instant debounced track search across the active library root. While the tag filter is
  // set, the search box filters the tag results instead.
  useEffect(() => {
    const trimmed = query.trim();
    if (trimmed.length < 2 || tagFilterActive) {
      setMatchingTracks([]);
      setSearchingTracks(false);
      return;
    }
    setSearchingTracks(true);
    let cancelled = false;
    const timer = window.setTimeout(() => {
      void library
        .searchTracks(trimmed, selectedRootKey)
        .then((tracks) => {
          if (!cancelled) {
            setMatchingTracks(tracks.slice(0, 20));
            setSearchingTracks(false);
          }
        })
        .catch(() => {
          if (!cancelled) {
            setMatchingTracks([]);
            setSearchingTracks(false);
          }
        });
    }, 200);
    return () => {
      cancelled = true;
      window.clearTimeout(timer);
    };
  }, [library, query, selectedRootKey, tagFilterActive]);

  useEffect(() => {
    if (tagFilterActive && allTracks === null) void loadAllTracks();
  }, [tagFilterActive, allTracks, loadAllTracks]);

  /** Tag filter results. "This view" is the selected library root, "Library" both roots. */
  const taggedTracks = useMemo(() => {
    if (!tagFilterActive || !allTracks) return [];
    const scoped =
      tagScope === "library"
        ? allTracks
        : allTracks.filter((track) => track.root_key === selectedRootKey);
    return filterByTags(scoped, selectedTagIds);
  }, [tagFilterActive, allTracks, tagScope, selectedRootKey, selectedTagIds]);

  const tagFormatCounts = useMemo(() => countFormats(taggedTracks), [taggedTracks]);

  /** The tag results after the text filter, format filter and the track sort. */
  const shownTaggedTracks = useMemo(
    () => filterTracks(taggedTracks, query, formatFilter, trackSort, tags),
    [taggedTracks, query, formatFilter, trackSort, tags]
  );

  const selectedTracks = useMemo(
    () => shownTaggedTracks.filter((track) => selectedIds.has(track.id)),
    [shownTaggedTracks, selectedIds]
  );

  const filteredPlaylists = useMemo(() => {
    const q = query.trim().toLowerCase();
    const list = q
      ? playlists.filter(
          (pl) =>
            pl.name.toLowerCase().includes(q) || pl.rel_path.toLowerCase().includes(q)
        )
      : [...playlists];

    list.sort((a, b) => {
      switch (sort) {
        case "tracks":
          return b.track_count - a.track_count || a.name.localeCompare(b.name);
        case "name":
          return a.name.localeCompare(b.name);
        case "lossless":
          return b.lossless_pct - a.lossless_pct || b.track_count - a.track_count;
        case "updated":
        default: {
          const ua = a.updated_at ?? "";
          const ub = b.updated_at ?? "";
          if (ub !== ua) return ub.localeCompare(ua);
          return b.track_count - a.track_count;
        }
      }
    });
    return list;
  }, [playlists, query, sort]);

  const totals = useMemo(() => {
    let tracks = 0;
    let duration = 0;
    let lossless = 0;
    for (const pl of playlists) {
      tracks += pl.track_count;
      duration += pl.total_duration_secs;
      lossless += pl.lossless_count;
    }
    return {
      tracks,
      duration,
      losslessPct: tracks > 0 ? Math.round((lossless / tracks) * 100) : 0,
    };
  }, [playlists]);

  const handleQuickPlayPlaylist = async (
    e: React.MouseEvent,
    playlist: PlaylistSummary
  ) => {
    e.preventDefault();
    e.stopPropagation();
    setStartingPlaylistId(playlist.id);
    try {
      const detail = await library.getPlaylist(playlist.id);
      if (detail.tracks.length === 0) {
        pushToast(`"${playlist.name}" has no playable audio files`, "warning");
        return;
      }
      await playTrack(detail.tracks[0], detail.tracks);
    } catch (err) {
      pushToast(
        err instanceof Error ? err.message : "Failed to load playlist tracks",
        "error"
      );
    } finally {
      setStartingPlaylistId(null);
    }
  };

  const handlePickLocalFolder = async () => {
    try {
      const picked = await desktopShell.pickFolder();
      if (!picked) return;
      await desktopShell.setLibraryRoot(picked);
      pushToast(`Dest root set to ${picked}`, "success");
      await initLibrary();
    } catch (err) {
      pushToast(err instanceof Error ? err.message : "Could not change folder", "error");
    }
  };

  const isLoading = loadingRoots || loadingPlaylists;
  const selectedRoot = roots.find((root) => root.key === selectedRootKey) ?? null;
  const selectedRootLabel = selectedRoot?.label ?? selectedRootKey;

  return (
    <div className="mx-auto max-w-7xl space-y-6">
      <TagBar />
      {/* Header + Root Switcher */}
      <div className="flex flex-col gap-4 lg:flex-row lg:items-end lg:justify-between">
        <div>
          <div className="flex items-center gap-2 text-[11px] font-medium tracking-[0.14em] text-[#FF5500] uppercase">
            <Disc3 className="h-3.5 w-3.5" />
            Local Library
          </div>
          <h1 className="mt-1 text-2xl font-bold tracking-tight text-[#F4F4F7]">
            Crates &amp; Playlists
          </h1>
          <p className="mt-1 font-mono text-xs text-[#66667A] tabular-nums">
            {playlists.length} crates · {totals.tracks.toLocaleString()} tracks ·{" "}
            {formatTotalRuntime(totals.duration)}
            {totals.losslessPct > 0 && (
              <span className="ml-2 text-[#2DD4BF]">{totals.losslessPct}% lossless</span>
            )}
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2.5">
          {/* Root Switcher Pills */}
          {roots.length > 0 && (
            <div className="inline-flex items-center rounded-lg border border-white/[0.07] bg-[#121216] p-1">
              {roots.map((root) => {
                const active = root.key === selectedRootKey;
                return (
                  <button
                    key={root.key}
                    type="button"
                    onClick={() => void selectRoot(root.key)}
                    className={`rounded-md px-3 py-1.5 text-xs font-medium transition-colors ${
                      active
                        ? "bg-[#24242E] text-[#F4F4F7] shadow-sm ring-1 ring-white/[0.08]"
                        : "text-[#66667A] hover:text-[#A1A1B2]"
                    }`}
                    title={root.path ?? root.label}
                  >
                    {root.label}
                    {!root.available && (
                      <span className="ml-1.5 text-[10px] text-[#F59E0B]">(offline)</span>
                    )}
                  </button>
                );
              })}
            </div>
          )}

          <button
            type="button"
            onClick={() => void handlePickLocalFolder()}
            className="inline-flex items-center gap-1.5 rounded-lg border border-white/[0.08] bg-[#18181E] px-3 py-2 text-xs font-medium text-[#A1A1B2] transition-colors hover:border-white/[0.15] hover:text-[#F4F4F7]"
          >
            <FolderOpen className="h-3.5 w-3.5 text-[#2DD4BF]" />
            Choose Folder
          </button>

          <button
            type="button"
            onClick={() => void rescan()}
            disabled={rescanning}
            className="inline-flex items-center gap-1.5 rounded-lg border border-white/[0.08] bg-[#18181E] px-3 py-2 text-xs font-medium text-[#A1A1B2] transition-colors hover:border-white/[0.15] hover:text-[#F4F4F7] disabled:opacity-50"
          >
            <RefreshCw className={`h-3.5 w-3.5 ${rescanning ? "animate-spin text-[#FF5500]" : ""}`} />
            {rescanning ? "Scanning..." : "Rescan"}
          </button>
        </div>
      </div>

      {/* Filter & Sort Bar */}
      <div className="flex flex-col gap-3 sm:flex-row sm:items-center">
        <div className="relative flex-1">
          <Search className="pointer-events-none absolute top-1/2 left-3.5 h-4 w-4 -translate-y-1/2 text-[#66667A]" />
          <input
            type="text"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder={
              tagFilterActive
                ? "Filter tagged tracks..."
                : "Filter crates or search any track, artist, album..."
            }
            className="w-full rounded-xl border border-white/[0.08] bg-[#18181E] py-2.5 pr-9 pl-10 text-sm text-[#F4F4F7] placeholder:text-[#66667A] transition-colors focus:border-[#FF5500]/50 focus:outline-none"
          />
          {query && (
            <button
              type="button"
              onClick={() => setQuery("")}
              className="absolute top-1/2 right-3 -translate-y-1/2 rounded p-0.5 text-[#66667A] hover:text-[#F4F4F7]"
              aria-label="Clear search"
            >
              <X className="h-3.5 w-3.5" />
            </button>
          )}
        </div>

        {tagFilterActive ? (
          <div className="inline-flex items-center rounded-xl border border-white/[0.07] bg-[#121216] p-1">
            {(
              [
                ["all", `All (${tagFormatCounts.all})`],
                ["flac", `FLAC (${tagFormatCounts.flac})`],
                ["mp3", `MP3 (${tagFormatCounts.mp3})`],
                ["other", `AIFF/Other (${tagFormatCounts.other})`],
              ] as const
            ).map(([key, label]) => (
              <button
                key={key}
                type="button"
                onClick={() => setFormatFilter(key)}
                className={`rounded-lg px-2.5 py-1.5 font-mono text-[11px] font-medium tabular-nums transition-colors ${
                  formatFilter === key
                    ? "bg-[#24242E] text-[#F4F4F7]"
                    : "text-[#66667A] hover:text-[#A1A1B2]"
                }`}
              >
                {label}
              </button>
            ))}
          </div>
        ) : (
          <select
            value={sort}
            onChange={(e) => setSort(e.target.value as CrateSort)}
            aria-label="Sort playlists"
            className="rounded-xl border border-white/[0.08] bg-[#18181E] px-3.5 py-2.5 text-xs font-medium text-[#A1A1B2] focus:border-[#FF5500]/50 focus:outline-none"
          >
            <option value="updated">Recently Updated</option>
            <option value="tracks">Most Tracks</option>
            <option value="name">Name A–Z</option>
            <option value="lossless">Highest Lossless %</option>
          </select>
        )}
      </div>

      {/* Inline Instant Track Search Results */}
      {query.trim().length >= 2 && !tagFilterActive && (
        <section className="rounded-xl border border-white/[0.08] bg-[#18181E] p-4">
          <div className="mb-3 flex items-center justify-between">
            <h2 className="flex items-center gap-2 text-xs font-semibold tracking-wider text-[#A1A1B2] uppercase">
              <Sparkles className="h-3.5 w-3.5 text-[#FF5500]" />
              Matching Tracks
              {!searchingTracks && (
                <span className="font-mono text-[#66667A] tabular-nums">
                  ({matchingTracks.length})
                </span>
              )}
            </h2>
            {searchingTracks && <Loader2 className="h-3.5 w-3.5 animate-spin text-[#FF5500]" />}
          </div>

          {!searchingTracks && matchingTracks.length === 0 ? (
            <p className="py-3 text-xs text-[#66667A]">
              No individual tracks matched &ldquo;{query.trim()}&rdquo;
            </p>
          ) : (
            <div className="grid grid-cols-1 gap-1.5 md:grid-cols-2">
              {matchingTracks.map((track) => {
                const isCurrent = currentTrack?.id === track.id;
                return (
                  <div
                    key={track.id}
                    className={`group flex items-center gap-3 rounded-lg p-2 transition-colors ${
                      isCurrent
                        ? "bg-[#FF5500]/12 ring-1 ring-inset ring-[#FF5500]/30"
                        : "hover:bg-[#202028]"
                    }`}
                  >
                    <button
                      type="button"
                      onClick={() => void playTrack(track, matchingTracks)}
                      className="relative flex h-10 w-10 flex-shrink-0 items-center justify-center overflow-hidden rounded-md"
                      title={`Play ${track.title}`}
                    >
                      <CoverArt
                        trackId={track.id}
                        hasArtwork={track.has_artwork}
                        seed={`${track.artist}-${track.title}`}
                        className="h-10 w-10 rounded-md"
                      />
                      <span className="absolute inset-0 flex items-center justify-center bg-black/55 opacity-0 transition-opacity group-hover:opacity-100">
                        <Play className="h-4 w-4 fill-current text-white" />
                      </span>
                    </button>
                    <div className="min-w-0 flex-1">
                      <button
                        type="button"
                        onClick={() => void playTrack(track, matchingTracks)}
                        className="block w-full truncate text-left text-xs font-semibold text-[#F4F4F7] hover:text-[#FF6B1A]"
                      >
                        {track.title}
                      </button>
                      <div className="mt-0.5 flex items-center gap-2 text-[11px] text-[#66667A]">
                        <span className="truncate text-[#A1A1B2]">{track.artist}</span>
                        {track.playlist_id && track.playlist_name && (
                          <button
                            type="button"
                            onClick={() =>
                              navigate(`/listen/${encodeURIComponent(track.playlist_id)}`)
                            }
                            className="truncate rounded bg-white/[0.05] px-1.5 py-0.5 text-[10px] hover:text-[#F4F4F7]"
                          >
                            {track.playlist_name}
                          </button>
                        )}
                      </div>
                    </div>
                    <div className="flex flex-shrink-0 items-center gap-2">
                      <TrackFormatBadge track={track} compact />
                      <span className="font-mono text-[11px] text-[#66667A] tabular-nums">
                        {formatDuration(track.duration_secs)}
                      </span>
                    </div>
                  </div>
                );
              })}
            </div>
          )}
        </section>
      )}

      {/* Error Banner */}
      {error && (
        <div className="rounded-xl border border-[#F59E0B]/25 bg-[#18181E] p-5 text-sm">
          <div className="flex items-center justify-between gap-4">
            <div>
              <p className="font-semibold text-[#F4F4F7]">Could not load music library</p>
              <p className="mt-1 text-xs text-[#A1A1B2]">{error}</p>
            </div>
            <button
              type="button"
              onClick={() => void initLibrary()}
              className="rounded-lg bg-[#FF5500] px-3.5 py-2 text-xs font-semibold text-white hover:bg-[#FF6B1A]"
            >
              Retry
            </button>
          </div>
        </div>
      )}

      {/* Tag filter results replace the crate grid while any custom tag is selected */}
      {tagFilterActive ? (
        <section className="space-y-3">
          <h2 className="flex items-center gap-2 text-xs font-semibold tracking-wider text-[#A1A1B2] uppercase">
            <Tags className="h-3.5 w-3.5 text-[#FF5500]" />
            {tagScope === "library" ? "Tagged across library" : `Tagged in ${selectedRootLabel}`}
            {allTracks && (
              <span className="font-mono text-[#66667A] tabular-nums">
                ({shownTaggedTracks.length})
              </span>
            )}
          </h2>
          {loadingAllTracks && allTracks === null ? (
            <div className="flex items-center justify-center py-14">
              <Loader2 className="h-5 w-5 animate-spin text-[#FF5500]" />
            </div>
          ) : taggedTracks.length === 0 ? (
            <div className="rounded-xl border border-dashed border-white/[0.1] bg-[#18181E]/50 px-6 py-14 text-center">
              <p className="text-sm font-medium text-[#F4F4F7]">No tracks have these tags</p>
              {tagScope === "view" && (
                <p className="mt-1 text-xs text-[#66667A]">
                  Switch the scope to Library to search both library roots.
                </p>
              )}
            </div>
          ) : shownTaggedTracks.length === 0 ? (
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
                  onTracksChanged={patchAllTracks}
                />
              )}
              <TrackList
                tracks={shownTaggedTracks}
                viewMode="stream"
                selectedIds={selectedIds}
                onSelectionChange={setSelectedIds}
                onTracksChanged={patchAllTracks}
              />
            </>
          )}
        </section>
      ) : isLoading && playlists.length === 0 ? (
        <div className="grid grid-cols-2 gap-4 sm:grid-cols-3 lg:grid-cols-4 xl:grid-cols-5">
          {Array.from({ length: 10 }).map((_, idx) => (
            <div
              key={idx}
              className="animate-pulse rounded-xl border border-white/[0.06] bg-[#18181E] p-3"
            >
              <div className="aspect-square w-full rounded-lg bg-[#202028]" />
              <div className="mt-3 h-4 w-3/4 rounded bg-[#202028]" />
              <div className="mt-2 h-3 w-1/2 rounded bg-[#202028]" />
            </div>
          ))}
        </div>
      ) : filteredPlaylists.length === 0 ? (
        <div className="rounded-xl border border-dashed border-white/[0.1] bg-[#18181E]/50 px-6 py-16 text-center">
          <Disc3 className="mx-auto h-10 w-10 text-[#66667A]" />
          <p className="mt-3 text-sm font-semibold text-[#F4F4F7]">
            {query
              ? "No crates match your filter"
              : roots.length === 0
                ? "No library root configured"
                : selectedRoot && !selectedRoot.available
                  ? "Library root is unavailable"
                  : "No crates found"}
          </p>
          <p className="mt-1 text-xs text-[#66667A]">
            {query
              ? "Try clearing the search box or switching library roots."
              : roots.length === 0
                ? "Choose a folder or configure a dest root in Settings to browse your crates."
                : selectedRoot && !selectedRoot.available
                  ? "Check that the folder exists and its volume is mounted, then click Rescan."
                  : "Add audio folders to this library root and click Rescan."}
          </p>
          {!query && roots.length === 0 && (
            <div className="mt-4">
              <Link
                to="/settings"
                className="inline-flex items-center gap-1.5 rounded-lg border border-white/[0.08] bg-[#202028] px-3.5 py-2 text-xs font-medium text-[#F4F4F7] transition-colors hover:bg-[#282834]"
              >
                Open Settings
              </Link>
            </div>
          )}
        </div>
      ) : (
        /* Crate Grid */
        <div className="grid grid-cols-2 gap-4 sm:grid-cols-3 lg:grid-cols-4 xl:grid-cols-5">
          {filteredPlaylists.map((playlist) => {
            const isPlayingThis =
              playerStatus === "playing" && currentTrack?.playlist_id === playlist.id;
            const isStarting = startingPlaylistId === playlist.id;

            return (
              <Link
                key={playlist.id}
                to={`/listen/${encodeURIComponent(playlist.id)}`}
                className={`group relative flex flex-col rounded-xl border p-3 transition-all duration-200 ${
                  isPlayingThis
                    ? "border-[#FF5500]/45 bg-[#1D181A] shadow-lg shadow-[#FF5500]/10"
                    : "border-white/[0.07] bg-[#18181E] hover:border-white/[0.15] hover:bg-[#202028]"
                }`}
              >
                <div className="relative">
                  <MosaicCover
                    trackIds={playlist.artwork_track_ids}
                    seed={`${playlist.root_key}:${playlist.name}`}
                    className="aspect-square w-full rounded-lg shadow-lg"
                  />

                  {/* Top-left Lossless Badge */}
                  {playlist.lossless_pct > 0 && (
                    <span className="absolute top-2 left-2 rounded-md bg-[#0C0C0E]/85 px-2 py-0.5 font-mono text-[10px] font-semibold text-[#2DD4BF] tabular-nums backdrop-blur-md ring-1 ring-[#2DD4BF]/30">
                      {playlist.lossless_pct}% FLAC
                    </span>
                  )}

                  {/* Bottom-right Play Overlay Button */}
                  <button
                    type="button"
                    onClick={(e) => void handleQuickPlayPlaylist(e, playlist)}
                    disabled={isStarting}
                    aria-label={`Play ${playlist.name}`}
                    className={`absolute right-2.5 bottom-2.5 flex h-11 w-11 items-center justify-center rounded-full bg-[#FF5500] text-white shadow-xl shadow-black/50 transition-all duration-200 hover:scale-105 hover:bg-[#FF6B1A] ${
                      isPlayingThis
                        ? "translate-y-0 opacity-100"
                        : "translate-y-2 opacity-0 group-hover:translate-y-0 group-hover:opacity-100"
                    }`}
                  >
                    {isStarting ? (
                      <Loader2 className="h-4.5 w-4.5 animate-spin" />
                    ) : (
                      <Play className="h-5 w-5 translate-x-0.5 fill-current" />
                    )}
                  </button>
                </div>

                <div className="mt-3 min-w-0 flex-1">
                  <h3
                    className="truncate text-sm font-semibold text-[#F4F4F7] group-hover:text-white"
                    title={playlist.name}
                  >
                    {playlist.name}
                  </h3>
                  <div className="mt-1 flex items-center justify-between gap-2 font-mono text-[11px] text-[#66667A] tabular-nums">
                    <span>
                      {playlist.track_count} {playlist.track_count === 1 ? "track" : "tracks"}
                    </span>
                    <span>{formatTotalRuntime(playlist.total_duration_secs)}</span>
                  </div>
                  {playlist.total_size_bytes > 0 && (
                    <p className="mt-0.5 font-mono text-[10px] text-[#66667A]/80 tabular-nums">
                      {formatBytes(playlist.total_size_bytes)}
                    </p>
                  )}
                </div>
              </Link>
            );
          })}
        </div>
      )}
    </div>
  );
}
