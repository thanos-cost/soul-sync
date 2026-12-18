import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Link, useLocation, useParams, useSearchParams } from "react-router-dom";
import {
  ArrowLeft,
  Check,
  Download,
  FolderOpen,
  Loader2,
  Package,
  Search,
  X,
} from "lucide-react";
import { ApiRequestError, getAdapters } from "../adapters";
import { FormatBadge } from "../components/FormatBadge";
import { OfflineBanner } from "../components/OfflineBanner";
import { StatusBadge } from "../components/StatusBadge";
import { useEngineEvents } from "../hooks/useEngineEvents";
import { useEngineStore } from "../stores/engineStore";
import { useToastStore } from "../stores/toastStore";
import type { PeerFolderFile, SearchResponse, SearchResultItem } from "../types/sync";
import {
  extractFolderBasename,
  extractSoulseekDirectory,
  isAudioFile,
} from "../utils/format";

interface LocationState {
  artist?: string;
  title?: string;
  status?: string;
  sourceId?: number;
}

const TIER_ORDER = [0, 1, 2, 3, 4] as const;
const TIER_NAMES: Record<number, string> = {
  0: "FLAC",
  1: "Lossless",
  2: "MP3 320",
  3: "MP3",
  4: "Other",
};

type ResultSort = "quality" | "speed" | "size" | "slot" | "file";

interface FolderDrawerState {
  username: string;
  directory: string;
  loading: boolean;
  files: PeerFolderFile[];
  error?: string;
}

function formatManualSearchError(
  err: unknown,
  fallback: string,
  rateLimitSubject: "search requests" | "download requests" = "search requests"
): string {
  if (err instanceof ApiRequestError && err.status === 429) {
    const trimmed = err.message.trim();
    if (
      !trimmed ||
      /^request failed \(429\)$/i.test(trimmed) ||
      /^too many requests$/i.test(trimmed) ||
      trimmed.toLowerCase().includes("unavailable")
    ) {
      return `Soulseek is rate limiting ${rateLimitSubject}. Wait a moment and try again.`;
    }
    return trimmed;
  }
  return err instanceof Error && err.message ? err.message : fallback;
}

export function ManualSearchPage() {
  const { songId: rawSongId } = useParams<{ songId: string }>();
  const songId = rawSongId ?? "";
  const [searchParams] = useSearchParams();
  const location = useLocation();
  const navState = (location.state as LocationState | null) ?? null;

  const pushToast = useToastStore((s) => s.push);

  useEngineEvents();
  const engineStatus = useEngineStore((s) => s.status);
  const engineError = useEngineStore((s) => s.error);
  const builtInEngine = useEngineStore((s) => s.builtInEngine);
  const waitingForEngineStatus = engineStatus === null && engineError === null;

  const initialQuery =
    searchParams.get("q") ??
    [navState?.artist, navState?.title].filter(Boolean).join(" ").trim();

  const [queryInput, setQueryInput] = useState(initialQuery);
  const [songMeta, setSongMeta] = useState<{
    artist?: string;
    title?: string;
    status?: string;
  }>({
    artist: navState?.artist,
    title: navState?.title,
    status: navState?.status,
  });

  const [results, setResults] = useState<SearchResultItem[]>([]);
  const [searching, setSearching] = useState(false);
  const [hasSearched, setHasSearched] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const searchSeqRef = useRef(0);
  const searchingRef = useRef(false);
  const activeSearchRef = useRef<{
    key: string;
    promise: Promise<SearchResponse>;
  } | null>(null);

  const [tierFilter, setTierFilter] = useState<number | "all">("all");
  const [sortBy, setSortBy] = useState<ResultSort>("quality");
  const [queuedKeys, setQueuedKeys] = useState<Record<string, boolean>>({});
  const [enqueuingKey, setEnqueuingKey] = useState<string | null>(null);

  const [folderModal, setFolderModal] = useState<FolderDrawerState | null>(null);
  const [enqueuingFolder, setEnqueuingFolder] = useState(false);
  const [folderQueued, setFolderQueued] = useState(false);

  const runSearch = useCallback(
    async (overrideQuery?: string, options?: { joinActive?: boolean }) => {
      if (waitingForEngineStatus || !builtInEngine || !songId) return;
      if (!options?.joinActive && searchingRef.current) return;

      const normalizedQuery = overrideQuery?.trim() || undefined;
      const searchKey = `${songId}::${normalizedQuery ?? ""}`;
      const existing = activeSearchRef.current;

      let promise: Promise<SearchResponse>;
      if (options?.joinActive && existing && existing.key === searchKey) {
        promise = existing.promise;
      } else {
        const started = getAdapters().syncApi.searchSong(songId, normalizedQuery);
        activeSearchRef.current = { key: searchKey, promise: started };
        const clearIfCurrent = () => {
          if (activeSearchRef.current?.promise === started) {
            activeSearchRef.current = null;
          }
        };
        started.then(clearIfCurrent, clearIfCurrent);
        promise = started;
      }

      const seq = ++searchSeqRef.current;
      searchingRef.current = true;
      setSearching(true);
      setError(null);
      setHasSearched(true);
      try {
        const res = await promise;
        if (seq !== searchSeqRef.current) return;
        setResults(res.results);
        if (res.song) {
          setSongMeta((prev) => ({
            artist: res.song?.artist ?? prev.artist,
            title: res.song?.title ?? prev.title,
            status: res.song?.status ?? prev.status,
          }));
        }
        if (res.query && !normalizedQuery) {
          setQueryInput(res.query);
        }
      } catch (err) {
        if (seq !== searchSeqRef.current) return;
        setResults([]);
        setError(formatManualSearchError(err, "Soulseek search failed"));
      } finally {
        if (seq === searchSeqRef.current) {
          searchingRef.current = false;
          setSearching(false);
        }
      }
    },
    [builtInEngine, songId, waitingForEngineStatus]
  );

  // Invalidate any in-flight search (including manually submitted ones) when leaving the page.
  useEffect(() => {
    return () => {
      searchSeqRef.current += 1;
      searchingRef.current = false;
    };
  }, []);

  // Reset song-scoped UI state when switching to a different song without unmounting.
  const previousSongIdRef = useRef(songId);
  useEffect(() => {
    if (previousSongIdRef.current === songId) return;
    previousSongIdRef.current = songId;
    setQueryInput(initialQuery);
    setSongMeta({
      artist: navState?.artist,
      title: navState?.title,
      status: navState?.status,
    });
    setResults([]);
    setError(null);
    setHasSearched(false);
    setQueuedKeys({});
    setFolderModal(null);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [songId]);

  // Run initial search once engine status settles and when songId or the engine switch changes.
  useEffect(() => {
    if (waitingForEngineStatus || !builtInEngine || !songId) return;
    void runSearch(initialQuery || undefined, { joinActive: true });
    return () => {
      searchSeqRef.current += 1;
      searchingRef.current = false;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [builtInEngine, songId, waitingForEngineStatus]);

  const tierCounts = useMemo(() => {
    const counts: Record<number, number> = { 0: 0, 1: 0, 2: 0, 3: 0, 4: 0 };
    for (const r of results) {
      counts[r.tier] = (counts[r.tier] ?? 0) + 1;
    }
    return counts;
  }, [results]);

  const groupedResults = useMemo(() => {
    const filtered =
      tierFilter === "all" ? results : results.filter((r) => r.tier === tierFilter);

    const sortList = (items: SearchResultItem[]) =>
      [...items].sort((a, b) => {
        switch (sortBy) {
          case "speed":
            return (b.upload_speed || 0) - (a.upload_speed || 0);
          case "size":
            return b.size - a.size;
          case "slot":
            return Number(b.has_free_slot) - Number(a.has_free_slot) || b.upload_speed - a.upload_speed;
          case "file":
            return a.basename.localeCompare(b.basename);
          case "quality":
          default:
            return (
              a.tier - b.tier ||
              Number(b.has_free_slot) - Number(a.has_free_slot) ||
              (b.upload_speed || 0) - (a.upload_speed || 0)
            );
        }
      });

    const groups: Array<{ tier: number; label: string; items: SearchResultItem[] }> = [];
    for (const t of TIER_ORDER) {
      const bucket = filtered.filter((r) => r.tier === t);
      if (bucket.length > 0) {
        groups.push({
          tier: t,
          label: TIER_NAMES[t] ?? "Other",
          items: sortList(bucket),
        });
      }
    }
    return groups;
  }, [results, sortBy, tierFilter]);

  const handleEnqueueSingle = async (
    username: string,
    filename: string,
    size: number
  ) => {
    const key = `${username}::${filename}`;
    setEnqueuingKey(key);
    try {
      const res = await getAdapters().syncApi.enqueueSearchResult(songId, {
        username,
        filename,
        size,
      });
      setQueuedKeys((prev) => ({ ...prev, [key]: true }));
      setSongMeta((prev) => ({ ...prev, status: "queued" }));
      pushToast(res.message ?? "Enqueued file for download", "success");
    } catch (err) {
      pushToast(
        formatManualSearchError(err, "Failed to enqueue file", "download requests"),
        "error"
      );
    } finally {
      setEnqueuingKey(null);
    }
  };

  const handleOpenFolder = async (item: SearchResultItem) => {
    const directory = item.directory || extractSoulseekDirectory(item.filename);
    setFolderQueued(false);
    setFolderModal({
      username: item.username,
      directory,
      loading: true,
      files: [],
    });
    try {
      const res = await getAdapters().syncApi.browsePeerFolder(
        songId,
        item.username,
        directory
      );
      setFolderModal({
        username: item.username,
        directory,
        loading: false,
        files: res.files,
      });
    } catch (err) {
      setFolderModal({
        username: item.username,
        directory,
        loading: false,
        files: [],
        error: err instanceof Error ? err.message : "Failed to browse peer folder",
      });
    }
  };

  const downloadableFolderFiles = useMemo(() => {
    if (!folderModal) return [];
    return folderModal.files.filter((f) => f.size > 0 && isAudioFile(f.filename, f.extension));
  }, [folderModal]);

  const handleEnqueueEntireFolder = async () => {
    if (!folderModal || folderModal.files.length === 0) return;
    if (downloadableFolderFiles.length === 0) {
      pushToast("No downloadable audio files (size > 0) found in this folder", "warning");
      return;
    }
    setEnqueuingFolder(true);
    try {
      const res = await getAdapters().syncApi.enqueuePeerFolder(songId, {
        username: folderModal.username,
        files: downloadableFolderFiles.map((f) => ({ filename: f.filename, size: f.size })),
      });
      setFolderQueued(true);
      setSongMeta((prev) => ({ ...prev, status: "downloading" }));
      pushToast(
        res.message ??
          `Queued entire album folder (${res.count ?? downloadableFolderFiles.length} audio files)`,
        "success"
      );
    } catch (err) {
      pushToast(
        formatManualSearchError(err, "Failed to enqueue album folder", "download requests"),
        "error"
      );
    } finally {
      setEnqueuingFolder(false);
    }
  };

  const backHref = navState?.sourceId ? `/sources/${navState.sourceId}` : "/sources";

  return (
    <div className="mx-auto max-w-7xl space-y-6">
      <Link
        to={backHref}
        className="inline-flex items-center gap-1.5 text-xs font-medium text-[#A1A1B2] hover:text-[#F4F4F7]"
      >
        <ArrowLeft className="h-3.5 w-3.5" />
        Back to Source
      </Link>

      {/* Header */}
      <div>
        <div className="flex items-center gap-2 text-[11px] font-medium tracking-[0.14em] text-[#FF5500] uppercase">
          <Search className="h-3.5 w-3.5" />
          Manual Soulseek Search
        </div>
        <div className="mt-1 flex flex-wrap items-center gap-3">
          <h1 className="text-2xl font-bold tracking-tight text-[#F4F4F7]">
            {songMeta.artist || songMeta.title
              ? `${songMeta.artist ? `${songMeta.artist} — ` : ""}${songMeta.title ?? songId}`
              : songId}
          </h1>
          {songMeta.status && <StatusBadge status={songMeta.status} />}
        </div>
        <p className="mt-1 font-mono text-[11px] text-[#66667A]">ID: {songId}</p>
      </div>

      {!builtInEngine ? (
        <OfflineBanner />
      ) : (
        <>
          {/* Custom Query Form */}
          <form
            onSubmit={(e) => {
              e.preventDefault();
              void runSearch(queryInput.trim() || undefined);
            }}
            className="flex flex-col gap-3 sm:flex-row"
          >
            <div className="relative flex-1">
              <Search className="pointer-events-none absolute top-1/2 left-3.5 h-4 w-4 -translate-y-1/2 text-[#66667A]" />
              <input
                type="text"
                value={queryInput}
                onChange={(e) => setQueryInput(e.target.value)}
                placeholder="Override Soulseek search query (e.g. Artist Title FLAC)..."
                className="w-full rounded-xl border border-white/[0.08] bg-[#18181E] py-2.5 pr-4 pl-10 text-sm text-[#F4F4F7] placeholder:text-[#66667A] focus:border-[#FF5500]/50 focus:outline-none"
              />
            </div>
            <button
              type="submit"
              disabled={searching || waitingForEngineStatus}
              className="inline-flex items-center justify-center gap-2 rounded-xl bg-[#FF5500] px-5 py-2.5 text-xs font-semibold text-white shadow-lg shadow-[#FF5500]/20 transition-colors hover:bg-[#FF6B1A] disabled:opacity-50"
            >
              {searching ? (
                <Loader2 className="h-4 w-4 animate-spin" />
              ) : (
                <Search className="h-4 w-4" />
              )}
              {searching ? "Searching Peers..." : "Search Soulseek"}
            </button>
          </form>

          {error && (
            <div
              role="alert"
              className="rounded-xl border border-[#F43F5E]/30 bg-[#F43F5E]/10 px-4 py-3 text-xs text-[#FB7185]"
            >
              {error}
            </div>
          )}

          {/* Animated Searching State */}
          {searching ? (
            <div className="rounded-xl border border-white/[0.07] bg-[#18181E] px-6 py-16 text-center">
              <div className="mx-auto mb-4 flex h-12 items-end justify-center gap-1">
                {[0, 0.1, 0.2, 0.3, 0.15, 0.25, 0.35, 0.05, 0.2].map((delay, i) => (
                  <span
                    key={i}
                    className={`eq-bar h-full w-1.5 rounded-full ${
                      i < 4 ? "bg-[#FF5500]" : i < 7 ? "bg-[#2DD4BF]" : "bg-[#60A5FA]"
                    }`}
                    style={{ animationDelay: `${delay}s` }}
                  />
                ))}
              </div>
              <p className="text-sm font-semibold text-[#F4F4F7]">
                Digging through Soulseek peers...
              </p>
              <p className="mt-1 text-xs text-[#66667A]">
                Collecting FLAC and high-bitrate candidates (typically 10–15 seconds)
              </p>
            </div>
          ) : hasSearched && results.length === 0 && !error ? (
            <div className="rounded-xl border border-dashed border-white/[0.1] bg-[#18181E]/50 px-6 py-16 text-center">
              <Search className="mx-auto h-9 w-9 text-[#66667A]" />
              <p className="mt-3 text-sm font-semibold text-[#F4F4F7]">Nothing in the crates</p>
              <p className="mt-1 text-xs text-[#66667A]">
                No peers returned matching audio files. Try simplifying the query above.
              </p>
            </div>
          ) : results.length > 0 ? (
            <>
              {/* Tier Filter Pills & Sort Controls */}
              <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
                <div className="flex flex-wrap items-center gap-1.5 rounded-xl border border-white/[0.07] bg-[#121216] p-1">
                  <button
                    type="button"
                    onClick={() => setTierFilter("all")}
                    className={`rounded-lg px-3 py-1 font-mono text-[11px] font-medium tabular-nums transition-colors ${
                      tierFilter === "all"
                        ? "bg-[#24242E] text-[#F4F4F7]"
                        : "text-[#66667A] hover:text-[#A1A1B2]"
                    }`}
                  >
                    All ({results.length})
                  </button>
                  {TIER_ORDER.map((t) => {
                    if (!tierCounts[t]) return null;
                    return (
                      <button
                        key={t}
                        type="button"
                        onClick={() => setTierFilter(t)}
                        className={`rounded-lg px-3 py-1 font-mono text-[11px] font-medium tabular-nums transition-colors ${
                          tierFilter === t
                            ? t <= 1
                              ? "bg-[#2DD4BF]/20 text-[#2DD4BF]"
                              : "bg-[#24242E] text-[#F4F4F7]"
                            : "text-[#66667A] hover:text-[#A1A1B2]"
                        }`}
                      >
                        {TIER_NAMES[t]} ({tierCounts[t]})
                      </button>
                    );
                  })}
                </div>

                <select
                  value={sortBy}
                  onChange={(e) => setSortBy(e.target.value as ResultSort)}
                  aria-label="Sort search results"
                  className="rounded-lg border border-white/[0.08] bg-[#18181E] px-3 py-2 text-xs text-[#A1A1B2] focus:border-[#FF5500]/50 focus:outline-none"
                >
                  <option value="quality">Best Quality First</option>
                  <option value="speed">Fastest Peer</option>
                  <option value="slot">Free Slots First</option>
                  <option value="size">Largest File</option>
                  <option value="file">Filename A–Z</option>
                </select>
              </div>

              {/* Grouped Quality Tier Sections */}
              <div className="space-y-5">
                {groupedResults.map((group) => (
                  <section
                    key={group.tier}
                    className="overflow-hidden rounded-xl border border-white/[0.08] bg-[#18181E]"
                  >
                    <div className="flex items-center justify-between border-b border-white/[0.07] bg-[#121216] px-4 py-2.5">
                      <div className="flex items-center gap-2">
                        <span
                          className={`h-2 w-2 rounded-full ${
                            group.tier <= 1 ? "bg-[#2DD4BF]" : "bg-[#FF5500]"
                          }`}
                        />
                        <h2 className="text-xs font-semibold tracking-wider text-[#F4F4F7] uppercase">
                          {group.label}
                        </h2>
                        <span className="font-mono text-[11px] text-[#66667A] tabular-nums">
                          {group.items.length}{" "}
                          {group.items.length === 1 ? "candidate" : "candidates"}
                        </span>
                      </div>
                    </div>

                    <div className="overflow-x-auto">
                      <table className="w-full border-collapse text-left">
                        <thead>
                          <tr className="border-b border-white/[0.05] text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                            <th className="px-4 py-2.5">File</th>
                            <th className="px-4 py-2.5">Folder</th>
                            <th className="px-4 py-2.5">Quality</th>
                            <th className="px-4 py-2.5">Size</th>
                            <th className="px-4 py-2.5">Peer</th>
                            <th className="px-4 py-2.5">Speed</th>
                            <th className="px-4 py-2.5">Slot</th>
                            <th className="px-4 py-2.5 text-right">Actions</th>
                          </tr>
                        </thead>
                        <tbody className="divide-y divide-white/[0.05]">
                          {group.items.map((item, idx) => {
                            const key = `${item.username}::${item.filename}`;
                            const queued = Boolean(queuedKeys[key]);
                            const busy = enqueuingKey === key;

                            return (
                              <tr
                                key={`${key}-${idx}`}
                                className="transition-colors hover:bg-[#202028]"
                              >
                                <td
                                  className="max-w-[260px] truncate px-4 py-3 text-xs font-medium text-[#F4F4F7]"
                                  title={item.filename}
                                >
                                  {item.basename}
                                </td>
                                <td
                                  className="max-w-[180px] truncate px-4 py-3 text-xs text-[#A1A1B2]"
                                  title={item.folder}
                                >
                                  {item.folder || "—"}
                                </td>
                                <td className="px-4 py-3">
                                  <FormatBadge
                                    format={item.format}
                                    lossless={item.tier <= 1}
                                    bitrate={item.bitrate}
                                    compact
                                  />
                                </td>
                                <td className="px-4 py-3 font-mono text-xs text-[#A1A1B2] tabular-nums">
                                  {item.size_display}
                                </td>
                                <td className="max-w-[140px] truncate px-4 py-3 text-xs text-[#A1A1B2]">
                                  {item.username}
                                </td>
                                <td className="px-4 py-3 font-mono text-xs text-[#A1A1B2] tabular-nums">
                                  {item.speed_display}
                                </td>
                                <td className="px-4 py-3">
                                  {item.has_free_slot ? (
                                    <span className="inline-flex items-center gap-1 rounded bg-[#2DD4BF]/12 px-2 py-0.5 text-[10px] font-semibold text-[#2DD4BF] ring-1 ring-inset ring-[#2DD4BF]/25">
                                      Free
                                    </span>
                                  ) : (
                                    <span className="inline-flex items-center gap-1 rounded bg-white/[0.06] px-2 py-0.5 text-[10px] font-medium text-[#66667A]">
                                      Queued
                                    </span>
                                  )}
                                </td>
                                <td className="px-4 py-3 text-right whitespace-nowrap">
                                  <div className="inline-flex items-center gap-1.5">
                                    <button
                                      type="button"
                                      onClick={() => void handleOpenFolder(item)}
                                      className="inline-flex items-center gap-1 rounded-lg border border-[#60A5FA]/25 bg-[#60A5FA]/10 px-2.5 py-1.5 text-[11px] font-medium text-[#60A5FA] transition-colors hover:bg-[#60A5FA]/20"
                                      title="Explore peer's full folder"
                                    >
                                      <FolderOpen className="h-3.5 w-3.5" />
                                      Folder
                                    </button>
                                    <button
                                      type="button"
                                      disabled={busy || queued}
                                      onClick={() =>
                                        void handleEnqueueSingle(
                                          item.username,
                                          item.filename,
                                          item.size
                                        )
                                      }
                                      className={`inline-flex items-center gap-1 rounded-lg px-3 py-1.5 text-[11px] font-semibold transition-colors ${
                                        queued
                                          ? "bg-[#2DD4BF]/15 text-[#2DD4BF] ring-1 ring-[#2DD4BF]/30"
                                          : "bg-[#FF5500] text-white hover:bg-[#FF6B1A]"
                                      }`}
                                    >
                                      {busy ? (
                                        <Loader2 className="h-3.5 w-3.5 animate-spin" />
                                      ) : queued ? (
                                        <Check className="h-3.5 w-3.5" />
                                      ) : (
                                        <Download className="h-3.5 w-3.5" />
                                      )}
                                      {queued ? "Queued" : "Enqueue"}
                                    </button>
                                  </div>
                                </td>
                              </tr>
                            );
                          })}
                        </tbody>
                      </table>
                    </div>
                  </section>
                ))}
              </div>
            </>
          ) : null}
        </>
      )}

      {/* Peer Folder Explorer Modal */}
      {folderModal && (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/70 p-4 backdrop-blur-sm"
          role="dialog"
          aria-modal="true"
          aria-label="Peer Folder Explorer"
          onClick={() => !enqueuingFolder && setFolderModal(null)}
        >
          <div
            className="flex max-h-[85vh] w-full max-w-3xl flex-col overflow-hidden rounded-xl border border-white/[0.1] bg-[#18181E] shadow-2xl"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-start justify-between gap-4 border-b border-white/[0.07] bg-[#121216] px-5 py-4">
              <div className="min-w-0">
                <p className="text-[10px] font-semibold tracking-wider text-[#60A5FA] uppercase">
                  Peer Folder · {folderModal.username}
                </p>
                <h3
                  className="mt-0.5 truncate text-sm font-semibold text-[#F4F4F7]"
                  title={folderModal.directory}
                >
                  {extractFolderBasename(folderModal.directory)}
                </h3>
              </div>
              <div className="flex items-center gap-2">
                {!folderModal.loading && folderModal.files.length > 0 && (
                  <button
                    type="button"
                    disabled={enqueuingFolder || folderQueued}
                    onClick={() => void handleEnqueueEntireFolder()}
                    className={`inline-flex items-center gap-1.5 rounded-lg px-3.5 py-2 text-xs font-semibold transition-colors ${
                      folderQueued
                        ? "bg-[#2DD4BF]/15 text-[#2DD4BF] ring-1 ring-[#2DD4BF]/30"
                        : "bg-[#FF5500] text-white hover:bg-[#FF6B1A]"
                    }`}
                  >
                    {enqueuingFolder ? (
                      <Loader2 className="h-3.5 w-3.5 animate-spin" />
                    ) : folderQueued ? (
                      <Check className="h-3.5 w-3.5" />
                    ) : (
                      <Package className="h-3.5 w-3.5" />
                    )}
                    {folderQueued
                      ? `Queued Album (${downloadableFolderFiles.length})`
                      : `Download Entire Album Folder (${downloadableFolderFiles.length})`}
                  </button>
                )}
                <button
                  type="button"
                  onClick={() => setFolderModal(null)}
                  className="rounded-md p-1 text-[#66667A] hover:bg-white/[0.06] hover:text-[#F4F4F7]"
                  aria-label="Close folder explorer"
                >
                  <X className="h-4 w-4" />
                </button>
              </div>
            </div>

            <div className="flex-1 overflow-y-auto p-4">
              {folderModal.loading ? (
                <div className="flex items-center justify-center gap-2 py-12 text-xs text-[#A1A1B2]">
                  <Loader2 className="h-4 w-4 animate-spin text-[#60A5FA]" />
                  Browsing peer directory...
                </div>
              ) : folderModal.error ? (
                <p className="rounded-lg border border-[#F43F5E]/30 bg-[#F43F5E]/10 p-3 text-xs text-[#FB7185]">
                  {folderModal.error}
                </p>
              ) : folderModal.files.length === 0 ? (
                <p className="py-10 text-center text-xs text-[#66667A]">
                  No files returned from peer folder.
                </p>
              ) : (
                <table className="w-full border-collapse text-left">
                  <thead>
                    <tr className="border-b border-white/[0.07] text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                      <th className="px-3 py-2">File</th>
                      <th className="px-3 py-2">Format</th>
                      <th className="px-3 py-2">Size</th>
                      <th className="px-3 py-2 text-right">Single Track</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-white/[0.05]">
                    {folderModal.files.map((f, idx) => {
                      const key = `${folderModal.username}::${f.filename}`;
                      const queued = Boolean(queuedKeys[key]);
                      const busy = enqueuingKey === key;
                      return (
                        <tr key={`${f.filename}-${idx}`} className="hover:bg-[#202028]">
                          <td className="px-3 py-2.5 text-xs text-[#F4F4F7]">{f.basename}</td>
                          <td className="px-3 py-2.5">
                            <FormatBadge
                              format={f.extension || "FILE"}
                              compact
                            />
                          </td>
                          <td className="px-3 py-2.5 font-mono text-xs text-[#A1A1B2] tabular-nums">
                            {f.size_display}
                          </td>
                          <td className="px-3 py-2.5 text-right">
                            <button
                              type="button"
                              disabled={busy || queued}
                              onClick={() =>
                                void handleEnqueueSingle(
                                  folderModal.username,
                                  f.filename,
                                  f.size
                                )
                              }
                              className={`inline-flex items-center gap-1 rounded-md px-2.5 py-1 text-[11px] font-medium transition-colors ${
                                queued
                                  ? "bg-[#2DD4BF]/15 text-[#2DD4BF]"
                                  : "border border-white/[0.1] bg-[#202028] text-[#F4F4F7] hover:border-[#FF5500]/50 hover:text-[#FF6B1A]"
                              }`}
                            >
                              {busy ? (
                                <Loader2 className="h-3 w-3 animate-spin" />
                              ) : queued ? (
                                <Check className="h-3 w-3" />
                              ) : (
                                <Download className="h-3 w-3" />
                              )}
                              {queued ? "Queued" : "Download This File"}
                            </button>
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              )}
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
