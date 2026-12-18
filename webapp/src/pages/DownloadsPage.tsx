import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Link } from "react-router-dom";
import {
  AlertTriangle,
  CheckCircle2,
  Clock,
  Download,
  Loader2,
  Pause,
  Play,
  RefreshCw,
  RotateCcw,
  Search,
  Trash2,
  X,
} from "lucide-react";
import { getAdapters } from "../adapters";
import { ConfirmModal } from "../components/ConfirmModal";
import { OfflineBanner } from "../components/OfflineBanner";
import { StatusBadge } from "../components/StatusBadge";
import { useDownloadsProgress } from "../hooks/useDownloadsProgress";
import { useEngineEvents } from "../hooks/useEngineEvents";
import { useSyncEvents } from "../hooks/useSyncEvents";
import { useEngineStore } from "../stores/engineStore";
import { useToastStore } from "../stores/toastStore";
import type { DownloadTransfer, DownloadsResponse } from "../types/sync";
import { formatEngineTime } from "../utils/format";

type FilterCategory = "all" | "downloading" | "queued" | "completed" | "failed" | "attention";
type SortField = "file" | "user" | "status" | "progress" | "size" | "speed" | "date" | "source";

const CATEGORY_ORDER: Record<string, number> = {
  downloading: 0,
  queued: 1,
  completed: 2,
  failed: 3,
  unknown: 4,
};

export function DownloadsPage() {
  const pushToast = useToastStore((s) => s.push);

  useEngineEvents();
  const engineStatus = useEngineStore((s) => s.status);
  const engineError = useEngineStore((s) => s.error);
  const builtInEngine = useEngineStore((s) => s.builtInEngine);
  const waitingForEngineStatus = engineStatus === null && engineError === null;
  const slskdState = engineStatus?.slskd.state;

  const [data, setData] = useState<DownloadsResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const [category, setCategory] = useState<FilterCategory>("all");
  const [search, setSearch] = useState("");
  const [sortField, setSortField] = useState<SortField | null>(null);
  const [sortDir, setSortDir] = useState<"asc" | "desc">("desc");

  const [retryingId, setRetryingId] = useState<string | null>(null);
  const [removingTarget, setRemovingTarget] = useState<{
    songId: string;
    label: string;
  } | null>(null);
  const [removingBusy, setRemovingBusy] = useState(false);
  // Requests are numbered. An answer is dropped only when a later one has already been shown,
  // so a slow answer still updates the page.
  const loadSeqRef = useRef(0);
  const shownSeqRef = useRef(0);

  const loadDownloads = useCallback(
    async (silent = false) => {
      if (waitingForEngineStatus || !builtInEngine) return;
      const seq = ++loadSeqRef.current;
      if (!silent) setLoading(true);
      else setRefreshing(true);
      setError(null);
      try {
        const res = await getAdapters().syncApi.getDownloads();
        if (seq < shownSeqRef.current) return;
        shownSeqRef.current = seq;
        setData(res);
      } catch (err) {
        if (seq < shownSeqRef.current) return;
        shownSeqRef.current = seq;
        setError(err instanceof Error ? err.message : "Failed to load downloads");
      } finally {
        if (seq >= shownSeqRef.current) {
          setLoading(false);
          setRefreshing(false);
        }
      }
    },
    [builtInEngine, waitingForEngineStatus]
  );

  // The engine pushes its changes. These listen before the first read below, so a change that
  // lands during that read is not lost.
  useSyncEvents(["downloads", "songs", "sources"], () => {
    if (autoRefresh) void loadDownloads(true);
  });
  useDownloadsProgress((snapshot) => {
    if (!autoRefresh || !data) return;
    // A snapshot means slskd answered this poll tick.
    setData((prev) => prev && { ...prev, ...snapshot, slskd_connected: true });
    // A snapshot counts the Needs Attention rows but does not carry them.
    if (snapshot.counts.stuck !== data.db_stuck.length) void loadDownloads(true);
  });

  useEffect(() => {
    // Rows must not stay on screen after the engine switch changes.
    setData(null);
    // Also drop any answer still on its way from before the change.
    shownSeqRef.current = loadSeqRef.current + 1;
    void loadDownloads(false);
  }, [loadDownloads]);

  // slskd logging in or dropping changes the transfer list and may send no event of its own.
  const seenSlskdState = useRef(slskdState);
  useEffect(() => {
    const previous = seenSlskdState.current;
    seenSlskdState.current = slskdState;
    const changed = previous !== undefined && previous !== "disabled" && previous !== slskdState;
    if (changed && builtInEngine && autoRefresh) void loadDownloads(true);
  }, [autoRefresh, builtInEngine, loadDownloads, slskdState]);

  const handleToggleLive = () => {
    setAutoRefresh((a) => !a);
    // Events that arrived while paused were dropped, so read the current state once.
    if (!autoRefresh) void loadDownloads(true);
  };

  const handleSort = (field: SortField) => {
    if (sortField === field) {
      setSortDir((d) => (d === "asc" ? "desc" : "asc"));
    } else {
      setSortField(field);
      setSortDir(field === "speed" || field === "size" || field === "progress" ? "desc" : "asc");
    }
  };

  const filteredDownloads = useMemo(() => {
    if (!data || category === "attention") return [];
    let list: DownloadTransfer[] =
      category === "all"
        ? data.downloads
        : data.downloads.filter((d) => d.category === category);

    const q = search.trim().toLowerCase();
    if (q) {
      list = list.filter(
        (d) =>
          d.basename.toLowerCase().includes(q) ||
          d.username.toLowerCase().includes(q) ||
          d.source_name.toLowerCase().includes(q) ||
          d.source_type.toLowerCase().includes(q)
      );
    }

    if (!sortField) return list;

    return [...list].sort((a, b) => {
      let va: string | number;
      let vb: string | number;
      switch (sortField) {
        case "file":
          va = a.basename.toLowerCase();
          vb = b.basename.toLowerCase();
          break;
        case "user":
          va = a.username.toLowerCase();
          vb = b.username.toLowerCase();
          break;
        case "status":
          va = CATEGORY_ORDER[a.category] ?? 9;
          vb = CATEGORY_ORDER[b.category] ?? 9;
          break;
        case "progress":
          va = a.percent;
          vb = b.percent;
          break;
        case "size":
          va = a.size;
          vb = b.size;
          break;
        case "speed":
          // Uses real transfer speed (bytes/sec)
          va = a.speed || 0;
          vb = b.speed || 0;
          break;
        case "date":
          va = a.requested_at || a.date_queued || "";
          vb = b.requested_at || b.date_queued || "";
          break;
        case "source":
          va = (a.source_name || a.source_type || "").toLowerCase();
          vb = (b.source_name || b.source_type || "").toLowerCase();
          break;
      }
      if (va < vb) return sortDir === "asc" ? -1 : 1;
      if (va > vb) return sortDir === "asc" ? 1 : -1;
      return 0;
    });
  }, [category, data, search, sortDir, sortField]);

  const filteredStuck = useMemo(() => {
    if (!data) return [];
    const q = search.trim().toLowerCase();
    if (!q) return data.db_stuck;
    return data.db_stuck.filter(
      (s) =>
        s.artist.toLowerCase().includes(q) ||
        s.title.toLowerCase().includes(q) ||
        s.status.toLowerCase().includes(q)
    );
  }, [data, search]);

  const handleRetry = async (songId: string) => {
    setRetryingId(songId);
    try {
      await getAdapters().syncApi.retryDownload(songId);
      pushToast("Queued for retry — pipeline will re-search on next pass", "success");
      await loadDownloads(true);
    } catch (err) {
      pushToast(err instanceof Error ? err.message : "Retry failed", "error");
    } finally {
      setRetryingId(null);
    }
  };

  const handleConfirmRemove = async () => {
    if (!removingTarget) return;
    setRemovingBusy(true);
    try {
      await getAdapters().syncApi.deleteDownload(removingTarget.songId);
      pushToast("Song marked as removed", "success");
      setRemovingTarget(null);
      await loadDownloads(true);
    } catch (err) {
      pushToast(err instanceof Error ? err.message : "Failed to remove song", "error");
    } finally {
      setRemovingBusy(false);
    }
  };

  const counts = data?.counts ?? {
    downloading: 0,
    queued: 0,
    completed: 0,
    failed: 0,
    stuck: 0,
  };

  const sortIndicator = (field: SortField) =>
    sortField === field ? (sortDir === "asc" ? " ↑" : " ↓") : "";

  return (
    <div className="mx-auto max-w-7xl space-y-6">
      <div className="flex flex-col gap-4 sm:flex-row sm:items-end sm:justify-between">
        <div>
          <div className="flex items-center gap-2 text-[11px] font-medium tracking-[0.14em] text-[#FF5500] uppercase">
            <Download className="h-3.5 w-3.5" />
            Live slskd Transfers
          </div>
          <h1 className="mt-1 text-2xl font-bold tracking-tight text-[#F4F4F7]">Downloads</h1>
          <p className="mt-1 text-xs text-[#66667A]">
            Peer transfers update as the built-in engine reports them.
          </p>
        </div>

        <div className="flex items-center gap-2">
          <button
            type="button"
            onClick={handleToggleLive}
            className={`inline-flex items-center gap-1.5 rounded-lg border px-3 py-2 text-xs font-medium transition-colors ${
              autoRefresh
                ? "border-[#2DD4BF]/30 bg-[#2DD4BF]/10 text-[#2DD4BF]"
                : "border-white/[0.08] bg-[#18181E] text-[#A1A1B2]"
            }`}
          >
            {autoRefresh ? <Pause className="h-3.5 w-3.5" /> : <Play className="h-3.5 w-3.5" />}
            {autoRefresh ? "Live events" : "Paused"}
          </button>

          <button
            type="button"
            onClick={() => void loadDownloads(true)}
            disabled={refreshing || loading}
            className="inline-flex items-center gap-1.5 rounded-lg border border-white/[0.08] bg-[#18181E] px-3 py-2 text-xs font-medium text-[#A1A1B2] hover:text-[#F4F4F7]"
          >
            <RefreshCw className={`h-3.5 w-3.5 ${refreshing ? "animate-spin text-[#FF5500]" : ""}`} />
            Refresh
          </button>
        </div>
      </div>

      {!builtInEngine ? (
        <OfflineBanner />
      ) : (
        <>
          {data && (!data.configured || data.slskd_connected === false) && (
            <div
              role="status"
              className="flex items-start gap-3 rounded-xl border border-[#F59E0B]/35 bg-[#F59E0B]/10 p-4"
            >
              <AlertTriangle className="mt-0.5 h-5 w-5 flex-shrink-0 text-[#F59E0B]" />
              <div className="text-xs leading-relaxed text-[#F4F4F7]">
                <p className="font-semibold text-[#F59E0B]">
                  {!data.configured
                    ? "slskd is not configured"
                    : "slskd is currently unreachable"}
                </p>
                <p className="mt-1 text-[#A1A1B2]">
                  {!data.configured
                    ? "Live Soulseek transfers cannot be queried until slskd connection settings are configured. Database items needing attention still appear below."
                    : "Could not reach the slskd API for live transfers — an empty transfer table does not necessarily mean no downloads are queued. Verify slskd is running and click Refresh."}
                </p>
              </div>
            </div>
          )}

          {/* 5 KPI Summary Cards */}
          <div className="grid grid-cols-2 gap-3.5 sm:grid-cols-5">
            <button
              type="button"
              onClick={() => setCategory("downloading")}
              className="rounded-xl border border-white/[0.07] bg-[#18181E] p-4 text-left transition-colors hover:border-[#60A5FA]/40"
            >
              <div className="flex items-center justify-between">
                <span className="text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                  Active
                </span>
                <Download className="h-4 w-4 text-[#60A5FA]" />
              </div>
              <p className="mt-2 font-mono text-2xl font-bold text-[#60A5FA] tabular-nums">
                {counts.downloading}
              </p>
              <p className="mt-0.5 text-[10px] text-[#66667A]">downloading now</p>
            </button>

            <button
              type="button"
              onClick={() => setCategory("queued")}
              className="rounded-xl border border-white/[0.07] bg-[#18181E] p-4 text-left transition-colors hover:border-[#F59E0B]/40"
            >
              <div className="flex items-center justify-between">
                <span className="text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                  Queued
                </span>
                <Clock className="h-4 w-4 text-[#F59E0B]" />
              </div>
              <p className="mt-2 font-mono text-2xl font-bold text-[#F59E0B] tabular-nums">
                {counts.queued}
              </p>
              <p className="mt-0.5 text-[10px] text-[#66667A]">waiting for slot</p>
            </button>

            <button
              type="button"
              onClick={() => setCategory("completed")}
              className="rounded-xl border border-white/[0.07] bg-[#18181E] p-4 text-left transition-colors hover:border-[#2DD4BF]/40"
            >
              <div className="flex items-center justify-between">
                <span className="text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                  Completed
                </span>
                <CheckCircle2 className="h-4 w-4 text-[#2DD4BF]" />
              </div>
              <p className="mt-2 font-mono text-2xl font-bold text-[#2DD4BF] tabular-nums">
                {counts.completed}
              </p>
              <p className="mt-0.5 text-[10px] text-[#66667A]">finished transfers</p>
            </button>

            <button
              type="button"
              onClick={() => setCategory("failed")}
              className="rounded-xl border border-white/[0.07] bg-[#18181E] p-4 text-left transition-colors hover:border-[#F43F5E]/40"
            >
              <div className="flex items-center justify-between">
                <span className="text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                  Failed
                </span>
                <AlertTriangle className="h-4 w-4 text-[#FB7185]" />
              </div>
              <p className="mt-2 font-mono text-2xl font-bold text-[#FB7185] tabular-nums">
                {counts.failed}
              </p>
              <p className="mt-0.5 text-[10px] text-[#66667A]">errored / timed out</p>
            </button>

            <button
              type="button"
              onClick={() => setCategory("attention")}
              className="rounded-xl border border-white/[0.07] bg-[#18181E] p-4 text-left transition-colors hover:border-[#FF5500]/40"
            >
              <div className="flex items-center justify-between">
                <span className="text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                  Needs Attention
                </span>
                <AlertTriangle className="h-4 w-4 text-[#FF6B1A]" />
              </div>
              <p className="mt-2 font-mono text-2xl font-bold text-[#FF6B1A] tabular-nums">
                {counts.stuck}
              </p>
              <p className="mt-0.5 text-[10px] text-[#66667A]">stalled / lost in DB</p>
            </button>
          </div>

          {/* Filter Pills + Search */}
          <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
            <div className="flex flex-wrap items-center gap-1 rounded-xl border border-white/[0.07] bg-[#121216] p-1">
              {(
                [
                  ["all", "All"],
                  ["downloading", "Active"],
                  ["queued", "Queued"],
                  ["completed", "Completed"],
                  ["failed", "Failed"],
                  ["attention", `Needs Attention (${counts.stuck})`],
                ] as const
              ).map(([key, label]) => (
                <button
                  key={key}
                  type="button"
                  onClick={() => setCategory(key)}
                  className={`rounded-lg px-3 py-1.5 text-xs font-medium transition-colors ${
                    category === key
                      ? "bg-[#24242E] text-[#F4F4F7]"
                      : "text-[#66667A] hover:text-[#A1A1B2]"
                  }`}
                >
                  {label}
                </button>
              ))}
            </div>

            <div className="relative w-full sm:w-64">
              <Search className="pointer-events-none absolute top-1/2 left-3 h-3.5 w-3.5 -translate-y-1/2 text-[#66667A]" />
              <input
                type="text"
                value={search}
                onChange={(e) => setSearch(e.target.value)}
                placeholder="Filter file, peer, source..."
                className="w-full rounded-lg border border-white/[0.08] bg-[#18181E] py-2 pr-8 pl-8.5 text-xs text-[#F4F4F7] placeholder:text-[#66667A] focus:border-[#FF5500]/50 focus:outline-none"
              />
              {search && (
                <button
                  type="button"
                  onClick={() => setSearch("")}
                  className="absolute top-1/2 right-2.5 -translate-y-1/2 text-[#66667A] hover:text-[#F4F4F7]"
                  aria-label="Clear search"
                >
                  <X className="h-3.5 w-3.5" />
                </button>
              )}
            </div>
          </div>

          {error && (
            <div className="rounded-xl border border-[#F43F5E]/30 bg-[#F43F5E]/10 px-4 py-3 text-xs text-[#FB7185]">
              {error}
            </div>
          )}

          {loading ? (
            <div className="flex items-center justify-center py-20">
              <Loader2 className="h-6 w-6 animate-spin text-[#FF5500]" />
            </div>
          ) : (
            <>
              {/* Transfers Table */}
              {category !== "attention" &&
                (filteredDownloads.length === 0 ? (
                  <div className="rounded-xl border border-dashed border-white/[0.1] bg-[#18181E]/50 px-6 py-14 text-center">
                    <Download className="mx-auto h-9 w-9 text-[#66667A]" />
                    <p className="mt-3 text-sm font-medium text-[#F4F4F7]">No transfers here</p>
                    <p className="mt-1 text-xs text-[#66667A]">
                      Active, queued, completed, and failed slskd transfers appear automatically.
                    </p>
                  </div>
                ) : (
                  <div className="overflow-x-auto rounded-xl border border-white/[0.08] bg-[#18181E]">
                    <table className="w-full border-collapse text-left">
                      <thead>
                        <tr className="border-b border-white/[0.07] bg-[#121216] text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                          <th className="px-4 py-3">
                            <button type="button" onClick={() => handleSort("file")} className="hover:text-[#F4F4F7]">
                              File{sortIndicator("file")}
                            </button>
                          </th>
                          <th className="px-4 py-3">
                            <button type="button" onClick={() => handleSort("user")} className="hover:text-[#F4F4F7]">
                              Peer{sortIndicator("user")}
                            </button>
                          </th>
                          <th className="px-4 py-3">
                            <button type="button" onClick={() => handleSort("status")} className="hover:text-[#F4F4F7]">
                              Status{sortIndicator("status")}
                            </button>
                          </th>
                          <th className="px-4 py-3">
                            <button type="button" onClick={() => handleSort("progress")} className="hover:text-[#F4F4F7]">
                              Progress{sortIndicator("progress")}
                            </button>
                          </th>
                          <th className="px-4 py-3">
                            <button type="button" onClick={() => handleSort("size")} className="hover:text-[#F4F4F7]">
                              Size{sortIndicator("size")}
                            </button>
                          </th>
                          <th className="px-4 py-3">
                            <button type="button" onClick={() => handleSort("speed")} className="hover:text-[#F4F4F7]">
                              Speed{sortIndicator("speed")}
                            </button>
                          </th>
                          <th className="px-4 py-3">
                            <button type="button" onClick={() => handleSort("source")} className="hover:text-[#F4F4F7]">
                              Source{sortIndicator("source")}
                            </button>
                          </th>
                          <th className="px-4 py-3 text-right">Actions</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-white/[0.05]">
                        {filteredDownloads.map((d, idx) => (
                          <tr
                            key={`${d.username}-${d.filename}-${idx}`}
                            className="transition-colors hover:bg-[#202028]"
                          >
                            <td
                              className="max-w-[260px] truncate px-4 py-3 text-xs font-medium text-[#F4F4F7]"
                              title={d.filename}
                            >
                              {d.basename}
                            </td>
                            <td className="max-w-[130px] truncate px-4 py-3 text-xs text-[#A1A1B2]">
                              {d.username}
                            </td>
                            <td className="px-4 py-3">
                              <StatusBadge status={d.category} />
                            </td>
                            <td className="px-4 py-3">
                              {d.category === "downloading" ? (
                                <div className="flex w-28 items-center gap-2">
                                  <div className="h-1.5 flex-1 overflow-hidden rounded-full bg-[#24242E]">
                                    <div
                                      className="h-full rounded-full bg-gradient-to-r from-[#FF5500] to-[#2DD4BF]"
                                      style={{ width: `${Math.min(100, Math.max(0, d.percent))}%` }}
                                    />
                                  </div>
                                  <span className="font-mono text-[11px] text-[#A1A1B2] tabular-nums">
                                    {Math.round(d.percent)}%
                                  </span>
                                </div>
                              ) : d.category === "completed" ? (
                                <CheckCircle2 className="h-4 w-4 text-[#2DD4BF]" />
                              ) : d.category === "failed" && d.error ? (
                                <span
                                  className="block max-w-[150px] truncate text-[11px] text-[#FB7185]"
                                  title={d.error}
                                >
                                  {d.error}
                                </span>
                              ) : (
                                <span className="text-xs text-[#66667A]">—</span>
                              )}
                            </td>
                            <td className="px-4 py-3 font-mono text-xs text-[#A1A1B2] tabular-nums">
                              {d.size_display}
                            </td>
                            <td className="px-4 py-3 font-mono text-xs text-[#A1A1B2] tabular-nums">
                              {d.speed_display || "—"}
                            </td>
                            <td className="max-w-[140px] truncate px-4 py-3 text-xs text-[#A1A1B2]">
                              {d.source_name || d.source_type || "—"}
                            </td>
                            <td className="px-4 py-3 text-right whitespace-nowrap">
                              {d.song_id && (d.category === "failed" || d.category === "completed") && (
                                <div className="inline-flex items-center gap-1.5">
                                  <Link
                                    to={`/search/${encodeURIComponent(d.song_id)}`}
                                    className="inline-flex items-center gap-1 rounded-md bg-[#60A5FA]/12 px-2 py-1 text-[11px] font-medium text-[#60A5FA] hover:bg-[#60A5FA]/20"
                                  >
                                    <Search className="h-3 w-3" />
                                    Search
                                  </Link>
                                  <button
                                    type="button"
                                    disabled={retryingId === d.song_id}
                                    onClick={() => void handleRetry(d.song_id!)}
                                    className="inline-flex items-center gap-1 rounded-md bg-[#FF5500]/12 px-2 py-1 text-[11px] font-medium text-[#FF6B1A] hover:bg-[#FF5500]/22"
                                  >
                                    <RotateCcw className="h-3 w-3" />
                                    Retry
                                  </button>
                                  <button
                                    type="button"
                                    onClick={() =>
                                      setRemovingTarget({
                                        songId: d.song_id!,
                                        label: d.basename,
                                      })
                                    }
                                    className="inline-flex items-center gap-1 rounded-md bg-[#F43F5E]/10 px-2 py-1 text-[11px] font-medium text-[#FB7185] hover:bg-[#F43F5E]/20"
                                  >
                                    <Trash2 className="h-3 w-3" />
                                    Remove
                                  </button>
                                </div>
                              )}
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                ))}

              {/* Needs Attention (DB Stuck Songs) */}
              {(category === "attention" || (category === "all" && filteredStuck.length > 0)) && (
                <section className="overflow-hidden rounded-xl border border-[#F43F5E]/25 bg-[#18181E]">
                  <div className="flex items-center justify-between border-b border-white/[0.07] bg-[#121216] px-4 py-3">
                    <div className="flex items-center gap-2">
                      <AlertTriangle className="h-4 w-4 text-[#FB7185]" />
                      <h2 className="text-xs font-semibold tracking-wider text-[#FB7185] uppercase">
                        Needs Attention — Stalled or Lost by slskd
                      </h2>
                      <span className="rounded-full bg-[#F43F5E]/20 px-2 py-0.5 font-mono text-[10px] font-bold text-[#FB7185] tabular-nums">
                        {filteredStuck.length}
                      </span>
                    </div>
                  </div>

                  {filteredStuck.length === 0 ? (
                    <div className="px-6 py-10 text-center text-xs text-[#66667A]">
                      No stalled or missing songs need attention right now.
                    </div>
                  ) : (
                    <div className="overflow-x-auto">
                      <table className="w-full border-collapse text-left">
                        <thead>
                          <tr className="border-b border-white/[0.06] text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                            <th className="px-4 py-2.5">Song</th>
                            <th className="px-4 py-2.5">Status</th>
                            <th className="px-4 py-2.5">Queued At</th>
                            <th className="px-4 py-2.5 text-right">Actions</th>
                          </tr>
                        </thead>
                        <tbody className="divide-y divide-white/[0.05]">
                          {filteredStuck.map((s) => (
                            <tr key={s.song_id} className="hover:bg-[#202028]">
                              <td className="px-4 py-3 text-xs text-[#F4F4F7]">
                                <span className="font-semibold">{s.artist}</span>
                                {s.artist && s.title ? " — " : ""}
                                <span className="text-[#A1A1B2]">{s.title}</span>
                              </td>
                              <td className="px-4 py-3">
                                <StatusBadge
                                  status={s.status === "downloaded" ? "missing" : s.status}
                                />
                              </td>
                              <td className="px-4 py-3 font-mono text-xs text-[#66667A] tabular-nums">
                                {formatEngineTime(s.date_queued)}
                              </td>
                              <td className="px-4 py-3 text-right whitespace-nowrap">
                                <div className="inline-flex items-center gap-1.5">
                                  <Link
                                    to={`/search/${encodeURIComponent(s.song_id)}`}
                                    state={{
                                      artist: s.artist,
                                      title: s.title,
                                      status: s.status,
                                    }}
                                    className="inline-flex items-center gap-1 rounded-md bg-[#60A5FA]/12 px-2.5 py-1 text-[11px] font-medium text-[#60A5FA] hover:bg-[#60A5FA]/20"
                                  >
                                    <Search className="h-3 w-3" />
                                    Search
                                  </Link>
                                  <button
                                    type="button"
                                    disabled={retryingId === s.song_id}
                                    onClick={() => void handleRetry(s.song_id)}
                                    className="inline-flex items-center gap-1 rounded-md bg-[#FF5500]/12 px-2.5 py-1 text-[11px] font-medium text-[#FF6B1A] hover:bg-[#FF5500]/22"
                                  >
                                    <RotateCcw className="h-3 w-3" />
                                    Retry
                                  </button>
                                  <button
                                    type="button"
                                    onClick={() =>
                                      setRemovingTarget({
                                        songId: s.song_id,
                                        label: `${s.artist} — ${s.title}`,
                                      })
                                    }
                                    className="inline-flex items-center gap-1 rounded-md bg-[#F43F5E]/10 px-2.5 py-1 text-[11px] font-medium text-[#FB7185] hover:bg-[#F43F5E]/20"
                                  >
                                    <Trash2 className="h-3 w-3" />
                                    Remove
                                  </button>
                                </div>
                              </td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  )}
                </section>
              )}
            </>
          )}
        </>
      )}

      <ConfirmModal
        open={Boolean(removingTarget)}
        title="Remove song from queue?"
        description={`"${removingTarget?.label ?? ""}" will be marked as Removed and hidden from Downloads. You can still see it in its source history.`}
        confirmLabel="Remove Song"
        tone="danger"
        busy={removingBusy}
        onConfirm={() => void handleConfirmRemove()}
        onCancel={() => setRemovingTarget(null)}
      />
    </div>
  );
}
