import { Fragment, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Link, useNavigate, useParams } from "react-router-dom";
import {
  AlertTriangle,
  ArrowLeft,
  CheckCircle2,
  ChevronLeft,
  ChevronRight,
  Clock,
  Disc3,
  Folder,
  Loader2,
  Music,
  Pencil,
  Play,
  RefreshCw,
  Search,
  Trash2,
  X,
} from "lucide-react";
import { getAdapters } from "../adapters";
import { ConfirmModal } from "../components/ConfirmModal";
import { FormatBadge } from "../components/FormatBadge";
import { OfflineBanner } from "../components/OfflineBanner";
import { SourceFormModal } from "../components/SourceFormModal";
import { StatusBadge } from "../components/StatusBadge";
import { useEngineEvents } from "../hooks/useEngineEvents";
import { STRUCTURAL_REASONS, useLibraryChange } from "../hooks/useLibraryChange";
import { useSyncEvents } from "../hooks/useSyncEvents";
import { useEngineStore } from "../stores/engineStore";
import { usePlayerStore } from "../stores/playerStore";
import { useToastStore } from "../stores/toastStore";
import type {
  DiscogsTrack,
  SourceItem,
  SourceSong,
  SourceSongsResponse,
} from "../types/sync";
import { formatDateShort } from "../utils/format";
import { formatSongStatusNote } from "../utils/songStatusNote";

const SEARCHABLE_STATUSES = new Set([
  "new",
  "not_found",
  "no_match",
  "stalled",
  "stalled_waiting",
  "missing",
  "failed",
]);

const SYNC_ERROR_TOAST_MS = 12_000;

export function SourceDetailPage() {
  const { id } = useParams<{ id: string }>();
  const sourceId = Number(id);
  const navigate = useNavigate();
  const pushToast = useToastStore((s) => s.push);
  const playFromSources = usePlayerStore((s) => s.playFromSources);

  useEngineEvents();
  const engineStatus = useEngineStore((s) => s.status);
  const engineError = useEngineStore((s) => s.error);
  const builtInEngine = useEngineStore((s) => s.builtInEngine);
  const waitingForEngineStatus = engineStatus === null && engineError === null;

  const [source, setSource] = useState<SourceItem | null>(null);
  const [data, setData] = useState<SourceSongsResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const loadSeqRef = useRef(0);

  const [queryInput, setQueryInput] = useState("");
  const [appliedQuery, setAppliedQuery] = useState("");
  const [statusFilter, setStatusFilter] = useState("");
  const [sort, setSort] = useState("date_added");
  const [dir, setDir] = useState<"asc" | "desc">("desc");
  const [page, setPage] = useState(1);

  const [expandedSongId, setExpandedSongId] = useState<string | null>(null);
  const [tracklists, setTracklists] = useState<
    Record<string, { loading: boolean; tracks?: DiscogsTrack[]; artist?: string; error?: string }>
  >({});
  const [playingTrackId, setPlayingTrackId] = useState<string | null>(null);

  const [editOpen, setEditOpen] = useState(false);
  const [deleteOpen, setDeleteOpen] = useState(false);
  const [deleteBusy, setDeleteBusy] = useState(false);
  const [syncing, setSyncing] = useState(false);

  const loadData = useCallback(async (silent = false) => {
    if (waitingForEngineStatus || !builtInEngine) {
      setLoading(true);
      return;
    }
    if (!Number.isFinite(sourceId)) return;
    const seq = ++loadSeqRef.current;
    if (!silent) setLoading(true);
    setError(null);
    try {
      const syncApi = getAdapters().syncApi;
      const songsRes = await syncApi.getSourceSongs(sourceId, {
        q: appliedQuery || undefined,
        status: statusFilter || undefined,
        sort,
        dir,
        page,
        per_page: 50,
      });
      const resolvedSource =
        songsRes.source ??
        (await syncApi
          .listSources()
          .then((list) => list.find((s) => s.id === sourceId) ?? null)
          .catch(() => null));
      if (seq !== loadSeqRef.current) return;

      setData(songsRes);
      if (resolvedSource) {
        setSource(resolvedSource);
      }
    } catch (err) {
      if (seq !== loadSeqRef.current) return;
      setError(err instanceof Error ? err.message : "Failed to load source songs");
    } finally {
      if (seq === loadSeqRef.current) {
        setLoading(false);
      }
    }
  }, [
    appliedQuery,
    builtInEngine,
    dir,
    page,
    sort,
    sourceId,
    statusFilter,
    waitingForEngineStatus,
  ]);

  useSyncEvents(["sources", "songs"], (change) => {
    if (change.source_ids.length === 0 || change.source_ids.includes(sourceId)) {
      void loadData(true);
    }
  });
  // A move or rename gives a delivered track a new track ID, so read the rows again before
  // Play asks for one.
  useLibraryChange((change) => {
    if (STRUCTURAL_REASONS.has(change.reason)) void loadData(true);
  });

  useEffect(() => {
    void loadData();
  }, [loadData]);

  const handleSort = (column: string) => {
    if (sort === column) {
      setDir((d) => (d === "asc" ? "desc" : "asc"));
    } else {
      setSort(column);
      setDir(column === "date_added" ? "desc" : "asc");
    }
    setPage(1);
  };

  const handleToggleTracklist = async (song: SourceSong) => {
    if (expandedSongId === song.song_id) {
      setExpandedSongId(null);
      return;
    }
    setExpandedSongId(song.song_id);
    if (tracklists[song.song_id]?.tracks || tracklists[song.song_id]?.loading) return;

    setTracklists((prev) => ({
      ...prev,
      [song.song_id]: { loading: true },
    }));

    try {
      const res = await getAdapters().syncApi.getTracklist(song.song_id);
      setTracklists((prev) => ({
        ...prev,
        [song.song_id]: {
          loading: false,
          tracks: res.tracks,
          artist: res.artist || song.artist,
        },
      }));
    } catch (err) {
      setTracklists((prev) => ({
        ...prev,
        [song.song_id]: {
          loading: false,
          error: err instanceof Error ? err.message : "Failed to load tracklist",
        },
      }));
    }
  };

  const handlePlayDelivered = async (song: SourceSong) => {
    if (song.library_track_id) {
      setPlayingTrackId(song.library_track_id);
      try {
        await playFromSources(song.library_track_id);
      } finally {
        setPlayingTrackId(null);
      }
    } else if (song.library_playlist_id) {
      navigate(`/listen/${encodeURIComponent(song.library_playlist_id)}`);
    }
  };

  const handleToggleEnabled = async () => {
    if (!source) return;
    try {
      const updated = await getAdapters().syncApi.updateSource(source.id, {
        enabled: !source.enabled,
      });
      setSource(updated);
      pushToast(
        `${updated.name} ${updated.enabled ? "enabled" : "disabled"}`,
        "success"
      );
    } catch (err) {
      pushToast(err instanceof Error ? err.message : "Failed to toggle source", "error");
    }
  };

  const handleSyncSource = async () => {
    if (!source || syncing) return;
    setSyncing(true);
    try {
      const res = await getAdapters().syncApi.syncSource(source.id);
      const addedLabel = res.added === 1 ? "1 new track" : `${res.added} new tracks`;
      pushToast(
        `Synced "${source.name}" (${res.fetched} fetched, ${addedLabel}, ${res.total_memberships} total)`,
        "success"
      );
      await loadData();
    } catch (err) {
      // Sync errors say what to fix in a full sentence, so they stay up longer than the default.
      pushToast(
        err instanceof Error ? err.message : "Failed to sync source",
        "error",
        SYNC_ERROR_TOAST_MS
      );
    } finally {
      setSyncing(false);
    }
  };

  const handleConfirmDelete = async () => {
    if (!source) return;
    setDeleteBusy(true);
    try {
      await getAdapters().syncApi.deleteSource(source.id);
      pushToast(`Deleted source "${source.name}"`, "success");
      navigate("/sources");
    } catch (err) {
      pushToast(err instanceof Error ? err.message : "Failed to delete source", "error");
      setDeleteBusy(false);
    }
  };

  const isDiscogs = source?.type === "discogs";

  const statusOptions = useMemo(() => {
    const raw = data?.statuses ?? [];
    if (raw.includes("missing")) return raw;
    return [...raw, "missing"].sort();
  }, [data?.statuses]);

  return (
    <div className="mx-auto max-w-7xl space-y-6">
      <Link
        to="/sources"
        className="inline-flex items-center gap-1.5 text-xs font-medium text-[#A1A1B2] hover:text-[#F4F4F7]"
      >
        <ArrowLeft className="h-3.5 w-3.5" />
        All Sources
      </Link>

      {!builtInEngine ? (
        <OfflineBanner />
      ) : (
        <>
          {/* Source Header */}
          <div className="flex flex-col gap-4 sm:flex-row sm:items-end sm:justify-between">
            <div>
              <div className="flex flex-wrap items-center gap-2">
                {source && (
                  <span className="rounded-md bg-[#FF5500]/12 px-2 py-0.5 font-mono text-[10px] font-semibold text-[#FF6B1A] uppercase">
                    {source.type}
                  </span>
                )}
                {source && !source.enabled && (
                  <span className="rounded-md bg-white/[0.06] px-2 py-0.5 text-[10px] font-medium text-[#66667A]">
                    Disabled
                  </span>
                )}
                {source?.folder_name && (
                  <span className="inline-flex items-center gap-1 rounded-md bg-[#18181E] px-2 py-0.5 font-mono text-[10px] text-[#A1A1B2] ring-1 ring-white/[0.07]">
                    <Folder className="h-3 w-3 text-[#66667A]" />
                    {source.folder_name}
                  </span>
                )}
              </div>
              <h1 className="mt-1.5 text-2xl font-bold tracking-tight text-[#F4F4F7]">
                {source?.name ?? `Source #${sourceId}`}
              </h1>
            </div>

            {source && (
              <div className="flex flex-wrap items-center gap-2">
                <button
                  type="button"
                  disabled={syncing}
                  onClick={() => void handleSyncSource()}
                  className="inline-flex items-center gap-1.5 rounded-lg bg-[#FF5500] px-3 py-1.5 text-xs font-semibold text-white transition-colors hover:bg-[#FF6B1A] disabled:opacity-50"
                >
                  <RefreshCw className={`h-3.5 w-3.5 ${syncing ? "animate-spin" : ""}`} />
                  {syncing ? "Syncing..." : "Sync source"}
                </button>
                <button
                  type="button"
                  onClick={() => void handleToggleEnabled()}
                  className={`rounded-lg border px-3 py-1.5 text-xs font-medium transition-colors ${
                    source.enabled
                      ? "border-[#F59E0B]/30 bg-[#F59E0B]/10 text-[#F59E0B] hover:bg-[#F59E0B]/20"
                      : "border-[#2DD4BF]/30 bg-[#2DD4BF]/10 text-[#2DD4BF] hover:bg-[#2DD4BF]/20"
                  }`}
                >
                  {source.enabled ? "Disable" : "Enable"}
                </button>
                <button
                  type="button"
                  onClick={() => setEditOpen(true)}
                  className="inline-flex items-center gap-1.5 rounded-lg border border-white/[0.08] bg-[#18181E] px-3 py-1.5 text-xs font-medium text-[#A1A1B2] hover:text-[#F4F4F7]"
                >
                  <Pencil className="h-3.5 w-3.5" />
                  Edit
                </button>
                <button
                  type="button"
                  onClick={() => setDeleteOpen(true)}
                  className="inline-flex items-center gap-1.5 rounded-lg border border-[#F43F5E]/25 bg-[#F43F5E]/10 px-3 py-1.5 text-xs font-medium text-[#FB7185] hover:bg-[#F43F5E]/20"
                >
                  <Trash2 className="h-3.5 w-3.5" />
                  Delete
                </button>
              </div>
            )}
          </div>

          {/* 4 Metric Cards */}
          {data && (
            <div className="grid grid-cols-2 gap-4 sm:grid-cols-4">
              <div className="rounded-xl border border-white/[0.07] bg-[#18181E] p-4">
                <div className="flex items-center justify-between">
                  <span className="text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                    Total
                  </span>
                  <Music className="h-4 w-4 text-[#66667A]" />
                </div>
                <p className="mt-2 font-mono text-2xl font-bold text-[#F4F4F7] tabular-nums">
                  {data.metrics.total}
                </p>
                <p className="mt-0.5 text-[11px] text-[#66667A]">tracked entries</p>
              </div>

              <div className="rounded-xl border border-white/[0.07] bg-[#18181E] p-4">
                <div className="flex items-center justify-between">
                  <span className="text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                    Delivered
                  </span>
                  <CheckCircle2 className="h-4 w-4 text-[#2DD4BF]" />
                </div>
                <p className="mt-2 font-mono text-2xl font-bold text-[#2DD4BF] tabular-nums">
                  {data.metrics.delivered}
                </p>
                <p className="mt-0.5 text-[11px] text-[#66667A]">in your library</p>
              </div>

              <div className="rounded-xl border border-white/[0.07] bg-[#18181E] p-4">
                <div className="flex items-center justify-between">
                  <span className="text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                    Active / Pending
                  </span>
                  <Clock className="h-4 w-4 text-[#FF6B1A]" />
                </div>
                <p className="mt-2 font-mono text-2xl font-bold text-[#FF6B1A] tabular-nums">
                  {data.metrics.pending}
                </p>
                <p className="mt-0.5 text-[11px] text-[#66667A]">queued or downloading</p>
              </div>

              <div className="rounded-xl border border-white/[0.07] bg-[#18181E] p-4">
                <div className="flex items-center justify-between">
                  <span className="text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                    Attention
                  </span>
                  <AlertTriangle className="h-4 w-4 text-[#FB7185]" />
                </div>
                <p className="mt-2 font-mono text-2xl font-bold text-[#FB7185] tabular-nums">
                  {data.metrics.failed}
                </p>
                <p className="mt-0.5 text-[11px] text-[#66667A]">need manual search</p>
              </div>
            </div>
          )}

          {/* Filter & Search Bar */}
          <form
            onSubmit={(e) => {
              e.preventDefault();
              setAppliedQuery(queryInput.trim());
              setPage(1);
            }}
            className="flex flex-wrap items-center gap-3"
          >
            <select
              value={statusFilter}
              onChange={(e) => {
                setStatusFilter(e.target.value);
                setPage(1);
              }}
              aria-label="Filter by status"
              className="rounded-lg border border-white/[0.08] bg-[#18181E] px-3 py-2 text-xs text-[#A1A1B2] focus:border-[#FF5500]/50 focus:outline-none"
            >
              <option value="">All Statuses</option>
              {statusOptions.map((st) => (
                <option key={st} value={st}>
                  {st.replace(/_/g, " ").replace(/\b\w/g, (c) => c.toUpperCase())}
                </option>
              ))}
            </select>

            <div className="relative flex-1 min-w-[200px]">
              <Search className="pointer-events-none absolute top-1/2 left-3 h-3.5 w-3.5 -translate-y-1/2 text-[#66667A]" />
              <input
                type="text"
                value={queryInput}
                onChange={(e) => setQueryInput(e.target.value)}
                placeholder="Search title or artist..."
                className="w-full rounded-lg border border-white/[0.08] bg-[#18181E] py-2 pr-8 pl-8.5 text-xs text-[#F4F4F7] placeholder:text-[#66667A] focus:border-[#FF5500]/50 focus:outline-none"
              />
              {queryInput && (
                <button
                  type="button"
                  onClick={() => {
                    setQueryInput("");
                    setAppliedQuery("");
                    setPage(1);
                  }}
                  className="absolute top-1/2 right-2.5 -translate-y-1/2 text-[#66667A] hover:text-[#F4F4F7]"
                  aria-label="Clear search"
                >
                  <X className="h-3.5 w-3.5" />
                </button>
              )}
            </div>

            <button
              type="submit"
              className="rounded-lg bg-[#FF5500] px-4 py-2 text-xs font-semibold text-white hover:bg-[#FF6B1A]"
            >
              Filter
            </button>
          </form>

          {error && (
            <div className="rounded-xl border border-[#F43F5E]/30 bg-[#F43F5E]/10 px-4 py-3 text-xs text-[#FB7185]">
              {error}
            </div>
          )}

          {/* Songs Table */}
          {loading ? (
            <div className="flex items-center justify-center py-20">
              <Loader2 className="h-6 w-6 animate-spin text-[#FF5500]" />
            </div>
          ) : !data || data.songs.length === 0 ? (
            <div className="rounded-xl border border-dashed border-white/[0.1] bg-[#18181E]/50 px-6 py-16 text-center">
              <Disc3 className="mx-auto h-9 w-9 text-[#66667A]" />
              <p className="mt-3 text-sm font-medium text-[#F4F4F7]">No tracks found</p>
              <p className="mt-1 text-xs text-[#66667A]">
                {appliedQuery || statusFilter
                  ? "Try clearing your filters."
                  : 'Click "Sync source" to ingest tracks from this source.'}
              </p>
            </div>
          ) : (
            <div className="overflow-x-auto rounded-xl border border-white/[0.08] bg-[#18181E]">
              <table className="w-full border-collapse text-left">
                <thead>
                  <tr className="border-b border-white/[0.07] bg-[#121216] text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                    <th className="px-4 py-3">
                      <button
                        type="button"
                        onClick={() => handleSort("title")}
                        className="hover:text-[#F4F4F7]"
                      >
                        Title {sort === "title" ? (dir === "asc" ? "↑" : "↓") : ""}
                      </button>
                    </th>
                    <th className="px-4 py-3">
                      <button
                        type="button"
                        onClick={() => handleSort("artist")}
                        className="hover:text-[#F4F4F7]"
                      >
                        Artist {sort === "artist" ? (dir === "asc" ? "↑" : "↓") : ""}
                      </button>
                    </th>
                    <th className="px-4 py-3">
                      <button
                        type="button"
                        onClick={() => handleSort("status")}
                        className="hover:text-[#F4F4F7]"
                      >
                        Status {sort === "status" ? (dir === "asc" ? "↑" : "↓") : ""}
                      </button>
                    </th>
                    <th className="px-4 py-3">Quality</th>
                    <th className="px-4 py-3">
                      <button
                        type="button"
                        onClick={() => handleSort("date_added")}
                        className="hover:text-[#F4F4F7]"
                      >
                        Updated {sort === "date_added" ? (dir === "asc" ? "↑" : "↓") : ""}
                      </button>
                    </th>
                    <th className="px-4 py-3 text-right">Actions</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-white/[0.05]">
                  {data.songs.map((song) => {
                    const lastUpdated =
                      song.date_delivered ??
                      song.date_downloaded ??
                      song.date_queued ??
                      song.date_added;
                    const expanded = expandedSongId === song.song_id;
                    const tl = tracklists[song.song_id];
                    const canPlay = Boolean(song.library_track_id || song.library_playlist_id);
                    const canSearch =
                      SEARCHABLE_STATUSES.has(song.status) ||
                      song.membership_status === "missing" ||
                      song.membership_status === "failed";

                    return (
                      <Fragment key={song.song_id}>
                        <tr
                          onClick={isDiscogs ? () => void handleToggleTracklist(song) : undefined}
                          className={`transition-colors hover:bg-[#202028] ${
                            isDiscogs ? "cursor-pointer" : ""
                          }`}
                        >
                          <td className="max-w-xs px-4 py-3 text-xs font-medium text-[#F4F4F7]">
                            <div className="flex items-center gap-2">
                              {isDiscogs && (
                                <ChevronRight
                                  className={`h-3.5 w-3.5 flex-shrink-0 text-[#66667A] transition-transform ${
                                    expanded ? "rotate-90 text-[#FF5500]" : ""
                                  }`}
                                />
                              )}
                              <span className="truncate" title={song.title}>
                                {song.title}
                              </span>
                            </div>
                          </td>
                          <td
                            className="max-w-[200px] truncate px-4 py-3 text-xs text-[#A1A1B2]"
                            title={song.artist}
                          >
                            {song.artist || "—"}
                          </td>
                          <td className="px-4 py-3">
                            <div className="flex items-center gap-1.5">
                              <StatusBadge status={song.status} />
                              {song.membership_status === "missing" && (
                                <StatusBadge status="missing" />
                              )}
                            </div>
                            {song.status_note && (
                              <p
                                data-status-note
                                className="mt-1 text-[11px] leading-tight text-[#A1A1B2]"
                              >
                                {formatSongStatusNote(song.status_note, Date.now())}
                              </p>
                            )}
                          </td>
                          <td className="px-4 py-3">
                            {song.selected_format ? (
                              <FormatBadge
                                format={song.selected_format}
                                bitrate={song.selected_bitrate}
                                compact
                              />
                            ) : (
                              <span className="text-xs text-[#66667A]">—</span>
                            )}
                          </td>
                          <td className="px-4 py-3 font-mono text-xs text-[#66667A] tabular-nums">
                            {formatDateShort(lastUpdated)}
                          </td>
                          <td
                            className="px-4 py-3 text-right"
                            onClick={(e) => e.stopPropagation()}
                          >
                            <div className="inline-flex items-center gap-1.5">
                              {canPlay && (
                                <button
                                  type="button"
                                  disabled={playingTrackId === song.library_track_id}
                                  onClick={() => void handlePlayDelivered(song)}
                                  className="inline-flex items-center gap-1 rounded-md bg-[#FF5500]/15 px-2.5 py-1 text-[11px] font-semibold text-[#FF6B1A] ring-1 ring-inset ring-[#FF5500]/30 transition-colors hover:bg-[#FF5500] hover:text-white"
                                >
                                  {playingTrackId === song.library_track_id ? (
                                    <Loader2 className="h-3 w-3 animate-spin" />
                                  ) : (
                                    <Play className="h-3 w-3 fill-current" />
                                  )}
                                  {song.library_playlist_id && !song.library_track_id
                                    ? "Open Album"
                                    : "Play"}
                                </button>
                              )}

                              {canSearch && (
                                <Link
                                  to={`/search/${encodeURIComponent(song.song_id)}`}
                                  state={{
                                    artist: song.artist,
                                    title: song.title,
                                    status: song.status,
                                    sourceId,
                                  }}
                                  className="inline-flex items-center gap-1 rounded-md bg-[#60A5FA]/12 px-2.5 py-1 text-[11px] font-medium text-[#60A5FA] ring-1 ring-inset ring-[#60A5FA]/25 transition-colors hover:bg-[#60A5FA]/22"
                                >
                                  <Search className="h-3 w-3" />
                                  Search
                                </Link>
                              )}
                            </div>
                          </td>
                        </tr>

                        {/* Expandable Discogs Tracklist */}
                        {isDiscogs && expanded && (
                          <tr className="bg-[#121216]">
                            <td colSpan={6} className="px-6 py-3.5">
                              <div className="border-l-2 border-[#FF5500]/35 pl-4">
                                {tl?.loading ? (
                                  <div className="flex items-center gap-2 text-xs text-[#66667A]">
                                    <Loader2 className="h-3.5 w-3.5 animate-spin text-[#FF5500]" />
                                    Fetching Discogs tracklist...
                                  </div>
                                ) : tl?.error ? (
                                  <p className="text-xs text-[#FB7185]">{tl.error}</p>
                                ) : !tl?.tracks || tl.tracks.length === 0 ? (
                                  <p className="text-xs text-[#66667A]">No tracks listed.</p>
                                ) : (
                                  <table className="w-full text-left">
                                    <thead>
                                      <tr className="text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                                        <th className="w-12 pb-2">#</th>
                                        <th className="pb-2">Track</th>
                                        <th className="w-16 pb-2">Time</th>
                                        <th className="w-24 pb-2 text-right" />
                                      </tr>
                                    </thead>
                                    <tbody className="divide-y divide-white/[0.04]">
                                      {tl.tracks.map((t, i) => {
                                        const q = `${tl.artist ?? song.artist} ${t.title}`.trim();
                                        return (
                                          <tr key={`${t.position}-${i}`} className="text-xs">
                                            <td className="py-1.5 font-mono text-[#66667A] tabular-nums">
                                              {t.position || i + 1}
                                            </td>
                                            <td className="py-1.5 text-[#A1A1B2]">{t.title}</td>
                                            <td className="py-1.5 font-mono text-[#66667A] tabular-nums">
                                              {t.duration || "—"}
                                            </td>
                                            <td className="py-1.5 text-right">
                                              <Link
                                                to={`/search/${encodeURIComponent(
                                                  song.song_id
                                                )}?q=${encodeURIComponent(q)}`}
                                                state={{
                                                  artist: song.artist,
                                                  title: t.title,
                                                  status: song.status,
                                                  sourceId,
                                                }}
                                                className="inline-flex items-center gap-1 rounded bg-[#60A5FA]/12 px-2 py-0.5 text-[11px] font-medium text-[#60A5FA] hover:bg-[#60A5FA]/20"
                                              >
                                                <Search className="h-2.5 w-2.5" />
                                                Search
                                              </Link>
                                            </td>
                                          </tr>
                                        );
                                      })}
                                    </tbody>
                                  </table>
                                )}
                              </div>
                            </td>
                          </tr>
                        )}
                      </Fragment>
                    );
                  })}
                </tbody>
              </table>

              {/* Pagination Footer */}
              {data.total_pages > 1 && (
                <div className="flex items-center justify-between border-t border-white/[0.07] bg-[#121216] px-4 py-3 text-xs text-[#A1A1B2]">
                  <span className="font-mono tabular-nums">
                    Page {data.page} of {data.total_pages} ({data.total} total)
                  </span>
                  <div className="flex items-center gap-1.5">
                    <button
                      type="button"
                      disabled={page <= 1}
                      onClick={() => setPage((p) => Math.max(1, p - 1))}
                      className="inline-flex items-center gap-1 rounded-md border border-white/[0.08] bg-[#18181E] px-2.5 py-1 text-xs disabled:opacity-40"
                    >
                      <ChevronLeft className="h-3.5 w-3.5" />
                      Prev
                    </button>
                    <button
                      type="button"
                      disabled={page >= data.total_pages}
                      onClick={() => setPage((p) => Math.min(data.total_pages, p + 1))}
                      className="inline-flex items-center gap-1 rounded-md border border-white/[0.08] bg-[#18181E] px-2.5 py-1 text-xs disabled:opacity-40"
                    >
                      Next
                      <ChevronRight className="h-3.5 w-3.5" />
                    </button>
                  </div>
                </div>
              )}
            </div>
          )}
        </>
      )}

      <SourceFormModal
        open={editOpen}
        mode="edit"
        initialSource={source}
        onClose={() => setEditOpen(false)}
        onSaved={(updated) => {
          setSource(updated);
          void loadData();
        }}
      />

      <ConfirmModal
        open={deleteOpen}
        title={`Delete "${source?.name ?? ""}"?`}
        description="This removes the source from future sync runs. Delivered audio files in your library and song history remain untouched."
        confirmLabel="Delete Source"
        tone="danger"
        busy={deleteBusy}
        onConfirm={() => void handleConfirmDelete()}
        onCancel={() => setDeleteOpen(false)}
      />
    </div>
  );
}
