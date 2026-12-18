import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Link } from "react-router-dom";
import {
  ArrowRight,
  Disc,
  FileText,
  Folder,
  Layers,
  Loader2,
  Music2,
  Pencil,
  Plus,
  Trash2,
  Youtube,
} from "lucide-react";
import { getAdapters } from "../adapters";
import { ConfirmModal } from "../components/ConfirmModal";
import { OfflineBanner } from "../components/OfflineBanner";
import { SourceFormModal } from "../components/SourceFormModal";
import { useEngineEvents } from "../hooks/useEngineEvents";
import { useLibraryChange } from "../hooks/useLibraryChange";
import { useSyncEvents } from "../hooks/useSyncEvents";
import { useEngineStore } from "../stores/engineStore";
import { useToastStore } from "../stores/toastStore";
import type { SourceItem, SourceType } from "../types/sync";

const TYPE_META: Record<
  SourceType,
  { label: string; color: string; bg: string; Icon: typeof Youtube }
> = {
  youtube: {
    label: "YouTube",
    color: "text-[#FB7185]",
    bg: "bg-[#F43F5E]/12",
    Icon: Youtube,
  },
  spotify: {
    label: "Spotify",
    color: "text-[#34D399]",
    bg: "bg-[#10B981]/12",
    Icon: Music2,
  },
  discogs: {
    label: "Discogs",
    color: "text-[#F59E0B]",
    bg: "bg-[#F59E0B]/12",
    Icon: Disc,
  },
  textfile: {
    label: "Text File",
    color: "text-[#60A5FA]",
    bg: "bg-[#60A5FA]/12",
    Icon: FileText,
  },
};

export function SourcesPage() {
  const pushToast = useToastStore((s) => s.push);

  useEngineEvents();
  const engineStatus = useEngineStore((s) => s.status);
  const engineError = useEngineStore((s) => s.error);
  const builtInEngine = useEngineStore((s) => s.builtInEngine);
  const waitingForEngineStatus = engineStatus === null && engineError === null;

  const [sources, setSources] = useState<SourceItem[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [typeFilter, setTypeFilter] = useState<"all" | SourceType>("all");
  const [togglingId, setTogglingId] = useState<number | null>(null);
  const loadSeqRef = useRef(0);

  const [modalOpen, setModalOpen] = useState(false);
  const [modalMode, setModalMode] = useState<"add" | "edit">("add");
  const [editingSource, setEditingSource] = useState<SourceItem | null>(null);
  const [deletingSource, setDeletingSource] = useState<SourceItem | null>(null);
  const [deleteBusy, setDeleteBusy] = useState(false);

  const loadSources = useCallback(async (silent = false) => {
    if (waitingForEngineStatus || !builtInEngine) {
      setLoading(true);
      return;
    }
    const seq = ++loadSeqRef.current;
    if (!silent) setLoading(true);
    setError(null);
    try {
      const list = await getAdapters().syncApi.listSources();
      if (seq !== loadSeqRef.current) return;
      setSources(list);
    } catch (err) {
      if (seq !== loadSeqRef.current) return;
      setError(err instanceof Error ? err.message : "Failed to load sources");
    } finally {
      if (seq === loadSeqRef.current) {
        setLoading(false);
      }
    }
  }, [builtInEngine, waitingForEngineStatus]);

  useSyncEvents(["sources", "songs"], () => void loadSources(true));
  // A dest folder renamed in the Finder pane renames its source's folder, which only the
  // library change announces.
  useLibraryChange((change) => {
    if (change.reason === "folder") void loadSources(true);
  });

  useEffect(() => {
    void loadSources();
  }, [loadSources]);

  const filteredSources = useMemo(() => {
    const list =
      typeFilter === "all" ? sources : sources.filter((s) => s.type === typeFilter);
    return [...list].sort((a, b) => Number(b.enabled) - Number(a.enabled) || a.name.localeCompare(b.name));
  }, [sources, typeFilter]);

  const handleToggleEnabled = async (source: SourceItem) => {
    setTogglingId(source.id);
    try {
      const updated = await getAdapters().syncApi.updateSource(source.id, {
        enabled: !source.enabled,
      });
      setSources((prev) => prev.map((s) => (s.id === source.id ? updated : s)));
      pushToast(
        `${updated.name} ${updated.enabled ? "enabled" : "disabled"}`,
        "success"
      );
    } catch (err) {
      pushToast(err instanceof Error ? err.message : "Failed to update source", "error");
    } finally {
      setTogglingId(null);
    }
  };

  const handleConfirmDelete = async () => {
    if (!deletingSource) return;
    setDeleteBusy(true);
    try {
      await getAdapters().syncApi.deleteSource(deletingSource.id);
      setSources((prev) => prev.filter((s) => s.id !== deletingSource.id));
      pushToast(`Deleted source "${deletingSource.name}"`, "success");
      setDeletingSource(null);
    } catch (err) {
      pushToast(err instanceof Error ? err.message : "Failed to delete source", "error");
    } finally {
      setDeleteBusy(false);
    }
  };

  const openAddModal = () => {
    setModalMode("add");
    setEditingSource(null);
    setModalOpen(true);
  };

  const openEditModal = (src: SourceItem) => {
    setModalMode("edit");
    setEditingSource(src);
    setModalOpen(true);
  };

  return (
    <div className="mx-auto max-w-7xl space-y-6">
      <div className="flex flex-col gap-4 sm:flex-row sm:items-end sm:justify-between">
        <div>
          <div className="flex items-center gap-2 text-[11px] font-medium tracking-[0.14em] text-[#FF5500] uppercase">
            <Layers className="h-3.5 w-3.5" />
            Sync Pipeline
          </div>
          <h1 className="mt-1 text-2xl font-bold tracking-tight text-[#F4F4F7]">Sources</h1>
          <p className="mt-1 text-xs text-[#66667A]">
            Playlists, Discogs crates, and text lists synced into SoulseekSync folders.
          </p>
        </div>

        <button
          type="button"
          onClick={openAddModal}
          disabled={waitingForEngineStatus || !builtInEngine}
          className="inline-flex items-center gap-1.5 rounded-lg bg-[#FF5500] px-4 py-2 text-xs font-semibold text-white shadow-lg shadow-[#FF5500]/20 transition-colors hover:bg-[#FF6B1A] disabled:opacity-40"
        >
          <Plus className="h-4 w-4" />
          Add Source
        </button>
      </div>

      {!builtInEngine ? (
        <OfflineBanner />
      ) : (
        <>
          {/* Type Filter Pills */}
          <div className="flex flex-wrap items-center gap-1.5 rounded-xl border border-white/[0.07] bg-[#121216] p-1 w-fit">
            {(
              [
                ["all", "All"],
                ["youtube", "YouTube"],
                ["spotify", "Spotify"],
                ["discogs", "Discogs"],
                ["textfile", "Text File"],
              ] as const
            ).map(([key, label]) => {
              const count =
                key === "all"
                  ? sources.length
                  : sources.filter((s) => s.type === key).length;
              return (
                <button
                  key={key}
                  type="button"
                  onClick={() => setTypeFilter(key)}
                  className={`rounded-lg px-3 py-1.5 text-xs font-medium transition-colors ${
                    typeFilter === key
                      ? "bg-[#24242E] text-[#F4F4F7]"
                      : "text-[#66667A] hover:text-[#A1A1B2]"
                  }`}
                >
                  {label}
                  <span className="ml-1.5 font-mono text-[10px] opacity-70 tabular-nums">
                    {count}
                  </span>
                </button>
              );
            })}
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
          ) : filteredSources.length === 0 ? (
            <div className="rounded-xl border border-dashed border-white/[0.1] bg-[#18181E]/50 px-6 py-16 text-center">
              <Layers className="mx-auto h-10 w-10 text-[#66667A]" />
              <p className="mt-3 text-sm font-semibold text-[#F4F4F7]">No sync sources yet</p>
              <p className="mt-1 text-xs text-[#66667A]">
                Add a YouTube, Spotify, Discogs, or Text File source to start syncing.
              </p>
              <button
                type="button"
                onClick={openAddModal}
                className="mt-4 inline-flex items-center gap-1.5 rounded-lg bg-[#FF5500] px-4 py-2 text-xs font-semibold text-white hover:bg-[#FF6B1A]"
              >
                <Plus className="h-3.5 w-3.5" />
                Add First Source
              </button>
            </div>
          ) : (
            <div className="grid grid-cols-1 gap-4 md:grid-cols-2 xl:grid-cols-3">
              {filteredSources.map((src) => {
                const meta = TYPE_META[src.type] ?? TYPE_META.textfile;
                const Icon = meta.Icon;
                const m = src.metrics;
                const pct =
                  m && m.total > 0 ? Math.round((m.delivered / m.total) * 100) : null;

                return (
                  <div
                    key={src.id}
                    className={`flex flex-col justify-between rounded-xl border p-4 transition-all ${
                      src.enabled
                        ? "border-white/[0.08] bg-[#18181E] hover:border-white/[0.16]"
                        : "border-white/[0.05] bg-[#141419] opacity-75"
                    }`}
                  >
                    <div>
                      <div className="flex items-start justify-between gap-3">
                        <div className="flex min-w-0 items-center gap-2.5">
                          <div
                            className={`flex h-9 w-9 flex-shrink-0 items-center justify-center rounded-lg ${meta.bg} ${meta.color}`}
                          >
                            <Icon className="h-4.5 w-4.5" />
                          </div>
                          <div className="min-w-0">
                            <div className="flex items-center gap-2">
                              <Link
                                to={`/sources/${src.id}`}
                                className="truncate text-sm font-semibold text-[#F4F4F7] hover:text-[#FF6B1A]"
                              >
                                {src.name}
                              </Link>
                              {!src.enabled && (
                                <span className="rounded bg-white/[0.06] px-1.5 py-0.5 text-[10px] font-medium text-[#66667A]">
                                  Disabled
                                </span>
                              )}
                            </div>
                            <p className="mt-0.5 text-[11px] text-[#66667A]">
                              {meta.label}
                              {src.type === "discogs" && src.config.list_type
                                ? ` · ${src.config.list_type}`
                                : ""}
                              {src.type === "textfile" && src.config.mode
                                ? ` · ${src.config.mode} mode`
                                : ""}
                            </p>
                          </div>
                        </div>

                        {/* Quick Enable / Disable Switch */}
                        <button
                          type="button"
                          role="switch"
                          aria-checked={src.enabled}
                          aria-label={src.enabled ? `Disable ${src.name}` : `Enable ${src.name}`}
                          disabled={togglingId === src.id}
                          onClick={() => void handleToggleEnabled(src)}
                          className={`relative inline-flex h-5 w-9 flex-shrink-0 items-center rounded-full transition-colors ${
                            src.enabled ? "bg-[#2DD4BF]" : "bg-[#2A2A36]"
                          }`}
                        >
                          <span
                            className={`inline-block h-3.5 w-3.5 transform rounded-full bg-[#0C0C0E] shadow transition-transform ${
                              src.enabled ? "translate-x-4.5" : "translate-x-1"
                            }`}
                          />
                        </button>
                      </div>

                      {src.folder_name && (
                        <div className="mt-3 inline-flex max-w-full items-center gap-1.5 rounded-md bg-[#121216] px-2 py-1 font-mono text-[11px] text-[#A1A1B2] ring-1 ring-white/[0.06]">
                          <Folder className="h-3 w-3 flex-shrink-0 text-[#66667A]" />
                          <span className="truncate">{src.folder_name}</span>
                        </div>
                      )}

                      {m && (
                        <div className="mt-3.5 space-y-1.5">
                          <div className="flex items-center justify-between font-mono text-[11px] tabular-nums">
                            <span className="text-[#2DD4BF]">{m.delivered} delivered</span>
                            <span className="text-[#66667A]">
                              {m.pending} active · {m.failed} attention
                            </span>
                          </div>
                          <div className="h-1.5 w-full overflow-hidden rounded-full bg-[#24242E]">
                            <div
                              className="h-full rounded-full bg-[#2DD4BF]"
                              style={{ width: `${pct ?? 0}%` }}
                            />
                          </div>
                        </div>
                      )}
                    </div>

                    <div className="mt-4 flex items-center justify-between border-t border-white/[0.06] pt-3">
                      <div className="flex items-center gap-1.5">
                        <button
                          type="button"
                          onClick={() => openEditModal(src)}
                          className="inline-flex items-center gap-1 rounded-md border border-white/[0.07] bg-[#121216] px-2.5 py-1.5 text-[11px] font-medium text-[#A1A1B2] transition-colors hover:text-[#F4F4F7]"
                        >
                          <Pencil className="h-3 w-3" />
                          Edit
                        </button>
                        <button
                          type="button"
                          onClick={() => setDeletingSource(src)}
                          className="inline-flex items-center gap-1 rounded-md border border-[#F43F5E]/20 bg-[#F43F5E]/8 px-2.5 py-1.5 text-[11px] font-medium text-[#FB7185] transition-colors hover:bg-[#F43F5E]/16"
                        >
                          <Trash2 className="h-3 w-3" />
                          Delete
                        </button>
                      </div>

                      <Link
                        to={`/sources/${src.id}`}
                        className="inline-flex items-center gap-1 text-xs font-medium text-[#FF6B1A] hover:text-[#FF5500]"
                      >
                        Tracks
                        <ArrowRight className="h-3.5 w-3.5" />
                      </Link>
                    </div>
                  </div>
                );
              })}
            </div>
          )}
        </>
      )}

      <SourceFormModal
        open={modalOpen}
        mode={modalMode}
        initialSource={editingSource}
        defaultType={typeFilter === "all" ? "youtube" : typeFilter}
        onClose={() => setModalOpen(false)}
        onSaved={() => void loadSources(true)}
      />

      <ConfirmModal
        open={Boolean(deletingSource)}
        title={`Delete "${deletingSource?.name ?? ""}"?`}
        description="This removes the source from future sync runs. Delivered audio files in your library and song history remain untouched."
        confirmLabel="Delete Source"
        tone="danger"
        busy={deleteBusy}
        onConfirm={() => void handleConfirmDelete()}
        onCancel={() => setDeletingSource(null)}
      />
    </div>
  );
}
