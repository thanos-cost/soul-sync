import { useEffect, useRef, useState } from "react";
import { Loader2, Sparkles, Upload, X } from "lucide-react";
import { getAdapters, type ProviderCredentialsStatus } from "../adapters";
import { useToastStore } from "../stores/toastStore";
import type {
  CreateSourcePayload,
  SourceItem,
  SourceType,
  UpdateSourcePayload,
} from "../types/sync";

export interface SourceFormModalProps {
  open: boolean;
  mode: "add" | "edit";
  initialSource?: SourceItem | null;
  defaultType?: SourceType;
  onClose: () => void;
  onSaved: (source: SourceItem) => void;
}

const SYNC_ERROR_TOAST_MS = 12_000;

const REMOTE_SOURCE_TYPES: ReadonlySet<SourceType> = new Set([
  "youtube",
  "spotify",
  "discogs",
]);

const SOURCE_TYPE_OPTIONS: Array<{ value: SourceType; label: string; hint: string }> = [
  { value: "youtube", label: "YouTube Playlist", hint: "Sync tracks from a public YouTube playlist" },
  {
    value: "spotify",
    label: "Spotify Playlist",
    hint: "A playlist you own or collaborate on. Other users' public playlists and Spotify editorial playlists are unavailable in Spotify Development Mode.",
  },
  { value: "discogs", label: "Discogs Collection / Wantlist", hint: "Sync full albums from a Discogs user" },
  { value: "textfile", label: "Text File List", hint: "Manual list of tracks or albums (one per line)" },
];

/** Where the Spotify credentials come from. `status` is null until the engine answers. */
function spotifyHint(status: ProviderCredentialsStatus | null): string {
  if (!status) return "Requires Spotify app credentials and a connected account in Settings.";
  return status.spotifyClientIdConfigured &&
    status.spotifyClientSecretConfigured &&
    status.spotifyConnected
    ? "Uses the Spotify account connected in Settings."
    : "Spotify is not configured. Save your Client ID and Client Secret and connect Spotify in Settings.";
}

function discogsHint(status: ProviderCredentialsStatus | null): string {
  if (!status) return "Requires a Discogs personal access token in Settings.";
  return status.discogsConfigured
    ? "Uses the Discogs token saved in Settings."
    : "Discogs is not configured. Save a personal access token in Settings.";
}

export function SourceFormModal({
  open,
  mode,
  initialSource,
  defaultType = "youtube",
  onClose,
  onSaved,
}: SourceFormModalProps) {
  const pushToast = useToastStore((s) => s.push);
  const fileInputRef = useRef<HTMLInputElement | null>(null);

  const [type, setType] = useState<SourceType>(defaultType);
  const [name, setName] = useState("");
  const [playlistUrl, setPlaylistUrl] = useState("");
  const [username, setUsername] = useState("");
  const [listType, setListType] = useState<"collection" | "wantlist">("collection");
  const [textMode, setTextMode] = useState<"track" | "album">("track");
  const [songsText, setSongsText] = useState("");
  const [probing, setProbing] = useState(false);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [dragOver, setDragOver] = useState(false);
  const [credentials, setCredentials] = useState<ProviderCredentialsStatus | null>(null);
  const credentialsReadRef = useRef<Promise<ProviderCredentialsStatus> | null>(null);
  const probeSeqRef = useRef(0);

  // A probe belongs to one URL in one open dialog. Anything else makes its answer stale.
  useEffect(
    () => () => {
      probeSeqRef.current += 1;
      setProbing(false);
    },
    [open, type, playlistUrl]
  );

  // Reads once per opening of the dialog, which StrictMode's repeated effect reuses.
  useEffect(() => {
    const { desktopShell } = getAdapters();
    if (!open) {
      credentialsReadRef.current = null;
      setCredentials(null);
      return;
    }
    if (type !== "spotify" && type !== "discogs") return;
    let cancelled = false;
    credentialsReadRef.current ??= desktopShell.getProviderCredentialsStatus();
    credentialsReadRef.current.then(
      (status) => {
        if (!cancelled) setCredentials(status);
      },
      () => {
        // The hint then names Settings without saying what is saved there.
      }
    );
    return () => {
      cancelled = true;
    };
  }, [open, type]);

  useEffect(() => {
    if (!open) return;
    setError(null);
    if (mode === "edit" && initialSource) {
      setType(initialSource.type);
      setName(initialSource.name);
      setPlaylistUrl(initialSource.config.playlist_url ?? "");
      setUsername(initialSource.config.username ?? "");
      setListType(initialSource.config.list_type ?? "collection");
      setTextMode(initialSource.config.mode ?? "track");
      setSongsText(initialSource.songs_text ?? "");
    } else {
      setType(defaultType);
      setName("");
      setPlaylistUrl("");
      setUsername("");
      setListType("collection");
      setTextMode("track");
      setSongsText("");
    }
  }, [defaultType, initialSource, mode, open]);

  useEffect(() => {
    if (!open) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape" && !saving) onClose();
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [onClose, open, saving]);

  if (!open) return null;

  const canProbe =
    (type === "youtube" || type === "spotify") && playlistUrl.trim().length > 8;

  const handleProbe = async () => {
    if (!canProbe) return;
    setProbing(true);
    setError(null);
    const seq = ++probeSeqRef.current;
    try {
      const res = await getAdapters().syncApi.probeSource({
        type,
        playlist_url: playlistUrl.trim(),
      });
      if (seq !== probeSeqRef.current) return;
      const fetchedName = res.name ?? res.title;
      if (fetchedName) {
        setName(fetchedName);
        pushToast(
          res.track_count != null
            ? `Found "${fetchedName}" (${res.track_count} tracks)`
            : `Fetched playlist name: "${fetchedName}"`,
          "success"
        );
      } else if (res.error) {
        setError(res.error);
      } else {
        pushToast("Could not detect playlist name automatically", "warning");
      }
    } catch (err) {
      if (seq !== probeSeqRef.current) return;
      setError(err instanceof Error ? err.message : "Failed to fetch playlist name");
    } finally {
      if (seq === probeSeqRef.current) setProbing(false);
    }
  };

  const handleLoadTxtFile = (file: File | undefined) => {
    if (!file) return;
    if (!file.name.toLowerCase().endsWith(".txt")) {
      setError("Please select a .txt file");
      return;
    }
    const reader = new FileReader();
    reader.onload = () => {
      if (typeof reader.result === "string") {
        setSongsText(reader.result.trim());
        setError(null);
      }
    };
    reader.readAsText(file);
  };

  const validate = (): string | null => {
    if (!name.trim()) return "Name is required.";
    if ((type === "youtube" || type === "spotify") && !playlistUrl.trim()) {
      return `Playlist URL is required for ${type === "youtube" ? "YouTube" : "Spotify"} sources.`;
    }
    if (type === "discogs" && !username.trim()) {
      return "Discogs username is required.";
    }
    if (type === "textfile" && !songsText.trim()) {
      return "Enter at least one track or album line.";
    }
    return null;
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    const validationErr = validate();
    if (validationErr) {
      setError(validationErr);
      return;
    }

    setSaving(true);
    setError(null);
    try {
      const syncApi = getAdapters().syncApi;
      if (mode === "add") {
        const payload: CreateSourcePayload = {
          type,
          name: name.trim(),
          ...(type === "youtube" || type === "spotify"
            ? { playlist_url: playlistUrl.trim() }
            : {}),
          ...(type === "discogs"
            ? { username: username.trim(), list_type: listType }
            : {}),
          ...(type === "textfile"
            ? { mode: textMode, songs_text: songsText.trim() }
            : {}),
        };
        const created = await syncApi.createSource(payload);
        pushToast(`Added source "${created.name}"`, "success");
        onSaved(created);
        onClose();
        if (REMOTE_SOURCE_TYPES.has(created.type)) {
          void syncApi.syncSource(created.id).then(
            (res) => {
              const addedLabel = res.added === 1 ? "1 new track" : `${res.added} new tracks`;
              pushToast(
                `Synced "${created.name}" (${res.fetched} fetched, ${addedLabel}, ${res.total_memberships} total)`,
                "success"
              );
              onSaved(created);
            },
            (err: unknown) => {
              const detail = err instanceof Error ? err.message : null;
              pushToast(
                detail
                  ? `Added "${created.name}", but initial sync failed: ${detail}`
                  : `Added "${created.name}", but initial sync failed`,
                "error",
                SYNC_ERROR_TOAST_MS
              );
            }
          );
        }
        return;
      } else if (initialSource) {
        const payload: UpdateSourcePayload = {
          name: name.trim(),
          ...(type === "youtube" || type === "spotify"
            ? { playlist_url: playlistUrl.trim() }
            : {}),
          ...(type === "discogs"
            ? { username: username.trim(), list_type: listType }
            : {}),
          ...(type === "textfile"
            ? { mode: textMode, songs_text: songsText.trim() }
            : {}),
        };
        const updated = await syncApi.updateSource(initialSource.id, payload);
        pushToast(`Updated "${updated.name}"`, "success");
        onSaved(updated);
      }
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to save source");
    } finally {
      setSaving(false);
    }
  };

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/70 p-4 backdrop-blur-sm"
      role="dialog"
      aria-modal="true"
      aria-labelledby="source-modal-title"
      onClick={() => !saving && onClose()}
    >
      <div
        className="max-h-[90vh] w-full max-w-xl overflow-y-auto rounded-xl border border-white/[0.1] bg-[#18181E] shadow-2xl"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="flex items-center justify-between border-b border-white/[0.07] px-5 py-4">
          <h2 id="source-modal-title" className="text-base font-semibold text-[#F4F4F7]">
            {mode === "edit" ? "Edit Source" : "Add Sync Source"}
          </h2>
          <button
            type="button"
            onClick={onClose}
            disabled={saving}
            className="rounded-md p-1 text-[#66667A] hover:bg-white/[0.06] hover:text-[#F4F4F7]"
            aria-label="Close modal"
          >
            <X className="h-4 w-4" />
          </button>
        </div>

        <form onSubmit={handleSubmit} className="space-y-4 p-5">
          {error && (
            <div className="rounded-lg border border-[#F43F5E]/30 bg-[#F43F5E]/10 px-3.5 py-2.5 text-xs text-[#FB7185]">
              {error}
            </div>
          )}

          {/* Source Type */}
          <div>
            <label className="mb-1.5 block text-xs font-medium text-[#A1A1B2]">
              Source Type
            </label>
            <div className="grid grid-cols-2 gap-2">
              {SOURCE_TYPE_OPTIONS.map((opt) => {
                const selected = type === opt.value;
                return (
                  <button
                    key={opt.value}
                    type="button"
                    disabled={mode === "edit"}
                    onClick={() => setType(opt.value)}
                    className={`rounded-lg border px-3 py-2 text-left transition-colors ${
                      selected
                        ? "border-[#FF5500]/50 bg-[#FF5500]/12 text-[#F4F4F7]"
                        : "border-white/[0.07] bg-[#121216] text-[#A1A1B2] hover:border-white/[0.14]"
                    } ${mode === "edit" ? "opacity-60" : ""}`}
                  >
                    <div className="text-xs font-semibold">{opt.label}</div>
                    <div className="mt-0.5 text-[10px] text-[#66667A]">{opt.hint}</div>
                  </button>
                );
              })}
            </div>
          </div>

          {/* Type-specific fields */}
          <div className="rounded-lg border border-white/[0.07] bg-[#121216] p-4 space-y-4">
            {(type === "youtube" || type === "spotify") && (
              <div>
                <label
                  htmlFor="source-playlist-url"
                  className="mb-1.5 block text-xs font-medium text-[#A1A1B2]"
                >
                  Playlist URL
                </label>
                <div className="flex gap-2">
                  <input
                    id="source-playlist-url"
                    type="url"
                    value={playlistUrl}
                    onChange={(e) => setPlaylistUrl(e.target.value)}
                    placeholder={
                      type === "youtube"
                        ? "https://www.youtube.com/playlist?list=..."
                        : "https://open.spotify.com/playlist/..."
                    }
                    className="flex-1 rounded-lg border border-white/[0.08] bg-[#0C0C0E] px-3 py-2 text-xs text-[#F4F4F7] placeholder:text-[#66667A] focus:border-[#FF5500]/60 focus:outline-none"
                  />
                  <button
                    type="button"
                    onClick={() => void handleProbe()}
                    disabled={!canProbe || probing}
                    className="inline-flex items-center gap-1.5 rounded-lg border border-[#2DD4BF]/30 bg-[#2DD4BF]/10 px-3 py-2 text-xs font-medium text-[#2DD4BF] transition-colors hover:bg-[#2DD4BF]/20 disabled:opacity-40 whitespace-nowrap"
                  >
                    {probing ? (
                      <Loader2 className="h-3.5 w-3.5 animate-spin" />
                    ) : (
                      <Sparkles className="h-3.5 w-3.5" />
                    )}
                    Fetch playlist name
                  </button>
                </div>
                {type === "spotify" && (
                  <p className="mt-1.5 text-[11px] text-[#66667A]">
                    {spotifyHint(credentials)}
                  </p>
                )}
              </div>
            )}

            {type === "discogs" && (
              <>
                <div>
                  <label
                    htmlFor="discogs-username"
                    className="mb-1.5 block text-xs font-medium text-[#A1A1B2]"
                  >
                    Discogs Username
                  </label>
                  <input
                    id="discogs-username"
                    type="text"
                    value={username}
                    onChange={(e) => setUsername(e.target.value)}
                    placeholder="e.g. vinyl_collector"
                    className="w-full rounded-lg border border-white/[0.08] bg-[#0C0C0E] px-3 py-2 text-xs text-[#F4F4F7] placeholder:text-[#66667A] focus:border-[#FF5500]/60 focus:outline-none"
                  />
                </div>
                <div>
                  <span className="mb-2 block text-xs font-medium text-[#A1A1B2]">List Type</span>
                  <div className="flex gap-4">
                    {(["collection", "wantlist"] as const).map((lt) => (
                      <label
                        key={lt}
                        className="flex cursor-pointer items-center gap-2 text-xs text-[#F4F4F7]"
                      >
                        <input
                          type="radio"
                          name="discogs_list_type"
                          value={lt}
                          checked={listType === lt}
                          onChange={() => setListType(lt)}
                          className="accent-[#FF5500]"
                        />
                        {lt === "collection"
                          ? "Collection — albums you own"
                          : "Wantlist — albums you want"}
                      </label>
                    ))}
                  </div>
                  <p className="mt-1.5 text-[11px] text-[#66667A]">
                    {discogsHint(credentials)}
                  </p>
                </div>
              </>
            )}

            {type === "textfile" && (
              <>
                <div>
                  <span className="mb-2 block text-xs font-medium text-[#A1A1B2]">Mode</span>
                  <div className="flex gap-4">
                    {(["track", "album"] as const).map((m) => (
                      <label
                        key={m}
                        className="flex cursor-pointer items-center gap-2 text-xs text-[#F4F4F7]"
                      >
                        <input
                          type="radio"
                          name="textfile_mode"
                          value={m}
                          checked={textMode === m}
                          onChange={() => setTextMode(m)}
                          className="accent-[#FF5500]"
                        />
                        {m === "track"
                          ? "Track (Artist - Title)"
                          : "Album (Artist - Album)"}
                      </label>
                    ))}
                  </div>
                </div>

                <div>
                  <label
                    htmlFor="songs-textarea"
                    className="mb-1.5 block text-xs font-medium text-[#A1A1B2]"
                  >
                    Entries (one per line)
                  </label>
                  <div
                    onClick={() => fileInputRef.current?.click()}
                    onDragOver={(e) => {
                      e.preventDefault();
                      setDragOver(true);
                    }}
                    onDragLeave={() => setDragOver(false)}
                    onDrop={(e) => {
                      e.preventDefault();
                      setDragOver(false);
                      handleLoadTxtFile(e.dataTransfer.files?.[0]);
                    }}
                    className={`mb-2 flex cursor-pointer items-center justify-center gap-2 rounded-lg border border-dashed px-3 py-3 text-xs transition-colors ${
                      dragOver
                        ? "border-[#FF5500] bg-[#FF5500]/10 text-[#F4F4F7]"
                        : "border-white/[0.12] bg-[#0C0C0E]/60 text-[#66667A] hover:border-white/[0.2] hover:text-[#A1A1B2]"
                    }`}
                  >
                    <Upload className="h-3.5 w-3.5" />
                    <span>Drop a .txt file here or click to browse</span>
                    <input
                      ref={fileInputRef}
                      type="file"
                      accept=".txt"
                      className="hidden"
                      onChange={(e) => handleLoadTxtFile(e.target.files?.[0])}
                    />
                  </div>
                  <textarea
                    id="songs-textarea"
                    rows={7}
                    value={songsText}
                    onChange={(e) => setSongsText(e.target.value)}
                    placeholder={
                      textMode === "track"
                        ? "Four Tet - Baby\nBurial - Archangel"
                        : "Boards of Canada - Music Has the Right to Children\nDaft Punk - Discovery"
                    }
                    className="w-full resize-y rounded-lg border border-white/[0.08] bg-[#0C0C0E] p-3 font-mono text-xs text-[#F4F4F7] placeholder:text-[#66667A] focus:border-[#FF5500]/60 focus:outline-none"
                  />
                </div>
              </>
            )}
          </div>

          {/* Name */}
          <div>
            <label htmlFor="source-name" className="mb-1.5 block text-xs font-medium text-[#A1A1B2]">
              Crate / Source Name
            </label>
            <input
              id="source-name"
              type="text"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="e.g. Late Night House"
              className="w-full rounded-lg border border-white/[0.08] bg-[#0C0C0E] px-3 py-2 text-xs text-[#F4F4F7] placeholder:text-[#66667A] focus:border-[#FF5500]/60 focus:outline-none"
              required
            />
            <p className="mt-1 text-[11px] text-[#66667A]">
              Delivered audio files land inside a frozen folder derived from this name.
            </p>
          </div>

          {/* Footer actions */}
          <div className="flex items-center justify-end gap-2.5 pt-2">
            <button
              type="button"
              onClick={onClose}
              disabled={saving}
              className="rounded-lg border border-white/[0.08] bg-[#202028] px-4 py-2 text-xs font-medium text-[#A1A1B2] hover:text-[#F4F4F7]"
            >
              Cancel
            </button>
            <button
              type="submit"
              disabled={saving}
              className="inline-flex items-center gap-1.5 rounded-lg bg-[#FF5500] px-4 py-2 text-xs font-semibold text-white transition-colors hover:bg-[#FF6B1A] disabled:opacity-50"
            >
              {saving && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
              {mode === "edit" ? "Save Changes" : "Add Source"}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}
