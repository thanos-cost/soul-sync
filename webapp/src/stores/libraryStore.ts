import { create } from "zustand";
import { getAdapters } from "../adapters";
import type { AnalysisProgress, LibraryRoot, Track, PlaylistSummary } from "../types/library";
import { patchTracks } from "../utils/patchTracks";
import { usePlayerStore } from "./playerStore";
import { useToastStore } from "./toastStore";

interface LibraryState {
  roots: LibraryRoot[];
  selectedRootKey: string;
  playlists: PlaylistSummary[];
  loadingRoots: boolean;
  loadingPlaylists: boolean;
  rescanning: boolean;
  error: string | null;
  initialized: boolean;
  /** Null until the desktop app reports it. */
  analysisProgress: AnalysisProgress | null;
  /** Every track of both library roots, the source of library-scope tag filter results. Null until loaded. */
  allTracks: Track[] | null;
  loadingAllTracks: boolean;

  init: () => Promise<void>;
  refreshRoots: () => Promise<void>;
  selectRoot: (rootKey: string) => Promise<void>;
  refreshPlaylists: (rootKey?: string) => Promise<void>;
  rescan: (rootKey?: string) => Promise<void>;
  setAnalysisProgress: (progress: AnalysisProgress) => void;
  /** Loads `allTracks` once; later calls reuse it until `clearAllTracks`. Desktop app only. */
  loadAllTracks: () => Promise<void>;
  /** Drops `allTracks` after a change that adds, removes or re-keys tracks. */
  clearAllTracks: () => void;
  /** Swaps fresh track records into `allTracks`, such as after a custom tag change. */
  patchAllTracks: (fresh: Track[]) => void;
  /**
   * Moves a track's file to the macOS Trash, drops it from the queue and shows a toast. The
   * library change event then reloads the lists. Desktop app only.
   */
  deleteTrack: (track: Track) => Promise<void>;
}

/** Bumped by `clearAllTracks`, so a load that started before a structural change loads again. */
let allTracksGeneration = 0;
let allTracksLoad: Promise<void> | null = null;

export const useLibraryStore = create<LibraryState>((set, get) => ({
  roots: [],
  selectedRootKey: "dest",
  playlists: [],
  loadingRoots: false,
  loadingPlaylists: false,
  rescanning: false,
  error: null,
  initialized: false,
  analysisProgress: null,
  allTracks: null,
  loadingAllTracks: false,

  init: async () => {
    const { library } = getAdapters();
    set({ loadingRoots: true, error: null });
    try {
      const roots = await library.listRoots();
      const currentKey = get().selectedRootKey;
      const validKey = roots.some((r) => r.key === currentKey)
        ? currentKey
        : roots[0]?.key ?? "dest";
      set({
        roots,
        selectedRootKey: validKey,
        loadingRoots: false,
        initialized: true,
      });
      await get().refreshPlaylists(validKey);
    } catch (err) {
      set({
        loadingRoots: false,
        initialized: true,
        error: err instanceof Error ? err.message : "Failed to load library roots",
      });
    }
  },

  refreshRoots: async () => {
    const { library } = getAdapters();
    if (typeof library.listRoots !== "function") return;
    try {
      const roots = await library.listRoots();
      const currentKey = get().selectedRootKey;
      const validKey = roots.some((r) => r.key === currentKey)
        ? currentKey
        : roots[0]?.key ?? "dest";
      set({ roots, selectedRootKey: validKey });
      if (validKey !== currentKey) {
        await get().refreshPlaylists(validKey);
      }
    } catch {
      // Keep existing root list on transient background refresh errors.
    }
  },

  selectRoot: async (rootKey) => {
    set({ selectedRootKey: rootKey });
    await get().refreshPlaylists(rootKey);
  },

  refreshPlaylists: async (rootKey) => {
    const key = rootKey ?? get().selectedRootKey;
    const { library } = getAdapters();
    set({ loadingPlaylists: true, error: null });
    try {
      const playlists = await library.listPlaylists(key);
      set({ playlists, loadingPlaylists: false });
    } catch (err) {
      set({
        loadingPlaylists: false,
        error: err instanceof Error ? err.message : "Failed to load playlists",
      });
    }
  },

  rescan: async (rootKey) => {
    const key = rootKey ?? get().selectedRootKey;
    const { library } = getAdapters();
    set({ rescanning: true });
    try {
      const result = await library.rescan(key);
      usePlayerStore.getState().resetWaveforms();
      useToastStore
        .getState()
        .push(
          `Rescanned library: ${result.playlists} playlists, ${result.tracks} tracks`,
          "success"
        );
      await get().init();
    } catch (err) {
      const msg = err instanceof Error ? err.message : "Library rescan failed";
      useToastStore.getState().push(msg, "error");
    } finally {
      set({ rescanning: false });
    }
  },

  setAnalysisProgress: (progress) => set({ analysisProgress: progress }),

  loadAllTracks: () => {
    const { organizer } = getAdapters();
    if (get().allTracks !== null) return Promise.resolve();
    if (allTracksLoad) return allTracksLoad;
    set({ loadingAllTracks: true });
    allTracksLoad = (async () => {
      try {
        for (;;) {
          const generation = allTracksGeneration;
          const tracks = await organizer.listTracks();
          if (generation === allTracksGeneration) {
            set({ allTracks: tracks });
            return;
          }
        }
      } catch (err) {
        const msg = err instanceof Error ? err.message : "Could not load the library's tracks";
        useToastStore.getState().push(msg, "error");
      } finally {
        allTracksLoad = null;
        set({ loadingAllTracks: false });
      }
    })();
    return allTracksLoad;
  },

  clearAllTracks: () => {
    allTracksGeneration += 1;
    set({ allTracks: null });
  },

  patchAllTracks: (fresh) => {
    const { allTracks } = get();
    if (allTracks) set({ allTracks: patchTracks(allTracks, fresh) });
  },

  deleteTrack: async (track) => {
    const { organizer } = getAdapters();
    const toast = useToastStore.getState().push;
    try {
      await organizer.deleteTrack(track.id);
    } catch (err) {
      const reason = err instanceof Error ? err.message : "the file could not be moved";
      toast(`Could not move "${track.title}" to the Trash: ${reason}`, "error");
      return;
    }
    usePlayerStore.getState().forgetTrack(track.id);
    toast(`Moved "${track.title}" to the Trash`, "success");
  },
}));
