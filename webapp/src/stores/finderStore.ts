import { create, type StoreApi, type UseBoundStore } from "zustand";
import { getAdapters } from "../adapters";
import type { FolderNode, FolderRenameOutcome, MoveOutcome } from "../types/library";
import { draggedTrackTitle } from "../utils/trackDrag";
import { useToastStore } from "./toastStore";

const PANE_STORAGE_KEY = "soulsync:finder_pane";

interface FinderState {
  /** Every folder of both library roots, in the order the organizer returns them. */
  tree: FolderNode[];
  expandedIds: ReadonlySet<string>;
  paneOpen: boolean;
  /** True once a tree load has succeeded. */
  loaded: boolean;
  error: string | null;

  loadTree: () => Promise<void>;
  toggleExpanded: (folderId: string) => void;
  togglePane: (open?: boolean) => void;
  /** Creates a folder inside `parentId`. A failure shows in a toast and returns null. */
  createFolder: (parentId: string, name: string) => Promise<FolderNode | null>;
  /** Renames a folder. A failure shows in a toast and returns null. */
  renameFolder: (folderId: string, name: string) => Promise<FolderRenameOutcome | null>;
  /** Moves dragged tracks into a folder. Each track that stays put shows in a toast. */
  moveTracks: (trackIds: string[], targetFolderId: string) => Promise<MoveOutcome | null>;
}

function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

function folderName(tree: FolderNode[], folderId: string): string {
  return tree.find((node) => node.id === folderId)?.name ?? "folder";
}

function trackName(trackId: string): string {
  const title = draggedTrackTitle(trackId);
  return title ? `"${title}"` : "a track";
}

export interface FinderStoreDeps {
  storage?: Storage;
}

function loadPaneOpen(storage?: Storage): boolean {
  try {
    return storage?.getItem(PANE_STORAGE_KEY) === "true";
  } catch {
    return false;
  }
}

function savePaneOpen(storage: Storage | undefined, open: boolean): void {
  try {
    storage?.setItem(PANE_STORAGE_KEY, String(open));
  } catch {
    // Ignore quota or storage restriction errors
  }
}

export function createFinderStore(
  deps: FinderStoreDeps
): UseBoundStore<StoreApi<FinderState>> {
  const { storage } = deps;
  let loadSeq = 0;

  return create<FinderState>((set, get) => ({
    tree: [],
    expandedIds: new Set(),
    paneOpen: loadPaneOpen(storage),
    loaded: false,
    error: null,

    loadTree: async () => {
      const { organizer } = getAdapters();
      const seq = ++loadSeq;
      try {
        const tree = await organizer.getFolderTree();
        if (seq !== loadSeq) return;
        // The first tree shows both library roots open.
        const expandedIds = get().loaded
          ? get().expandedIds
          : new Set(tree.filter((node) => node.is_root).map((node) => node.id));
        set({ tree, expandedIds, loaded: true, error: null });
      } catch (err) {
        if (seq !== loadSeq) return;
        set({ error: err instanceof Error ? err.message : "Failed to load folders" });
      }
    },

    toggleExpanded: (folderId) => {
      const expandedIds = new Set(get().expandedIds);
      if (expandedIds.has(folderId)) expandedIds.delete(folderId);
      else expandedIds.add(folderId);
      set({ expandedIds });
    },

    togglePane: (open) => {
      const paneOpen = open ?? !get().paneOpen;
      savePaneOpen(storage, paneOpen);
      set({ paneOpen });
    },

    createFolder: async (parentId, name) => {
      const { organizer } = getAdapters();
      try {
        const node = await organizer.createFolder(parentId, name);
        set({ expandedIds: new Set(get().expandedIds).add(parentId) });
        void get().loadTree();
        return node;
      } catch (err) {
        useToastStore
          .getState()
          .push(
            `Could not create a folder in "${folderName(get().tree, parentId)}": ${errorMessage(err)}`,
            "error"
          );
        return null;
      }
    },

    renameFolder: async (folderId, name) => {
      const { organizer } = getAdapters();
      try {
        const outcome = await organizer.renameFolder(folderId, name);
        // Open folders stay open under their new IDs.
        const newIdByOld = new Map(outcome.folder_ids.map((c) => [c.old_id, c.new_id]));
        const expandedIds = new Set([...get().expandedIds].map((id) => newIdByOld.get(id) ?? id));
        set({ expandedIds });
        void get().loadTree();
        return outcome;
      } catch (err) {
        useToastStore
          .getState()
          .push(
            `Could not rename "${folderName(get().tree, folderId)}": ${errorMessage(err)}`,
            "error"
          );
        return null;
      }
    },

    moveTracks: async (trackIds, targetFolderId) => {
      const { organizer } = getAdapters();
      if (trackIds.length === 0) return null;
      const toast = useToastStore.getState().push;
      const target = folderName(get().tree, targetFolderId);
      try {
        const outcome = await organizer.moveTracks(trackIds, targetFolderId);
        for (const failure of outcome.failed) {
          toast(
            `Could not move ${trackName(failure.track_id)} to "${target}": ${failure.message}`,
            "error"
          );
        }
        return outcome;
      } catch (err) {
        const what = trackIds.length === 1 ? trackName(trackIds[0]) : `${trackIds.length} tracks`;
        toast(`Could not move ${what} to "${target}": ${errorMessage(err)}`, "error");
        return null;
      }
    },
  }));
}

export const useFinderStore = createFinderStore({
  storage: typeof window !== "undefined" ? window.localStorage : undefined,
});
