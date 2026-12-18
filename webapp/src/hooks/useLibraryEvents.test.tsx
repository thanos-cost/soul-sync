import { afterEach, describe, expect, it, vi } from "vitest";
import { act, renderHook, waitFor } from "@testing-library/react";
import {
  setAdaptersForTest,
  type AppAdapters,
  type DesktopShell,
  type LibraryAdapter,
  type LibraryEvent,
  type LibraryOrganizer,
} from "../adapters";
import { useLibraryStore } from "../stores/libraryStore";
import { usePlayerStore } from "../stores/playerStore";
import { useTagStore } from "../stores/tagStore";
import type {
  AnalysisProgress,
  ChangeReason,
  CustomTag,
  LibraryChange,
  Track,
} from "../types/library";
import { useLibraryEvents } from "./useLibraryEvents";

const IDLE: AnalysisProgress = { queued: 0, done: 0, failed: 0, active: false };

function setup({
  tags = [],
  startProgress = IDLE,
}: { tags?: CustomTag[]; startProgress?: AnalysisProgress } = {}) {
  const listeners = new Set<(event: LibraryEvent) => void>();
  const getFolderTree = vi.fn(async () => []);
  const organizer: LibraryOrganizer = {
    listTracks: vi.fn(async () => []),
    getFolderTree,
    listTags: vi.fn(async () => tags),
    createTag: vi.fn(),
    renameTag: vi.fn(),
    recolourTag: vi.fn(),
    deleteTag: vi.fn(),
    setTrackTags: vi.fn(),
    createFolder: vi.fn(),
    renameFolder: vi.fn(),
    getAnalysisProgress: vi.fn(async () => startProgress),
    moveTracks: vi.fn(),
    deleteTrack: vi.fn(async () => {}),
    subscribe: (listener) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
  };
  const listPlaylists = vi.fn(async () => []);
  setAdaptersForTest({
    library: { listPlaylists } as unknown as LibraryAdapter,
    desktopShell: {} as DesktopShell,
    organizer,
    syncApi: {} as AppAdapters["syncApi"],
  });
  const emitChange = (change: LibraryChange) =>
    act(() => {
      for (const listener of listeners) {
        listener({ type: "changed", change });
      }
    });
  const emit = (reason: ChangeReason) =>
    emitChange({ reason, track_ids: [], folder_ids: [], tracks: [] });
  const emitProgress = (progress: AnalysisProgress) =>
    act(() => {
      for (const listener of listeners) listener({ type: "analysis", progress });
    });
  return {
    organizer,
    listPlaylists,
    getFolderTree,
    emit,
    emitChange,
    emitProgress,
    listenerCount: () => listeners.size,
  };
}

afterEach(() => {
  setAdaptersForTest(null);
  useTagStore.setState({ tags: [] });
  useLibraryStore.setState({ analysisProgress: null, allTracks: null });
});

describe("useLibraryEvents", () => {
  it("refreshes the playlists of the selected library root on a rescan", async () => {
    useLibraryStore.setState({ selectedRootKey: "share" });
    const { listPlaylists, emit, listenerCount } = setup();
    const { unmount } = renderHook(() => useLibraryEvents());

    emit("tags");
    expect(listPlaylists).not.toHaveBeenCalled();

    emit("rescan");
    await waitFor(() => expect(listPlaylists).toHaveBeenCalledWith("share"));
    expect(listPlaylists).toHaveBeenCalledTimes(1);

    unmount();
    expect(listenerCount()).toBe(0);
  });

  it("refreshes the library roots list on a rescan", async () => {
    const { organizer, listPlaylists, emit } = setup();
    const listRoots = vi.fn(async () => [
      { key: "dest", label: "library", path: "/tmp/library", available: true, playlist_count: 1, track_count: 1 },
      { key: "share", label: "extra", path: "/tmp/extra", available: true, playlist_count: 1, track_count: 1 },
    ]);
    setAdaptersForTest({
      library: { listPlaylists, listRoots } as unknown as LibraryAdapter,
      desktopShell: {} as DesktopShell,
      organizer,
      syncApi: {} as AppAdapters["syncApi"],
    });
    useLibraryStore.setState({ roots: [], selectedRootKey: "dest" });
    renderHook(() => useLibraryEvents());

    emit("rescan");
    await waitFor(() => expect(useLibraryStore.getState().roots).toHaveLength(2));
    expect(listRoots).toHaveBeenCalledTimes(1);
    expect(useLibraryStore.getState().roots.map((r) => r.key)).toEqual(["dest", "share"]);
  });

  it("reloads the tag catalog on a custom tag change, so track counts stay current", async () => {
    const { organizer, listPlaylists, emit } = setup({
      tags: [{ id: 1, name: "House", colour: "#60A5FA", track_count: 3 }],
    });
    renderHook(() => useLibraryEvents());

    emit("analysis");
    await waitFor(() => expect(listPlaylists).not.toHaveBeenCalled());
    expect(organizer.listTags).not.toHaveBeenCalled();

    emit("tags");
    await waitFor(() =>
      expect(useTagStore.getState().tags).toEqual([{ id: 1, name: "House", colour: "#60A5FA", track_count: 3 }])
    );
    expect(organizer.listTags).toHaveBeenCalledTimes(1);
  });

  it("reloads the tag catalog on a rescan, so track counts follow vanished and relinked files", async () => {
    const { organizer, emit } = setup({
      tags: [{ id: 1, name: "House", colour: "#60A5FA", track_count: 2 }],
    });
    renderHook(() => useLibraryEvents());

    emit("rescan");
    await waitFor(() =>
      expect(useTagStore.getState().tags).toEqual([{ id: 1, name: "House", colour: "#60A5FA", track_count: 2 }])
    );
    expect(organizer.listTags).toHaveBeenCalledTimes(1);
  });

  it("refreshes playlists, the folder tree and the tag catalog when a track goes to the Trash", async () => {
    const { organizer, listPlaylists, getFolderTree, emit } = setup({
      tags: [{ id: 1, name: "House", colour: "#60A5FA", track_count: 1 }],
    });
    useLibraryStore.setState({ allTracks: [] });
    renderHook(() => useLibraryEvents());

    emit("delete");

    await waitFor(() => expect(organizer.listTags).toHaveBeenCalledTimes(1));
    expect(listPlaylists).toHaveBeenCalledTimes(1);
    expect(getFolderTree).toHaveBeenCalledTimes(1);
    expect(useLibraryStore.getState().allTracks).toBeNull();
  });

  it("reloads the folder tree on rescan, move and folder changes", async () => {
    const { getFolderTree, emit } = setup();
    renderHook(() => useLibraryEvents());

    emit("tags");
    emit("analysis");
    expect(getFolderTree).not.toHaveBeenCalled();

    emit("rescan");
    emit("move");
    emit("folder");
    await waitFor(() => expect(getFolderTree).toHaveBeenCalledTimes(3));
  });

  it("remaps the player's track IDs and refreshes playlists when a folder is renamed or tracks move", async () => {
    const remapTrackIds = vi.fn();
    const original = usePlayerStore.getState().remapTrackIds;
    usePlayerStore.setState({ remapTrackIds });
    useLibraryStore.setState({ selectedRootKey: "dest" });
    const { listPlaylists, emit, emitChange } = setup();
    renderHook(() => useLibraryEvents());

    try {
      emit("folder");
      expect(remapTrackIds).not.toHaveBeenCalled();
      await waitFor(() => expect(listPlaylists).toHaveBeenCalledWith("dest"));

      const fresh = { id: "new-opener" } as Track;
      const trackIds = [{ old_id: "old-opener", new_id: "new-opener" }];
      emitChange({ reason: "folder", track_ids: trackIds, folder_ids: [], tracks: [fresh] });
      expect(remapTrackIds).toHaveBeenCalledWith(trackIds, [fresh]);

      const moved = { id: "peak-opener" } as Track;
      const moveIds = [{ old_id: "new-opener", new_id: "peak-opener" }];
      listPlaylists.mockClear();
      emitChange({ reason: "move", track_ids: moveIds, folder_ids: [], tracks: [moved] });
      expect(remapTrackIds).toHaveBeenLastCalledWith(moveIds, [moved]);
      await waitFor(() => expect(listPlaylists).toHaveBeenCalledWith("dest"));
    } finally {
      usePlayerStore.setState({ remapTrackIds: original });
    }
  });

  it("stores analysis progress read at mount and from each progress event", async () => {
    const running = { queued: 593, done: 310, failed: 2, active: true };
    const { emitProgress } = setup({ startProgress: running });
    renderHook(() => useLibraryEvents());

    await waitFor(() => expect(useLibraryStore.getState().analysisProgress).toEqual(running));

    emitProgress({ queued: 0, done: 903, failed: 2, active: false });
    expect(useLibraryStore.getState().analysisProgress).toEqual({
      queued: 0,
      done: 903,
      failed: 2,
      active: false,
    });
  });

  it("drops the library's track list on rescan, move and folder changes, and patches it on fact changes", () => {
    const { emit, emitChange } = setup();
    renderHook(() => useLibraryEvents());
    const opener = { id: "opener", tag_ids: [] as number[] } as Track;
    const closer = { id: "closer", tag_ids: [] as number[] } as Track;

    for (const reason of ["rescan", "move", "folder"] as const) {
      useLibraryStore.setState({ allTracks: [opener, closer] });
      emit(reason);
      expect(useLibraryStore.getState().allTracks).toBeNull();
    }

    useLibraryStore.setState({ allTracks: [opener, closer] });
    const taggedCloser = { ...closer, tag_ids: [1] };
    emitChange({ reason: "tags", track_ids: [], folder_ids: [], tracks: [taggedCloser] });
    const patched = useLibraryStore.getState().allTracks;
    expect(patched).toEqual([opener, taggedCloser]);
    expect(patched?.[0]).toBe(opener);
  });
});
