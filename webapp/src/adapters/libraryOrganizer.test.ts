import { afterEach, describe, expect, it, vi } from "vitest";
import { setAdaptersForTest } from "./index";
import {
  TauriLibraryOrganizer,
  type LibraryEvent,
  type TauriListenFn,
} from "./libraryOrganizer";
import type { TauriInvokeFn } from "./runtime";

const RAW_TRACK = {
  id: "0123456789abcdef",
  root_key: "share",
  playlist_id: "fedcba9876543210",
  playlist_name: "Balearic",
  rel_path: "Balearic/Folamour - Ono Waterfall.flac",
  filename: "Folamour - Ono Waterfall.flac",
  title: "Ono Waterfall",
  artist: "Folamour",
  album: "",
  track_number: null,
  duration_secs: 312.5,
  size_bytes: 40_000_000,
  format: "FLAC",
  mime_type: "audio/flac",
  bitrate: null,
  sample_rate: 44100,
  bit_depth: 16,
  has_artwork: false,
  lossless: true,
  mtime_ns: 1_700_000_000_000_000_000,
  added_at: null,
};

/** A fake `listen` whose registrations finish only when the test calls `finishListen`. */
function fakeListen() {
  const handlers = new Map<string, (payload: unknown) => void>();
  const pending: (() => void)[] = [];
  const unlisten = vi.fn();
  const listenFn = vi.fn((event: string, handler: (payload: unknown) => void) => {
    handlers.set(event, handler);
    return new Promise<() => void>((resolve) => {
      pending.push(() => resolve(unlisten));
    });
  }) as unknown as TauriListenFn;
  return {
    listenFn,
    unlisten,
    emit: (event: string, payload: unknown) => handlers.get(event)?.(payload),
    finishListen: async () => {
      for (const resolve of pending.splice(0)) resolve();
      await Promise.resolve();
      await Promise.resolve();
    },
  };
}

afterEach(() => {
  setAdaptersForTest(null);
});

describe("TauriLibraryOrganizer", () => {
  it("lists tracks with the list_tracks command and a camelCase rootKey", async () => {
    const invokeMock = vi.fn(async () => [RAW_TRACK]);
    const organizer = new TauriLibraryOrganizer(
      invokeMock as unknown as TauriInvokeFn,
      fakeListen().listenFn
    );

    const shareTracks = await organizer.listTracks("share");
    await organizer.listTracks();

    expect(invokeMock).toHaveBeenNthCalledWith(1, "list_tracks", { rootKey: "share" });
    expect(invokeMock).toHaveBeenNthCalledWith(2, "list_tracks", { rootKey: null });
    expect(shareTracks).toHaveLength(1);
    expect(shareTracks[0]).toMatchObject({
      id: "0123456789abcdef",
      root_key: "share",
      title: "Ono Waterfall",
      format: "FLAC",
    });
  });

  it("reads the folder tree with the get_folder_tree command", async () => {
    const rawTree = [
      {
        id: "aaaaaaaaaaaaaaaa",
        root_key: "dest",
        parent_id: null,
        name: "SoulseekSync",
        rel_path: "",
        track_count: 1,
        total_track_count: 3,
        is_root: true,
      },
      {
        id: "bbbbbbbbbbbbbbbb",
        root_key: "dest",
        parent_id: "aaaaaaaaaaaaaaaa",
        name: "Empty Crate",
        rel_path: "Empty Crate",
        track_count: 0,
        total_track_count: 0,
        is_root: false,
      },
    ];
    const invokeMock = vi.fn(async () => rawTree);
    const organizer = new TauriLibraryOrganizer(
      invokeMock as unknown as TauriInvokeFn,
      fakeListen().listenFn
    );

    const tree = await organizer.getFolderTree();

    expect(invokeMock).toHaveBeenCalledWith("get_folder_tree");
    expect(tree).toEqual(rawTree);
  });

  it("creates and renames folders with camelCase arguments", async () => {
    const rawNode = {
      id: "1111111111111111",
      root_key: "dest",
      parent_id: "0000000000000000",
      name: "Early Hours",
      rel_path: "Early Hours",
      track_count: 1,
      total_track_count: 2,
      is_root: false,
    };
    const invokeMock = vi.fn(async (cmd: string) => {
      switch (cmd) {
        case "create_folder":
          return { ...rawNode, track_count: 0, total_track_count: 0 };
        case "rename_folder":
          return {
            folder: rawNode,
            folder_ids: [{ old_id: "2222222222222222", new_id: "1111111111111111" }],
            track_ids: [{ old_id: "3333333333333333", new_id: "4444444444444444" }],
          };
        default:
          return null;
      }
    });
    const organizer = new TauriLibraryOrganizer(
      invokeMock as unknown as TauriInvokeFn,
      fakeListen().listenFn
    );

    const created = await organizer.createFolder("0000000000000000", "Early Hours");
    const renamed = await organizer.renameFolder("2222222222222222", "Early Hours");

    expect(invokeMock).toHaveBeenNthCalledWith(1, "create_folder", {
      parentId: "0000000000000000",
      name: "Early Hours",
    });
    expect(invokeMock).toHaveBeenNthCalledWith(2, "rename_folder", {
      folderId: "2222222222222222",
      name: "Early Hours",
    });
    expect(created).toEqual({ ...rawNode, track_count: 0, total_track_count: 0 });
    expect(renamed).toEqual({
      folder: rawNode,
      folder_ids: [{ old_id: "2222222222222222", new_id: "1111111111111111" }],
      track_ids: [{ old_id: "3333333333333333", new_id: "4444444444444444" }],
    });
  });

  it("moves tracks with the move_tracks command and keeps only known failure reasons", async () => {
    const invokeMock = vi.fn(async () => ({
      moved: [{ old_id: "3333333333333333", new_id: "4444444444444444" }],
      failed: [
        { track_id: "5555555555555555", reason: "name_taken", message: "Name taken" },
        { track_id: "6666666666666666", reason: "cross_volume", message: "Other volume" },
        { track_id: "7777777777777777", reason: "something_new", message: "Odd" },
      ],
    }));
    const organizer = new TauriLibraryOrganizer(
      invokeMock as unknown as TauriInvokeFn,
      fakeListen().listenFn
    );

    const outcome = await organizer.moveTracks(
      ["3333333333333333", "5555555555555555", "6666666666666666", "7777777777777777"],
      "1111111111111111"
    );

    expect(invokeMock).toHaveBeenCalledWith("move_tracks", {
      trackIds: ["3333333333333333", "5555555555555555", "6666666666666666", "7777777777777777"],
      targetFolderId: "1111111111111111",
    });
    expect(outcome).toEqual({
      moved: [{ old_id: "3333333333333333", new_id: "4444444444444444" }],
      failed: [
        { track_id: "5555555555555555", reason: "name_taken", message: "Name taken" },
        { track_id: "6666666666666666", reason: "cross_volume", message: "Other volume" },
        { track_id: "7777777777777777", reason: "other", message: "Odd" },
      ],
    });
  });

  it("moves a track to the Trash with the delete_track command", async () => {
    const invokeMock = vi.fn(async () => null);
    const organizer = new TauriLibraryOrganizer(
      invokeMock as unknown as TauriInvokeFn,
      fakeListen().listenFn
    );

    await organizer.deleteTrack("3333333333333333");

    expect(invokeMock).toHaveBeenCalledWith("delete_track", { trackId: "3333333333333333" });
  });

    it("lists, creates, renames, recolours and deletes custom tags with camelCase arguments", async () => {
    const invokeMock = vi.fn(async (cmd: string) => {
      switch (cmd) {
        case "list_tags":
          return [
            { id: 3, name: "Café", colour: "#F87171", track_count: 0 },
            { id: 1, name: "House", colour: "#60A5FA", track_count: 12 },
          ];
        case "create_tag":
          return { id: 4, name: "Disco", colour: "#4ADE80", track_count: 0 };
        case "rename_tag":
          return { id: 1, name: "Deep House", colour: "#60A5FA", track_count: 12 };
        case "recolour_tag":
          return { id: 1, name: "Deep House", colour: "#F472B6", track_count: 12 };
        default:
          return null;
      }
    });
    const organizer = new TauriLibraryOrganizer(
      invokeMock as unknown as TauriInvokeFn,
      fakeListen().listenFn
    );

    await expect(organizer.listTags()).resolves.toEqual([
      { id: 3, name: "Café", colour: "#F87171", track_count: 0 },
      { id: 1, name: "House", colour: "#60A5FA", track_count: 12 },
    ]);
    await expect(organizer.createTag("Disco", "#4ADE80")).resolves.toEqual({
      id: 4,
      name: "Disco",
      colour: "#4ADE80",
      track_count: 0,
    });
    await organizer.createTag("Acid");
    await expect(organizer.renameTag(1, "Deep House")).resolves.toEqual({
      id: 1,
      name: "Deep House",
      colour: "#60A5FA",
      track_count: 12,
    });
    await expect(organizer.recolourTag(1, "#F472B6")).resolves.toEqual({
      id: 1,
      name: "Deep House",
      colour: "#F472B6",
      track_count: 12,
    });
    await expect(organizer.deleteTag(4)).resolves.toBeUndefined();

    expect(invokeMock.mock.calls).toEqual([
      ["list_tags"],
      ["create_tag", { name: "Disco", colour: "#4ADE80" }],
      ["create_tag", { name: "Acid", colour: null }],
      ["rename_tag", { tagId: 1, name: "Deep House" }],
      ["recolour_tag", { tagId: 1, colour: "#F472B6" }],
      ["delete_tag", { tagId: 4 }],
    ]);
  });

  it("adds and removes custom tags for many tracks with set_track_tags and returns fresh records", async () => {
    const invokeMock = vi.fn(async () => [
      { ...RAW_TRACK, tag_ids: [1, 4] },
      { ...RAW_TRACK, id: "1111111111111111", tag_ids: [4] },
    ]);
    const organizer = new TauriLibraryOrganizer(
      invokeMock as unknown as TauriInvokeFn,
      fakeListen().listenFn
    );

    const fresh = await organizer.setTrackTags(["0123456789abcdef", "1111111111111111"], {
      add: [4],
      remove: [2],
    });

    expect(invokeMock).toHaveBeenCalledWith("set_track_tags", {
      trackIds: ["0123456789abcdef", "1111111111111111"],
      add: [4],
      remove: [2],
    });
    expect(fresh.map((track) => [track.id, track.tag_ids])).toEqual([
      ["0123456789abcdef", [1, 4]],
      ["1111111111111111", [4]],
    ]);
  });

  it("passes on the reason a custom tag command failed", async () => {
    const invokeMock = vi.fn(async () => {
      throw 'A custom tag named "House" already exists';
    });
    const organizer = new TauriLibraryOrganizer(
      invokeMock as unknown as TauriInvokeFn,
      fakeListen().listenFn
    );

    await expect(organizer.createTag("house")).rejects.toThrow(
      'A custom tag named "House" already exists'
    );
  });

  it("maps library:changed payloads to changed events until unsubscribed", async () => {
    const listen = fakeListen();
    const organizer = new TauriLibraryOrganizer(
      vi.fn() as unknown as TauriInvokeFn,
      listen.listenFn
    );
    const events: LibraryEvent[] = [];

    const unsubscribe = organizer.subscribe((event) => events.push(event));
    await listen.finishListen();
    listen.emit("library:changed", {
      reason: "move",
      track_ids: [{ old_id: "1111111111111111", new_id: "2222222222222222" }],
      folder_ids: [],
      tracks: [RAW_TRACK],
    });

    expect(listen.listenFn).toHaveBeenCalledWith("library:changed", expect.any(Function));
    expect(events).toHaveLength(1);
    const [event] = events;
    if (event.type !== "changed") throw new Error(`expected a changed event, got ${event.type}`);
    expect(event.change.reason).toBe("move");
    expect(event.change.track_ids).toEqual([
      { old_id: "1111111111111111", new_id: "2222222222222222" },
    ]);
    expect(event.change.folder_ids).toEqual([]);
    expect(event.change.tracks[0]).toMatchObject({ id: "0123456789abcdef", artist: "Folamour" });

    unsubscribe();
    listen.emit("library:changed", { reason: "rescan", track_ids: [], folder_ids: [], tracks: [] });

    // One stop for library:changed and one for analysis:progress.
    expect(listen.unlisten).toHaveBeenCalledTimes(2);
    expect(events).toHaveLength(1);
  });

  it("reads analysis progress with the get_analysis_progress command", async () => {
    const invokeMock = vi.fn(async () => ({ queued: 593, done: 310, failed: 2, active: true }));
    const organizer = new TauriLibraryOrganizer(
      invokeMock as unknown as TauriInvokeFn,
      fakeListen().listenFn
    );

    await expect(organizer.getAnalysisProgress()).resolves.toEqual({
      queued: 593,
      done: 310,
      failed: 2,
      active: true,
    });
    expect(invokeMock).toHaveBeenCalledWith("get_analysis_progress");
  });

  it("maps analysis:progress payloads to analysis events until unsubscribed", async () => {
    const listen = fakeListen();
    const organizer = new TauriLibraryOrganizer(
      vi.fn() as unknown as TauriInvokeFn,
      listen.listenFn
    );
    const events: LibraryEvent[] = [];

    const unsubscribe = organizer.subscribe((event) => events.push(event));
    await listen.finishListen();
    listen.emit("analysis:progress", { queued: 3, done: 1, failed: 0, active: true });
    listen.emit("analysis:progress", { queued: "x", done: -4, active: "yes" });

    expect(listen.listenFn).toHaveBeenCalledWith("analysis:progress", expect.any(Function));
    expect(events).toEqual([
      { type: "analysis", progress: { queued: 3, done: 1, failed: 0, active: true } },
      { type: "analysis", progress: { queued: 0, done: 0, failed: 0, active: false } },
    ]);

    unsubscribe();
    listen.emit("analysis:progress", { queued: 0, done: 4, failed: 0, active: false });

    expect(events).toHaveLength(2);
  });

  it("stops listening when unsubscribed before the listener is registered", async () => {
    const listen = fakeListen();
    const organizer = new TauriLibraryOrganizer(
      vi.fn() as unknown as TauriInvokeFn,
      listen.listenFn
    );
    const listener = vi.fn();

    const unsubscribe = organizer.subscribe(listener);
    unsubscribe();
    await listen.finishListen();
    listen.emit("library:changed", { reason: "rescan", track_ids: [], folder_ids: [], tracks: [] });
    listen.emit("analysis:progress", { queued: 1, done: 0, failed: 0, active: true });

    expect(listen.unlisten).toHaveBeenCalledTimes(2);
    expect(listener).not.toHaveBeenCalled();
  });
});
