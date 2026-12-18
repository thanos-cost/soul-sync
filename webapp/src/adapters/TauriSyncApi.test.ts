import { describe, expect, it, vi } from "vitest";
import type { TauriInvokeFn } from "./runtime";
import { ApiRequestError, createTauriSyncApi, type SyncApi } from "./syncApi";

describe("TauriSyncApi", () => {
  it("implements the sources commands on TauriSyncApi via invoke", async () => {
    const invokeMock = vi.fn(async (cmd: string, args?: Record<string, unknown>) => {
      switch (cmd) {
        case "get_engine_status":
          return {
            built_in_engine: true,
            slskd: { state: "logged_in", listen_port: 50312 },
            current_run: null,
            errors: [],
          };
        case "list_sources":
          return [
            {
              id: 1,
              type: "textfile",
              name: "Warmup",
              folder_name: "Warmup",
              enabled: true,
              config: { mode: "track" },
              songs_text: "Four Tet - Baby",
              date_added: "2026-12-07T00:00:00Z",
              date_updated: "2026-12-07T00:00:00Z",
              metrics: { total: 1, delivered: 0, pending: 1, active: 0, failed: 0 },
            },
          ];
        case "create_source":
          return {
            id: 2,
            type: "textfile",
            name: (args?.payload as { name: string }).name,
            folder_name: "New Crate",
            enabled: true,
            config: { mode: "track" },
            songs_text: (args?.payload as { songs_text?: string }).songs_text ?? "",
            date_added: "2026-12-07T00:00:00Z",
            date_updated: "2026-12-07T00:00:00Z",
            metrics: { total: 2, delivered: 0, pending: 2, active: 0, failed: 0 },
          };
        case "update_source":
          return {
            id: args?.sourceId,
            type: "textfile",
            name: "Renamed",
            folder_name: "New Crate",
            enabled: false,
            config: { mode: "track" },
            songs_text: "Burial - Archangel",
            date_added: "2026-12-07T00:00:00Z",
            date_updated: "2026-12-07T01:00:00Z",
            metrics: { total: 3, delivered: 0, pending: 3, active: 0, failed: 0 },
          };
        case "delete_source":
          return null;
        case "sync_source":
          return {
            source_id: args?.sourceId,
            fetched: 3,
            added: 1,
            total_memberships: 3,
          };
        case "get_source_songs":
          return {
            source: {
              id: args?.sourceId,
              type: "textfile",
              name: "Warmup",
              folder_name: "Warmup",
              enabled: true,
              config: { mode: "track" },
              songs_text: "Four Tet - Baby",
              metrics: { total: 1, delivered: 0, pending: 1, active: 0, failed: 0 },
            },
            songs: [
              {
                song_id: "tf:3ba619889fb5",
                rowid: 1,
                artist: "Four Tet",
                title: "Baby",
                status: "new",
                membership_status: "pending",
                source_type: "textfile",
                search_mode: "track",
                selected_format: null,
                selected_bitrate: null,
                delivered_path: null,
                library_track_id: null,
                library_playlist_id: null,
                date_added: "2026-12-07T00:00:00Z",
                date_queued: null,
                date_downloaded: null,
                date_delivered: null,
              },
            ],
            metrics: { total: 1, delivered: 0, pending: 1, active: 0, failed: 0 },
            statuses: ["new"],
            page: 1,
            per_page: 50,
            total: 1,
            total_pages: 1,
          };
        default:
          throw new Error(`unexpected cmd: ${cmd}`);
      }
    });

    const api: SyncApi = createTauriSyncApi(invokeMock as unknown as TauriInvokeFn);

    const listed = await api.listSources();
    expect(listed).toHaveLength(1);
    expect(listed[0]?.songs_text).toBe("Four Tet - Baby");
    expect(listed[0]?.metrics).toEqual({ total: 1, delivered: 0, pending: 1, active: 0, failed: 0 });

    const created = await api.createSource({
      type: "textfile",
      name: "New Crate",
      mode: "track",
      songs_text: "Four Tet - Baby\nBurial - Archangel",
    });
    expect(invokeMock).toHaveBeenCalledWith("create_source", {
      payload: {
        type: "textfile",
        name: "New Crate",
        mode: "track",
        songs_text: "Four Tet - Baby\nBurial - Archangel",
      },
    });
    expect(created.id).toBe(2);

    const updated = await api.updateSource(2, { name: "Renamed", enabled: false });
    expect(invokeMock).toHaveBeenCalledWith("update_source", {
      sourceId: 2,
      payload: { name: "Renamed", enabled: false },
    });
    expect(updated.enabled).toBe(false);

    const synced = await api.syncSource(2);
    expect(invokeMock).toHaveBeenCalledWith("sync_source", { sourceId: 2 });
    expect(synced).toEqual({ source_id: 2, fetched: 3, added: 1, total_memberships: 3 });

    const songsPage = await api.getSourceSongs(1, { q: "Four", status: "new", page: 1, per_page: 50 });
    expect(invokeMock).toHaveBeenCalledWith("get_source_songs", {
      sourceId: 1,
      query: { q: "Four", status: "new", page: 1, per_page: 50 },
    });
    expect(songsPage.source?.name).toBe("Warmup");
    expect(songsPage.songs[0]?.song_id).toBe("tf:3ba619889fb5");

    const deleted = await api.deleteSource(2);
    expect(invokeMock).toHaveBeenCalledWith("delete_source", { sourceId: 2 });
    expect(deleted).toEqual({ ok: true });

    // Sync engine IPC errors reject with ApiRequestError.
    invokeMock.mockRejectedValueOnce("invalid source input: Name is required.");
    const ipcErr = await api.listSources().catch((caught: unknown) => caught);
    expect(ipcErr).toBeInstanceOf(ApiRequestError);
    expect((ipcErr as ApiRequestError).message).toContain("Name is required");
  });

  it("implements manual search, peer browse, and enqueue commands on TauriSyncApi via invoke", async () => {
    const invokeMock = vi.fn(async (cmd: string, args?: Record<string, unknown>) => {
      switch (cmd) {
        case "manual_search_song":
          return {
            song: {
              song_id: args?.songId,
              artist: "Four Tet",
              title: "Baby",
              status: "new",
              source_type: "textfile",
              search_mode: "track",
            },
            query: args?.query ?? "Four Tet Baby",
            results: [
              {
                username: "vinyl_peer",
                filename: "@@share\\Four Tet\\01 - Baby.flac",
                basename: "01 - Baby.flac",
                folder: "Four Tet",
                directory: "@@share\\Four Tet",
                size: 32_500_000,
                size_display: "32.5 MB",
                format: "FLAC",
                bitrate: 1024,
                tier: 0,
                tier_label: "FLAC",
                upload_speed: 2_400_000,
                speed_display: "2.4 MB/s",
                has_free_slot: true,
              },
            ],
            groups: [],
            count: 1,
          };
        case "browse_peer_folder":
          return {
            song_id: args?.songId,
            username: args?.username,
            directory: args?.directory,
            files: [
              {
                filename: "@@share\\Four Tet\\01 - Baby.flac",
                basename: "01 - Baby.flac",
                size: 32_500_000,
                size_display: "32.5 MB",
                extension: "flac",
              },
              {
                filename: "@@share\\Four Tet\\02 - Teenage Birdsong.flac",
                basename: "02 - Teenage Birdsong.flac",
                size: 28_000_000,
                size_display: "28.0 MB",
                extension: "flac",
              },
            ],
            count: 2,
          };
        case "enqueue_search_result":
          return {
            ok: true,
            song_id: args?.songId,
            message: "Queued: Four Tet — Baby",
          };
        case "enqueue_peer_folder":
          return {
            ok: true,
            song_id: args?.songId,
            count: 2,
            message: "Queued 2 files from vinyl_peer",
          };
        default:
          throw new Error(`unexpected cmd: ${cmd}`);
      }
    });

    const api: SyncApi = createTauriSyncApi(invokeMock as unknown as TauriInvokeFn);

    // Default query passes query: null and preserves tier: 0 (FLAC).
    const defaultSearch = await api.searchSong("tf:3ba619889fb5");
    expect(invokeMock).toHaveBeenCalledWith("manual_search_song", {
      songId: "tf:3ba619889fb5",
      query: null,
    });
    expect(defaultSearch.query).toBe("Four Tet Baby");
    expect(defaultSearch.song?.artist).toBe("Four Tet");
    expect(defaultSearch.count).toBe(1);
    expect(defaultSearch.results[0]?.tier).toBe(0);
    expect(defaultSearch.results[0]?.directory).toBe("@@share\\Four Tet");
    expect(defaultSearch.results[0]?.has_free_slot).toBe(true);

    // Custom query trims whitespace.
    const customSearch = await api.searchSong("tf:3ba619889fb5", "  Four Tet Baby FLAC  ");
    expect(invokeMock).toHaveBeenCalledWith("manual_search_song", {
      songId: "tf:3ba619889fb5",
      query: "Four Tet Baby FLAC",
    });
    expect(customSearch.query).toBe("Four Tet Baby FLAC");

    // Browse peer folder.
    const listing = await api.browsePeerFolder(
      "tf:3ba619889fb5",
      "vinyl_peer",
      "@@share\\Four Tet"
    );
    expect(invokeMock).toHaveBeenCalledWith("browse_peer_folder", {
      songId: "tf:3ba619889fb5",
      username: "vinyl_peer",
      directory: "@@share\\Four Tet",
    });
    expect(listing.count).toBe(2);
    expect(listing.files[0]?.extension).toBe("flac");

    // Enqueue single file.
    const enqFile = await api.enqueueSearchResult("tf:3ba619889fb5", {
      username: "vinyl_peer",
      filename: "@@share\\Four Tet\\01 - Baby.flac",
      size: 32_500_000,
    });
    expect(invokeMock).toHaveBeenCalledWith("enqueue_search_result", {
      songId: "tf:3ba619889fb5",
      payload: {
        username: "vinyl_peer",
        filename: "@@share\\Four Tet\\01 - Baby.flac",
        size: 32_500_000,
      },
    });
    expect(enqFile).toEqual({ ok: true, message: "Queued: Four Tet — Baby" });

    // Enqueue peer folder.
    const enqFolder = await api.enqueuePeerFolder("tf:3ba619889fb5", {
      username: "vinyl_peer",
      files: [
        { filename: "@@share\\Four Tet\\01 - Baby.flac", size: 32_500_000 },
        { filename: "@@share\\Four Tet\\02 - Teenage Birdsong.flac", size: 28_000_000 },
      ],
    });
    expect(invokeMock).toHaveBeenCalledWith("enqueue_peer_folder", {
      songId: "tf:3ba619889fb5",
      payload: {
        username: "vinyl_peer",
        files: [
          { filename: "@@share\\Four Tet\\01 - Baby.flac", size: 32_500_000 },
          { filename: "@@share\\Four Tet\\02 - Teenage Birdsong.flac", size: 28_000_000 },
        ],
      },
    });
    expect(enqFolder).toEqual({
      ok: true,
      count: 2,
      message: "Queued 2 files from vinyl_peer",
    });

    // slskd unavailable error from IPC rejects with ApiRequestError.
    invokeMock.mockRejectedValueOnce(
      "slskd is unavailable: Another slskd process is already running on this Mac. Stop it before using the built-in engine."
    );
    const unavailableErr = await api.searchSong("tf:3ba619889fb5").catch((e: unknown) => e);
    expect(unavailableErr).toBeInstanceOf(ApiRequestError);
    expect((unavailableErr as ApiRequestError).message).toContain("slskd is unavailable");
  });
});

describe("TauriSyncApi probe and Discogs tracklist", () => {
  it("maps probeSource to probe_source and keeps only the typed response fields", async () => {
    const invokeMock = vi
      .fn()
      .mockResolvedValueOnce({ name: "Night Drive", title: "Night Drive", track_count: 12 })
      .mockResolvedValueOnce({ name: "", title: "", error: "could not detect playlist title" });
    const api = createTauriSyncApi(invokeMock as unknown as TauriInvokeFn);
    const payload = {
      type: "youtube" as const,
      playlist_url: "https://www.youtube.com/playlist?list=PL1",
    };

    await expect(api.probeSource(payload)).resolves.toEqual({
      name: "Night Drive",
      title: "Night Drive",
      track_count: 12,
    });
    expect(invokeMock).toHaveBeenCalledWith("probe_source", { payload });

    await expect(api.probeSource(payload)).resolves.toEqual({
      name: "",
      title: "",
      error: "could not detect playlist title",
    });
  });

  it("maps getTracklist to get_song_tracklist with the songId argument", async () => {
    const invokeMock = vi.fn(async () => ({
      artist: "Boards of Canada",
      tracks: [{ position: "A1", title: "Wildlife Analysis", duration: "1:17" }],
    }));
    const api = createTauriSyncApi(invokeMock as unknown as TauriInvokeFn);

    await expect(api.getTracklist("dc:123")).resolves.toEqual({
      artist: "Boards of Canada",
      tracks: [{ position: "A1", title: "Wildlife Analysis", duration: "1:17" }],
    });
    expect(invokeMock).toHaveBeenCalledWith("get_song_tracklist", { songId: "dc:123" });
  });

  it("propagates command errors and rejects malformed payloads as ApiRequestError", async () => {
    const failing = createTauriSyncApi(
      vi.fn(async () => {
        throw "Discogs personal access token is not configured in Settings";
      }) as unknown as TauriInvokeFn
    );
    for (const call of [
      () => failing.probeSource({ type: "youtube", playlist_url: " " }),
      () => failing.getTracklist("dc:123"),
    ]) {
      const err = await call().catch((e: unknown) => e);
      expect(err).toBeInstanceOf(ApiRequestError);
      expect((err as Error).message).toBe(
        "Discogs personal access token is not configured in Settings"
      );
    }

    const malformed = createTauriSyncApi(
      vi.fn(async () => ({ artist: "X" })) as unknown as TauriInvokeFn
    );
    await expect(malformed.getTracklist("dc:123")).rejects.toThrow(
      "Invalid get_song_tracklist response from sync engine."
    );
  });
});

const ENGINE_TRANSFER = {
  username: "vinyl_peer",
  filename: "@@share\\Four Tet\\01 - Baby.flac",
  basename: "01 - Baby.flac",
  size: 32_500_000,
  size_display: "31.0 MB",
  transferred: 16_250_000,
  transferred_display: "15.5 MB",
  percent: 50,
  speed: 2_400_000,
  speed_display: "2.3 MB/s",
  state_raw: "InProgress",
  category: "downloading",
  error: "",
  requested_at: "2026-12-07 10:00",
  ended_at: "",
  song_id: null,
  source_type: "",
  source_name: "",
  date_queued: "",
};

const ENGINE_DOWNLOADS = {
  configured: true,
  slskd_connected: false,
  downloads: [ENGINE_TRANSFER],
  counts: { downloading: 1, queued: 0, completed: 0, failed: 0, stuck: 1 },
  db_stuck: [
    {
      song_id: "tf:3ba619889fb5",
      artist: "Four Tet",
      title: "Baby",
      status: "stalled",
      date_queued: "2026-12-06 09:00",
    },
  ],
};

const ENGINE_RUN = {
  id: 7,
  run_number: 3,
  started_at: "2026-12-07T00:00:00Z",
  finished_at: null,
  duration_secs: null,
  new_songs: 2,
  downloads_queued: 1,
  delivered: 0,
  status: "running",
  headline: null,
  headline_level: "info",
};

const ENGINE_ACTIVITY = {
  runs: [ENGINE_RUN],
  next_run_at: "2026-12-08T00:00:00Z",
  scheduled_time: "00:00",
  pipeline_status: "running",
  pipeline_stage: "Searching Soulseek",
  last_run: ENGINE_RUN,
};

const ENGINE_SETTINGS = {
  scheduled_time: "03:30",
  staging_dir: "/data/slskd/downloads",
  final_dir: "/Users/test/Music/SoulSync",
  share_dir: "",
};

function engineApi(replies: Record<string, unknown>) {
  const invokeMock = vi.fn(async (cmd: string, _args?: Record<string, unknown>) => {
    if (cmd in replies) return replies[cmd];
    throw new Error(`unexpected command: ${cmd}`);
  });
  return {
    invokeMock,
    api: createTauriSyncApi(invokeMock as unknown as TauriInvokeFn),
  };
}

describe("TauriSyncApi downloads, activity, and schedule", () => {
  it("reads downloads and sends retry and remove for one song", async () => {
    const { api, invokeMock } = engineApi({
      get_downloads: ENGINE_DOWNLOADS,
      retry_download: { ok: true },
      delete_download: { ok: true },
    });

    await expect(api.getDownloads()).resolves.toEqual(ENGINE_DOWNLOADS);
    await expect(api.retryDownload("yt:abc")).resolves.toEqual({ ok: true });
    await expect(api.deleteDownload("dc:12")).resolves.toEqual({ ok: true });

    expect(invokeMock.mock.calls).toEqual([
      ["get_downloads"],
      ["retry_download", { songId: "yt:abc" }],
      ["delete_download", { songId: "dc:12" }],
    ]);
  });

  it("reads activity and passes the engine's trigger answers through", async () => {
    const { api, invokeMock } = engineApi({
      get_activity: ENGINE_ACTIVITY,
      trigger_pipeline: { ok: false, message: "A pipeline run is already in progress." },
      trigger_delivery: { ok: true, message: "Delivery started." },
    });

    await expect(api.getActivity()).resolves.toEqual(ENGINE_ACTIVITY);
    await expect(api.triggerPipeline()).resolves.toEqual({
      ok: false,
      message: "A pipeline run is already in progress.",
    });
    await expect(api.triggerDelivery()).resolves.toEqual({
      ok: true,
      message: "Delivery started.",
    });
    expect(invokeMock.mock.calls.map((call) => call[0])).toEqual([
      "get_activity",
      "trigger_pipeline",
      "trigger_delivery",
    ]);
  });

  it("reads and saves the sync schedule", async () => {
    const saved = { ...ENGINE_SETTINGS, scheduled_time: "04:15" };
    const { api, invokeMock } = engineApi({
      get_sync_settings: ENGINE_SETTINGS,
      update_sync_settings: { ok: true, restart_required: false, settings: saved },
    });

    await expect(api.getSettings()).resolves.toEqual(ENGINE_SETTINGS);
    await expect(api.updateSettings(saved)).resolves.toEqual({
      ok: true,
      restart_required: false,
      settings: saved,
    });
    expect(invokeMock).toHaveBeenCalledWith("update_sync_settings", { payload: saved });
  });

  it("rejects a malformed reply from every command with ApiRequestError", async () => {
    const payload = { ...ENGINE_SETTINGS };
    const cases: [string, unknown, (api: SyncApi) => Promise<unknown>][] = [
      ["get_downloads", { ...ENGINE_DOWNLOADS, db_stuck: null }, (api) => api.getDownloads()],
      [
        "get_downloads",
        { ...ENGINE_DOWNLOADS, downloads: [{ ...ENGINE_TRANSFER, size: "1" }] },
        (api) => api.getDownloads(),
      ],
      ["retry_download", {}, (api) => api.retryDownload("a")],
      ["delete_download", null, (api) => api.deleteDownload("a")],
      ["get_activity", { ...ENGINE_ACTIVITY, pipeline_status: "paused" }, (api) => api.getActivity()],
      ["get_activity", { ...ENGINE_ACTIVITY, runs: [{ id: 1 }] }, (api) => api.getActivity()],
      ["trigger_pipeline", { ok: "yes" }, (api) => api.triggerPipeline()],
      ["trigger_delivery", [], (api) => api.triggerDelivery()],
      ["get_sync_settings", { scheduled_time: "01:00" }, (api) => api.getSettings()],
      ["update_sync_settings", { ok: true }, (api) => api.updateSettings(payload)],
    ];
    for (const [cmd, reply, call] of cases) {
      const { api } = engineApi({ [cmd]: reply });
      const err = await call(api).catch((caught: unknown) => caught);
      expect(err, cmd).toBeInstanceOf(ApiRequestError);
    }
  });
});
