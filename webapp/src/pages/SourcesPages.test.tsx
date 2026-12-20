import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import App from "../App";
import {
  ApiRequestError,
  createTauriSyncApi,
  setAdaptersForTest,
  type DesktopShell,
  type EngineStatus,
  type LibraryAdapter,
  type SyncApi,
} from "../adapters";
import type { TauriInvokeFn } from "../adapters/runtime";
import { useEngineStore } from "../stores/engineStore";
import { useLibraryStore } from "../stores/libraryStore";
import { useToastStore } from "../stores/toastStore";
import { DISABLED_ENGINE_STATUS } from "../types/engine";
import { fakeOrganizer } from "../test/fakeOrganizer";
import { fakeProviderShell } from "../test/fakeProviderShell";
import type { SourceItem, SourceSong, SourceSongsResponse } from "../types/sync";
import { SourceDetailPage } from "./SourceDetailPage";
import { SourcesPage } from "./SourcesPage";

function makeTextfileSource(overrides: Partial<SourceItem> = {}): SourceItem {
  return {
    id: 1,
    type: "textfile",
    name: "Late Night Crate",
    folder_name: "Late Night Crate",
    enabled: true,
    config: { mode: "track" },
    songs_text: "Four Tet - Baby\nBurial - Archangel",
    metrics: { total: 2, delivered: 0, pending: 2, active: 0, failed: 0 },
    ...overrides,
  };
}

function makeSongsResponse(
  source: SourceItem,
  songs: SourceSong[] = [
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
    {
      song_id: "tf:1cdd97e0c7b5",
      rowid: 2,
      artist: "Burial",
      title: "Archangel",
      status: "new",
      membership_status: "pending",
      source_type: "textfile",
      search_mode: "track",
      selected_format: null,
      selected_bitrate: null,
      delivered_path: null,
      library_track_id: null,
      library_playlist_id: null,
      date_added: "2026-12-07T00:00:01Z",
      date_queued: null,
      date_downloaded: null,
      date_delivered: null,
    },
  ]
): SourceSongsResponse {
  return {
    source,
    songs,
    metrics: source.metrics ?? {
      total: songs.length,
      delivered: 0,
      pending: songs.length,
      active: 0,
      failed: 0,
    },
    statuses: songs.length > 0 ? ["new"] : [],
    page: 1,
    per_page: 50,
    total: songs.length,
    total_pages: 1,
  };
}

function makeDesktopShell(getEngineStatus: () => Promise<EngineStatus>): DesktopShell {
  return {
    pickFolder: vi.fn(async () => null),
    revealInFinder: vi.fn(async () => {}),
    getLibraryRootConfig: vi.fn(async () => ({
      destRoot: "/tmp/test-music",
      shareRoot: null,
      destAvailable: true,
    })),
    setLibraryRoot: vi.fn(async () => {}),
    setShareRoot: vi.fn(async () => {}),
    getEngineStatus: vi.fn(getEngineStatus),
    subscribeEngineStatus: vi.fn(() => () => {}),
    getEngineSettings: vi.fn(async () => ({ builtInEngine: false })),
    setBuiltInEngine: vi.fn(async () => DISABLED_ENGINE_STATUS),
    getSoulseekAccountStatus: vi.fn(async () => ({ username: null, passwordConfigured: false })),
    setSoulseekCredentials: vi.fn(async () => DISABLED_ENGINE_STATUS),
    reportPlaybackState: vi.fn(async () => {}),
    reportWindowRoute: vi.fn(async () => {}),
    getHideDockIconWhenClosed: vi.fn(async () => false),
    setHideDockIconWhenClosed: vi.fn(async () => {}),
    getOpenAtLogin: vi.fn(async () => "notFound" as const),
    setOpenAtLogin: vi.fn(async () => "enabled" as const),
    openLoginItemsSettings: vi.fn(async () => {}),
    getOnboardingDue: vi.fn(async () => false),
    completeOnboarding: vi.fn(async () => {}),
    getDataFolderOverrideActive: vi.fn(async () => false),
    ...fakeProviderShell(),
  };
}

function makeMockLibrary(): LibraryAdapter {
  return {
    getPlaylists: vi.fn(async () => ({
      playlists: [],
      roots: { dest: "", share: "" },
      dest_available: true,
    })),
    getPlaylistTracks: vi.fn(async () => ({ playlist: null, tracks: [] })),
    searchTracks: vi.fn(async () => []),
    getTrackStreamUrl: vi.fn(() => ""),
    getArtworkUrl: vi.fn(() => null),
    rescan: vi.fn(async () => ({ playlists: 0, tracks: 0 })),
  } as unknown as LibraryAdapter;
}

const BUILT_IN_REFUSED_STATUS: EngineStatus = {
  builtInEngine: true,
  slskd: {
    state: "refused",
    reason: {
      code: "missing_credentials",
      message: "Soulseek username and password are required before starting the built-in engine.",
    },
  },
  currentRun: null,
  paused: false,
  errors: [],
};

beforeEach(() => {
  useToastStore.getState().clear();
  useEngineStore.getState().reset();
  useLibraryStore.setState({
    roots: [],
    playlists: [],
    loadingRoots: false,
    loadingPlaylists: false,
    error: null,
    initialized: true,
  });
});

afterEach(() => {
  cleanup();
  useEngineStore.getState().reset();
  setAdaptersForTest(null);
  window.history.replaceState({}, "", "/");
});

describe("Sidebar engine status", () => {
  it("shows the built-in engine status with the engine off and reads nothing through the sync adapter", async () => {
    const invokeMock = vi.fn(async (cmd: string) => {
      throw new Error(`unexpected cmd: ${cmd}`);
    });
    setAdaptersForTest({
      library: makeMockLibrary(),
      desktopShell: makeDesktopShell(async () => DISABLED_ENGINE_STATUS),
      organizer: fakeOrganizer(),
      syncApi: createTauriSyncApi(invokeMock as unknown as TauriInvokeFn),
    });
    window.history.replaceState({}, "", "/listen");

    render(<App />);

    const engineButton = await screen.findByRole("button", { name: "Engine · Off" });
    expect(engineButton).toHaveAttribute(
      "title",
      "Built-in engine is off. The slskd helper is not running."
    );
    expect(screen.queryByText(/Offline · Local Ready|Sync Online/)).not.toBeInTheDocument();
    fireEvent.click(engineButton);
    expect(window.location.pathname).toBe("/settings");
    expect(invokeMock).not.toHaveBeenCalled();
  });
});

describe("SourcesPage with built-in engine", () => {
  it("waits for initial engine status before listing, then supports create, toggle, edit, and delete without OfflineBanner", async () => {
    let resolveEngineStatus!: (status: EngineStatus) => void;
    const engineStatusPromise = new Promise<EngineStatus>((resolve) => {
      resolveEngineStatus = resolve;
    });

    let storedSources: SourceItem[] = [];
    const listSources = vi.fn(async () => [...storedSources]);
    const createSource = vi.fn(async (payload) => {
      const created = makeTextfileSource({
        id: 10,
        name: payload.name,
        folder_name: payload.name,
        songs_text: payload.songs_text ?? "",
        config: { mode: payload.mode ?? "track" },
        metrics: { total: 3, delivered: 0, pending: 3, active: 0, failed: 0 },
      });
      storedSources = [created];
      return created;
    });
    const updateSource = vi.fn(async (id: number, payload) => {
      storedSources = storedSources.map((src) =>
        src.id === id
          ? {
              ...src,
              name: payload.name ?? src.name,
              enabled: payload.enabled ?? src.enabled,
              songs_text: payload.songs_text ?? src.songs_text,
            }
          : src
      );
      return storedSources.find((src) => src.id === id)!;
    });
    const deleteSource = vi.fn(async (id: number) => {
      storedSources = storedSources.filter((src) => src.id !== id);
      return { ok: true };
    });

    setAdaptersForTest({
      library: makeMockLibrary(),
      desktopShell: makeDesktopShell(() => engineStatusPromise),
      organizer: fakeOrganizer(),
      syncApi: {
        listSources,
        createSource,
        updateSource,
        deleteSource,
      } as unknown as SyncApi,
    });

    render(
      <MemoryRouter initialEntries={["/sources"]}>
        <SourcesPage />
      </MemoryRouter>
    );

    // Waiting for initial engine status: Add Source disabled and zero listSources calls.
    expect(screen.getByRole("button", { name: /Add Source/i })).toBeDisabled();
    expect(listSources).not.toHaveBeenCalled();

    // Resolve engine status with builtInEngine = true.
    await act(async () => {
      resolveEngineStatus(BUILT_IN_REFUSED_STATUS);
      await Promise.resolve();
    });

    expect(await screen.findByText("No sync sources yet")).toBeInTheDocument();
    expect(screen.queryByText(/Built-in engine active/i)).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Add Source/i })).toBeEnabled();
    expect(listSources).toHaveBeenCalledTimes(1);

    // Create a text file source via the modal.
    fireEvent.click(screen.getByRole("button", { name: /^Add Source$/i }));
    const dialog = await screen.findByRole("dialog");
    fireEvent.click(within(dialog).getByRole("button", { name: /Text File List/i }));
    fireEvent.change(within(dialog).getByLabelText(/Entries \(one per line\)/i), {
      target: {
        value: "Artist One - Track One\nArtist Two - Track Two\nArtist Three - Track Three",
      },
    });
    fireEvent.change(within(dialog).getByLabelText(/Crate \/ Source Name/i), {
      target: { value: "Warmup List" },
    });
    fireEvent.click(within(dialog).getByRole("button", { name: /^Add Source$/i }));

    expect(await screen.findByRole("link", { name: "Warmup List" })).toBeInTheDocument();
    expect(createSource).toHaveBeenCalledWith({
      type: "textfile",
      name: "Warmup List",
      mode: "track",
      songs_text: "Artist One - Track One\nArtist Two - Track Two\nArtist Three - Track Three",
    });

    // Toggle disabled.
    fireEvent.click(screen.getByRole("switch", { name: /Disable Warmup List/i }));
    await waitFor(() => {
      expect(updateSource).toHaveBeenCalledWith(10, { enabled: false });
    });

    // Delete source.
    fireEvent.click(screen.getByRole("button", { name: /^Delete$/i }));
    const confirmDialog = await screen.findByRole("dialog");
    fireEvent.click(within(confirmDialog).getByRole("button", { name: /Delete Source/i }));
    await waitFor(() => {
      expect(deleteSource).toHaveBeenCalledWith(10);
    });
    expect(await screen.findByText("No sync sources yet")).toBeInTheDocument();
  });

  it("shows an inline error rather than OfflineBanner when TauriSyncApi fails while built-in engine is on", async () => {
    setAdaptersForTest({
      library: makeMockLibrary(),
      desktopShell: makeDesktopShell(async () => BUILT_IN_REFUSED_STATUS),
      organizer: fakeOrganizer(),
      syncApi: {
        listSources: vi.fn(async () => {
          throw new ApiRequestError(500, "database busy");
        }),
      } as unknown as SyncApi,
    });

    render(
      <MemoryRouter initialEntries={["/sources"]}>
        <SourcesPage />
      </MemoryRouter>
    );

    expect(await screen.findByText("database busy")).toBeInTheDocument();
    expect(screen.queryByText(/Built-in engine active/i)).not.toBeInTheDocument();
    expect(screen.queryByText(/Sync backend offline/i)).not.toBeInTheDocument();
  });

  it("shows the engine status and lists nothing while the built-in engine is off", async () => {
    const listSources = vi.fn(async () => [] as SourceItem[]);
    setAdaptersForTest({
      library: makeMockLibrary(),
      desktopShell: makeDesktopShell(async () => DISABLED_ENGINE_STATUS),
      organizer: fakeOrganizer(),
      syncApi: { listSources } as unknown as SyncApi,
    });

    render(
      <MemoryRouter initialEntries={["/sources"]}>
        <SourcesPage />
      </MemoryRouter>
    );

    expect(await screen.findByText("Built-in engine is off")).toBeInTheDocument();
    expect(screen.getByText("Disabled")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Add Source/i })).toBeDisabled();
    const banner = screen.getByLabelText("Built-in engine status banner");
    expect(within(banner).queryAllByRole("button")).toEqual([]);
    expect(listSources).not.toHaveBeenCalled();
  });

  it("lists sources once and starts no polling timer", async () => {
    vi.useFakeTimers();
    try {
      const listSources = vi.fn(async () => [makeTextfileSource()]);
      setAdaptersForTest({
        library: makeMockLibrary(),
        desktopShell: makeDesktopShell(async () => BUILT_IN_REFUSED_STATUS),
        organizer: fakeOrganizer(),
        syncApi: { listSources } as unknown as SyncApi,
      });

      render(
        <MemoryRouter initialEntries={["/sources"]}>
          <SourcesPage />
        </MemoryRouter>
      );
      await act(async () => {
        await vi.advanceTimersByTimeAsync(0);
      });
      expect(screen.getByRole("link", { name: "Late Night Crate" })).toBeInTheDocument();

      await act(async () => {
        await vi.advanceTimersByTimeAsync(120_000);
      });

      expect(listSources).toHaveBeenCalledTimes(1);
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("SourceDetailPage with built-in engine", () => {
  it("lists songs, runs Sync source with toast and reload, and edits source", async () => {
    let currentSource = makeTextfileSource();
    let currentResponse = makeSongsResponse(currentSource);

    const getSourceSongs = vi.fn(async () => currentResponse);
    const syncSource = vi.fn(async () => {
      const thirdSong = {
        ...currentResponse.songs[0]!,
        song_id: "tf:ce5daedbceae",
        rowid: 3,
        artist: "Bicep",
        title: "Glue",
      };
      currentSource = {
        ...currentSource,
        metrics: { total: 3, delivered: 0, pending: 3, active: 0, failed: 0 },
      };
      currentResponse = makeSongsResponse(currentSource, [...currentResponse.songs, thirdSong]);
      return { source_id: currentSource.id, fetched: 3, added: 1, total_memberships: 3 };
    });
    const updateSource = vi.fn(async (_id: number, payload) => {
      currentSource = {
        ...currentSource,
        name: payload.name ?? currentSource.name,
        songs_text: payload.songs_text ?? currentSource.songs_text,
      };
      currentResponse = makeSongsResponse(currentSource, currentResponse.songs);
      return currentSource;
    });

    setAdaptersForTest({
      library: makeMockLibrary(),
      desktopShell: makeDesktopShell(async () => BUILT_IN_REFUSED_STATUS),
      organizer: fakeOrganizer(),
      syncApi: {
        getSourceSongs,
        syncSource,
        updateSource,
        listSources: vi.fn(async () => [currentSource]),
      } as unknown as SyncApi,
    });

    render(
      <MemoryRouter initialEntries={["/sources/1"]}>
        <Routes>
          <Route path="/sources/:id" element={<SourceDetailPage />} />
        </Routes>
      </MemoryRouter>
    );

    expect(await screen.findByRole("heading", { name: "Late Night Crate" })).toBeInTheDocument();
    expect(screen.getByText("Baby")).toBeInTheDocument();
    expect(screen.getByText("Archangel")).toBeInTheDocument();
    expect(screen.queryByText(/Built-in engine active/i)).not.toBeInTheDocument();

    // Click "Sync source" -> calls syncApi.syncSource, shows toast, reloads table.
    const syncBtn = screen.getByRole("button", { name: /Sync source/i });
    fireEvent.click(syncBtn);

    await waitFor(() => {
      expect(syncSource).toHaveBeenCalledWith(1);
    });
    expect(await screen.findByText("Glue")).toBeInTheDocument();
    expect(useToastStore.getState().toasts.some((t) => t.message.includes("3 fetched, 1 new track, 3 total"))).toBe(
      true
    );

    // Edit source through modal.
    fireEvent.click(screen.getByRole("button", { name: /^Edit$/i }));
    const editDialog = await screen.findByRole("dialog");
    fireEvent.change(within(editDialog).getByLabelText(/Crate \/ Source Name/i), {
      target: { value: "Afterhours Crate" },
    });
    fireEvent.click(within(editDialog).getByRole("button", { name: /Save Changes/i }));

    expect(await screen.findByRole("heading", { name: "Afterhours Crate" })).toBeInTheDocument();
    expect(updateSource).toHaveBeenCalledWith(1, {
      name: "Afterhours Crate",
      mode: "track",
      songs_text: "Four Tet - Baby\nBurial - Archangel",
    });

  });

  it("shows the engine status and reads nothing while the built-in engine is off", async () => {
    const getSourceSongs = vi.fn(async () => makeSongsResponse(makeTextfileSource()));
    setAdaptersForTest({
      library: makeMockLibrary(),
      desktopShell: makeDesktopShell(async () => DISABLED_ENGINE_STATUS),
      organizer: fakeOrganizer(),
      syncApi: { getSourceSongs, listSources: vi.fn(async () => []) } as unknown as SyncApi,
    });

    render(
      <MemoryRouter initialEntries={["/sources/1"]}>
        <Routes>
          <Route path="/sources/:id" element={<SourceDetailPage />} />
        </Routes>
      </MemoryRouter>
    );

    expect(await screen.findByText("Built-in engine is off")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /Sync source/i })).not.toBeInTheDocument();
    expect(getSourceSongs).not.toHaveBeenCalled();
  });

  it("reads the songs once and starts no polling timer", async () => {
    vi.useFakeTimers();
    try {
      const getSourceSongs = vi.fn(async () => makeSongsResponse(makeTextfileSource()));
      setAdaptersForTest({
        library: makeMockLibrary(),
        desktopShell: makeDesktopShell(async () => BUILT_IN_REFUSED_STATUS),
        organizer: fakeOrganizer(),
        syncApi: { getSourceSongs, listSources: vi.fn(async () => []) } as unknown as SyncApi,
      });

      render(
        <MemoryRouter initialEntries={["/sources/1"]}>
          <Routes>
            <Route path="/sources/:id" element={<SourceDetailPage />} />
          </Routes>
        </MemoryRouter>
      );
      await act(async () => {
        await vi.advanceTimersByTimeAsync(0);
      });
      expect(screen.getByText("Baby")).toBeInTheDocument();

      await act(async () => {
        await vi.advanceTimersByTimeAsync(120_000);
      });

      expect(getSourceSongs).toHaveBeenCalledTimes(1);
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      vi.useRealTimers();
    }
  });

  it("shows an error toast when Sync source fails on an unsupported Phase 4 source", async () => {
    const ytSource: SourceItem = {
      id: 4,
      type: "youtube",
      name: "YT Mix",
      folder_name: "YT Mix",
      enabled: true,
      config: { playlist_url: "https://youtube.com/playlist?list=PL1" },
      metrics: { total: 0, delivered: 0, pending: 0, active: 0, failed: 0 },
    };

    setAdaptersForTest({
      library: makeMockLibrary(),
      desktopShell: makeDesktopShell(async () => BUILT_IN_REFUSED_STATUS),
      organizer: fakeOrganizer(),
      syncApi: {
        getSourceSongs: vi.fn(async () => makeSongsResponse(ytSource, [])),
        syncSource: vi.fn(async () => {
          throw new ApiRequestError(
            500,
            "syncing 'youtube' sources is not supported by the built-in engine yet"
          );
        }),
      } as unknown as SyncApi,
    });

    render(
      <MemoryRouter initialEntries={["/sources/4"]}>
        <Routes>
          <Route path="/sources/:id" element={<SourceDetailPage />} />
        </Routes>
      </MemoryRouter>
    );

    expect(await screen.findByRole("heading", { name: "YT Mix" })).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: /Sync source/i }));

    await waitFor(() => {
      expect(
        useToastStore
          .getState()
          .toasts.some((t) => t.tone === "error" && t.message.includes("not supported"))
      ).toBe(true);
    });
  });

  it("words each status note under the status badge in this Mac's time zone, and none for a track", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(new Date(2026, 11, 20, 12, 0, 0));
    try {
      const engineRow = (
        title: string,
        status: string,
        searchMode: "album" | "track",
        statusNote: Record<string, unknown> | null
      ) => ({
        song_id: `dc:${title}`,
        rowid: 1,
        artist: "Rick Wade",
        title,
        status,
        membership_status: "pending",
        source_type: "discogs",
        search_mode: searchMode,
        selected_format: null,
        selected_bitrate: null,
        delivered_path: null,
        library_track_id: null,
        library_playlist_id: null,
        date_added: "2026-12-07T00:00:00Z",
        date_queued: null,
        date_downloaded: null,
        date_delivered: null,
        status_note: statusNote,
      });
      const fileRetry = (failedFiles: number, retry: number, notBefore: string) => ({
        kind: "album_file_retry",
        failed_files: failedFiles,
        retry,
        retry_limit: 3,
        not_before: notBefore,
      });
      const search = (searchAttempts: number, failedPeers: number) => ({
        kind: "album_search",
        search_attempts: searchAttempts,
        attempt_limit: 10,
        failed_peers: failedPeers,
      });
      // The engine sends UTC. Build it from local times so the test holds in any time zone.
      const utcOfLocal = (day: number, hour: number, minute: number) =>
        new Date(2026, 11, day, hour, minute).toISOString().replace(".000Z", "Z");
      const songs = [
        engineRow("Retry later today", "downloading", "album", fileRetry(1, 2, utcOfLocal(20, 15, 42))),
        engineRow("Retry tomorrow", "downloading", "album", fileRetry(2, 1, utcOfLocal(21, 9, 5))),
        engineRow("Retry time passed", "downloading", "album", fileRetry(2, 1, utcOfLocal(20, 11, 59))),
        engineRow("Retry time unknown", "downloading", "album", fileRetry(1, 3, "not a time")),
        engineRow("Searched only", "new", "album", search(2, 0)),
        engineRow("One failed peer", "new", "album", search(2, 1)),
        engineRow("Three failed peers", "new", "album", search(2, 3)),
        engineRow("Never searched", "new", "album", search(0, 1)),
        engineRow("Plain track", "new", "track", null),
      ];
      const invokeMock = vi.fn(async (cmd: string) => {
        if (cmd !== "get_source_songs") throw new Error(`unexpected cmd: ${cmd}`);
        return {
          source: makeTextfileSource(),
          songs,
          metrics: { total: songs.length, delivered: 0, pending: songs.length, active: 0, failed: 0 },
          statuses: ["downloading", "new"],
          page: 1,
          per_page: 50,
          total: songs.length,
          total_pages: 1,
        };
      });
      setAdaptersForTest({
        library: makeMockLibrary(),
        desktopShell: makeDesktopShell(async () => BUILT_IN_REFUSED_STATUS),
        organizer: fakeOrganizer(),
        syncApi: createTauriSyncApi(invokeMock as unknown as TauriInvokeFn),
      });

      render(
        <MemoryRouter initialEntries={["/sources/1"]}>
          <Routes>
            <Route path="/sources/:id" element={<SourceDetailPage />} />
          </Routes>
        </MemoryRouter>
      );

      const noteOf = async (title: string) => {
        const row = (await screen.findByText(title)).closest("tr");
        if (!row) throw new Error(`${title} has no row`);
        return row.querySelector("[data-status-note]")?.textContent ?? null;
      };
      expect(await noteOf("Retry later today")).toBe("1 file failed, retry 2 of 3 after 15:42");
      expect(await noteOf("Retry tomorrow")).toBe(
        "2 files failed, retry 1 of 3 after 2026-12-21 09:05"
      );
      expect(await noteOf("Retry time passed")).toBe("2 files failed, retry 1 of 3 due now");
      expect(await noteOf("Retry time unknown")).toBe("1 file failed, retry 3 of 3 due now");
      expect(await noteOf("Searched only")).toBe("Searched 2 of 10 times");
      expect(await noteOf("One failed peer")).toBe(
        "Searched 2 of 10 times, next search skips 1 failed peer"
      );
      expect(await noteOf("Three failed peers")).toBe(
        "Searched 2 of 10 times, next search skips 3 failed peers"
      );
      expect(await noteOf("Never searched")).toBe("Next search skips 1 failed peer");
      expect(await noteOf("Plain track")).toBeNull();
    } finally {
      vi.useRealTimers();
    }
  });
});
