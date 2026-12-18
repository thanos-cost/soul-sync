import { StrictMode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { Link, MemoryRouter, Route, Routes } from "react-router-dom";
import {
  ApiRequestError,
  setAdaptersForTest,
  type DesktopShell,
  type EngineStatus,
  type LibraryAdapter,
  type SyncApi,
} from "../adapters";
import { acquireEngineSubscription, useEngineStore } from "../stores/engineStore";
import { useToastStore } from "../stores/toastStore";
import { DISABLED_ENGINE_STATUS } from "../types/engine";
import { fakeOrganizer } from "../test/fakeOrganizer";
import { fakeProviderShell } from "../test/fakeProviderShell";
import type { SearchResponse } from "../types/sync";
import { ManualSearchPage } from "./ManualSearchPage";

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
    getEngineSettings: vi.fn(async () => ({ builtInEngine: true })),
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
    kind: "tauri",
    listRoots: vi.fn(async () => []),
    listPlaylists: vi.fn(async () => []),
    getPlaylist: vi.fn(async () => ({ playlist: null, tracks: [] })),
    getTrack: vi.fn(async () => null),
    searchTracks: vi.fn(async () => []),
    rescan: vi.fn(async () => ({ playlists: 0, tracks: 0 })),
    getStreamUrl: vi.fn(async () => ""),
    getArtworkUrl: vi.fn(async () => null),
    getWaveform: vi.fn(async () => ({ status: "unavailable" as const })),
  } as unknown as LibraryAdapter;
}

const BUILT_IN_LOGGED_IN_STATUS: EngineStatus = {
  builtInEngine: true,
  slskd: { state: "logged_in", listenPort: 50312 },
  currentRun: null,
  paused: false,
  errors: [],
};

const BUILT_IN_REFUSED_STATUS: EngineStatus = {
  builtInEngine: true,
  slskd: {
    state: "refused",
    reason: {
      code: "other_slskd_running",
      message:
        "Another slskd process is already running on this Mac. Stop it before using the built-in engine.",
      detail: null,
    },
  },
  currentRun: null,
  paused: false,
  errors: [],
};

const SAMPLE_SEARCH_RESPONSE: SearchResponse = {
  song: {
    song_id: "tf:3ba619889fb5",
    artist: "Four Tet",
    title: "Baby",
    status: "new",
    source_type: "textfile",
    search_mode: "track",
  },
  query: "Four Tet Baby",
  count: 2,
  results: [
    {
      username: "vinyl_peer",
      filename: "@@share\\Four Tet - Sixteen Oceans\\01 - Baby.flac",
      basename: "01 - Baby.flac",
      folder: "Four Tet - Sixteen Oceans",
      directory: "@@share\\Four Tet - Sixteen Oceans",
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
    {
      username: "club_selector",
      filename: "@@share\\Mixes\\Four Tet - Baby.mp3",
      basename: "Four Tet - Baby.mp3",
      folder: "Mixes",
      directory: "@@share\\Mixes",
      size: 9_800_000,
      size_display: "9.8 MB",
      format: "MP3",
      bitrate: 320,
      tier: 2,
      tier_label: "MP3 320",
      upload_speed: 650_000,
      speed_display: "650 KB/s",
      has_free_slot: false,
    },
  ],
};

beforeEach(() => {
  useToastStore.getState().clear();
  useEngineStore.getState().reset();
});

afterEach(() => {
  cleanup();
  useEngineStore.getState().reset();
  setAdaptersForTest(null);
});

async function primeEngineSubscription(shell: DesktopShell): Promise<() => void> {
  const release = acquireEngineSubscription(shell);
  await waitFor(() => {
    expect(useEngineStore.getState().status).not.toBeNull();
  });
  return release;
}

/** The names of every button on screen, in document order. */
function buttonNames(): string[] {
  return screen.queryAllByRole("button").map((button) => button.textContent ?? "");
}

describe("ManualSearchPage with built-in engine", () => {
  it("waits for initial engine status, displays ranked results, browses a peer folder, and enqueues single file and album folder", async () => {
    let resolveEngineStatus!: (status: EngineStatus) => void;
    const engineStatusPromise = new Promise<EngineStatus>((resolve) => {
      resolveEngineStatus = resolve;
    });

    const searchSong = vi.fn(async (_songId: string, query?: string) => ({
      ...SAMPLE_SEARCH_RESPONSE,
      query: query ?? SAMPLE_SEARCH_RESPONSE.query,
    }));
    const browsePeerFolder = vi.fn(async () => ({
      username: "vinyl_peer",
      directory: "@@share\\Four Tet - Sixteen Oceans",
      count: 3,
      files: [
        {
          filename: "@@share\\Four Tet - Sixteen Oceans\\01 - Baby.flac",
          basename: "01 - Baby.flac",
          size: 32_500_000,
          size_display: "32.5 MB",
          extension: "flac",
        },
        {
          filename: "@@share\\Four Tet - Sixteen Oceans\\02 - School.flac",
          basename: "02 - School.flac",
          size: 27_100_000,
          size_display: "27.1 MB",
          extension: "flac",
        },
        {
          filename: "@@share\\Four Tet - Sixteen Oceans\\cover.jpg",
          basename: "cover.jpg",
          size: 120_000,
          size_display: "120 KB",
          extension: "jpg",
        },
      ],
    }));
    const enqueueSearchResult = vi.fn(async () => ({
      ok: true,
      message: "Queued: Four Tet — Baby",
    }));
    const enqueuePeerFolder = vi.fn(async () => ({
      ok: true,
      count: 2,
      message: "Queued 2 files from vinyl_peer",
    }));

    setAdaptersForTest({
      library: makeMockLibrary(),
      desktopShell: makeDesktopShell(() => engineStatusPromise),
      organizer: fakeOrganizer(),
      syncApi: {
        searchSong,
        browsePeerFolder,
        enqueueSearchResult,
        enqueuePeerFolder,
      } as unknown as SyncApi,
    });

    render(
      <MemoryRouter initialEntries={["/search/tf%3A3ba619889fb5"]}>
        <Routes>
          <Route path="/search/:songId" element={<ManualSearchPage />} />
        </Routes>
      </MemoryRouter>
    );

    // While initial engine status is pending, no search fires and OfflineBanner is hidden.
    expect(searchSong).not.toHaveBeenCalled();
    expect(screen.queryByText(/Built-in engine active/i)).not.toBeInTheDocument();

    // Resolve engine status with builtInEngine = true -> automatic search fires.
    await act(async () => {
      resolveEngineStatus(BUILT_IN_LOGGED_IN_STATUS);
      await Promise.resolve();
    });

    expect(await screen.findByText("01 - Baby.flac")).toBeInTheDocument();
    expect(screen.getByText("Four Tet - Baby.mp3")).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Four Tet — Baby" })).toBeInTheDocument();
    expect(screen.queryByText(/Built-in engine active/i)).not.toBeInTheDocument();
    expect(searchSong).toHaveBeenCalledTimes(1);
    expect(searchSong).toHaveBeenCalledWith("tf:3ba619889fb5", undefined);

    // Submit a custom query.
    const queryInput = screen.getByPlaceholderText(/Override Soulseek search query/i);
    fireEvent.change(queryInput, { target: { value: "Four Tet Baby lossless" } });
    fireEvent.click(screen.getByRole("button", { name: /Search Soulseek/i }));

    await waitFor(() => {
      expect(searchSong).toHaveBeenCalledWith("tf:3ba619889fb5", "Four Tet Baby lossless");
    });

    // Enqueue single file from the first row.
    // The page hides the results while it searches, so wait for the new ones.
    const enqueueButtons = await screen.findAllByRole("button", { name: /^Enqueue$/i });
    fireEvent.click(enqueueButtons[0]!);

    await waitFor(() => {
      expect(enqueueSearchResult).toHaveBeenCalledWith("tf:3ba619889fb5", {
        username: "vinyl_peer",
        filename: "@@share\\Four Tet - Sixteen Oceans\\01 - Baby.flac",
        size: 32_500_000,
      });
    });
    expect(
      useToastStore.getState().toasts.some((t) => t.message === "Queued: Four Tet — Baby")
    ).toBe(true);

    // Open peer folder modal and enqueue entire album folder.
    const folderButtons = screen.getAllByRole("button", { name: /^Folder$/i });
    fireEvent.click(folderButtons[0]!);

    const dialog = await screen.findByRole("dialog", { name: "Peer Folder Explorer" });
    expect(browsePeerFolder).toHaveBeenCalledWith(
      "tf:3ba619889fb5",
      "vinyl_peer",
      "@@share\\Four Tet - Sixteen Oceans"
    );
    expect(await within(dialog).findByText("02 - School.flac")).toBeInTheDocument();

    fireEvent.click(
      within(dialog).getByRole("button", { name: /Download Entire Album Folder \(2\)/i })
    );
    await waitFor(() => {
      expect(enqueuePeerFolder).toHaveBeenCalledWith("tf:3ba619889fb5", {
        username: "vinyl_peer",
        files: [
          {
            filename: "@@share\\Four Tet - Sixteen Oceans\\01 - Baby.flac",
            size: 32_500_000,
          },
          {
            filename: "@@share\\Four Tet - Sixteen Oceans\\02 - School.flac",
            size: 27_100_000,
          },
        ],
      });
    });
    expect(
      useToastStore.getState().toasts.some((t) => t.message === "Queued 2 files from vinyl_peer")
    ).toBe(true);
  });

  it("shows slskd unavailability as an inline error alert, never as OfflineBanner or 'Nothing in the crates'", async () => {
    const unavailableMessage =
      "slskd is unavailable: Another slskd process is already running on this Mac. Stop it before using the built-in engine.";
    const searchSong = vi
      .fn()
      .mockRejectedValueOnce(new ApiRequestError(500, unavailableMessage))
      .mockResolvedValueOnce(SAMPLE_SEARCH_RESPONSE)
      .mockRejectedValueOnce(new ApiRequestError(500, unavailableMessage));

    setAdaptersForTest({
      library: makeMockLibrary(),
      desktopShell: makeDesktopShell(async () => BUILT_IN_REFUSED_STATUS),
      organizer: fakeOrganizer(),
      syncApi: {
        searchSong,
      } as unknown as SyncApi,
    });

    render(
      <MemoryRouter initialEntries={["/search/tf%3A3ba619889fb5"]}>
        <Routes>
          <Route path="/search/:songId" element={<ManualSearchPage />} />
        </Routes>
      </MemoryRouter>
    );

    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent(unavailableMessage);
    expect(screen.queryByText(/Nothing in the crates/i)).not.toBeInTheDocument();
    expect(screen.queryByText(/Built-in engine active/i)).not.toBeInTheDocument();
    expect(screen.queryByText(/Sync backend offline/i)).not.toBeInTheDocument();
    expect(buttonNames()).toEqual(["Search Soulseek"]);

    // Retry succeeds -> shows results; subsequent unavailability clears stale results and shows error only.
    fireEvent.click(screen.getByRole("button", { name: /Search Soulseek/i }));
    expect(await screen.findByText("01 - Baby.flac")).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: /Search Soulseek/i }));
    expect(await screen.findByRole("alert")).toHaveTextContent(unavailableMessage);
    expect(screen.queryByText("01 - Baby.flac")).not.toBeInTheDocument();
    expect(screen.queryByText(/Nothing in the crates/i)).not.toBeInTheDocument();
  });

  it("shows the engine status and starts no search while the built-in engine is off", async () => {
    const searchSong = vi.fn(async () => ({ results: [], count: 0 }) as unknown as SearchResponse);
    setAdaptersForTest({
      library: makeMockLibrary(),
      desktopShell: makeDesktopShell(async () => DISABLED_ENGINE_STATUS),
      organizer: fakeOrganizer(),
      syncApi: { searchSong } as unknown as SyncApi,
    });

    render(
      <MemoryRouter initialEntries={["/search/tf%3A3ba619889fb5"]}>
        <Routes>
          <Route path="/search/:songId" element={<ManualSearchPage />} />
        </Routes>
      </MemoryRouter>
    );

    expect(await screen.findByText("Built-in engine is off")).toBeInTheDocument();
    const banner = screen.getByLabelText("Built-in engine status banner");
    expect(within(banner).queryAllByRole("button")).toEqual([]);
    expect(searchSong).not.toHaveBeenCalled();
  });

  it("starts exactly one search when rendered inside React StrictMode", async () => {
    let resolveSearch!: (res: SearchResponse) => void;
    const searchSong = vi.fn(
      () =>
        new Promise<SearchResponse>((resolve) => {
          resolveSearch = resolve;
        })
    );

    const shell = makeDesktopShell(async () => BUILT_IN_LOGGED_IN_STATUS);
    setAdaptersForTest({
      library: makeMockLibrary(),
      desktopShell: shell,
      organizer: fakeOrganizer(),
      syncApi: { searchSong } as unknown as SyncApi,
    });
    // Mirror the live desktop app where App already holds the engine subscription before navigation.
    const release = await primeEngineSubscription(shell);

    try {
      render(
        <StrictMode>
          <MemoryRouter initialEntries={["/search/tf%3A3ba619889fb5"]}>
            <Routes>
              <Route path="/search/:songId" element={<ManualSearchPage />} />
            </Routes>
          </MemoryRouter>
        </StrictMode>
      );

      await waitFor(() => {
        expect(searchSong).toHaveBeenCalledTimes(1);
      });
      expect(searchSong).toHaveBeenCalledWith("tf:3ba619889fb5", undefined);

      await act(async () => {
        resolveSearch(SAMPLE_SEARCH_RESPONSE);
        await Promise.resolve();
      });

      expect(await screen.findByText("01 - Baby.flac")).toBeInTheDocument();
      expect(searchSong).toHaveBeenCalledTimes(1);
    } finally {
      release();
    }
  });

  it("ignores duplicate clicks and form submits while a search is already in flight", async () => {
    let resolveFirst!: (res: SearchResponse) => void;
    let resolveSecond!: (res: SearchResponse) => void;
    const searchSong = vi
      .fn()
      .mockImplementationOnce(
        () =>
          new Promise<SearchResponse>((resolve) => {
            resolveFirst = resolve;
          })
      )
      .mockImplementationOnce(
        () =>
          new Promise<SearchResponse>((resolve) => {
            resolveSecond = resolve;
          })
      );

    const shell = makeDesktopShell(async () => BUILT_IN_LOGGED_IN_STATUS);
    setAdaptersForTest({
      library: makeMockLibrary(),
      desktopShell: shell,
      organizer: fakeOrganizer(),
      syncApi: { searchSong } as unknown as SyncApi,
    });
    const release = await primeEngineSubscription(shell);

    try {
      render(
        <MemoryRouter initialEntries={["/search/tf%3A3ba619889fb5"]}>
          <Routes>
            <Route path="/search/:songId" element={<ManualSearchPage />} />
          </Routes>
        </MemoryRouter>
      );

      await waitFor(() => {
        expect(searchSong).toHaveBeenCalledTimes(1);
      });

      // While searching, pressing Enter in the query input (form submit) or clicking again must not
      // issue a second overlapping search.
      const input = screen.getByPlaceholderText(/Override Soulseek search query/i);
      const form = input.closest("form");
      expect(form).not.toBeNull();
      fireEvent.change(input, { target: { value: "Four Tet Baby FLAC" } });
      fireEvent.submit(form!);
      fireEvent.click(screen.getByRole("button", { name: /Searching Peers/i }));
      expect(searchSong).toHaveBeenCalledTimes(1);

      await act(async () => {
        resolveFirst(SAMPLE_SEARCH_RESPONSE);
        await Promise.resolve();
      });
      expect(await screen.findByText("01 - Baby.flac")).toBeInTheDocument();

      // Once the first search finishes, two rapid submits in the same tick still start only one call.
      fireEvent.change(input, { target: { value: "Four Tet Baby lossless" } });
      fireEvent.submit(form!);
      fireEvent.submit(form!);
      expect(searchSong).toHaveBeenCalledTimes(2);
      expect(searchSong).toHaveBeenLastCalledWith("tf:3ba619889fb5", "Four Tet Baby lossless");

      await act(async () => {
        resolveSecond({
          ...SAMPLE_SEARCH_RESPONSE,
          query: "Four Tet Baby lossless",
        });
        await Promise.resolve();
      });
      expect(await screen.findByRole("button", { name: /Search Soulseek/i })).toBeEnabled();
    } finally {
      release();
    }
  });

  it("ignores in-flight responses after navigating away or switching to another song", async () => {
    let resolveSongA!: (res: SearchResponse) => void;
    let resolveSongB!: (res: SearchResponse) => void;
    const searchSong = vi
      .fn()
      .mockImplementationOnce(
        () =>
          new Promise<SearchResponse>((resolve) => {
            resolveSongA = resolve;
          })
      );

    const shellA = makeDesktopShell(async () => BUILT_IN_LOGGED_IN_STATUS);
    setAdaptersForTest({
      library: makeMockLibrary(),
      desktopShell: shellA,
      organizer: fakeOrganizer(),
      syncApi: { searchSong } as unknown as SyncApi,
    });
    const releaseA = await primeEngineSubscription(shellA);

    const { unmount } = render(
      <MemoryRouter initialEntries={["/search/tf%3Asong-a"]}>
        <Routes>
          <Route path="/search/:songId" element={<ManualSearchPage />} />
          <Route path="/sources" element={<div>Sources Landing</div>} />
        </Routes>
      </MemoryRouter>
    );

    await waitFor(() => {
      expect(searchSong).toHaveBeenCalledTimes(1);
    });

    // Navigate away before Song A settles; its late resolution renders nothing.
    fireEvent.click(screen.getByRole("link", { name: /Back to Source/i }));
    expect(await screen.findByText("Sources Landing")).toBeInTheDocument();

    await act(async () => {
      resolveSongA(SAMPLE_SEARCH_RESPONSE);
      await Promise.resolve();
    });
    expect(screen.getByText("Sources Landing")).toBeInTheDocument();
    unmount();
    releaseA();

    // Now test route change from Song A to Song B on a mounted instance while Song A is in flight.
    let resolveFirstSong!: (res: SearchResponse) => void;
    const songBResult: SearchResponse = {
      song: {
        song_id: "tf:song-b",
        artist: "Burial",
        title: "Archangel",
        status: "new",
        source_type: "textfile",
        search_mode: "track",
      },
      query: "Burial Archangel",
      count: 1,
      results: [
        {
          username: "dub_peer",
          filename: "@@share\\Untrue\\02 - Archangel.flac",
          basename: "02 - Archangel.flac",
          folder: "Untrue",
          directory: "@@share\\Untrue",
          size: 29_000_000,
          size_display: "29.0 MB",
          format: "FLAC",
          bitrate: 980,
          tier: 0,
          tier_label: "FLAC",
          upload_speed: 1_500_000,
          speed_display: "1.5 MB/s",
          has_free_slot: true,
        },
      ],
    };

    const routeSearch = vi
      .fn()
      .mockImplementationOnce(
        () =>
          new Promise<SearchResponse>((resolve) => {
            resolveFirstSong = resolve;
          })
      )
      .mockImplementationOnce(
        () =>
          new Promise<SearchResponse>((resolve) => {
            resolveSongB = resolve;
          })
      );

    const shellB = makeDesktopShell(async () => BUILT_IN_LOGGED_IN_STATUS);
    setAdaptersForTest({
      library: makeMockLibrary(),
      desktopShell: shellB,
      organizer: fakeOrganizer(),
      syncApi: { searchSong: routeSearch } as unknown as SyncApi,
    });
    const releaseB = await primeEngineSubscription(shellB);

    try {
      render(
        <MemoryRouter initialEntries={["/search/tf%3Asong-a"]}>
          <Link to="/search/tf%3Asong-b">Switch To Song B</Link>
          <Routes>
            <Route path="/search/:songId" element={<ManualSearchPage />} />
          </Routes>
        </MemoryRouter>
      );

      await waitFor(() => {
        expect(routeSearch).toHaveBeenCalledWith("tf:song-a", undefined);
      });

      fireEvent.click(screen.getByRole("link", { name: "Switch To Song B" }));
      await waitFor(() => {
        expect(routeSearch).toHaveBeenCalledWith("tf:song-b", undefined);
      });

      // Song A resolves AFTER switching to Song B -> must be ignored and must not show Song A's file.
      await act(async () => {
        resolveFirstSong(SAMPLE_SEARCH_RESPONSE);
        await Promise.resolve();
      });
      expect(screen.queryByText("01 - Baby.flac")).not.toBeInTheDocument();

      await act(async () => {
        resolveSongB(songBResult);
        await Promise.resolve();
      });
      expect(await screen.findByText("02 - Archangel.flac")).toBeInTheDocument();
      expect(screen.queryByText("01 - Baby.flac")).not.toBeInTheDocument();
      expect(screen.queryByText(/already running/i)).not.toBeInTheDocument();
    } finally {
      releaseB();
    }
  });

  it("keeps Song B results when Song B finishes first and Song A settles or errors later", async () => {
    let resolveSongA!: (res: SearchResponse) => void;
    let resolveSongB!: (res: SearchResponse) => void;
    let rejectSongB2!: (err: Error) => void;
    let resolveSongC!: (res: SearchResponse) => void;

    const songBResult: SearchResponse = {
      song: {
        song_id: "tf:song-b",
        artist: "Burial",
        title: "Archangel",
        status: "new",
        source_type: "textfile",
        search_mode: "track",
      },
      query: "Burial Archangel",
      count: 1,
      results: [
        {
          username: "dub_peer",
          filename: "@@share\\Untrue\\02 - Archangel.flac",
          basename: "02 - Archangel.flac",
          folder: "Untrue",
          directory: "@@share\\Untrue",
          size: 29_000_000,
          size_display: "29.0 MB",
          format: "FLAC",
          bitrate: 980,
          tier: 0,
          tier_label: "FLAC",
          upload_speed: 1_500_000,
          speed_display: "1.5 MB/s",
          has_free_slot: true,
        },
      ],
    };
    const songCResult: SearchResponse = {
      song: {
        song_id: "tf:song-c",
        artist: "Portishead",
        title: "Glory Box",
        status: "new",
        source_type: "textfile",
        search_mode: "track",
      },
      query: "Portishead Glory Box",
      count: 1,
      results: [
        {
          username: "trip_peer",
          filename: "@@share\\Dummy\\11 - Glory Box.flac",
          basename: "11 - Glory Box.flac",
          folder: "Dummy",
          directory: "@@share\\Dummy",
          size: 31_000_000,
          size_display: "31.0 MB",
          format: "FLAC",
          bitrate: 1000,
          tier: 0,
          tier_label: "FLAC",
          upload_speed: 1_800_000,
          speed_display: "1.8 MB/s",
          has_free_slot: true,
        },
      ],
    };

    const searchSong = vi
      .fn()
      .mockImplementationOnce(
        () =>
          new Promise<SearchResponse>((resolve) => {
            resolveSongA = resolve;
          })
      )
      .mockImplementationOnce(
        () =>
          new Promise<SearchResponse>((resolve) => {
            resolveSongB = resolve;
          })
      )
      .mockImplementationOnce(
        () =>
          new Promise<SearchResponse>((_resolve, reject) => {
            rejectSongB2 = reject;
          })
      )
      .mockImplementationOnce(
        () =>
          new Promise<SearchResponse>((resolve) => {
            resolveSongC = resolve;
          })
      );

    const shell = makeDesktopShell(async () => BUILT_IN_LOGGED_IN_STATUS);
    setAdaptersForTest({
      library: makeMockLibrary(),
      desktopShell: shell,
      organizer: fakeOrganizer(),
      syncApi: { searchSong } as unknown as SyncApi,
    });
    const release = await primeEngineSubscription(shell);

    try {
      render(
        <StrictMode>
          <MemoryRouter initialEntries={["/search/tf%3Asong-a"]}>
            <Link to="/search/tf%3Asong-b">Go Song B</Link>
            <Link to="/search/tf%3Asong-b2">Go Song B2</Link>
            <Link to="/search/tf%3Asong-c">Go Song C</Link>
            <Routes>
              <Route path="/search/:songId" element={<ManualSearchPage />} />
            </Routes>
          </MemoryRouter>
        </StrictMode>
      );

      await waitFor(() => {
        expect(searchSong).toHaveBeenCalledTimes(1);
        expect(searchSong).toHaveBeenCalledWith("tf:song-a", undefined);
      });

      // Switch to Song B while Song A is still in flight.
      fireEvent.click(screen.getByRole("link", { name: "Go Song B" }));
      await waitFor(() => {
        expect(searchSong).toHaveBeenCalledTimes(2);
        expect(searchSong).toHaveBeenLastCalledWith("tf:song-b", undefined);
      });

      // Song B resolves FIRST; then Song A resolves LATE -> Song B stays shown and Song A is dropped.
      await act(async () => {
        resolveSongB(songBResult);
        await Promise.resolve();
      });
      expect(await screen.findByText("02 - Archangel.flac")).toBeInTheDocument();

      await act(async () => {
        resolveSongA(SAMPLE_SEARCH_RESPONSE);
        await Promise.resolve();
      });
      expect(screen.getByText("02 - Archangel.flac")).toBeInTheDocument();
      expect(screen.queryByText("01 - Baby.flac")).not.toBeInTheDocument();
      expect(screen.queryByText(/already running/i)).not.toBeInTheDocument();

      // Switch to Song B2 then immediately to Song C; Song B2 rejects LATE after Song C finishes.
      fireEvent.click(screen.getByRole("link", { name: "Go Song B2" }));
      await waitFor(() => {
        expect(searchSong).toHaveBeenCalledTimes(3);
      });
      fireEvent.click(screen.getByRole("link", { name: "Go Song C" }));
      await waitFor(() => {
        expect(searchSong).toHaveBeenCalledTimes(4);
      });

      await act(async () => {
        resolveSongC(songCResult);
        await Promise.resolve();
      });
      expect(await screen.findByText("11 - Glory Box.flac")).toBeInTheDocument();

      await act(async () => {
        rejectSongB2(new ApiRequestError(500, "late failure for previous song"));
        await Promise.resolve();
      });
      expect(screen.getByText("11 - Glory Box.flac")).toBeInTheDocument();
      expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    } finally {
      release();
    }
  });

  it("shows a plain rate-limit message on HTTP 429 without unavailable or already-running text", async () => {
    const rateLimitMessage =
      "Soulseek is rate limiting search requests. Wait 5 seconds and try again.";
    const searchSong = vi
      .fn()
      .mockRejectedValueOnce(new ApiRequestError(500, rateLimitMessage))
      .mockRejectedValueOnce(new ApiRequestError(429, "Request failed (429)"));

    const shell = makeDesktopShell(async () => BUILT_IN_LOGGED_IN_STATUS);
    setAdaptersForTest({
      library: makeMockLibrary(),
      desktopShell: shell,
      organizer: fakeOrganizer(),
      syncApi: { searchSong } as unknown as SyncApi,
    });
    const release = await primeEngineSubscription(shell);

    try {
      render(
        <MemoryRouter initialEntries={["/search/tf%3A3ba619889fb5"]}>
          <Routes>
            <Route path="/search/:songId" element={<ManualSearchPage />} />
          </Routes>
        </MemoryRouter>
      );

      // 1. Built-in engine rate-limit message from ManualSearchError::RateLimited.
      const alert = await screen.findByRole("alert");
      expect(alert).toHaveTextContent(/rate limiting/i);
      expect(alert).toHaveTextContent(/Wait 5 seconds/i);
      expect(alert.textContent?.toLowerCase()).not.toContain("unavailable");
      expect(alert.textContent?.toLowerCase()).not.toContain("already running");
      expect(screen.queryByText(/Nothing in the crates/i)).not.toBeInTheDocument();
      expect(buttonNames()).toEqual(["Search Soulseek"]);

      // 2. Generic HTTP 429 ApiRequestError is normalized to a plain message too, never "unavailable" or "already running".
      fireEvent.click(screen.getByRole("button", { name: /Search Soulseek/i }));
      await waitFor(() => {
        expect(screen.getByRole("alert")).toHaveTextContent(/Wait a moment/i);
      });
      const secondAlert = screen.getByRole("alert");
      expect(secondAlert).toHaveTextContent(/rate limiting search requests/i);
      expect(secondAlert.textContent?.toLowerCase()).not.toContain("unavailable");
      expect(secondAlert.textContent?.toLowerCase()).not.toContain("already running");
      expect(secondAlert.textContent).not.toContain("Request failed (429)");
    } finally {
      release();
    }
  });

  it("shows a download rate-limit toast on enqueue HTTP 429 without mentioning a search", async () => {
    const searchSong = vi.fn(async () => SAMPLE_SEARCH_RESPONSE);
    const enqueueSearchResult = vi
      .fn()
      .mockRejectedValueOnce(new ApiRequestError(429, "Request failed (429)"));

    const shell = makeDesktopShell(async () => BUILT_IN_LOGGED_IN_STATUS);
    setAdaptersForTest({
      library: makeMockLibrary(),
      desktopShell: shell,
      organizer: fakeOrganizer(),
      syncApi: { searchSong, enqueueSearchResult } as unknown as SyncApi,
    });
    const release = await primeEngineSubscription(shell);

    try {
      render(
        <MemoryRouter initialEntries={["/search/tf%3A3ba619889fb5"]}>
          <Routes>
            <Route path="/search/:songId" element={<ManualSearchPage />} />
          </Routes>
        </MemoryRouter>
      );

      expect(await screen.findByText("01 - Baby.flac")).toBeInTheDocument();
      const enqueueButtons = screen.getAllByRole("button", { name: /^Enqueue$/i });
      fireEvent.click(enqueueButtons[0]!);

      await waitFor(() => {
        expect(useToastStore.getState().toasts.length).toBeGreaterThan(0);
      });
      const toastMsg = useToastStore.getState().toasts[0]!.message;
      expect(toastMsg.toLowerCase()).toContain("rate limiting download requests");
      expect(toastMsg.toLowerCase()).not.toContain("search");
      expect(toastMsg.toLowerCase()).not.toContain("already running");
      expect(toastMsg.toLowerCase()).not.toContain("unavailable");
    } finally {
      release();
    }
  });
});
