import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter, Route, Routes, useLocation } from "react-router-dom";
import type { ReactElement } from "react";
import {
  ApiRequestError,
  setAdaptersForTest,
  TauriLibraryAdapter,
  type AppAdapters,
  type DesktopShell,
  type EngineStatus,
  type LibraryAdapter,
  type LibraryEvent,
  type LibraryOrganizer,
  type SyncApi,
} from "../adapters";
import type { TauriInvokeFn } from "../adapters/runtime";
import { FinderPane } from "../components/FinderPane";
import { useKeyboardShortcuts } from "../hooks/useKeyboardShortcuts";
import { useFinderStore } from "../stores/finderStore";
import { useLibraryStore } from "../stores/libraryStore";
import { usePlayerStore } from "../stores/playerStore";
import { useTagStore } from "../stores/tagStore";
import { useToastStore } from "../stores/toastStore";
import { useTrackSortStore } from "../stores/trackSortStore";
import { DISABLED_ENGINE_STATUS } from "../types/engine";
import { fakeOrganizer } from "../test/fakeOrganizer";
import { fakeProviderShell } from "../test/fakeProviderShell";
import { createFakeSyncEvents } from "../test/fakeSyncEvents";
import type { ChangeReason, CustomTag, FolderNode, Track } from "../types/library";
import { DownloadsPage } from "./DownloadsPage";
import { ListenPage } from "./ListenPage";
import { ManualSearchPage } from "./ManualSearchPage";
import { PlaylistDetailPage } from "./PlaylistDetailPage";
import { SettingsPage } from "./SettingsPage";
import { SourceDetailPage } from "./SourceDetailPage";
import { SourcesPage } from "./SourcesPage";
import { PLAYLIST_ORDER } from "../utils/trackFilters";

const ENGINE_ON: EngineStatus = {
  builtInEngine: true,
  slskd: { state: "stopped" },
  currentRun: null,
  paused: false,
  errors: [],
};

/** A desktop shell whose built-in engine is on, so the sync pages load their data. */
function makeDesktopShell(overrides: Partial<DesktopShell> = {}): DesktopShell {
  return {
    pickFolder: vi.fn(async () => null),
    revealInFinder: vi.fn(async () => {}),
    getLibraryRootConfig: vi.fn(async () => ({
      destRoot: "/Users/test/Music/SoulSync",
      shareRoot: null,
      destAvailable: true,
    })),
    setLibraryRoot: vi.fn(async () => {}),
    setShareRoot: vi.fn(async () => {}),
    getEngineStatus: vi.fn(async () => ENGINE_ON),
    subscribeEngineStatus: vi.fn(() => () => {}),
    getEngineSettings: vi.fn(async () => ({ builtInEngine: true })),
    setBuiltInEngine: vi.fn(async () => ENGINE_ON),
    getSoulseekAccountStatus: vi.fn(async () => ({ username: null, passwordConfigured: false })),
    setSoulseekCredentials: vi.fn(async () => ENGINE_ON),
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
    ...overrides,
  };
}

function makeAdapters(overrides: {
  syncApi?: Partial<SyncApi>;
  library?: Partial<LibraryAdapter>;
  desktopShell?: DesktopShell;
  organizer?: LibraryOrganizer;
}): AppAdapters {
  const library = {
    kind: "tauri" as const,
    listRoots: vi.fn(async () => []),
    listPlaylists: vi.fn(async () => []),
    getPlaylist: vi.fn(async () => ({
      playlist: {
        id: "0123456789abcdef",
        root_key: "dest",
        name: "100% Pure Crate",
        rel_path: "100% Pure Crate",
        track_count: 0,
        total_duration_secs: 0,
        total_size_bytes: 0,
        lossless_count: 0,
        lossless_pct: 0,
        updated_at: null,
        artwork_track_ids: [],
      },
      tracks: [],
    })),
    getTrack: vi.fn(async () => null),
    searchTracks: vi.fn(async () => []),
    rescan: vi.fn(async () => ({ playlists: 0, tracks: 0 })),
    getStreamUrl: vi.fn(async () => ""),
    getArtworkUrl: vi.fn(async () => null),
    getWaveform: vi.fn(async () => ({ status: "unavailable" as const })),
    ...overrides.library,
  } as LibraryAdapter;

  const syncApi = {
    listSources: vi.fn(async () => []),
    getSourceSongs: vi.fn(async () => ({
      songs: [],
      metrics: { total: 0, delivered: 0, pending: 0, failed: 0 },
      statuses: ["delivered", "new"],
      page: 1,
      per_page: 50,
      total: 0,
      total_pages: 1,
    })),
    searchSong: vi.fn(async () => ({ results: [], count: 0 })),
    enqueueSearchResult: vi.fn(async () => ({ ok: true })),
    browsePeerFolder: vi.fn(async () => ({ files: [], count: 0 })),
    enqueuePeerFolder: vi.fn(async () => ({ ok: true, count: 0 })),
    getDownloads: vi.fn(async () => ({
      configured: true,
      slskd_connected: true,
      downloads: [],
      counts: { downloading: 0, queued: 0, completed: 0, failed: 0, stuck: 0 },
      db_stuck: [],
    })),
    getSettings: vi.fn(async () => ({
      scheduled_time: "02:00",
      staging_dir: "/downloads",
      final_dir: "/Users/test/Music/SoulSync",
      share_dir: "/Users/test/Music",
    })),
    updateSettings: vi.fn(async () => ({
      ok: true,
      restart_required: false,
      message: "Settings saved",
    })),
    ...overrides.syncApi,
  } as unknown as SyncApi;

  return {
    library,
    syncApi,
    desktopShell: overrides.desktopShell ?? makeDesktopShell(),
    organizer: overrides.organizer ?? fakeOrganizer(),
  };
}

/**
 * Organizer whose `emit` delivers a library event to every subscriber. Its tag catalog
 * starts as `initialTags`, its tracks as `initialTracks`, and both keep the changes the
 * page makes.
 */
function makeFakeOrganizer(initialTags: CustomTag[] = [], initialTracks: Track[] = []) {
  const listeners = new Set<(event: LibraryEvent) => void>();
  let tags = initialTags.map((tag) => ({ ...tag }));
  let tracks = initialTracks.map((track) => ({ ...track }));
  let nextTagId = 100;
  const organizer: LibraryOrganizer = {
    listTracks: vi.fn(async () => tracks.map((track) => ({ ...track }))),
    getFolderTree: vi.fn(async () => []),
    listTags: vi.fn(async () =>
      tags.map((tag) => ({ ...tag })).sort((a, b) => a.name.localeCompare(b.name))
    ),
    createTag: vi.fn(async (name: string, colour?: string) => {
      const tag = { id: nextTagId++, name: name.trim(), colour: colour ?? "#F87171", track_count: 0 };
      tags.push(tag);
      return { ...tag };
    }),
    renameTag: vi.fn(async (tagId: number, name: string) => {
      tags = tags.map((tag) => (tag.id === tagId ? { ...tag, name: name.trim() } : tag));
      const renamed = tags.find((tag) => tag.id === tagId);
      if (!renamed) throw new Error("Custom tag not found");
      return { ...renamed };
    }),
    recolourTag: vi.fn(async (tagId: number, colour: string) => {
      tags = tags.map((tag) => (tag.id === tagId ? { ...tag, colour } : tag));
      const recoloured = tags.find((tag) => tag.id === tagId);
      if (!recoloured) throw new Error("Custom tag not found");
      return { ...recoloured };
    }),
    deleteTag: vi.fn(async (tagId: number) => {
      tags = tags.filter((tag) => tag.id !== tagId);
    }),
    setTrackTags: vi.fn(async (trackIds: string[], change: { add: number[]; remove: number[] }) => {
      const fresh: Track[] = [];
      tracks = tracks.map((track) => {
        if (!trackIds.includes(track.id)) return track;
        const before = new Set(track.tag_ids);
        const after = new Set(
          [...before, ...change.add].filter((id) => !change.remove.includes(id))
        );
        tags = tags.map((tag) => ({
          ...tag,
          track_count: tag.track_count + Number(after.has(tag.id)) - Number(before.has(tag.id)),
        }));
        const next = { ...track, tag_ids: [...after].sort((a, b) => a - b) };
        fresh.push(next);
        return next;
      });
      return fresh.map((track) => ({ ...track }));
    }),
    createFolder: vi.fn(),
    renameFolder: vi.fn(),
    getAnalysisProgress: vi.fn(async () => ({ queued: 0, done: 0, failed: 0, active: false })),
    moveTracks: vi.fn(),
    deleteTrack: vi.fn(async () => {}),
    subscribe: vi.fn((listener: (event: LibraryEvent) => void) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    }),
  };
  const emit = (reason: ChangeReason, changed: Track[] = []) => {
    act(() => {
      for (const listener of listeners) {
        listener({ type: "changed", change: { reason, track_ids: [], folder_ids: [], tracks: changed } });
      }
    });
  };
  return { organizer, emit, listenerCount: () => listeners.size };
}

const originalEnsureWaveform = usePlayerStore.getState().ensureWaveform;

beforeEach(() => {
  // usePlayerStore captures the default library adapter at module load time, so unstubbed
  // rows fire real waveform reads and schedule 1.5 to 4 second polling timers across tests.
  usePlayerStore.setState({ ensureWaveform: vi.fn(async () => {}) });
});

afterEach(() => {
  cleanup();
  usePlayerStore.getState().resetWaveforms();
  usePlayerStore.setState({ ensureWaveform: originalEnsureWaveform });
  setAdaptersForTest(null);
  useTagStore.setState({ tags: [], selectedTagIds: [], scope: "view" });
  useLibraryStore.setState({ allTracks: null, roots: [], playlists: [], selectedRootKey: "dest" });
  useToastStore.getState().clear();
  useTrackSortStore.getState().setSort(PLAYLIST_ORDER);
});

function renderPlaylistPage() {
  return render(
    <MemoryRouter initialEntries={["/listen/0123456789abcdef"]}>
      <Routes>
        <Route path="/listen/:playlistId" element={<PlaylistDetailPage />} />
      </Routes>
    </MemoryRouter>
  );
}

function renderListenPage() {
  return render(
    <MemoryRouter initialEntries={["/listen"]}>
      <Routes>
        <Route path="/listen" element={<ListenPage />} />
      </Routes>
    </MemoryRouter>
  );
}

const HOUSE: CustomTag = { id: 1, name: "House", colour: "#60A5FA", track_count: 2 };
const DISCO: CustomTag = { id: 2, name: "Disco", colour: "#F472B6", track_count: 0 };

/** The tag bar pill of a custom tag: its name and its track count. */
function tagPill(name: string) {
  return screen.getByRole("listitem", { name });
}

/** The "Tag filter scope" button group in the tag bar. */
function scopeGroup() {
  return screen.getByRole("group", { name: "Tag filter scope" });
}

/** The "Playlist view mode" button group on the playlist page. */
function viewModeGroup() {
  return screen.getByRole("group", { name: "Playlist view mode" });
}

/** The menu trigger button inside a custom tag's pill. */
function tagOptionsButton(name: string) {
  return within(tagPill(name)).getByRole("button", { name: `Tag options for ${name}` });
}

// Multi-step full-page jsdom tests can still take 2 to 3.5 seconds when concurrent Rust
// builds saturate all CPU cores. A 15 second timeout gives headroom while failing on hangs.
const SLOW_PAGE_TEST_TIMEOUT_MS = 15_000;

describe("Tag bar", () => {
  it(
    "creates a custom tag from the new-tag field on the playlist page",
    async () => {
      const { organizer } = makeFakeOrganizer([HOUSE]);
      setAdaptersForTest(makeAdapters({ organizer }));
      renderPlaylistPage();

      await waitFor(() => expect(tagPill("House")).toHaveTextContent("House2"));
      const field = screen.getByRole("textbox", { name: "New custom tag" });

      fireEvent.change(field, { target: { value: " Disco " } });
      fireEvent.keyDown(field, { key: "Enter" });

      await waitFor(() => {
        expect(tagPill("Disco")).toHaveTextContent("Disco0");
        expect(field).toHaveValue("");
      });
      expect(organizer.createTag).toHaveBeenCalledWith(" Disco ", undefined);

      // A clash keeps the typed name and says why.
      vi.mocked(organizer.createTag).mockRejectedValueOnce(
        new Error('A custom tag named "House" already exists')
      );
      fireEvent.change(field, { target: { value: "house" } });
      fireEvent.keyDown(field, { key: "Enter" });

      await waitFor(() =>
        expect(useToastStore.getState().toasts.map((t) => t.message)).toContain(
          'A custom tag named "House" already exists'
        )
      );
      expect(field).toHaveValue("house");
      expect(screen.getAllByRole("listitem").map((pill) => pill.getAttribute("aria-label"))).toEqual(
        ["Disco", "House"]
      );
    },
    SLOW_PAGE_TEST_TIMEOUT_MS
  );

  it("renames a custom tag inline from its menu on the Listen page", async () => {
    const { organizer } = makeFakeOrganizer([HOUSE, DISCO]);
    setAdaptersForTest(makeAdapters({ organizer }));
    renderListenPage();

    await waitFor(() => expect(tagPill("House")).toBeInTheDocument());
    fireEvent.click(tagOptionsButton("House"));
    fireEvent.click(screen.getByRole("menuitem", { name: "Rename" }));

    // Escape leaves the name as it was.
    let field = screen.getByRole("textbox", { name: "Rename House" });
    expect(field).toHaveValue("House");
    fireEvent.change(field, { target: { value: "Nope" } });
    fireEvent.keyDown(field, { key: "Escape" });
    expect(screen.queryByRole("textbox", { name: "Rename House" })).not.toBeInTheDocument();
    expect(organizer.renameTag).not.toHaveBeenCalled();

    fireEvent.click(tagOptionsButton("House"));
    fireEvent.click(screen.getByRole("menuitem", { name: "Rename" }));
    field = screen.getByRole("textbox", { name: "Rename House" });
    fireEvent.change(field, { target: { value: "Deep House" } });
    fireEvent.keyDown(field, { key: "Enter" });

    await waitFor(() => expect(tagPill("Deep House")).toHaveTextContent("Deep House2"));
    expect(organizer.renameTag).toHaveBeenCalledWith(1, "Deep House");
    expect(screen.queryByRole("listitem", { name: "House" })).not.toBeInTheDocument();
    expect(screen.queryByRole("textbox", { name: "Rename House" })).not.toBeInTheDocument();
  });

  it("changes a custom tag's colour from its menu", async () => {
    const { organizer } = makeFakeOrganizer([HOUSE, DISCO]);
    setAdaptersForTest(makeAdapters({ organizer }));
    renderListenPage();

    await waitFor(() => expect(tagPill("House")).toBeInTheDocument());
    fireEvent.click(tagOptionsButton("House"));
    const menu = screen.getByRole("menu", { name: "House options" });
    const swatches = within(menu).getAllByRole("menuitemradio");
    expect(swatches).toHaveLength(8);
    expect(within(menu).getByRole("menuitemradio", { name: "Blue" })).toHaveAttribute(
      "aria-checked",
      "true"
    );

    fireEvent.click(within(menu).getByRole("menuitemradio", { name: "Green" }));

    await waitFor(() =>
      expect(useTagStore.getState().tags.find((tag) => tag.id === 1)?.colour).toBe("#4ADE80")
    );
    expect(organizer.recolourTag).toHaveBeenCalledWith(1, "#4ADE80");
    expect(screen.queryByRole("menu")).not.toBeInTheDocument();
  });

  it("deletes a custom tag only after the owner confirms", async () => {
    const { organizer } = makeFakeOrganizer([HOUSE, DISCO]);
    setAdaptersForTest(makeAdapters({ organizer }));
    renderPlaylistPage();

    await waitFor(() => expect(tagPill("House")).toBeInTheDocument());
    fireEvent.click(tagOptionsButton("House"));
    fireEvent.click(screen.getByRole("menuitem", { name: "Delete" }));

    let dialog = screen.getByRole("dialog");
    expect(dialog).toHaveTextContent('Delete "House"?');
    expect(dialog).toHaveTextContent("2 tracks");
    fireEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    expect(organizer.deleteTag).not.toHaveBeenCalled();
    expect(tagPill("House")).toBeInTheDocument();

    fireEvent.click(tagOptionsButton("House"));
    fireEvent.click(screen.getByRole("menuitem", { name: "Delete" }));
    dialog = screen.getByRole("dialog");
    fireEvent.click(within(dialog).getByRole("button", { name: "Delete tag" }));

    await waitFor(() => {
      expect(screen.queryByRole("listitem", { name: "House" })).not.toBeInTheDocument();
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    });
    expect(organizer.deleteTag).toHaveBeenCalledWith(1);
    expect(tagPill("Disco")).toBeInTheDocument();
  });

  it("keeps Space and S as text while typing in tag bar fields", async () => {
    const togglePlayPause = vi.fn(async () => {});
    const toggleShuffle = vi.fn();
    const original = usePlayerStore.getState();
    usePlayerStore.setState({ togglePlayPause, toggleShuffle });
    function PageWithShortcuts() {
      useKeyboardShortcuts(() => {});
      return <PlaylistDetailPage />;
    }
    const { organizer } = makeFakeOrganizer([HOUSE]);
    setAdaptersForTest(makeAdapters({ organizer }));

    try {
      render(
        <MemoryRouter initialEntries={["/listen/0123456789abcdef"]}>
          <Routes>
            <Route path="/listen/:playlistId" element={<PageWithShortcuts />} />
          </Routes>
        </MemoryRouter>
      );
      await waitFor(() => expect(tagPill("House")).toBeInTheDocument());

      const newTagField = screen.getByRole("textbox", { name: "New custom tag" });
      fireEvent.keyDown(newTagField, { code: "Space", key: " " });
      fireEvent.keyDown(newTagField, { code: "KeyS", key: "s" });

      fireEvent.click(tagOptionsButton("House"));
      fireEvent.click(screen.getByRole("menuitem", { name: "Rename" }));
      const renameField = screen.getByRole("textbox", { name: "Rename House" });
      fireEvent.keyDown(renameField, { code: "Space", key: " " });
      fireEvent.keyDown(renameField, { code: "KeyS", key: "s" });

      expect(togglePlayPause).not.toHaveBeenCalled();
      expect(toggleShuffle).not.toHaveBeenCalled();

      // The same keys outside a field still reach the player.
      fireEvent.keyDown(document.body, { code: "Space", key: " " });
      fireEvent.keyDown(document.body, { code: "KeyS", key: "s" });
      expect(togglePlayPause).toHaveBeenCalledTimes(1);
      expect(toggleShuffle).toHaveBeenCalledTimes(1);
    } finally {
      cleanup();
      usePlayerStore.setState({
        togglePlayPause: original.togglePlayPause,
        toggleShuffle: original.toggleShuffle,
      });
    }
  });
});

function pageTrack(id: string, title: string, tagIds: number[]): Track {
  return {
    id,
    root_key: "dest",
    playlist_id: "0123456789abcdef",
    rel_path: `100% Pure Crate/${title}.wav`,
    filename: `${title}.wav`,
    title,
    artist: "Harvey Bali",
    album: "",
    track_number: null,
    duration_secs: 300,
    size_bytes: 50_000_000,
    format: "WAV",
    mime_type: "audio/wav",
    bitrate: null,
    sample_rate: 44_100,
    bit_depth: 16,
    has_artwork: false,
    lossless: true,
    key: null,
    bpm: null,
    analysis: "queued",
    tag_ids: tagIds,
  };
}

describe("Applying custom tags", () => {
  const streetPlayer = pageTrack("1111111111111111", "Street Player", [HOUSE.id]);
  const onoWaterfall = pageTrack("2222222222222222", "Ono Waterfall", []);
  const rootCut = pageTrack("3333333333333333", "Root Cut", []);

  /** The stream row of the track titled `title`. */
  function streamRow(title: string): HTMLElement {
    return screen.getByText(title, { selector: "button" }).closest(".rounded-xl") as HTMLElement;
  }

  it(
    "adds and removes a custom tag across a mixed selection with the tag picker",
    async () => {
      const playlistTracks = [streetPlayer, onoWaterfall, rootCut];
      const { organizer, emit } = makeFakeOrganizer(
        [{ ...HOUSE, track_count: 1 }, DISCO],
        playlistTracks
      );
      const getPlaylist = vi.fn(async () => ({
        playlist: {
          id: "0123456789abcdef",
          root_key: "dest",
          name: "100% Pure Crate",
          rel_path: "100% Pure Crate",
          track_count: 3,
          total_duration_secs: 900,
          total_size_bytes: 150_000_000,
          lossless_count: 3,
          lossless_pct: 100,
          updated_at: null,
          artwork_track_ids: [],
        },
        tracks: playlistTracks,
      }));
      setAdaptersForTest(makeAdapters({ organizer, library: { getPlaylist } }));
      renderPlaylistPage();

      const streetPlayerBtn = await screen.findByRole("button", { name: "Street Player" });
      await waitFor(() => expect(tagPill("House")).toHaveTextContent("House1"));
      expect(within(streamRow("Street Player")).getByText("House")).toBeInTheDocument();
      expect(screen.queryByRole("toolbar", { name: "Selected tracks" })).not.toBeInTheDocument();

      fireEvent.click(streetPlayerBtn, { metaKey: true });
      fireEvent.click(screen.getByText("Ono Waterfall", { selector: "button" }), { metaKey: true });
      const bar = screen.getByRole("toolbar", { name: "Selected tracks" });
      expect(bar).toHaveTextContent("2 selected");
      fireEvent.click(within(bar).getByRole("button", { name: "Tag" }));

      const picker = screen.getByRole("dialog", { name: "Custom tags of the selected tracks" });
      const house = within(picker).getByRole("checkbox", { name: "House" });
      const disco = within(picker).getByRole("checkbox", { name: "Disco" });
      expect(house).toBePartiallyChecked();
      expect(disco).not.toBeChecked();
      expect(disco).not.toBePartiallyChecked();

      // Some of the selection has House, so a click gives it to all of them.
      fireEvent.click(house);
      await waitFor(() => expect(house).toBeChecked());
      expect(organizer.setTrackTags).toHaveBeenLastCalledWith([streetPlayer.id, onoWaterfall.id], {
        add: [HOUSE.id],
        remove: [],
      });
      expect(within(streamRow("Ono Waterfall")).getByText("House")).toBeInTheDocument();
      await waitFor(() => expect(tagPill("House")).toHaveTextContent("House2"));

      // All of the selection has House, so a click removes it from all of them.
      fireEvent.click(house);
      await waitFor(() => expect(house).not.toBeChecked());
      expect(house).not.toBePartiallyChecked();
      expect(organizer.setTrackTags).toHaveBeenLastCalledWith([streetPlayer.id, onoWaterfall.id], {
        add: [],
        remove: [HOUSE.id],
      });
      expect(within(streamRow("Street Player")).queryByText("House")).not.toBeInTheDocument();
      await waitFor(() => expect(tagPill("House")).toHaveTextContent("House0"));

      fireEvent.click(disco);
      await waitFor(() => expect(disco).toBeChecked());
      expect(within(streamRow("Street Player")).getByText("Disco")).toBeInTheDocument();
      expect(within(streamRow("Ono Waterfall")).getByText("Disco")).toBeInTheDocument();
      expect(within(streamRow("Root Cut")).queryByText("Disco")).not.toBeInTheDocument();
      await waitFor(() => expect(tagPill("Disco")).toHaveTextContent("Disco2"));

      fireEvent.click(within(bar).getByRole("button", { name: "Clear" }));
      expect(screen.queryByRole("toolbar", { name: "Selected tracks" })).not.toBeInTheDocument();
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument();

      // A custom tag change from elsewhere patches the row without a refetch.
      emit("tags", [{ ...rootCut, tag_ids: [DISCO.id] }]);
      expect(within(streamRow("Root Cut")).getByText("Disco")).toBeInTheDocument();
      expect(getPlaylist).toHaveBeenCalledTimes(1);
    },
    SLOW_PAGE_TEST_TIMEOUT_MS
  );
});

describe("Tag filter", () => {
  const streetPlayer = pageTrack("1111111111111111", "Street Player", [HOUSE.id]);
  const onoWaterfall = { ...pageTrack("2222222222222222", "Ono Waterfall", [DISCO.id]), format: "MP3" };
  const rootCut = pageTrack("3333333333333333", "Root Cut", []);
  const deepCut = { ...pageTrack("4444444444444444", "Deep Cut", [HOUSE.id]), format: "MP3" };
  const crateTracks = [streetPlayer, onoWaterfall, rootCut, deepCut];

  /** `getPlaylist` answering with the open playlist "100% Pure Crate" holding `tracks`. */
  function playlistOf(tracks: Track[]) {
    return vi.fn(async () => ({
      playlist: {
        id: "0123456789abcdef",
        root_key: "dest",
        name: "100% Pure Crate",
        rel_path: "100% Pure Crate",
        track_count: tracks.length,
        total_duration_secs: 300 * tracks.length,
        total_size_bytes: 50_000_000 * tracks.length,
        lossless_count: tracks.length,
        lossless_pct: 100,
        updated_at: null,
        artwork_track_ids: [],
      },
      tracks,
    }));
  }

  /** Titles of the stream rows on screen, top to bottom. */
  function shownTitles(): string[] {
    return screen
      .queryAllByText(/^(Street Player|Ono Waterfall|Root Cut|Deep Cut|Night Drive)$/, {
        selector: "button",
      })
      .map((button) => button.textContent ?? "");
  }

  /** The button of a tag bar pill that selects or clears its custom tag in the tag filter. */
  function tagToggle(name: string): HTMLElement {
    return within(tagPill(name)).getByRole("button", { name: new RegExp(`^${name}`) });
  }

  it(
    "filters the open playlist by any selected custom tag, then by text, format and sort",
    async () => {
      const { organizer } = makeFakeOrganizer([HOUSE, DISCO], crateTracks);
      setAdaptersForTest(makeAdapters({ organizer, library: { getPlaylist: playlistOf(crateTracks) } }));
      renderPlaylistPage();

      await screen.findByText("Street Player", { selector: "button" });
      await waitFor(() => expect(tagPill("House")).toBeInTheDocument());
      expect(shownTitles()).toEqual(["Street Player", "Ono Waterfall", "Root Cut", "Deep Cut"]);
      const scope = scopeGroup();
      expect(within(scope).getByRole("button", { name: "This view", pressed: true })).toBeInTheDocument();
      expect(within(scope).getByRole("button", { name: "Library", pressed: false })).toBeInTheDocument();

      fireEvent.click(tagToggle("House"));
      expect(tagToggle("House")).toHaveAttribute("aria-pressed", "true");
      expect(shownTitles()).toEqual(["Street Player", "Deep Cut"]);
      // Format counts describe the tag filter results, not the whole playlist.
      expect(screen.getByText("MP3 (1)", { selector: "button" })).toBeInTheDocument();

      fireEvent.click(tagToggle("Disco"));
      expect(shownTitles()).toEqual(["Street Player", "Ono Waterfall", "Deep Cut"]);
      expect(organizer.listTracks).not.toHaveBeenCalled();
      expect(screen.queryByRole("heading", { name: "Tagged across library" })).not.toBeInTheDocument();

      // The table view's column names sort, and stream view keeps the chosen sort.
      expect(screen.queryByRole("combobox", { name: "Sort tracks" })).not.toBeInTheDocument();
      const viewMode = viewModeGroup();
      fireEvent.click(within(viewMode).getByRole("button", { name: "Table" }));
      fireEvent.click(within(screen.getByRole("table")).getByRole("button", { name: "Title" }));
      fireEvent.click(within(viewMode).getByRole("button", { name: "Stream" }));
      expect(shownTitles()).toEqual(["Deep Cut", "Ono Waterfall", "Street Player"]);
      fireEvent.click(screen.getByText("MP3 (2)", { selector: "button" }));
      expect(shownTitles()).toEqual(["Deep Cut", "Ono Waterfall"]);
      fireEvent.change(screen.getByPlaceholderText("Filter tracks in crate..."), {
        target: { value: "ono" },
      });
      expect(shownTitles()).toEqual(["Ono Waterfall"]);

      // A second click clears a custom tag from the tag filter.
      fireEvent.click(tagToggle("Disco"));
      expect(tagToggle("Disco")).toHaveAttribute("aria-pressed", "false");
      expect(shownTitles()).toEqual([]);
      expect(screen.getByText("No tracks match these filters")).toBeInTheDocument();
    },
    SLOW_PAGE_TEST_TIMEOUT_MS
  );

  it(
    "lists matches from every playlist under a heading when the scope is Library",
    async () => {
      const nightDrive: Track = {
        ...pageTrack("5555555555555555", "Night Drive", [HOUSE.id]),
        root_key: "share",
        playlist_id: "fedcba9876543210",
        playlist_name: "Late Set",
      };
      const { organizer } = makeFakeOrganizer([HOUSE, DISCO], [...crateTracks, nightDrive]);
      setAdaptersForTest(makeAdapters({ organizer, library: { getPlaylist: playlistOf(crateTracks) } }));
      renderPlaylistPage();

      await screen.findByText("Street Player", { selector: "button" });
      await waitFor(() => expect(tagPill("House")).toBeInTheDocument());

      // Library scope with no custom tag selected keeps the open playlist.
      const scope = scopeGroup();
      fireEvent.click(within(scope).getByRole("button", { name: "Library" }));
      expect(within(scope).getByRole("button", { name: "Library", pressed: true })).toBeInTheDocument();
      expect(shownTitles()).toEqual(["Street Player", "Ono Waterfall", "Root Cut", "Deep Cut"]);
      expect(organizer.listTracks).not.toHaveBeenCalled();

      fireEvent.click(tagToggle("House"));
      expect(await screen.findByRole("heading", { name: "Tagged across library" })).toBeInTheDocument();
      await waitFor(() => expect(shownTitles()).toEqual(["Street Player", "Deep Cut", "Night Drive"]));
      expect(organizer.listTracks).toHaveBeenCalledWith();

      const textFilter = screen.getByPlaceholderText("Filter tracks in crate...");
      fireEvent.change(textFilter, { target: { value: "night" } });
      expect(shownTitles()).toEqual(["Night Drive"]);
      fireEvent.change(textFilter, { target: { value: "" } });

      fireEvent.click(within(scope).getByRole("button", { name: "This view" }));
      expect(screen.queryByRole("heading", { name: "Tagged across library" })).not.toBeInTheDocument();
      expect(shownTitles()).toEqual(["Street Player", "Deep Cut"]);

      // The library's track list stays loaded until a structural change.
      fireEvent.click(within(scope).getByRole("button", { name: "Library" }));
      expect(shownTitles()).toEqual(["Street Player", "Deep Cut", "Night Drive"]);
      expect(organizer.listTracks).toHaveBeenCalledTimes(1);
    },
    SLOW_PAGE_TEST_TIMEOUT_MS
  );

  it(
    "replaces the Listen page's playlist grid with matches from the selected root or both roots",
    async () => {
      const nightDrive: Track = {
        ...pageTrack("5555555555555555", "Night Drive", [HOUSE.id]),
        root_key: "share",
        playlist_id: "fedcba9876543210",
        playlist_name: "Late Set",
      };
      const { organizer } = makeFakeOrganizer([HOUSE, DISCO], [...crateTracks, nightDrive]);
      const crate = (await playlistOf(crateTracks)()).playlist;
      setAdaptersForTest(makeAdapters({ organizer, library: { listPlaylists: vi.fn(async () => [crate]) } }));
      useLibraryStore.setState({
        roots: [
          { key: "dest", label: "SoulseekSync", available: true },
          { key: "share", label: "MUSIC", available: true },
        ],
        selectedRootKey: "dest",
        playlists: [crate],
      });
      renderListenPage();

      await waitFor(() => expect(tagPill("House")).toBeInTheDocument());
      expect(screen.getByRole("heading", { name: "100% Pure Crate" })).toBeInTheDocument();
      expect(shownTitles()).toEqual([]);

      // "This view" on the Listen page is the selected library root.
      fireEvent.click(tagToggle("House"));
      await waitFor(() => expect(shownTitles()).toEqual(["Street Player", "Deep Cut"]));
      expect(screen.queryByRole("heading", { name: "100% Pure Crate" })).not.toBeInTheDocument();
      expect(organizer.listTracks).toHaveBeenCalledWith();

      fireEvent.click(screen.getByText("MUSIC", { selector: "button" }));
      await waitFor(() => expect(shownTitles()).toEqual(["Night Drive"]));

      fireEvent.click(within(scopeGroup()).getByRole("button", { name: "Library" }));
      expect(screen.getByRole("heading", { name: /Tagged across library/ })).toBeInTheDocument();
      expect(shownTitles()).toEqual(["Street Player", "Deep Cut", "Night Drive"]);

      // Clearing the tag filter brings the playlist grid back.
      fireEvent.click(tagToggle("House"));
      expect(shownTitles()).toEqual([]);
      expect(await screen.findByRole("heading", { name: "100% Pure Crate" })).toBeInTheDocument();
      expect(organizer.listTracks).toHaveBeenCalledTimes(1);
    },
    SLOW_PAGE_TEST_TIMEOUT_MS
  );

  /** Opens the Listen page on the dest root with the crate holding `crateTracks`. */
  async function renderListenPageWith(organizer: LibraryOrganizer) {
    const crate = (await playlistOf(crateTracks)()).playlist;
    setAdaptersForTest(makeAdapters({ organizer, library: { listPlaylists: vi.fn(async () => [crate]) } }));
    useLibraryStore.setState({
      roots: [{ key: "dest", label: "SoulseekSync", available: true }],
      selectedRootKey: "dest",
      playlists: [crate],
    });
    renderListenPage();
    await waitFor(() => expect(tagPill("House")).toBeInTheDocument());
  }

  it("selects and tags rows of the Listen page's tag results", async () => {
    const { organizer } = makeFakeOrganizer([HOUSE, DISCO], crateTracks);
    await renderListenPageWith(organizer);

    fireEvent.click(tagToggle("House"));
    await waitFor(() => expect(shownTitles()).toEqual(["Street Player", "Deep Cut"]));
    fireEvent.click(screen.getByText("Street Player", { selector: "button" }), { metaKey: true });
    fireEvent.click(screen.getByText("Deep Cut", { selector: "button" }), { metaKey: true });
    const bar = screen.getByRole("toolbar", { name: "Selected tracks" });
    expect(bar).toHaveTextContent("2 selected");

    fireEvent.click(within(bar).getByRole("button", { name: "Tag" }));
    const picker = screen.getByRole("dialog", { name: "Custom tags of the selected tracks" });
    const disco = within(picker).getByRole("checkbox", { name: "Disco" });
    fireEvent.click(disco);
    await waitFor(() => expect(disco).toBeChecked());
    expect(organizer.setTrackTags).toHaveBeenLastCalledWith([streetPlayer.id, deepCut.id], {
      add: [DISCO.id],
      remove: [],
    });
    const deepCutRow = screen.getByText("Deep Cut", { selector: "button" }).closest(".rounded-xl");
    expect(within(deepCutRow as HTMLElement).getByText("Disco")).toBeInTheDocument();

    fireEvent.click(within(bar).getByRole("button", { name: "Clear" }));
    expect(screen.queryByRole("toolbar", { name: "Selected tracks" })).not.toBeInTheDocument();
  });

  it("narrows the Listen page's tag results by text, format and sort", async () => {
    const { organizer } = makeFakeOrganizer([HOUSE, DISCO], crateTracks);
    await renderListenPageWith(organizer);

    fireEvent.click(tagToggle("House"));
    fireEvent.click(tagToggle("Disco"));
    await waitFor(() =>
      expect(shownTitles()).toEqual(["Street Player", "Ono Waterfall", "Deep Cut"])
    );

    // The tag results follow the track sort chosen in a playlist's table view.
    expect(screen.queryByRole("combobox", { name: "Sort tracks" })).not.toBeInTheDocument();
    act(() => useTrackSortStore.getState().setSort({ column: "title", direction: "asc" }));
    expect(shownTitles()).toEqual(["Deep Cut", "Ono Waterfall", "Street Player"]);
    // Format counts describe the tag filter results.
    fireEvent.click(screen.getByText("MP3 (2)", { selector: "button" }));
    expect(shownTitles()).toEqual(["Deep Cut", "Ono Waterfall"]);
    fireEvent.change(screen.getByPlaceholderText("Filter tagged tracks..."), {
      target: { value: "ono" },
    });
    expect(shownTitles()).toEqual(["Ono Waterfall"]);
    expect(screen.queryByRole("heading", { name: /Matching Tracks/ })).not.toBeInTheDocument();

    fireEvent.change(screen.getByPlaceholderText("Filter tagged tracks..."), {
      target: { value: "zzz" },
    });
    expect(shownTitles()).toEqual([]);
    expect(screen.getByText("No tracks match these filters")).toBeInTheDocument();
  });

  it(
    "drops a deleted custom tag from the tag filter",
    async () => {
      const { organizer } = makeFakeOrganizer([HOUSE, DISCO], crateTracks);
      setAdaptersForTest(makeAdapters({ organizer, library: { getPlaylist: playlistOf(crateTracks) } }));
      renderPlaylistPage();

      await screen.findByText("Street Player", { selector: "button" });
      await waitFor(() => expect(tagPill("House")).toBeInTheDocument());
      fireEvent.click(tagToggle("House"));
      fireEvent.click(tagToggle("Disco"));
      expect(shownTitles()).toEqual(["Street Player", "Ono Waterfall", "Deep Cut"]);

      fireEvent.click(tagOptionsButton("Disco"));
      fireEvent.click(screen.getByRole("menuitem", { name: "Delete" }));
      fireEvent.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Delete tag" }));

      await waitFor(() => {
        expect(screen.queryByRole("listitem", { name: "Disco" })).not.toBeInTheDocument();
        expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
      });
      expect(shownTitles()).toEqual(["Street Player", "Deep Cut"]);

      fireEvent.click(tagOptionsButton("House"));
      fireEvent.click(screen.getByRole("menuitem", { name: "Delete" }));
      fireEvent.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Delete tag" }));

      await waitFor(() => {
        expect(screen.queryByRole("listitem", { name: "House" })).not.toBeInTheDocument();
        expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
      });
      expect(shownTitles()).toEqual(["Street Player", "Ono Waterfall", "Root Cut", "Deep Cut"]);
    },
    SLOW_PAGE_TEST_TIMEOUT_MS
  );
});

describe("Moving tracks", () => {
  const streetPlayer = pageTrack("1111111111111111", "Street Player", []);
  const onoWaterfall = pageTrack("2222222222222222", "Ono Waterfall", []);
  const rootCut = pageTrack("3333333333333333", "Root Cut", []);
  const peak: FolderNode = {
    id: "4444444444444444",
    root_key: "dest",
    parent_id: null,
    name: "Peak",
    rel_path: "Peak",
    track_count: 0,
    total_track_count: 0,
    is_root: true,
  };

  /** A DataTransfer stand-in: jsdom has none. One stub is shared by every event of a drag. */
  function dataTransferStub(): DataTransfer {
    const data = new Map<string, string>();
    return {
      get types() {
        return [...data.keys()];
      },
      setData: (type: string, value: string) => void data.set(type, value),
      getData: (type: string) => data.get(type) ?? "",
      dropEffect: "none",
      effectAllowed: "all",
    } as unknown as DataTransfer;
  }

  afterEach(() => {
    cleanup();
    useFinderStore.setState({ tree: [], expandedIds: new Set(), paneOpen: false, loaded: false });
  });

  it("drops the selected tracks of the playlist page on a Finder pane folder and refetches", async () => {
    const playlistTracks = [streetPlayer, onoWaterfall, rootCut];
    const { organizer, emit } = makeFakeOrganizer([], playlistTracks);
    organizer.getFolderTree = vi.fn(async () => [peak]);
    organizer.moveTracks = vi.fn(async (trackIds: string[]) => ({
      moved: trackIds.map((id) => ({ old_id: id, new_id: `${id.slice(0, 15)}f` })),
      failed: [],
    }));
    const getPlaylist = vi.fn(async () => ({
      playlist: {
        id: "0123456789abcdef",
        root_key: "dest",
        name: "100% Pure Crate",
        rel_path: "100% Pure Crate",
        track_count: 3,
        total_duration_secs: 900,
        total_size_bytes: 150_000_000,
        lossless_count: 3,
        lossless_pct: 100,
        updated_at: null,
        artwork_track_ids: [],
      },
      tracks: playlistTracks,
    }));
    setAdaptersForTest(makeAdapters({ organizer, library: { getPlaylist } }));
    useFinderStore.setState({ paneOpen: true });
    render(
      <MemoryRouter initialEntries={["/listen/0123456789abcdef"]}>
        <Routes>
          <Route path="/listen/:playlistId" element={<PlaylistDetailPage />} />
        </Routes>
        <FinderPane />
      </MemoryRouter>
    );

    const streetPlayerBtn = await screen.findByText("Street Player", { selector: "button" });
    const rootCutBtn = screen.getByText("Root Cut", { selector: "button" });
    fireEvent.click(streetPlayerBtn, { metaKey: true });
    fireEvent.click(rootCutBtn, { metaKey: true });
    expect(screen.getByRole("toolbar", { name: "Selected tracks" })).toHaveTextContent(
      "2 selected"
    );
    const pane = await screen.findByRole("complementary", { name: "Finder pane" });
    const folderRow = (await within(pane).findByRole("link", { name: /^Peak/ }))
      .parentElement as HTMLElement;

    const dataTransfer = dataTransferStub();
    fireEvent.dragStart(rootCutBtn, { dataTransfer });
    fireEvent.dragEnter(folderRow, { dataTransfer });
    fireEvent.dragOver(folderRow, { dataTransfer });
    fireEvent.drop(folderRow, { dataTransfer });

    await waitFor(() =>
      expect(organizer.moveTracks).toHaveBeenCalledWith(
        [streetPlayer.id, rootCut.id],
        peak.id
      )
    );
    emit("move");
    await waitFor(() => expect(getPlaylist).toHaveBeenCalledTimes(2));
  });
});

describe("Webapp page hardening", () => {
  it("handles literal % in songId and playlistId without crashing on double decodeURIComponent (CR1-B8) and reveals by playlist.id (CR1-I6)", async () => {
    const searchSong = vi.fn(async () => ({ results: [], count: 0 }));
    const getPlaylist = vi.fn(async () => ({
      playlist: {
        id: "abcdef0123456789",
        root_key: "dest",
        name: "100% Pure",
        rel_path: "100% Pure",
        track_count: 0,
        total_duration_secs: 0,
        total_size_bytes: 0,
        lossless_count: 0,
        lossless_pct: 0,
        updated_at: null,
        artwork_track_ids: [],
      },
      tracks: [],
    }));
    const revealInFinder = vi.fn(async () => {});
    const desktopShell = makeDesktopShell({ revealInFinder });

    setAdaptersForTest(makeAdapters({ syncApi: { searchSong }, library: { getPlaylist }, desktopShell }));

    const encodedSong = encodeURIComponent("tf:100% Pure Love");
    const { unmount } = render(
      <MemoryRouter initialEntries={[`/search/${encodedSong}`]}>
        <Routes>
          <Route path="/search/:songId" element={<ManualSearchPage />} />
        </Routes>
      </MemoryRouter>
    );

    await waitFor(() => {
      expect(searchSong).toHaveBeenCalledWith("tf:100% Pure Love", undefined);
    });
    unmount();

    const encodedPl = encodeURIComponent("pl%100");
    render(
      <MemoryRouter initialEntries={[`/listen/${encodedPl}`]}>
        <Routes>
          <Route path="/listen/:playlistId" element={<PlaylistDetailPage />} />
        </Routes>
      </MemoryRouter>
    );

    await waitFor(() => {
      expect(getPlaylist).toHaveBeenCalledWith("pl%100");
    });

    const revealBtn = await screen.findByRole("button", { name: /Reveal in Finder/i });
    fireEvent.click(revealBtn);
    await waitFor(() => {
      expect(revealInFinder).toHaveBeenCalledWith("abcdef0123456789");
    });
  });

  it("refetches an open playlist page when the library reports a rescan, and not for tag changes", async () => {
    let calls = 0;
    const getPlaylist = vi.fn(async () => {
      calls += 1;
      return {
        playlist: {
          id: "abcdef0123456789",
          root_key: "dest",
          name: "Harvey Bali",
          rel_path: "Harvey Bali",
          track_count: calls,
          total_duration_secs: 0,
          total_size_bytes: 0,
          lossless_count: 0,
          lossless_pct: 0,
          updated_at: null,
          artwork_track_ids: [],
        },
        tracks: [],
      };
    });
    const { organizer, emit, listenerCount } = makeFakeOrganizer();
    setAdaptersForTest(makeAdapters({ library: { getPlaylist }, organizer }));

    const { unmount } = render(
      <MemoryRouter initialEntries={["/listen/abcdef0123456789"]}>
        <Routes>
          <Route path="/listen/:playlistId" element={<PlaylistDetailPage />} />
        </Routes>
      </MemoryRouter>
    );
    expect(await screen.findByText("1 tracks")).toBeInTheDocument();

    emit("tags");
    emit("rescan");

    expect(await screen.findByText("2 tracks")).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Harvey Bali" })).toBeInTheDocument();
    expect(getPlaylist).toHaveBeenCalledTimes(2);
    expect(getPlaylist).toHaveBeenLastCalledWith("abcdef0123456789");

    unmount();
    expect(listenerCount()).toBe(0);
  });

  it("follows a renamed folder to its new address when the page refetches", async () => {
    let renamed = false;
    const getPlaylist = vi.fn(async (playlistId: string) => {
      if (playlistId === "aaaaaaaaaaaaaaaa" && renamed) {
        throw new Error("only the alias lookup should answer the old ID once");
      }
      const id = renamed ? "bbbbbbbbbbbbbbbb" : "aaaaaaaaaaaaaaaa";
      const name = renamed ? "Early Hours" : "Warmup";
      return {
        playlist: {
          id,
          root_key: "dest",
          name,
          rel_path: name,
          track_count: 0,
          total_duration_secs: 0,
          total_size_bytes: 0,
          lossless_count: 0,
          lossless_pct: 0,
          updated_at: null,
          artwork_track_ids: [],
        },
        tracks: [],
      };
    });
    const { organizer, emit } = makeFakeOrganizer();
    setAdaptersForTest(makeAdapters({ library: { getPlaylist }, organizer }));
    function Location() {
      return <p data-testid="location">{useLocation().pathname}</p>;
    }

    render(
      <MemoryRouter initialEntries={["/listen/aaaaaaaaaaaaaaaa"]}>
        <Routes>
          <Route path="/listen/:playlistId" element={<PlaylistDetailPage />} />
        </Routes>
        <Location />
      </MemoryRouter>
    );
    expect(await screen.findByRole("heading", { name: "Warmup" })).toBeInTheDocument();

    // The app resolves the old folder ID through its ID alias and returns the new ID.
    getPlaylist.mockImplementationOnce(async () => {
      renamed = true;
      return getPlaylist("bbbbbbbbbbbbbbbb");
    });
    emit("folder");

    expect(await screen.findByRole("heading", { name: "Early Hours" })).toBeInTheDocument();
    await waitFor(() =>
      expect(screen.getByTestId("location")).toHaveTextContent("/listen/bbbbbbbbbbbbbbbb")
    );
    expect(getPlaylist).toHaveBeenLastCalledWith("bbbbbbbbbbbbbbbb");
  });

  it("shows detected values on rows as analysis finishes each track, without refetching the playlist", async () => {
    const track = (id: string, title: string): Track => ({
      id,
      root_key: "dest",
      playlist_id: "abcdef0123456789",
      playlist_name: "Harvey Bali",
      rel_path: `Harvey Bali/${title}.wav`,
      filename: `${title}.wav`,
      title,
      artist: "Alan Dixon",
      album: "",
      track_number: null,
      duration_secs: 300,
      size_bytes: 1_000,
      format: "WAV",
      mime_type: "audio/wav",
      bitrate: null,
      sample_rate: 44_100,
      bit_depth: 16,
      has_artwork: false,
      lossless: true,
      mtime_ns: 1,
      added_at: null,
      key: null,
      bpm: null,
      analysis: "queued",
      tag_ids: [],
    });
    const streetPlayer = track("1111111111111111", "Street Player");
    const getPlaylist = vi.fn(async () => ({
      playlist: {
        id: "abcdef0123456789",
        root_key: "dest",
        name: "Harvey Bali",
        rel_path: "Harvey Bali",
        track_count: 2,
        total_duration_secs: 600,
        total_size_bytes: 2_000,
        lossless_count: 2,
        lossless_pct: 100,
        updated_at: null,
        artwork_track_ids: [],
      },
      tracks: [streetPlayer, track("2222222222222222", "Night Drive")],
    }));
    const { organizer, emit } = makeFakeOrganizer();
    setAdaptersForTest(makeAdapters({ library: { getPlaylist }, organizer }));

    render(
      <MemoryRouter initialEntries={["/listen/abcdef0123456789"]}>
        <Routes>
          <Route path="/listen/:playlistId" element={<PlaylistDetailPage />} />
        </Routes>
      </MemoryRouter>
    );
    await screen.findByRole("button", { name: "Play Street Player" });
    expect(screen.getAllByTitle("Waiting for analysis")).toHaveLength(4);

    emit("analysis", [
      {
        ...streetPlayer,
        key: { camelot: "8A", source: "analysis" },
        bpm: { value: 123.4, source: "analysis" },
        analysis: "done",
      },
    ]);

    const key = await screen.findByTitle("Key 8A detected by analysis");
    expect(key).toHaveTextContent("8A");
    expect(key.className).toContain("outline-dotted");
    expect(screen.getByTitle("123.4 BPM detected by analysis")).toHaveTextContent("123");
    // Night Drive still waits for its key and BPM.
    expect(screen.getAllByTitle("Waiting for analysis")).toHaveLength(2);
    expect(getPlaylist).toHaveBeenCalledTimes(1);
  });

  it("filters peer folder enqueue to audio files with size > 0 (CR1-I10)", async () => {
    const enqueuePeerFolder = vi.fn(async () => ({ ok: true, count: 1 }));
    const browsePeerFolder = vi.fn(async () => ({
      username: "djpeer",
      directory: "Music\\Album",
      count: 3,
      files: [
        { filename: "Music\\Album\\cover.jpg", basename: "cover.jpg", size: 50000, size_display: "50 KB", extension: "jpg" },
        { filename: "Music\\Album\\01.flac", basename: "01.flac", size: 0, size_display: "0 B", extension: "flac" },
        { filename: "Music\\Album\\02.flac", basename: "02.flac", size: 32_000_000, size_display: "32 MB", extension: "flac" },
      ],
    }));
    const searchSong = vi.fn(async () => ({
      count: 1,
      results: [
        {
          username: "djpeer",
          filename: "Music\\Album\\02.flac",
          basename: "02.flac",
          folder: "Album",
          size: 32_000_000,
          size_display: "32 MB",
          format: "FLAC",
          bitrate: 1000,
          tier: 0,
          tier_label: "FLAC",
          upload_speed: 100_000,
          speed_display: "100 KB/s",
          has_free_slot: true,
        },
      ],
    }));

    setAdaptersForTest(
      makeAdapters({ syncApi: { searchSong, browsePeerFolder, enqueuePeerFolder } })
    );

    render(
      <MemoryRouter initialEntries={["/search/yt%3Aabc"]}>
        <Routes>
          <Route path="/search/:songId" element={<ManualSearchPage />} />
        </Routes>
      </MemoryRouter>
    );

    const folderBtn = await screen.findByRole("button", { name: /Folder/i });
    fireEvent.click(folderBtn);

    const downloadFolderBtn = await screen.findByRole("button", {
      name: /Download Entire Album Folder \(1\)/i,
    });
    fireEvent.click(downloadFolderBtn);

    await waitFor(() => {
      expect(enqueuePeerFolder).toHaveBeenCalledWith("yt:abc", {
        username: "djpeer",
        files: [{ filename: "Music\\Album\\02.flac", size: 32_000_000 }],
      });
    });
  });

  it("shows slskd disconnected banner on DownloadsPage and missing filter on SourceDetailPage (CR1-I13)", async () => {
    setAdaptersForTest(
      makeAdapters({
        syncApi: {
          getDownloads: vi.fn(async () => ({
            configured: true,
            slskd_connected: false,
            downloads: [],
            counts: { downloading: 0, queued: 0, completed: 0, failed: 0, stuck: 0 },
            db_stuck: [],
          })),
          getSourceSongs: vi.fn(async () => ({
            songs: [],
            metrics: { total: 1, delivered: 0, pending: 0, failed: 1 },
            statuses: ["delivered", "new"],
            page: 1,
            per_page: 50,
            total: 0,
            total_pages: 1,
          })),
        },
      })
    );

    const { unmount } = render(
      <MemoryRouter>
        <DownloadsPage />
      </MemoryRouter>
    );

    expect(await screen.findByText(/slskd is currently unreachable/i)).toBeInTheDocument();
    unmount();

    render(
      <MemoryRouter initialEntries={["/sources/1"]}>
        <Routes>
          <Route path="/sources/:id" element={<SourceDetailPage />} />
        </Routes>
      </MemoryRouter>
    );

    const select = await screen.findByLabelText(/Filter by status/i);
    const optionValues = Array.from(select.querySelectorAll("option")).map((o) => o.value);
    expect(optionValues).toContain("missing");
  });

  it("loads a playlist page from the library with empty Key and BPM cells", async () => {
    const invoke = vi.fn(async (cmd: string) => {
      if (cmd === "get_playlist") {
        return {
          playlist: { id: "0123456789abcdef", name: "Balearic", rel_path: "Balearic", track_count: 1 },
          tracks: [
            {
              id: "a1b2c3d4e5f60718",
              rel_path: "Balearic/Folamour - Ono Waterfall.flac",
              title: "Ono Waterfall",
              artist: "Folamour",
              format: "FLAC",
              duration_secs: 282,
            },
          ],
        };
      }
      throw new Error(`unexpected command ${cmd}`);
    });
    const adapters = makeAdapters({});
    setAdaptersForTest({
      ...adapters,
      library: new TauriLibraryAdapter(invoke as unknown as TauriInvokeFn),
    });

    render(
      <MemoryRouter initialEntries={["/listen/0123456789abcdef"]}>
        <Routes>
          <Route path="/listen/:playlistId" element={<PlaylistDetailPage />} />
        </Routes>
      </MemoryRouter>
    );

    await screen.findByRole("button", { name: "Play Ono Waterfall" });
    fireEvent.click(within(screen.getByRole("group", { name: "Playlist view mode" })).getByText("Table"));

    const table = screen.getByRole("table");
    const headers = within(table).getAllByRole("columnheader").map((th) => th.textContent);
    const row = within(table).getAllByRole("row")[1];
    const cells = within(row).getAllByRole("cell");
    expect(row).toHaveTextContent("Ono Waterfall");
    expect(cells[headers.indexOf("Key")].textContent).toBe("");
    expect(cells[headers.indexOf("BPM")].textContent).toBe("");
  });
});

describe("SettingsPage daily schedule on the built-in engine", () => {
  const engineSettings = {
    scheduled_time: "03:30",
    staging_dir: "/data/slskd/downloads",
    final_dir: "/Users/test/Music/SoulSync",
    share_dir: "",
  };

  function mountEngineSettings(syncApi: Partial<SyncApi>) {
    const events = createFakeSyncEvents();
    const statusListeners = new Set<(status: typeof DISABLED_ENGINE_STATUS) => void>();
    const engineOn = {
      builtInEngine: true,
      slskd: { state: "stopped" as const },
      currentRun: null,
      paused: false,
      errors: [],
    };
    const desktopShell = {
      ...fakeProviderShell(),
      ...events.shell,
      getEngineStatus: vi.fn(async () => engineOn),
      getEngineSettings: vi.fn(async () => ({ builtInEngine: true })),
      getHideDockIconWhenClosed: vi.fn(async () => false),
      setHideDockIconWhenClosed: vi.fn(async () => {}),
      getOpenAtLogin: vi.fn(async () => "notFound" as const),
      setOpenAtLogin: vi.fn(async () => "enabled" as const),
      openLoginItemsSettings: vi.fn(async () => {}),
      getOnboardingDue: vi.fn(async () => false),
      completeOnboarding: vi.fn(async () => {}),
      getDataFolderOverrideActive: vi.fn(async () => false),
      subscribeEngineStatus: vi.fn((listener: (status: typeof DISABLED_ENGINE_STATUS) => void) => {
        statusListeners.add(listener);
        return () => statusListeners.delete(listener);
      }),
      getLibraryRootConfig: vi.fn(async () => ({
        destRoot: engineSettings.final_dir,
        shareRoot: null,
        destAvailable: true,
      })),
      getSoulseekAccountStatus: vi.fn(async () => ({ username: null, passwordConfigured: false })),
    } as unknown as DesktopShell;
    setAdaptersForTest(makeAdapters({ desktopShell, syncApi }));
    render(
      <MemoryRouter>
        <SettingsPage />
      </MemoryRouter>
    );
    const switchOff = () =>
      act(async () => {
        for (const listener of statusListeners) listener(DISABLED_ENGINE_STATUS);
      });
    return { ...events, switchOff };
  }

  const timeField = () => screen.getByLabelText("Daily Pipeline Run Time");

  it("loads the time, saves a new one with the engine's current folders, and shows the saved value", async () => {
    // The dest root changes after the page loads; the engine refuses a stale folder.
    let current = { ...engineSettings, final_dir: "/Volumes/Crate" };
    const getSettings = vi
      .fn()
      .mockResolvedValueOnce(engineSettings)
      .mockImplementation(async () => current);
    const updateSettings = vi.fn(async () => {
      current = { ...current, scheduled_time: "04:15" };
      return { ok: true, restart_required: false, settings: current };
    });
    mountEngineSettings({ getSettings, updateSettings });
    await waitFor(() => expect(timeField()).toHaveValue("03:30"));

    expect(screen.queryByLabelText(/Delivery Destination Folder/)).not.toBeInTheDocument();
    expect(screen.queryByLabelText(/Download Staging Folder/)).not.toBeInTheDocument();
    expect(screen.queryByText(/not yet served/)).not.toBeInTheDocument();

    fireEvent.change(timeField(), { target: { value: "04:15" } });
    fireEvent.click(screen.getByRole("button", { name: "Save Schedule" }));

    await waitFor(() =>
      expect(useToastStore.getState().toasts.map((t) => t.message)).toContain(
        "Daily run set to 04:15"
      )
    );
    expect(updateSettings).toHaveBeenCalledWith({
      scheduled_time: "04:15",
      staging_dir: "/data/slskd/downloads",
      final_dir: "/Volumes/Crate",
      share_dir: "",
    });
    expect(timeField()).toHaveValue("04:15");
  });

  it("hides the schedule form and its folder fields when the switch turns off", async () => {
    const getSettings = vi.fn(async () => engineSettings);
    const { switchOff } = mountEngineSettings({ getSettings });
    await waitFor(() => expect(timeField()).toHaveValue("03:30"));

    await switchOff();

    await waitFor(() =>
      expect(screen.queryByLabelText("Daily Pipeline Run Time")).not.toBeInTheDocument()
    );
    expect(screen.queryByRole("button", { name: "Save Schedule" })).not.toBeInTheDocument();
    expect(screen.queryByLabelText(/Delivery Destination Folder/)).not.toBeInTheDocument();
    expect(screen.queryByLabelText(/Download Staging Folder/)).not.toBeInTheDocument();
    expect(screen.getByRole("switch", { name: "Built-in engine (experimental)" })).toBeInTheDocument();
  });

  it("shows why a save failed and keeps the typed time", async () => {
    mountEngineSettings({
      getSettings: vi.fn(async () => engineSettings),
      updateSettings: vi.fn(async () => {
        throw new ApiRequestError(500, "database is locked");
      }),
    });
    await waitFor(() => expect(timeField()).toHaveValue("03:30"));

    fireEvent.change(timeField(), { target: { value: "05:00" } });
    fireEvent.click(screen.getByRole("button", { name: "Save Schedule" }));

    expect(await screen.findByText("database is locked")).toBeInTheDocument();
    expect(timeField()).toHaveValue("05:00");
  });

  it("follows a settings change from the engine without overwriting an unsaved edit", async () => {
    let saved = engineSettings;
    const getSettings = vi.fn(async () => saved);
    const events = mountEngineSettings({ getSettings });
    await waitFor(() => expect(timeField()).toHaveValue("03:30"));

    saved = { ...engineSettings, scheduled_time: "06:00" };
    await events.changed(["settings"]);
    await waitFor(() => expect(timeField()).toHaveValue("06:00"));

    fireEvent.change(timeField(), { target: { value: "07:00" } });
    saved = { ...engineSettings, scheduled_time: "08:00" };
    await events.changed(["settings"]);
    expect(timeField()).toHaveValue("07:00");

    // Typing the engine's time back ends the edit, so the field follows the engine again.
    fireEvent.change(timeField(), { target: { value: "08:00" } });
    saved = { ...engineSettings, scheduled_time: "09:00" };
    await events.changed(["settings"]);
    await waitFor(() => expect(timeField()).toHaveValue("09:00"));
  });

  /** Settings reads that stay open until the test answers them, in the order it chooses. */
  function heldReads() {
    const reads: Array<(time: string) => void> = [];
    const getSettings = vi.fn(
      () =>
        new Promise<typeof engineSettings>((resolve) => {
          reads.push((time) => resolve({ ...engineSettings, scheduled_time: time }));
        })
    );
    const answer = (index: number, time: string) => act(async () => reads[index](time));
    const started = (count: number) => waitFor(() => expect(reads).toHaveLength(count));
    return { getSettings, answer, started };
  }

  it.each([
    ["the page load answers first", [0, 1]],
    ["the page load answers last", [1, 0]],
  ])("keeps a change that arrives while the page loads when %s", async (_name, order) => {
    const { getSettings, answer, started } = heldReads();
    const events = mountEngineSettings({ getSettings });
    await started(1);

    await events.changed(["settings"]);
    await started(2);
    // The page load read the time before the change; the read after the event has the new one.
    for (const index of order) await answer(index, index === 0 ? "03:30" : "06:00");

    expect(timeField()).toHaveValue("06:00");
    expect(screen.getByRole("button", { name: "Save Schedule" })).toBeEnabled();
  });

  it("shows the newest time after two changes in a row", async () => {
    const { getSettings, answer, started } = heldReads();
    const events = mountEngineSettings({ getSettings });
    await started(1);
    await answer(0, "03:30");

    await events.changed(["settings"]);
    await events.changed(["settings"]);
    await started(3);
    await answer(1, "06:00");
    await answer(2, "08:00");

    expect(timeField()).toHaveValue("08:00");
  });

  it("keeps a time typed while the page loads", async () => {
    const { getSettings, answer, started } = heldReads();
    const events = mountEngineSettings({ getSettings });
    await started(1);

    fireEvent.change(timeField(), { target: { value: "07:00" } });
    await events.changed(["settings"]);
    await started(2);
    await answer(0, "03:30");
    await answer(1, "06:00");

    expect(timeField()).toHaveValue("07:00");
  });

  it("shows the saved time when a read from before the save answers late", async () => {
    let saved = engineSettings;
    let holdNext = false;
    let answerHeld = () => {};
    const getSettings = vi.fn(() => {
      const read = saved;
      if (!holdNext) return Promise.resolve(read);
      holdNext = false;
      return new Promise<typeof engineSettings>((resolve) => {
        answerHeld = () => resolve(read);
      });
    });
    const updateSettings = vi.fn(async () => {
      saved = { ...engineSettings, scheduled_time: "04:15" };
      return { ok: true, restart_required: false, settings: saved };
    });
    const events = mountEngineSettings({ getSettings, updateSettings });
    await waitFor(() => expect(timeField()).toHaveValue("03:30"));

    fireEvent.change(timeField(), { target: { value: "04:15" } });
    holdNext = true;
    await events.changed(["settings"]);
    fireEvent.click(screen.getByRole("button", { name: "Save Schedule" }));
    await waitFor(() =>
      expect(useToastStore.getState().toasts.map((t) => t.message)).toContain(
        "Daily run set to 04:15"
      )
    );
    await act(async () => answerHeld());

    expect(timeField()).toHaveValue("04:15");
  });
});

describe("Sources pages on the built-in engine", () => {
  const source = {
    id: 3,
    type: "textfile" as const,
    name: "Warmup",
    folder_name: "warmup-folder",
    enabled: true,
    config: {},
    metrics: { total: 1, delivered: 0, pending: 1, failed: 0 },
  };

  function songsPage(title: string, trackId: string | null) {
    return {
      source,
      songs: [
        {
          song_id: "tf:baby",
          artist: "Four Tet",
          title,
          status: trackId ? "delivered" : "queued",
          source_type: "textfile",
          library_track_id: trackId,
        },
      ],
      metrics: source.metrics,
      statuses: [],
      page: 1,
      per_page: 50,
      total: 1,
      total_pages: 1,
    };
  }

  function mountEngine(element: ReactElement, syncApi: Partial<SyncApi>) {
    const events = createFakeSyncEvents();
    const library = makeFakeOrganizer();
    const desktopShell = {
      ...fakeProviderShell(),
      ...events.shell,
      getEngineStatus: vi.fn(async () => ({
        builtInEngine: true,
        slskd: { state: "stopped" as const },
        currentRun: null,
        paused: false,
        errors: [],
      })),
      getEngineSettings: vi.fn(async () => ({ builtInEngine: true })),
      getHideDockIconWhenClosed: vi.fn(async () => false),
      setHideDockIconWhenClosed: vi.fn(async () => {}),
      getOpenAtLogin: vi.fn(async () => "notFound" as const),
      setOpenAtLogin: vi.fn(async () => "enabled" as const),
      openLoginItemsSettings: vi.fn(async () => {}),
      getOnboardingDue: vi.fn(async () => false),
      completeOnboarding: vi.fn(async () => {}),
      getDataFolderOverrideActive: vi.fn(async () => false),
      subscribeEngineStatus: vi.fn(() => () => {}),
    } as unknown as DesktopShell;
    setAdaptersForTest(makeAdapters({ desktopShell, syncApi, organizer: library.organizer }));
    render(
      <MemoryRouter initialEntries={["/sources/3"]}>
        <Routes>
          <Route path="/sources/:id" element={element} />
        </Routes>
      </MemoryRouter>
    );
    return { events, library };
  }

  it("updates the source list on sync:changed and on a renamed folder", async () => {
    let current = source;
    const listSources = vi.fn(async () => [current]);
    const { events, library } = mountEngine(<SourcesPage />, { listSources });
    expect(await screen.findByText("Warmup")).toBeInTheDocument();

    await events.changed(["downloads"]);
    expect(listSources).toHaveBeenCalledTimes(1);

    current = { ...source, name: "Peak Time" };
    await events.changed(["sources"]);
    expect(await screen.findByText("Peak Time")).toBeInTheDocument();

    current = { ...source, name: "Closing" };
    library.emit("folder");
    expect(await screen.findByText("Closing")).toBeInTheDocument();
  });

  it("updates a source's songs on sync:changed for that source only", async () => {
    let current = songsPage("Baby", null);
    const getSourceSongs = vi.fn(async () => current);
    const { events } = mountEngine(<SourceDetailPage />, { getSourceSongs });
    expect(await screen.findByText("Baby")).toBeInTheDocument();

    current = songsPage("Angel Echoes", "track-1");
    await events.changed(["songs"], [4]);
    expect(getSourceSongs).toHaveBeenCalledTimes(1);

    await events.changed(["songs"], [3]);
    expect(await screen.findByText("Angel Echoes")).toBeInTheDocument();

    await events.changed(["songs"]);
    expect(getSourceSongs).toHaveBeenCalledTimes(3);
  });

  it("plays the delivered track from its current place after it is moved", async () => {
    let current = songsPage("Baby", "track-before-move");
    const playFromSources = vi.fn(async () => true);
    const originalPlay = usePlayerStore.getState().playFromSources;
    usePlayerStore.setState({ playFromSources });
    const getSourceSongs = vi.fn(async () => current);
    const { library } = mountEngine(<SourceDetailPage />, { getSourceSongs });
    await screen.findByText("Baby");

    current = songsPage("Baby", "track-after-move");
    library.emit("move");
    await waitFor(() => expect(getSourceSongs).toHaveBeenCalledTimes(2));
    await act(async () => {});
    fireEvent.click(screen.getByRole("button", { name: "Play" }));

    await waitFor(() => expect(playFromSources).toHaveBeenCalledWith("track-after-move"));
    usePlayerStore.setState({ playFromSources: originalPlay });
  });
});
