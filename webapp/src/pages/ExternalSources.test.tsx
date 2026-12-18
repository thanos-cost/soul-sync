import { StrictMode, type ReactNode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import {
  createTauriSyncApi,
  setAdaptersForTest,
  TauriDesktopShell,
  type LibraryAdapter,
} from "../adapters";
import type { TauriListenFn } from "../adapters/libraryOrganizer";
import type { TauriInvokeFn } from "../adapters/runtime";
import { fakeOrganizer } from "../test/fakeOrganizer";
import { useEngineStore } from "../stores/engineStore";
import { useToastStore } from "../stores/toastStore";
import { SourceDetailPage } from "./SourceDetailPage";
import { SourcesPage } from "./SourcesPage";

type Handler = (args: Record<string, unknown> | undefined) => unknown;

const NOTHING_SET = {
  anthropic_configured: false,
  discogs_configured: false,
  spotify_client_id_configured: false,
  spotify_client_secret_configured: false,
  spotify_connected: false,
};

const EMPTY_SOURCE_HINT = 'Click "Sync source" to ingest tracks from this source.';

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

/**
 * Mounts the real adapters over one mocked Tauri `invoke`, so a test sees every command the page
 * sends to the engine.
 */
function setUpAdapters(builtInEngine: boolean, handlers: Record<string, Handler> = {}) {
  const invoke = vi.fn(async (cmd: string, args?: Record<string, unknown>) => {
    const handler = handlers[cmd];
    if (handler) return handler(args);
    if (cmd === "get_engine_status") {
      return builtInEngine
        ? { built_in_engine: true, slskd: { state: "stopped" }, current_run: null, errors: [] }
        : { built_in_engine: false, slskd: { state: "disabled" }, current_run: null, errors: [] };
    }
    if (cmd === "get_engine_settings") return { built_in_engine: builtInEngine };
    if (cmd === "get_provider_credentials_status") return NOTHING_SET;
    if (cmd === "list_sources") return [];
    throw `unexpected command ${cmd}`;
  });
  const invokeFn = invoke as unknown as TauriInvokeFn;
  const listen = (async () => () => {}) as unknown as TauriListenFn;
  setAdaptersForTest({
    library: {} as LibraryAdapter,
    desktopShell: new TauriDesktopShell(invokeFn, listen),
    organizer: fakeOrganizer(),
    syncApi: createTauriSyncApi(invokeFn),
  });
  const calls = (cmd: string) => invoke.mock.calls.filter(([name]) => name === cmd);
  return { invoke, calls };
}

function renderStrict(path: string, page: ReactNode) {
  return render(
    <StrictMode>
      <MemoryRouter initialEntries={[path]}>{page}</MemoryRouter>
    </StrictMode>
  );
}

async function openAddSource() {
  const add = await screen.findByRole("button", { name: /^Add Source$/ });
  await waitFor(() => expect(add).toBeEnabled());
  fireEvent.click(add);
  return screen.findByRole("dialog");
}

const urlField = () => screen.getByLabelText("Playlist URL");
const nameField = () => screen.getByLabelText("Crate / Source Name");
const fetchName = () => screen.getByRole("button", { name: "Fetch playlist name" });
const pickType = (dialog: HTMLElement, name: RegExp) =>
  fireEvent.click(within(dialog).getByRole("button", { name }));
const typeUrl = (value: string) => fireEvent.change(urlField(), { target: { value } });

beforeEach(() => {
  useToastStore.getState().clear();
  useEngineStore.getState().reset();
});

afterEach(() => {
  cleanup();
  useEngineStore.getState().reset();
  setAdaptersForTest(null);
  vi.useRealTimers();
});

describe("SourceFormModal with built-in engine", () => {
  it("fills the source name from probe_source, once per click", async () => {
    const { calls } = setUpAdapters(true, {
      probe_source: (args) => {
        const { type } = args?.payload as { type: string };
        const name = type === "youtube" ? "Night Drive" : "Sunday Spotify";
        return { name, title: name };
      },
    });
    renderStrict("/sources", <SourcesPage />);
    const dialog = await openAddSource();

    typeUrl("https://www.youtube.com/playlist?list=PL1");
    fireEvent.click(fetchName());
    await waitFor(() => expect(nameField()).toHaveValue("Night Drive"));
    expect(calls("probe_source")).toEqual([
      [
        "probe_source",
        { payload: { type: "youtube", playlist_url: "https://www.youtube.com/playlist?list=PL1" } },
      ],
    ]);

    pickType(dialog, /Spotify Playlist/);
    typeUrl("https://open.spotify.com/playlist/abc");
    fireEvent.click(fetchName());
    await waitFor(() => expect(nameField()).toHaveValue("Sunday Spotify"));
    expect(calls("probe_source")).toHaveLength(2);
  });

  it("shows the probe error and leaves the name alone", async () => {
    setUpAdapters(true, {
      probe_source: () => ({
        name: "",
        title: "",
        error: "probe endpoint returned HTTP 404: not found",
      }),
    });
    renderStrict("/sources", <SourcesPage />);
    await openAddSource();

    typeUrl("https://www.youtube.com/playlist?list=gone");
    fireEvent.click(fetchName());
    await screen.findByText("probe endpoint returned HTTP 404: not found");
    expect(nameField()).toHaveValue("");
  });

  it("ignores a late answer for a URL, source type, or dialog the user has left", async () => {
    const pending: Array<ReturnType<typeof deferred<unknown>>> = [];
    setUpAdapters(true, {
      probe_source: () => {
        const answer = deferred<unknown>();
        pending.push(answer);
        return answer.promise;
      },
    });
    const answer = async (index: number, name: string) => {
      await act(async () => pending[index].resolve({ name, title: name }));
    };
    renderStrict("/sources", <SourcesPage />);
    let dialog = await openAddSource();

    // The URL changes while the first probe is still out.
    typeUrl("https://www.youtube.com/playlist?list=old");
    fireEvent.click(fetchName());
    typeUrl("https://www.youtube.com/playlist?list=new");
    expect(fetchName()).toBeEnabled();
    fireEvent.click(fetchName());
    await answer(1, "New Playlist");
    await answer(0, "Old Playlist");
    expect(nameField()).toHaveValue("New Playlist");
    expect(JSON.stringify(useToastStore.getState().toasts)).not.toContain("Old Playlist");

    // The source type changes.
    fireEvent.click(fetchName());
    pickType(dialog, /Spotify Playlist/);
    await answer(2, "Wrong Type");
    expect(nameField()).toHaveValue("New Playlist");

    // The dialog closes and opens again.
    fireEvent.click(fetchName());
    fireEvent.click(within(dialog).getByRole("button", { name: "Close modal" }));
    dialog = await openAddSource();
    await answer(3, "Closed Dialog");
    expect(nameField()).toHaveValue("");
  });

  it("states the Spotify playlist limit and says what is not configured", async () => {
    const { calls } = setUpAdapters(true);
    renderStrict("/sources", <SourcesPage />);
    const dialog = await openAddSource();

    expect(dialog).toHaveTextContent(
      "A playlist you own or collaborate on. Other users' public playlists and Spotify editorial playlists are unavailable in Spotify Development Mode."
    );
    expect(calls("get_provider_credentials_status")).toHaveLength(0);

    pickType(dialog, /Spotify Playlist/);
    await screen.findByText(
      "Spotify is not configured. Save your Client ID and Client Secret and connect Spotify in Settings."
    );
    pickType(dialog, /Discogs Collection/);
    await screen.findByText("Discogs is not configured. Save a personal access token in Settings.");
    expect(calls("get_provider_credentials_status")).toHaveLength(1);
    expect(dialog).not.toHaveTextContent(".env");
  });

  it("points at the saved keys when they are configured", async () => {
    setUpAdapters(true, {
      get_provider_credentials_status: () => ({
        anthropic_configured: false,
        discogs_configured: true,
        spotify_client_id_configured: true,
        spotify_client_secret_configured: true,
        spotify_connected: true,
      }),
    });
    renderStrict("/sources", <SourcesPage />);
    const dialog = await openAddSource();

    pickType(dialog, /Spotify Playlist/);
    await screen.findByText("Uses the Spotify account connected in Settings.");
    pickType(dialog, /Discogs Collection/);
    await screen.findByText("Uses the Discogs token saved in Settings.");
  });

  it("creates a remote YouTube source without probing and auto-syncs its tracks", async () => {
    const created = {
      id: 7,
      type: "youtube",
      name: "Night Drive",
      enabled: true,
      config: { playlist_url: "https://www.youtube.com/playlist?list=PL1" },
      metrics: { total: 0, delivered: 0, pending: 0, failed: 0 },
    };
    let currentSources: Array<typeof created> = [];
    const { calls } = setUpAdapters(true, {
      list_sources: () => currentSources,
      create_source: () => {
        currentSources = [created];
        return created;
      },
      sync_source: () => {
        currentSources = [
          { ...created, metrics: { total: 3, delivered: 0, pending: 3, failed: 0 } },
        ];
        return { fetched: 3, added: 3, total_memberships: 3 };
      },
    });
    renderStrict("/sources", <SourcesPage />);
    const dialog = await openAddSource();

    typeUrl("https://www.youtube.com/playlist?list=PL1");
    fireEvent.change(nameField(), { target: { value: "Night Drive" } });
    fireEvent.click(within(dialog).getByRole("button", { name: /^Add Source$/ }));

    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(calls("create_source")).toHaveLength(1);
    expect(calls("probe_source")).toHaveLength(0);
    await waitFor(() =>
      expect(calls("sync_source")).toEqual([["sync_source", { sourceId: 7 }]])
    );
    await screen.findByText("Night Drive");
    await screen.findByText("3 active · 0 attention");
    await waitFor(() => {
      const toasts = useToastStore.getState().toasts;
      expect(
        toasts.some(
          (t) =>
            t.tone === "success" &&
            t.message.includes('Synced "Night Drive" (3 fetched, 3 new tracks, 3 total)')
        )
      ).toBe(true);
    });
  });

  it("keeps the created remote source and surfaces an error toast when initial auto-sync fails", async () => {
    const created = {
      id: 8,
      type: "youtube",
      name: "Broken Feed",
      enabled: true,
      config: { playlist_url: "https://www.youtube.com/playlist?list=PLbad" },
      metrics: { total: 0, delivered: 0, pending: 0, failed: 0 },
    };
    let currentSources: Array<typeof created> = [];
    const { calls } = setUpAdapters(true, {
      list_sources: () => currentSources,
      create_source: () => {
        currentSources = [created];
        return created;
      },
      sync_source: () => {
        throw "yt-dlp is not installed";
      },
    });
    renderStrict("/sources", <SourcesPage />);
    const dialog = await openAddSource();

    typeUrl("https://www.youtube.com/playlist?list=PLbad");
    fireEvent.change(nameField(), { target: { value: "Broken Feed" } });
    fireEvent.click(within(dialog).getByRole("button", { name: /^Add Source$/ }));

    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(calls("create_source")).toHaveLength(1);
    await waitFor(() =>
      expect(calls("sync_source")).toEqual([["sync_source", { sourceId: 8 }]])
    );
    await screen.findByText("Broken Feed");
    await waitFor(() => {
      const toasts = useToastStore.getState().toasts;
      expect(
        toasts.some((t) => t.tone === "error" && t.message.includes("yt-dlp is not installed"))
      ).toBe(true);
    });
  });
});

function detailHandlers(
  type: "youtube" | "spotify" | "discogs",
  songs: Array<Record<string, unknown>>
): Record<string, Handler> {
  const source = { id: 5, type, name: "Saved Source", enabled: true, config: {} };
  return {
    list_sources: () => [source],
    get_source_songs: () => ({
      source,
      songs,
      metrics: { total: songs.length, delivered: 0, pending: songs.length, failed: 0 },
      statuses: [],
      page: 1,
      per_page: 50,
      total: songs.length,
      total_pages: 1,
    }),
  };
}

const detailPage = (
  <Routes>
    <Route path="/sources/:id" element={<SourceDetailPage />} />
  </Routes>
);

describe("SourceDetailPage first sync of a remote source", () => {
  it.each([
    ["youtube", "yt-dlp is not installed yet"],
    ["discogs", "Discogs personal access token is not configured in Settings"],
    [
      "spotify",
      "Spotify denied access to this playlist (Forbidden). In Spotify Development Mode, only playlists you own or collaborate on can list tracks.",
    ],
    [
      "spotify",
      "Spotify returned a new refresh token that could not be saved; it is kept until SoulSync quits and the save is retried: disk full",
    ],
  ] as const)("keeps the %s source and shows the error: %s", async (type, message) => {
    const { calls } = setUpAdapters(true, {
      ...detailHandlers(type, []),
      sync_source: () => {
        throw message;
      },
    });
    renderStrict("/sources/5", detailPage);

    const sync = await screen.findByRole("button", { name: "Sync source" });
    await screen.findByText(EMPTY_SOURCE_HINT);
    vi.useFakeTimers();
    fireEvent.click(sync);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });

    const errors = () =>
      useToastStore.getState().toasts.filter((toast) => toast.tone === "error");
    expect(errors().map((toast) => toast.message)).toEqual([message]);
    // Long enough to read: the default of four seconds is not.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(9000);
    });
    expect(errors()).toHaveLength(1);

    expect(screen.getByRole("heading", { name: "Saved Source" })).toBeInTheDocument();
    expect(screen.getByText(EMPTY_SOURCE_HINT)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Sync source" })).toBeEnabled();
    expect(calls("sync_source")).toHaveLength(1);
    expect(calls("delete_source")).toHaveLength(0);
  });
});

describe("SourceDetailPage Discogs tracklist", () => {
  const release = {
    song_id: "dc:123",
    artist: "Boards of Canada",
    title: "Geogaddi",
    status: "new",
    source_type: "discogs",
  };
  const toggle = () => fireEvent.click(screen.getByText("Geogaddi"));

  it("loads the tracklist when the row opens and does not fetch it again", async () => {
    const answer = deferred<unknown>();
    const { calls } = setUpAdapters(true, {
      ...detailHandlers("discogs", [release]),
      get_song_tracklist: () => answer.promise,
    });
    renderStrict("/sources/5", detailPage);
    await screen.findByText("Geogaddi");
    expect(calls("get_song_tracklist")).toHaveLength(0);

    toggle();
    expect(screen.getByText("Fetching Discogs tracklist...")).toBeInTheDocument();
    // Closing and reopening while the first call is out does not send a second one.
    toggle();
    toggle();
    expect(calls("get_song_tracklist")).toEqual([["get_song_tracklist", { songId: "dc:123" }]]);

    await act(async () =>
      answer.resolve({
        artist: "Boards of Canada",
        tracks: [{ position: "A1", title: "Ready Lets Go", duration: "0:59" }],
      })
    );
    expect(screen.getByText("Ready Lets Go")).toBeInTheDocument();
    toggle();
    toggle();
    expect(screen.getByText("Ready Lets Go")).toBeInTheDocument();
    expect(calls("get_song_tracklist")).toHaveLength(1);
  });

  it("shows an empty release as empty", async () => {
    setUpAdapters(true, {
      ...detailHandlers("discogs", [release]),
      get_song_tracklist: () => ({ artist: "Boards of Canada", tracks: [] }),
    });
    renderStrict("/sources/5", detailPage);
    await screen.findByText("Geogaddi");

    toggle();
    await screen.findByText("No tracks listed.");
  });

  it("shows the typed error and tries again on the next open", async () => {
    let attempts = 0;
    setUpAdapters(true, {
      ...detailHandlers("discogs", [release]),
      get_song_tracklist: () => {
        attempts += 1;
        if (attempts === 1) throw "Discogs personal access token is not configured in Settings";
        return { artist: "", tracks: [{ position: "1", title: "Music Is Math", duration: "" }] };
      },
    });
    renderStrict("/sources/5", detailPage);
    await screen.findByText("Geogaddi");

    toggle();
    await screen.findByText("Discogs personal access token is not configured in Settings");
    toggle();
    toggle();
    await screen.findByText("Music Is Math");
    expect(attempts).toBe(2);
  });
});
