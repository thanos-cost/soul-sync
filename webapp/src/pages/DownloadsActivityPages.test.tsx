import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import type { ReactElement } from "react";
import { MemoryRouter } from "react-router-dom";
import {
  createTauriSyncApi,
  setAdaptersForTest,
  type AppAdapters,
  type DesktopShell,
  type EngineStatus,
  type LibraryAdapter,
} from "../adapters";
import type { TauriInvokeFn } from "../adapters/runtime";
import { useEngineStore } from "../stores/engineStore";
import { useToastStore } from "../stores/toastStore";
import { fakeOrganizer } from "../test/fakeOrganizer";
import { createFakeSyncEvents } from "../test/fakeSyncEvents";
import { fakeProviderShell } from "../test/fakeProviderShell";
import { DISABLED_ENGINE_STATUS } from "../types/engine";
import type { ActivityResponse, DownloadsResponse, DownloadTransfer } from "../types/sync";
import { ActivityPage } from "./ActivityPage";
import { DownloadsPage } from "./DownloadsPage";

const LOGGED_IN: EngineStatus = {
  builtInEngine: true,
  slskd: { state: "logged_in", listenPort: 50300 },
  currentRun: null,
  paused: false,
  errors: [],
};

function transfer(overrides: Partial<DownloadTransfer> = {}): DownloadTransfer {
  return {
    username: "vinyl_peer",
    filename: "@@share\\01 - Baby.flac",
    basename: "01 - Baby.flac",
    size: 1000,
    size_display: "1000 B",
    transferred: 250,
    transferred_display: "250 B",
    percent: 25,
    speed: 10,
    speed_display: "10 B/s",
    state_raw: "InProgress",
    category: "downloading",
    error: "",
    requested_at: "2026-12-07 10:00",
    ended_at: "",
    song_id: "tf:baby",
    source_type: "textfile",
    source_name: "Warmup",
    date_queued: "2026-12-07 10:00",
    ...overrides,
  };
}

const STUCK = {
  song_id: "tf:angel",
  artist: "Burial",
  title: "Archangel",
  status: "stalled",
  date_queued: "2026-12-06 09:00",
};

function downloads(overrides: Partial<DownloadsResponse> = {}): DownloadsResponse {
  return {
    configured: true,
    slskd_connected: true,
    downloads: [transfer()],
    counts: { downloading: 1, queued: 0, completed: 0, failed: 0, stuck: 0 },
    db_stuck: [],
    ...overrides,
  };
}

function activity(overrides: Partial<ActivityResponse> = {}): ActivityResponse {
  return {
    runs: [],
    next_run_at: new Date(Date.now() + 3_600_000).toISOString(),
    scheduled_time: "00:00",
    pipeline_status: "idle",
    pipeline_stage: "",
    last_run: null,
    ...overrides,
  };
}

const RUN = {
  id: 1,
  run_number: 4,
  started_at: "2026-12-07T00:00:00Z",
  finished_at: "2026-12-07T00:05:00Z",
  duration_secs: 300,
  new_songs: 2,
  downloads_queued: 2,
  delivered: 1,
  status: "completed",
  headline: "1 track delivered",
  headline_level: "success",
};

/** The app's real `TauriSyncApi` over a fake Tauri `invoke`, so a test sees every command a page sends. */
function setUp(initial: EngineStatus) {
  let status = initial;
  const statusListeners = new Set<(next: EngineStatus) => void>();
  const events = createFakeSyncEvents();

  const replies = {
    get_downloads: downloads(),
    get_activity: activity(),
    retry_download: { ok: true },
    delete_download: { ok: true },
    trigger_pipeline: { ok: true } as { ok: boolean; message?: string },
    trigger_delivery: { ok: true, message: "Delivery started." },
  };

  const invoke = vi.fn(async (cmd: string, _args?: Record<string, unknown>) => {
    return structuredClone(replies[cmd as keyof typeof replies]);
  });

  const desktopShell = {
    ...fakeProviderShell(),
    ...events.shell,
    getEngineStatus: vi.fn(async () => status),
    getEngineSettings: vi.fn(async () => ({ builtInEngine: status.builtInEngine })),
    subscribeEngineStatus: (listener: (next: EngineStatus) => void) => {
      statusListeners.add(listener);
      return () => statusListeners.delete(listener);
    },
  } as unknown as DesktopShell;

  const adapters: AppAdapters = {
    library: {} as LibraryAdapter,
    desktopShell,
    organizer: fakeOrganizer(),
    syncApi: createTauriSyncApi(invoke as unknown as TauriInvokeFn),
  };
  setAdaptersForTest(adapters);

  return {
    replies,
    events,
    invoke,
    calls: (name: string) => invoke.mock.calls.filter((call) => call[0] === name).length,
    async engineStatus(next: EngineStatus) {
      status = next;
      await act(async () => {
        for (const listener of statusListeners) listener(next);
      });
    },
  };
}

/** Let pending promises and due timers run under fake timers. */
async function advance(ms = 0) {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(ms);
  });
}

async function mount(page: ReactElement) {
  render(<MemoryRouter>{page}</MemoryRouter>);
  await advance();
}

async function click(element: HTMLElement) {
  await act(async () => {
    fireEvent.click(element);
  });
  await advance();
}

const toasts = () => useToastStore.getState().toasts.map((t) => [t.message, t.tone]);

beforeEach(() => {
  vi.useFakeTimers();
  vi.setSystemTime(new Date("2026-12-07T12:00:00Z"));
});

afterEach(() => {
  cleanup();
  vi.useRealTimers();
  vi.unstubAllEnvs();
  setAdaptersForTest(null);
  useEngineStore.getState().reset();
  useToastStore.setState({ toasts: [] });
});

describe("DownloadsPage on the built-in engine", () => {
  it("shows the engine's transfers with live copy and never polls", async () => {
    const env = setUp(LOGGED_IN);
    await mount(<DownloadsPage />);

    expect(screen.getByText("01 - Baby.flac")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Live events" })).toBeInTheDocument();
    expect(screen.getByText(/update as the built-in engine reports them/)).toBeInTheDocument();
    expect(screen.queryByText(/synced every 10 seconds/)).not.toBeInTheDocument();
    expect(screen.queryByText("Live 10s")).not.toBeInTheDocument();
    expect(screen.queryByText(/not yet served/)).not.toBeInTheDocument();

    expect(vi.getTimerCount()).toBe(0);
    await advance(60_000);

    expect(env.calls("get_downloads")).toBe(1);
  });

  it("updates transfer progress in place from downloads:progress", async () => {
    const env = setUp(LOGGED_IN);
    await mount(<DownloadsPage />);

    await env.events.progress({
      downloads: [transfer({ percent: 80 })],
      counts: { downloading: 1, queued: 0, completed: 0, failed: 0, stuck: 0 },
    });

    expect(screen.getByText("80%")).toBeInTheDocument();
    expect(env.calls("get_downloads")).toBe(1);
  });

  it("reads Needs Attention again when a snapshot counts more rows than the page lists", async () => {
    const env = setUp(LOGGED_IN);
    await mount(<DownloadsPage />);
    const counts = { downloading: 0, queued: 0, completed: 0, failed: 0, stuck: 1 };
    env.replies.get_downloads = downloads({ downloads: [], counts, db_stuck: [STUCK] });

    await env.events.progress({ downloads: [], counts });
    await advance();

    expect(screen.getByText("Archangel")).toBeInTheDocument();
    expect(env.calls("get_downloads")).toBe(2);
  });

  it("shows the engine's UTC Queued At in this Mac's time zone", async () => {
    vi.stubEnv("TZ", "Etc/GMT-3");
    const env = setUp(LOGGED_IN);
    env.replies.get_downloads = downloads({
      db_stuck: [{ ...STUCK, date_queued: "2026-12-06T21:30:00Z" }],
    });
    await mount(<DownloadsPage />);

    expect(screen.getByText("2026-12-07 00:30:00")).toBeInTheDocument();
  });

  it("reloads on a sync:changed for downloads, songs or sources only", async () => {
    const env = setUp(LOGGED_IN);
    await mount(<DownloadsPage />);
    env.replies.get_downloads = downloads({ downloads: [transfer({ basename: "next.flac" })] });

    await env.events.changed(["activity"]);
    expect(env.calls("get_downloads")).toBe(1);

    await env.events.changed(["songs"]);
    await advance();

    expect(screen.getByText("next.flac")).toBeInTheDocument();
    expect(env.calls("get_downloads")).toBe(2);
  });

  it("ignores live updates while paused and catches up on resume", async () => {
    const env = setUp(LOGGED_IN);
    await mount(<DownloadsPage />);
    await click(screen.getByRole("button", { name: "Live events" }));

    await env.events.changed(["downloads"]);
    await env.events.progress({
      downloads: [transfer({ percent: 80 })],
      counts: { downloading: 1, queued: 0, completed: 0, failed: 0, stuck: 0 },
    });
    expect(screen.getByText("25%")).toBeInTheDocument();
    expect(env.calls("get_downloads")).toBe(1);

    await click(screen.getByRole("button", { name: "Paused" }));
    expect(env.calls("get_downloads")).toBe(2);
  });

  it("drops the slskd warning once slskd logs in, without a manual refresh", async () => {
    const env = setUp({ ...LOGGED_IN, slskd: { state: "connecting" } });
    env.replies.get_downloads = downloads({ slskd_connected: false, downloads: [] });
    await mount(<DownloadsPage />);
    expect(screen.getByText("slskd is currently unreachable")).toBeInTheDocument();

    env.replies.get_downloads = downloads();
    await env.engineStatus(LOGGED_IN);
    await advance();

    expect(screen.queryByText("slskd is currently unreachable")).not.toBeInTheDocument();
  });

  it("retries a song and removes one after the Remove Song confirmation", async () => {
    const env = setUp(LOGGED_IN);
    env.replies.get_downloads = downloads({
      downloads: [],
      counts: { downloading: 0, queued: 0, completed: 0, failed: 0, stuck: 1 },
      db_stuck: [STUCK],
    });
    await mount(<DownloadsPage />);

    await click(screen.getByRole("button", { name: "Retry" }));
    expect(env.invoke).toHaveBeenCalledWith("retry_download", { songId: "tf:angel" });

    await click(screen.getByRole("button", { name: "Remove" }));
    expect(env.calls("delete_download")).toBe(0);
    await click(screen.getByRole("button", { name: "Remove Song" }));
    expect(env.invoke).toHaveBeenCalledWith("delete_download", { songId: "tf:angel" });
  });

  it("shows an engine error inline, never the old offline banner", async () => {
    const env = setUp(LOGGED_IN);
    env.invoke.mockRejectedValue("database is locked");
    await mount(<DownloadsPage />);

    expect(screen.getByText("database is locked")).toBeInTheDocument();
    expect(screen.queryByText(/Sync backend offline/)).not.toBeInTheDocument();
  });
});

describe("DownloadsPage with the built-in engine off", () => {
  it("shows the engine status in place of transfers and sends no command", async () => {
    const env = setUp(DISABLED_ENGINE_STATUS);
    await mount(<DownloadsPage />);

    expect(screen.getByText("Built-in engine is off")).toBeInTheDocument();
    expect(screen.getByText("Disabled")).toBeInTheDocument();
    expect(screen.queryByText("01 - Baby.flac")).not.toBeInTheDocument();
    expect(screen.queryByText(/Sync backend offline/)).not.toBeInTheDocument();

    await advance(60_000);

    expect(vi.getTimerCount()).toBe(0);
    expect(env.calls("get_downloads")).toBe(0);
  });

  it("reads the engine once when the switch turns on and then never polls", async () => {
    const env = setUp(DISABLED_ENGINE_STATUS);
    await mount(<DownloadsPage />);

    await env.engineStatus(LOGGED_IN);
    await advance(60_000);

    expect(screen.getByText("01 - Baby.flac")).toBeInTheDocument();
    expect(env.calls("get_downloads")).toBe(1);
    expect(vi.getTimerCount()).toBe(0);
  });
});

describe("ActivityPage on the built-in engine", () => {
  it("shows history and a ticking countdown with live copy and never polls", async () => {
    const env = setUp(LOGGED_IN);
    env.replies.get_activity = activity({ runs: [RUN], last_run: RUN });
    await mount(<ActivityPage />);

    expect(screen.getByText("1 track delivered")).toBeInTheDocument();
    expect(screen.getByText("Idle · Live")).toBeInTheDocument();
    expect(screen.getByText("Next scheduled run in 1h 0m")).toBeInTheDocument();

    await advance(60_000);

    expect(screen.getByText("Next scheduled run in 59m 0s")).toBeInTheDocument();
    expect(screen.queryByText(/Poll/)).not.toBeInTheDocument();
    expect(env.calls("get_activity")).toBe(1);
    // The one timer is the one-second countdown. No timer polls the engine.
    expect(vi.getTimerCount()).toBe(1);
  });

  it("shows the engine's UTC run times in this Mac's time zone", async () => {
    vi.stubEnv("TZ", "Etc/GMT-3");
    const env = setUp(LOGGED_IN);
    env.replies.get_activity = activity({ runs: [RUN], last_run: RUN });
    await mount(<ActivityPage />);

    expect(screen.getByText("2026-12-07 03:00:00")).toBeInTheDocument();
  });

  it("follows the running stage from engine:status", async () => {
    const env = setUp(LOGGED_IN);
    await mount(<ActivityPage />);

    await env.engineStatus({ ...LOGGED_IN, currentRun: { stage: "Searching Soulseek" } });

    expect(screen.getByText("Pipeline Running")).toBeInTheDocument();
    expect(screen.getByText("Searching Soulseek")).toBeInTheDocument();
    expect(screen.getByText("Active · Live")).toBeInTheDocument();

    await env.engineStatus(LOGGED_IN);
    expect(screen.getByText("Pipeline Idle")).toBeInTheDocument();
    expect(env.calls("get_activity")).toBe(1);
  });

  it("reloads the run history on sync:changed for activity", async () => {
    const env = setUp(LOGGED_IN);
    await mount(<ActivityPage />);
    env.replies.get_activity = activity({ runs: [RUN], last_run: RUN });

    await env.events.changed(["activity"]);
    await advance();

    expect(screen.getByText("1 track delivered")).toBeInTheDocument();
    expect(env.calls("get_activity")).toBe(2);
  });

  it("returns from Deliver Now at once and leaves the result to events", async () => {
    const env = setUp(LOGGED_IN);
    await mount(<ActivityPage />);
    const deliver = screen.getByRole("button", { name: "Deliver Now" });

    await click(deliver);

    expect(env.calls("trigger_delivery")).toBe(1);
    expect(deliver).toBeEnabled();
    expect(toasts()).toEqual([["Delivery started.", "success"]]);
    await advance(2_000);
    expect(env.calls("get_activity")).toBe(1);
  });

  it("warns when Run Pipeline Now finds a run already in progress", async () => {
    const env = setUp(LOGGED_IN);
    env.replies.trigger_pipeline = { ok: false, message: "A pipeline run is already in progress." };
    await mount(<ActivityPage />);

    await click(screen.getByRole("button", { name: "Run Pipeline Now" }));

    expect(toasts()).toEqual([["A pipeline run is already in progress.", "warning"]]);
  });

  it("names a started run without the legacy setup's 10 second delay", async () => {
    setUp(LOGGED_IN);
    await mount(<ActivityPage />);

    await click(screen.getByRole("button", { name: "Run Pipeline Now" }));

    expect(toasts()).toEqual([["Pipeline run started", "success"]]);
  });

  it("shows why delivery cannot work when engine:status reports an error", async () => {
    const env = setUp(LOGGED_IN);
    await mount(<ActivityPage />);
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();

    await env.engineStatus({
      ...LOGGED_IN,
      errors: [{ code: "dest_unavailable", message: "Dest root is unavailable", detail: null }],
    });

    expect(within(screen.getByRole("alert")).getByText("Dest root is unavailable")).toBeInTheDocument();
  });
});

describe("ActivityPage with the built-in engine off", () => {
  it("shows the engine status in place of the run history and sends no command", async () => {
    const env = setUp(DISABLED_ENGINE_STATUS);
    await mount(<ActivityPage />);

    expect(screen.getByText("Built-in engine is off")).toBeInTheDocument();
    expect(screen.getByText("Disabled")).toBeInTheDocument();
    expect(screen.getByText("Sync Engine Schedule")).toBeInTheDocument();
    expect(screen.queryByText(/Sync backend offline|Automator/i)).not.toBeInTheDocument();

    await advance(60_000);

    expect(env.calls("get_activity")).toBe(0);
  });

  it("reads the engine once when the switch turns on and then never polls", async () => {
    const env = setUp(DISABLED_ENGINE_STATUS);
    env.replies.get_activity = activity({ runs: [RUN], last_run: RUN });
    await mount(<ActivityPage />);

    await env.engineStatus(LOGGED_IN);
    await advance(60_000);

    expect(screen.getByText("1 track delivered")).toBeInTheDocument();
    expect(env.calls("get_activity")).toBe(1);
  });
});
