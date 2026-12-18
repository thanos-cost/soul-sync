import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, render, screen, within } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import {
  setAdaptersForTest,
  type AppAdapters,
  type DesktopShell,
  type EngineStatus,
  type LibraryAdapter,
  type LibraryOrganizer,
  type SyncApi,
} from "../adapters";
import { useEngineStore } from "../stores/engineStore";
import { useToastStore } from "../stores/toastStore";
import { DISABLED_ENGINE_STATUS } from "../types/engine";
import { fakeProviderShell } from "../test/fakeProviderShell";
import { OfflineBanner } from "./OfflineBanner";
import { Sidebar } from "./Sidebar";

function setupDesktop(initialStatus: EngineStatus) {
  let currentStatus = initialStatus;
  const listeners = new Set<(status: EngineStatus) => void>();

  const desktopShell: DesktopShell = {
    pickFolder: vi.fn(async () => null),
    revealInFinder: vi.fn(async () => {}),
    getLibraryRootConfig: vi.fn(async () => ({
      destRoot: "/Users/test/Music/SoulSync",
      shareRoot: null,
      destAvailable: true,
    })),
    setLibraryRoot: vi.fn(async () => {}),
    setShareRoot: vi.fn(async () => {}),
    getEngineStatus: vi.fn(async () => currentStatus),
    subscribeEngineStatus: vi.fn((listener: (status: EngineStatus) => void) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    }),
    getEngineSettings: vi.fn(async () => ({ builtInEngine: currentStatus.builtInEngine })),
    setBuiltInEngine: vi.fn(async () => currentStatus),
    getSoulseekAccountStatus: vi.fn(async () => ({ username: null, passwordConfigured: false })),
    setSoulseekCredentials: vi.fn(async () => currentStatus),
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

  const adapters: AppAdapters = {
    library: {} as LibraryAdapter,
    desktopShell,
    organizer: {} as LibraryOrganizer,
    syncApi: {} as unknown as SyncApi,
  };
  setAdaptersForTest(adapters);

  return {
    desktopShell,
    emit(next: EngineStatus) {
      currentStatus = next;
      act(() => {
        for (const listener of listeners) listener(next);
      });
    },
  };
}

beforeEach(() => {
  useToastStore.getState().clear();
});

afterEach(() => {
  cleanup();
  useEngineStore.getState().reset();
  setAdaptersForTest(null);
});

/** The banner's only controls are its Open Listen and Open Settings links: no start button. */
function expectOnlyTheTwoLinks() {
  const banner = screen.getByLabelText("Built-in engine status banner");
  expect(within(banner).queryAllByRole("button")).toEqual([]);
  expect(within(banner).getAllByRole("link").map((link) => link.textContent)).toEqual([
    "Open Listen",
    "Open Settings",
  ]);
}

describe("OfflineBanner", () => {
  it("shows the engine status and no start button when the built-in engine is off", async () => {
    setupDesktop(DISABLED_ENGINE_STATUS);
    render(
      <MemoryRouter>
        <OfflineBanner />
      </MemoryRouter>
    );

    expect(await screen.findByText("Built-in engine is off")).toBeInTheDocument();
    expect(screen.getByText("Disabled")).toBeInTheDocument();
    expect(screen.getByText(/Built-in engine is off\. The slskd helper is not running/i)).toBeInTheDocument();
    expect(screen.getByRole("link", { name: /Open Listen/i })).toHaveAttribute("href", "/listen");
    expect(screen.getByRole("link", { name: /Open Settings/i })).toHaveAttribute(
      "href",
      "/settings"
    );
    expectOnlyTheTwoLinks();
  });

  it("waits for the first engine status before it says anything", () => {
    const { desktopShell } = setupDesktop(DISABLED_ENGINE_STATUS);
    desktopShell.getEngineStatus = vi.fn(() => new Promise<never>(() => {}));
    render(
      <MemoryRouter>
        <OfflineBanner />
      </MemoryRouter>
    );

    expect(screen.getByText("Checking engine status...")).toBeInTheDocument();
    expect(screen.queryByText("Built-in engine is off")).not.toBeInTheDocument();
  });

  it("shows the engine status for every active, refused, and failed state", async () => {
    const cases: Array<{
      name: string;
      status: EngineStatus;
      expectedBadge: string;
      expectedDetail: RegExp;
    }> = [
      {
        name: "starting",
        status: {
          builtInEngine: true,
          slskd: { state: "starting" },
          currentRun: null,
          paused: false,
          errors: [],
        },
        expectedBadge: "Starting",
        expectedDetail: /Starting the slskd helper/i,
      },
      {
        name: "connecting",
        status: {
          builtInEngine: true,
          slskd: { state: "connecting" },
          currentRun: null,
          paused: false,
          errors: [],
        },
        expectedBadge: "Connecting",
        expectedDetail: /connecting to Soulseek/i,
      },
      {
        name: "disconnected and retrying",
        status: {
          builtInEngine: true,
          slskd: { state: "disconnected", sinceUnixSecs: 1733530000 },
          currentRun: null,
          paused: false,
          errors: [],
        },
        expectedBadge: "Disconnected",
        expectedDetail: /Disconnected from Soulseek; retrying since \d{2}:\d{2}:\d{2}/i,
      },
      {
        name: "logged in with listen port",
        status: {
          builtInEngine: true,
          slskd: { state: "logged_in", listenPort: 50321 },
          currentRun: null,
          paused: false,
          errors: [],
        },
        expectedBadge: "Logged in",
        expectedDetail: /Listen port 50321/i,
      },
      {
        name: "restarting",
        status: {
          builtInEngine: true,
          slskd: { state: "restarting", attempt: 3, reason: null },
          currentRun: null,
          paused: false,
          errors: [],
        },
        expectedBadge: "Restarting",
        expectedDetail: /attempt 3/i,
      },
      {
        name: "refused: another slskd running",
        status: {
          builtInEngine: true,
          slskd: {
            state: "refused",
            reason: {
              code: "other_slskd_running",
              message:
                "Another slskd process is already running on this Mac (pid 8181). Stop it before using the built-in engine.",
              detail: "pid 8181",
            },
          },
          currentRun: null,
          paused: false,
          errors: [],
        },
        expectedBadge: "Refused",
        expectedDetail: /Another slskd process is already running.*pid 8181/i,
      },
      {
        name: "refused: credentials missing",
        status: {
          builtInEngine: true,
          slskd: {
            state: "refused",
            reason: {
              code: "missing_credentials",
              message:
                "Soulseek username and password are required before starting the built-in engine.",
            },
          },
          currentRun: null,
          paused: false,
          errors: [],
        },
        expectedBadge: "Refused",
        expectedDetail: /Soulseek username and password are required/i,
      },
      {
        name: "refused: helper missing",
        status: {
          builtInEngine: true,
          slskd: {
            state: "refused",
            reason: {
              code: "helper_binary_missing",
              message:
                "The slskd helper binary is missing or not executable: /opt/slskd.",
              detail: "/opt/slskd",
            },
          },
          currentRun: null,
          paused: false,
          errors: [],
        },
        expectedBadge: "Refused",
        expectedDetail: /slskd helper binary.*\/opt\/slskd/i,
      },
      {
        name: "failed start",
        status: {
          builtInEngine: true,
          slskd: {
            state: "failed",
            reason: {
              code: "slskd_unavailable",
              message: "The slskd helper is unavailable: exited with code 2.",
              detail: "exited with code 2",
            },
          },
          currentRun: null,
          paused: false,
          errors: [],
        },
        expectedBadge: "Failed",
        expectedDetail: /slskd helper.*exited with code 2/i,
      },
    ];

    for (const testCase of cases) {
      setupDesktop(testCase.status);
      const view = render(
        <MemoryRouter>
          <OfflineBanner />
        </MemoryRouter>
      );

      expect(await screen.findByText(testCase.expectedBadge)).toBeInTheDocument();
      expect(screen.getByText(testCase.expectedDetail)).toBeInTheDocument();
      expect(screen.getByText("Built-in engine active")).toBeInTheDocument();
      expect(screen.getByRole("link", { name: /Open Settings/i })).toHaveAttribute(
        "href",
        "/settings"
      );
      expect(screen.getByRole("link", { name: /Open Listen/i })).toHaveAttribute("href", "/listen");
      expectOnlyTheTwoLinks();

      view.unmount();
      useEngineStore.getState().reset();
    }
  });

  it("reacts to live engine:status transitions in both OfflineBanner and Sidebar", async () => {
    const { emit } = setupDesktop(DISABLED_ENGINE_STATUS);
    render(
      <MemoryRouter initialEntries={["/sources"]}>
        <Sidebar onOpenCommandPalette={vi.fn()} />
        <OfflineBanner />
      </MemoryRouter>
    );

    expect(await screen.findByText("Built-in engine is off")).toBeInTheDocument();
    expect(screen.getByText("Engine · Off")).toBeInTheDocument();

    emit({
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
    });

    expect(screen.getByText("Refused")).toBeInTheDocument();
    expect(screen.getByText("Engine · Refused")).toBeInTheDocument();

    emit({
      builtInEngine: true,
      slskd: { state: "logged_in", listenPort: 50399 },
      currentRun: null,
      paused: false,
      errors: [],
    });
    expect(screen.getByText("Logged in")).toBeInTheDocument();
    expect(screen.getByText("Listen port 50399")).toBeInTheDocument();
    expect(screen.getByText("Engine · Logged in")).toBeInTheDocument();

    emit(DISABLED_ENGINE_STATUS);
    expect(await screen.findByText("Built-in engine is off")).toBeInTheDocument();
    expect(screen.getByText("Engine · Off")).toBeInTheDocument();
  });
});
