import { StrictMode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import {
  ApiRequestError,
  SpotifyRedirectError,
  setAdaptersForTest,
  type AppAdapters,
  type DesktopShell,
  type EngineStatus,
  type LibraryAdapter,
  type LibraryEvent,
  type LibraryOrganizer,
  type LibraryRootConfig,
  type OpenAtLoginStatus,
  type SoulseekAccountStatus,
  type SyncApi,
} from "../adapters";
import { useEngineStore } from "../stores/engineStore";
import { useLibraryStore } from "../stores/libraryStore";
import { useToastStore } from "../stores/toastStore";
import { DISABLED_ENGINE_STATUS } from "../types/engine";
import { fakeOrganizer } from "../test/fakeOrganizer";
import { fakeProviderShell, NO_PROVIDER_CREDENTIALS } from "../test/fakeProviderShell";
import { SettingsPage } from "./SettingsPage";

function makeFakeDesktopShell(
  initialConfig: LibraryRootConfig,
  overrides: Partial<DesktopShell> = {}
) {
  let config: LibraryRootConfig = { ...initialConfig };
  const getLibraryRootConfig = vi.fn(async () => ({ ...config }));
  const setLibraryRoot = vi.fn(async (path: string) => {
    config = { ...config, destRoot: path, destAvailable: true };
  });
  const setShareRoot = vi.fn(async (path: string | null) => {
    config = { ...config, shareRoot: path };
  });
  const pickFolder = vi.fn(async (): Promise<string | null> => null);

  const shell: DesktopShell = {
    pickFolder,
    revealInFinder: vi.fn(async () => {}),
    getLibraryRootConfig,
    setLibraryRoot,
    setShareRoot,
    getEngineStatus: vi.fn(async () => DISABLED_ENGINE_STATUS),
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
    ...overrides,
  };

  return {
    shell,
    setConfig(next: LibraryRootConfig) {
      config = { ...next };
    },
    mocks: { getLibraryRootConfig, setLibraryRoot, setShareRoot, pickFolder },
  };
}

function mountSettings(
  desktopShell: DesktopShell,
  listRoots = vi.fn(async () => []),
  organizer: LibraryOrganizer = fakeOrganizer()
) {
  const library: LibraryAdapter = {
    kind: "tauri",
    listRoots,
    listPlaylists: vi.fn(async () => []),
    getPlaylist: vi.fn(),
    getTrack: vi.fn(),
    searchTracks: vi.fn(async () => []),
    rescan: vi.fn(async () => ({ playlists: 0, tracks: 0 })),
    getStreamUrl: vi.fn(async () => ""),
    getArtworkUrl: vi.fn(async () => ""),
    getWaveform: vi.fn(async () => ({ status: "unavailable" as const })),
  };
  const syncApi = {
    getSettings: vi.fn(async () => {
      throw new ApiRequestError(500, "The sync engine is not answering");
    }),
  } as unknown as SyncApi;

  const adapters: AppAdapters = {
    library,
    desktopShell,
    organizer,
    syncApi,
  };
  setAdaptersForTest(adapters);

  return render(
    <MemoryRouter>
      <SettingsPage />
    </MemoryRouter>
  );
}

beforeEach(() => {
  useToastStore.getState().clear();
  useLibraryStore.setState({
    roots: [],
    selectedRootKey: "dest",
    playlists: [],
    loadingRoots: false,
    loadingPlaylists: false,
    rescanning: false,
    error: null,
    initialized: false,
  });
});

afterEach(() => {
  cleanup();
  useEngineStore.getState().reset();
  setAdaptersForTest(null);
});

describe("SettingsPage explicit library roots", () => {
  it("renders an explicit unset state when no dest root or share root is configured", async () => {
    const { shell } = makeFakeDesktopShell({
      destRoot: null,
      shareRoot: null,
      destAvailable: false,
    });
    const { container } = mountSettings(shell);

    expect(await screen.findByText("Dest Root Not Set")).toBeInTheDocument();

    const destInput = screen.getByLabelText("Dest Root") as HTMLInputElement;
    const shareInput = screen.getByLabelText("Share Root (Optional)") as HTMLInputElement;
    expect(destInput.value).toBe("");
    expect(destInput.placeholder).toBe("Not set");
    expect(shareInput.value).toBe("");
    expect(shareInput.placeholder).toBe("Not set");
    expect(screen.getByText(/Not set\. Choose a folder to configure your dest root/i)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Clear share root" })).toBeDisabled();
    expect(container.textContent ?? "").not.toMatch(/\bssd\b/i);
    expect(container.textContent ?? "").not.toContain("/Volumes/");
  });

  it("renders no Docker card, backend URL field, restart banner or folder form, with the engine off or on", async () => {
    for (const engine of [DISABLED_ENGINE_STATUS, ENGINE_ON]) {
      const { shell } = makeFakeDesktopShell(
        { destRoot: "/Users/test/Music/SoulSync", shareRoot: null, destAvailable: true },
        {
          getEngineStatus: vi.fn(async () => engine),
          getEngineSettings: vi.fn(async () => ({ builtInEngine: engine.builtInEngine })),
        }
      );
      const { container, unmount } = mountSettings(shell);
      await screen.findByText("Dest Root Available");
      await waitFor(() => expect(shell.getEngineStatus).toHaveBeenCalled());

      expect(container.textContent ?? "").not.toMatch(/docker|container/i);
      expect(screen.queryByRole("button", { name: /Start Stack|Rebuild|Stop Stack/i })).toBeNull();
      expect(screen.queryByLabelText("Sync Backend API URL")).toBeNull();
      expect(screen.queryByText(/Compose Project Folder/i)).toBeNull();
      expect(screen.queryByRole("button", { name: /Apply & Restart Stack/i })).toBeNull();
      expect(screen.queryByLabelText(/Staging|Final|Share Directory/i)).toBeNull();
      expect(screen.getByRole("region", { name: /Built-in engine/i })).toBeInTheDocument();
      expect(screen.getByLabelText("Dest Root")).toBeInTheDocument();

      unmount();
      cleanup();
      useEngineStore.getState().reset();
    }
  });

  it("shows Dest Root Available when destAvailable is true and Dest Root Unavailable when false", async () => {
    const available = makeFakeDesktopShell({
      destRoot: "/Users/test/Music/SoulSync",
      shareRoot: "/Users/test/Music/Shared",
      destAvailable: true,
    });
    const first = mountSettings(available.shell);

    expect(await screen.findByText("Dest Root Available")).toBeInTheDocument();
    expect((screen.getByLabelText("Dest Root") as HTMLInputElement).value).toBe(
      "/Users/test/Music/SoulSync"
    );
    expect((screen.getByLabelText("Share Root (Optional)") as HTMLInputElement).value).toBe(
      "/Users/test/Music/Shared"
    );
    expect(screen.getByRole("button", { name: "Clear share root" })).toBeEnabled();
    expect(first.container.textContent ?? "").not.toMatch(/\bssd\b/i);

    first.unmount();

    const unavailable = makeFakeDesktopShell({
      destRoot: "/Volumes/MusicDrive/SoulSync",
      shareRoot: null,
      destAvailable: false,
    });
    const second = mountSettings(unavailable.shell);

    expect(await screen.findByText("Dest Root Unavailable")).toBeInTheDocument();
    expect((screen.getByLabelText("Dest Root") as HTMLInputElement).value).toBe(
      "/Volumes/MusicDrive/SoulSync"
    );
    expect(screen.getByText(/Dest root is unavailable/i)).toBeInTheDocument();
    expect(second.container.textContent ?? "").not.toMatch(/\bssd\b/i);
  });

  it("lets the user choose a share root via the folder picker and clear it again", async () => {
    const { shell, mocks } = makeFakeDesktopShell({
      destRoot: "/Users/test/Music/SoulSync",
      shareRoot: null,
      destAvailable: true,
    });
    mocks.pickFolder.mockResolvedValueOnce("/Users/test/Music/Archive");
    const listRoots = vi.fn(async () => []);
    mountSettings(shell, listRoots);

    expect(await screen.findByText("Dest Root Available")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Clear share root" })).toBeDisabled();

    fireEvent.click(screen.getByRole("button", { name: "Choose share root folder" }));

    await waitFor(() => {
      expect(mocks.setShareRoot).toHaveBeenCalledWith("/Users/test/Music/Archive");
    });
    await waitFor(() => {
      expect((screen.getByLabelText("Share Root (Optional)") as HTMLInputElement).value).toBe(
        "/Users/test/Music/Archive"
      );
    });
    expect(screen.getByRole("button", { name: "Clear share root" })).toBeEnabled();
    expect(listRoots).toHaveBeenCalled();

    fireEvent.click(screen.getByRole("button", { name: "Clear share root" }));

    await waitFor(() => {
      expect(mocks.setShareRoot).toHaveBeenLastCalledWith(null);
    });
    await waitFor(() => {
      expect((screen.getByLabelText("Share Root (Optional)") as HTMLInputElement).value).toBe("");
    });
    expect(screen.getByRole("button", { name: "Clear share root" })).toBeDisabled();
  });

  it("keeps desktop root path fields read-only with no Apply buttons and surfaces backend errors", async () => {
    const { shell, mocks } = makeFakeDesktopShell({
      destRoot: "/Users/test/Music/SoulSync",
      shareRoot: null,
      destAvailable: true,
    });
    mountSettings(shell);

    expect(await screen.findByText("Dest Root Available")).toBeInTheDocument();

    const destInput = screen.getByLabelText("Dest Root") as HTMLInputElement;
    const shareInput = screen.getByLabelText("Share Root (Optional)") as HTMLInputElement;
    expect(destInput).toHaveAttribute("readonly");
    expect(shareInput).toHaveAttribute("readonly");
    expect(screen.queryByRole("button", { name: /apply dest root/i })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /apply share root/i })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /^apply$/i })).not.toBeInTheDocument();

    mocks.pickFolder.mockResolvedValueOnce("/Users/test/Music/Missing");
    mocks.setShareRoot.mockRejectedValueOnce(new Error("Selected folder does not exist"));
    fireEvent.click(screen.getByRole("button", { name: "Choose share root folder" }));

    await waitFor(() => {
      expect(
        useToastStore
          .getState()
          .toasts.some(
            (t) => t.tone === "error" && t.message.includes("Selected folder does not exist")
          )
      ).toBe(true);
    });

    mocks.pickFolder.mockResolvedValueOnce("/Volumes/OfflineDrive/SoulSync");
    mocks.setLibraryRoot.mockRejectedValueOnce(new Error("External volume is not currently mounted"));
    fireEvent.click(screen.getByRole("button", { name: "Choose dest root folder" }));

    await waitFor(() => {
      expect(
        useToastStore
          .getState()
          .toasts.some(
            (t) =>
              t.tone === "error" &&
              t.message.includes("External volume is not currently mounted")
          )
      ).toBe(true);
    });
  });

  it("refreshes displayed roots when a rescan library event arrives", async () => {
    const { shell, setConfig } = makeFakeDesktopShell({
      destRoot: "/Users/test/Music/SoulSync",
      shareRoot: null,
      destAvailable: true,
    });
    const listeners = new Set<(event: LibraryEvent) => void>();
    const organizer = {
      subscribe: (listener: (event: LibraryEvent) => void) => {
        listeners.add(listener);
        return () => {
          listeners.delete(listener);
        };
      },
    } as unknown as LibraryOrganizer;

    mountSettings(shell, vi.fn(async () => []), organizer);

    expect(await screen.findByText("Dest Root Available")).toBeInTheDocument();
    expect((screen.getByLabelText("Share Root (Optional)") as HTMLInputElement).value).toBe("");
    expect(screen.getByRole("button", { name: "Clear share root" })).toBeDisabled();

    setConfig({
      destRoot: "/Users/test/Music/SoulSync",
      shareRoot: "/Users/test/Music/Archive",
      destAvailable: true,
    });
    act(() => {
      for (const listener of listeners) {
        listener({
          type: "changed",
          change: { reason: "rescan", track_ids: [], folder_ids: [], tracks: [] },
        });
      }
    });

    await waitFor(() => {
      expect((screen.getByLabelText("Share Root (Optional)") as HTMLInputElement).value).toBe(
        "/Users/test/Music/Archive"
      );
    });
    expect(screen.getByRole("button", { name: "Clear share root" })).toBeEnabled();
  });

  it("lets the user choose a dest root from the unset state via the folder picker", async () => {
    const { shell, mocks } = makeFakeDesktopShell({
      destRoot: null,
      shareRoot: null,
      destAvailable: false,
    });
    mocks.pickFolder.mockResolvedValueOnce("/Users/test/Music/SoulSync");
    const listRoots = vi.fn(async () => []);
    mountSettings(shell, listRoots);

    expect(await screen.findByText("Dest Root Not Set")).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Choose dest root folder" }));

    await waitFor(() => {
      expect(mocks.setLibraryRoot).toHaveBeenCalledWith("/Users/test/Music/SoulSync");
    });
    expect(await screen.findByText("Dest Root Available")).toBeInTheDocument();
    expect((screen.getByLabelText("Dest Root") as HTMLInputElement).value).toBe(
      "/Users/test/Music/SoulSync"
    );
    expect(listRoots).toHaveBeenCalled();
  });
});

function makeEngineDesktopShell(options: {
  initialStatus?: EngineStatus;
  initialAccount?: SoulseekAccountStatus;
  onSetBuiltInEngine?: (enabled: boolean) => Promise<EngineStatus>;
  onSetSoulseekCredentials?: (username: string, password: string) => Promise<EngineStatus>;
} = {}) {
  let currentStatus: EngineStatus = options.initialStatus ?? DISABLED_ENGINE_STATUS;
  let account: SoulseekAccountStatus = options.initialAccount ?? {
    username: null,
    passwordConfigured: false,
  };
  const statusListeners = new Set<(status: EngineStatus) => void>();

  const emitStatus = (next: EngineStatus) => {
    currentStatus = next;
    act(() => {
      for (const listener of statusListeners) listener(next);
    });
  };

  const getEngineStatus = vi.fn(async () => currentStatus);
  const getEngineSettings = vi.fn(async () => ({ builtInEngine: currentStatus.builtInEngine }));
  const subscribeEngineStatus = vi.fn((listener: (status: EngineStatus) => void) => {
    statusListeners.add(listener);
    return () => {
      statusListeners.delete(listener);
    };
  });
  const setBuiltInEngine = vi.fn(async (enabled: boolean) => {
    const next = options.onSetBuiltInEngine
      ? await options.onSetBuiltInEngine(enabled)
      : enabled
        ? ({
            builtInEngine: true,
            slskd: { state: "starting" },
            currentRun: null,
            paused: false,
            errors: [],
          } satisfies EngineStatus)
        : DISABLED_ENGINE_STATUS;
    currentStatus = next;
    return next;
  });
  const getSoulseekAccountStatus = vi.fn(async () => ({ ...account }));
  const setSoulseekCredentials = vi.fn(async (username: string, password: string) => {
    const next = options.onSetSoulseekCredentials
      ? await options.onSetSoulseekCredentials(username, password)
      : currentStatus;
    account = { username: username.trim(), passwordConfigured: true };
    currentStatus = next;
    return next;
  });

  const { shell } = makeFakeDesktopShell(
    {
      destRoot: "/Users/test/Music/SoulSync",
      shareRoot: null,
      destAvailable: true,
    },
    {
      getEngineStatus,
      subscribeEngineStatus,
      getEngineSettings,
      setBuiltInEngine,
      getSoulseekAccountStatus,
      setSoulseekCredentials,
    }
  );

  return {
    shell,
    emitStatus,
    mocks: {
      getEngineStatus,
      subscribeEngineStatus,
      getEngineSettings,
      setBuiltInEngine,
      getSoulseekAccountStatus,
      setSoulseekCredentials,
    },
  };
}

describe("SettingsPage built-in engine and Soulseek account", () => {
  it("renders the experimental Built-in engine switch off by default, toggles on through starting to logged in with listen port, and toggles off again", async () => {
    const { shell, emitStatus, mocks } = makeEngineDesktopShell();
    mountSettings(shell);

    const card = await screen.findByRole("region", { name: /Built-in engine/i });
    expect(within(card).getByText(/Experimental/i)).toBeInTheDocument();

    const engineSwitch = within(card).getByRole("switch", { name: /Built-in engine/i });
    await waitFor(() => expect(engineSwitch).toBeEnabled());
    expect(engineSwitch).toHaveAttribute("aria-checked", "false");
    expect(within(card).getByText("Disabled")).toBeInTheDocument();

    fireEvent.click(engineSwitch);
    await waitFor(() => expect(mocks.setBuiltInEngine).toHaveBeenCalledWith(true));
    expect(engineSwitch).toHaveAttribute("aria-checked", "true");
    expect(within(card).getByText("Starting")).toBeInTheDocument();
    expect(within(card).getByText(/Starting the slskd helper/i)).toBeInTheDocument();

    emitStatus({
      builtInEngine: true,
      slskd: { state: "connecting" },
      currentRun: null,
      paused: false,
      errors: [],
    });
    expect(within(card).getByText("Connecting")).toBeInTheDocument();
    expect(within(card).getByText(/connecting to Soulseek/i)).toBeInTheDocument();

    emitStatus({
      builtInEngine: true,
      slskd: { state: "disconnected", sinceUnixSecs: 1733530000 },
      currentRun: null,
      paused: false,
      errors: [],
    });
    expect(within(card).getByText("Disconnected")).toBeInTheDocument();
    expect(
      within(card).getByText(/Disconnected from Soulseek; retrying since \d{2}:\d{2}:\d{2}/i)
    ).toBeInTheDocument();

    emitStatus({
      builtInEngine: true,
      slskd: { state: "logged_in", listenPort: 50312 },
      currentRun: null,
      paused: false,
      errors: [],
    });
    expect(within(card).getByText("Logged in")).toBeInTheDocument();
    expect(within(card).getByText("Listen port 50312")).toBeInTheDocument();

    emitStatus({
      builtInEngine: true,
      slskd: {
        state: "restarting",
        attempt: 2,
        reason: {
          code: "slskd_unavailable",
          message: "The slskd helper is unavailable: exited with status 1.",
          detail: "exited with status 1",
        },
      },
      currentRun: null,
      paused: false,
      errors: [],
    });
    expect(within(card).getByText("Restarting")).toBeInTheDocument();
    expect(within(card).getByText(/attempt 2/i)).toBeInTheDocument();

    fireEvent.click(engineSwitch);
    await waitFor(() => expect(mocks.setBuiltInEngine).toHaveBeenLastCalledWith(false));
    expect(engineSwitch).toHaveAttribute("aria-checked", "false");
    expect(within(card).getByText("Disabled")).toBeInTheDocument();
  });

  it("renders every refusal reason and failed start clearly in EngineStatus", async () => {
    const cases: Array<{
      label: string;
      status: EngineStatus;
      expectedBadge: string;
      expectedPattern: RegExp;
    }> = [
      {
        label: "another slskd running",
        status: {
          builtInEngine: true,
          slskd: {
            state: "refused",
            reason: {
              code: "other_slskd_running",
              message:
                "Another slskd process is already running on this Mac (pid 4242). Stop it before using the built-in engine.",
              detail: "pid 4242",
            },
          },
          currentRun: null,
          paused: false,
          errors: [],
        },
        expectedBadge: "Refused",
        expectedPattern: /Another slskd process is already running.*pid 4242/i,
      },
      {
        label: "credentials missing",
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
        expectedPattern: /Soulseek username and password/i,
      },
      {
        label: "helper missing",
        status: {
          builtInEngine: true,
          slskd: {
            state: "refused",
            reason: {
              code: "helper_binary_missing",
              message:
                "The slskd helper binary is missing or not executable: /missing/slskd.",
              detail: "/missing/slskd",
            },
          },
          currentRun: null,
          paused: false,
          errors: [],
        },
        expectedBadge: "Refused",
        expectedPattern: /slskd helper binary.*\/missing\/slskd/i,
      },
      {
        label: "failed start",
        status: {
          builtInEngine: true,
          slskd: {
            state: "failed",
            reason: {
              code: "slskd_unavailable",
              message: "The slskd helper is unavailable: exited with status 1.",
              detail: "exited with status 1",
            },
          },
          currentRun: null,
          paused: false,
          errors: [],
        },
        expectedBadge: "Failed",
        expectedPattern: /slskd helper.*exited with status 1/i,
      },
    ];

    for (const testCase of cases) {
      const { shell } = makeEngineDesktopShell({ initialStatus: testCase.status });
      const view = mountSettings(shell);
      const card = await screen.findByRole("region", { name: /Built-in engine/i });
      const statusBox = await within(card).findByRole("status");

      expect(within(statusBox).getByText(testCase.expectedBadge)).toBeInTheDocument();
      expect(within(statusBox).getByText(testCase.expectedPattern)).toBeInTheDocument();

      view.unmount();
      useEngineStore.getState().reset();
    }
  });

  it("surfaces errors from toggling Built-in engine and rejects blank Soulseek form inputs without calling IPC", async () => {
    const { shell, mocks } = makeEngineDesktopShell({
      onSetBuiltInEngine: async () => {
        throw new Error("supervisor thread spawn failed");
      },
    });
    mountSettings(shell);

    const card = await screen.findByRole("region", { name: /Built-in engine/i });
    const engineSwitch = within(card).getByRole("switch", { name: /Built-in engine/i });
    await waitFor(() => expect(engineSwitch).toBeEnabled());

    fireEvent.click(engineSwitch);
    expect(await within(card).findByText("supervisor thread spawn failed")).toBeInTheDocument();

    fireEvent.click(within(card).getByRole("button", { name: /Save Soulseek account/i }));
    expect(within(card).getByText("Soulseek username is required.")).toBeInTheDocument();
    expect(mocks.setSoulseekCredentials).not.toHaveBeenCalled();

    fireEvent.change(within(card).getByLabelText(/Soulseek username/i), {
      target: { value: "crate_digger" },
    });
    fireEvent.click(within(card).getByRole("button", { name: /Save Soulseek account/i }));
    expect(within(card).getByText("Soulseek password is required.")).toBeInTheDocument();
    expect(mocks.setSoulseekCredentials).not.toHaveBeenCalled();
  });

  it("renders the Soulseek account form with no stored password, saves credentials, clears the password field, and never reveals the secret", async () => {
    const secretPassword = "very-secret-test-password-999";
    const { shell, mocks } = makeEngineDesktopShell({
      initialAccount: { username: null, passwordConfigured: false },
    });
    const { container } = mountSettings(shell);

    const card = await screen.findByRole("region", { name: /Built-in engine/i });
    expect(await within(card).findByText("No password saved")).toBeInTheDocument();

    const usernameInput = within(card).getByLabelText(/Soulseek username/i) as HTMLInputElement;
    const passwordInput = within(card).getByLabelText(/Soulseek password/i) as HTMLInputElement;
    expect(usernameInput.value).toBe("");
    expect(passwordInput.type).toBe("password");
    expect(passwordInput.value).toBe("");

    fireEvent.change(usernameInput, { target: { value: "crate_digger" } });
    fireEvent.change(passwordInput, { target: { value: secretPassword } });
    fireEvent.click(within(card).getByRole("button", { name: /Save Soulseek account/i }));

    await waitFor(() =>
      expect(mocks.setSoulseekCredentials).toHaveBeenCalledWith("crate_digger", secretPassword)
    );
    expect(await within(card).findByText("Password saved")).toBeInTheDocument();
    expect(usernameInput.value).toBe("crate_digger");
    expect(passwordInput.value).toBe("");
    expect(container.textContent ?? "").not.toContain(secretPassword);
  });

  it("renders the Soulseek account form with a stored password without showing its value", async () => {
    const { shell } = makeEngineDesktopShell({
      initialAccount: { username: "saved_dj", passwordConfigured: true },
    });
    mountSettings(shell);

    const card = await screen.findByRole("region", { name: /Built-in engine/i });
    expect(await within(card).findByText("Password saved")).toBeInTheDocument();

    const usernameInput = within(card).getByLabelText(/Soulseek username/i) as HTMLInputElement;
    const passwordInput = within(card).getByLabelText(/Soulseek password/i) as HTMLInputElement;
    expect(usernameInput.value).toBe("saved_dj");
    expect(passwordInput.type).toBe("password");
    expect(passwordInput.value).toBe("");
  });

  it("keeps Built-in engine controls free of stack control and root guard words while a refusal is shown", async () => {
    const blockedControlRe =
      /sync stack|start stack|stop stack|containers?\b|rebuild|eject|library folder|change folder|choose folder|browse folders/i;
    const rootMentionRe = /(?:^|[^a-z0-9])(?:dest|share|library)[\s_-]*roots?/i;

    const { shell } = makeEngineDesktopShell({
      initialStatus: {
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
      },
    });
    mountSettings(shell);

    const card = await screen.findByRole("region", { name: /Built-in engine/i });
    expect(await within(card).findByText("Refused")).toBeInTheDocument();

    const engineSwitch = within(card).getByRole("switch", { name: /Built-in engine/i });
    const saveButton = within(card).getByRole("button", { name: /Save Soulseek account/i });
    for (const control of [engineSwitch, saveButton]) {
      const combined = `${control.getAttribute("aria-label") ?? ""} ${control.textContent ?? ""}`;
      expect(combined).not.toMatch(blockedControlRe);
      expect(combined).not.toMatch(rootMentionRe);
    }

    for (const heading of card.querySelectorAll("h2, h3, h4, label")) {
      expect(heading.textContent ?? "").not.toMatch(blockedControlRe);
      expect(heading.textContent ?? "").not.toMatch(rootMentionRe);
    }
  });
});

const ENGINE_ON: EngineStatus = {
  builtInEngine: true,
  slskd: { state: "stopped" },
  currentRun: null,
  paused: false,
  errors: [],
};

const APP_SAVED = {
  ...NO_PROVIDER_CREDENTIALS,
  spotifyClientIdConfigured: true,
  spotifyClientSecretConfigured: true,
};
const CONNECTED = { ...APP_SAVED, spotifyConnected: true };

function makeAccountsShell(overrides: Partial<DesktopShell> = {}) {
  return makeFakeDesktopShell(
    { destRoot: null, shareRoot: null, destAvailable: false },
    {
      getEngineStatus: vi.fn(async () => ENGINE_ON),
      getEngineSettings: vi.fn(async () => ({ builtInEngine: true })),
      ...overrides,
    }
  ).shell;
}

async function findAccountsPanel() {
  const panel = await screen.findByRole("region", { name: "External source accounts" });
  await within(panel).findByText("Account: Not connected").catch(async () => {
    await within(panel).findByText("Account: Connected");
  });
  return panel;
}

function type(label: string, value: string) {
  fireEvent.change(screen.getByLabelText(label), { target: { value } });
}

function click(name: string) {
  fireEvent.click(screen.getByRole("button", { name }));
}

async function flush(ms = 0) {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(ms);
  });
}

const DOCK_LABEL = "Hide the Dock icon while the window is closed";

describe("SettingsPage Dock icon setting", () => {
  /** A shell whose Dock icon setting lives in `saved.hide`. */
  function dockShell(engine: EngineStatus, saved: { hide: boolean }, overrides: Partial<DesktopShell> = {}) {
    return makeFakeDesktopShell(
      { destRoot: "/Users/test/Music/SoulSync", shareRoot: null, destAvailable: true },
      {
        getEngineStatus: vi.fn(async () => engine),
        getEngineSettings: vi.fn(async () => ({ builtInEngine: engine.builtInEngine })),
        getHideDockIconWhenClosed: vi.fn(async () => saved.hide),
        setHideDockIconWhenClosed: vi.fn(async (hide: boolean) => {
          saved.hide = hide;
        }),
        ...overrides,
      }
    ).shell;
  }

  it("shows the checkbox off by default and saves each change, with the engine off or on", async () => {
    for (const engine of [DISABLED_ENGINE_STATUS, ENGINE_ON]) {
      const saved = { hide: false };
      const shell = dockShell(engine, saved);
      const { unmount } = mountSettings(shell);

      const checkbox = (await screen.findByLabelText(DOCK_LABEL)) as HTMLInputElement;
      expect(checkbox.type).toBe("checkbox");
      await waitFor(() => expect(checkbox.disabled).toBe(false));
      expect(checkbox.checked).toBe(false);
      expect(shell.setHideDockIconWhenClosed).not.toHaveBeenCalled();

      fireEvent.click(checkbox);
      await waitFor(() => expect(checkbox.checked).toBe(true));
      expect(shell.setHideDockIconWhenClosed).toHaveBeenLastCalledWith(true);
      expect(saved.hide).toBe(true);

      fireEvent.click(checkbox);
      await waitFor(() => expect(checkbox.checked).toBe(false));
      expect(shell.setHideDockIconWhenClosed).toHaveBeenLastCalledWith(false);
      expect(saved.hide).toBe(false);

      unmount();
      cleanup();
      useEngineStore.getState().reset();
    }
  });

  it("shows the saved value after the page opens again, with the engine off or on", async () => {
    for (const engine of [DISABLED_ENGINE_STATUS, ENGINE_ON]) {
      const saved = { hide: true };
      const shell = dockShell(engine, saved);
      const { unmount } = mountSettings(shell);
      const checkbox = (await screen.findByLabelText(DOCK_LABEL)) as HTMLInputElement;
      await waitFor(() => expect(checkbox.checked).toBe(true));
      expect(shell.setHideDockIconWhenClosed).not.toHaveBeenCalled();

      unmount();
      cleanup();
      useEngineStore.getState().reset();
    }
  });

  it("says what the setting does without naming the engine, with the engine off or on", async () => {
    for (const engine of [DISABLED_ENGINE_STATUS, ENGINE_ON]) {
      const shell = dockShell(engine, { hide: false });
      const { unmount } = mountSettings(shell);
      const checkbox = await screen.findByLabelText(DOCK_LABEL);
      await waitFor(() => expect(shell.getEngineStatus).toHaveBeenCalled());

      const row = checkbox.closest("[data-testid='dock-icon-setting']");
      expect(row).not.toBeNull();
      const text = row?.textContent ?? "";
      expect(text).toContain(DOCK_LABEL);
      expect(text).toContain("menu bar");
      expect(text).toContain("Open SoulSync");
      expect(text).not.toMatch(/engine|docker|container|sync stack/i);

      unmount();
      cleanup();
      useEngineStore.getState().reset();
    }
  });

  it("keeps the old value and shows the error when the save fails", async () => {
    const saved = { hide: false };
    const shell = dockShell(DISABLED_ENGINE_STATUS, saved, {
      setHideDockIconWhenClosed: vi.fn(async () => {
        throw new Error("settings database is locked");
      }),
    });
    mountSettings(shell);
    const checkbox = (await screen.findByLabelText(DOCK_LABEL)) as HTMLInputElement;
    await waitFor(() => expect(checkbox.disabled).toBe(false));

    fireEvent.click(checkbox);

    expect(await screen.findByText(/settings database is locked/)).toBeInTheDocument();
    expect(checkbox.checked).toBe(false);
    expect(checkbox.disabled).toBe(false);
  });

  it("leaves the checkbox off and says so when the saved value cannot be read", async () => {
    const shell = dockShell(DISABLED_ENGINE_STATUS, { hide: false }, {
      getHideDockIconWhenClosed: vi.fn(async () => {
        throw new Error("Invalid Dock icon setting");
      }),
    });
    mountSettings(shell);
    const checkbox = (await screen.findByLabelText(DOCK_LABEL)) as HTMLInputElement;

    expect(await screen.findByText(/Invalid Dock icon setting/)).toBeInTheDocument();
    expect(checkbox.checked).toBe(false);
  });

  it("takes one click at a time while a save is running", async () => {
    let finish: () => void = () => {};
    const shell = dockShell(DISABLED_ENGINE_STATUS, { hide: false }, {
      setHideDockIconWhenClosed: vi.fn(
        () =>
          new Promise<void>((resolve) => {
            finish = resolve;
          })
      ),
    });
    mountSettings(shell);
    const checkbox = (await screen.findByLabelText(DOCK_LABEL)) as HTMLInputElement;
    await waitFor(() => expect(checkbox.disabled).toBe(false));

    fireEvent.click(checkbox);
    await waitFor(() => expect(checkbox.disabled).toBe(true));
    fireEvent.click(checkbox);
    expect(shell.setHideDockIconWhenClosed).toHaveBeenCalledTimes(1);

    await act(async () => finish());
    await waitFor(() => expect(checkbox.disabled).toBe(false));
    expect(checkbox.checked).toBe(true);
  });
});

const LOGIN_LABEL = "Open at login";
const APPROVAL_TEXT = "macOS needs your approval in System Settings, Login Items";
const ALL_LOGIN_STATUSES: OpenAtLoginStatus[] = [
  "notRegistered",
  "enabled",
  "requiresApproval",
  "notFound",
];

describe("SettingsPage Open at login", () => {
  /** A shell whose login item status lives in `item.status`, as the recording fake keeps it. */
  function loginShell(
    engine: EngineStatus,
    item: { status: OpenAtLoginStatus; afterEnable?: OpenAtLoginStatus },
    overrides: Partial<DesktopShell> = {}
  ) {
    return makeFakeDesktopShell(
      { destRoot: "/Users/test/Music/SoulSync", shareRoot: null, destAvailable: true },
      {
        getEngineStatus: vi.fn(async () => engine),
        getEngineSettings: vi.fn(async () => ({ builtInEngine: engine.builtInEngine })),
        getOpenAtLogin: vi.fn(async () => item.status),
        setOpenAtLogin: vi.fn(async (enabled: boolean) => {
          item.status = enabled ? (item.afterEnable ?? "enabled") : "notRegistered";
          return item.status;
        }),
        openLoginItemsSettings: vi.fn(async () => {}),
        getOnboardingDue: vi.fn(async () => false),
        completeOnboarding: vi.fn(async () => {}),
        getDataFolderOverrideActive: vi.fn(async () => false),
        ...overrides,
      }
    ).shell;
  }

  function resetPage(unmount: () => void) {
    unmount();
    cleanup();
    useEngineStore.getState().reset();
  }

  async function findToggle() {
    const toggle = (await screen.findByLabelText(LOGIN_LABEL)) as HTMLInputElement;
    await waitFor(() => expect(toggle.disabled).toBe(false));
    return toggle;
  }

  function loginRow() {
    const row = screen.getByTestId("open-at-login-setting");
    return { row, text: row.textContent ?? "" };
  }

  const EXPECTED: Record<OpenAtLoginStatus, { checked: boolean; status: string }> = {
    notRegistered: { checked: false, status: "Off" },
    notFound: { checked: false, status: "Off" },
    enabled: { checked: true, status: "On" },
    requiresApproval: { checked: true, status: "Waiting for approval" },
  };

  it("shows each status, with the System Settings button only in requires approval, with the engine off or on", async () => {
    for (const engine of [DISABLED_ENGINE_STATUS, ENGINE_ON]) {
      for (const status of ALL_LOGIN_STATUSES) {
        const shell = loginShell(engine, { status });
        const { unmount } = mountSettings(shell);
        const toggle = await findToggle();
        await waitFor(() => expect(toggle.checked).toBe(EXPECTED[status].checked));

        const { row, text } = loginRow();
        expect(within(row).getByTestId("open-at-login-status").textContent).toBe(
          EXPECTED[status].status
        );
        const button = within(row).queryByRole("button", { name: "Open System Settings" });
        if (status === "requiresApproval") {
          expect(text).toContain(APPROVAL_TEXT);
          expect(button).not.toBeNull();
        } else {
          expect(text).not.toContain(APPROVAL_TEXT);
          expect(button).toBeNull();
        }
        // notFound is a bundle that never registered, not a misplaced app.
        expect(text).not.toMatch(/Applications/);
        expect(text).toContain("SoulSync starts in the menu bar when you log in to this Mac.");
        expect(text).not.toMatch(/engine|docker|container/i);
        expect(shell.setOpenAtLogin).not.toHaveBeenCalled();

        resetPage(unmount);
      }
    }
  });

  it("turns Open at login on and off and shows the status macOS returns", async () => {
    for (const start of ["notFound", "notRegistered"] as const) {
      const item: { status: OpenAtLoginStatus } = { status: start };
      const shell = loginShell(DISABLED_ENGINE_STATUS, item);
      const { unmount } = mountSettings(shell);
      const toggle = await findToggle();
      expect(toggle.checked).toBe(false);

      fireEvent.click(toggle);
      await waitFor(() => expect(toggle.checked).toBe(true));
      expect(shell.setOpenAtLogin).toHaveBeenLastCalledWith(true);
      expect(within(loginRow().row).getByTestId("open-at-login-status").textContent).toBe("On");

      fireEvent.click(toggle);
      await waitFor(() => expect(toggle.checked).toBe(false));
      expect(shell.setOpenAtLogin).toHaveBeenLastCalledWith(false);
      expect(item.status).toBe("notRegistered");

      resetPage(unmount);
    }
  });

  it("asks for approval when macOS holds the login item, and the button opens System Settings", async () => {
    const shell = loginShell(ENGINE_ON, { status: "notFound", afterEnable: "requiresApproval" });
    mountSettings(shell);
    const toggle = await findToggle();
    expect(loginRow().text).not.toContain(APPROVAL_TEXT);

    fireEvent.click(toggle);

    const button = await screen.findByRole("button", { name: "Open System Settings" });
    expect(toggle.checked).toBe(true);
    expect(loginRow().text).toContain(APPROVAL_TEXT);
    fireEvent.click(button);
    expect(shell.openLoginItemsSettings).toHaveBeenCalledTimes(1);
  });

  it("reads the status again when the window gets focus, so an approval shows", async () => {
    const item: { status: OpenAtLoginStatus } = { status: "requiresApproval" };
    const shell = loginShell(DISABLED_ENGINE_STATUS, item);
    mountSettings(shell);
    await screen.findByRole("button", { name: "Open System Settings" });

    item.status = "enabled";
    act(() => {
      window.dispatchEvent(new Event("focus"));
    });

    await waitFor(() =>
      expect(within(loginRow().row).getByTestId("open-at-login-status").textContent).toBe("On")
    );
    expect(screen.queryByRole("button", { name: "Open System Settings" })).toBeNull();
  });

  it("keeps the old status and shows the error when macOS refuses", async () => {
    const shell = loginShell(DISABLED_ENGINE_STATUS, { status: "notFound" }, {
      setOpenAtLogin: vi.fn(async () => {
        throw new Error("macOS did not turn on Open at login (SMAppService error 3)");
      }),
    });
    mountSettings(shell);
    const toggle = await findToggle();

    fireEvent.click(toggle);

    expect(await screen.findByText(/SMAppService error 3/)).toBeInTheDocument();
    expect(toggle.checked).toBe(false);
    expect(within(loginRow().row).getByTestId("open-at-login-status").textContent).toBe("Off");
  });

  it("shows the error and keeps the toggle off when the status cannot be read", async () => {
    const shell = loginShell(DISABLED_ENGINE_STATUS, { status: "enabled" }, {
      getOpenAtLogin: vi.fn(async () => {
        throw new Error("Invalid Open at login status");
      }),
    });
    mountSettings(shell);
    expect(await screen.findByText(/Invalid Open at login status/)).toBeInTheDocument();
    const toggle = screen.getByLabelText(LOGIN_LABEL) as HTMLInputElement;
    expect(toggle.checked).toBe(false);
  });
});

describe("SettingsPage external source accounts", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("shows no panel and calls no provider command while the built-in engine is off", async () => {
    const shell = makeAccountsShell({
      getEngineStatus: vi.fn(async () => DISABLED_ENGINE_STATUS),
      getEngineSettings: vi.fn(async () => ({ builtInEngine: false })),
    });
    mountSettings(shell);

    await screen.findByRole("switch", { name: "Built-in engine (experimental)" });
    await waitFor(() => expect(shell.getEngineStatus).toHaveBeenCalled());
    expect(screen.queryByRole("region", { name: "External source accounts" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Connect Spotify" })).toBeNull();
    expect(shell.getProviderCredentialsStatus).not.toHaveBeenCalled();
  });

  it("shows nothing set, write-only password fields, and the Spotify playlist limit", async () => {
    mountSettings(makeAccountsShell());
    const panel = await findAccountsPanel();

    expect(within(panel).getByText("Not set, using heuristic fallback")).toBeInTheDocument();
    expect(within(panel).getByText("Not set")).toBeInTheDocument();
    expect(within(panel).getByText("Client ID: Not set")).toBeInTheDocument();
    expect(within(panel).getByText("Client Secret: Not set")).toBeInTheDocument();
    for (const label of [
      "Anthropic API key",
      "Discogs personal access token",
      "Spotify Client ID",
      "Spotify Client Secret",
    ]) {
      const input = screen.getByLabelText(label);
      expect(input).toHaveAttribute("type", "password");
      expect(input).toHaveAttribute("autocomplete", "off");
      expect(input).toHaveAttribute("id");
      expect(input).toHaveValue("");
    }
    expect(panel).toHaveTextContent(
      "Spotify Development Mode supports playlists you own or collaborate on, not other users' public playlists or Spotify editorial playlists."
    );
    expect(screen.getByRole("button", { name: "Connect Spotify" })).toBeDisabled();
    expect(panel).toHaveTextContent("Save the Client ID and Client Secret before you connect.");
    expect(screen.queryByRole("button", { name: "Disconnect Spotify" })).toBeNull();
  });

  it("saves a key without ever showing it, and removes it only through Clear", async () => {
    const secret = "fake-anthropic-key-123";
    const setAnthropicApiKey = vi.fn(async (value: string | null) => ({
      ...NO_PROVIDER_CREDENTIALS,
      anthropicConfigured: value !== null,
    }));
    const shell = makeAccountsShell({ setAnthropicApiKey });
    const consoleSpies = (["log", "info", "warn", "error", "debug"] as const).map((method) =>
      vi.spyOn(console, method)
    );
    const storageSpy = vi.spyOn(Storage.prototype, "setItem");
    const { container } = mountSettings(shell);
    const panel = await findAccountsPanel();

    // A blank field never reaches the command, so it cannot wipe a saved key.
    const save = screen.getByRole("button", { name: "Save Anthropic API key" });
    expect(save).toBeDisabled();
    expect(screen.getByRole("button", { name: "Clear Anthropic API key" })).toBeDisabled();
    type("Anthropic API key", "   ");
    expect(save).toBeDisabled();
    fireEvent.submit(save.closest("form") as HTMLFormElement);
    expect(setAnthropicApiKey).not.toHaveBeenCalled();

    type("Anthropic API key", secret);
    click("Save Anthropic API key");
    await within(panel).findByText("Configured");
    expect(setAnthropicApiKey).toHaveBeenCalledWith(secret);
    expect(screen.getByLabelText("Anthropic API key")).toHaveValue("");
    expect(container.innerHTML).not.toContain(secret);
    expect(JSON.stringify(useToastStore.getState().toasts)).not.toContain(secret);
    expect(JSON.stringify(consoleSpies.flatMap((spy) => spy.mock.calls))).not.toContain(secret);
    expect(JSON.stringify(storageSpy.mock.calls)).not.toContain(secret);
    expect(window.location.href).not.toContain(secret);

    // Saving again with an empty field leaves the saved key alone.
    fireEvent.submit(save.closest("form") as HTMLFormElement);
    expect(setAnthropicApiKey).toHaveBeenCalledTimes(1);

    click("Clear Anthropic API key");
    await within(panel).findByText("Not set, using heuristic fallback");
    expect(setAnthropicApiKey).toHaveBeenLastCalledWith(null);
  });

  it("saves and clears the Discogs token and hides a submitted value from an error", async () => {
    const secret = "fake-discogs-token-456";
    const setDiscogsToken = vi
      .fn()
      .mockRejectedValueOnce(new Error(`could not store ${secret}`))
      .mockResolvedValueOnce({ ...NO_PROVIDER_CREDENTIALS, discogsConfigured: true })
      .mockResolvedValueOnce(NO_PROVIDER_CREDENTIALS);
    const { container } = mountSettings(makeAccountsShell({ setDiscogsToken }));
    const panel = await findAccountsPanel();

    type("Discogs personal access token", secret);
    click("Save Discogs token");
    await within(panel).findByText("could not store [hidden]");
    expect(container.textContent).not.toContain(secret);

    click("Save Discogs token");
    await within(panel).findByText("Configured");
    expect(screen.getByLabelText("Discogs personal access token")).toHaveValue("");
    expect(within(panel).queryByText("could not store [hidden]")).toBeNull();

    click("Clear Discogs token");
    await within(panel).findByText("Not set");
    expect(setDiscogsToken).toHaveBeenLastCalledWith(null);
  });

  it("saves the Spotify app credentials only as a pair and clears them together", async () => {
    const setSpotifyAppCredentials = vi.fn(async (id: string | null) =>
      id === null ? NO_PROVIDER_CREDENTIALS : APP_SAVED
    );
    const { container } = mountSettings(makeAccountsShell({ setSpotifyAppCredentials }));
    const panel = await findAccountsPanel();

    type("Spotify Client ID", "fake-client-id");
    expect(screen.getByRole("button", { name: "Save Spotify app credentials" })).toBeDisabled();
    type("Spotify Client Secret", "fake-client-secret");
    click("Save Spotify app credentials");

    await within(panel).findByText("Client ID: Configured");
    expect(within(panel).getByText("Client Secret: Configured")).toBeInTheDocument();
    expect(setSpotifyAppCredentials).toHaveBeenCalledWith("fake-client-id", "fake-client-secret");
    expect(screen.getByLabelText("Spotify Client ID")).toHaveValue("");
    expect(screen.getByLabelText("Spotify Client Secret")).toHaveValue("");
    expect(container.innerHTML).not.toContain("fake-client");
    expect(screen.getByRole("button", { name: "Connect Spotify" })).toBeEnabled();

    click("Clear Spotify app credentials");
    await within(panel).findByText("Client ID: Not set");
    expect(setSpotifyAppCredentials).toHaveBeenLastCalledWith(null, null);
  });

  it("waits for the browser, polls once per interval under StrictMode, and stops when connected", async () => {
    let connected = false;
    const getProviderCredentialsStatus = vi.fn(async () => (connected ? CONNECTED : APP_SAVED));
    const shell = makeAccountsShell({ getProviderCredentialsStatus });
    setAdaptersForTest({
      desktopShell: shell,
      organizer: fakeOrganizer(),
      library: {} as LibraryAdapter,
      syncApi: {} as SyncApi,
    });
    render(
      <StrictMode>
        <MemoryRouter>
          <SettingsPage />
        </MemoryRouter>
      </StrictMode>
    );
    await findAccountsPanel();
    expect(getProviderCredentialsStatus).toHaveBeenCalledTimes(1);

    vi.useFakeTimers();
    click("Connect Spotify");
    await flush();
    expect(shell.startSpotifyAuth).toHaveBeenCalledTimes(1);
    expect(screen.getByText(/Waiting for Spotify/)).toBeInTheDocument();
    expect(screen.getByLabelText("Spotify redirect URL")).toBeInTheDocument();

    await flush(2000);
    expect(getProviderCredentialsStatus).toHaveBeenCalledTimes(2);
    await flush(2000);
    expect(getProviderCredentialsStatus).toHaveBeenCalledTimes(3);

    connected = true;
    await flush(2000);
    expect(screen.getByText("Account: Connected")).toBeInTheDocument();
    expect(screen.queryByText(/Waiting for Spotify/)).toBeNull();
    expect(screen.getByRole("button", { name: "Disconnect Spotify" })).toBeInTheDocument();
    await flush(10_000);
    expect(getProviderCredentialsStatus).toHaveBeenCalledTimes(4);
  });

  it("gives up after five minutes and says to start again", async () => {
    const getProviderCredentialsStatus = vi.fn(async () => APP_SAVED);
    mountSettings(makeAccountsShell({ getProviderCredentialsStatus }));
    await findAccountsPanel();

    vi.useFakeTimers();
    click("Connect Spotify");
    await flush();
    await flush(5 * 60 * 1000 - 1);
    expect(screen.getByText(/Waiting for Spotify/)).toBeInTheDocument();
    await flush(1);
    expect(
      screen.getByText(
        "Spotify sign-in timed out after 5 minutes. Click Connect Spotify to start again."
      )
    ).toBeInTheDocument();
    expect(screen.queryByLabelText("Spotify redirect URL")).toBeNull();
    const calls = getProviderCredentialsStatus.mock.calls.length;
    expect(calls).toBeLessThanOrEqual(151);
    await flush(60_000);
    expect(getProviderCredentialsStatus).toHaveBeenCalledTimes(calls);
  });

  it("stops polling when the page unmounts", async () => {
    const getProviderCredentialsStatus = vi.fn(async () => APP_SAVED);
    const view = mountSettings(makeAccountsShell({ getProviderCredentialsStatus }));
    await findAccountsPanel();

    vi.useFakeTimers();
    click("Connect Spotify");
    await flush();
    await flush(2000);
    view.unmount();
    const calls = getProviderCredentialsStatus.mock.calls.length;
    expect(calls).toBe(2);
    await flush(60_000);
    expect(getProviderCredentialsStatus).toHaveBeenCalledTimes(calls);
  });

  it("restarts on a second click and can cancel the sign-in", async () => {
    const getProviderCredentialsStatus = vi.fn(async () => APP_SAVED);
    const shell = makeAccountsShell({
      getProviderCredentialsStatus,
      disconnectSpotify: vi.fn(async () => APP_SAVED),
    });
    mountSettings(shell);
    await findAccountsPanel();

    vi.useFakeTimers();
    click("Connect Spotify");
    await flush();
    await flush(4 * 60 * 1000);
    click("Connect Spotify");
    await flush();
    await flush(2 * 60 * 1000);
    expect(shell.startSpotifyAuth).toHaveBeenCalledTimes(2);
    // The five minute bound restarts with the new sign-in.
    expect(screen.getByText(/Waiting for Spotify/)).toBeInTheDocument();

    click("Cancel Spotify sign-in");
    await flush();
    // A cancel ends the waiting sign-in only and never disconnects the account.
    expect(shell.cancelSpotifyAuth).toHaveBeenCalledTimes(1);
    expect(shell.disconnectSpotify).not.toHaveBeenCalled();
    expect(
      screen.getByText("Spotify sign-in cancelled. Click Connect Spotify to start again.")
    ).toBeInTheDocument();
    const calls = getProviderCredentialsStatus.mock.calls.length;
    await flush(60_000);
    expect(getProviderCredentialsStatus).toHaveBeenCalledTimes(calls);
  });

  it("finishes the sign-in from a pasted redirect URL when the loopback port is busy", async () => {
    const pasted = "http://127.0.0.1:8888/callback?code=fake-code&state=fake-state";
    const getProviderCredentialsStatus = vi.fn(async () => APP_SAVED);
    const completeSpotifyAuthUrl = vi.fn(async () => CONNECTED);
    mountSettings(
      makeAccountsShell({
        getProviderCredentialsStatus,
        completeSpotifyAuthUrl,
        startSpotifyAuth: vi.fn(async () => ({
          redirectUri: "http://127.0.0.1:8888/callback",
          loopbackListening: false,
          loopbackWarning: "Loopback port 8888 is already in use; paste the redirect URL.",
        })),
      })
    );
    const panel = await findAccountsPanel();

    click("Connect Spotify");
    await screen.findByText("Loopback port 8888 is already in use; paste the redirect URL.");
    expect(screen.getByRole("button", { name: "Finish Spotify sign-in" })).toBeDisabled();
    type("Spotify redirect URL", pasted);
    click("Finish Spotify sign-in");

    await within(panel).findByText("Account: Connected");
    expect(completeSpotifyAuthUrl).toHaveBeenCalledWith(pasted);
    expect(screen.queryByLabelText("Spotify redirect URL")).toBeNull();
    // Nothing listens on the port, so there is nothing to poll for.
    expect(getProviderCredentialsStatus).toHaveBeenCalledTimes(1);
  });

  it("explains pasted URL failures and keeps or ends the sign-in to match", async () => {
    const completeSpotifyAuthUrl = vi
      .fn()
      .mockRejectedValueOnce(
        new SpotifyRedirectError("invalid Spotify callback redirect URL: missing code")
      )
      // The page reads the code, so reworded message text changes nothing.
      .mockRejectedValueOnce(new SpotifyRedirectError("reworded mismatch", "state_mismatch"))
      .mockRejectedValueOnce(new SpotifyRedirectError("reworded denial", "authorization_denied"))
      .mockRejectedValueOnce(
        new SpotifyRedirectError("reworded nothing pending", "no_pending_authorization")
      );
    mountSettings(
      makeAccountsShell({
        getProviderCredentialsStatus: vi.fn(async () => APP_SAVED),
        completeSpotifyAuthUrl,
      })
    );
    await findAccountsPanel();
    const paste = (value: string) => {
      type("Spotify redirect URL", value);
      click("Finish Spotify sign-in");
    };

    click("Connect Spotify");
    await screen.findByLabelText("Spotify redirect URL");
    paste("nonsense");
    await screen.findByText(
      "invalid Spotify callback redirect URL: missing code. Paste the address again, or click Connect Spotify to start again."
    );
    expect(screen.getByLabelText("Spotify redirect URL")).toHaveValue("");

    paste("http://127.0.0.1:8888/callback?code=a&state=old");
    await screen.findByText(
      "That address is from an earlier sign-in. Paste the address from the newest browser tab, or click Connect Spotify to start again."
    );
    expect(screen.getByText(/Waiting for Spotify/)).toBeInTheDocument();

    paste("http://127.0.0.1:8888/callback?error=access_denied&state=s");
    await screen.findByText(
      "Spotify did not give SoulSync access. Click Connect Spotify to start again."
    );
    expect(screen.queryByLabelText("Spotify redirect URL")).toBeNull();

    click("Connect Spotify");
    await screen.findByLabelText("Spotify redirect URL");
    paste("http://127.0.0.1:8888/callback?code=a&state=s");
    await screen.findByText(
      "That Spotify sign-in is no longer active. Click Connect Spotify to start again."
    );
    expect(screen.queryByLabelText("Spotify redirect URL")).toBeNull();
  });

  it("shows why a sign-in could not start", async () => {
    mountSettings(
      makeAccountsShell({
        getProviderCredentialsStatus: vi.fn(async () => APP_SAVED),
        startSpotifyAuth: vi.fn(async () => {
          throw new Error("Could not open the system browser for Spotify sign-in. Try again.");
        }),
      })
    );
    await findAccountsPanel();

    click("Connect Spotify");
    await screen.findByText("Could not open the system browser for Spotify sign-in. Try again.");
    expect(screen.queryByText(/Waiting for Spotify/)).toBeNull();
    expect(screen.getByRole("button", { name: "Connect Spotify" })).toBeEnabled();
  });

  it("does not let a status read that started before a save replace the saved state", async () => {
    let resolveRead!: (status: typeof NO_PROVIDER_CREDENTIALS) => void;
    mountSettings(
      makeAccountsShell({
        getProviderCredentialsStatus: vi.fn(
          () =>
            new Promise<typeof NO_PROVIDER_CREDENTIALS>((resolve) => {
              resolveRead = resolve;
            })
        ),
        setDiscogsToken: vi.fn(async () => ({
          ...NO_PROVIDER_CREDENTIALS,
          discogsConfigured: true,
        })),
      })
    );
    const panel = await screen.findByRole("region", { name: "External source accounts" });

    type("Discogs personal access token", "fake-token");
    click("Save Discogs token");
    await within(panel).findByText("Configured");
    await act(async () => resolveRead(NO_PROVIDER_CREDENTIALS));
    expect(within(panel).getByText("Configured")).toBeInTheDocument();
  });

  it("disconnects a connected Spotify account", async () => {
    const shell = makeAccountsShell({
      getProviderCredentialsStatus: vi.fn(async () => CONNECTED),
      disconnectSpotify: vi.fn(async () => APP_SAVED),
    });
    mountSettings(shell);
    const panel = await findAccountsPanel();

    expect(screen.queryByRole("button", { name: "Connect Spotify" })).toBeNull();
    click("Disconnect Spotify");
    await within(panel).findByText("Account: Not connected");
    expect(shell.disconnectSpotify).toHaveBeenCalledTimes(1);
  });
});
