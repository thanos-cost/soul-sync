import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import App from "../../App";
import {
  setAdaptersForTest,
  type DesktopShell,
  type EngineStatus,
  type LibraryAdapter,
  type LibraryRootConfig,
  type SoulseekAccountStatus,
  type SyncApi,
} from "../../adapters";
import { useEngineStore } from "../../stores/engineStore";
import { useLibraryStore } from "../../stores/libraryStore";
import { useToastStore } from "../../stores/toastStore";
import { DISABLED_ENGINE_STATUS } from "../../types/engine";
import type { SettingsData, UpdateSettingsPayload } from "../../types/sync";
import { fakeDesktopShell } from "../../test/fakeDesktopShell";
import { fakeOrganizer } from "../../test/fakeOrganizer";

const FAKE_USERNAME = "made-up-user-5821";
const FAKE_PASSWORD = "made-up-password-7f3c9";
const FAKE_ANTHROPIC_KEY = "sk-ant-made-up-key-41d0";

const STARTING: EngineStatus = {
  builtInEngine: true,
  slskd: { state: "starting" },
  currentRun: null,
  errors: [],
  paused: false,
};
const LOGGED_IN: EngineStatus = { ...STARTING, slskd: { state: "logged_in", listenPort: 50300 } };

interface FakeApp {
  shell: DesktopShell;
  syncApi: SyncApi;
  emitEngineStatus: (status: EngineStatus) => void;
  updateSettings: ReturnType<typeof vi.fn<(p: UpdateSettingsPayload) => Promise<unknown>>>;
}

/** A desktop shell that keeps what each command saves, as the Rust side does. */
function fakeApp(options: {
  onboardingDue: boolean;
  engine?: EngineStatus;
  dataFolderOverride?: boolean;
}): FakeApp {
  let engine = options.engine ?? DISABLED_ENGINE_STATUS;
  let account: SoulseekAccountStatus = { username: null, passwordConfigured: false };
  let roots: LibraryRootConfig = { destRoot: null, shareRoot: null, destAvailable: false };
  let settings: SettingsData = {
    scheduled_time: "03:30",
    staging_dir: "/Users/me/Library/Application Support/com.soulsync.desktop/slskd/downloads",
    final_dir: "",
    share_dir: "",
  };
  const listeners = new Set<(status: EngineStatus) => void>();
  const emitEngineStatus = (status: EngineStatus) => {
    engine = status;
    for (const listener of listeners) listener(status);
  };

  const shell = fakeDesktopShell({
    getOnboardingDue: vi.fn(async () => options.onboardingDue),
    completeOnboarding: vi.fn(async () => {}),
    getDataFolderOverrideActive: vi.fn(async () => options.dataFolderOverride ?? false),
    getEngineStatus: vi.fn(async () => engine),
    subscribeEngineStatus: vi.fn((listener: (status: EngineStatus) => void) => {
      listeners.add(listener);
      return () => listeners.delete(listener);
    }),
    getEngineSettings: vi.fn(async () => ({ builtInEngine: engine.builtInEngine })),
    setBuiltInEngine: vi.fn(async (enabled: boolean) => {
      engine = enabled ? STARTING : DISABLED_ENGINE_STATUS;
      return engine;
    }),
    getSoulseekAccountStatus: vi.fn(async () => ({ ...account })),
    setSoulseekCredentials: vi.fn(async (username: string) => {
      account = { username, passwordConfigured: true };
      return engine;
    }),
    getLibraryRootConfig: vi.fn(async () => ({ ...roots })),
    setLibraryRoot: vi.fn(async (path: string) => {
      roots = { ...roots, destRoot: path, destAvailable: true };
      settings = { ...settings, final_dir: path };
    }),
    setShareRoot: vi.fn(async (path: string | null) => {
      roots = { ...roots, shareRoot: path };
      settings = { ...settings, share_dir: path ?? "" };
    }),
  });
  const updateSettings = vi.fn(async (payload: UpdateSettingsPayload) => {
    settings = { ...payload };
    return {
      ok: true,
      message: "The new staging folder is used after the built-in engine restarts.",
      restart_required: true,
      settings,
    };
  });
  const syncApi = {
    getSettings: vi.fn(async () => ({ ...settings })),
    updateSettings,
    listSources: vi.fn(async () => []),
  } as unknown as SyncApi;
  return { shell, syncApi, emitEngineStatus, updateSettings };
}

function mockLibrary(): LibraryAdapter {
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

function mountApp(app: FakeApp) {
  setAdaptersForTest({
    library: mockLibrary(),
    desktopShell: app.shell,
    organizer: fakeOrganizer(),
    syncApi: app.syncApi,
  });
  return render(<App />);
}

const SHELL_MARKER = { name: /^Engine · / };

async function saveSoulseekAccount() {
  fireEvent.change(await screen.findByLabelText("Soulseek username"), {
    target: { value: FAKE_USERNAME },
  });
  fireEvent.change(screen.getByLabelText("Soulseek password"), {
    target: { value: FAKE_PASSWORD },
  });
  fireEvent.click(screen.getByRole("button", { name: "Save and log in" }));
  await waitFor(() => expect(screen.getByRole("button", { name: "Continue" })).toBeEnabled());
}

async function pickFolders(app: FakeApp, ...paths: string[]) {
  const pick = app.shell.pickFolder as ReturnType<typeof vi.fn>;
  for (const path of paths) pick.mockResolvedValueOnce(path);
}

beforeEach(() => {
  useToastStore.getState().clear();
  useLibraryStore.setState({ initialized: false, error: null });
  window.history.replaceState({}, "", "/");
});

afterEach(() => {
  cleanup();
  useEngineStore.getState().reset();
  setAdaptersForTest(null);
  vi.restoreAllMocks();
});

describe("when onboarding shows", () => {
  it("shows onboarding in place of the app shell on a fresh install", async () => {
    const app = fakeApp({ onboardingDue: true });
    mountApp(app);

    expect(await screen.findByRole("heading", { name: "Soulseek account" })).toBeInTheDocument();
    expect(screen.queryByRole("button", SHELL_MARKER)).not.toBeInTheDocument();
  });

  it("shows the app shell and no onboarding on a configured install", async () => {
    const app = fakeApp({ onboardingDue: false });
    window.history.replaceState({}, "", "/listen");
    mountApp(app);

    expect(await screen.findByRole("button", SHELL_MARKER)).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Soulseek account" })).not.toBeInTheDocument();
    expect(app.shell.completeOnboarding).not.toHaveBeenCalled();
  });

  it("shows the app shell when it cannot read whether onboarding is due", async () => {
    const app = fakeApp({ onboardingDue: true });
    vi.mocked(app.shell.getOnboardingDue).mockRejectedValue(new Error("settings database error"));
    vi.spyOn(console, "warn").mockImplementation(() => {});
    mountApp(app);

    expect(await screen.findByRole("button", SHELL_MARKER)).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Soulseek account" })).not.toBeInTheDocument();
  });
});

describe("step 1, Soulseek account", () => {
  it("states that a new username registers and the sharing etiquette, with the engine off", async () => {
    mountApp(fakeApp({ onboardingDue: true }));

    const step = await screen.findByRole("region", { name: "Soulseek account" });
    expect(step).toHaveTextContent(
      "Log in with your Soulseek account, or pick a new username and password: Soulseek registers a new username the first time it logs in."
    );
    expect(step).toHaveTextContent(
      "Soulseek runs on sharing. SoulSync shares your library folder, so others can download from you as you download from them."
    );
    expect(step).toHaveTextContent(
      "Search for a few tracks at a time, not in bursts. Many searches at once load the network and can get your account banned."
    );
    expect(step).toHaveTextContent(
      "Saving turns on the built-in engine, which logs in to Soulseek."
    );
  });

  it("says saving logs in again when the engine is already on", async () => {
    mountApp(fakeApp({ onboardingDue: true, engine: LOGGED_IN }));

    const step = await screen.findByRole("region", { name: "Soulseek account" });
    await waitFor(() =>
      expect(step).toHaveTextContent(
        "The built-in engine is on. Saving logs in again with this account."
      )
    );
    expect(step).not.toHaveTextContent("Saving turns on the built-in engine");
  });

  it("saves through the Settings command, turns the engine on, and continues before login", async () => {
    const app = fakeApp({ onboardingDue: true });
    mountApp(app);

    const continueButton = await screen.findByRole("button", { name: "Continue" });
    expect(continueButton).toBeDisabled();

    await saveSoulseekAccount();

    expect(app.shell.setSoulseekCredentials).toHaveBeenCalledWith(FAKE_USERNAME, FAKE_PASSWORD);
    expect(app.shell.setBuiltInEngine).toHaveBeenCalledWith(true);
    expect(vi.mocked(app.shell.setSoulseekCredentials).mock.invocationCallOrder[0]).toBeLessThan(
      vi.mocked(app.shell.setBuiltInEngine).mock.invocationCallOrder[0]
    );
    expect(screen.getByLabelText("Soulseek password")).toHaveValue("");
    expect(await screen.findByText("Starting the slskd helper...")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Continue" })).toBeEnabled();

    act(() => app.emitEngineStatus(LOGGED_IN));
    expect(
      await screen.findByText("The slskd helper is logged in to Soulseek.")
    ).toBeInTheDocument();
  });

  it("does not switch the engine again when it is already on", async () => {
    const app = fakeApp({ onboardingDue: true, engine: LOGGED_IN });
    mountApp(app);

    await saveSoulseekAccount();

    expect(app.shell.setSoulseekCredentials).toHaveBeenCalledWith(FAKE_USERNAME, FAKE_PASSWORD);
    expect(app.shell.setBuiltInEngine).not.toHaveBeenCalled();
  });

  it("shows a refused save without the password it was given", async () => {
    const app = fakeApp({ onboardingDue: true });
    vi.mocked(app.shell.setSoulseekCredentials).mockRejectedValue(
      new Error(`could not save ${FAKE_PASSWORD}`)
    );
    mountApp(app);

    fireEvent.change(await screen.findByLabelText("Soulseek username"), {
      target: { value: FAKE_USERNAME },
    });
    fireEvent.change(screen.getByLabelText("Soulseek password"), {
      target: { value: FAKE_PASSWORD },
    });
    fireEvent.click(screen.getByRole("button", { name: "Save and log in" }));

    expect(await screen.findByRole("alert")).toHaveTextContent("could not save [hidden]");
    expect(document.body.innerHTML).not.toContain(FAKE_PASSWORD);
    expect(app.shell.setBuiltInEngine).not.toHaveBeenCalled();
    expect(screen.getByRole("button", { name: "Continue" })).toBeDisabled();
  });
});

describe("step 2, library folders", () => {
  async function openStep2(app: FakeApp) {
    mountApp(app);
    await saveSoulseekAccount();
    fireEvent.click(screen.getByRole("button", { name: "Continue" }));
    return screen.findByRole("region", { name: "Library folders" });
  }

  it("states what each folder is for", async () => {
    const step = await openStep2(fakeApp({ onboardingDue: true }));

    expect(step).toHaveTextContent("SoulSync delivers finished tracks into this folder.");
    expect(step).toHaveTextContent(
      "Optional. SoulSync always shares the library folder. Choose a share folder to share and browse a second folder as well."
    );
    expect(step).toHaveTextContent(
      "Optional. SoulSync downloads into this folder, then moves finished tracks into the library folder."
    );
  });

  it("saves each folder through the commands Settings uses and needs the library folder", async () => {
    const app = fakeApp({ onboardingDue: true });
    const step = await openStep2(app);
    const continueButton = within(step).getByRole("button", { name: "Continue" });
    expect(continueButton).toBeDisabled();

    await pickFolders(app, "/Users/me/Music/SoulSync", "/Users/me/Music", "/Users/me/Downloads/slsk");
    fireEvent.click(within(step).getByRole("button", { name: "Choose library folder" }));
    expect(await within(step).findByDisplayValue("/Users/me/Music/SoulSync")).toBeInTheDocument();
    expect(app.shell.setLibraryRoot).toHaveBeenCalledWith("/Users/me/Music/SoulSync");
    expect(continueButton).toBeEnabled();

    fireEvent.click(within(step).getByRole("button", { name: "Choose share folder" }));
    expect(await within(step).findByDisplayValue("/Users/me/Music")).toBeInTheDocument();
    expect(app.shell.setShareRoot).toHaveBeenCalledWith("/Users/me/Music");

    fireEvent.click(within(step).getByRole("button", { name: "Choose downloads folder" }));
    expect(await within(step).findByDisplayValue("/Users/me/Downloads/slsk")).toBeInTheDocument();
    expect(app.updateSettings).toHaveBeenCalledWith({
      scheduled_time: "03:30",
      staging_dir: "/Users/me/Downloads/slsk",
      final_dir: "/Users/me/Music/SoulSync",
      share_dir: "/Users/me/Music",
    });
    expect(step).toHaveTextContent(
      "The new staging folder is used after the built-in engine restarts."
    );
  });

  it("says the downloads folder needs the engine when the engine is off", async () => {
    const app = fakeApp({ onboardingDue: true });
    vi.mocked(app.shell.setBuiltInEngine).mockResolvedValue(DISABLED_ENGINE_STATUS);
    const step = await openStep2(app);

    expect(step).toHaveTextContent(
      "The downloads folder can be chosen once the built-in engine is on."
    );
    expect(
      within(step).queryByRole("button", { name: "Choose downloads folder" })
    ).not.toBeInTheDocument();
  });
});

async function openStep3(app: FakeApp) {
  mountApp(app);
  await saveSoulseekAccount();
  fireEvent.click(screen.getByRole("button", { name: "Continue" }));
  const library = await screen.findByRole("region", { name: "Library folders" });
  await pickFolders(app, "/Users/me/Music/SoulSync");
  fireEvent.click(within(library).getByRole("button", { name: "Choose library folder" }));
  await waitFor(() =>
    expect(within(library).getByRole("button", { name: "Continue" })).toBeEnabled()
  );
  fireEvent.click(within(library).getByRole("button", { name: "Continue" }));
  return screen.findByRole("region", { name: "Optional keys" });
}

async function openStep4(app: FakeApp) {
  const keys = await openStep3(app);
  fireEvent.click(within(keys).getByRole("button", { name: "Skip" }));
  return screen.findByRole("region", { name: "Port forwarding" });
}

/** Moves from the port forwarding step to Finish. */
async function openFinish(app: FakeApp) {
  const step = await openStep4(app);
  fireEvent.click(within(step).getByRole("button", { name: "Continue" }));
  return screen.findByRole("region", { name: "SoulSync is set up" });
}

describe("step 3, optional keys, and Finish", () => {
  it("offers the Settings key fields with the Spotify playlist note", async () => {
    const step = await openStep3(fakeApp({ onboardingDue: true }));

    expect(within(step).getByLabelText("Anthropic API key")).toBeInTheDocument();
    expect(within(step).getByLabelText("Discogs personal access token")).toBeInTheDocument();
    expect(within(step).getByLabelText("Spotify Client ID")).toBeInTheDocument();
    expect(within(step).getByLabelText("Spotify Client Secret")).toBeInTheDocument();
    expect(step).toHaveTextContent(
      "Spotify lists only playlists you own or collaborate on."
    );
  });

  it("saves nothing on Skip", async () => {
    const app = fakeApp({ onboardingDue: true });
    const step = await openStep3(app);

    fireEvent.change(within(step).getByLabelText("Anthropic API key"), {
      target: { value: FAKE_ANTHROPIC_KEY },
    });
    fireEvent.click(within(step).getByRole("button", { name: "Skip" }));

    expect(await screen.findByRole("region", { name: "Port forwarding" })).toBeInTheDocument();
    expect(app.shell.setAnthropicApiKey).not.toHaveBeenCalled();
    expect(app.shell.setDiscogsToken).not.toHaveBeenCalled();
    expect(app.shell.setSpotifyAppCredentials).not.toHaveBeenCalled();
    expect(app.shell.startSpotifyAuth).not.toHaveBeenCalled();
    expect(app.shell.completeOnboarding).not.toHaveBeenCalled();
  });

  it("says the keys need the engine when the engine is off", async () => {
    const app = fakeApp({ onboardingDue: true });
    vi.mocked(app.shell.setBuiltInEngine).mockResolvedValue(DISABLED_ENGINE_STATUS);
    const step = await openStep3(app);

    expect(step).toHaveTextContent(
      "Keys can be added once the built-in engine is on. Add them later in Settings."
    );
    expect(within(step).queryByLabelText("Anthropic API key")).not.toBeInTheDocument();
  });

  it("records completion on Finish and shows the app shell on /listen", async () => {
    const app = fakeApp({ onboardingDue: true });
    const done = await openFinish(app);
    expect(done).toHaveTextContent("Every choice here can be changed later in Settings.");
    fireEvent.click(within(done).getByRole("button", { name: "Finish" }));

    expect(await screen.findByRole("button", SHELL_MARKER)).toBeInTheDocument();
    expect(app.shell.completeOnboarding).toHaveBeenCalledTimes(1);
    expect(window.location.pathname).toBe("/listen");
    expect(screen.queryByRole("region", { name: "SoulSync is set up" })).not.toBeInTheDocument();
  });

  it("stays on Finish and says why when completion cannot be recorded", async () => {
    const app = fakeApp({ onboardingDue: true });
    vi.mocked(app.shell.completeOnboarding).mockRejectedValue(new Error("database is locked"));
    await openFinish(app);
    fireEvent.click(screen.getByRole("button", { name: "Finish" }));

    expect(await screen.findByRole("alert")).toHaveTextContent("database is locked");
    expect(screen.queryByRole("button", SHELL_MARKER)).not.toBeInTheDocument();
  });
});

describe("step 4, port forwarding", () => {
  const NOTE_FORWARD =
    "Forward the Soulseek listen port on your router and more peers can connect to you.";
  const NOTE_OPTIONAL = "SoulSync works without it.";

  it("shows the port slskd reports while logged in, with the note", async () => {
    const app = fakeApp({ onboardingDue: true, engine: LOGGED_IN });
    const step = await openStep4(app);
    act(() =>
      app.emitEngineStatus({ ...LOGGED_IN, slskd: { state: "logged_in", listenPort: 50312 } })
    );

    await waitFor(() => expect(step).toHaveTextContent("Soulseek listen port: 50312"));
    expect(step).toHaveTextContent(NOTE_FORWARD);
    expect(step).toHaveTextContent(NOTE_OPTIONAL);
    expect(step).not.toHaveTextContent("50300");
    expect(step).not.toHaveTextContent("appears once");
  });

  it("shows the port slskd reports under the data folder override too", async () => {
    const app = fakeApp({ onboardingDue: true, engine: LOGGED_IN, dataFolderOverride: true });
    const step = await openStep4(app);
    act(() =>
      app.emitEngineStatus({ ...LOGGED_IN, slskd: { state: "logged_in", listenPort: 51877 } })
    );

    await waitFor(() => expect(step).toHaveTextContent("Soulseek listen port: 51877"));
    expect(step).not.toHaveTextContent("appears once");
  });

  it("shows 50300 before login when no data folder override is active", async () => {
    const step = await openStep4(fakeApp({ onboardingDue: true }));

    await waitFor(() => expect(step).toHaveTextContent("Soulseek listen port: 50300"));
    expect(step).toHaveTextContent(
      "SoulSync listens on this port once it is logged in to Soulseek."
    );
    expect(step).toHaveTextContent(NOTE_FORWARD);
    expect(step).toHaveTextContent(NOTE_OPTIONAL);
    expect(step).not.toHaveTextContent("appears once");
  });

  it("says the port appears once logged in, before login under the data folder override", async () => {
    const app = fakeApp({ onboardingDue: true, dataFolderOverride: true });
    const step = await openStep4(app);

    await waitFor(() =>
      expect(app.shell.getDataFolderOverrideActive).toHaveBeenCalled()
    );
    expect(step).toHaveTextContent("The port appears once SoulSync is logged in to Soulseek");
    expect(step).not.toHaveTextContent("50300");
    expect(step).toHaveTextContent(NOTE_FORWARD);
    expect(step).toHaveTextContent(NOTE_OPTIONAL);
  });

  it("follows the engine from not logged in to logged in", async () => {
    const app = fakeApp({ onboardingDue: true, dataFolderOverride: true });
    const step = await openStep4(app);
    await waitFor(() => expect(app.shell.getDataFolderOverrideActive).toHaveBeenCalled());
    expect(step).toHaveTextContent("The port appears once SoulSync is logged in to Soulseek");

    act(() =>
      app.emitEngineStatus({ ...LOGGED_IN, slskd: { state: "logged_in", listenPort: 51877 } })
    );
    await waitFor(() => expect(step).toHaveTextContent("Soulseek listen port: 51877"));

    act(() => app.emitEngineStatus({ ...STARTING, slskd: { state: "connecting" } }));
    await waitFor(() =>
      expect(step).toHaveTextContent("The port appears once SoulSync is logged in to Soulseek")
    );
    expect(step).not.toHaveTextContent("51877");
  });

  it("reads whether the override is active once, when the step opens", async () => {
    const app = fakeApp({ onboardingDue: true });
    expect(app.shell.getDataFolderOverrideActive).not.toHaveBeenCalled();
    const step = await openStep4(app);
    await waitFor(() => expect(step).toHaveTextContent("Soulseek listen port: 50300"));

    act(() => app.emitEngineStatus(LOGGED_IN));
    act(() => app.emitEngineStatus({ ...STARTING, slskd: { state: "connecting" } }));
    await waitFor(() => expect(step).toHaveTextContent("Soulseek listen port: 50300"));

    expect(app.shell.getDataFolderOverrideActive).toHaveBeenCalledTimes(1);
  });

  it("claims no port while it cannot tell whether the override is active", async () => {
    const app = fakeApp({ onboardingDue: true });
    vi.mocked(app.shell.getDataFolderOverrideActive).mockRejectedValue(new Error("no answer"));
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const step = await openStep4(app);

    await waitFor(() => expect(app.shell.getDataFolderOverrideActive).toHaveBeenCalled());
    expect(step).toHaveTextContent("The port appears once SoulSync is logged in to Soulseek");
    expect(step).not.toHaveTextContent("50300");
    expect(step).toHaveTextContent(NOTE_FORWARD);
  });

  it("states no reachability, because slskd reports none", async () => {
    const step = await openStep4(fakeApp({ onboardingDue: true, engine: LOGGED_IN }));

    expect(step).not.toHaveTextContent(/reachable|open port|closed|blocked/i);
  });

  it("goes on to Finish", async () => {
    const done = await openFinish(fakeApp({ onboardingDue: true }));

    expect(within(done).getByRole("button", { name: "Finish" })).toBeInTheDocument();
  });
});

describe("secrets", () => {
  it("never logs or keeps the Soulseek password or a provider key", async () => {
    const lines: string[] = [];
    for (const level of ["log", "info", "warn", "error", "debug"] as const) {
      vi.spyOn(console, level).mockImplementation((...args: unknown[]) => {
        lines.push(args.map((arg) => (arg instanceof Error ? arg.message : String(arg))).join(" "));
      });
    }
    const app = fakeApp({ onboardingDue: true });
    vi.mocked(app.shell.setAnthropicApiKey).mockResolvedValue({
      anthropicConfigured: true,
      discogsConfigured: false,
      spotifyClientIdConfigured: false,
      spotifyClientSecretConfigured: false,
      spotifyConnected: false,
    });
    mountApp(app);

    await saveSoulseekAccount();
    expect(document.body.innerHTML).not.toContain(FAKE_PASSWORD);
    fireEvent.click(screen.getByRole("button", { name: "Continue" }));
    const library = await screen.findByRole("region", { name: "Library folders" });
    await pickFolders(app, "/Users/me/Music/SoulSync");
    fireEvent.click(within(library).getByRole("button", { name: "Choose library folder" }));
    await waitFor(() =>
      expect(within(library).getByRole("button", { name: "Continue" })).toBeEnabled()
    );
    fireEvent.click(within(library).getByRole("button", { name: "Continue" }));
    const keys = await screen.findByRole("region", { name: "Optional keys" });
    fireEvent.change(within(keys).getByLabelText("Anthropic API key"), {
      target: { value: FAKE_ANTHROPIC_KEY },
    });
    fireEvent.click(within(keys).getByRole("button", { name: "Save Anthropic API key" }));
    await waitFor(() =>
      expect(app.shell.setAnthropicApiKey).toHaveBeenCalledWith(FAKE_ANTHROPIC_KEY)
    );
    await waitFor(() => expect(within(keys).getByLabelText("Anthropic API key")).toHaveValue(""));
    fireEvent.click(within(keys).getByRole("button", { name: "Continue" }));
    const portStep = await screen.findByRole("region", { name: "Port forwarding" });
    fireEvent.click(within(portStep).getByRole("button", { name: "Continue" }));
    fireEvent.click(await screen.findByRole("button", { name: "Finish" }));
    await screen.findByRole("button", SHELL_MARKER);

    expect(lines.length).toBeGreaterThan(0);
    for (const secret of [FAKE_PASSWORD, FAKE_ANTHROPIC_KEY]) {
      expect(lines.filter((line) => line.includes(secret))).toEqual([]);
      expect(document.body.innerHTML).not.toContain(secret);
    }
  });
});
