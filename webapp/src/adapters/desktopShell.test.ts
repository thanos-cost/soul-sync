import { describe, expect, it, vi } from "vitest";
import { EVENT_ENGINE_STATUS, SpotifyRedirectError, TauriDesktopShell } from "./desktopShell";
import type { TauriListenFn } from "./libraryOrganizer";
import type { TauriInvokeFn } from "./runtime";
import type { EngineStatus } from "../types/engine";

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

describe("TauriDesktopShell", () => {
  it("sends a playback state report to report_playback_state", async () => {
    const invokeMock = vi.fn(async () => null);
    const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);

    await shell.reportPlaybackState("ended");

    expect(invokeMock).toHaveBeenCalledWith("report_playback_state", { state: "ended" });
  });

  it("sends a window route report to report_window_route", async () => {
    const invokeMock = vi.fn(async () => null);
    const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);

    await shell.reportWindowRoute("/listen/3370512bd26f0be2");

    expect(invokeMock).toHaveBeenCalledWith("report_window_route", {
      route: "/listen/3370512bd26f0be2",
    });
  });

  it("reads the Dock icon setting from get_hide_dock_icon_when_closed", async () => {
    for (const saved of [true, false]) {
      const invokeMock = vi.fn(async () => saved);
      const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);
      await expect(shell.getHideDockIconWhenClosed()).resolves.toBe(saved);
      expect(invokeMock).toHaveBeenCalledWith("get_hide_dock_icon_when_closed");
    }
  });

  it("refuses a Dock icon setting that is not a boolean", async () => {
    for (const raw of [null, "true", 1, { hide: true }]) {
      const shell = new TauriDesktopShell(vi.fn(async () => raw) as unknown as TauriInvokeFn);
      await expect(shell.getHideDockIconWhenClosed()).rejects.toThrow(/Dock icon/);
    }
  });

  it("sends the Dock icon setting to set_hide_dock_icon_when_closed", async () => {
    const invokeMock = vi.fn(async () => null);
    const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);

    await shell.setHideDockIconWhenClosed(true);
    await shell.setHideDockIconWhenClosed(false);

    expect(invokeMock).toHaveBeenNthCalledWith(1, "set_hide_dock_icon_when_closed", {
      hide: true,
    });
    expect(invokeMock).toHaveBeenNthCalledWith(2, "set_hide_dock_icon_when_closed", {
      hide: false,
    });
  });

  it("reads whether onboarding shows from get_onboarding_due", async () => {
    for (const due of [true, false]) {
      const invokeMock = vi.fn(async () => due);
      const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);
      await expect(shell.getOnboardingDue()).resolves.toBe(due);
      expect(invokeMock).toHaveBeenCalledWith("get_onboarding_due");
    }
  });

  it("refuses an onboarding answer that is not a boolean", async () => {
    for (const raw of [null, "true", 1, { due: true }]) {
      const shell = new TauriDesktopShell(vi.fn(async () => raw) as unknown as TauriInvokeFn);
      await expect(shell.getOnboardingDue()).rejects.toThrow(/onboarding/);
    }
  });

  it("reads whether the data folder override is active from get_data_folder_override_active", async () => {
    for (const active of [true, false]) {
      const invokeMock = vi.fn(async () => active);
      const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);
      await expect(shell.getDataFolderOverrideActive()).resolves.toBe(active);
      expect(invokeMock).toHaveBeenCalledWith("get_data_folder_override_active");
    }
  });

  it("refuses a data folder override answer that is not a boolean", async () => {
    for (const raw of [null, "true", 1, { active: true }]) {
      const shell = new TauriDesktopShell(vi.fn(async () => raw) as unknown as TauriInvokeFn);
      await expect(shell.getDataFolderOverrideActive()).rejects.toThrow(/data folder override/);
    }
  });

  it("records finished onboarding through complete_onboarding", async () => {
    const invokeMock = vi.fn(async () => null);
    const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);

    await shell.completeOnboarding();

    expect(invokeMock).toHaveBeenCalledWith("complete_onboarding");
  });

  it("reads each Open at login status from get_open_at_login", async () => {
    const cases = [
      ["not_registered", "notRegistered"],
      ["enabled", "enabled"],
      ["requires_approval", "requiresApproval"],
      ["not_found", "notFound"],
    ] as const;
    for (const [raw, status] of cases) {
      const invokeMock = vi.fn(async () => raw);
      const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);
      await expect(shell.getOpenAtLogin()).resolves.toBe(status);
      expect(invokeMock).toHaveBeenCalledWith("get_open_at_login");
    }
  });

  it("refuses an Open at login status it does not know", async () => {
    for (const raw of [null, true, "Enabled", "approved", { status: "enabled" }]) {
      const shell = new TauriDesktopShell(vi.fn(async () => raw) as unknown as TauriInvokeFn);
      await expect(shell.getOpenAtLogin()).rejects.toThrow(/Open at login/);
    }
  });

  it("sends Open at login to set_open_at_login and returns the new status", async () => {
    const invokeMock = vi.fn(async (_cmd: string, args?: { enabled: boolean }) =>
      args?.enabled ? "requires_approval" : "not_registered"
    );
    const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);

    await expect(shell.setOpenAtLogin(true)).resolves.toBe("requiresApproval");
    await expect(shell.setOpenAtLogin(false)).resolves.toBe("notRegistered");

    expect(invokeMock).toHaveBeenNthCalledWith(1, "set_open_at_login", { enabled: true });
    expect(invokeMock).toHaveBeenNthCalledWith(2, "set_open_at_login", { enabled: false });
  });

  it("opens System Settings, Login Items through open_login_items_settings", async () => {
    const invokeMock = vi.fn(async () => null);
    const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);
    await shell.openLoginItemsSettings();
    expect(invokeMock).toHaveBeenCalledWith("open_login_items_settings");
  });

  it("maps explicit dest_root, share_root, and dest_available from get_library_root_config", async () => {
    const invokeMock = vi.fn(async (cmd: string) => {
      if (cmd === "get_library_root_config") {
        return {
          dest_root: "/Users/test/Music/SoulSync",
          share_root: "/Users/test/Music",
          dest_available: true,
        };
      }
      throw new Error(`unexpected command: ${cmd}`);
    });

    const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);
    const config = await shell.getLibraryRootConfig();

    expect(config).toEqual({
      destRoot: "/Users/test/Music/SoulSync",
      shareRoot: "/Users/test/Music",
      destAvailable: true,
    });
    expect(invokeMock).toHaveBeenCalledWith("get_library_root_config");
  });

  it("preserves unset null roots without falling back to any default path", async () => {
    const invokeMock = vi.fn(async () => ({
      dest_root: null,
      share_root: null,
      dest_available: false,
    }));

    const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);
    const config = await shell.getLibraryRootConfig();

    expect(config).toEqual({
      destRoot: null,
      shareRoot: null,
      destAvailable: false,
    });
  });

  it("normalizes empty root strings to null and rejects malformed or legacy payloads", async () => {
    const emptyStringsInvoke = vi.fn(async () => ({
      dest_root: "",
      share_root: "",
      dest_available: false,
    }));
    const shellWithEmpty = new TauriDesktopShell(emptyStringsInvoke as unknown as TauriInvokeFn);
    expect(await shellWithEmpty.getLibraryRootConfig()).toEqual({
      destRoot: null,
      shareRoot: null,
      destAvailable: false,
    });

    const legacyInvoke = vi.fn(async () => ({
      root_path: "/Users/test/Music/Legacy",
      ssd_mounted: true,
    }));
    const legacyShell = new TauriDesktopShell(legacyInvoke as unknown as TauriInvokeFn);
    await expect(legacyShell.getLibraryRootConfig()).rejects.toBeInstanceOf(Error);

    const invalidTypeInvoke = vi.fn(async () => ({
      dest_root: 123,
      share_root: null,
      dest_available: true,
    }));
    const invalidShell = new TauriDesktopShell(invalidTypeInvoke as unknown as TauriInvokeFn);
    await expect(invalidShell.getLibraryRootConfig()).rejects.toBeInstanceOf(Error);
  });

  it("sets and clears the share root through set_share_root", async () => {
    const invokeMock = vi.fn(async () => undefined);
    const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);

    await shell.setShareRoot("/Users/test/Music");
    expect(invokeMock).toHaveBeenNthCalledWith(1, "set_share_root", {
      path: "/Users/test/Music",
    });

    await shell.setShareRoot(null);
    expect(invokeMock).toHaveBeenNthCalledWith(2, "set_share_root", {
      path: null,
    });
  });

  it("wraps string rejections from set_share_root into Error", async () => {
    const invokeMock = vi.fn(async () => {
      throw "Selected share folder does not exist or is not a directory: /missing";
    });
    const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);

    await expect(shell.setShareRoot("/missing")).rejects.toBeInstanceOf(Error);
    await expect(shell.setShareRoot("/missing")).rejects.toThrow(
      "Selected share folder does not exist or is not a directory: /missing"
    );
  });

  it("parses every EngineStatus state and EngineError variant from get_engine_status", async () => {
    const rawPayloads: Array<{ raw: unknown; expected: EngineStatus }> = [
      {
        raw: {
          built_in_engine: false,
          slskd: { state: "disabled" },
          current_run: null,
          errors: [],
        },
        expected: {
          builtInEngine: false,
          slskd: { state: "disabled" },
          currentRun: null,
          paused: false,
          errors: [],
        },
      },
      {
        raw: {
          built_in_engine: true,
          slskd: { state: "stopped" },
          current_run: null,
          errors: [],
        },
        expected: {
          builtInEngine: true,
          slskd: { state: "stopped" },
          currentRun: null,
          paused: false,
          errors: [],
        },
      },
      {
        raw: {
          built_in_engine: true,
          slskd: { state: "starting" },
          current_run: null,
          errors: [],
        },
        expected: {
          builtInEngine: true,
          slskd: { state: "starting" },
          currentRun: null,
          paused: false,
          errors: [],
        },
      },
      {
        raw: {
          built_in_engine: true,
          slskd: { state: "connecting" },
          current_run: null,
          errors: [],
        },
        expected: {
          builtInEngine: true,
          slskd: { state: "connecting" },
          currentRun: null,
          paused: false,
          errors: [],
        },
      },
      {
        raw: {
          built_in_engine: true,
          slskd: { state: "disconnected", since_unix_secs: 1733530000 },
          current_run: null,
          errors: [],
        },
        expected: {
          builtInEngine: true,
          slskd: { state: "disconnected", sinceUnixSecs: 1733530000 },
          currentRun: null,
          paused: false,
          errors: [],
        },
      },
      {
        raw: {
          built_in_engine: true,
          slskd: { state: "logged_in", listen_port: 50301 },
          current_run: { stage: "searching" },
          errors: [
            {
              code: "dest_unavailable",
              message: "The configured dest root is unavailable: sentinel mismatch.",
              detail: "sentinel mismatch",
            },
            {
              code: "yt_dlp_missing",
              message: "The yt-dlp helper is not installed.",
            },
            {
              code: "provider_client_unavailable",
              message: "SoulSync could not set up a provider connection.",
              detail: "failed to build Discogs HTTP client: no TLS backend",
            },
          ],
        },
        expected: {
          builtInEngine: true,
          slskd: { state: "logged_in", listenPort: 50301 },
          currentRun: { stage: "searching" },
          paused: false,
          errors: [
            {
              code: "dest_unavailable",
              message: "The configured dest root is unavailable: sentinel mismatch.",
              detail: "sentinel mismatch",
            },
            {
              code: "yt_dlp_missing",
              message: "The yt-dlp helper is not installed.",
              detail: null,
            },
            {
              code: "provider_client_unavailable",
              message: "SoulSync could not set up a provider connection.",
              detail: "failed to build Discogs HTTP client: no TLS backend",
            },
          ],
        },
      },
      {
        raw: {
          built_in_engine: true,
          slskd: {
            state: "restarting",
            attempt: 2,
            reason: {
              code: "slskd_unavailable",
              message: "The slskd helper is unavailable: exited with status 1.",
              detail: "exited with status 1",
            },
          },
          current_run: null,
          errors: [],
        },
        expected: {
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
        },
      },
      {
        raw: {
          built_in_engine: true,
          slskd: { state: "restarting", attempt: 1, reason: null },
          current_run: null,
          errors: [],
        },
        expected: {
          builtInEngine: true,
          slskd: { state: "restarting", attempt: 1, reason: null },
          currentRun: null,
          paused: false,
          errors: [],
        },
      },
      {
        raw: {
          built_in_engine: true,
          slskd: {
            state: "refused",
            reason: {
              code: "other_slskd_running",
              message:
                "Another slskd process is already running on this Mac (pid 4242). Stop it before using the built-in engine.",
              detail: "pid 4242",
            },
          },
          current_run: null,
          errors: [],
        },
        expected: {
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
      },
      {
        raw: {
          built_in_engine: true,
          slskd: {
            state: "refused",
            reason: {
              code: "other_slskd_running",
              message:
                "Another slskd process is already running on this Mac. Stop it before using the built-in engine.",
            },
          },
          current_run: null,
          errors: [],
        },
        expected: {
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
      },
      {
        raw: {
          built_in_engine: true,
          slskd: {
            state: "refused",
            reason: {
              code: "missing_credentials",
              message:
                "Soulseek username and password are required before starting the built-in engine.",
            },
          },
          current_run: null,
          errors: [],
        },
        expected: {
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
      },
      {
        raw: {
          built_in_engine: true,
          slskd: {
            state: "failed",
            reason: {
              code: "helper_binary_missing",
              message:
                "The slskd helper binary is missing or not executable: /missing/slskd.",
              detail: "/missing/slskd",
            },
          },
          current_run: null,
          errors: [],
        },
        expected: {
          builtInEngine: true,
          slskd: {
            state: "failed",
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
      },
    ];

    for (const { raw, expected } of rawPayloads) {
      const invokeMock = vi.fn(async () => raw);
      const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);
      await expect(shell.getEngineStatus()).resolves.toEqual(expected);
      expect(invokeMock).toHaveBeenCalledWith("get_engine_status");
    }
  });

  it("parses paused, reads a payload without it as not paused, and refuses a bad value", async () => {
    const running = {
      built_in_engine: true,
      slskd: { state: "logged_in", listen_port: 50300 },
      current_run: null,
      errors: [],
    };
    const status = async (raw: unknown) => {
      const invokeMock = vi.fn(async () => raw);
      return new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn).getEngineStatus();
    };

    await expect(status({ ...running, paused: true })).resolves.toMatchObject({ paused: true });
    await expect(status({ ...running, paused: false })).resolves.toMatchObject({ paused: false });
    await expect(status(running)).resolves.toMatchObject({ paused: false });
    await expect(status({ ...running, paused: "yes" })).rejects.toThrow(
      "Invalid paused in engine status"
    );
    await expect(status({ ...running, paused: null })).rejects.toThrow(
      "Invalid paused in engine status"
    );
    await expect(
      status({
        built_in_engine: false,
        slskd: { state: "disabled" },
        current_run: null,
        errors: [],
        paused: true,
      })
    ).rejects.toThrow("paused must be false while built_in_engine is false");
  });

  it("rejects malformed or impossible EngineStatus payloads at the adapter boundary", async () => {
    const invalidPayloads = [
      null,
      { built_in_engine: false, slskd: { state: "stopped" }, current_run: null, errors: [] },
      { built_in_engine: true, slskd: { state: "disabled" }, current_run: null, errors: [] },
      {
        built_in_engine: false,
        slskd: { state: "disabled" },
        current_run: { stage: "searching" },
        errors: [],
      },
      {
        built_in_engine: false,
        slskd: { state: "disabled" },
        current_run: null,
        errors: [{ code: "yt_dlp_missing", message: "missing" }],
      },
      {
        built_in_engine: true,
        slskd: { state: "disconnected", since_unix_secs: 0 },
        current_run: null,
        errors: [],
      },
      {
        built_in_engine: true,
        slskd: { state: "disconnected" },
        current_run: null,
        errors: [],
      },
      {
        built_in_engine: true,
        slskd: { state: "logged_in", listen_port: 0 },
        current_run: null,
        errors: [],
      },
      {
        built_in_engine: true,
        slskd: { state: "restarting", attempt: 0, reason: null },
        current_run: null,
        errors: [],
      },
      {
        built_in_engine: true,
        slskd: { state: "refused" },
        current_run: null,
        errors: [],
      },
      {
        built_in_engine: true,
        slskd: { state: "refused", reason: { code: "unknown_code", message: "bad" } },
        current_run: null,
        errors: [],
      },
      {
        built_in_engine: true,
        slskd: { state: "failed", reason: { code: "slskd_unavailable", message: "missing detail" } },
        current_run: null,
        errors: [],
      },
      {
        built_in_engine: true,
        slskd: { state: "weird_state" },
        current_run: null,
        errors: [],
      },
    ];

    for (const bad of invalidPayloads) {
      const invokeMock = vi.fn(async () => bad);
      const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);
      await expect(shell.getEngineStatus()).rejects.toBeInstanceOf(Error);
    }
  });

  it("subscribes to engine:status events, parses payloads, ignores malformed ones, and cleans up", async () => {
    const listen = fakeListen();
    const shell = new TauriDesktopShell(
      vi.fn() as unknown as TauriInvokeFn,
      listen.listenFn
    );
    const received: EngineStatus[] = [];
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});

    try {
      const unsubscribe = shell.subscribeEngineStatus((status) => received.push(status));
      await listen.finishListen();

      expect(listen.listenFn).toHaveBeenCalledWith(EVENT_ENGINE_STATUS, expect.any(Function));

      listen.emit("engine:status", {
        built_in_engine: true,
        slskd: { state: "logged_in", listen_port: 50344 },
        current_run: null,
        errors: [],
      });
      listen.emit("engine:status", { bad: true });

      expect(received).toEqual([
        {
          builtInEngine: true,
          slskd: { state: "logged_in", listenPort: 50344 },
          currentRun: null,
          paused: false,
          errors: [],
        },
      ]);
      expect(warnSpy).toHaveBeenCalledTimes(1);

      unsubscribe();
      listen.emit("engine:status", {
        built_in_engine: false,
        slskd: { state: "disabled" },
        current_run: null,
        errors: [],
      });
      expect(listen.unlisten).toHaveBeenCalledTimes(1);
      expect(received).toHaveLength(1);
    } finally {
      warnSpy.mockRestore();
    }
  });

  it("stops listening to engine:status when unsubscribed before listen resolves", async () => {
    const listen = fakeListen();
    const shell = new TauriDesktopShell(
      vi.fn() as unknown as TauriInvokeFn,
      listen.listenFn
    );
    const listener = vi.fn();

    const unsubscribe = shell.subscribeEngineStatus(listener);
    unsubscribe();
    await listen.finishListen();
    listen.emit("engine:status", {
      built_in_engine: true,
      slskd: { state: "starting" },
      current_run: null,
      errors: [],
    });

    expect(listen.unlisten).toHaveBeenCalledTimes(1);
    expect(listener).not.toHaveBeenCalled();
  });

  it("parses EngineSettings from get_engine_settings and rejects malformed payloads", async () => {
    const invokeMock = vi.fn(async () => ({ built_in_engine: true }));
    const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);

    await expect(shell.getEngineSettings()).resolves.toEqual({ builtInEngine: true });
    expect(invokeMock).toHaveBeenCalledWith("get_engine_settings");

    const badShell = new TauriDesktopShell(
      vi.fn(async () => ({ built_in_engine: "yes" })) as unknown as TauriInvokeFn
    );
    await expect(badShell.getEngineSettings()).rejects.toBeInstanceOf(Error);
  });

  it("toggles built_in_engine via set_built_in_engine and parses the returned EngineStatus", async () => {
    const invokeMock = vi.fn(async (_cmd: string, args?: Record<string, unknown>) =>
      args?.enabled
        ? {
            built_in_engine: true,
            slskd: {
              state: "refused",
              reason: {
                code: "missing_credentials",
                message:
                  "Soulseek username and password are required before starting the built-in engine.",
              },
            },
            current_run: null,
            errors: [],
          }
        : {
            built_in_engine: false,
            slskd: { state: "disabled" },
            current_run: null,
            errors: [],
          }
    );
    const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);

    await expect(shell.setBuiltInEngine(true)).resolves.toEqual({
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
    });
    expect(invokeMock).toHaveBeenNthCalledWith(1, "set_built_in_engine", { enabled: true });

    await expect(shell.setBuiltInEngine(false)).resolves.toEqual({
      builtInEngine: false,
      slskd: { state: "disabled" },
      currentRun: null,
      paused: false,
      errors: [],
    });
    expect(invokeMock).toHaveBeenNthCalledWith(2, "set_built_in_engine", { enabled: false });
  });

  it("parses SoulseekAccountStatus without leaking unexpected secret fields and rejects malformed payloads", async () => {
    const invokeMock = vi
      .fn()
      .mockResolvedValueOnce({ username: null, password_configured: false })
      .mockResolvedValueOnce({
        username: "crate_digger",
        password_configured: true,
        password: "should-never-pass-through",
        slskd_api_key: "should-never-pass-through",
      });
    const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);

    await expect(shell.getSoulseekAccountStatus()).resolves.toEqual({
      username: null,
      passwordConfigured: false,
    });
    const configured = await shell.getSoulseekAccountStatus();
    expect(configured).toEqual({
      username: "crate_digger",
      passwordConfigured: true,
    });
    expect(Object.keys(configured).sort()).toEqual(["passwordConfigured", "username"]);
    expect(invokeMock).toHaveBeenCalledWith("get_soulseek_account_status");

    const badShell = new TauriDesktopShell(
      vi.fn(async () => ({ username: 123, password_configured: true })) as unknown as TauriInvokeFn
    );
    await expect(badShell.getSoulseekAccountStatus()).rejects.toBeInstanceOf(Error);
  });

  it("saves Soulseek credentials via set_soulseek_credentials and wraps string rejections", async () => {
    const invokeMock = vi
      .fn()
      .mockResolvedValueOnce({
        built_in_engine: true,
        slskd: { state: "starting" },
        current_run: null,
        errors: [],
      })
      .mockRejectedValueOnce("invalid Soulseek username: username must not be blank");
    const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);

    await expect(shell.setSoulseekCredentials("crate_digger", "secret-pass")).resolves.toEqual({
      builtInEngine: true,
      slskd: { state: "starting" },
      currentRun: null,
      paused: false,
      errors: [],
    });
    expect(invokeMock).toHaveBeenNthCalledWith(1, "set_soulseek_credentials", {
      username: "crate_digger",
      password: "secret-pass",
    });

    await expect(shell.setSoulseekCredentials("   ", "secret-pass")).rejects.toThrow(
      "invalid Soulseek username: username must not be blank"
    );
  });

  const RAW_STATUS = {
    anthropic_configured: true,
    discogs_configured: false,
    spotify_client_id_configured: true,
    spotify_client_secret_configured: true,
    spotify_connected: false,
  };
  const STATUS = {
    anthropicConfigured: true,
    discogsConfigured: false,
    spotifyClientIdConfigured: true,
    spotifyClientSecretConfigured: true,
    spotifyConnected: false,
  };

  it("maps the provider credential commands and passes null to clear", async () => {
    const invokeMock = vi.fn(async () => ({
      ...RAW_STATUS,
      anthropic_api_key: "should-never-pass-through",
    }));
    const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);

    await expect(shell.getProviderCredentialsStatus()).resolves.toEqual(STATUS);
    await expect(shell.setAnthropicApiKey("fake-key")).resolves.toEqual(STATUS);
    await shell.setDiscogsToken(null);
    await shell.setSpotifyAppCredentials("fake-id", "fake-secret");
    await shell.setSpotifyAppCredentials(null, null);
    await shell.completeSpotifyAuthUrl("http://127.0.0.1:8888/callback?code=c&state=s");
    await expect(shell.cancelSpotifyAuth()).resolves.toBeUndefined();
    await shell.disconnectSpotify();

    expect(invokeMock.mock.calls).toEqual([
      ["get_provider_credentials_status"],
      ["set_anthropic_api_key", { apiKey: "fake-key" }],
      ["set_discogs_token", { token: null }],
      ["set_spotify_app_credentials", { clientId: "fake-id", clientSecret: "fake-secret" }],
      ["set_spotify_app_credentials", { clientId: null, clientSecret: null }],
      [
        "complete_spotify_auth_url",
        { redirectUrl: "http://127.0.0.1:8888/callback?code=c&state=s" },
      ],
      ["cancel_spotify_auth"],
      ["disconnect_spotify"],
    ]);

    const badShell = new TauriDesktopShell(
      vi.fn(async () => ({
        ...RAW_STATUS,
        spotify_connected: "yes",
      })) as unknown as TauriInvokeFn
    );
    await expect(badShell.getProviderCredentialsStatus()).rejects.toThrow("spotify_connected");
  });

  it("turns a complete_spotify_auth_url rejection into a SpotifyRedirectError with its code", async () => {
    const invokeMock = vi
      .fn()
      .mockRejectedValueOnce({
        code: "no_pending_authorization",
        message: "no Spotify authorization flow is currently in progress",
      })
      .mockRejectedValueOnce({ code: "state_mismatch", message: "mismatch" })
      .mockRejectedValueOnce({ code: "authorization_denied", message: "denied" })
      .mockRejectedValueOnce({ code: null, message: "invalid Spotify callback redirect URL" })
      .mockRejectedValueOnce({ code: "something_new", message: "new failure" })
      .mockRejectedValueOnce("plain text failure");
    const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);
    const failure = async () => {
      const err = await shell.completeSpotifyAuthUrl("http://127.0.0.1:8888/callback").catch(
        (caught: unknown) => caught
      );
      expect(err).toBeInstanceOf(SpotifyRedirectError);
      const { code, message } = err as SpotifyRedirectError;
      return { code, message };
    };

    await expect(failure()).resolves.toEqual({
      code: "no_pending_authorization",
      message: "no Spotify authorization flow is currently in progress",
    });
    await expect(failure()).resolves.toEqual({ code: "state_mismatch", message: "mismatch" });
    await expect(failure()).resolves.toEqual({ code: "authorization_denied", message: "denied" });
    await expect(failure()).resolves.toEqual({
      code: null,
      message: "invalid Spotify callback redirect URL",
    });
    await expect(failure()).resolves.toEqual({ code: null, message: "new failure" });
    await expect(failure()).resolves.toEqual({ code: null, message: "plain text failure" });
  });

  it("maps start_spotify_auth with and without a loopback warning", async () => {
    const invokeMock = vi
      .fn()
      .mockResolvedValueOnce({
        redirect_uri: "http://127.0.0.1:8888/callback",
        loopback_listening: true,
      })
      .mockResolvedValueOnce({
        redirect_uri: "http://127.0.0.1:8888/callback",
        loopback_listening: false,
        loopback_warning: "Loopback port 8888 is already in use",
      });
    const shell = new TauriDesktopShell(invokeMock as unknown as TauriInvokeFn);

    await expect(shell.startSpotifyAuth()).resolves.toEqual({
      redirectUri: "http://127.0.0.1:8888/callback",
      loopbackListening: true,
      loopbackWarning: null,
    });
    await expect(shell.startSpotifyAuth()).resolves.toEqual({
      redirectUri: "http://127.0.0.1:8888/callback",
      loopbackListening: false,
      loopbackWarning: "Loopback port 8888 is already in use",
    });
    expect(invokeMock).toHaveBeenCalledWith("start_spotify_auth");
  });
});

const TRANSFER = {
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
  song_id: "tf:3ba619889fb5",
  source_type: "textfile",
  source_name: "Warmup",
  date_queued: "2026-12-07 10:00",
};

const COUNTS = { downloading: 1, queued: 0, completed: 0, failed: 0, stuck: 0 };

describe("TauriDesktopShell sync engine events", () => {
  it("delivers parsed sync:changed payloads and drops malformed ones", async () => {
    const events = fakeListen();
    const shell = new TauriDesktopShell(vi.fn() as unknown as TauriInvokeFn, events.listenFn);
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const listener = vi.fn();

    shell.subscribeSyncChanged(listener);
    await events.finishListen();
    events.emit("sync:changed", { domains: ["songs", "downloads"], source_ids: [3] });
    events.emit("sync:changed", { domains: ["playlists"], source_ids: [] });
    events.emit("sync:changed", { domains: "songs", source_ids: [] });
    events.emit("sync:changed", { domains: ["songs"], source_ids: ["3"] });
    events.emit("sync:changed", null);

    expect(listener.mock.calls).toEqual([[{ domains: ["songs", "downloads"], source_ids: [3] }]]);
    expect(warn).toHaveBeenCalledTimes(4);
    warn.mockRestore();
  });

  it("delivers parsed downloads:progress snapshots and drops malformed ones", async () => {
    const events = fakeListen();
    const shell = new TauriDesktopShell(vi.fn() as unknown as TauriInvokeFn, events.listenFn);
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const listener = vi.fn();

    shell.subscribeDownloadsProgress(listener);
    await events.finishListen();
    events.emit("downloads:progress", { downloads: [TRANSFER], counts: COUNTS });
    events.emit("downloads:progress", {
      downloads: [{ ...TRANSFER, percent: "50" }],
      counts: COUNTS,
    });
    events.emit("downloads:progress", {
      downloads: [{ ...TRANSFER, category: "paused" }],
      counts: COUNTS,
    });
    events.emit("downloads:progress", { downloads: [TRANSFER] });

    expect(listener.mock.calls).toEqual([[{ downloads: [TRANSFER], counts: COUNTS }]]);
    expect(warn).toHaveBeenCalledTimes(3);
    warn.mockRestore();
  });

  it("stops delivering and releases the Tauri listener after unsubscribe", async () => {
    const events = fakeListen();
    const shell = new TauriDesktopShell(vi.fn() as unknown as TauriInvokeFn, events.listenFn);
    const listener = vi.fn();

    const stopEarly = shell.subscribeSyncChanged(listener);
    stopEarly();
    await events.finishListen();
    expect(events.unlisten).toHaveBeenCalledTimes(1);

    const stop = shell.subscribeDownloadsProgress(listener);
    await events.finishListen();
    stop();
    events.emit("downloads:progress", { downloads: [], counts: COUNTS });

    expect(events.unlisten).toHaveBeenCalledTimes(2);
    expect(listener).not.toHaveBeenCalled();
  });
});
