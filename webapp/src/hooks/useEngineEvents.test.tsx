import { afterEach, describe, expect, it, vi } from "vitest";
import { act, renderHook, waitFor } from "@testing-library/react";
import {
  setAdaptersForTest,
  type AppAdapters,
  type DesktopShell,
  type EngineSettings,
  type EngineStatus,
  type LibraryAdapter,
  type LibraryOrganizer,
} from "../adapters";
import { DISABLED_ENGINE_STATUS } from "../types/engine";
import { fakeProviderShell } from "../test/fakeProviderShell";
import { useEngineStore } from "../stores/engineStore";
import { useEngineEvents } from "./useEngineEvents";

function setup({
  initialStatus = DISABLED_ENGINE_STATUS,
  initialSettings = { builtInEngine: initialStatus.builtInEngine },
  deferStatus = false,
}: {
  initialStatus?: EngineStatus;
  initialSettings?: EngineSettings;
  deferStatus?: boolean;
} = {}) {
  const listeners = new Set<(status: EngineStatus) => void>();
  let resolveStatus: ((status: EngineStatus) => void) | null = null;
  const getEngineStatus = vi.fn(() =>
    deferStatus
      ? new Promise<EngineStatus>((resolve) => {
          resolveStatus = resolve;
        })
      : Promise.resolve(initialStatus)
  );
  const getEngineSettings = vi.fn(async () => initialSettings);
  const setBuiltInEngine = vi.fn(async (enabled: boolean): Promise<EngineStatus> =>
    enabled
      ? {
          builtInEngine: true,
          slskd: { state: "starting" },
          currentRun: null,
          paused: false,
          errors: [],
        }
      : DISABLED_ENGINE_STATUS
  );
  const subscribeEngineStatus = vi.fn((listener: (status: EngineStatus) => void) => {
    listeners.add(listener);
    return () => {
      listeners.delete(listener);
    };
  });

  const desktopShell = {
    getEngineStatus,
    subscribeEngineStatus,
    getEngineSettings,
    setBuiltInEngine,
    getSoulseekAccountStatus: vi.fn(async () => ({ username: null, passwordConfigured: false })),
    setSoulseekCredentials: vi.fn(async () => initialStatus),
    ...fakeProviderShell(),
  } as unknown as DesktopShell;

  setAdaptersForTest({
    library: {} as LibraryAdapter,
    desktopShell,
    organizer: {} as LibraryOrganizer,
    syncApi: {} as AppAdapters["syncApi"],
  });

  return {
    desktopShell,
    getEngineStatus,
    getEngineSettings,
    subscribeEngineStatus,
    setBuiltInEngine,
    emit(status: EngineStatus) {
      act(() => {
        for (const listener of listeners) listener(status);
      });
    },
    resolveInitialStatus(status: EngineStatus = initialStatus) {
      act(() => {
        resolveStatus?.(status);
      });
    },
    listenerCount: () => listeners.size,
  };
}

afterEach(() => {
  setAdaptersForTest(null);
  useEngineStore.getState().reset();
});

describe("useEngineEvents", () => {
  it("loads initial EngineStatus at mount and applies live engine:status events until unmount", async () => {
    const initial: EngineStatus = {
      builtInEngine: true,
      slskd: { state: "starting" },
      currentRun: null,
      paused: false,
      errors: [],
    };
    const { emit, listenerCount, getEngineStatus } = setup({ initialStatus: initial });

    const { unmount } = renderHook(() => useEngineEvents());

    await waitFor(() => expect(useEngineStore.getState().status).toEqual(initial));
    expect(useEngineStore.getState().builtInEngine).toBe(true);
    expect(getEngineStatus).toHaveBeenCalledTimes(1);
    expect(listenerCount()).toBe(1);

    const loggedIn: EngineStatus = {
      builtInEngine: true,
      slskd: { state: "logged_in", listenPort: 50321 },
      currentRun: null,
      paused: false,
      errors: [],
    };
    emit(loggedIn);

    expect(useEngineStore.getState().status).toEqual(loggedIn);
    expect(useEngineStore.getState().builtInEngine).toBe(true);
    expect(getEngineStatus).toHaveBeenCalledTimes(1);

    unmount();
    expect(listenerCount()).toBe(0);
  });

  it("lets a live engine:status event win over a slower initial getEngineStatus snapshot", async () => {
    const staleSnapshot: EngineStatus = {
      builtInEngine: true,
      slskd: { state: "starting" },
      currentRun: null,
      paused: false,
      errors: [],
    };
    const liveStatus: EngineStatus = {
      builtInEngine: true,
      slskd: { state: "logged_in", listenPort: 50322 },
      currentRun: null,
      paused: false,
      errors: [],
    };
    const { emit, resolveInitialStatus } = setup({
      initialStatus: staleSnapshot,
      deferStatus: true,
    });

    const { unmount } = renderHook(() => useEngineEvents());

    emit(liveStatus);
    expect(useEngineStore.getState().status).toEqual(liveStatus);

    resolveInitialStatus(staleSnapshot);
    await Promise.resolve();
    await Promise.resolve();

    expect(useEngineStore.getState().status).toEqual(liveStatus);
    unmount();
  });

  it("does not let a slow initial getEngineStatus overwrite a setBuiltInEngine transition", async () => {
    const { resolveInitialStatus } = setup({
      initialStatus: DISABLED_ENGINE_STATUS,
      deferStatus: true,
    });

    const { unmount } = renderHook(() => useEngineEvents());

    await act(async () => {
      await useEngineStore.getState().setBuiltInEngine(true);
    });
    expect(useEngineStore.getState().status?.slskd).toEqual({ state: "starting" });

    resolveInitialStatus(DISABLED_ENGINE_STATUS);
    await Promise.resolve();
    await Promise.resolve();

    expect(useEngineStore.getState().status?.slskd).toEqual({ state: "starting" });
    expect(useEngineStore.getState().builtInEngine).toBe(true);
    unmount();
  });

  it("shares one subscription across mounted consumers and unsubscribes when the last unmounts", async () => {
    const { subscribeEngineStatus, listenerCount, emit } = setup();

    const first = renderHook(() => useEngineEvents());
    const second = renderHook(() => useEngineEvents());

    await waitFor(() => expect(useEngineStore.getState().status).toEqual(DISABLED_ENGINE_STATUS));
    expect(subscribeEngineStatus).toHaveBeenCalledTimes(1);
    expect(listenerCount()).toBe(1);

    first.unmount();
    expect(listenerCount()).toBe(1);

    const refused: EngineStatus = {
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
    emit(refused);
    expect(useEngineStore.getState().status).toEqual(refused);

    second.unmount();
    expect(listenerCount()).toBe(0);
  });
});
