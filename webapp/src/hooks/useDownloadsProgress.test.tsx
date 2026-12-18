import { useLayoutEffect } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, renderHook } from "@testing-library/react";
import { setAdaptersForTest, type AppAdapters, type DesktopShell } from "../adapters";
import { useEngineStore } from "../stores/engineStore";
import { createFakeSyncEvents } from "../test/fakeSyncEvents";
import type { DownloadsProgress } from "../types/sync";
import { useDownloadsProgress } from "./useDownloadsProgress";

const SNAPSHOT: DownloadsProgress = {
  downloads: [],
  counts: { downloading: 2, queued: 0, completed: 0, failed: 0, stuck: 0 },
};

afterEach(() => {
  cleanup();
  setAdaptersForTest(null);
  useEngineStore.getState().reset();
});

describe("useDownloadsProgress", () => {
  it("passes each snapshot on while the built-in engine is on", async () => {
    const events = createFakeSyncEvents();
    setAdaptersForTest({ desktopShell: events.shell as DesktopShell } as unknown as AppAdapters);
    const onProgress = vi.fn();
    const { unmount } = renderHook(() => useDownloadsProgress(onProgress));

    await events.progress(SNAPSHOT);
    expect(onProgress).not.toHaveBeenCalled();

    act(() => useEngineStore.setState({ builtInEngine: true }));
    await events.progress(SNAPSHOT);
    expect(onProgress.mock.calls).toEqual([[SNAPSHOT]]);

    unmount();
    expect(events.listenerCount()).toBe(0);
  });

  it("gives a snapshot that arrives right after a render to that render's handler", () => {
    const events = createFakeSyncEvents();
    setAdaptersForTest({ desktopShell: events.shell as DesktopShell } as unknown as AppAdapters);
    useEngineStore.setState({ builtInEngine: true });
    const first = vi.fn();
    const second = vi.fn();
    const { rerender } = renderHook(
      ({ handler }) => {
        useDownloadsProgress(handler);
        useLayoutEffect(() => {
          if (handler === second) events.sendProgress(SNAPSHOT);
        }, [handler]);
      },
      { initialProps: { handler: first } }
    );

    rerender({ handler: second });

    expect(first).not.toHaveBeenCalled();
    expect(second.mock.calls).toEqual([[SNAPSHOT]]);
  });
});
