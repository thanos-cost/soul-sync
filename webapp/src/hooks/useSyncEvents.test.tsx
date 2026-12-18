import { useLayoutEffect } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, renderHook } from "@testing-library/react";
import { setAdaptersForTest, type AppAdapters, type DesktopShell } from "../adapters";
import { useEngineStore } from "../stores/engineStore";
import { createFakeSyncEvents } from "../test/fakeSyncEvents";
import type { SyncDomain } from "../types/sync";
import { useSyncEvents } from "./useSyncEvents";

function setUp(builtInEngine: boolean) {
  const events = createFakeSyncEvents();
  setAdaptersForTest({
    desktopShell: events.shell as DesktopShell,
  } as unknown as AppAdapters);
  useEngineStore.setState({ builtInEngine });
  return events;
}

afterEach(() => {
  cleanup();
  setAdaptersForTest(null);
  useEngineStore.getState().reset();
});

describe("useSyncEvents", () => {
  it("calls the handler only for a change in one of its domains", async () => {
    const events = setUp(true);
    const onChange = vi.fn();
    renderHook(() => useSyncEvents(["downloads", "songs"], onChange));

    await events.changed(["activity"]);
    expect(onChange).not.toHaveBeenCalled();

    await events.changed(["activity", "songs"], [4]);
    expect(onChange.mock.calls).toEqual([[{ domains: ["activity", "songs"], source_ids: [4] }]]);
  });

  it("listens only while the built-in engine is on, and stops on unmount", async () => {
    const events = setUp(false);
    const onChange = vi.fn();
    const domains: SyncDomain[] = ["songs"];
    const { unmount } = renderHook(() => useSyncEvents(domains, onChange));

    expect(events.listenerCount()).toBe(0);
    act(() => useEngineStore.setState({ builtInEngine: true }));
    await events.changed(["songs"]);
    expect(onChange).toHaveBeenCalledTimes(1);

    act(() => useEngineStore.setState({ builtInEngine: false }));
    expect(events.listenerCount()).toBe(0);

    act(() => useEngineStore.setState({ builtInEngine: true }));
    unmount();
    expect(events.listenerCount()).toBe(0);
  });

  it("gives an event that arrives right after a render to that render's handler", () => {
    const events = setUp(true);
    const subscribe = vi.spyOn(events.shell, "subscribeSyncChanged");
    const first = vi.fn();
    const second = vi.fn();
    const { rerender } = renderHook(
      ({ handler }) => {
        useSyncEvents(["songs"], handler);
        // Runs inside the commit, before React runs the passive effects.
        useLayoutEffect(() => {
          if (handler === second) events.send(["songs"]);
        }, [handler]);
      },
      { initialProps: { handler: first } }
    );

    rerender({ handler: second });

    expect(first).not.toHaveBeenCalled();
    expect(second).toHaveBeenCalledTimes(1);
    expect(subscribe).toHaveBeenCalledTimes(1);
  });
});
