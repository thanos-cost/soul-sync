import { useLayoutEffect } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { cleanup, renderHook } from "@testing-library/react";
import {
  setAdaptersForTest,
  type AppAdapters,
  type LibraryEvent,
  type LibraryOrganizer,
} from "../adapters";
import type { LibraryChange } from "../types/library";
import { useLibraryChange } from "./useLibraryChange";

const CHANGE: LibraryChange = { reason: "folder", track_ids: [], folder_ids: [], tracks: [] };

afterEach(() => {
  cleanup();
  setAdaptersForTest(null);
});

describe("useLibraryChange", () => {
  it("gives a change that arrives right after a render to that render's handler", () => {
    let listener: (event: LibraryEvent) => void = () => {};
    const organizer = {
      subscribe: (next: (event: LibraryEvent) => void) => {
        listener = next;
        return () => {};
      },
    } as unknown as LibraryOrganizer;
    setAdaptersForTest({ organizer } as unknown as AppAdapters);
    const first = vi.fn();
    const second = vi.fn();
    const { rerender } = renderHook(
      ({ handler }) => {
        useLibraryChange(handler);
        useLayoutEffect(() => {
          if (handler === second) listener({ type: "changed", change: CHANGE });
        }, [handler]);
      },
      { initialProps: { handler: first } }
    );

    rerender({ handler: second });

    expect(first).not.toHaveBeenCalled();
    expect(second.mock.calls).toEqual([[CHANGE]]);
  });
});
