import { describe, expect, it, vi } from "vitest";
import { renderHook, waitFor } from "@testing-library/react";
import { useAppZoom } from "./useAppZoom";

function memoryStorage(initial: Record<string, string> = {}): Storage {
  const data = new Map(Object.entries(initial));
  return {
    get length() {
      return data.size;
    },
    clear: () => data.clear(),
    getItem: (k) => data.get(k) ?? null,
    key: (i) => [...data.keys()][i] ?? null,
    removeItem: (k) => void data.delete(k),
    setItem: (k, v) => void data.set(k, v),
  };
}

const press = (typed: string, mods: Partial<KeyboardEventInit> = {}) => {
  const event = new KeyboardEvent("keydown", { key: typed, metaKey: true, cancelable: true, ...mods });
  window.dispatchEvent(event);
  return event;
};

describe("useAppZoom", () => {
  it("restores the saved level when the app starts", async () => {
    const setZoom = vi.fn(async () => {});
    renderHook(() => useAppZoom({ setZoom, storage: memoryStorage({ "soulsync:app_zoom": "1.25" }) }));
    await waitFor(() => expect(setZoom).toHaveBeenCalledWith(1.25));
  });

  it("does not touch the zoom at start when nothing is saved", () => {
    const setZoom = vi.fn(async () => {});
    renderHook(() => useAppZoom({ setZoom, storage: memoryStorage() }));
    expect(setZoom).not.toHaveBeenCalled();
  });

  it("zooms in, out and back to 100% from the keyboard and remembers each level", () => {
    const setZoom = vi.fn(async () => {});
    const storage = memoryStorage();
    renderHook(() => useAppZoom({ setZoom, storage }));

    const zoomIn = press("=");
    expect(zoomIn.defaultPrevented).toBe(true);
    expect(setZoom).toHaveBeenLastCalledWith(1.1);
    expect(storage.getItem("soulsync:app_zoom")).toBe("1.1");

    press("+", { shiftKey: true });
    expect(setZoom).toHaveBeenLastCalledWith(1.25);

    press("-");
    expect(setZoom).toHaveBeenLastCalledWith(1.1);

    press("0");
    expect(setZoom).toHaveBeenLastCalledWith(1);
    expect(storage.getItem("soulsync:app_zoom")).toBe("1");
  });

  it("works while typing in a text field", () => {
    const setZoom = vi.fn(async () => {});
    renderHook(() => useAppZoom({ setZoom, storage: memoryStorage() }));
    const input = document.createElement("input");
    document.body.appendChild(input);
    input.dispatchEvent(new KeyboardEvent("keydown", { key: "=", metaKey: true, bubbles: true }));
    expect(setZoom).toHaveBeenLastCalledWith(1.1);
    input.remove();
  });

  it("leaves other keys alone", () => {
    const setZoom = vi.fn(async () => {});
    renderHook(() => useAppZoom({ setZoom, storage: memoryStorage() }));
    const other = press("k");
    press("=", { metaKey: false });
    expect(other.defaultPrevented).toBe(false);
    expect(setZoom).not.toHaveBeenCalled();
  });

  it("does nothing outside the desktop app", () => {
    const storage = memoryStorage();
    renderHook(() => useAppZoom({ setZoom: null, storage }));
    const event = press("=");
    expect(event.defaultPrevented).toBe(false);
    expect(storage.getItem("soulsync:app_zoom")).toBeNull();
  });

  it("leaves the browser build alone even when the browser blocks storage", () => {
    const blocked = vi.spyOn(window, "localStorage", "get").mockImplementation(() => {
      throw new DOMException("blocked", "SecurityError");
    });
    try {
      expect(() => renderHook(() => useAppZoom())).not.toThrow();
    } finally {
      blocked.mockRestore();
    }
  });

  it("stops listening when the app shell unmounts", () => {
    const setZoom = vi.fn(async () => {});
    const { unmount } = renderHook(() => useAppZoom({ setZoom, storage: memoryStorage() }));
    unmount();
    press("=");
    expect(setZoom).not.toHaveBeenCalled();
  });
});
