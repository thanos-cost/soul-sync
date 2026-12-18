import { describe, expect, it } from "vitest";
import { ZOOM_STEPS, loadZoom, nextZoom, saveZoom, zoomActionFor } from "./appZoom";

const key = (typed: string, mods: Partial<KeyboardEventInit> = {}) =>
  new KeyboardEvent("keydown", { key: typed, metaKey: true, ...mods });

function memoryStorage(): Storage {
  const data = new Map<string, string>();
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

describe("nextZoom", () => {
  it("steps through the same levels as Safari and Chrome", () => {
    expect(ZOOM_STEPS).toEqual([0.5, 0.67, 0.75, 0.8, 0.9, 1, 1.1, 1.25, 1.5, 1.75, 2]);
    expect(nextZoom(1, "in")).toBe(1.1);
    expect(nextZoom(1.1, "in")).toBe(1.25);
    expect(nextZoom(1, "out")).toBe(0.9);
    expect(nextZoom(0.67, "out")).toBe(0.5);
  });

  it("stays within 50% and 200%", () => {
    expect(nextZoom(2, "in")).toBe(2);
    expect(nextZoom(0.5, "out")).toBe(0.5);
  });

  it("resets to 100%", () => {
    expect(nextZoom(1.75, "reset")).toBe(1);
    expect(nextZoom(0.5, "reset")).toBe(1);
  });

  it("moves from a level between steps to the next step in that direction", () => {
    expect(nextZoom(1.2, "in")).toBe(1.25);
    expect(nextZoom(1.2, "out")).toBe(1.1);
  });
});

describe("zoomActionFor", () => {
  it("maps Cmd+= and Cmd+Shift+= (Cmd+) to zoom in, Cmd+- to zoom out and Cmd+0 to reset", () => {
    expect(zoomActionFor(key("="))).toBe("in");
    expect(zoomActionFor(key("+", { shiftKey: true }))).toBe("in");
    expect(zoomActionFor(key("-"))).toBe("out");
    expect(zoomActionFor(key("0"))).toBe("reset");
  });

  it("follows the typed character, so every keyboard layout works", () => {
    // German, Spanish and Nordic keyboards type + on the key US calls BracketRight and - on Slash.
    expect(zoomActionFor(key("+", { code: "BracketRight" }))).toBe("in");
    expect(zoomActionFor(key("-", { code: "Slash" }))).toBe("out");
    // French AZERTY types - on the key US calls Equal.
    expect(zoomActionFor(key("-", { code: "Equal" }))).toBe("out");
  });

  it("ignores the keys without Cmd, with Option or Control, shifted - and 0, and other Cmd shortcuts", () => {
    expect(zoomActionFor(key("=", { metaKey: false }))).toBeNull();
    expect(zoomActionFor(key("=", { altKey: true }))).toBeNull();
    expect(zoomActionFor(key("=", { ctrlKey: true }))).toBeNull();
    expect(zoomActionFor(key("_", { shiftKey: true }))).toBeNull();
    expect(zoomActionFor(key(")", { shiftKey: true }))).toBeNull();
    expect(zoomActionFor(key("k"))).toBeNull();
  });
});

describe("loadZoom and saveZoom", () => {
  it("remember a level and read it back", () => {
    const storage = memoryStorage();
    expect(loadZoom(storage)).toBe(1);
    saveZoom(storage, 1.25);
    expect(loadZoom(storage)).toBe(1.25);
  });

  it("fall back to 100% for a missing, unreadable or out-of-range value", () => {
    const storage = memoryStorage();
    storage.setItem("soulsync:app_zoom", "banana");
    expect(loadZoom(storage)).toBe(1);
    storage.setItem("soulsync:app_zoom", "9");
    expect(loadZoom(storage)).toBe(1);
    expect(loadZoom(undefined)).toBe(1);
  });
});
