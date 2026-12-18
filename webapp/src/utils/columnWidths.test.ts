import { describe, expect, it } from "vitest";
import { MIN_COLUMN_WIDTH, loadColumnWidths, saveColumnWidths } from "./columnWidths";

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

describe("column widths", () => {
  it("restores the widths it saved", () => {
    const storage = memoryStorage();
    saveColumnWidths(storage, { title: 320, artist: 210 });
    expect(loadColumnWidths(storage)).toEqual({ title: 320, artist: 210 });
  });

  it("starts with no widths when nothing is saved or storage is missing", () => {
    expect(loadColumnWidths(memoryStorage())).toEqual({});
    expect(loadColumnWidths(undefined)).toEqual({});
  });

  it("drops unknown columns, non-numbers and corrupt data, and raises tiny widths to the minimum", () => {
    const storage = memoryStorage({
      "soulsync:table_column_widths": JSON.stringify({ title: 10, album: "wide", nope: 300, key: 90 }),
    });
    expect(loadColumnWidths(storage)).toEqual({ title: MIN_COLUMN_WIDTH, key: 90 });
    expect(loadColumnWidths(memoryStorage({ "soulsync:table_column_widths": "{not json" }))).toEqual({});
  });

  it("ignores storage that throws", () => {
    const broken = {
      getItem: () => {
        throw new Error("blocked");
      },
      setItem: () => {
        throw new Error("blocked");
      },
    } as unknown as Storage;
    expect(loadColumnWidths(broken)).toEqual({});
    expect(() => saveColumnWidths(broken, { title: 300 })).not.toThrow();
  });
});
