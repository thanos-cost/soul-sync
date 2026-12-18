import { describe, expect, it } from "vitest";
import type { CustomTag, Track } from "../types/library";
import { filterTracks, nextSort, sortTracks, type TrackSort } from "./trackFilters";

function track(id: string, overrides: Partial<Track> = {}): Track {
  return {
    id,
    root_key: "dest",
    playlist_id: "pl",
    rel_path: `${id}.flac`,
    filename: `${id}.flac`,
    title: id,
    artist: "",
    album: "",
    track_number: null,
    duration_secs: 200,
    size_bytes: 1,
    format: "FLAC",
    mime_type: "audio/flac",
    bitrate: null,
    sample_rate: null,
    bit_depth: null,
    has_artwork: false,
    lossless: true,
    key: null,
    bpm: null,
    analysis: "done",
    tag_ids: [],
    ...overrides,
  };
}

const ids = (list: Track[]) => list.map((t) => t.id);
const asc = (column: TrackSort["column"]): TrackSort => ({ column, direction: "asc" });
const desc = (column: TrackSort["column"]): TrackSort => ({ column, direction: "desc" });

describe("sortTracks", () => {
  it("keeps playlist order for # ascending and reverses it for # descending", () => {
    const list = [track("c"), track("a"), track("b")];
    expect(ids(sortTracks(list, asc("order")))).toEqual(["c", "a", "b"]);
    expect(ids(sortTracks(list, desc("order")))).toEqual(["b", "a", "c"]);
  });

  it("sorts title, artist and album alphabetically in either direction", () => {
    const list = [
      track("1", { title: "Bravo", artist: "Zed", album: "Mid" }),
      track("2", { title: "alpha", artist: "Moby", album: "Alpha" }),
      track("3", { title: "Charlie", artist: "Air", album: "Zulu" }),
    ];
    expect(ids(sortTracks(list, asc("title")))).toEqual(["2", "1", "3"]);
    expect(ids(sortTracks(list, desc("title")))).toEqual(["3", "1", "2"]);
    expect(ids(sortTracks(list, asc("artist")))).toEqual(["3", "2", "1"]);
    expect(ids(sortTracks(list, asc("album")))).toEqual(["2", "1", "3"]);
    expect(ids(sortTracks(list, desc("album")))).toEqual(["3", "1", "2"]);
  });

  it("sorts format by name and duration from shortest", () => {
    const list = [
      track("1", { format: "MP3", duration_secs: 300 }),
      track("2", { format: "AIFF", duration_secs: 100 }),
      track("3", { format: "FLAC", duration_secs: 200 }),
    ];
    expect(ids(sortTracks(list, asc("format")))).toEqual(["2", "3", "1"]);
    expect(ids(sortTracks(list, asc("duration")))).toEqual(["2", "3", "1"]);
    expect(ids(sortTracks(list, desc("duration")))).toEqual(["1", "3", "2"]);
  });

  it("sorts key in Camelot order with tracks without a key last in both directions", () => {
    const key = (camelot: string) => ({ camelot, source: "tag" as const });
    const list = [
      track("10A", { key: key("10A") }),
      track("none"),
      track("2B", { key: key("2B") }),
      track("2A", { key: key("2A") }),
      track("1B", { key: key("1B") }),
    ];
    expect(ids(sortTracks(list, asc("key")))).toEqual(["1B", "2A", "2B", "10A", "none"]);
    expect(ids(sortTracks(list, desc("key")))).toEqual(["10A", "2B", "2A", "1B", "none"]);
  });

  it("sorts BPM numerically with tracks without a BPM last in both directions", () => {
    const bpm = (value: number) => ({ value, source: "analysis" as const });
    const list = [
      track("128", { bpm: bpm(128) }),
      track("none"),
      track("90", { bpm: bpm(90.4) }),
      track("174", { bpm: bpm(174) }),
    ];
    expect(ids(sortTracks(list, asc("bpm")))).toEqual(["90", "128", "174", "none"]);
    expect(ids(sortTracks(list, desc("bpm")))).toEqual(["174", "128", "90", "none"]);
  });

  it("sorts tags by the first custom tag name in tag bar order, untagged last", () => {
    // Tag bar order: Zouk first, then Acid, then House.
    const tags = [
      { id: 3, name: "Zouk", track_count: 1 },
      { id: 1, name: "Acid", track_count: 1 },
      { id: 2, name: "House", track_count: 1 },
    ] as CustomTag[];
    const list = [
      track("house", { tag_ids: [2] }),
      track("untagged"),
      track("acid-zouk", { tag_ids: [1, 3] }),
      track("acid", { tag_ids: [1] }),
    ];
    // "acid-zouk" shows Zouk first in tag bar order, so it sorts by "Zouk".
    expect(ids(sortTracks(list, asc("tags"), tags))).toEqual([
      "acid",
      "house",
      "acid-zouk",
      "untagged",
    ]);
    expect(ids(sortTracks(list, desc("tags"), tags))).toEqual([
      "acid-zouk",
      "house",
      "acid",
      "untagged",
    ]);
  });
});

describe("nextSort", () => {
  it("sorts a new column ascending and reverses the active column", () => {
    expect(nextSort(asc("order"), "title")).toEqual(asc("title"));
    expect(nextSort(asc("title"), "title")).toEqual(desc("title"));
    expect(nextSort(desc("title"), "title")).toEqual(asc("title"));
    expect(nextSort(desc("title"), "bpm")).toEqual(asc("bpm"));
  });
});

describe("filterTracks", () => {
  it("filters by text and format, then sorts", () => {
    const list = [
      track("b", { title: "Beta", format: "MP3" }),
      track("a", { title: "Alpha" }),
      track("c", { title: "Gamma" }),
    ];
    expect(ids(filterTracks(list, "a", "flac", asc("title")))).toEqual(["a", "c"]);
  });
});
