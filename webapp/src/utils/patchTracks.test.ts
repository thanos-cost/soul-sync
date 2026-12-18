import { describe, expect, it } from "vitest";
import type { Track } from "../types/library";
import { patchTracks } from "./patchTracks";

function track(id: string, overrides: Partial<Track> = {}): Track {
  return {
    id,
    root_key: "dest",
    playlist_id: "fedcba9876543210",
    playlist_name: "Balearic",
    rel_path: `Balearic/${id}.flac`,
    filename: `${id}.flac`,
    title: id,
    artist: "Folamour",
    album: "",
    track_number: null,
    duration_secs: 300,
    size_bytes: 1_000,
    format: "FLAC",
    mime_type: "audio/flac",
    bitrate: null,
    sample_rate: 44_100,
    bit_depth: 16,
    has_artwork: false,
    lossless: true,
    mtime_ns: 1,
    added_at: null,
    key: null,
    bpm: null,
    analysis: "queued",
    tag_ids: [],
    ...overrides,
  };
}

describe("patchTracks", () => {
  it("swaps in fresh records by track ID and keeps every untouched row as the same object", () => {
    const a = track("a");
    const b = track("b");
    const c = track("c", { tag_ids: [1] });
    const freshB = track("b", { tag_ids: [2] });
    const freshC = track("c", { tag_ids: [] });

    const patched = patchTracks([a, b, c], [freshC, freshB]);

    expect(patched).toEqual([a, freshB, freshC]);
    expect(patched[0]).toBe(a);
    expect(patched[1]).toBe(freshB);
    expect(patched[2]).toBe(freshC);
  });

  it("ignores fresh records of tracks the list does not hold", () => {
    const a = track("a");
    const list = [a];

    expect(patchTracks(list, [track("elsewhere", { tag_ids: [1] })])).toBe(list);
    expect(patchTracks(list, [])).toBe(list);
  });

  it("replaces rows that have a fresh record and keeps every other row as the same object", () => {
    const list = [track("a"), track("b"), track("c")];
    const fresh = track("b", {
      key: { camelot: "8A", source: "analysis" },
      bpm: { value: 123.4, source: "analysis" },
      analysis: "done",
    });

    const patched = patchTracks(list, [fresh, track("not-in-list")]);

    expect(patched.map((t) => t.id)).toEqual(["a", "b", "c"]);
    expect(patched[0]).toBe(list[0]);
    expect(patched[1]).toBe(fresh);
    expect(patched[2]).toBe(list[2]);
  });

  it("returns the same list when no row has a fresh record", () => {
    const list = [track("a")];
    expect(patchTracks(list, [track("other")])).toBe(list);
    expect(patchTracks(list, [])).toBe(list);
  });
});
