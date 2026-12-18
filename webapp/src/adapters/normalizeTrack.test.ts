import { describe, expect, it } from "vitest";
import { normalizeTrack } from "./libraryAdapter";

const base = {
  id: "a1b2c3d4e5f60718",
  root_key: "dest",
  playlist_id: "0123456789abcdef",
  rel_path: "Balearic/Folamour - Ono Waterfall.flac",
  filename: "Folamour - Ono Waterfall.flac",
  title: "Ono Waterfall",
  artist: "Folamour",
  format: "FLAC",
};

describe("normalizeTrack key, BPM and analysis", () => {
  it("copies a Camelot key, an unrounded BPM and the analysis state from a Rust record", () => {
    const track = normalizeTrack({
      ...base,
      key: { camelot: "2A", source: "tag" },
      bpm: { value: 123.97, source: "analysis" },
      analysis: "not_needed",
    });

    expect(track.key).toEqual({ camelot: "2A", source: "tag" });
    expect(track.bpm).toEqual({ value: 123.97, source: "analysis" });
    expect(track.analysis).toBe("not_needed");
  });

  it("accepts every analysis state and both value sources", () => {
    for (const analysis of ["none", "not_needed", "queued", "done", "failed", "unsupported"]) {
      expect(normalizeTrack({ ...base, analysis }).analysis).toBe(analysis);
    }
    expect(normalizeTrack({ ...base, key: { camelot: "12B", source: "analysis" } }).key).toEqual({
      camelot: "12B",
      source: "analysis",
    });
    expect(normalizeTrack({ ...base, bpm: { value: 98, source: "tag" } }).bpm).toEqual({
      value: 98,
      source: "tag",
    });
  });

  it("drops a key that is not a Camelot code from 1A to 12B with a known source", () => {
    const invalidKeys: unknown[] = [
      { camelot: "13A", source: "tag" },
      { camelot: "0A", source: "tag" },
      { camelot: "08A", source: "tag" },
      { camelot: "8C", source: "tag" },
      { camelot: "8a", source: "tag" },
      { camelot: "Abm", source: "tag" },
      { camelot: "7m", source: "tag" },
      { camelot: "8A", source: "guess" },
      { camelot: "8A" },
      { camelot: 8, source: "tag" },
      "8A",
      null,
      [],
    ];
    for (const key of invalidKeys) {
      expect(normalizeTrack({ ...base, key }).key, JSON.stringify(key)).toBeNull();
    }
  });

  it("drops a BPM that is not a finite number above 0 with a known source", () => {
    const invalidBpms: unknown[] = [
      { value: 0, source: "tag" },
      { value: -120, source: "tag" },
      { value: Number.NaN, source: "tag" },
      { value: Number.POSITIVE_INFINITY, source: "tag" },
      { value: "124", source: "tag" },
      { value: 124, source: "guess" },
      { value: 124 },
      124,
      null,
    ];
    for (const bpm of invalidBpms) {
      expect(normalizeTrack({ ...base, bpm }).bpm, String(JSON.stringify(bpm))).toBeNull();
    }
  });

  it("defaults a record without key, BPM or analysis, as the dashboard sends, to no values and analysis none", () => {
    const track = normalizeTrack(base);

    expect(track.key).toBeNull();
    expect(track.bpm).toBeNull();
    expect(track.analysis).toBe("none");
    expect(normalizeTrack({ ...base, analysis: "pending" }).analysis).toBe("none");
    expect(normalizeTrack({ ...base, analysis: 3 }).analysis).toBe("none");
  });
});

describe("normalizeTrack custom tag IDs", () => {
  it("copies integer custom tag IDs and drops anything else", () => {
    expect(normalizeTrack({ ...base, tag_ids: [3, 1, 12] }).tag_ids).toEqual([3, 1, 12]);
    expect(
      normalizeTrack({
        ...base,
        tag_ids: [2, 1.5, "4", null, Number.NaN, Number.POSITIVE_INFINITY, { id: 5 }, 7],
      }).tag_ids
    ).toEqual([2, 7]);
  });

  it("defaults to no custom tags when the record has none, as the dashboard sends", () => {
    expect(normalizeTrack(base).tag_ids).toEqual([]);
    expect(normalizeTrack({ ...base, tag_ids: "1,2" }).tag_ids).toEqual([]);
    expect(normalizeTrack({ ...base, tag_ids: null }).tag_ids).toEqual([]);
  });
});

describe("normalizeTrack field names", () => {
  it("reads only the names the Rust library records use", () => {
    const track = normalizeTrack({
      track_id: "legacy-id",
      root: "share",
      file_name: "Legacy.flac",
      ext: "flac",
      mime: "audio/flac",
      track_no: 4,
      duration: 90,
      size: 1234,
      artwork: true,
    });

    expect(track.id).toBe("");
    expect(track.root_key).toBe("dest");
    expect(track.filename).toBe("");
    expect(track.format).toBe("AUDIO");
    expect(track.track_number).toBeNull();
    expect(track.duration_secs).toBe(0);
    expect(track.size_bytes).toBe(0);
    expect(track.has_artwork).toBe(false);
  });
});
