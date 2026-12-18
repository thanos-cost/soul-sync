import { describe, expect, it } from "vitest";
import type { Track } from "../types/library";
import { filterByTags } from "./filterByTags";

function makeTrack(id: string, tagIds: number[]): Track {
  return {
    id,
    root_key: "dest",
    playlist_id: "0123456789abcdef",
    rel_path: `Harvey Bali/${id}.wav`,
    filename: `${id}.wav`,
    title: id,
    artist: "Artist",
    album: "",
    track_number: null,
    duration_secs: 60,
    size_bytes: 1_000,
    format: "WAV",
    mime_type: "audio/wav",
    bitrate: null,
    sample_rate: 44_100,
    bit_depth: 16,
    has_artwork: false,
    lossless: true,
    key: null,
    bpm: null,
    analysis: "queued",
    tag_ids: tagIds,
  };
}

describe("filterByTags", () => {
  const house = makeTrack("house", [1]);
  const disco = makeTrack("disco", [2]);
  const both = makeTrack("both", [1, 2]);
  const untagged = makeTrack("untagged", []);
  const techno = makeTrack("techno", [3]);
  const tracks = [house, disco, both, untagged, techno];

  it("keeps the tracks that have any selected custom tag, in their order", () => {
    expect(filterByTags(tracks, [1]).map((t) => t.id)).toEqual(["house", "both"]);
    expect(filterByTags(tracks, [2, 1]).map((t) => t.id)).toEqual(["house", "disco", "both"]);
    expect(filterByTags(tracks, [9])).toEqual([]);
  });

  it("keeps every track when no custom tag is selected", () => {
    expect(filterByTags(tracks, [])).toBe(tracks);
  });
});
