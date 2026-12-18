import { StrictMode, type ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";
import { act, renderHook } from "@testing-library/react";
import type { LibraryAdapter, PlaybackStateReport } from "../adapters";
import type { AudioEngineEvents, AudioEnginePort } from "../audio/audioEngine";
import { createPlayerStore } from "../stores/playerStore";
import type { Track } from "../types/library";
import { usePlaybackStateReport } from "./usePlaybackStateReport";

const DURATION = 240;

function track(id: string): Track {
  return {
    id,
    root_key: "dest",
    playlist_id: "pl-1",
    playlist_name: "Late Night",
    rel_path: `Late Night/${id}.flac`,
    filename: `${id}.flac`,
    title: id,
    artist: "Four Tet",
    album: "Sixteen Oceans",
    track_number: 1,
    duration_secs: DURATION,
    size_bytes: 32_000_000,
    format: "FLAC",
    mime_type: "audio/flac",
    bitrate: 1024,
    sample_rate: 44100,
    bit_depth: 16,
    has_artwork: false,
    lossless: true,
    key: null,
    bpm: null,
    analysis: "none",
    tag_ids: [],
  };
}

/** An audio element stand-in that fires the events `HtmlAudioEngine` forwards. */
function fakeAudio() {
  let events: Partial<AudioEngineEvents> = {};
  const engine: AudioEnginePort = {
    canPlayMime: () => true,
    canPlayTrack: () => true,
    loadAndPlay: vi.fn(async () => {}),
    play: vi.fn(async () => {}),
    pause: vi.fn(),
    stop: vi.fn(),
    seek: vi.fn(),
    setVolume: vi.fn(),
    setMuted: vi.fn(),
    bindEvents: (bound) => {
      events = bound;
      return () => {
        events = {};
      };
    },
    bindMediaSession: vi.fn(),
  };
  return {
    engine,
    /**
     * What `HtmlAudioEngine` forwards when a track plays to its end: time at the end, then
     * `ended`. It drops the element's `pause` at the end (see `audioEngine.test.ts`).
     */
    playToEnd: () => {
      events.onTimeUpdate?.(DURATION);
      events.onEnded?.();
    },
    timeUpdate: (time: number) => events.onTimeUpdate?.(time),
    fail: (message: string) => events.onError?.(message),
  };
}

function setup({ strict = false } = {}) {
  const audio = fakeAudio();
  const library = {
    getStreamUrl: vi.fn(async (id: string) => `http://127.0.0.1/stream/${id}`),
    getArtworkUrl: vi.fn(async () => null),
    getWaveform: vi.fn(async () => ({ status: "unavailable" })),
  } as unknown as LibraryAdapter;
  const player = createPlayerStore({ engine: audio.engine, library });
  const reports: PlaybackStateReport[] = [];
  const report = vi.fn(async (state: PlaybackStateReport) => {
    reports.push(state);
  });
  const wrapper = ({ children }: { children: ReactNode }) =>
    strict ? <StrictMode>{children}</StrictMode> : <>{children}</>;
  const view = renderHook(() => usePlaybackStateReport({ player, report }), {
    wrapper,
  });
  return { audio, player, reports, view };
}

/** Let the store's awaited stream URL and `loadAndPlay` finish. */
async function settle() {
  await act(async () => {
    for (let i = 0; i < 5; i += 1) await Promise.resolve();
  });
}

const QUEUE = [track("a"), track("b"), track("c")];

describe("usePlaybackStateReport", () => {
  it("reports stopped once when the page starts, also under StrictMode", () => {
    expect(setup().reports).toEqual(["stopped"]);
    expect(setup({ strict: true }).reports).toEqual(["stopped"]);
  });

  it("reports playing, then paused and playing again for a pause and a resume", async () => {
    const { player, reports } = setup();

    await act(() => player.getState().playTrack(QUEUE[0], QUEUE));
    await settle();
    await act(() => player.getState().togglePlayPause());
    await act(() => player.getState().togglePlayPause());

    expect(reports).toEqual(["stopped", "playing", "paused", "playing"]);
  });

  it("reports paused for a pause in the last half second of a track", async () => {
    const { audio, player, reports } = setup();

    await act(() => player.getState().playTrack(QUEUE[0], QUEUE));
    await settle();
    act(() => audio.timeUpdate(DURATION - 0.2));
    await act(() => player.getState().togglePlayPause());

    expect(reports).toEqual(["stopped", "playing", "paused"]);
  });

  it("keeps playing through the Next button", async () => {
    const { player, reports } = setup();

    await act(() => player.getState().playTrack(QUEUE[0], QUEUE));
    await settle();
    await act(() => player.getState().next());
    await settle();

    expect(player.getState().currentTrack?.id).toBe("b");
    expect(reports).toEqual(["stopped", "playing"]);
  });

  it("keeps playing when a track plays to its end and the queue moves on", async () => {
    const { audio, player, reports } = setup();

    await act(() => player.getState().playTrack(QUEUE[0], QUEUE));
    await settle();
    act(() => audio.playToEnd());
    await settle();
    act(() => audio.playToEnd());
    await settle();

    expect(player.getState().currentTrack?.id).toBe("c");
    expect(player.getState().status).toBe("playing");
    expect(reports).toEqual(["stopped", "playing"]);
  });

  it("reports ended when the queue runs out", async () => {
    const { audio, player, reports } = setup();

    await act(() => player.getState().playTrack(QUEUE[1], QUEUE.slice(0, 2)));
    await settle();
    act(() => audio.playToEnd());
    await settle();

    expect(player.getState().status).toBe("stopped");
    expect(reports).toEqual(["stopped", "playing", "ended"]);
  });

  it("reports stopped for the Stop button", async () => {
    const { player, reports } = setup();

    await act(() => player.getState().playTrack(QUEUE[0], QUEUE));
    await settle();
    act(() => player.getState().stop());

    expect(reports).toEqual(["stopped", "playing", "stopped"]);
  });

  it("reports stopped when playback fails", async () => {
    const { audio, player, reports } = setup();

    await act(() => player.getState().playTrack(QUEUE[0], [QUEUE[0]]));
    await settle();
    act(() => audio.fail("The stream ended early"));

    expect(player.getState().status).toBe("error");
    expect(reports).toEqual(["stopped", "playing", "stopped"]);
  });

  it("reports paused when a page starts on a paused player", async () => {
    const { player, reports, view } = setup();
    await act(() => player.getState().playTrack(QUEUE[0], QUEUE));
    await settle();
    await act(() => player.getState().togglePlayPause());
    view.unmount();
    reports.length = 0;

    renderHook(() =>
      usePlaybackStateReport({
        player,
        report: vi.fn(async (s) => void reports.push(s)),
      })
    );

    expect(reports).toEqual(["paused"]);
  });

  it("keeps reporting after a report fails", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const audio = fakeAudio();
    const player = createPlayerStore({
      engine: audio.engine,
      library: {
        getStreamUrl: vi.fn(async () => "http://127.0.0.1/stream/a"),
        getArtworkUrl: vi.fn(async () => null),
        getWaveform: vi.fn(async () => ({ status: "unavailable" })),
      } as unknown as LibraryAdapter,
    });
    const report = vi.fn(async (state: PlaybackStateReport) => {
      if (state === "stopped") throw new Error("IPC down");
    });
    renderHook(() => usePlaybackStateReport({ player, report }));
    await settle();

    await act(() => player.getState().playTrack(QUEUE[0], QUEUE));
    await settle();

    expect(report.mock.calls).toEqual([["stopped"], ["playing"]]);
    expect(warn).toHaveBeenCalledTimes(1);
    warn.mockRestore();
  });

  it("reports nothing outside the desktop app", async () => {
    const audio = fakeAudio();
    const player = createPlayerStore({
      engine: audio.engine,
      library: {} as LibraryAdapter,
    });
    expect(() => renderHook(() => usePlaybackStateReport({ player, report: null }))).not.toThrow();
  });
});
