import { describe, expect, it, vi, beforeEach, afterEach } from "vitest";
import type { LibraryAdapter } from "../adapters";
import type { AudioEngineEvents, AudioEnginePort } from "../audio/audioEngine";
import type { Track } from "../types/library";
import { createPlayerStore } from "./playerStore";

function makeTrack(overrides: Partial<Track> = {}): Track {
  return {
    id: overrides.id ?? "track-1",
    root_key: "dest",
    playlist_id: "pl-1",
    playlist_name: "Late Night",
    rel_path: "Late Night/track.flac",
    filename: "track.flac",
    title: overrides.title ?? "Track One",
    artist: overrides.artist ?? "Four Tet",
    album: "Sixteen Oceans",
    track_number: 1,
    duration_secs: overrides.duration_secs ?? 240,
    size_bytes: 32_000_000,
    format: overrides.format ?? "FLAC",
    mime_type: overrides.mime_type ?? "audio/flac",
    bitrate: 1024,
    sample_rate: 44100,
    bit_depth: 16,
    has_artwork: false,
    lossless: true,
    key: null,
    bpm: null,
    analysis: "none",
    tag_ids: [],
    ...overrides,
  };
}

function createFakeEngine(unplayableFormats: string[] = []) {
  const blocked = new Set(unplayableFormats.map((f) => f.toUpperCase()));
  let events: Partial<AudioEngineEvents> = {};

  const engine: AudioEnginePort & {
    triggerEnded: () => void;
    triggerTimeUpdate: (t: number) => void;
    triggerWaiting: () => void;
    triggerPlaying: () => void;
    triggerError: (msg: string) => void;
    loadAndPlay: ReturnType<typeof vi.fn>;
    play: ReturnType<typeof vi.fn>;
    pause: ReturnType<typeof vi.fn>;
    stop: ReturnType<typeof vi.fn>;
    seek: ReturnType<typeof vi.fn>;
    setVolume: ReturnType<typeof vi.fn>;
    setMuted: ReturnType<typeof vi.fn>;
  } = {
    canPlayMime: vi.fn(() => true),
    canPlayTrack: vi.fn((track) => !blocked.has(track.format.toUpperCase())),
    loadAndPlay: vi.fn(async () => {}),
    play: vi.fn(async () => {}),
    pause: vi.fn<AudioEnginePort["pause"]>(),
    stop: vi.fn<AudioEnginePort["stop"]>(),
    seek: vi.fn<AudioEnginePort["seek"]>(),
    setVolume: vi.fn<AudioEnginePort["setVolume"]>(),
    setMuted: vi.fn<AudioEnginePort["setMuted"]>(),
    bindEvents: vi.fn((ev) => {
      events = ev;
      return () => {
        events = {};
      };
    }),
    bindMediaSession: vi.fn(),
    triggerEnded: () => events.onEnded?.(),
    triggerTimeUpdate: (t: number) => events.onTimeUpdate?.(t),
    triggerWaiting: () => events.onWaiting?.(),
    triggerPlaying: () => events.onPlaying?.(),
    triggerError: (msg: string) => events.onError?.(msg),
  };

  return engine;
}

function createFakeLibrary(overrides: Partial<LibraryAdapter> = {}): LibraryAdapter {
  let tokenSeq = 0;
  return {
    kind: "tauri",
    listRoots: vi.fn(async () => []),
    listPlaylists: vi.fn(async () => []),
    getPlaylist: vi.fn(async () => ({
      playlist: {
        id: "pl-1",
        root_key: "dest",
        name: "Late Night",
        rel_path: "Late Night",
        track_count: 0,
        total_duration_secs: 0,
        total_size_bytes: 0,
        lossless_count: 0,
        lossless_pct: 0,
        updated_at: null,
        artwork_track_ids: [],
      },
      tracks: [],
    })),
    getTrack: vi.fn(async () => null),
    searchTracks: vi.fn(async () => []),
    rescan: vi.fn(async () => ({ playlists: 0, tracks: 0 })),
    getStreamUrl: vi.fn(async (trackId: string) => {
      tokenSeq += 1;
      return `http://127.0.0.1:43210/tracks/${trackId}/stream?token=ephemeral-${tokenSeq}`;
    }),
    getArtworkUrl: vi.fn(async () => null),
    getWaveform: vi.fn(async () => ({ status: "ready" as const, peaks: [0.2, 0.8, 0.5] })),
    ...overrides,
  };
}

function createMemoryStorage(): Storage {
  const map = new Map<string, string>();
  return {
    get length() {
      return map.size;
    },
    clear: () => map.clear(),
    getItem: (k: string) => map.get(k) ?? null,
    key: (i: number) => Array.from(map.keys())[i] ?? null,
    removeItem: (k: string) => {
      map.delete(k);
    },
    setItem: (k: string, v: string) => {
      map.set(k, v);
    },
  };
}

describe("playerStore", () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("plays, pauses, resumes, seeks, and explicitly stops resetting time & state", async () => {
    const engine = createFakeEngine();
    const library = createFakeLibrary();
    const storage = createMemoryStorage();
    const store = createPlayerStore({ engine, library, storage });

    const track = makeTrack({ id: "t1", title: "Baby", duration_secs: 200 });
    await store.getState().playTrack(track, [track]);

    expect(store.getState().status).toBe("playing");
    expect(store.getState().currentTrack?.id).toBe("t1");
    expect(engine.loadAndPlay).toHaveBeenCalledTimes(1);

    // Seek clamps within [0, duration]
    store.getState().seekTo(75);
    expect(engine.seek).toHaveBeenCalledWith(75);
    expect(store.getState().currentTime).toBe(75);

    store.getState().seekTo(999);
    expect(store.getState().currentTime).toBe(200);

    // Pause
    await store.getState().togglePlayPause();
    expect(engine.pause).toHaveBeenCalledTimes(1);
    expect(store.getState().status).toBe("paused");

    // Resume
    await store.getState().togglePlayPause();
    expect(engine.play).toHaveBeenCalledTimes(1);
    expect(store.getState().status).toBe("playing");

    // Explicit Stop resets currentTime to 0 and clears active playback state
    store.getState().stop();
    expect(engine.stop).toHaveBeenCalledTimes(1);
    expect(store.getState().status).toBe("stopped");
    expect(store.getState().currentTime).toBe(0);

    // Pressing Play after Stop resolves a fresh stream URL on demand
    await store.getState().togglePlayPause();
    expect(library.getStreamUrl).toHaveBeenCalledTimes(2);
    expect(engine.loadAndPlay).toHaveBeenCalledTimes(2);
    expect(store.getState().status).toBe("playing");
  });

  it("resolves stream URLs fresh on demand and NEVER persists them to storage", async () => {
    const engine = createFakeEngine();
    const library = createFakeLibrary();
    const storage = createMemoryStorage();
    const store = createPlayerStore({ engine, library, storage });

    const track = makeTrack({ id: "secret-token-track" });
    await store.getState().playTrack(track);
    store.getState().setVolume(0.6);
    store.getState().toggleShuffle();

    const firstUrl = engine.loadAndPlay.mock.calls[0][0] as string;
    expect(firstUrl).toContain("ephemeral-1");

    // Stop and play again -> must request new stream URL with rotated token
    store.getState().stop();
    await store.getState().togglePlayPause();
    const secondUrl = engine.loadAndPlay.mock.calls[1][0] as string;
    expect(secondUrl).toContain("ephemeral-2");

    // Inspect EVERY key in storage — no stream URL or token may ever appear
    for (let i = 0; i < storage.length; i += 1) {
      const key = storage.key(i)!;
      const val = storage.getItem(key) ?? "";
      expect(val).not.toContain("ephemeral-");
      expect(val).not.toContain("/stream");
      expect(val).not.toContain("token=");
    }
  });

  it("handles next, previous (>3s restart vs prev track), shuffle, and repeat modes (off/all/one)", async () => {
    const engine = createFakeEngine();
    const library = createFakeLibrary();
    // Deterministic random always returning 0.9 -> picks last track on shuffle
    const store = createPlayerStore({ engine, library, random: () => 0.9 });

    const t1 = makeTrack({ id: "t1", title: "One" });
    const t2 = makeTrack({ id: "t2", title: "Two" });
    const t3 = makeTrack({ id: "t3", title: "Three" });

    await store.getState().playTrack(t1, [t1, t2, t3]);
    expect(store.getState().queueIndex).toBe(0);

    // Next -> t2
    await store.getState().next();
    expect(store.getState().currentTrack?.id).toBe("t2");

    // Previous when currentTime > 3 restarts t2 instead of going to t1
    engine.triggerTimeUpdate(12);
    await store.getState().previous();
    expect(store.getState().currentTrack?.id).toBe("t2");
    expect(store.getState().currentTime).toBe(0);

    // Previous when currentTime <= 3 moves back to t1
    await store.getState().previous();
    expect(store.getState().currentTrack?.id).toBe("t1");

    // Repeat cycle: off -> all -> one -> off
    expect(store.getState().repeat).toBe("off");
    store.getState().cycleRepeat();
    expect(store.getState().repeat).toBe("all");

    // With repeat === "all", next from last track wraps to index 0
    await store.getState().playQueueIndex(2);
    await store.getState().next();
    expect(store.getState().currentTrack?.id).toBe("t1");

    // With repeat === "one", track end replays the exact same track
    store.getState().cycleRepeat();
    expect(store.getState().repeat).toBe("one");
    await store.getState().next(true);
    expect(store.getState().currentTrack?.id).toBe("t1");

    // With repeat === "off", track end at last item stops cleanly
    store.getState().cycleRepeat();
    expect(store.getState().repeat).toBe("off");
    await store.getState().playQueueIndex(2);
    await store.getState().next(true);
    expect(store.getState().status).toBe("stopped");

    // Shuffle jumps using injected random
    store.getState().toggleShuffle();
    await store.getState().playTrack(t1, [t1, t2, t3]);
    await store.getState().next();
    expect(store.getState().currentTrack?.id).toBe("t3");
  });

  it("manages queue operations: enqueueNext, addToQueue, moveQueueItem, removeFromQueue", async () => {
    const engine = createFakeEngine();
    const library = createFakeLibrary();
    const store = createPlayerStore({ engine, library });

    const t1 = makeTrack({ id: "t1" });
    const t2 = makeTrack({ id: "t2" });
    const t3 = makeTrack({ id: "t3" });
    const t4 = makeTrack({ id: "t4" });

    await store.getState().playTrack(t1, [t1, t2]);
    store.getState().enqueueNext(t3);
    expect(store.getState().queue.map((t) => t.id)).toEqual(["t1", "t3", "t2"]);

    store.getState().addToQueue(t4);
    expect(store.getState().queue.map((t) => t.id)).toEqual(["t1", "t3", "t2", "t4"]);

    store.getState().moveQueueItem(3, 1);
    expect(store.getState().queue.map((t) => t.id)).toEqual(["t1", "t4", "t3", "t2"]);

    store.getState().removeFromQueue(2);
    expect(store.getState().queue.map((t) => t.id)).toEqual(["t1", "t4", "t2"]);
    expect(store.getState().queueIndex).toBe(0);
  });

  it("auto-skips unplayable AIFF tracks with a helpful toast and plays the next FLAC", async () => {
    const engine = createFakeEngine(["AIFF"]);
    const library = createFakeLibrary();
    const notify = vi.fn();
    const store = createPlayerStore({ engine, library, notify });

    const aiffTrack = makeTrack({
      id: "aiff-1",
      title: "Studio Master",
      format: "AIFF",
      mime_type: "audio/aiff",
    });
    const flacTrack = makeTrack({
      id: "flac-1",
      title: "Playable Cut",
      format: "FLAC",
      mime_type: "audio/flac",
    });

    await store.getState().playTrack(aiffTrack, [aiffTrack, flacTrack]);

    expect(notify).toHaveBeenCalledWith(
      expect.stringContaining("AIFF playback requires Safari or the SoulSync Mac app"),
      "warning"
    );
    expect(store.getState().currentTrack?.id).toBe("flac-1");
    expect(store.getState().status).toBe("playing");
  });

  it("polls pending waveforms until ready", async () => {
    const engine = createFakeEngine();
    const getWaveform = vi
      .fn()
      .mockResolvedValueOnce({ status: "pending" as const })
      .mockResolvedValueOnce({ status: "ready" as const, peaks: [0.1, 0.9, 0.4] });
    const library = createFakeLibrary({ getWaveform });
    const store = createPlayerStore({ engine, library });

    await store.getState().ensureWaveform("wf-track");
    expect(store.getState().waveformCache["wf-track"]?.status).toBe("pending");

    await vi.advanceTimersByTimeAsync(1600);
    expect(store.getState().waveformCache["wf-track"]).toEqual({
      status: "ready",
      peaks: [0.1, 0.9, 0.4],
    });
  });

  it("cancels in-flight getStreamUrl load when clearQueue is called while loading (CR1-B12)", async () => {
    const engine = createFakeEngine();
    const notify = vi.fn();
    let resolveStream!: (url: string) => void;
    const getStreamUrl = vi.fn(
      () =>
        new Promise<string>((resolve) => {
          resolveStream = resolve;
        })
    );
    const library = createFakeLibrary({ getStreamUrl });
    const store = createPlayerStore({ engine, library, notify });

    const t1 = makeTrack({ id: "t1", title: "Loading Track" });
    const t2 = makeTrack({ id: "t2", title: "Up Next" });

    const playPromise = store.getState().playTrack(t1, [t1, t2]);
    expect(store.getState().status).toBe("loading");

    // User clicks Clear while getStreamUrl() is still pending
    store.getState().clearQueue();
    expect(engine.stop).toHaveBeenCalledTimes(1);
    expect(store.getState().status).toBe("stopped");
    expect(store.getState().queue).toEqual([t1]);

    // Deferred getStreamUrl resolves later -> MUST NOT play audio or show error toast
    resolveStream("http://127.0.0.1:43210/tracks/t1/stream?token=stale");
    await playPromise;

    expect(engine.loadAndPlay).not.toHaveBeenCalled();
    expect(notify).not.toHaveBeenCalled();
    expect(store.getState().status).toBe("stopped");
  });

  it("pauses cleanly on Space/togglePlayPause while buffering instead of restarting from 0 (CR1-B13)", async () => {
    const engine = createFakeEngine();
    const library = createFakeLibrary();
    const store = createPlayerStore({ engine, library });

    const track = makeTrack({ id: "buf-1", title: "Buffering Cut", duration_secs: 300 });
    await store.getState().playTrack(track, [track]);
    expect(engine.loadAndPlay).toHaveBeenCalledTimes(1);

    // Advance playback to 42s and simulate mid-track buffering ("waiting" -> "loading")
    engine.triggerTimeUpdate(42);
    engine.triggerWaiting();
    expect(store.getState().status).toBe("loading");
    expect(store.getState().currentTime).toBe(42);

    // Pressing Space while status === "loading" pauses cleanly without calling loadAndPlay
    await store.getState().togglePlayPause();
    expect(engine.pause).toHaveBeenCalledTimes(1);
    expect(engine.loadAndPlay).toHaveBeenCalledTimes(1);
    expect(store.getState().status).toBe("paused");
    expect(store.getState().currentTime).toBe(42);

    // Pressing Space again resumes via engine.play() from 42s
    await store.getState().togglePlayPause();
    expect(engine.play).toHaveBeenCalledTimes(1);
    expect(engine.loadAndPlay).toHaveBeenCalledTimes(1);
    expect(store.getState().status).toBe("playing");
  });

  it("auto-skips bounded consecutive playback errors on onError and resets counter on onPlaying (CR1-B14)", async () => {
    const engine = createFakeEngine();
    const library = createFakeLibrary();
    const notify = vi.fn();
    const store = createPlayerStore({ engine, library, notify });

    const t1 = makeTrack({ id: "bad-1", title: "Mislabeled ALAC 1" });
    const t2 = makeTrack({ id: "bad-2", title: "Mislabeled ALAC 2" });
    const t3 = makeTrack({ id: "good-3", title: "Valid FLAC" });

    store.getState().cycleRepeat(); // repeat = "all" to ensure loop is strictly bounded
    await store.getState().playTrack(t1, [t1, t2, t3]);

    // First decode error -> auto-skips to t2
    engine.triggerError("Audio format could not be decoded");
    await Promise.resolve();
    await Promise.resolve();
    expect(store.getState().currentTrack?.id).toBe("bad-2");
    expect(notify).toHaveBeenCalledWith(
      expect.stringContaining('Skipped "Mislabeled ALAC 1"'),
      "warning"
    );

    // Second consecutive decode error -> auto-skips to t3
    engine.triggerError("Audio format could not be decoded");
    await Promise.resolve();
    await Promise.resolve();
    expect(store.getState().currentTrack?.id).toBe("good-3");

    // Third consecutive decode error reaches queue.length (3) -> stops auto-skipping & errors
    engine.triggerError("Audio format could not be decoded");
    expect(store.getState().status).toBe("error");
    expect(store.getState().currentTrack?.id).toBe("good-3");

    // Once onPlaying succeeds, consecutive error count resets to 0
    await store.getState().playTrack(t1, [t1, t3]);
    engine.triggerError("Decode fail");
    await Promise.resolve();
    await Promise.resolve();
    expect(store.getState().currentTrack?.id).toBe("good-3");
    engine.triggerPlaying();

    // Another error now starts a fresh count (1 < 2) and can skip again
    engine.triggerError("Transient fail");
    await Promise.resolve();
    await Promise.resolve();
    expect(store.getState().currentTrack?.id).toBe("bad-1");
  });

  it("finishes Fisher-Yates shuffle finitely with repeat=off and walks shuffle history on previous() (CR1-I14)", async () => {
    const engine = createFakeEngine();
    const library = createFakeLibrary();
    // Deterministic random -> for anchor t1 (index 0), rest [1, 2, 3] shuffles deterministically
    const store = createPlayerStore({ engine, library, random: () => 0.9 });

    const t1 = makeTrack({ id: "t1", title: "One" });
    const t2 = makeTrack({ id: "t2", title: "Two" });
    const t3 = makeTrack({ id: "t3", title: "Three" });
    const t4 = makeTrack({ id: "t4", title: "Four" });

    store.getState().toggleShuffle();
    expect(store.getState().repeat).toBe("off");

    await store.getState().playTrack(t1, [t1, t2, t3, t4]);
    const visited: string[] = [store.getState().currentTrack!.id];

    // Walk forward through the entire shuffle order
    await store.getState().next(true);
    visited.push(store.getState().currentTrack!.id);
    await store.getState().next(true);
    visited.push(store.getState().currentTrack!.id);
    await store.getState().next(true);
    visited.push(store.getState().currentTrack!.id);

    // Every track played exactly once!
    expect(new Set(visited)).toEqual(new Set(["t1", "t2", "t3", "t4"]));
    expect(visited).toHaveLength(4);

    // Walking backward via previous() retraces the exact shuffle order!
    await store.getState().previous();
    expect(store.getState().currentTrack?.id).toBe(visited[2]);
    await store.getState().previous();
    expect(store.getState().currentTrack?.id).toBe(visited[1]);
    await store.getState().previous();
    expect(store.getState().currentTrack?.id).toBe(visited[0]);

    // Walk back to the end and advance one more -> MUST stop cleanly (no infinite shuffle!)
    await store.getState().next(true);
    await store.getState().next(true);
    await store.getState().next(true);
    expect(store.getState().currentTrack?.id).toBe(visited[3]);

    await store.getState().next(true);
    expect(store.getState().status).toBe("stopped");
  });
  it("remapTrackIds swaps IDs and records, re-keys waveforms and never calls loadAndPlay", async () => {
    const engine = createFakeEngine();
    const library = createFakeLibrary();
    const store = createPlayerStore({ engine, library });

    const opener = makeTrack({ id: "old-opener", rel_path: "Warmup/opener.flac" });
    const other = makeTrack({ id: "other", title: "Other" });
    const deeper = makeTrack({ id: "old-deeper", rel_path: "Warmup/Deep/deeper.flac" });
    await store.getState().playTrack(opener, [opener, other, deeper]);
    await vi.waitFor(() => expect(store.getState().waveformCache["old-opener"]?.status).toBe("ready"));
    store.getState().seekTo(42);
    expect(engine.loadAndPlay).toHaveBeenCalledTimes(1);

    const freshOpener = makeTrack({ id: "new-opener", rel_path: "Early Hours/opener.flac" });
    const freshDeeper = makeTrack({ id: "new-deeper", rel_path: "Early Hours/Deep/deeper.flac" });
    store.getState().remapTrackIds(
      [
        { old_id: "old-opener", new_id: "new-opener" },
        { old_id: "old-deeper", new_id: "new-deeper" },
      ],
      [freshOpener, freshDeeper]
    );

    const state = store.getState();
    expect(state.currentTrack).toEqual(freshOpener);
    expect(state.queue.map((t) => t.id)).toEqual(["new-opener", "other", "new-deeper"]);
    expect(state.queue[2]).toEqual(freshDeeper);
    expect(state.queue[1]).toBe(other);
    expect(state.queueIndex).toBe(0);
    expect(state.status).toBe("playing");
    expect(state.currentTime).toBe(42);
    expect(state.waveformCache["new-opener"]).toEqual({ status: "ready", peaks: [0.2, 0.8, 0.5] });
    expect(state.waveformCache["old-opener"]).toBeUndefined();
    expect(engine.loadAndPlay).toHaveBeenCalledTimes(1);
    expect(engine.stop).not.toHaveBeenCalled();
    expect(library.getStreamUrl).toHaveBeenCalledTimes(1);

    // Pausing and resuming keeps the audio element on the URL it started with.
    await store.getState().togglePlayPause();
    await store.getState().togglePlayPause();
    expect(engine.play).toHaveBeenCalledTimes(1);
    expect(engine.loadAndPlay).toHaveBeenCalledTimes(1);
  });
});

describe("forgetting a track moved to the Trash", () => {
  it("drops every queue entry of the track and keeps the current track playing", async () => {
    const engine = createFakeEngine();
    const store = createPlayerStore({ engine, library: createFakeLibrary() });
    const [t1, t2, t3] = ["t1", "t2", "t3"].map((id) => makeTrack({ id }));
    await store.getState().playTrack(t1, [t1, t2, t3]);
    store.getState().addToQueue(t2);

    store.getState().forgetTrack("t2");

    expect(store.getState().queue.map((t) => t.id)).toEqual(["t1", "t3"]);
    expect(store.getState().currentTrack?.id).toBe("t1");
    expect(store.getState().queueIndex).toBe(0);
  });

  it("moves on to the next track when the playing track goes to the Trash", async () => {
    const engine = createFakeEngine();
    const store = createPlayerStore({ engine, library: createFakeLibrary() });
    const [t1, t2] = ["t1", "t2"].map((id) => makeTrack({ id }));
    await store.getState().playTrack(t1, [t1, t2]);

    store.getState().forgetTrack("t1");
    await vi.waitFor(() => expect(store.getState().currentTrack?.id).toBe("t2"));

    expect(store.getState().queue.map((t) => t.id)).toEqual(["t2"]);
  });

  it("stays paused and plays nothing when the paused track goes to the Trash", async () => {
    const engine = createFakeEngine();
    const store = createPlayerStore({ engine, library: createFakeLibrary() });
    const [t1, t2] = ["t1", "t2"].map((id) => makeTrack({ id }));
    await store.getState().playTrack(t1, [t1, t2]);
    await store.getState().togglePlayPause();
    expect(store.getState().status).toBe("paused");
    engine.loadAndPlay.mockClear();

    store.getState().forgetTrack("t1");
    await Promise.resolve();

    expect(engine.loadAndPlay).not.toHaveBeenCalled();
    expect(store.getState().status).not.toBe("playing");
    expect(store.getState().currentTrack).toBeNull();
    expect(store.getState().queue.map((t) => t.id)).toEqual(["t2"]);
  });

  it("stops when the track moved to the Trash was the only one", async () => {
    const engine = createFakeEngine();
    const store = createPlayerStore({ engine, library: createFakeLibrary() });
    const t1 = makeTrack({ id: "t1" });
    await store.getState().playTrack(t1, [t1]);

    store.getState().forgetTrack("t1");

    expect(engine.stop).toHaveBeenCalled();
    expect(store.getState().currentTrack).toBeNull();
    expect(store.getState().queue).toEqual([]);
  });
});
