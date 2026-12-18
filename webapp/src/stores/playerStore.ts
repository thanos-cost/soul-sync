import { create, type StoreApi, type UseBoundStore } from "zustand";
import { getAdapters, type LibraryAdapter } from "../adapters";
import { getAudioEngine, type AudioEnginePort } from "../audio/audioEngine";
import type { IdChange, Track } from "../types/library";
import { useToastStore, type ToastTone } from "./toastStore";

export type PlaybackStatus = "idle" | "loading" | "playing" | "paused" | "stopped" | "error";
export type RepeatMode = "off" | "all" | "one";

export interface WaveformCacheEntry {
  status: "loading" | "ready" | "pending" | "unavailable";
  peaks?: number[];
}

export interface PlayerState {
  currentTrack: Track | null;
  queue: Track[];
  queueIndex: number;
  shuffleOrder: number[];
  shufflePos: number;
  status: PlaybackStatus;
  errorMessage: string | null;
  currentTime: number;
  duration: number;
  volume: number;
  muted: boolean;
  shuffle: boolean;
  repeat: RepeatMode;
  queueDrawerOpen: boolean;
  waveformCache: Record<string, WaveformCacheEntry>;

  playTrack: (
    track: Track,
    playlistTracks?: Track[],
    startAtSeconds?: number
  ) => Promise<void>;
  playQueueIndex: (index: number, startAtSeconds?: number) => Promise<void>;
  togglePlayPause: () => Promise<void>;
  stop: () => void;
  next: (fromTrackEnd?: boolean) => Promise<void>;
  previous: () => Promise<void>;
  seekTo: (seconds: number) => void;
  toggleShuffle: () => void;
  cycleRepeat: () => void;
  setVolume: (volume: number) => void;
  toggleMute: () => void;
  enqueueNext: (track: Track) => void;
  addToQueue: (track: Track) => void;
  removeFromQueue: (index: number) => void;
  /**
   * Drops a track moved to the Trash from the queue. When it is the current track and playing,
   * playback moves on to the next track, or stops when none is left. When it is the current
   * track and paused, the player stops and starts nothing.
   */
  forgetTrack: (trackId: string) => void;
  moveQueueItem: (fromIndex: number, toIndex: number) => void;
  clearQueue: () => void;
  toggleQueueDrawer: (open?: boolean) => void;
  ensureWaveform: (trackId: string) => Promise<void>;
  resetWaveforms: () => void;
  /**
   * Swaps renamed track IDs for their new IDs in the current track and the queue, using the
   * fresh records, and moves their cached waveforms. The audio engine keeps playing the URL
   * it loaded, which the old ID keeps serving.
   */
  remapTrackIds: (changes: IdChange[], tracks: Track[]) => void;
  playFromSources: (trackId: string) => Promise<boolean>;
  canPlayTrack: (track: Pick<Track, "mime_type" | "format">) => boolean;
}

const PREFS_STORAGE_KEY = "soulsync:player_prefs";

interface PersistedPrefs {
  volume: number;
  muted: boolean;
  shuffle: boolean;
  repeat: RepeatMode;
}

function loadPrefs(storage?: Storage): PersistedPrefs {
  const defaults: PersistedPrefs = {
    volume: 0.85,
    muted: false,
    shuffle: false,
    repeat: "off",
  };
  if (!storage) return defaults;
  try {
    const raw = storage.getItem(PREFS_STORAGE_KEY);
    if (!raw) return defaults;
    const parsed = JSON.parse(raw) as Partial<PersistedPrefs>;
    return {
      volume:
        typeof parsed.volume === "number" && Number.isFinite(parsed.volume)
          ? Math.max(0, Math.min(1, parsed.volume))
          : defaults.volume,
      muted: typeof parsed.muted === "boolean" ? parsed.muted : defaults.muted,
      shuffle: typeof parsed.shuffle === "boolean" ? parsed.shuffle : defaults.shuffle,
      repeat:
        parsed.repeat === "off" || parsed.repeat === "all" || parsed.repeat === "one"
          ? parsed.repeat
          : defaults.repeat,
    };
  } catch {
    return defaults;
  }
}

function savePrefs(storage: Storage | undefined, prefs: PersistedPrefs): void {
  if (!storage) return;
  try {
    // Only user preferences are persisted — NEVER stream URLs or Tauri session tokens.
    storage.setItem(PREFS_STORAGE_KEY, JSON.stringify(prefs));
  } catch {
    // Ignore quota or storage restriction errors
  }
}

function unplayableReason(format: string): string {
  const fmt = (format || "Audio").toUpperCase();
  if (fmt === "AIFF" || fmt === "AIF" || fmt === "ALAC") {
    return `${fmt} playback requires Safari or the SoulSync Mac app`;
  }
  return `${fmt} format cannot be decoded in this browser`;
}

function fisherYatesShuffle(indices: number[], random: () => number): number[] {
  const arr = [...indices];
  for (let i = 0; i < arr.length - 1; i += 1) {
    const j = i + Math.floor(random() * (arr.length - i));
    [arr[i], arr[j]] = [arr[j], arr[i]];
  }
  return arr;
}

function buildShuffleOrder(
  length: number,
  anchorIndex: number,
  random: () => number
): { shuffleOrder: number[]; shufflePos: number } {
  if (length <= 0) {
    return { shuffleOrder: [], shufflePos: -1 };
  }
  if (anchorIndex >= 0 && anchorIndex < length) {
    const rest: number[] = [];
    for (let i = 0; i < length; i += 1) {
      if (i !== anchorIndex) rest.push(i);
    }
    return {
      shuffleOrder: [anchorIndex, ...fisherYatesShuffle(rest, random)],
      shufflePos: 0,
    };
  }
  const all = Array.from({ length }, (_, i) => i);
  return {
    shuffleOrder: fisherYatesShuffle(all, random),
    shufflePos: -1,
  };
}

function remapIndexAfterMove(idx: number, fromIndex: number, toIndex: number): number {
  if (idx === fromIndex) return toIndex;
  if (fromIndex < idx && toIndex >= idx) return idx - 1;
  if (fromIndex > idx && toIndex <= idx) return idx + 1;
  return idx;
}

export interface PlayerStoreDeps {
  engine: AudioEnginePort;
  library: LibraryAdapter;
  notify?: (message: string, tone?: ToastTone) => void;
  storage?: Storage;
  random?: () => number;
}

export function createPlayerStore(
  deps: PlayerStoreDeps
): UseBoundStore<StoreApi<PlayerState>> {
  const { engine, library, notify, storage, random = Math.random } = deps;
  const initialPrefs = loadPrefs(storage);
  engine.setVolume(initialPrefs.volume);
  engine.setMuted(initialPrefs.muted);

  let playRequestSeq = 0;
  let hasLoadedCurrentSrc = false;
  let consecutiveErrors = 0;
  const waveformInFlight = new Set<string>();
  const waveformPollTimers = new Map<string, ReturnType<typeof setTimeout>>();
  const waveformAttempts = new Map<string, number>();

  const persistCurrentPrefs = (state: PlayerState) => {
    savePrefs(storage, {
      volume: state.volume,
      muted: state.muted,
      shuffle: state.shuffle,
      repeat: state.repeat,
    });
  };

  interface ShuffleContext {
    order: number[];
    pos: number;
  }

  const ensureValidShuffle = (state: PlayerState): ShuffleContext => {
    if (
      state.shuffleOrder.length === state.queue.length &&
      state.shufflePos >= 0 &&
      state.shufflePos < state.shuffleOrder.length &&
      state.shuffleOrder[state.shufflePos] === state.queueIndex
    ) {
      return { order: state.shuffleOrder, pos: state.shufflePos };
    }
    if (state.shuffleOrder.length === state.queue.length && state.queueIndex >= 0) {
      const existingPos = state.shuffleOrder.indexOf(state.queueIndex);
      if (existingPos >= 0) {
        return { order: state.shuffleOrder, pos: existingPos };
      }
    }
    const built = buildShuffleOrder(state.queue.length, state.queueIndex, random);
    return { order: built.shuffleOrder, pos: built.shufflePos };
  };

  const computeNextStep = (
    state: PlayerState,
    fromTrackEnd: boolean,
    mutateShuffleCycle: boolean
  ): { index: number; shuffleCtx?: ShuffleContext } | null => {
    const { queue, queueIndex, shuffle, repeat } = state;
    if (queue.length === 0) return null;

    if (fromTrackEnd && repeat === "one") {
      const idx = queueIndex >= 0 ? queueIndex : 0;
      return {
        index: idx,
        shuffleCtx: shuffle ? ensureValidShuffle(state) : undefined,
      };
    }

    if (shuffle) {
      const ctx = ensureValidShuffle(state);
      const nextPos = ctx.pos + 1;
      if (nextPos < ctx.order.length) {
        return {
          index: ctx.order[nextPos],
          shuffleCtx: { order: ctx.order, pos: nextPos },
        };
      }
      if (repeat === "all") {
        if (!mutateShuffleCycle) {
          return { index: ctx.order[0] ?? 0, shuffleCtx: { order: ctx.order, pos: 0 } };
        }
        const all = Array.from({ length: queue.length }, (_, i) => i);
        const nextOrder = fisherYatesShuffle(all, random);
        if (nextOrder.length > 1 && nextOrder[0] === queueIndex) {
          [nextOrder[0], nextOrder[1]] = [nextOrder[1], nextOrder[0]];
        }
        return {
          index: nextOrder[0],
          shuffleCtx: { order: nextOrder, pos: 0 },
        };
      }
      return null;
    }

    const candidate = queueIndex + 1;
    if (candidate < queue.length) {
      return { index: candidate };
    }
    if (repeat === "all") {
      return { index: 0 };
    }
    return null;
  };

  const store = create<PlayerState>((set, get) => {
    const startPlaybackAt = async (
      queue: Track[],
      startIndex: number,
      startAtSeconds = 0,
      direction: 1 | -1 = 1,
      shuffleCtx?: ShuffleContext
    ) => {
      if (queue.length === 0 || startIndex < 0 || startIndex >= queue.length) {
        playRequestSeq += 1;
        hasLoadedCurrentSrc = false;
        engine.stop();
        set({
          status: "stopped",
          currentTime: 0,
          errorMessage: null,
        });
        return;
      }

      let idx = startIndex;
      let shufflePosCur = shuffleCtx ? shuffleCtx.pos : -1;
      let skippedAny = false;
      let lastUnplayableFormat = "";

      for (let attempts = 0; attempts < queue.length; attempts += 1) {
        const candidate = queue[idx];
        if (engine.canPlayTrack(candidate)) {
          const reqId = ++playRequestSeq;
          hasLoadedCurrentSrc = false;
          set((prev) => ({
            queue,
            queueIndex: idx,
            shuffleOrder: shuffleCtx
              ? shuffleCtx.order
              : prev.shuffle
                ? prev.shuffleOrder
                : [],
            shufflePos: shuffleCtx
              ? shufflePosCur
              : prev.shuffle
                ? prev.shuffleOrder.indexOf(idx)
                : -1,
            currentTrack: candidate,
            status: "loading",
            errorMessage: null,
            currentTime: startAtSeconds > 0 ? startAtSeconds : 0,
            duration: candidate.duration_secs || 0,
          }));

          // Kick off waveform fetch in parallel (fire-and-forget)
          void get().ensureWaveform(candidate.id);

          try {
            // Always resolve stream URL on demand at play time (never persisted)
            const [streamUrl, artworkUrl] = await Promise.all([
              library.getStreamUrl(candidate.id),
              candidate.has_artwork
                ? library.getArtworkUrl(candidate.id).catch(() => null)
                : Promise.resolve(null),
            ]);

            if (reqId !== playRequestSeq) return;

            hasLoadedCurrentSrc = true;
            await engine.loadAndPlay(
              streamUrl,
              {
                title: candidate.title,
                artist: candidate.artist,
                album: candidate.album || candidate.playlist_name,
                artworkUrl,
              },
              startAtSeconds
            );

            if (reqId !== playRequestSeq) return;
            set({ status: "playing", errorMessage: null });
          } catch (err) {
            if (reqId !== playRequestSeq) return;
            hasLoadedCurrentSrc = false;
            const message = err instanceof Error ? err.message : "Failed to start playback";
            set({ status: "error", errorMessage: message });
            notify?.(message, "error");
          }
          return;
        }

        // Track is unplayable in current browser codec environment
        lastUnplayableFormat = candidate.format;
        if (!skippedAny) {
          skippedAny = true;
          notify?.(
            `Skipped "${candidate.title}" — ${unplayableReason(candidate.format)}`,
            "warning"
          );
        }

        if (shuffleCtx && shuffleCtx.order.length === queue.length && shufflePosCur >= 0) {
          const nextPos = shufflePosCur + direction;
          if (nextPos >= 0 && nextPos < shuffleCtx.order.length) {
            shufflePosCur = nextPos;
            idx = shuffleCtx.order[shufflePosCur];
          } else if (get().repeat === "all") {
            shufflePosCur = (nextPos + shuffleCtx.order.length) % shuffleCtx.order.length;
            idx = shuffleCtx.order[shufflePosCur];
          } else {
            break;
          }
        } else {
          const nextIdx = idx + direction;
          if (nextIdx >= 0 && nextIdx < queue.length) {
            idx = nextIdx;
          } else if (get().repeat === "all") {
            idx = (nextIdx + queue.length) % queue.length;
          } else {
            break;
          }
        }
      }

      // No playable tracks remained
      playRequestSeq += 1;
      hasLoadedCurrentSrc = false;
      engine.stop();
      const msg = unplayableReason(lastUnplayableFormat);
      set({
        queue,
        queueIndex: startIndex,
        currentTrack: queue[startIndex] ?? null,
        status: "error",
        currentTime: 0,
        errorMessage: msg,
      });
    };

    return {
      currentTrack: null,
      queue: [],
      queueIndex: -1,
      shuffleOrder: [],
      shufflePos: -1,
      status: "idle",
      errorMessage: null,
      currentTime: 0,
      duration: 0,
      volume: initialPrefs.volume,
      muted: initialPrefs.muted,
      shuffle: initialPrefs.shuffle,
      repeat: initialPrefs.repeat,
      queueDrawerOpen: false,
      waveformCache: {},

      canPlayTrack: (track) => engine.canPlayTrack(track),

      playTrack: async (track, playlistTracks, startAtSeconds = 0) => {
        consecutiveErrors = 0;
        const state = get();
        let nextQueue: Track[];
        let nextIndex: number;
        let queueReplaced = false;

        if (playlistTracks && playlistTracks.length > 0) {
          nextQueue = [...playlistTracks];
          const foundIdx = nextQueue.findIndex((t) => t.id === track.id);
          if (foundIdx >= 0) {
            nextIndex = foundIdx;
          } else {
            nextQueue = [track, ...nextQueue];
            nextIndex = 0;
          }
          queueReplaced = true;
        } else {
          const existingIdx = state.queue.findIndex((t) => t.id === track.id);
          if (existingIdx >= 0) {
            nextQueue = state.queue;
            nextIndex = existingIdx;
          } else {
            nextQueue = [track];
            nextIndex = 0;
            queueReplaced = true;
          }
        }

        let shuffleCtx: ShuffleContext | undefined;
        if (state.shuffle) {
          if (queueReplaced || state.shuffleOrder.length !== nextQueue.length) {
            const built = buildShuffleOrder(nextQueue.length, nextIndex, random);
            shuffleCtx = { order: built.shuffleOrder, pos: built.shufflePos };
          } else {
            const pos = state.shuffleOrder.indexOf(nextIndex);
            if (pos >= 0) {
              shuffleCtx = { order: state.shuffleOrder, pos };
            } else {
              const built = buildShuffleOrder(nextQueue.length, nextIndex, random);
              shuffleCtx = { order: built.shuffleOrder, pos: built.shufflePos };
            }
          }
        }

        await startPlaybackAt(nextQueue, nextIndex, startAtSeconds, 1, shuffleCtx);
      },

      playQueueIndex: async (index, startAtSeconds = 0) => {
        consecutiveErrors = 0;
        const state = get();
        const { queue } = state;
        if (index < 0 || index >= queue.length) return;
        let shuffleCtx: ShuffleContext | undefined;
        if (state.shuffle) {
          const existingPos =
            state.shuffleOrder.length === queue.length ? state.shuffleOrder.indexOf(index) : -1;
          if (existingPos >= 0) {
            shuffleCtx = { order: state.shuffleOrder, pos: existingPos };
          } else {
            const built = buildShuffleOrder(queue.length, index, random);
            shuffleCtx = { order: built.shuffleOrder, pos: built.shufflePos };
          }
        }
        await startPlaybackAt(queue, index, startAtSeconds, 1, shuffleCtx);
      },

      togglePlayPause: async () => {
        const state = get();
        if (!state.currentTrack) {
          if (state.queue.length > 0) {
            await startPlaybackAt(state.queue, Math.max(0, state.queueIndex), 0, 1);
          }
          return;
        }

        if (state.status === "playing" || state.status === "loading") {
          playRequestSeq += 1;
          engine.pause();
          set({ status: "paused" });
          return;
        }

        if (state.status === "paused") {
          if (!hasLoadedCurrentSrc) {
            await startPlaybackAt(
              state.queue.length > 0 ? state.queue : [state.currentTrack],
              state.queueIndex >= 0 ? state.queueIndex : 0,
              state.currentTime,
              1,
              state.shuffle ? ensureValidShuffle(state) : undefined
            );
            return;
          }
          try {
            await engine.play();
            set({ status: "playing", errorMessage: null });
          } catch (err) {
            const msg = err instanceof Error ? err.message : "Failed to resume playback";
            set({ status: "error", errorMessage: msg });
          }
          return;
        }

        // From "stopped", "idle", or "error": resolve stream URL fresh and replay from 0
        consecutiveErrors = 0;
        await startPlaybackAt(
          state.queue.length > 0 ? state.queue : [state.currentTrack],
          state.queueIndex >= 0 ? state.queueIndex : 0,
          0,
          1,
          state.shuffle ? ensureValidShuffle(state) : undefined
        );
      },

      stop: () => {
        playRequestSeq += 1;
        hasLoadedCurrentSrc = false;
        consecutiveErrors = 0;
        engine.stop();
        set({
          status: "stopped",
          currentTime: 0,
          errorMessage: null,
        });
      },

      next: async (fromTrackEnd = false) => {
        const state = get();
        const step = computeNextStep(state, fromTrackEnd, true);
        if (step === null) {
          get().stop();
          return;
        }
        await startPlaybackAt(state.queue, step.index, 0, 1, step.shuffleCtx);
      },

      previous: async () => {
        const state = get();
        if (!state.currentTrack) return;

        // Classic player behavior: past 3 seconds, restart the current track
        if (state.currentTime > 3 && state.status !== "stopped") {
          get().seekTo(0);
          return;
        }

        if (state.queue.length === 0) return;

        if (state.shuffle) {
          const ctx = ensureValidShuffle(state);
          let prevPos = ctx.pos - 1;
          if (prevPos < 0) {
            if (state.repeat === "all") {
              prevPos = ctx.order.length - 1;
            } else {
              get().seekTo(0);
              return;
            }
          }
          const prevIdx = ctx.order[prevPos];
          await startPlaybackAt(state.queue, prevIdx, 0, -1, {
            order: ctx.order,
            pos: prevPos,
          });
          return;
        }

        let prevIdx = state.queueIndex - 1;
        if (prevIdx < 0) {
          if (state.repeat === "all") {
            prevIdx = state.queue.length - 1;
          } else {
            get().seekTo(0);
            return;
          }
        }
        await startPlaybackAt(state.queue, prevIdx, 0, -1);
      },

      seekTo: (seconds) => {
        const { duration } = get();
        const maxDur = duration > 0 ? duration : Math.max(0, seconds);
        const clamped = Math.max(0, Math.min(maxDur, seconds));
        engine.seek(clamped);
        set({ currentTime: clamped });
      },

      toggleShuffle: () => {
        set((state) => {
          const nextShuffle = !state.shuffle;
          const next = { ...state, shuffle: nextShuffle };
          persistCurrentPrefs(next);
          if (nextShuffle) {
            const built = buildShuffleOrder(state.queue.length, state.queueIndex, random);
            return {
              shuffle: true,
              shuffleOrder: built.shuffleOrder,
              shufflePos: built.shufflePos,
            };
          }
          return { shuffle: false, shuffleOrder: [], shufflePos: -1 };
        });
      },

      cycleRepeat: () => {
        set((state) => {
          const nextRepeat: RepeatMode =
            state.repeat === "off" ? "all" : state.repeat === "all" ? "one" : "off";
          const next = { ...state, repeat: nextRepeat };
          persistCurrentPrefs(next);
          return { repeat: nextRepeat };
        });
      },

      setVolume: (volume) => {
        const clamped = Math.max(0, Math.min(1, volume));
        engine.setVolume(clamped);
        if (clamped > 0 && get().muted) {
          engine.setMuted(false);
          set((state) => {
            const next = { ...state, volume: clamped, muted: false };
            persistCurrentPrefs(next);
            return { volume: clamped, muted: false };
          });
          return;
        }
        set((state) => {
          const next = { ...state, volume: clamped };
          persistCurrentPrefs(next);
          return { volume: clamped };
        });
      },

      toggleMute: () => {
        set((state) => {
          const nextMuted = !state.muted;
          engine.setMuted(nextMuted);
          const next = { ...state, muted: nextMuted };
          persistCurrentPrefs(next);
          return { muted: nextMuted };
        });
      },

      enqueueNext: (track) => {
        set((state) => {
          const insertAt = state.queueIndex >= 0 ? state.queueIndex + 1 : state.queue.length;
          const nextQueue = [...state.queue];
          nextQueue.splice(insertAt, 0, track);
          if (!state.shuffle) {
            return { queue: nextQueue };
          }
          const shifted = state.shuffleOrder.map((idx) => (idx >= insertAt ? idx + 1 : idx));
          const insertShuffleAt =
            state.shufflePos >= 0 ? state.shufflePos + 1 : shifted.length;
          shifted.splice(insertShuffleAt, 0, insertAt);
          return { queue: nextQueue, shuffleOrder: shifted };
        });
        notify?.(`Playing next: ${track.title}`, "info");
      },

      addToQueue: (track) => {
        set((state) => {
          const newIdx = state.queue.length;
          const nextQueue = [...state.queue, track];
          if (!state.shuffle) {
            return { queue: nextQueue };
          }
          return {
            queue: nextQueue,
            shuffleOrder: [...state.shuffleOrder, newIdx],
          };
        });
        notify?.(`Added to queue: ${track.title}`, "info");
      },

      forgetTrack: (trackId) => {
        const { queue, currentTrack, status } = get();
        const isCurrent = currentTrack?.id === trackId;
        const isPlaying = status === "playing" || status === "loading";
        // Removing the current queue entry moves playback on by itself, which only suits a
        // track that was playing. A paused or stopped player stays silent.
        if (isCurrent && (!isPlaying || !queue.some((t) => t.id === trackId))) {
          get().stop();
          set({
            queue: queue.filter((t) => t.id !== trackId),
            queueIndex: -1,
            shuffleOrder: [],
            shufflePos: -1,
            currentTrack: null,
            status: "idle",
            duration: 0,
          });
          return;
        }
        // From the end, so each removal leaves the indexes still to remove in place.
        for (let i = queue.length - 1; i >= 0; i -= 1) {
          if (queue[i].id === trackId) get().removeFromQueue(i);
        }
      },

      removeFromQueue: (index) => {
        const state = get();
        if (index < 0 || index >= state.queue.length) return;
        const nextQueue = state.queue.filter((_, i) => i !== index);

        const updateShuffleOnRemove = (
          order: number[],
          pos: number
        ): { shuffleOrder: number[]; shufflePos: number } => {
          if (!state.shuffle) return { shuffleOrder: [], shufflePos: -1 };
          const removedShufflePos = order.indexOf(index);
          const nextOrder = order
            .filter((i) => i !== index)
            .map((i) => (i > index ? i - 1 : i));
          let nextPos = pos;
          if (removedShufflePos >= 0 && removedShufflePos < pos) {
            nextPos = pos - 1;
          } else if (nextPos >= nextOrder.length) {
            nextPos = nextOrder.length - 1;
          }
          return { shuffleOrder: nextOrder, shufflePos: nextPos };
        };

        if (index === state.queueIndex) {
          if (nextQueue.length === 0) {
            playRequestSeq += 1;
            hasLoadedCurrentSrc = false;
            consecutiveErrors = 0;
            engine.stop();
            set({
              queue: [],
              queueIndex: -1,
              shuffleOrder: [],
              shufflePos: -1,
              currentTrack: null,
              status: "idle",
              currentTime: 0,
              duration: 0,
            });
          } else if (state.shuffle) {
            const updated = updateShuffleOnRemove(state.shuffleOrder, state.shufflePos);
            const targetPos = Math.max(0, Math.min(updated.shufflePos, updated.shuffleOrder.length - 1));
            const targetIdx = updated.shuffleOrder[targetPos] ?? 0;
            void startPlaybackAt(nextQueue, targetIdx, 0, 1, {
              order: updated.shuffleOrder,
              pos: targetPos,
            });
          } else {
            const nextIdx = Math.min(index, nextQueue.length - 1);
            void startPlaybackAt(nextQueue, nextIdx, 0, 1);
          }
          return;
        }

        const nextQueueIndex = index < state.queueIndex ? state.queueIndex - 1 : state.queueIndex;
        const updatedShuffle = updateShuffleOnRemove(state.shuffleOrder, state.shufflePos);
        set({
          queue: nextQueue,
          queueIndex: nextQueueIndex,
          shuffleOrder: updatedShuffle.shuffleOrder,
          shufflePos: updatedShuffle.shufflePos,
        });
      },

      moveQueueItem: (fromIndex, toIndex) => {
        set((state) => {
          if (
            fromIndex < 0 ||
            fromIndex >= state.queue.length ||
            toIndex < 0 ||
            toIndex >= state.queue.length ||
            fromIndex === toIndex
          ) {
            return state;
          }
          const nextQueue = [...state.queue];
          const [moved] = nextQueue.splice(fromIndex, 1);
          nextQueue.splice(toIndex, 0, moved);

          const nextIndex = remapIndexAfterMove(state.queueIndex, fromIndex, toIndex);
          const nextShuffleOrder = state.shuffle
            ? state.shuffleOrder.map((idx) => remapIndexAfterMove(idx, fromIndex, toIndex))
            : [];
          return {
            queue: nextQueue,
            queueIndex: nextIndex,
            shuffleOrder: nextShuffleOrder,
          };
        });
      },

      clearQueue: () => {
        playRequestSeq += 1;
        consecutiveErrors = 0;
        set((state) => {
          if (
            state.currentTrack &&
            (state.status === "playing" ||
              state.status === "paused" ||
              state.status === "loading")
          ) {
            if (state.status === "loading") {
              hasLoadedCurrentSrc = false;
              engine.stop();
              return {
                queue: [state.currentTrack],
                queueIndex: 0,
                shuffleOrder: state.shuffle ? [0] : [],
                shufflePos: state.shuffle ? 0 : -1,
                status: "stopped",
                currentTime: 0,
                errorMessage: null,
              };
            }
            return {
              queue: [state.currentTrack],
              queueIndex: 0,
              shuffleOrder: state.shuffle ? [0] : [],
              shufflePos: state.shuffle ? 0 : -1,
            };
          }
          hasLoadedCurrentSrc = false;
          engine.stop();
          return {
            queue: [],
            queueIndex: -1,
            shuffleOrder: [],
            shufflePos: -1,
            currentTrack: null,
            status: "idle",
            currentTime: 0,
            duration: 0,
            errorMessage: null,
          };
        });
      },

      toggleQueueDrawer: (open) => {
        set((state) => ({
          queueDrawerOpen: typeof open === "boolean" ? open : !state.queueDrawerOpen,
        }));
      },

      resetWaveforms: () => {
        for (const timer of waveformPollTimers.values()) {
          clearTimeout(timer);
        }
        waveformPollTimers.clear();
        waveformAttempts.clear();
        set({ waveformCache: {} });
      },

      remapTrackIds: (changes, tracks) => {
        if (changes.length === 0) return;
        const newIdByOld = new Map(changes.map((c) => [c.old_id, c.new_id]));
        const freshById = new Map(tracks.map((t) => [t.id, t]));
        const remap = (track: Track): Track => {
          const newId = newIdByOld.get(track.id);
          if (newId === undefined) return track;
          return freshById.get(newId) ?? { ...track, id: newId };
        };
        set((state) => {
          const waveformCache: Record<string, WaveformCacheEntry> = {};
          for (const [id, entry] of Object.entries(state.waveformCache)) {
            waveformCache[newIdByOld.get(id) ?? id] = entry;
          }
          return {
            currentTrack: state.currentTrack ? remap(state.currentTrack) : null,
            queue: state.queue.map(remap),
            waveformCache,
          };
        });
      },

      ensureWaveform: async (trackId) => {
        const existing = get().waveformCache[trackId];
        if (existing && (existing.status === "ready" || existing.status === "unavailable")) {
          return;
        }
        if (waveformInFlight.has(trackId)) return;

        // If previously exhausted polling (no active timer), reset attempts on fresh retry
        if (existing?.status === "pending" && !waveformPollTimers.has(trackId)) {
          waveformAttempts.delete(trackId);
        }

        waveformInFlight.add(trackId);
        if (!existing) {
          set((state) => ({
            waveformCache: {
              ...state.waveformCache,
              [trackId]: { status: "loading" },
            },
          }));
        }

        try {
          const result = await library.getWaveform(trackId);
          if (result.status === "ready") {
            waveformAttempts.delete(trackId);
            const timer = waveformPollTimers.get(trackId);
            if (timer) {
              clearTimeout(timer);
              waveformPollTimers.delete(trackId);
            }
            set((state) => ({
              waveformCache: {
                ...state.waveformCache,
                [trackId]: { status: "ready", peaks: result.peaks },
              },
            }));
          } else if (result.status === "pending") {
            set((state) => ({
              waveformCache: {
                ...state.waveformCache,
                [trackId]: { status: "pending" },
              },
            }));
            const attempts = (waveformAttempts.get(trackId) ?? 0) + 1;
            waveformAttempts.set(trackId, attempts);
            if (attempts <= 12) {
              const delayMs = attempts <= 3 ? 1500 : attempts <= 6 ? 2500 : 4000;
              const existingTimer = waveformPollTimers.get(trackId);
              if (existingTimer) clearTimeout(existingTimer);
              const timer = setTimeout(() => {
                waveformPollTimers.delete(trackId);
                void get().ensureWaveform(trackId);
              }, delayMs);
              waveformPollTimers.set(trackId, timer);
            } else {
              // Reset attempt counter after backing off so a later retry starts fresh
              waveformAttempts.delete(trackId);
            }
          } else {
            waveformAttempts.delete(trackId);
            set((state) => ({
              waveformCache: {
                ...state.waveformCache,
                [trackId]: { status: "unavailable" },
              },
            }));
          }
        } finally {
          waveformInFlight.delete(trackId);
        }
      },

      playFromSources: async (trackId) => {
        try {
          const track = await library.getTrack(trackId);
          if (!track) {
            notify?.("Track not found in local library — try rescanning", "warning");
            return false;
          }
          await get().playTrack(track);
          return true;
        } catch (err) {
          const msg = err instanceof Error ? err.message : "Could not load delivered track";
          notify?.(msg, "error");
          return false;
        }
      },
    };
  });

  // Wire engine events -> store state
  engine.bindEvents({
    onTimeUpdate: (time) => {
      if (store.getState().status !== "stopped") {
        store.setState({ currentTime: time });
      }
    },
    onLoadedMetadata: (dur) => {
      if (dur > 0) {
        store.setState({ duration: dur });
      }
    },
    onEnded: () => {
      void store.getState().next(true);
    },
    onPlaying: () => {
      consecutiveErrors = 0;
      store.setState({ status: "playing", errorMessage: null });
    },
    onPause: () => {
      const st = store.getState().status;
      if (st === "playing") {
        store.setState({ status: "paused" });
      }
    },
    onWaiting: () => {
      if (store.getState().status === "playing") {
        store.setState({ status: "loading" });
      }
    },
    onError: (msg) => {
      const st = store.getState();
      if (st.status === "stopped" || st.status === "idle") return;
      consecutiveErrors += 1;
      const trackLabel = st.currentTrack ? `"${st.currentTrack.title}"` : "track";
      const canAutoSkip =
        st.queue.length > 1 &&
        consecutiveErrors < st.queue.length &&
        computeNextStep(st, false, false) !== null;
      if (canAutoSkip) {
        notify?.(`Skipped ${trackLabel} — ${msg}`, "warning");
        void store.getState().next(false);
        return;
      }
      store.setState({ status: "error", errorMessage: msg });
      notify?.(msg, "error");
    },
  });

  engine.bindMediaSession({
    onPlay: () => {
      void store.getState().togglePlayPause();
    },
    onPause: () => {
      if (store.getState().status === "playing") {
        void store.getState().togglePlayPause();
      }
    },
    onStop: () => {
      store.getState().stop();
    },
    onPrevious: () => {
      void store.getState().previous();
    },
    onNext: () => {
      void store.getState().next(false);
    },
    onSeekTo: (secs) => {
      store.getState().seekTo(secs);
    },
  });

  return store;
}

export const usePlayerStore = createPlayerStore({
  engine: getAudioEngine(),
  library: getAdapters().library,
  notify: (message, tone) => useToastStore.getState().push(message, tone),
  storage: typeof window !== "undefined" ? window.localStorage : undefined,
});
