import { useEffect, useRef } from "react";
import type { StoreApi } from "zustand";
import { getAdapters, isTauriRuntime, type PlaybackStateReport } from "../adapters";
import { usePlayerStore, type PlayerState } from "../stores/playerStore";

export interface PlaybackStateReportDeps {
  player: Pick<StoreApi<PlayerState>, "getState" | "subscribe">;
  /** Sends a report to the desktop app. Null outside the desktop app, where the hook is off. */
  report: ((state: PlaybackStateReport) => Promise<void>) | null;
}

let appDeps: PlaybackStateReportDeps | null = null;

function defaultDeps(): PlaybackStateReportDeps {
  appDeps ??= {
    player: usePlayerStore,
    report: isTauriRuntime()
      ? (state) => getAdapters().desktopShell.reportPlaybackState(state)
      : null,
  };
  return appDeps;
}

/** Whether the player stood at the end of its track, where `next(true)` stops an empty queue. */
function atTrackEnd(state: PlayerState): boolean {
  return state.duration > 0 && state.currentTime >= state.duration - 0.5;
}

/** Reads the player as the desktop app's window lifecycle needs it. */
function playbackStateReport(state: PlayerState, prev: PlayerState | null): PlaybackStateReport {
  switch (state.status) {
    case "playing":
    case "loading":
      // `loading` is the step between two queued tracks, and buffering.
      return "playing";
    case "paused":
      return "paused";
    case "stopped":
      // `next(true)` at the end of the queue calls `stop()`.
      return prev !== null && prev.status !== "stopped" && atTrackEnd(prev) ? "ended" : "stopped";
    case "idle":
    case "error":
      return "stopped";
  }
}

/**
 * Reports the player's state to the desktop app, which hides a closed window while music plays
 * and destroys it once playback stops. The hook reports the current state when the page starts
 * and then each change of report, so a track change inside the Up Next queue sends nothing. A
 * repeat of the last report is dropped, which covers StrictMode's second effect.
 */
export function usePlaybackStateReport(deps: PlaybackStateReportDeps = defaultDeps()): void {
  const { player, report } = deps;
  const lastReported = useRef<PlaybackStateReport | null>(null);

  useEffect(() => {
    if (!report) return;
    const send = (next: PlaybackStateReport) => {
      if (lastReported.current === next) return;
      lastReported.current = next;
      report(next).catch((err: unknown) => {
        console.warn("Could not report the playback state", err);
      });
    };
    send(playbackStateReport(player.getState(), null));
    return player.subscribe((state, prev) => {
      if (state.status === prev.status) return;
      send(playbackStateReport(state, prev));
    });
  }, [player, report]);
}
