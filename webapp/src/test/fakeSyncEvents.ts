import { act } from "@testing-library/react";
import type { DesktopShell } from "../adapters";
import type { DownloadsProgress, SyncChange, SyncDomain } from "../types/sync";

/** A fake source of the built-in engine's two push events, for a fake `DesktopShell`. */
export function createFakeSyncEvents() {
  const changeListeners = new Set<(change: SyncChange) => void>();
  const progressListeners = new Set<(snapshot: DownloadsProgress) => void>();

  const shell: Pick<DesktopShell, "subscribeSyncChanged" | "subscribeDownloadsProgress"> = {
    subscribeSyncChanged: (listener) => {
      changeListeners.add(listener);
      return () => changeListeners.delete(listener);
    },
    subscribeDownloadsProgress: (listener) => {
      progressListeners.add(listener);
      return () => progressListeners.delete(listener);
    },
  };

  // `send` and `sendProgress` deliver without `act`, so a test can emit from inside a commit.
  const send = (domains: SyncDomain[], sourceIds: number[] = []) => {
    for (const listener of changeListeners) listener({ domains, source_ids: sourceIds });
  };
  const sendProgress = (snapshot: DownloadsProgress) => {
    for (const listener of progressListeners) listener(snapshot);
  };

  return {
    shell,
    send,
    sendProgress,
    async changed(domains: SyncDomain[], sourceIds: number[] = []) {
      await act(async () => send(domains, sourceIds));
    },
    async progress(snapshot: DownloadsProgress) {
      await act(async () => sendProgress(snapshot));
    },
    listenerCount: () => changeListeners.size + progressListeners.size,
  };
}
