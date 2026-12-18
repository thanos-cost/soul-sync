import { useEffect } from "react";
import { getAdapters } from "../adapters";
import { acquireEngineSubscription } from "../stores/engineStore";

/**
 * Keeps `useEngineStore` in step with live `engine:status` events from the desktop shell.
 * Mount it in the app shell (and in desktop engine consumers so standalone mounts stay live);
 * concurrent callers share one underlying Tauri event listener.
 */
export function useEngineEvents(): void {
  const { desktopShell } = getAdapters();
  useEffect(() => {
    return acquireEngineSubscription(desktopShell);
  }, [desktopShell]);
}
