import { useEffect } from "react";
import { getCurrentWebview } from "@tauri-apps/api/webview";
import { isTauriRuntime } from "../adapters/runtime";
import { loadZoom, nextZoom, saveZoom, zoomActionFor } from "../utils/appZoom";

export interface AppZoomDeps {
  /** Applies a zoom level to the webview. Null outside the desktop app, where the hook is off. */
  setZoom: ((level: number) => Promise<void>) | null;
  storage?: Storage;
}

let desktopDeps: AppZoomDeps | null = null;

/** The webview's local storage, or nothing where the browser refuses access. */
export function desktopStorage(): Storage | undefined {
  try {
    return window.localStorage;
  } catch {
    return undefined;
  }
}

/** Outside the desktop app the hook is off and never touches storage. */
function defaultDeps(): AppZoomDeps {
  desktopDeps ??= isTauriRuntime()
    ? { setZoom: (level) => getCurrentWebview().setZoom(level), storage: desktopStorage() }
    : { setZoom: null };
  return desktopDeps;
}

function warnZoomFailed(err: unknown): void {
  console.warn("Could not set the app zoom", err);
}

/**
 * Whole-app zoom in the desktop app: restores the saved level on start, then Cmd+ and Cmd-
 * step it and Cmd+0 resets it, saving each level. The browser build keeps the browser's own zoom.
 */
export function useAppZoom(deps: AppZoomDeps = defaultDeps()): void {
  const { setZoom, storage } = deps;
  useEffect(() => {
    if (!setZoom) return;
    let level = loadZoom(storage);
    if (level !== 1) setZoom(level).catch(warnZoomFailed);

    const handleKeyDown = (event: KeyboardEvent) => {
      const action = zoomActionFor(event);
      if (!action) return;
      event.preventDefault();
      level = nextZoom(level, action);
      saveZoom(storage, level);
      setZoom(level).catch(warnZoomFailed);
    };
    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
  }, [setZoom, storage]);
}
