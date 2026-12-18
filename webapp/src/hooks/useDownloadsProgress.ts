import { useEffect, useLayoutEffect, useRef } from "react";
import { getAdapters } from "../adapters";
import { useEngineStore } from "../stores/engineStore";
import type { DownloadsProgress } from "../types/sync";

/** Calls `onProgress` for every `downloads:progress` while the built-in engine is on. */
export function useDownloadsProgress(onProgress: (snapshot: DownloadsProgress) => void): void {
  const builtInEngine = useEngineStore((s) => s.builtInEngine);
  const handlerRef = useRef(onProgress);
  // A layout effect runs inside the commit, so no event can reach the previous handler.
  useLayoutEffect(() => {
    handlerRef.current = onProgress;
  });

  useEffect(() => {
    const { desktopShell } = getAdapters();
    if (!builtInEngine) return;
    return desktopShell.subscribeDownloadsProgress((snapshot) => handlerRef.current(snapshot));
  }, [builtInEngine]);
}
