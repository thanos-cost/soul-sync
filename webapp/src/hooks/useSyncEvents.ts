import { useEffect, useLayoutEffect, useRef } from "react";
import { getAdapters } from "../adapters";
import { useEngineStore } from "../stores/engineStore";
import type { SyncChange, SyncDomain } from "../types/sync";

/**
 * Calls `onChange` for every `sync:changed` that touches one of `domains`. Listens only while
 * the built-in engine is on.
 */
export function useSyncEvents(
  domains: readonly SyncDomain[],
  onChange: (change: SyncChange) => void
): void {
  const builtInEngine = useEngineStore((s) => s.builtInEngine);
  const latest = useRef({ domains, onChange });
  // A layout effect runs inside the commit, so no event can reach the previous handler.
  useLayoutEffect(() => {
    latest.current = { domains, onChange };
  });

  useEffect(() => {
    const { desktopShell } = getAdapters();
    if (!builtInEngine) return;
    return desktopShell.subscribeSyncChanged((change) => {
      if (change.domains.some((domain) => latest.current.domains.includes(domain))) {
        latest.current.onChange(change);
      }
    });
  }, [builtInEngine]);
}
