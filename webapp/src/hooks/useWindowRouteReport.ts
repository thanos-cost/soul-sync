import { useEffect, useRef } from "react";
import { useLocation } from "react-router-dom";
import { getAdapters, isTauriRuntime } from "../adapters";

export interface WindowRouteReportDeps {
  /** Sends a route to the desktop app. Null outside the desktop app, where the hook is off. */
  report: ((route: string) => Promise<void>) | null;
}

let desktopDeps: WindowRouteReportDeps | null = null;

function defaultDeps(): WindowRouteReportDeps {
  desktopDeps ??= isTauriRuntime()
    ? { report: (route) => getAdapters().desktopShell.reportWindowRoute(route) }
    : { report: null };
  return desktopDeps;
}

/**
 * Reports each route the page shows to the desktop app, which reopens a destroyed main window on
 * the last one. A repeat of the last reported route is dropped, so StrictMode's second effect
 * and a navigation to the same path send nothing.
 */
export function useWindowRouteReport(deps: WindowRouteReportDeps = defaultDeps()): void {
  const { report } = deps;
  const { pathname } = useLocation();
  const lastReported = useRef<string | null>(null);

  useEffect(() => {
    if (!report || lastReported.current === pathname) return;
    lastReported.current = pathname;
    report(pathname).catch((err: unknown) => {
      console.warn("Could not report the window route", err);
    });
  }, [pathname, report]);
}
