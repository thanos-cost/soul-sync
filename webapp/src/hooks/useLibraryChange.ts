import { useEffect, useLayoutEffect, useRef } from "react";
import { getAdapters } from "../adapters";
import type { ChangeReason, LibraryChange } from "../types/library";

/**
 * Changes that can add, remove or re-key tracks and folders, so playlists, the folder tree
 * and open track lists reload instead of patching rows in place.
 */
export const STRUCTURAL_REASONS: ReadonlySet<ChangeReason> = new Set([
  "rescan",
  "move",
  "folder",
  "delete",
]);

/**
 * Calls `handler` for every library change while the component is mounted.
 */
export function useLibraryChange(handler: (change: LibraryChange) => void): void {
  const handlerRef = useRef(handler);
  // A layout effect runs inside the commit, so no event can reach the previous handler.
  useLayoutEffect(() => {
    handlerRef.current = handler;
  });

  useEffect(() => {
    const { organizer } = getAdapters();
    return organizer.subscribe((event) => {
      if (event.type === "changed") handlerRef.current(event.change);
    });
  }, []);
}
