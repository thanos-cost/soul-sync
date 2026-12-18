import { useCallback, useEffect, useRef, useState, type CSSProperties } from "react";
import type { SortColumn } from "../utils/trackFilters";
import {
  clampColumnWidth,
  loadColumnWidths,
  saveColumnWidths,
  type ColumnWidths,
} from "../utils/columnWidths";
import { desktopStorage } from "./useAppZoom";

/**
 * Table view column widths: restores the saved widths, resizes a column while its header edge
 * is dragged, and saves the widths when the drag ends.
 */
export function useColumnWidths(storage: Storage | undefined = desktopStorage()) {
  const [widths, setWidths] = useState<ColumnWidths>(() => loadColumnWidths(storage));
  const widthsRef = useRef(widths);
  const endDragRef = useRef<(() => void) | null>(null);

  useEffect(() => () => endDragRef.current?.(), []);

  /** Starts a drag from the edge of `header`, measuring its current width as the start. */
  const startResize = useCallback(
    (column: SortColumn, header: HTMLElement, startX: number) => {
      endDragRef.current?.();
      const startWidth = header.getBoundingClientRect().width;
      let moved = false;

      const handleMove = (event: PointerEvent) => {
        const width = clampColumnWidth(startWidth + event.clientX - startX);
        widthsRef.current = { ...widthsRef.current, [column]: width };
        moved = true;
        setWidths(widthsRef.current);
      };
      const endDrag = () => {
        window.removeEventListener("pointermove", handleMove);
        window.removeEventListener("pointerup", handleUp);
        window.removeEventListener("pointercancel", handleUp);
        document.body.style.removeProperty("cursor");
        endDragRef.current = null;
      };
      const handleUp = () => {
        endDrag();
        if (moved) saveColumnWidths(storage, widthsRef.current);
      };

      window.addEventListener("pointermove", handleMove);
      window.addEventListener("pointerup", handleUp);
      window.addEventListener("pointercancel", handleUp);
      // Keeps the resize cursor while the pointer leaves the thin handle mid-drag.
      document.body.style.cursor = "col-resize";
      endDragRef.current = endDrag;
    },
    [storage]
  );

  /** The fixed width of a resized column's header and cells, or nothing for an automatic one. */
  const columnStyle = useCallback(
    (column: SortColumn): CSSProperties | undefined => {
      const width = widths[column];
      return width === undefined ? undefined : { width, minWidth: width, maxWidth: width };
    },
    [widths]
  );

  return { columnStyle, startResize };
}
