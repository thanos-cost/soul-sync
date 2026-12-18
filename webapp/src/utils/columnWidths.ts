/**
 * Table view column widths the user set by dragging a column edge, saved in local storage the
 * same way as the app zoom level. A column missing from the map keeps its automatic width.
 */
import type { SortColumn } from "./trackFilters";

export type ColumnWidths = Partial<Record<SortColumn, number>>;

/** Narrowest a dragged column can get, so its name and contents stay usable. */
export const MIN_COLUMN_WIDTH = 48;

const COLUMN_WIDTHS_STORAGE_KEY = "soulsync:table_column_widths";

const COLUMNS: readonly SortColumn[] = [
  "order",
  "title",
  "artist",
  "album",
  "tags",
  "format",
  "key",
  "bpm",
  "duration",
];

export function clampColumnWidth(width: number): number {
  return Math.max(MIN_COLUMN_WIDTH, Math.round(width));
}

export function loadColumnWidths(storage?: Storage): ColumnWidths {
  try {
    const saved: unknown = JSON.parse(storage?.getItem(COLUMN_WIDTHS_STORAGE_KEY) ?? "{}");
    if (typeof saved !== "object" || saved === null) return {};
    const widths: ColumnWidths = {};
    for (const column of COLUMNS) {
      const width = (saved as Record<string, unknown>)[column];
      if (typeof width === "number" && Number.isFinite(width)) {
        widths[column] = clampColumnWidth(width);
      }
    }
    return widths;
  } catch {
    return {};
  }
}

export function saveColumnWidths(storage: Storage | undefined, widths: ColumnWidths): void {
  try {
    storage?.setItem(COLUMN_WIDTHS_STORAGE_KEY, JSON.stringify(widths));
  } catch {
    // Ignore quota or storage restriction errors
  }
}
