/**
 * Whole-app zoom levels and keyboard mapping for the desktop app. The webview zoom itself is
 * applied by `useAppZoom`; this module holds the pure rules so they can be tested alone.
 */

export type ZoomAction = "in" | "out" | "reset";

/** The same steps Safari and Chrome use, from 50% to 200%. */
export const ZOOM_STEPS = [0.5, 0.67, 0.75, 0.8, 0.9, 1, 1.1, 1.25, 1.5, 1.75, 2] as const;

const MIN_ZOOM = ZOOM_STEPS[0];
const MAX_ZOOM = ZOOM_STEPS[ZOOM_STEPS.length - 1];
const ZOOM_STORAGE_KEY = "soulsync:app_zoom";
const EPSILON = 1e-9;

/** The level after `action`, moving to the next step in that direction and staying in range. */
export function nextZoom(current: number, action: ZoomAction): number {
  if (action === "reset") return 1;
  if (action === "in") return ZOOM_STEPS.find((step) => step > current + EPSILON) ?? MAX_ZOOM;
  return [...ZOOM_STEPS].reverse().find((step) => step < current - EPSILON) ?? MIN_ZOOM;
}

/**
 * Cmd+= or Cmd+Shift+= zooms in, Cmd+- zooms out, Cmd+0 resets. Anything else is null. Matches
 * the typed character rather than the physical key, so every keyboard layout works.
 */
export function zoomActionFor(
  event: Pick<KeyboardEvent, "key" | "metaKey" | "ctrlKey" | "altKey">
): ZoomAction | null {
  if (!event.metaKey || event.ctrlKey || event.altKey) return null;
  switch (event.key) {
    case "=":
    case "+":
      return "in";
    case "-":
      return "out";
    case "0":
      return "reset";
    default:
      return null;
  }
}

export function loadZoom(storage?: Storage): number {
  try {
    const level = Number.parseFloat(storage?.getItem(ZOOM_STORAGE_KEY) ?? "");
    return Number.isFinite(level) && level >= MIN_ZOOM && level <= MAX_ZOOM ? level : 1;
  } catch {
    return 1;
  }
}

export function saveZoom(storage: Storage | undefined, level: number): void {
  try {
    storage?.setItem(ZOOM_STORAGE_KEY, String(level));
  } catch {
    // Ignore quota or storage restriction errors
  }
}
