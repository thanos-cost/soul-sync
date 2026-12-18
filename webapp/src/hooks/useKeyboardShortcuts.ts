import { useEffect } from "react";
import { usePlayerStore } from "../stores/playerStore";

function isEditableElement(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false;
  const tag = target.tagName;
  if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") return true;
  if (target.isContentEditable) return true;
  return Boolean(target.closest("[contenteditable='true']"));
}

export function useKeyboardShortcuts(onToggleCommandPalette: () => void): void {
  useEffect(() => {
    const handleKeyDown = (event: KeyboardEvent) => {
      // Cmd+K / Ctrl+K works anywhere
      if ((event.metaKey || event.ctrlKey) && event.code === "KeyK") {
        event.preventDefault();
        onToggleCommandPalette();
        return;
      }

      if (isEditableElement(event.target)) return;
      if (event.metaKey || event.ctrlKey || event.altKey) return;

      const player = usePlayerStore.getState();

      switch (event.code) {
        case "Space": {
          // Don't hijack Space when a button or link has focus
          if (
            event.target instanceof HTMLElement &&
            (event.target.tagName === "BUTTON" || event.target.tagName === "A")
          ) {
            return;
          }
          event.preventDefault();
          void player.togglePlayPause();
          break;
        }
        case "ArrowLeft": {
          event.preventDefault();
          if (event.shiftKey) {
            void player.previous();
          } else {
            player.seekTo(Math.max(0, player.currentTime - 10));
          }
          break;
        }
        case "ArrowRight": {
          event.preventDefault();
          if (event.shiftKey) {
            void player.next(false);
          } else {
            player.seekTo(player.currentTime + 10);
          }
          break;
        }
        case "ArrowUp": {
          event.preventDefault();
          player.setVolume(Math.min(1, Number((player.volume + 0.05).toFixed(2))));
          break;
        }
        case "ArrowDown": {
          event.preventDefault();
          player.setVolume(Math.max(0, Number((player.volume - 0.05).toFixed(2))));
          break;
        }
        case "KeyM": {
          event.preventDefault();
          player.toggleMute();
          break;
        }
        case "KeyL": {
          event.preventDefault();
          player.cycleRepeat();
          break;
        }
        case "KeyS": {
          event.preventDefault();
          player.toggleShuffle();
          break;
        }
        default:
          break;
      }
    };

    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
  }, [onToggleCommandPalette]);
}
