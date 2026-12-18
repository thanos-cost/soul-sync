import { useEffect } from "react";
import { getAdapters } from "../adapters";
import { useFinderStore } from "../stores/finderStore";
import { useLibraryStore } from "../stores/libraryStore";
import { usePlayerStore } from "../stores/playerStore";
import { useTagStore } from "../stores/tagStore";
import { STRUCTURAL_REASONS } from "./useLibraryChange";

/**
 * Keeps global stores in step with library changes. Mount it once, in the app shell.
 * Pages that show library data react to their own changes with `useLibraryChange`.
 */
export function useLibraryEvents(): void {
  useEffect(() => {
    const { organizer } = getAdapters();
    // Analysis may have started before this listener, so read where it stands now. A
    // progress event that arrives first is newer and wins.
    let mounted = true;
    let heardProgress = false;
    void organizer.getAnalysisProgress().then(
      (progress) => {
        if (mounted && !heardProgress) useLibraryStore.getState().setAnalysisProgress(progress);
      },
      (err) => console.warn("Could not read analysis progress", err)
    );
    const unsubscribe = organizer.subscribe((event) => {
      if (event.type === "analysis") {
        heardProgress = true;
        useLibraryStore.getState().setAnalysisProgress(event.progress);
        return;
      }
      const { change } = event;
      if (change.track_ids.length > 0) {
        usePlayerStore.getState().remapTrackIds(change.track_ids, change.tracks);
      }
      if (STRUCTURAL_REASONS.has(change.reason)) {
        useLibraryStore.getState().clearAllTracks();
        void useLibraryStore.getState().refreshPlaylists();
        void useFinderStore.getState().loadTree();
        // A rescan can mark files vanished or relink them, and a delete forgets a file's
        // custom tags. Both change tag track counts.
        if (change.reason === "rescan") {
          void useLibraryStore.getState().refreshRoots();
        }
        if (change.reason === "rescan" || change.reason === "delete") {
          void useTagStore.getState().load();
        }
        return;
      }
      useLibraryStore.getState().patchAllTracks(change.tracks);
      if (change.reason === "tags") void useTagStore.getState().load();
    });
    return () => {
      mounted = false;
      unsubscribe();
    };
  }, []);
}
