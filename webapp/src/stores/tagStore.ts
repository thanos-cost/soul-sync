import { create } from "zustand";
import { getAdapters, type LibraryOrganizer } from "../adapters";
import type { CustomTag, Track, TagFilterScope } from "../types/library";
import { useToastStore } from "./toastStore";

interface TagState {
  /** The tag catalog in the order the app database gives, each tag with its track count. */
  tags: CustomTag[];
  /** The tag filter: tracks with any of these custom tags match. Empty means no tag filter. */
  selectedTagIds: number[];
  scope: TagFilterScope;
  /** Adds the custom tag to the tag filter, or drops it when already selected. */
  toggleTag: (tagId: number) => void;
  setScope: (scope: TagFilterScope) => void;
  load: () => Promise<void>;
  /** Each action resolves to whether it worked. A failure shows its reason in a toast. */
  /** Without a colour, the app database picks one from the tag palette. Resolves to the new tag, or null. */
  createTag: (name: string, colour?: string) => Promise<CustomTag | null>;
  renameTag: (tagId: number, name: string) => Promise<boolean>;
  recolourTag: (tagId: number, colour: string) => Promise<boolean>;
  /** Also drops the custom tag from the tag filter. */
  deleteTag: (tagId: number) => Promise<boolean>;
  /** Adds and removes custom tags for the tracks. Resolves to their fresh records, or null. */
  setTrackTags: (
    trackIds: string[],
    tagChange: { add: number[]; remove: number[] }
  ) => Promise<Track[] | null>;
}

function toastError(err: unknown, fallback: string): void {
  useToastStore.getState().push(err instanceof Error ? err.message : fallback, "error");
}

export const useTagStore = create<TagState>((set) => {
  /** Run one custom tag action, then reload the catalog so names and counts stay current. */
  const change = async (
    action: (organizer: LibraryOrganizer) => Promise<unknown>,
    fallbackError: string
  ): Promise<boolean> => {
    const { organizer } = getAdapters();
    try {
      await action(organizer);
    } catch (err) {
      toastError(err, fallbackError);
      return false;
    }
    try {
      set({ tags: await organizer.listTags() });
    } catch (err) {
      toastError(err, "Could not load custom tags");
    }
    return true;
  };

  return {
    tags: [],
    selectedTagIds: [],
    scope: "view",

    toggleTag: (tagId) =>
      set((state) => ({
        selectedTagIds: state.selectedTagIds.includes(tagId)
          ? state.selectedTagIds.filter((id) => id !== tagId)
          : [...state.selectedTagIds, tagId],
      })),

    setScope: (scope) => set({ scope }),

    load: async () => {
      const { organizer } = getAdapters();
      try {
        set({ tags: await organizer.listTags() });
      } catch (err) {
        toastError(err, "Could not load custom tags");
      }
    },

    createTag: async (name, colour) => {
      let created: CustomTag | null = null;
      const ok = await change(async (organizer) => {
        created = await organizer.createTag(name, colour);
      }, "Could not create the custom tag");
      return ok ? created : null;
    },

    renameTag: (tagId, name) =>
      change((organizer) => organizer.renameTag(tagId, name), "Could not rename the custom tag"),

    recolourTag: (tagId, colour) =>
      change(
        (organizer) => organizer.recolourTag(tagId, colour),
        "Could not change the custom tag colour"
      ),

    deleteTag: (tagId) =>
      change(async (organizer) => {
        await organizer.deleteTag(tagId);
        set((state) => ({ selectedTagIds: state.selectedTagIds.filter((id) => id !== tagId) }));
      }, "Could not delete the custom tag"),

    setTrackTags: async (trackIds, tagChange) => {
      let fresh: Track[] = [];
      const ok = await change(async (organizer) => {
        fresh = await organizer.setTrackTags(trackIds, tagChange);
      }, "Could not change the custom tags of these tracks");
      return ok ? fresh : null;
    },
  };
});
