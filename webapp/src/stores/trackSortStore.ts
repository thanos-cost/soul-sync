import { create } from "zustand";
import { PLAYLIST_ORDER, type TrackSort } from "../utils/trackFilters";

interface TrackSortState {
  /** The track sort chosen from the table view's column names. Stream view rows follow it too. */
  sort: TrackSort;
  setSort: (sort: TrackSort) => void;
}

export const useTrackSortStore = create<TrackSortState>((set) => ({
  sort: PLAYLIST_ORDER,
  setSort: (sort) => set({ sort }),
}));
