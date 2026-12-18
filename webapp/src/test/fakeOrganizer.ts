import { vi } from "vitest";
import type { LibraryOrganizer } from "../adapters";

/**
 * A `LibraryOrganizer` for page tests that do not exercise it: empty reads, no library events,
 * and an analysis queue that is idle. Pass the methods a test does care about as `overrides`.
 */
export function fakeOrganizer(overrides: Partial<LibraryOrganizer> = {}): LibraryOrganizer {
  return {
    listTracks: vi.fn(async () => []),
    getFolderTree: vi.fn(async () => []),
    listTags: vi.fn(async () => []),
    createTag: vi.fn(),
    renameTag: vi.fn(),
    recolourTag: vi.fn(),
    deleteTag: vi.fn(async () => {}),
    setTrackTags: vi.fn(async () => []),
    createFolder: vi.fn(),
    renameFolder: vi.fn(),
    getAnalysisProgress: vi.fn(async () => ({ queued: 0, done: 0, failed: 0, active: false })),
    moveTracks: vi.fn(),
    deleteTrack: vi.fn(async () => {}),
    subscribe: vi.fn(() => () => {}),
    ...overrides,
  };
}
