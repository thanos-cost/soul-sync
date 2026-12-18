import { listen } from "@tauri-apps/api/event";
import type {
  AnalysisProgress,
  ChangeReason,
  CustomTag,
  FolderNode,
  FolderRenameOutcome,
  IdChange,
  LibraryChange,
  Track,
  MoveFailure,
  MoveFailureReason,
  MoveOutcome,
} from "../types/library";
import { normalizeTrack } from "./libraryAdapter";
import { invokeWrapped, tauriInvoke, type TauriInvokeFn } from "./runtime";

export const EVENT_LIBRARY_CHANGED = "library:changed";
export const EVENT_ANALYSIS_PROGRESS = "analysis:progress";

export type LibraryEvent =
  | { type: "changed"; change: LibraryChange }
  | { type: "analysis"; progress: AnalysisProgress };

/** Desktop-only port for reading and organizing the library, and hearing its changes. */
export interface LibraryOrganizer {
  listTracks(rootKey?: string): Promise<Track[]>;
  /** Every folder of both library roots, each root's node first, then its folders by path. */
  getFolderTree(): Promise<FolderNode[]>;
  /** The tag catalog in name order, each custom tag with its track count. */
  listTags(): Promise<CustomTag[]>;
  /** Without a colour, the app database picks the palette colour the fewest tags use. */
  createTag(name: string, colour?: string): Promise<CustomTag>;
  renameTag(tagId: number, name: string): Promise<CustomTag>;
  /** Gives the custom tag another palette colour. */
  recolourTag(tagId: number, colour: string): Promise<CustomTag>;
  /** Deletes the custom tag and removes it from every track. */
  deleteTag(tagId: number): Promise<void>;
  /** Adds and removes custom tags for every track in one step. Resolves to the fresh records. */
  setTrackTags(
    trackIds: string[],
    change: { add: number[]; remove: number[] }
  ): Promise<Track[]>;
  /** Creates an empty folder inside the folder `parentId`. */
  createFolder(parentId: string, name: string): Promise<FolderNode>;
  /** Renames a folder. The result lists the new ID of every folder and track inside it. */
  renameFolder(folderId: string, name: string): Promise<FolderRenameOutcome>;
  getAnalysisProgress(): Promise<AnalysisProgress>;
  /**
   * Moves tracks into the folder `targetFolderId`. Tracks that cannot move stay put and come
   * back in `failed`, while the rest move.
   */
  moveTracks(trackIds: string[], targetFolderId: string): Promise<MoveOutcome>;
  /**
   * Moves a track's file to the macOS Trash and forgets its custom tags and analysis result.
   * Rejects with the reason when the file is gone or outside the library roots.
   */
  deleteTrack(trackId: string): Promise<void>;
  /** Returns a function that stops the listener. */
  subscribe(listener: (event: LibraryEvent) => void): () => void;
}

export type TauriListenFn = <T>(
  event: string,
  handler: (payload: T) => void
) => Promise<() => void>;

const tauriListen: TauriListenFn = <T>(event: string, handler: (payload: T) => void) =>
  listen<T>(event, (e) => handler(e.payload));

function normalizeIdChanges(raw: unknown): IdChange[] {
  if (!Array.isArray(raw)) return [];
  return raw.map((item) => {
    const change = (item ?? {}) as Record<string, unknown>;
    return { old_id: String(change.old_id ?? ""), new_id: String(change.new_id ?? "") };
  });
}

function normalizeCount(raw: unknown): number {
  const n = Number(raw);
  return Number.isFinite(n) && n > 0 ? Math.floor(n) : 0;
}

function normalizeFolderNode(raw: Record<string, unknown>): FolderNode {
  return {
    id: String(raw.id ?? ""),
    root_key: String(raw.root_key ?? ""),
    parent_id: typeof raw.parent_id === "string" ? raw.parent_id : null,
    name: String(raw.name ?? ""),
    rel_path: String(raw.rel_path ?? ""),
    track_count: normalizeCount(raw.track_count),
    total_track_count: normalizeCount(raw.total_track_count),
    is_root: raw.is_root === true,
  };
}

const MOVE_FAILURE_REASONS: ReadonlySet<string> = new Set<MoveFailureReason>([
  "name_taken",
  "cross_volume",
  "not_found",
  "permission_denied",
  "other",
]);

function normalizeMoveFailure(raw: unknown): MoveFailure {
  const failure = (raw ?? {}) as Record<string, unknown>;
  const reason = String(failure.reason ?? "");
  return {
    track_id: String(failure.track_id ?? ""),
    reason: (MOVE_FAILURE_REASONS.has(reason) ? reason : "other") as MoveFailureReason,
    message: String(failure.message ?? ""),
  };
}

function normalizeTag(raw: unknown): CustomTag {
  const tag = (raw ?? {}) as Record<string, unknown>;
  return {
    id: Number(tag.id ?? 0),
    name: String(tag.name ?? ""),
    colour: String(tag.colour ?? ""),
    track_count: Number(tag.track_count ?? 0),
  };
}

function normalizeProgress(raw: unknown): AnalysisProgress {
  const progress = (raw ?? {}) as Record<string, unknown>;
  return {
    queued: normalizeCount(progress.queued),
    done: normalizeCount(progress.done),
    failed: normalizeCount(progress.failed),
    active: progress.active === true,
  };
}

function normalizeChange(raw: Record<string, unknown>): LibraryChange {
  return {
    reason: String(raw.reason ?? "") as ChangeReason,
    track_ids: normalizeIdChanges(raw.track_ids),
    folder_ids: normalizeIdChanges(raw.folder_ids),
    tracks: Array.isArray(raw.tracks)
      ? raw.tracks.map((item) => normalizeTrack(item as Record<string, unknown>))
      : [],
  };
}

export class TauriLibraryOrganizer implements LibraryOrganizer {
  private readonly invokeFn: TauriInvokeFn;
  private readonly listenFn: TauriListenFn;

  constructor(invokeFn: TauriInvokeFn = tauriInvoke, listenFn: TauriListenFn = tauriListen) {
    this.invokeFn = invokeFn;
    this.listenFn = listenFn;
  }

  async listTracks(rootKey?: string): Promise<Track[]> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, "list_tracks", {
      rootKey: rootKey ?? null,
    });
    const list = Array.isArray(raw) ? raw : [];
    return list.map((item) => normalizeTrack(item as Record<string, unknown>));
  }

  async getFolderTree(): Promise<FolderNode[]> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, "get_folder_tree");
    const list = Array.isArray(raw) ? raw : [];
    return list.map((item) => normalizeFolderNode((item ?? {}) as Record<string, unknown>));
  }

  async createFolder(parentId: string, name: string): Promise<FolderNode> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, "create_folder", { parentId, name });
    return normalizeFolderNode((raw ?? {}) as Record<string, unknown>);
  }

  async renameFolder(folderId: string, name: string): Promise<FolderRenameOutcome> {
    const raw = ((await invokeWrapped<unknown>(this.invokeFn, "rename_folder", {
      folderId,
      name,
    })) ?? {}) as Record<string, unknown>;
    return {
      folder: normalizeFolderNode((raw.folder ?? {}) as Record<string, unknown>),
      folder_ids: normalizeIdChanges(raw.folder_ids),
      track_ids: normalizeIdChanges(raw.track_ids),
    };
  }

  async moveTracks(trackIds: string[], targetFolderId: string): Promise<MoveOutcome> {
    const raw = ((await invokeWrapped<unknown>(this.invokeFn, "move_tracks", {
      trackIds,
      targetFolderId,
    })) ?? {}) as Record<string, unknown>;
    return {
      moved: normalizeIdChanges(raw.moved),
      failed: Array.isArray(raw.failed) ? raw.failed.map(normalizeMoveFailure) : [],
    };
  }

  async deleteTrack(trackId: string): Promise<void> {
    await invokeWrapped<unknown>(this.invokeFn, "delete_track", { trackId });
  }

  async listTags(): Promise<CustomTag[]> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, "list_tags");
    return Array.isArray(raw) ? raw.map(normalizeTag) : [];
  }

  async createTag(name: string, colour?: string): Promise<CustomTag> {
    return normalizeTag(
      await invokeWrapped<unknown>(this.invokeFn, "create_tag", { name, colour: colour ?? null })
    );
  }

  async recolourTag(tagId: number, colour: string): Promise<CustomTag> {
    return normalizeTag(
      await invokeWrapped<unknown>(this.invokeFn, "recolour_tag", { tagId, colour })
    );
  }

  async renameTag(tagId: number, name: string): Promise<CustomTag> {
    return normalizeTag(
      await invokeWrapped<unknown>(this.invokeFn, "rename_tag", { tagId, name })
    );
  }

  async deleteTag(tagId: number): Promise<void> {
    await invokeWrapped<unknown>(this.invokeFn, "delete_tag", { tagId });
  }

  async setTrackTags(
    trackIds: string[],
    change: { add: number[]; remove: number[] }
  ): Promise<Track[]> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, "set_track_tags", {
      trackIds,
      add: change.add,
      remove: change.remove,
    });
    const list = Array.isArray(raw) ? raw : [];
    return list.map((item) => normalizeTrack(item as Record<string, unknown>));
  }

  async getAnalysisProgress(): Promise<AnalysisProgress> {
    return normalizeProgress(await invokeWrapped<unknown>(this.invokeFn, "get_analysis_progress"));
  }

  subscribe(listener: (event: LibraryEvent) => void): () => void {
    let active = true;
    const stops: (() => void)[] = [];

    const listenTo = <T>(event: string, handler: (payload: T) => void) => {
      this.listenFn<T>(event, (payload) => {
        if (active) handler(payload);
      }).then(
        (stop) => {
          if (active) stops.push(stop);
          else stop();
        },
        (err) => {
          console.warn(`Could not listen to ${event}`, err);
        }
      );
    };

    listenTo<Record<string, unknown>>(EVENT_LIBRARY_CHANGED, (payload) =>
      listener({ type: "changed", change: normalizeChange(payload ?? {}) })
    );
    listenTo<unknown>(EVENT_ANALYSIS_PROGRESS, (payload) =>
      listener({ type: "analysis", progress: normalizeProgress(payload) })
    );

    return () => {
      active = false;
      for (const stop of stops.splice(0)) stop();
    };
  }
}

export function createLibraryOrganizer(): LibraryOrganizer {
  return new TauriLibraryOrganizer();
}
