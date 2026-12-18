import { createDesktopShell, type DesktopShell } from "./desktopShell";
import { TauriLibraryAdapter, type LibraryAdapter } from "./libraryAdapter";
import { createLibraryOrganizer, type LibraryOrganizer } from "./libraryOrganizer";
import { createTauriSyncApi, type SyncApi } from "./syncApi";

export interface AppAdapters {
  library: LibraryAdapter;
  desktopShell: DesktopShell;
  organizer: LibraryOrganizer;
  syncApi: SyncApi;
}

let cachedAdapters: AppAdapters | null = null;

export function getAdapters(): AppAdapters {
  if (!cachedAdapters) {
    cachedAdapters = {
      library: new TauriLibraryAdapter(),
      desktopShell: createDesktopShell(),
      organizer: createLibraryOrganizer(),
      syncApi: createTauriSyncApi(),
    };
  }
  return cachedAdapters;
}

export function setAdaptersForTest(adapters: AppAdapters | null): void {
  cachedAdapters = adapters;
}

export { TauriLibraryAdapter, type LibraryAdapter } from "./libraryAdapter";
export {
  TauriLibraryOrganizer,
  createLibraryOrganizer,
  type LibraryEvent,
  type LibraryOrganizer,
  type TauriListenFn,
} from "./libraryOrganizer";
export {
  EVENT_DOWNLOADS_PROGRESS,
  EVENT_ENGINE_STATUS,
  EVENT_SYNC_CHANGED,
  TauriDesktopShell,
  createDesktopShell,
  type DesktopShell,
  type EngineError,
  type EngineErrorCode,
  type EngineRunStatus,
  type EngineSettings,
  type EngineStatus,
  type LibraryRootConfig,
  type OpenAtLoginStatus,
  type PlaybackStateReport,
  type ProviderCredentialsStatus,
  type SlskdHelperState,
  type SoulseekAccountStatus,
  type StartSpotifyAuthResponse,
  SpotifyRedirectError,
  type SpotifyRedirectErrorCode,
} from "./desktopShell";
export {
  TauriSyncApi,
  ApiRequestError,
  createTauriSyncApi,
  type SyncApi,
} from "./syncApi";
export { isTauriRuntime } from "./runtime";
