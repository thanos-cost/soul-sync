import { vi } from "vitest";
import type { DesktopShell, ProviderCredentialsStatus } from "../adapters";

export const NO_PROVIDER_CREDENTIALS: ProviderCredentialsStatus = {
  anthropicConfigured: false,
  discogsConfigured: false,
  spotifyClientIdConfigured: false,
  spotifyClientSecretConfigured: false,
  spotifyConnected: false,
};

type ProviderShell = Pick<
  DesktopShell,
  | "subscribeSyncChanged"
  | "subscribeDownloadsProgress"
  | "getProviderCredentialsStatus"
  | "setAnthropicApiKey"
  | "setDiscogsToken"
  | "setSpotifyAppCredentials"
  | "startSpotifyAuth"
  | "completeSpotifyAuthUrl"
  | "cancelSpotifyAuth"
  | "disconnectSpotify"
>;

/**
 * The provider methods of a fake `DesktopShell` with no key saved, and sync event
 * subscriptions that never fire. Spread `createFakeSyncEvents().shell` after it to fire them.
 */
export function fakeProviderShell(): ProviderShell {
  const status = async () => ({ ...NO_PROVIDER_CREDENTIALS });
  return {
    subscribeSyncChanged: vi.fn(() => () => {}),
    subscribeDownloadsProgress: vi.fn(() => () => {}),
    getProviderCredentialsStatus: vi.fn(status),
    setAnthropicApiKey: vi.fn(status),
    setDiscogsToken: vi.fn(status),
    setSpotifyAppCredentials: vi.fn(status),
    startSpotifyAuth: vi.fn(async () => ({
      redirectUri: "http://127.0.0.1:8888/callback",
      loopbackListening: true,
      loopbackWarning: null,
    })),
    completeSpotifyAuthUrl: vi.fn(status),
    cancelSpotifyAuth: vi.fn(async () => {}),
    disconnectSpotify: vi.fn(status),
  };
}
