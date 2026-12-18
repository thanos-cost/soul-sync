/**
 * Typed domain models for the built-in sync engine, its slskd helper, engine status,
 * engine settings, Soulseek account presence, provider credential presence, and the Spotify
 * sign-in start.
 *
 * Raw Tauri IPC field names (`built_in_engine`, `listen_port`, `current_run`,
 * `password_configured`) are parsed at the adapter seam in `adapters/desktopShell.ts`
 * so pages and components work only with these typed values.
 */

export type EngineErrorCode =
  | "slskd_unavailable"
  | "other_slskd_running"
  | "missing_credentials"
  | "helper_binary_missing"
  | "dest_unavailable"
  | "yt_dlp_missing"
  | "provider_client_unavailable";

export type EngineError =
  | { code: "slskd_unavailable"; message: string; detail: string }
  | { code: "other_slskd_running"; message: string; detail: string | null }
  | { code: "missing_credentials"; message: string }
  | { code: "helper_binary_missing"; message: string; detail: string }
  | { code: "dest_unavailable"; message: string; detail: string | null }
  | { code: "yt_dlp_missing"; message: string; detail: string | null }
  | { code: "provider_client_unavailable"; message: string; detail: string };

export type SlskdHelperState =
  | { state: "disabled" }
  | { state: "stopped" }
  | { state: "starting" }
  | { state: "connecting" }
  | { state: "disconnected"; sinceUnixSecs: number }
  | { state: "logged_in"; listenPort: number }
  | { state: "restarting"; attempt: number; reason: EngineError | null }
  | { state: "refused"; reason: EngineError }
  | { state: "failed"; reason: EngineError };

export interface EngineRunStatus {
  stage: string;
}

export interface EngineStatus {
  builtInEngine: boolean;
  slskd: SlskdHelperState;
  currentRun: EngineRunStatus | null;
  errors: EngineError[];
  /** The owner paused the engine from the tray menu. Always false while the engine is off. */
  paused: boolean;
}

export interface EngineSettings {
  builtInEngine: boolean;
}

export interface SoulseekAccountStatus {
  username: string | null;
  passwordConfigured: boolean;
}

/** Which provider keys the secret store holds. It never carries a value. */
export interface ProviderCredentialsStatus {
  anthropicConfigured: boolean;
  discogsConfigured: boolean;
  spotifyClientIdConfigured: boolean;
  spotifyClientSecretConfigured: boolean;
  spotifyConnected: boolean;
}

/** What the page shows after the shell opened Spotify sign-in in the browser. */
export interface StartSpotifyAuthResponse {
  redirectUri: string;
  loopbackListening: boolean;
  loopbackWarning: string | null;
}

export const DISABLED_ENGINE_STATUS: EngineStatus = {
  builtInEngine: false,
  slskd: { state: "disabled" },
  currentRun: null,
  errors: [],
  paused: false,
};
