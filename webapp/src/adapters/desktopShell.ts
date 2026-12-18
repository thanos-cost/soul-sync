import { listen } from "@tauri-apps/api/event";
import type {
  EngineError,
  EngineErrorCode,
  EngineRunStatus,
  EngineSettings,
  EngineStatus,
  ProviderCredentialsStatus,
  SlskdHelperState,
  SoulseekAccountStatus,
  StartSpotifyAuthResponse,
} from "../types/engine";
import {
  SYNC_DOMAINS,
  type DownloadCategory,
  type DownloadCounts,
  type DownloadsProgress,
  type DownloadTransfer,
  type SyncChange,
} from "../types/sync";
import type { TauriListenFn } from "./libraryOrganizer";
import { invokeWrapped, tauriInvoke, type TauriInvokeFn } from "./runtime";

export type {
  EngineError,
  EngineErrorCode,
  EngineRunStatus,
  EngineSettings,
  EngineStatus,
  ProviderCredentialsStatus,
  SlskdHelperState,
  SoulseekAccountStatus,
  StartSpotifyAuthResponse,
};

export const EVENT_ENGINE_STATUS = "engine:status";
export const EVENT_SYNC_CHANGED = "sync:changed";
export const EVENT_DOWNLOADS_PROGRESS = "downloads:progress";

/** Paste outcomes the Settings page words itself. Matches the codes in `commands.rs`. */
export type SpotifyRedirectErrorCode =
  | "no_pending_authorization"
  | "authorization_denied"
  | "state_mismatch";

const SPOTIFY_REDIRECT_ERROR_CODES: readonly SpotifyRedirectErrorCode[] = [
  "no_pending_authorization",
  "authorization_denied",
  "state_mismatch",
];

/** Failure of `completeSpotifyAuthUrl`. `code` is null for every other failure. */
export class SpotifyRedirectError extends Error {
  readonly code: SpotifyRedirectErrorCode | null;

  constructor(message: string, code: SpotifyRedirectErrorCode | null = null) {
    super(message);
    this.name = "SpotifyRedirectError";
    this.code = code;
  }
}

function toSpotifyRedirectError(err: unknown): SpotifyRedirectError {
  if (err instanceof SpotifyRedirectError) return err;
  if (typeof err === "object" && err !== null && !(err instanceof Error)) {
    const record = err as Record<string, unknown>;
    const message = typeof record.message === "string" ? record.message : String(err);
    const code = SPOTIFY_REDIRECT_ERROR_CODES.find((known) => known === record.code) ?? null;
    return new SpotifyRedirectError(message, code);
  }
  return new SpotifyRedirectError(
    err instanceof Error ? err.message : typeof err === "string" ? err : String(err)
  );
}

const tauriListen: TauriListenFn = <T>(event: string, handler: (payload: T) => void) =>
  listen<T>(event, (e) => handler(e.payload));

export function asRecord(raw: unknown, label: string): Record<string, unknown> {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    throw new Error(`Invalid ${label} from desktop backend`);
  }
  return raw as Record<string, unknown>;
}

export function parseRequiredString(value: unknown, field: string): string {
  if (typeof value !== "string") {
    throw new Error(`Invalid ${field} from desktop backend`);
  }
  return value;
}

export function parseOptionalString(value: unknown, field: string): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value !== "string") {
    throw new Error(`Invalid ${field} from desktop backend`);
  }
  return value;
}

export function parseRequiredBoolean(value: unknown, field: string): boolean {
  if (typeof value !== "boolean") {
    throw new Error(`Invalid ${field} from desktop backend`);
  }
  return value;
}

export function parseRequiredNumber(value: unknown, field: string): number {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    throw new Error(`Invalid ${field} from desktop backend`);
  }
  return value;
}

export function parseRequiredArray<T>(
  value: unknown,
  field: string,
  parseItem: (item: unknown) => T
): T[] {
  if (!Array.isArray(value)) {
    throw new Error(`Invalid ${field} from desktop backend`);
  }
  return value.map(parseItem);
}

export function parseOneOf<T extends string>(
  value: unknown,
  allowed: readonly T[],
  field: string
): T {
  const found = allowed.find((known) => known === value);
  if (found === undefined) {
    throw new Error(`Invalid ${field} from desktop backend`);
  }
  return found;
}

const DOWNLOAD_CATEGORIES: readonly DownloadCategory[] = [
  "downloading",
  "queued",
  "completed",
  "failed",
  "unknown",
];

/** One transfer row, as `get_downloads` and `downloads:progress` both send it. */
export function parseDownloadTransfer(raw: unknown): DownloadTransfer {
  const record = asRecord(raw, "download transfer");
  const text = (key: string) => parseRequiredString(record[key], `download ${key}`);
  const count = (key: string) => parseRequiredNumber(record[key], `download ${key}`);
  return {
    username: text("username"),
    filename: text("filename"),
    basename: text("basename"),
    size: count("size"),
    size_display: text("size_display"),
    transferred: count("transferred"),
    transferred_display: text("transferred_display"),
    percent: count("percent"),
    speed: count("speed"),
    speed_display: text("speed_display"),
    state_raw: text("state_raw"),
    category: parseOneOf(record.category, DOWNLOAD_CATEGORIES, "download category"),
    error: text("error"),
    requested_at: text("requested_at"),
    ended_at: text("ended_at"),
    song_id: parseOptionalString(record.song_id, "download song_id"),
    source_type: text("source_type"),
    source_name: text("source_name"),
    date_queued: text("date_queued"),
  };
}

export function parseDownloadCounts(raw: unknown): DownloadCounts {
  const record = asRecord(raw, "download counts");
  const count = (key: string) => parseRequiredNumber(record[key], `download ${key} count`);
  return {
    downloading: count("downloading"),
    queued: count("queued"),
    completed: count("completed"),
    failed: count("failed"),
    stuck: count("stuck"),
  };
}

function parseDownloadsProgress(raw: unknown): DownloadsProgress {
  const record = asRecord(raw, "downloads progress");
  return {
    downloads: parseRequiredArray(record.downloads, "downloads", parseDownloadTransfer),
    counts: parseDownloadCounts(record.counts),
  };
}

function parseSyncChange(raw: unknown): SyncChange {
  const record = asRecord(raw, "sync change");
  return {
    domains: parseRequiredArray(record.domains, "domains", (domain) =>
      parseOneOf(domain, SYNC_DOMAINS, "sync domain")
    ),
    source_ids: parseRequiredArray(record.source_ids, "source_ids", (id) =>
      parseRequiredNumber(id, "source id")
    ),
  };
}

function parseEngineError(raw: unknown): EngineError {
  const record = asRecord(raw, "engine error");
  const code = parseRequiredString(record.code, "engine error code");
  const message = parseRequiredString(record.message, "engine error message");

  switch (code) {
    case "slskd_unavailable":
      return {
        code,
        message,
        detail: parseRequiredString(record.detail, "slskd_unavailable detail"),
      };
    case "other_slskd_running":
      return {
        code,
        message,
        detail: parseOptionalString(record.detail, "other_slskd_running detail"),
      };
    case "missing_credentials":
      return { code, message };
    case "helper_binary_missing":
      return {
        code,
        message,
        detail: parseRequiredString(record.detail, "helper_binary_missing detail"),
      };
    case "dest_unavailable":
      return {
        code,
        message,
        detail: parseOptionalString(record.detail, "dest_unavailable detail"),
      };
    case "yt_dlp_missing":
      return {
        code,
        message,
        detail: parseOptionalString(record.detail, "yt_dlp_missing detail"),
      };
    case "provider_client_unavailable":
      return {
        code,
        message,
        detail: parseRequiredString(record.detail, "provider_client_unavailable detail"),
      };
    default:
      throw new Error(`Unknown engine error code from desktop backend: ${code}`);
  }
}

function parseSlskdHelperState(raw: unknown): SlskdHelperState {
  const record = asRecord(raw, "slskd helper state");
  const state = parseRequiredString(record.state, "slskd helper state");

  switch (state) {
    case "disabled":
    case "stopped":
    case "starting":
    case "connecting":
      return { state };
    case "disconnected": {
      const sinceUnixSecs = record.since_unix_secs;
      if (
        typeof sinceUnixSecs !== "number" ||
        !Number.isSafeInteger(sinceUnixSecs) ||
        sinceUnixSecs < 1
      ) {
        throw new Error("Invalid since_unix_secs in disconnected slskd helper state");
      }
      return { state, sinceUnixSecs };
    }
    case "logged_in": {
      const listenPort = record.listen_port;
      if (
        typeof listenPort !== "number" ||
        !Number.isInteger(listenPort) ||
        listenPort < 1 ||
        listenPort > 65535
      ) {
        throw new Error("Invalid listen_port in logged_in slskd helper state");
      }
      return { state, listenPort };
    }
    case "restarting": {
      const attempt = record.attempt;
      if (typeof attempt !== "number" || !Number.isInteger(attempt) || attempt < 1) {
        throw new Error("Invalid attempt in restarting slskd helper state");
      }
      const reason =
        record.reason === null || record.reason === undefined
          ? null
          : parseEngineError(record.reason);
      return { state, attempt, reason };
    }
    case "refused":
      return { state, reason: parseEngineError(record.reason) };
    case "failed":
      return { state, reason: parseEngineError(record.reason) };
    default:
      throw new Error(`Unknown slskd helper state from desktop backend: ${state}`);
  }
}

function parseEngineRunStatus(raw: unknown): EngineRunStatus | null {
  if (raw === null || raw === undefined) return null;
  const record = asRecord(raw, "engine run status");
  return {
    stage: parseRequiredString(record.stage, "engine run stage"),
  };
}

export function parseEngineStatus(raw: unknown): EngineStatus {
  const record = asRecord(raw, "engine status");
  if (typeof record.built_in_engine !== "boolean") {
    throw new Error("Invalid built_in_engine in engine status");
  }
  const builtInEngine = record.built_in_engine;
  const slskd = parseSlskdHelperState(record.slskd);
  const expectedEnabled = slskd.state !== "disabled";
  if (builtInEngine !== expectedEnabled) {
    throw new Error("built_in_engine must be false if and only if slskd state is disabled");
  }
  const currentRun = parseEngineRunStatus(record.current_run);
  if (!Array.isArray(record.errors)) {
    throw new Error("Invalid errors array in engine status");
  }
  const errors = record.errors.map((entry) => parseEngineError(entry));
  if (!builtInEngine && currentRun !== null) {
    throw new Error("current_run must be null while built_in_engine is false");
  }
  if (!builtInEngine && errors.length > 0) {
    throw new Error("errors must be empty while built_in_engine is false");
  }
  // Absent in a payload from before pause existed, as on the Rust side.
  const paused = record.paused === undefined ? false : record.paused;
  if (typeof paused !== "boolean") {
    throw new Error("Invalid paused in engine status");
  }
  if (!builtInEngine && paused) {
    throw new Error("paused must be false while built_in_engine is false");
  }
  return {
    builtInEngine,
    slskd,
    currentRun,
    errors,
    paused,
  };
}

function parseEngineSettings(raw: unknown): EngineSettings {
  const record = asRecord(raw, "engine settings");
  if (typeof record.built_in_engine !== "boolean") {
    throw new Error("Invalid built_in_engine in engine settings");
  }
  return {
    builtInEngine: record.built_in_engine,
  };
}

function parseSoulseekAccountStatus(raw: unknown): SoulseekAccountStatus {
  const record = asRecord(raw, "Soulseek account status");
  const username = parseOptionalString(record.username, "Soulseek username");
  if (typeof record.password_configured !== "boolean") {
    throw new Error("Invalid password_configured in Soulseek account status");
  }
  return {
    username: username && username.length > 0 ? username : null,
    passwordConfigured: record.password_configured,
  };
}

function parseProviderCredentialsStatus(raw: unknown): ProviderCredentialsStatus {
  const record = asRecord(raw, "provider credentials status");
  return {
    anthropicConfigured: parseRequiredBoolean(record.anthropic_configured, "anthropic_configured"),
    discogsConfigured: parseRequiredBoolean(record.discogs_configured, "discogs_configured"),
    spotifyClientIdConfigured: parseRequiredBoolean(
      record.spotify_client_id_configured,
      "spotify_client_id_configured"
    ),
    spotifyClientSecretConfigured: parseRequiredBoolean(
      record.spotify_client_secret_configured,
      "spotify_client_secret_configured"
    ),
    spotifyConnected: parseRequiredBoolean(record.spotify_connected, "spotify_connected"),
  };
}

function parseStartSpotifyAuthResponse(raw: unknown): StartSpotifyAuthResponse {
  const record = asRecord(raw, "Spotify sign-in response");
  return {
    redirectUri: parseRequiredString(record.redirect_uri, "redirect_uri"),
    loopbackListening: parseRequiredBoolean(record.loopback_listening, "loopback_listening"),
    loopbackWarning: parseOptionalString(record.loopback_warning, "loopback_warning"),
  };
}

export interface LibraryRootConfig {
  destRoot: string | null;
  shareRoot: string | null;
  destAvailable: boolean;
}

function parseOptionalRootPath(value: unknown, field: string): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value !== "string") {
    throw new Error(`Invalid ${field} in library root config`);
  }
  return value.length > 0 ? value : null;
}

function parseLibraryRootConfig(raw: unknown): LibraryRootConfig {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    throw new Error("Invalid library root config from desktop backend");
  }
  const record = raw as Record<string, unknown>;
  if (typeof record.dest_available !== "boolean") {
    throw new Error("Invalid dest_available in library root config");
  }
  return {
    destRoot: parseOptionalRootPath(record.dest_root, "dest_root"),
    shareRoot: parseOptionalRootPath(record.share_root, "share_root"),
    destAvailable: record.dest_available,
  };
}

/**
 * What the player does, as the desktop app's window lifecycle reads it. A hidden window stays
 * while the page reports `playing` and is destroyed on any other report. `ended` means the Up
 * Next queue finished and the player stopped.
 */
export type PlaybackStateReport = "playing" | "paused" | "stopped" | "ended";

/**
 * SoulSync's login item, as macOS reports it. `notFound` is what an app that never turned
 * "Open at login" on reports, so the toggle shows it as off.
 */
export type OpenAtLoginStatus = "notRegistered" | "enabled" | "requiresApproval" | "notFound";

const OPEN_AT_LOGIN_STATUSES: Record<string, OpenAtLoginStatus> = {
  not_registered: "notRegistered",
  enabled: "enabled",
  requires_approval: "requiresApproval",
  not_found: "notFound",
};

function parseOpenAtLoginStatus(raw: unknown): OpenAtLoginStatus {
  const status =
    typeof raw === "string" && Object.hasOwn(OPEN_AT_LOGIN_STATUSES, raw)
      ? OPEN_AT_LOGIN_STATUSES[raw]
      : undefined;
  if (status === undefined) {
    throw new Error("Invalid Open at login status");
  }
  return status;
}

export interface DesktopShell {
  pickFolder(): Promise<string | null>;
  revealInFinder(targetId: string): Promise<void>;
  getLibraryRootConfig(): Promise<LibraryRootConfig>;
  setLibraryRoot(path: string): Promise<void>;
  setShareRoot(path: string | null): Promise<void>;
  getEngineStatus(): Promise<EngineStatus>;
  subscribeEngineStatus(listener: (status: EngineStatus) => void): () => void;
  subscribeSyncChanged(listener: (change: SyncChange) => void): () => void;
  subscribeDownloadsProgress(listener: (snapshot: DownloadsProgress) => void): () => void;
  getEngineSettings(): Promise<EngineSettings>;
  setBuiltInEngine(enabled: boolean): Promise<EngineStatus>;
  getSoulseekAccountStatus(): Promise<SoulseekAccountStatus>;
  setSoulseekCredentials(username: string, password: string): Promise<EngineStatus>;
  getProviderCredentialsStatus(): Promise<ProviderCredentialsStatus>;
  /** `null` removes the saved key. */
  setAnthropicApiKey(apiKey: string | null): Promise<ProviderCredentialsStatus>;
  /** `null` removes the saved token. */
  setDiscogsToken(token: string | null): Promise<ProviderCredentialsStatus>;
  /** Pass both values to save them, or both `null` to remove them. */
  setSpotifyAppCredentials(
    clientId: string | null,
    clientSecret: string | null
  ): Promise<ProviderCredentialsStatus>;
  startSpotifyAuth(): Promise<StartSpotifyAuthResponse>;
  /** Rejects with a `SpotifyRedirectError`. */
  completeSpotifyAuthUrl(redirectUrl: string): Promise<ProviderCredentialsStatus>;
  /** Ends a waiting sign-in only. The saved credentials and account stay. */
  cancelSpotifyAuth(): Promise<void>;
  disconnectSpotify(): Promise<ProviderCredentialsStatus>;
  reportPlaybackState(report: PlaybackStateReport): Promise<void>;
  /** The route the page shows, so a reopened main window opens on it. */
  reportWindowRoute(route: string): Promise<void>;
  /** Whether the Dock icon is hidden while the window is closed. False until it is turned on. */
  getHideDockIconWhenClosed(): Promise<boolean>;
  /** Saves the setting and applies it at once when the window is closed. */
  setHideDockIconWhenClosed(hide: boolean): Promise<void>;
  /** SoulSync's login item status. */
  getOpenAtLogin(): Promise<OpenAtLoginStatus>;
  /** Turns "Open at login" on or off and returns the status macOS reports after it. */
  setOpenAtLogin(enabled: boolean): Promise<OpenAtLoginStatus>;
  /** Opens System Settings, Login Items, where the user approves SoulSync. */
  openLoginItemsSettings(): Promise<void>;
  /** True only with no dest root and no recorded completion: the window shows onboarding. */
  getOnboardingDue(): Promise<boolean>;
  /** Records finished onboarding, so it never shows again. */
  completeOnboarding(): Promise<void>;
  /**
   * Whether `SOULSYNC_DATA_DIR` relocates the data folder. Under it the slskd helper picks a
   * free Soulseek listen port, so the page cannot assume the default.
   */
  getDataFolderOverrideActive(): Promise<boolean>;
}

export class TauriDesktopShell implements DesktopShell {
  private readonly invokeFn: TauriInvokeFn;
  private readonly listenFn: TauriListenFn;

  constructor(invokeFn: TauriInvokeFn, listenFn: TauriListenFn = tauriListen) {
    this.invokeFn = invokeFn;
    this.listenFn = listenFn;
  }

  async pickFolder(): Promise<string | null> {
    const selected = await invokeWrapped<string | null>(this.invokeFn, "pick_folder");
    return selected ? String(selected) : null;
  }

  async revealInFinder(targetId: string): Promise<void> {
    await invokeWrapped(this.invokeFn, "reveal_in_finder", {
      targetPath: targetId,
      path: targetId,
    });
  }

  async getLibraryRootConfig(): Promise<LibraryRootConfig> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, "get_library_root_config");
    return parseLibraryRootConfig(raw);
  }

  async setLibraryRoot(path: string): Promise<void> {
    await invokeWrapped(this.invokeFn, "set_library_root", { path });
  }

  async setShareRoot(path: string | null): Promise<void> {
    await invokeWrapped(this.invokeFn, "set_share_root", { path });
  }

  async getEngineStatus(): Promise<EngineStatus> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, "get_engine_status");
    return parseEngineStatus(raw);
  }

  subscribeEngineStatus(listener: (status: EngineStatus) => void): () => void {
    return this.subscribe(EVENT_ENGINE_STATUS, parseEngineStatus, listener);
  }

  subscribeSyncChanged(listener: (change: SyncChange) => void): () => void {
    return this.subscribe(EVENT_SYNC_CHANGED, parseSyncChange, listener);
  }

  subscribeDownloadsProgress(listener: (snapshot: DownloadsProgress) => void): () => void {
    return this.subscribe(EVENT_DOWNLOADS_PROGRESS, parseDownloadsProgress, listener);
  }

  /**
   * One Tauri event listener whose payload is parsed before `listener` sees it. A malformed
   * payload is logged and dropped. The returned function also works before `listen` resolves.
   */
  private subscribe<T>(
    event: string,
    parse: (raw: unknown) => T,
    listener: (value: T) => void
  ): () => void {
    let active = true;
    let stopFn: (() => void) | null = null;

    this.listenFn<unknown>(event, (payload) => {
      if (!active) return;
      let value: T;
      try {
        value = parse(payload);
      } catch (err) {
        console.warn(`Ignoring malformed ${event} payload`, err);
        return;
      }
      listener(value);
    }).then(
      (stop) => {
        if (active) stopFn = stop;
        else stop();
      },
      (err) => {
        console.warn(`Could not listen to ${event}`, err);
      }
    );

    return () => {
      active = false;
      if (stopFn) {
        const stop = stopFn;
        stopFn = null;
        stop();
      }
    };
  }

  async getEngineSettings(): Promise<EngineSettings> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, "get_engine_settings");
    return parseEngineSettings(raw);
  }

  async setBuiltInEngine(enabled: boolean): Promise<EngineStatus> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, "set_built_in_engine", { enabled });
    return parseEngineStatus(raw);
  }

  async getSoulseekAccountStatus(): Promise<SoulseekAccountStatus> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, "get_soulseek_account_status");
    return parseSoulseekAccountStatus(raw);
  }

  async setSoulseekCredentials(username: string, password: string): Promise<EngineStatus> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, "set_soulseek_credentials", {
      username,
      password,
    });
    return parseEngineStatus(raw);
  }

  async getProviderCredentialsStatus(): Promise<ProviderCredentialsStatus> {
    return this.providerCommand("get_provider_credentials_status");
  }

  async setAnthropicApiKey(apiKey: string | null): Promise<ProviderCredentialsStatus> {
    return this.providerCommand("set_anthropic_api_key", { apiKey });
  }

  async setDiscogsToken(token: string | null): Promise<ProviderCredentialsStatus> {
    return this.providerCommand("set_discogs_token", { token });
  }

  async setSpotifyAppCredentials(
    clientId: string | null,
    clientSecret: string | null
  ): Promise<ProviderCredentialsStatus> {
    return this.providerCommand("set_spotify_app_credentials", { clientId, clientSecret });
  }

  async startSpotifyAuth(): Promise<StartSpotifyAuthResponse> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, "start_spotify_auth");
    return parseStartSpotifyAuthResponse(raw);
  }

  async completeSpotifyAuthUrl(redirectUrl: string): Promise<ProviderCredentialsStatus> {
    let raw: unknown;
    try {
      raw = await this.invokeFn<unknown>("complete_spotify_auth_url", { redirectUrl });
    } catch (err) {
      throw toSpotifyRedirectError(err);
    }
    return parseProviderCredentialsStatus(raw);
  }

  async cancelSpotifyAuth(): Promise<void> {
    await invokeWrapped<unknown>(this.invokeFn, "cancel_spotify_auth");
  }

  async disconnectSpotify(): Promise<ProviderCredentialsStatus> {
    return this.providerCommand("disconnect_spotify");
  }

  async reportPlaybackState(report: PlaybackStateReport): Promise<void> {
    await invokeWrapped<unknown>(this.invokeFn, "report_playback_state", { state: report });
  }

  async reportWindowRoute(route: string): Promise<void> {
    await invokeWrapped<unknown>(this.invokeFn, "report_window_route", { route });
  }

  async getHideDockIconWhenClosed(): Promise<boolean> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, "get_hide_dock_icon_when_closed");
    if (typeof raw !== "boolean") {
      throw new Error("Invalid Dock icon setting");
    }
    return raw;
  }

  async setHideDockIconWhenClosed(hide: boolean): Promise<void> {
    await invokeWrapped<unknown>(this.invokeFn, "set_hide_dock_icon_when_closed", { hide });
  }

  async getOpenAtLogin(): Promise<OpenAtLoginStatus> {
    return parseOpenAtLoginStatus(await invokeWrapped<unknown>(this.invokeFn, "get_open_at_login"));
  }

  async setOpenAtLogin(enabled: boolean): Promise<OpenAtLoginStatus> {
    return parseOpenAtLoginStatus(
      await invokeWrapped<unknown>(this.invokeFn, "set_open_at_login", { enabled })
    );
  }

  async openLoginItemsSettings(): Promise<void> {
    await invokeWrapped<unknown>(this.invokeFn, "open_login_items_settings");
  }

  async getOnboardingDue(): Promise<boolean> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, "get_onboarding_due");
    if (typeof raw !== "boolean") {
      throw new Error("Invalid onboarding answer");
    }
    return raw;
  }

  async completeOnboarding(): Promise<void> {
    await invokeWrapped<unknown>(this.invokeFn, "complete_onboarding");
  }

  async getDataFolderOverrideActive(): Promise<boolean> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, "get_data_folder_override_active");
    if (typeof raw !== "boolean") {
      throw new Error("Invalid data folder override answer");
    }
    return raw;
  }

  private async providerCommand(
    cmd: string,
    args?: Record<string, unknown>
  ): Promise<ProviderCredentialsStatus> {
    const raw = await invokeWrapped<unknown>(this.invokeFn, cmd, args);
    return parseProviderCredentialsStatus(raw);
  }
}

export function createDesktopShell(): DesktopShell {
  return new TauriDesktopShell(tauriInvoke);
}
