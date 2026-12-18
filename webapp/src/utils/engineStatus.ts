import type { EngineError, EngineStatus } from "../types/engine";

export type EngineStatusTone = "neutral" | "active" | "success" | "warning" | "error";

export interface EngineErrorDisplay {
  code: EngineError["code"];
  title: string;
  description: string;
}

export interface EngineStatusDisplay {
  badgeLabel: string;
  tone: EngineStatusTone;
  busy: boolean;
  summary: string;
  listenPort: number | null;
  reason: EngineErrorDisplay | null;
  extraErrors: EngineErrorDisplay[];
  activeRunStage: string | null;
  sidebarLabel: string;
}

function cleanDetail(detail: string | null | undefined): string {
  return (detail ?? "").trim().replace(/\.+$/, "");
}

function formatSinceTime(sinceUnixSecs: number): string {
  const date = new Date(sinceUnixSecs * 1000);
  const hh = String(date.getHours()).padStart(2, "0");
  const mm = String(date.getMinutes()).padStart(2, "0");
  const ss = String(date.getSeconds()).padStart(2, "0");
  return `${hh}:${mm}:${ss}`;
}

function assertNever(value: never): never {
  throw new Error(`Unhandled engine status variant: ${JSON.stringify(value)}`);
}

export function describeEngineError(error: EngineError): EngineErrorDisplay {
  switch (error.code) {
    case "other_slskd_running": {
      const detail = cleanDetail(error.detail);
      return {
        code: error.code,
        title: "Another slskd process is running",
        description: detail
          ? `Another slskd process is already running on this Mac (${detail}). Stop it before using the built-in engine.`
          : "Another slskd process is already running on this Mac. Stop it before using the built-in engine.",
      };
    }
    case "missing_credentials":
      return {
        code: error.code,
        title: "Soulseek credentials missing",
        description:
          "Soulseek username and password are required before starting the built-in engine.",
      };
    case "helper_binary_missing": {
      const detail = cleanDetail(error.detail);
      return {
        code: error.code,
        title: "slskd helper binary missing",
        description: detail
          ? `The slskd helper binary is missing or not executable (${detail}).`
          : "The slskd helper binary is missing or not executable.",
      };
    }
    case "slskd_unavailable": {
      const detail = cleanDetail(error.detail);
      return {
        code: error.code,
        title: "slskd helper unavailable",
        description: detail
          ? `The slskd helper failed to start or stay running (${detail}).`
          : "The slskd helper failed to start or stay running.",
      };
    }
    case "dest_unavailable": {
      const detail = cleanDetail(error.detail);
      return {
        code: error.code,
        title: "Dest root unavailable",
        description: detail
          ? `The configured dest root is unavailable (${detail}).`
          : "The configured dest root is unavailable. Connect its volume or check its dest sentinel.",
      };
    }
    case "yt_dlp_missing": {
      const detail = cleanDetail(error.detail);
      return {
        code: error.code,
        title: "yt-dlp helper missing",
        description: detail
          ? `The yt-dlp helper is unavailable (${detail}).`
          : "The yt-dlp helper is not installed.",
      };
    }
    case "provider_client_unavailable": {
      const detail = cleanDetail(error.detail);
      return {
        code: error.code,
        title: "Provider connection unavailable",
        description: detail
          ? `SoulSync could not set up a provider connection (${detail}). Sources that use it cannot sync until SoulSync restarts.`
          : "SoulSync could not set up a provider connection. Sources that use it cannot sync until SoulSync restarts.",
      };
    }
    default:
      return assertNever(error);
  }
}

export function describeEngineStatus(status: EngineStatus): EngineStatusDisplay {
  const extraErrors = status.errors.map(describeEngineError);
  const activeRunStage = status.currentRun?.stage ?? null;
  const { slskd } = status;

  switch (slskd.state) {
    case "disabled":
      return {
        badgeLabel: "Disabled",
        tone: "neutral",
        busy: false,
        summary: "Built-in engine is off. The slskd helper is not running.",
        listenPort: null,
        reason: null,
        extraErrors,
        activeRunStage,
        sidebarLabel: "Engine · Off",
      };
    case "stopped":
      return {
        badgeLabel: "Stopped",
        tone: "neutral",
        busy: false,
        summary: "The slskd helper is stopped.",
        listenPort: null,
        reason: null,
        extraErrors,
        activeRunStage,
        sidebarLabel: "Engine · Stopped",
      };
    case "starting":
      return {
        badgeLabel: "Starting",
        tone: "active",
        busy: true,
        summary: "Starting the slskd helper...",
        listenPort: null,
        reason: null,
        extraErrors,
        activeRunStage,
        sidebarLabel: "Engine · Starting",
      };
    case "connecting":
      return {
        badgeLabel: "Connecting",
        tone: "active",
        busy: true,
        summary: "The slskd helper is connecting to Soulseek...",
        listenPort: null,
        reason: null,
        extraErrors,
        activeRunStage,
        sidebarLabel: "Engine · Connecting",
      };
    case "disconnected":
      return {
        badgeLabel: "Disconnected",
        tone: "warning",
        busy: true,
        summary: `Disconnected from Soulseek; retrying since ${formatSinceTime(slskd.sinceUnixSecs)}.`,
        listenPort: null,
        reason: null,
        extraErrors,
        activeRunStage,
        sidebarLabel: "Engine · Disconnected",
      };
    case "logged_in":
      return {
        badgeLabel: "Logged in",
        tone: "success",
        busy: false,
        summary: "The slskd helper is logged in to Soulseek.",
        listenPort: slskd.listenPort,
        reason: null,
        extraErrors,
        activeRunStage,
        sidebarLabel: "Engine · Logged in",
      };
    case "restarting":
      return {
        badgeLabel: "Restarting",
        tone: "warning",
        busy: true,
        summary: `Restarting the slskd helper (attempt ${slskd.attempt}).`,
        listenPort: null,
        reason: slskd.reason ? describeEngineError(slskd.reason) : null,
        extraErrors,
        activeRunStage,
        sidebarLabel: "Engine · Restarting",
      };
    case "refused":
      return {
        badgeLabel: "Refused",
        tone: "warning",
        busy: false,
        summary: "The slskd helper refused to start.",
        listenPort: null,
        reason: describeEngineError(slskd.reason),
        extraErrors,
        activeRunStage,
        sidebarLabel: "Engine · Refused",
      };
    case "failed":
      return {
        badgeLabel: "Failed",
        tone: "error",
        busy: false,
        summary: "The slskd helper failed to start.",
        listenPort: null,
        reason: describeEngineError(slskd.reason),
        extraErrors,
        activeRunStage,
        sidebarLabel: "Engine · Failed",
      };
    default:
      return assertNever(slskd);
  }
}
