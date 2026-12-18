import type { SlskdHelperState } from "../../types/engine";

/**
 * The port SoulSync listens on for Soulseek peers when no data folder override is active. It
 * matches `SoulseekListenPort::DEFAULT` in the slskd helper's config.
 */
export const DEFAULT_LISTEN_PORT = 50300;

/** What the port forwarding step can say about the Soulseek listen port. */
export type ListenPortDisplay =
  /** slskd is logged in and reports this port. */
  | { kind: "reported"; port: number }
  /** Not logged in yet, and the helper will use the default port. */
  | { kind: "default"; port: number }
  /** Not logged in yet, and the port is not known until it is. */
  | { kind: "pending" };

/**
 * `overrideActive` is null until the shell has answered. Without an answer the step claims no
 * port before login, because the helper picks a free port under the override.
 */
export function listenPortDisplay(
  slskd: SlskdHelperState | null,
  overrideActive: boolean | null
): ListenPortDisplay {
  if (slskd?.state === "logged_in") return { kind: "reported", port: slskd.listenPort };
  if (overrideActive === false) return { kind: "default", port: DEFAULT_LISTEN_PORT };
  return { kind: "pending" };
}
