export type TauriInvokeFn = <T = unknown>(
  cmd: string,
  args?: Record<string, unknown>
) => Promise<T>;

export async function invokeWrapped<T>(
  invokeFn: TauriInvokeFn,
  cmd: string,
  args?: Record<string, unknown>
): Promise<T> {
  try {
    return args !== undefined ? await invokeFn<T>(cmd, args) : await invokeFn<T>(cmd);
  } catch (err) {
    if (err instanceof Error) {
      throw err;
    }
    throw new Error(typeof err === "string" ? err : String(err));
  }
}

interface TauriInternalsWindow {
  __TAURI_INTERNALS__?: {
    invoke?: TauriInvokeFn;
  };
}

/** True inside the desktop app's webview. Layout code uses it; adapters do not. */
export function isTauriRuntime(): boolean {
  return (
    typeof window !== "undefined" &&
    Boolean((window as unknown as TauriInternalsWindow).__TAURI_INTERNALS__)
  );
}

/**
 * The desktop app's IPC. It looks the bridge up on each call, so adapters are built once with no
 * runtime check and a page opened outside the desktop app gets a rejected call, not a crash.
 */
export const tauriInvoke: TauriInvokeFn = <T = unknown>(
  cmd: string,
  args?: Record<string, unknown>
): Promise<T> => {
  if (typeof window === "undefined") {
    return Promise.reject(new Error("The SoulSync desktop app's IPC is unavailable."));
  }
  // The verify skill's Vite plugin matches this statement to install its root guard.
  const invoke = (window as unknown as TauriInternalsWindow).__TAURI_INTERNALS__?.invoke;
  if (typeof invoke !== "function") {
    return Promise.reject(new Error("The SoulSync desktop app's IPC is unavailable."));
  }
  return invoke<T>(cmd, args);
};
