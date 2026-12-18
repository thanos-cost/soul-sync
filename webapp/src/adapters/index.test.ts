import { afterEach, describe, expect, it, vi } from "vitest";
import { getAdapters, setAdaptersForTest } from "./index";
import { TauriDesktopShell } from "./desktopShell";
import { TauriLibraryAdapter } from "./libraryAdapter";
import { TauriLibraryOrganizer } from "./libraryOrganizer";
import { TauriSyncApi } from "./syncApi";

interface TauriWindow {
  __TAURI_INTERNALS__?: { invoke?: unknown };
}

const win = window as unknown as TauriWindow;
const originalTauri = win.__TAURI_INTERNALS__;
const originalFetch = globalThis.fetch;

afterEach(() => {
  setAdaptersForTest(null);
  if (originalTauri === undefined) delete win.__TAURI_INTERNALS__;
  else win.__TAURI_INTERNALS__ = originalTauri;
  globalThis.fetch = originalFetch;
});

describe("getAdapters", () => {
  it("returns the Tauri sync adapter and a non-null desktop shell and organizer", () => {
    setAdaptersForTest(null);
    const adapters = getAdapters();

    expect(adapters.syncApi).toBeInstanceOf(TauriSyncApi);
    expect(adapters.desktopShell).toBeInstanceOf(TauriDesktopShell);
    expect(adapters.organizer).toBeInstanceOf(TauriLibraryOrganizer);
    expect(adapters.library).toBeInstanceOf(TauriLibraryAdapter);
  });

  it("serves sync pages through the desktop app's IPC and never through fetch", async () => {
    const invoke = vi.fn(async (cmd: string) => {
      if (cmd === "list_sources") {
        return [{ id: 1, type: "textfile", name: "Warmup", enabled: true, config: { mode: "track" } }];
      }
      throw new Error(`unexpected command ${cmd}`);
    });
    const fetchMock = vi.fn();
    win.__TAURI_INTERNALS__ = { invoke };
    globalThis.fetch = fetchMock as unknown as typeof fetch;
    setAdaptersForTest(null);

    const sources = await getAdapters().syncApi.listSources();

    expect(sources.map((source) => source.name)).toEqual(["Warmup"]);
    expect(invoke).toHaveBeenCalledWith("list_sources", undefined);
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it("builds outside the desktop app and rejects the call instead of throwing", async () => {
    delete win.__TAURI_INTERNALS__;
    const fetchMock = vi.fn();
    globalThis.fetch = fetchMock as unknown as typeof fetch;
    setAdaptersForTest(null);

    const adapters = getAdapters();

    await expect(adapters.syncApi.listSources()).rejects.toThrow("IPC is unavailable");
    await expect(adapters.library.listRoots()).rejects.toThrow("IPC is unavailable");
    expect(fetchMock).not.toHaveBeenCalled();
  });
});
