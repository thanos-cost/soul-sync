import { vi } from "vitest";
import type { DesktopShell } from "../adapters";
import { DISABLED_ENGINE_STATUS } from "../types/engine";
import { fakeProviderShell } from "./fakeProviderShell";

/**
 * A `DesktopShell` for tests that render pages without exercising the shell: the built-in
 * engine is off and no event ever fires. Pass the methods a test does care about as `overrides`.
 */
export function fakeDesktopShell(overrides: Partial<DesktopShell> = {}): DesktopShell {
  return {
    pickFolder: vi.fn(async () => null),
    revealInFinder: vi.fn(async () => {}),
    getLibraryRootConfig: vi.fn(async () => ({
      destRoot: "/tmp/test-music",
      shareRoot: null,
      destAvailable: true,
    })),
    setLibraryRoot: vi.fn(async () => {}),
    setShareRoot: vi.fn(async () => {}),
    getEngineStatus: vi.fn(async () => DISABLED_ENGINE_STATUS),
    subscribeEngineStatus: vi.fn(() => () => {}),
    getEngineSettings: vi.fn(async () => ({ builtInEngine: false })),
    setBuiltInEngine: vi.fn(async () => DISABLED_ENGINE_STATUS),
    getSoulseekAccountStatus: vi.fn(async () => ({ username: null, passwordConfigured: false })),
    setSoulseekCredentials: vi.fn(async () => DISABLED_ENGINE_STATUS),
    reportPlaybackState: vi.fn(async () => {}),
    reportWindowRoute: vi.fn(async () => {}),
    getHideDockIconWhenClosed: vi.fn(async () => false),
    setHideDockIconWhenClosed: vi.fn(async () => {}),
    getOpenAtLogin: vi.fn(async () => "notFound" as const),
    setOpenAtLogin: vi.fn(async () => "enabled" as const),
    openLoginItemsSettings: vi.fn(async () => {}),
    getOnboardingDue: vi.fn(async () => false),
    completeOnboarding: vi.fn(async () => {}),
    getDataFolderOverrideActive: vi.fn(async () => false),
    ...fakeProviderShell(),
    ...overrides,
  };
}
