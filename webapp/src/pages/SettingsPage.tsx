import { useCallback, useEffect, useRef, useState } from "react";
import {
  AlertTriangle,
  Check,
  Cpu,
  FolderOpen,
  HardDrive,
  KeyRound,
  Laptop,
  Loader2,
  Save,
  Settings as SettingsIcon,
  X,
} from "lucide-react";
import {
  getAdapters,
  type LibraryRootConfig,
  type OpenAtLoginStatus,
  type SoulseekAccountStatus,
} from "../adapters";
import { EngineStatusDetails } from "../components/EngineStatusView";
import { ExternalSourceAccounts } from "../components/ExternalSourceAccounts";
import { useEngineEvents } from "../hooks/useEngineEvents";
import { useLibraryChange } from "../hooks/useLibraryChange";
import { useSyncEvents } from "../hooks/useSyncEvents";
import { useEngineStore } from "../stores/engineStore";
import { useLibraryStore } from "../stores/libraryStore";
import { useToastStore } from "../stores/toastStore";
import type { SettingsData } from "../types/sync";

/** What the Open at login row shows for each status. `notFound` is an app that never registered. */
const OPEN_AT_LOGIN_VIEW: Record<OpenAtLoginStatus, { on: boolean; label: string }> = {
  notRegistered: { on: false, label: "Off" },
  notFound: { on: false, label: "Off" },
  enabled: { on: true, label: "On" },
  requiresApproval: { on: true, label: "Waiting for approval" },
};

export function SettingsPage() {
  const { desktopShell, syncApi } = getAdapters();
  const pushToast = useToastStore((s) => s.push);
  const initLibrary = useLibraryStore((s) => s.init);

  useEngineEvents();
  const engineStatus = useEngineStore((s) => s.status);
  const builtInEngine = useEngineStore((s) => s.builtInEngine);
  const engineLoading = useEngineStore((s) => s.loading);
  const updatingSwitch = useEngineStore((s) => s.updatingSwitch);
  const engineStoreError = useEngineStore((s) => s.error);
  const setBuiltInEngine = useEngineStore((s) => s.setBuiltInEngine);
  const setSoulseekCredentials = useEngineStore((s) => s.setSoulseekCredentials);
  const waitingForEngineStatus = engineStatus === null && engineStoreError === null;

  const [settings, setSettings] = useState<SettingsData | null>(null);
  // The time the user typed and has not saved. Without one, the field shows the saved time.
  const [typedTime, setTypedTime] = useState<string | null>(null);
  const scheduledTime = typedTime ?? (settings?.scheduled_time || "00:00");

  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const loadSeqRef = useRef(0);

  // Tauri DesktopShell settings state
  const [desktopConfig, setDesktopConfig] = useState<LibraryRootConfig | null>(null);
  const [savingDestRoot, setSavingDestRoot] = useState(false);
  const [savingShareRoot, setSavingShareRoot] = useState(false);

  // The Dock icon setting. `null` until the saved value is read.
  const [hideDockIcon, setHideDockIcon] = useState<boolean | null>(null);
  const [savingDockIcon, setSavingDockIcon] = useState(false);
  const [dockIconError, setDockIconError] = useState<string | null>(null);

  // The Open at login toggle. `null` until macOS's status is read.
  const [openAtLogin, setOpenAtLogin] = useState<OpenAtLoginStatus | null>(null);
  const [savingOpenAtLogin, setSavingOpenAtLogin] = useState(false);
  const [openAtLoginError, setOpenAtLoginError] = useState<string | null>(null);

  // Built-in engine and Soulseek account form state (never holds a saved password)
  const [engineActionError, setEngineActionError] = useState<string | null>(null);
  const [soulseekAccount, setSoulseekAccount] = useState<SoulseekAccountStatus | null>(null);
  const [soulseekUsername, setSoulseekUsername] = useState("");
  const soulseekUsernameEditedRef = useRef(false);
  const [soulseekPassword, setSoulseekPassword] = useState("");
  const [savingSoulseek, setSavingSoulseek] = useState(false);
  const [soulseekError, setSoulseekError] = useState<string | null>(null);

  // Every read is numbered and only the newest one is applied. No read drops a typed time: the
  // switch reloads the settings when it turns the engine on or off, and a time typed meanwhile
  // must reach Save. Only a save, or typing the saved time back, ends the edit.
  const loadSettings = useCallback(async (quiet = false) => {
    if (waitingForEngineStatus || !builtInEngine) return;
    const seq = ++loadSeqRef.current;
    if (!quiet) {
      setLoading(true);
      setError(null);
    }
    try {
      const data = await syncApi.getSettings();
      if (seq !== loadSeqRef.current) return;
      setSettings(data);
    } catch (err) {
      if (seq !== loadSeqRef.current) return;
      setError(err instanceof Error ? err.message : "Failed to load settings");
    } finally {
      if (seq === loadSeqRef.current) setLoading(false);
    }
  }, [builtInEngine, syncApi, waitingForEngineStatus]);

  const loadDesktopConfig = useCallback(async () => {
    try {
      setDesktopConfig(await desktopShell.getLibraryRootConfig());
    } catch {
      // Non-fatal in dev mode
    }
  }, [desktopShell]);

  useEffect(() => {
    let cancelled = false;
    void desktopShell
      .getSoulseekAccountStatus()
      .then((account) => {
        if (cancelled) return;
        setSoulseekAccount(account);
        if (!soulseekUsernameEditedRef.current) {
          setSoulseekUsername(account.username ?? "");
        }
      })
      .catch((err) => {
        if (!cancelled) {
          setSoulseekError(
            err instanceof Error ? err.message : "Could not load Soulseek account status"
          );
        }
      });
    return () => {
      cancelled = true;
    };
  }, [desktopShell]);

  useEffect(() => {
    let cancelled = false;
    void desktopShell
      .getHideDockIconWhenClosed()
      .then((saved) => {
        if (!cancelled) setHideDockIcon(saved);
      })
      .catch((err) => {
        if (cancelled) return;
        setHideDockIcon(false);
        setDockIconError(err instanceof Error ? err.message : "Could not read the Dock icon setting");
      });
    return () => {
      cancelled = true;
    };
  }, [desktopShell]);

  // Read the status on open and each time the window gets focus, so an approval given in System
  // Settings shows when the user comes back.
  useEffect(() => {
    let cancelled = false;
    const readStatus = () => {
      void desktopShell
        .getOpenAtLogin()
        .then((status) => {
          if (cancelled) return;
          setOpenAtLogin(status);
          setOpenAtLoginError(null);
        })
        .catch((err) => {
          if (cancelled) return;
          setOpenAtLogin((current) => current ?? "notFound");
          setOpenAtLoginError(
            err instanceof Error ? err.message : "Could not read the Open at login status"
          );
        });
    };
    readStatus();
    window.addEventListener("focus", readStatus);
    return () => {
      cancelled = true;
      window.removeEventListener("focus", readStatus);
    };
  }, [desktopShell]);

  useSyncEvents(["settings"], () => void loadSettings(true));

  useEffect(() => {
    void loadSettings();
  }, [loadSettings]);

  useEffect(() => {
    void loadDesktopConfig();
  }, [loadDesktopConfig]);

  useLibraryChange((change) => {
    if (change.reason === "rescan") {
      void loadDesktopConfig();
    }
  });

  const editTime = (value: string) =>
    setTypedTime(value === settings?.scheduled_time ? null : value);

  const handleSaveSchedule = async (e: React.FormEvent) => {
    e.preventDefault();
    setSaving(true);
    setError(null);
    try {
      // The engine refuses a folder change here, so send back the folders it holds now.
      const current = await syncApi.getSettings();
      const res = await syncApi.updateSettings({
        scheduled_time: scheduledTime.trim(),
        staging_dir: current.staging_dir,
        final_dir: current.final_dir,
        share_dir: current.share_dir,
      });
      const saved = res.settings ?? (await syncApi.getSettings());
      setSettings(saved);
      setTypedTime(null);
      // Supersedes any read that started before the save and has not answered yet.
      void loadSettings(true);
      pushToast(`Daily run set to ${saved.scheduled_time}`, "success");
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to save the schedule");
    } finally {
      setSaving(false);
    }
  };

  const applyDestRoot = async (path: string) => {
    if (savingDestRoot) return;
    const trimmed = path.trim();
    if (!trimmed) return;
    setSavingDestRoot(true);
    try {
      await desktopShell.setLibraryRoot(trimmed);
      await loadDesktopConfig();
      await initLibrary();
      pushToast(`Dest root set to ${trimmed}`, "success");
    } catch (err) {
      pushToast(err instanceof Error ? err.message : "Could not update dest root", "error");
    } finally {
      setSavingDestRoot(false);
    }
  };

  const handleDesktopPickRoot = async () => {
    if (savingDestRoot) return;
    try {
      const picked = await desktopShell.pickFolder();
      if (!picked) return;
      await applyDestRoot(picked);
    } catch (err) {
      pushToast(err instanceof Error ? err.message : "Could not update dest root", "error");
    }
  };

  const applyShareRoot = async (path: string | null) => {
    if (savingShareRoot) return;
    const nextPath = path === null ? null : path.trim();
    if (nextPath !== null && nextPath.length === 0) return;
    setSavingShareRoot(true);
    try {
      await desktopShell.setShareRoot(nextPath);
      await loadDesktopConfig();
      await initLibrary();
      pushToast(
        nextPath ? `Share root set to ${nextPath}` : "Share root cleared",
        nextPath ? "success" : "info"
      );
    } catch (err) {
      pushToast(err instanceof Error ? err.message : "Could not update share root", "error");
    } finally {
      setSavingShareRoot(false);
    }
  };

  const handleDesktopPickShareRoot = async () => {
    if (savingShareRoot) return;
    try {
      const picked = await desktopShell.pickFolder();
      if (!picked) return;
      await applyShareRoot(picked);
    } catch (err) {
      pushToast(err instanceof Error ? err.message : "Could not update share root", "error");
    }
  };

  const handleClearShareRoot = async () => {
    await applyShareRoot(null);
  };

  const handleToggleHideDockIcon = async () => {
    if (hideDockIcon === null || savingDockIcon) return;
    const next = !hideDockIcon;
    setSavingDockIcon(true);
    setDockIconError(null);
    try {
      await desktopShell.setHideDockIconWhenClosed(next);
      setHideDockIcon(next);
    } catch (err) {
      setDockIconError(
        err instanceof Error ? err.message : "Could not save the Dock icon setting"
      );
    } finally {
      setSavingDockIcon(false);
    }
  };

  const handleToggleOpenAtLogin = async () => {
    if (openAtLogin === null || savingOpenAtLogin) return;
    setSavingOpenAtLogin(true);
    setOpenAtLoginError(null);
    try {
      setOpenAtLogin(await desktopShell.setOpenAtLogin(!OPEN_AT_LOGIN_VIEW[openAtLogin].on));
    } catch (err) {
      setOpenAtLoginError(
        err instanceof Error ? err.message : "Could not change Open at login"
      );
    } finally {
      setSavingOpenAtLogin(false);
    }
  };

  const handleToggleBuiltInEngine = async () => {
    if (updatingSwitch) return;
    const nextEnabled = !builtInEngine;
    setEngineActionError(null);
    try {
      await setBuiltInEngine(nextEnabled);
    } catch (err) {
      const message =
        err instanceof Error ? err.message : "Could not update the built-in engine setting";
      setEngineActionError(message);
      pushToast(message, "error");
    }
  };

  const handleSaveSoulseekAccount = async (e: React.FormEvent) => {
    e.preventDefault();
    if (savingSoulseek) return;
    const trimmedUsername = soulseekUsername.trim();
    if (!trimmedUsername) {
      setSoulseekError("Soulseek username is required.");
      return;
    }
    if (!soulseekPassword.trim()) {
      setSoulseekError("Soulseek password is required.");
      return;
    }
    setSavingSoulseek(true);
    setSoulseekError(null);
    try {
      await setSoulseekCredentials(trimmedUsername, soulseekPassword);
      setSoulseekPassword("");
      try {
        const refreshed = await desktopShell.getSoulseekAccountStatus();
        setSoulseekAccount(refreshed);
        setSoulseekUsername(refreshed.username ?? trimmedUsername);
      } catch {
        setSoulseekAccount({ username: trimmedUsername, passwordConfigured: true });
        setSoulseekUsername(trimmedUsername);
      }
      pushToast("Soulseek account saved", "success");
    } catch (err) {
      const message =
        err instanceof Error ? err.message : "Could not save Soulseek credentials";
      setSoulseekError(message);
      pushToast(message, "error");
    } finally {
      setSavingSoulseek(false);
    }
  };

  const destStatusLabel = !desktopConfig?.destRoot
    ? "Dest Root Not Set"
    : desktopConfig.destAvailable
      ? "Dest Root Available"
      : "Dest Root Unavailable";
  const destStatusAvailable = Boolean(desktopConfig?.destRoot && desktopConfig.destAvailable);

  return (
    <div className="mx-auto max-w-4xl space-y-6">
      <div>
        <div className="flex items-center gap-2 text-[11px] font-medium tracking-[0.14em] text-[#FF5500] uppercase">
          <SettingsIcon className="h-3.5 w-3.5" />
          Configuration
        </div>
        <h1 className="mt-1 text-2xl font-bold tracking-tight text-[#F4F4F7]">Settings</h1>
        <p className="mt-1 text-xs text-[#66667A]">
          Library roots, delivery paths, pipeline schedule, and desktop integration.
        </p>
      </div>

      {/* Tauri-Only Native macOS DesktopShell Card */}
      <section className="rounded-xl border border-[#2DD4BF]/25 bg-[#18181E] p-5 space-y-5">
        <div className="flex items-center justify-between gap-3 border-b border-white/[0.07] pb-3.5">
          <div className="flex items-center gap-2.5">
            <div className="flex h-9 w-9 items-center justify-center rounded-lg bg-[#2DD4BF]/12 text-[#2DD4BF]">
              <Laptop className="h-4.5 w-4.5" />
            </div>
            <div>
              <h2 className="text-sm font-semibold text-[#F4F4F7]">
                SoulSync Mac Desktop App
              </h2>
              <p className="text-[11px] text-[#66667A]">
                Local library playback works natively.
              </p>
            </div>
          </div>

          {desktopConfig && (
            <span
              className={`inline-flex items-center gap-1.5 rounded-full px-2.5 py-1 font-mono text-[11px] font-semibold ring-1 ring-inset ${
                destStatusAvailable
                  ? "bg-[#2DD4BF]/12 text-[#2DD4BF] ring-[#2DD4BF]/30"
                  : "bg-[#F59E0B]/12 text-[#F59E0B] ring-[#F59E0B]/30"
              }`}
            >
              <HardDrive className="h-3.5 w-3.5" />
              {destStatusLabel}
            </span>
          )}
        </div>

        <div className="space-y-4">
          <div>
            <label
              htmlFor="desktop-dest-root"
              className="mb-1.5 block text-xs font-medium text-[#A1A1B2]"
            >
              Dest Root
            </label>
            <div className="flex gap-2">
              <input
                id="desktop-dest-root"
                type="text"
                readOnly
                value={desktopConfig?.destRoot ?? ""}
                placeholder={desktopConfig ? "Not set" : "Loading..."}
                className="flex-1 rounded-lg border border-white/[0.08] bg-[#0C0C0E] px-3 py-2 font-mono text-xs text-[#F4F4F7] placeholder:text-[#66667A]"
              />
              <button
                type="button"
                disabled={savingDestRoot}
                onClick={() => void handleDesktopPickRoot()}
                aria-label="Choose dest root folder"
                className="inline-flex items-center gap-1.5 rounded-lg border border-[#2DD4BF]/30 bg-[#2DD4BF]/12 px-3.5 py-2 text-xs font-semibold text-[#2DD4BF] hover:bg-[#2DD4BF]/20 disabled:opacity-50 whitespace-nowrap"
              >
                <FolderOpen className="h-3.5 w-3.5" />
                Choose Folder...
              </button>
            </div>
            {desktopConfig && !desktopConfig.destRoot ? (
              <p className="mt-1 text-[11px] text-[#F59E0B]">
                Not set. Choose a folder to configure your dest root.
              </p>
            ) : desktopConfig && !desktopConfig.destAvailable ? (
              <p className="mt-1 text-[11px] text-[#F59E0B]">
                Dest root is unavailable. Check that the folder exists, its volume is mounted, and its dest sentinel is intact.
              </p>
            ) : (
              <p className="mt-1 text-[11px] text-[#66667A]">
                Primary library root where delivered tracks land.
              </p>
            )}
          </div>

          <div>
            <label
              htmlFor="desktop-share-root"
              className="mb-1.5 block text-xs font-medium text-[#A1A1B2]"
            >
              Share Root (Optional)
            </label>
            <div className="flex gap-2">
              <input
                id="desktop-share-root"
                type="text"
                readOnly
                value={desktopConfig?.shareRoot ?? ""}
                placeholder={desktopConfig ? "Not set" : "Loading..."}
                className="flex-1 rounded-lg border border-white/[0.08] bg-[#0C0C0E] px-3 py-2 font-mono text-xs text-[#F4F4F7] placeholder:text-[#66667A]"
              />
              <button
                type="button"
                disabled={savingShareRoot}
                onClick={() => void handleDesktopPickShareRoot()}
                aria-label="Choose share root folder"
                className="inline-flex items-center gap-1.5 rounded-lg border border-[#2DD4BF]/30 bg-[#2DD4BF]/12 px-3.5 py-2 text-xs font-semibold text-[#2DD4BF] hover:bg-[#2DD4BF]/20 disabled:opacity-50 whitespace-nowrap"
              >
                <FolderOpen className="h-3.5 w-3.5" />
                Choose Folder...
              </button>
              <button
                type="button"
                disabled={savingShareRoot || !desktopConfig?.shareRoot}
                onClick={() => void handleClearShareRoot()}
                aria-label="Clear share root"
                className="inline-flex items-center gap-1.5 rounded-lg border border-white/[0.08] bg-[#202028] px-3 py-2 text-xs font-medium text-[#A1A1B2] hover:bg-[#282834] hover:text-[#F4F4F7] disabled:opacity-40 whitespace-nowrap"
              >
                <X className="h-3.5 w-3.5" />
                Clear
              </button>
            </div>
            <p className="mt-1 text-[11px] text-[#66667A]">
              {desktopConfig?.shareRoot
                ? "Optional second library root browsable in Listen. Excludes the dest root when it contains it."
                : "Not set. Optional second library root browsable in Listen."}
            </p>
          </div>

          <div data-testid="dock-icon-setting">
            <label
              htmlFor="hide-dock-icon-when-closed"
              className="flex items-center gap-2.5 text-xs font-medium text-[#A1A1B2]"
            >
              <input
                id="hide-dock-icon-when-closed"
                type="checkbox"
                checked={hideDockIcon ?? false}
                disabled={hideDockIcon === null || savingDockIcon}
                onChange={() => void handleToggleHideDockIcon()}
                className="h-3.5 w-3.5 accent-[#2DD4BF]"
              />
              Hide the Dock icon while the window is closed
            </label>
            <p className="mt-1 text-[11px] text-[#66667A]">
              SoulSync keeps running in the menu bar. Choose Open SoulSync there to bring the window
              back.
            </p>
            {dockIconError && (
              <p role="alert" className="mt-1 text-[11px] text-[#F59E0B]">
                {dockIconError}
              </p>
            )}
          </div>

          <div data-testid="open-at-login-setting">
            <div className="flex items-center gap-2.5">
              <label
                htmlFor="open-at-login"
                className="flex items-center gap-2.5 text-xs font-medium text-[#A1A1B2]"
              >
                <input
                  id="open-at-login"
                  type="checkbox"
                  checked={openAtLogin !== null && OPEN_AT_LOGIN_VIEW[openAtLogin].on}
                  disabled={openAtLogin === null || savingOpenAtLogin}
                  onChange={() => void handleToggleOpenAtLogin()}
                  className="h-3.5 w-3.5 accent-[#2DD4BF]"
                />
                Open at login
              </label>
              {openAtLogin !== null && (
                <span
                  data-testid="open-at-login-status"
                  className="text-[11px] text-[#66667A]"
                >
                  {OPEN_AT_LOGIN_VIEW[openAtLogin].label}
                </span>
              )}
            </div>
            <p className="mt-1 text-[11px] text-[#66667A]">
              SoulSync starts in the menu bar when you log in to this Mac.
            </p>
            {openAtLogin === "requiresApproval" && (
              <div className="mt-1.5 flex items-center gap-2.5">
                <p className="text-[11px] text-[#F59E0B]">
                  macOS needs your approval in System Settings, Login Items.
                </p>
                <button
                  type="button"
                  onClick={() => void desktopShell.openLoginItemsSettings()}
                  className="rounded-lg border border-[#2DD4BF]/30 bg-[#2DD4BF]/12 px-2.5 py-1 text-[11px] font-semibold text-[#2DD4BF] hover:bg-[#2DD4BF]/20 whitespace-nowrap"
                >
                  Open System Settings
                </button>
              </div>
            )}
            {openAtLoginError && (
              <p role="alert" className="mt-1 text-[11px] text-[#F59E0B]">
                {openAtLoginError}
              </p>
            )}
          </div>
        </div>
      </section>

      {/* Experimental Built-in Engine & Soulseek Account Card (Desktop Only) */}
      <section
        aria-label="Built-in engine"
        className="rounded-xl border border-[#FF5500]/25 bg-[#18181E] p-5 space-y-5"
      >
        <div className="flex flex-col gap-3 border-b border-white/[0.07] pb-3.5 sm:flex-row sm:items-center sm:justify-between">
          <div className="flex items-center gap-2.5">
            <div className="flex h-9 w-9 flex-shrink-0 items-center justify-center rounded-lg bg-[#FF5500]/12 text-[#FF5500]">
              <Cpu className="h-4.5 w-4.5" />
            </div>
            <div>
              <div className="flex flex-wrap items-center gap-2">
                <h2 className="text-sm font-semibold text-[#F4F4F7]">Built-in engine</h2>
                <span className="rounded-full bg-[#F59E0B]/12 px-2 py-0.5 font-mono text-[10px] font-semibold tracking-wide text-[#F59E0B] ring-1 ring-inset ring-[#F59E0B]/30 uppercase">
                  Experimental
                </span>
              </div>
              <p className="mt-0.5 text-[11px] text-[#66667A]">
                Run the sync engine and bundled slskd helper inside SoulSync. Defaults to off.
              </p>
            </div>
          </div>

          <div className="flex items-center gap-2.5 self-start sm:self-center">
            <span className="font-mono text-[11px] text-[#A1A1B2]">
              {updatingSwitch ? "Updating..." : builtInEngine ? "On" : "Off"}
            </span>
            <button
              type="button"
              role="switch"
              id="built-in-engine-switch"
              aria-checked={builtInEngine}
              aria-label="Built-in engine (experimental)"
              disabled={updatingSwitch || engineLoading}
              onClick={() => void handleToggleBuiltInEngine()}
              className={`relative inline-flex h-6 w-11 flex-shrink-0 items-center rounded-full border transition-colors focus:outline-none focus:ring-2 focus:ring-[#FF5500]/50 disabled:opacity-50 ${
                builtInEngine
                  ? "border-[#FF5500]/50 bg-[#FF5500]"
                  : "border-white/[0.12] bg-[#202028]"
              }`}
            >
              <span
                className={`inline-block h-4 w-4 transform rounded-full bg-white shadow transition-transform ${
                  builtInEngine ? "translate-x-5.5" : "translate-x-1"
                }`}
              />
            </button>
          </div>
        </div>

        <div className="rounded-lg border border-white/[0.07] bg-[#121216] p-4 space-y-3">
          {engineStatus ? (
            <EngineStatusDetails status={engineStatus} />
          ) : engineLoading ? (
            <div className="flex items-center gap-2 text-xs text-[#A1A1B2]">
              <Loader2 className="h-3.5 w-3.5 animate-spin text-[#FF5500]" />
              <span>Checking engine status...</span>
            </div>
          ) : (
            <p className="text-xs text-[#A1A1B2]">Engine status is unavailable.</p>
          )}

          {(engineActionError || engineStoreError) && (
            <div className="flex items-start gap-2 rounded-lg border border-[#F43F5E]/30 bg-[#F43F5E]/10 px-3 py-2 text-xs text-[#FB7185]">
              <AlertTriangle className="mt-0.5 h-4 w-4 flex-shrink-0" />
              <span className="leading-relaxed">{engineActionError ?? engineStoreError}</span>
            </div>
          )}
        </div>

        <form
          onSubmit={handleSaveSoulseekAccount}
          className="rounded-lg border border-white/[0.07] bg-[#121216] p-4 space-y-4"
        >
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex items-center gap-2">
              <KeyRound className="h-4 w-4 text-[#2DD4BF]" />
              <div>
                <h3 className="text-xs font-semibold text-[#F4F4F7]">Soulseek account</h3>
                <p className="mt-0.5 text-[11px] text-[#66667A]">
                  Credentials used by the slskd helper. Stored in the app&apos;s private secret
                  store and never displayed after saving.
                </p>
              </div>
            </div>

            {soulseekAccount && (
              <span
                className={`inline-flex items-center gap-1.5 rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold ring-1 ring-inset ${
                  soulseekAccount.passwordConfigured
                    ? "bg-[#2DD4BF]/12 text-[#2DD4BF] ring-[#2DD4BF]/30"
                    : "bg-[#202028] text-[#A1A1B2] ring-white/[0.1]"
                }`}
              >
                {soulseekAccount.passwordConfigured && <Check className="h-3 w-3" />}
                {soulseekAccount.passwordConfigured ? "Password saved" : "No password saved"}
              </span>
            )}
          </div>

          {soulseekError && (
            <div className="flex items-start gap-2 rounded-lg border border-[#F43F5E]/30 bg-[#F43F5E]/10 px-3 py-2 text-xs text-[#FB7185]">
              <AlertTriangle className="mt-0.5 h-4 w-4 flex-shrink-0" />
              <span className="leading-relaxed">{soulseekError}</span>
            </div>
          )}

          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div>
              <label
                htmlFor="soulseek-username"
                className="mb-1.5 block text-xs font-medium text-[#A1A1B2]"
              >
                Soulseek username
              </label>
              <input
                id="soulseek-username"
                name="soulseek-username"
                type="text"
                autoComplete="username"
                value={soulseekUsername}
                onChange={(e) => {
                  soulseekUsernameEditedRef.current = true;
                  setSoulseekUsername(e.target.value);
                  if (soulseekError) setSoulseekError(null);
                }}
                placeholder="Enter Soulseek username"
                className="w-full rounded-lg border border-white/[0.08] bg-[#0C0C0E] px-3 py-2 font-mono text-xs text-[#F4F4F7] placeholder:text-[#66667A] focus:border-[#FF5500]/50 focus:outline-none"
              />
            </div>

            <div>
              <label
                htmlFor="soulseek-password"
                className="mb-1.5 block text-xs font-medium text-[#A1A1B2]"
              >
                Soulseek password
              </label>
              <input
                id="soulseek-password"
                name="soulseek-password"
                type="password"
                autoComplete="current-password"
                value={soulseekPassword}
                onChange={(e) => {
                  setSoulseekPassword(e.target.value);
                  if (soulseekError) setSoulseekError(null);
                }}
                placeholder={
                  soulseekAccount?.passwordConfigured
                    ? "Enter new password to replace saved one"
                    : "Enter Soulseek password"
                }
                className="w-full rounded-lg border border-white/[0.08] bg-[#0C0C0E] px-3 py-2 font-mono text-xs text-[#F4F4F7] placeholder:text-[#66667A] focus:border-[#FF5500]/50 focus:outline-none"
              />
            </div>
          </div>

          <div className="flex flex-wrap items-center justify-between gap-2">
            <p className="text-[11px] text-[#66667A]">
              {soulseekAccount?.passwordConfigured
                ? "A password is saved. Leave this form untouched to keep it, or submit a new username and password to replace it."
                : "Enter your Soulseek username and password to configure the slskd helper."}
            </p>
            <button
              type="submit"
              disabled={savingSoulseek}
              className="inline-flex items-center gap-1.5 rounded-lg bg-[#FF5500] px-3.5 py-2 text-xs font-semibold text-white transition-colors hover:bg-[#FF6B1A] disabled:opacity-50 whitespace-nowrap"
            >
              {savingSoulseek ? (
                <Loader2 className="h-3.5 w-3.5 animate-spin" />
              ) : (
                <Save className="h-3.5 w-3.5" />
              )}
              {savingSoulseek ? "Saving..." : "Save Soulseek account"}
            </button>
          </div>
        </form>

        {builtInEngine && <ExternalSourceAccounts desktopShell={desktopShell} />}
      </section>

      {/* Daily schedule, served by the built-in engine */}
      {builtInEngine && (
        <form
          onSubmit={handleSaveSchedule}
          aria-label="Daily schedule"
          className="space-y-4 rounded-xl border border-white/[0.08] bg-[#18181E] p-6"
        >
          {error && (
            <div className="rounded-lg border border-[#F43F5E]/30 bg-[#F43F5E]/10 px-3.5 py-2.5 text-xs text-[#FB7185]">
              {error}
            </div>
          )}

          <div className="max-w-xs">
            <label
              htmlFor="scheduled-time"
              className="mb-1.5 block text-xs font-medium text-[#A1A1B2]"
            >
              Daily Pipeline Run Time
            </label>
            <input
              id="scheduled-time"
              type="time"
              required
              value={scheduledTime}
              onChange={(e) => editTime(e.target.value)}
              className="w-full rounded-lg border border-white/[0.08] bg-[#0C0C0E] px-3 py-2 font-mono text-sm text-[#F4F4F7] focus:border-[#FF5500]/50 focus:outline-none"
            />
            <p className="mt-1 text-[11px] text-[#66667A]">
              24-hour time on this Mac. The built-in engine runs the pipeline once a day.
            </p>
          </div>

          <button
            type="submit"
            disabled={saving || loading || !settings}
            className="inline-flex items-center gap-2 rounded-lg bg-[#FF5500] px-4 py-2.5 text-xs font-semibold text-white shadow-lg shadow-[#FF5500]/20 transition-colors hover:bg-[#FF6B1A] disabled:opacity-50"
          >
            {saving ? (
              <Loader2 className="h-4 w-4 animate-spin" />
            ) : (
              <Save className="h-4 w-4" />
            )}
            Save Schedule
          </button>
        </form>
      )}
    </div>
  );
}
