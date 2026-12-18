import { create } from "zustand";
import {
  getAdapters,
  type DesktopShell,
  type EngineSettings,
  type EngineStatus,
} from "../adapters";

export interface EngineState {
  status: EngineStatus | null;
  builtInEngine: boolean;
  loading: boolean;
  updatingSwitch: boolean;
  error: string | null;
  setBuiltInEngine: (enabled: boolean) => Promise<EngineStatus>;
  setSoulseekCredentials: (username: string, password: string) => Promise<EngineStatus>;
  reset: () => void;
}

interface ActiveSubscription {
  shell: DesktopShell;
  count: number;
  generation: number;
  unsubscribe: () => void;
}

let activeSubscription: ActiveSubscription | null = null;
let sessionGeneration = 0;
let statusRevision = 0;

function shouldApplyActionResult(
  current: EngineStatus | null,
  next: EngineStatus,
  revBefore: number
): boolean {
  if (statusRevision === revBefore) return true;
  if (current === null) return true;
  return current.builtInEngine !== next.builtInEngine;
}

export const useEngineStore = create<EngineState>((set, get) => ({
  status: null,
  builtInEngine: false,
  loading: false,
  updatingSwitch: false,
  error: null,

  setBuiltInEngine: async (enabled: boolean) => {
    const { desktopShell } = getAdapters();
    const gen = sessionGeneration;
    const revBefore = statusRevision;
    set({ updatingSwitch: true, error: null });
    try {
      const next = await desktopShell.setBuiltInEngine(enabled);
      if (gen === sessionGeneration && shouldApplyActionResult(get().status, next, revBefore)) {
        statusRevision += 1;
        set({
          status: next,
          builtInEngine: next.builtInEngine,
          loading: false,
          error: null,
        });
      }
      return next;
    } finally {
      if (gen === sessionGeneration) {
        set({ updatingSwitch: false });
      }
    }
  },

  setSoulseekCredentials: async (username: string, password: string) => {
    const { desktopShell } = getAdapters();
    const gen = sessionGeneration;
    const revBefore = statusRevision;
    const next = await desktopShell.setSoulseekCredentials(username, password);
    if (gen === sessionGeneration && shouldApplyActionResult(get().status, next, revBefore)) {
      statusRevision += 1;
      set({
        status: next,
        builtInEngine: next.builtInEngine,
        loading: false,
        error: null,
      });
    }
    return next;
  },

  reset: () => {
    sessionGeneration += 1;
    statusRevision = 0;
    if (activeSubscription) {
      const old = activeSubscription;
      activeSubscription = null;
      old.unsubscribe();
    }
    set({
      status: null,
      builtInEngine: false,
      loading: false,
      updatingSwitch: false,
      error: null,
    });
  },
}));

/**
 * Ref-counted subscription to `engine:status` plus initial snapshot load for the active
 * `DesktopShell`. Shared across `App`, `SettingsPage`, `OfflineBanner`, and `Sidebar`.
 */
export function acquireEngineSubscription(shell: DesktopShell): () => void {
  if (activeSubscription && activeSubscription.shell === shell) {
    activeSubscription.count += 1;
    const sub = activeSubscription;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      releaseSubscription(sub);
    };
  }

  if (activeSubscription) {
    const old = activeSubscription;
    activeSubscription = null;
    old.unsubscribe();
  }

  sessionGeneration += 1;
  statusRevision = 0;
  const gen = sessionGeneration;
  const revAtStart = statusRevision;

  useEngineStore.setState({
    status: null,
    builtInEngine: false,
    loading: true,
    updatingSwitch: false,
    error: null,
  });

  const unsubscribe = shell.subscribeEngineStatus((nextStatus) => {
    if (gen !== sessionGeneration) return;
    statusRevision += 1;
    useEngineStore.setState({
      status: nextStatus,
      builtInEngine: nextStatus.builtInEngine,
      loading: false,
      error: null,
    });
  });

  const sub: ActiveSubscription = {
    shell,
    count: 1,
    generation: gen,
    unsubscribe,
  };
  activeSubscription = sub;

  void shell.getEngineStatus().then(
    (snapshot) => {
      if (gen !== sessionGeneration || statusRevision !== revAtStart) return;
      useEngineStore.setState({
        status: snapshot,
        builtInEngine: snapshot.builtInEngine,
        loading: false,
        error: null,
      });
    },
    (err) => {
      if (gen !== sessionGeneration || statusRevision !== revAtStart) return;
      useEngineStore.setState({
        loading: false,
        error: err instanceof Error ? err.message : "Could not read engine status",
      });
    }
  );

  void shell.getEngineSettings().then(
    (settings: EngineSettings) => {
      if (gen !== sessionGeneration || statusRevision !== revAtStart) return;
      const current = useEngineStore.getState();
      if (current.status === null) {
        useEngineStore.setState({ builtInEngine: settings.builtInEngine });
      }
    },
    () => {
      // Initial engine status covers the live enabled flag; ignore settings fetch error here.
    }
  );

  let released = false;
  return () => {
    if (released) return;
    released = true;
    releaseSubscription(sub);
  };
}

function releaseSubscription(sub: ActiveSubscription): void {
  if (activeSubscription !== sub) return;
  sub.count -= 1;
  if (sub.count <= 0) {
    activeSubscription = null;
    sessionGeneration += 1;
    statusRevision = 0;
    sub.unsubscribe();
    useEngineStore.setState({
      status: null,
      builtInEngine: false,
      loading: false,
      updatingSwitch: false,
      error: null,
    });
  }
}
