import { useCallback, useEffect, useState } from "react";
import { BrowserRouter, Navigate, Route, Routes, useNavigate } from "react-router-dom";
import { getAdapters } from "./adapters";
import { CommandPalette } from "./components/CommandPalette";
import { FinderPane } from "./components/FinderPane";
import { MediaDock } from "./components/MediaDock";
import { QueueDrawer } from "./components/QueueDrawer";
import { Sidebar } from "./components/Sidebar";
import { ToastStack } from "./components/ToastStack";
import { useAppZoom } from "./hooks/useAppZoom";
import { useEngineEvents } from "./hooks/useEngineEvents";
import { useKeyboardShortcuts } from "./hooks/useKeyboardShortcuts";
import { useLibraryEvents } from "./hooks/useLibraryEvents";
import { usePlaybackStateReport } from "./hooks/usePlaybackStateReport";
import { useWindowRouteReport } from "./hooks/useWindowRouteReport";
import { ActivityPage } from "./pages/ActivityPage";
import { DownloadsPage } from "./pages/DownloadsPage";
import { GlossaryPage } from "./pages/GlossaryPage";
import { ListenPage } from "./pages/ListenPage";
import { ManualSearchPage } from "./pages/ManualSearchPage";
import { PlaylistDetailPage } from "./pages/PlaylistDetailPage";
import { SettingsPage } from "./pages/SettingsPage";
import { SourceDetailPage } from "./pages/SourceDetailPage";
import { SourcesPage } from "./pages/SourcesPage";
import { OnboardingView } from "./pages/onboarding/OnboardingView";
import { useLibraryStore } from "./stores/libraryStore";

function StudioShell() {
  const [paletteOpen, setPaletteOpen] = useState(false);
  const initLibrary = useLibraryStore((s) => s.init);

  const togglePalette = useCallback(() => {
    setPaletteOpen((open) => !open);
  }, []);

  useKeyboardShortcuts(togglePalette);
  useLibraryEvents();
  useEngineEvents();
  useAppZoom();
  useWindowRouteReport();
  usePlaybackStateReport();

  useEffect(() => {
    void initLibrary();
  }, [initLibrary]);

  return (
    <div className="flex h-screen w-screen flex-col overflow-hidden bg-[#0C0C0E] text-[#F4F4F7]">
      <div className="flex min-h-0 flex-1 overflow-hidden">
        <Sidebar onOpenCommandPalette={() => setPaletteOpen(true)} />

        <main className="studio-canvas @container min-w-0 flex-1 overflow-y-auto px-6 py-6 lg:px-8">
          {/* webapp/src-tauri/src/window_lifecycle.rs mirrors this table to restore a route. */}
          <Routes>
            <Route path="/" element={<Navigate to="/listen" replace />} />
            <Route path="/listen" element={<ListenPage />} />
            <Route path="/listen/:playlistId" element={<PlaylistDetailPage />} />
            <Route path="/sources" element={<SourcesPage />} />
            <Route path="/sources/:id" element={<SourceDetailPage />} />
            <Route path="/search/:songId" element={<ManualSearchPage />} />
            <Route path="/downloads" element={<DownloadsPage />} />
            <Route path="/activity" element={<ActivityPage />} />
            <Route path="/settings" element={<SettingsPage />} />
            <Route path="/glossary" element={<GlossaryPage />} />
            <Route path="*" element={<Navigate to="/listen" replace />} />
          </Routes>
        </main>

        <FinderPane />
      </div>

      <QueueDrawer />
      <MediaDock />
      <CommandPalette open={paletteOpen} onClose={() => setPaletteOpen(false)} />
      <ToastStack />
    </div>
  );
}

type LaunchView = "checking" | "onboarding" | "shell";

/**
 * Shows onboarding in place of the app shell while the backend says it is due. A failed read
 * shows the shell, so a configured install never lands in onboarding by mistake.
 */
function LaunchGate() {
  const { desktopShell } = getAdapters();
  const navigate = useNavigate();
  const [view, setView] = useState<LaunchView>("checking");

  useEffect(() => {
    let cancelled = false;
    desktopShell.getOnboardingDue().then(
      (due) => {
        if (!cancelled) setView(due ? "onboarding" : "shell");
      },
      (err) => {
        if (cancelled) return;
        console.warn("Could not read whether onboarding is due; showing the app", err);
        setView("shell");
      }
    );
    return () => {
      cancelled = true;
    };
  }, [desktopShell]);

  switch (view) {
    case "checking":
      return <div className="h-screen w-screen bg-[#0C0C0E]" />;
    case "onboarding":
      return (
        <OnboardingView
          onFinished={() => {
            navigate("/listen", { replace: true });
            setView("shell");
          }}
        />
      );
    case "shell":
      return <StudioShell />;
  }
}

export function App() {
  return (
    <BrowserRouter>
      <LaunchGate />
    </BrowserRouter>
  );
}

export default App;
