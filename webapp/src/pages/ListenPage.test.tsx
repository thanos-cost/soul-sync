import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { cleanup, render, screen } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import {
  setAdaptersForTest,
  type AppAdapters,
  type DesktopShell,
  type LibraryAdapter,
  type SyncApi,
} from "../adapters";
import { fakeOrganizer } from "../test/fakeOrganizer";
import { useLibraryStore } from "../stores/libraryStore";
import { useTagStore } from "../stores/tagStore";
import { ListenPage } from "./ListenPage";

function mountListenPage() {
  const library: LibraryAdapter = {
    kind: "tauri",
    listRoots: vi.fn(async () => []),
    listPlaylists: vi.fn(async () => []),
    getPlaylist: vi.fn(),
    getTrack: vi.fn(),
    searchTracks: vi.fn(async () => []),
    rescan: vi.fn(async () => ({ playlists: 0, tracks: 0 })),
    getStreamUrl: vi.fn(async () => ""),
    getArtworkUrl: vi.fn(async () => ""),
    getWaveform: vi.fn(async () => ({ status: "unavailable" as const })),
  };
  const adapters: AppAdapters = {
    library,
    desktopShell: {} as DesktopShell,
    organizer: fakeOrganizer(),
    syncApi: {} as SyncApi,
  };
  setAdaptersForTest(adapters);

  return render(
    <MemoryRouter initialEntries={["/listen"]}>
      <Routes>
        <Route path="/listen" element={<ListenPage />} />
        <Route path="/settings" element={<p>Settings view</p>} />
      </Routes>
    </MemoryRouter>
  );
}

beforeEach(() => {
  useTagStore.setState({
    tags: [],
    selectedTagIds: [],
    scope: "view",
  });
  useLibraryStore.setState({
    roots: [],
    selectedRootKey: "dest",
    playlists: [],
    loadingRoots: false,
    loadingPlaylists: false,
    rescanning: false,
    error: null,
    initialized: true,
    allTracks: null,
    loadingAllTracks: false,
  });
});

afterEach(() => {
  cleanup();
  setAdaptersForTest(null);
});

describe("ListenPage empty and unavailable states", () => {
  it("shows clear empty-state copy without SSD when no library root is configured", () => {
    const { container } = mountListenPage();

    expect(screen.getByText("No library root configured")).toBeInTheDocument();
    expect(screen.getByText(/Choose a folder or configure a dest root in Settings/i)).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Open Settings" })).toHaveAttribute("href", "/settings");

    const searchInput = screen.getByPlaceholderText(
      "Filter crates or search any track, artist, album..."
    );
    expect(searchInput).toBeInTheDocument();
    expect(container.textContent ?? "").not.toMatch(/\bssd\b/i);
  });

  it("shows clear unavailable-root copy without SSD when the selected library root is unavailable", () => {
    useLibraryStore.setState({
      roots: [
        {
          key: "dest",
          label: "SoulSync",
          path: "/Volumes/MusicDrive/SoulSync",
          available: false,
          playlist_count: 0,
          track_count: 0,
        },
      ],
      selectedRootKey: "dest",
      playlists: [],
    });

    const { container } = mountListenPage();

    expect(screen.getByText("Library root is unavailable")).toBeInTheDocument();
    expect(
      screen.getByText(/Check that the folder exists and its volume is mounted, then click Rescan/i)
    ).toBeInTheDocument();
    expect(container.textContent ?? "").not.toMatch(/\bssd\b/i);
  });

  it("shows an empty-crates message when an available library root has no crates yet", () => {
    useLibraryStore.setState({
      roots: [
        {
          key: "dest",
          label: "SoulSync",
          path: "/Users/test/Music/SoulSync",
          available: true,
          playlist_count: 0,
          track_count: 0,
        },
      ],
      selectedRootKey: "dest",
      playlists: [],
    });

    const { container } = mountListenPage();

    expect(screen.getByText("No crates found")).toBeInTheDocument();
    expect(screen.getByText(/Add audio folders to this library root and click Rescan/i)).toBeInTheDocument();
    expect(container.textContent ?? "").not.toMatch(/\bssd\b/i);
  });
});
