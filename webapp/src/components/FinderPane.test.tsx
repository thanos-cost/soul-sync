import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter, Route, Routes, useParams } from "react-router-dom";
import {
  setAdaptersForTest,
  type AppAdapters,
  type DesktopShell,
  type LibraryAdapter,
  type LibraryOrganizer,
} from "../adapters";
import { useEngineStore } from "../stores/engineStore";
import { DISABLED_ENGINE_STATUS } from "../types/engine";
import { useKeyboardShortcuts } from "../hooks/useKeyboardShortcuts";
import { createFinderStore, useFinderStore } from "../stores/finderStore";
import { usePlayerStore } from "../stores/playerStore";
import { useToastStore } from "../stores/toastStore";
import type { FolderNode, Track, MoveOutcome } from "../types/library";
import type { SourceItem } from "../types/sync";
import { FinderPane } from "./FinderPane";
import { MediaDock } from "./MediaDock";
import { TrackList, type ViewMode } from "./TrackList";

function folder(
  id: string,
  rootKey: string,
  parentId: string | null,
  relPath: string,
  name: string,
  totalTrackCount: number
): FolderNode {
  return {
    id,
    root_key: rootKey,
    parent_id: parentId,
    name,
    rel_path: relPath,
    track_count: 0,
    total_track_count: totalTrackCount,
    is_root: parentId === null,
  };
}

const TREE: FolderNode[] = [
  folder("d000000000000000", "dest", null, "", "SoulseekSync", 3),
  folder("d100000000000000", "dest", "d000000000000000", "Discogs", "Discogs", 2),
  folder(
    "d110000000000000",
    "dest",
    "d100000000000000",
    "Discogs/Artist - Double LP",
    "Artist - Double LP",
    2
  ),
  folder("d200000000000000", "dest", "d000000000000000", "Empty Crate", "Empty Crate", 0),
  folder("s000000000000000", "share", null, "", "Music", 1),
  folder("s100000000000000", "share", "s000000000000000", "Balearic", "Balearic", 1),
];

function useOrganizer(
  organizer: LibraryOrganizer,
  listSources: () => Promise<SourceItem[]> = async () => []
) {
  setAdaptersForTest({
    library: {} as LibraryAdapter,
    desktopShell: {} as DesktopShell,
    organizer,
    syncApi: { listSources: vi.fn(listSources) } as unknown as AppAdapters["syncApi"],
  });
}

function source(folderName: string): SourceItem {
  return {
    id: 1,
    type: "spotify",
    name: folderName,
    folder_name: folderName,
    enabled: true,
    config: {},
    date_added: null,
    date_updated: null,
  };
}

function setEngineSwitch(on: boolean) {
  useEngineStore.setState({
    status: { ...DISABLED_ENGINE_STATUS, builtInEngine: on },
    builtInEngine: on,
  });
}

function fakeOrganizer(tree: FolderNode[] = TREE): LibraryOrganizer {
  return {
    listTracks: vi.fn(async () => []),
    getFolderTree: vi.fn(async () => tree),
    listTags: vi.fn(async () => []),
    createTag: vi.fn(),
    renameTag: vi.fn(),
    recolourTag: vi.fn(),
    deleteTag: vi.fn(),
    setTrackTags: vi.fn(),
    createFolder: vi.fn(async (parentId: string, name: string) =>
      folder("d300000000000000", "dest", parentId, name, name, 0)
    ),
    renameFolder: vi.fn(async (folderId: string, name: string) => ({
      folder: folder("d400000000000000", "dest", "d000000000000000", name, name, 2),
      folder_ids: [{ old_id: folderId, new_id: "d400000000000000" }],
      track_ids: [],
    })),
    getAnalysisProgress: vi.fn(async () => ({ queued: 0, done: 0, failed: 0, active: false })),
    moveTracks: vi.fn(
      async (trackIds: string[]): Promise<MoveOutcome> => ({
        moved: trackIds.map((id) => ({ old_id: id, new_id: `${id}-moved` })),
        failed: [],
      })
    ),
    deleteTrack: vi.fn(async () => {}),
    subscribe: vi.fn(() => () => {}),
  };
}

function OpenedPlaylist() {
  const { playlistId } = useParams<{ playlistId: string }>();
  return <p>Opened playlist {playlistId}</p>;
}

function renderShell(initialPath = "/listen") {
  return render(
    <MemoryRouter initialEntries={[initialPath]}>
      <Routes>
        <Route path="/listen" element={<p>Crate grid</p>} />
        <Route path="/listen/:playlistId" element={<OpenedPlaylist />} />
      </Routes>
      <FinderPane />
      <MediaDock />
    </MemoryRouter>
  );
}

beforeEach(() => {
  window.localStorage.clear();
  useToastStore.getState().clear();
  setEngineSwitch(true);
  useFinderStore.setState({
    tree: [],
    expandedIds: new Set(),
    paneOpen: false,
    loaded: false,
    error: null,
  });
});

afterEach(() => {
  cleanup();
  setAdaptersForTest(null);
});

describe("FinderPane", () => {
  it("renders the folder tree with both library roots as top nodes and expands folders", async () => {
    const organizer = fakeOrganizer();
    useOrganizer(organizer);
    renderShell();

    fireEvent.click(screen.getByRole("button", { name: "Toggle Finder pane" }));

    const pane = await screen.findByRole("complementary", { name: "Finder pane" });
    expect(organizer.getFolderTree).toHaveBeenCalledTimes(1);
    expect(await screen.findByText("SoulseekSync")).toBeInTheDocument();
    expect(screen.getByText("Music")).toBeInTheDocument();
    // Both library roots start expanded, so their folders show, empty ones included.
    expect(screen.getByText("Discogs")).toBeInTheDocument();
    expect(screen.getByText("Empty Crate")).toBeInTheDocument();
    expect(screen.getByText("Balearic")).toBeInTheDocument();
    expect(screen.queryByText("Artist - Double LP")).not.toBeInTheDocument();
    expect(pane).toHaveTextContent("SoulseekSync3");

    const expandDiscogs = screen.getByRole("button", { name: "Expand Discogs" });
    expect(expandDiscogs).toHaveAttribute("aria-expanded", "false");
    fireEvent.click(expandDiscogs);
    expect(screen.getByText("Artist - Double LP")).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Collapse Discogs" }));
    expect(screen.queryByText("Artist - Double LP")).not.toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Collapse SoulseekSync" }));
    expect(screen.queryByText("Discogs")).not.toBeInTheDocument();
    expect(screen.getByText("Balearic")).toBeInTheDocument();
  });

  it("opens a folder's playlist when the folder is clicked", async () => {
    useOrganizer(fakeOrganizer());
    useFinderStore.setState({ paneOpen: true });
    renderShell();

    fireEvent.click(await screen.findByText("Empty Crate"));
    expect(screen.getByText("Opened playlist d200000000000000")).toBeInTheDocument();

    fireEvent.click(screen.getByText("Music"));
    expect(screen.getByText("Opened playlist s000000000000000")).toBeInTheDocument();
  });

  it("saves the open flag so the pane stays open after a restart", async () => {
    useOrganizer(fakeOrganizer());
    renderShell();
    expect(screen.queryByRole("complementary", { name: "Finder pane" })).not.toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Toggle Finder pane" }));
    await screen.findByRole("complementary", { name: "Finder pane" });
    expect(createFinderStore({ storage: window.localStorage }).getState().paneOpen).toBe(true);

    fireEvent.click(screen.getByRole("button", { name: "Close Finder pane" }));
    await waitFor(() =>
      expect(screen.queryByRole("complementary", { name: "Finder pane" })).not.toBeInTheDocument()
    );
    expect(createFinderStore({ storage: window.localStorage }).getState().paneOpen).toBe(false);
  });

  it("creates a folder from an inline field and keeps Space and S as text while typing", async () => {
    const togglePlayPause = vi.fn(async () => {});
    const toggleShuffle = vi.fn();
    const original = usePlayerStore.getState();
    usePlayerStore.setState({ togglePlayPause, toggleShuffle });
    function PaneWithShortcuts() {
      useKeyboardShortcuts(() => {});
      return <FinderPane />;
    }
    const organizer = fakeOrganizer();
    useOrganizer(organizer);
    useFinderStore.setState({ paneOpen: true });

    try {
      render(
        <MemoryRouter>
          <PaneWithShortcuts />
        </MemoryRouter>
      );
      fireEvent.click(await screen.findByRole("button", { name: "New folder in Empty Crate" }));
      const field = screen.getByRole("textbox", { name: "New folder in Empty Crate" });
      fireEvent.keyDown(field, { code: "Space", key: " " });
      fireEvent.keyDown(field, { code: "KeyS", key: "s" });
      expect(togglePlayPause).not.toHaveBeenCalled();
      expect(toggleShuffle).not.toHaveBeenCalled();

      fireEvent.change(field, { target: { value: "Sunday Set" } });
      fireEvent.keyDown(field, { key: "Enter" });

      await waitFor(() =>
        expect(organizer.createFolder).toHaveBeenCalledWith("d200000000000000", "Sunday Set")
      );
      await waitFor(() =>
        expect(
          screen.queryByRole("textbox", { name: "New folder in Empty Crate" })
        ).not.toBeInTheDocument()
      );
      // The tree reloads so the new folder shows.
      expect(organizer.getFolderTree).toHaveBeenCalledTimes(2);
    } finally {
      usePlayerStore.setState({
        togglePlayPause: original.togglePlayPause,
        toggleShuffle: original.toggleShuffle,
      });
    }
  });

  it("renames a folder inline and shows a failed rename in a toast", async () => {
    const organizer = fakeOrganizer();
    useOrganizer(organizer);
    useFinderStore.setState({ paneOpen: true });
    renderShell();

    fireEvent.click(await screen.findByRole("button", { name: "Rename Empty Crate" }));
    const field = screen.getByRole("textbox", { name: "Rename Empty Crate" });
    expect(field).toHaveValue("Empty Crate");
    fireEvent.change(field, { target: { value: "Warmup" } });
    fireEvent.keyDown(field, { key: "Enter" });
    await waitFor(() =>
      expect(organizer.renameFolder).toHaveBeenCalledWith("d200000000000000", "Warmup")
    );

    vi.mocked(organizer.renameFolder).mockRejectedValueOnce(
      new Error("That name is already taken")
    );
    fireEvent.click(screen.getByRole("button", { name: "Rename Balearic" }));
    const shareField = screen.getByRole("textbox", { name: "Rename Balearic" });
    fireEvent.change(shareField, { target: { value: "Empty Share Crate" } });
    fireEvent.keyDown(shareField, { key: "Enter" });
    await waitFor(() =>
      expect(useToastStore.getState().toasts.map((t) => [t.message, t.tone])).toEqual([
        ['Could not rename "Balearic": That name is already taken', "error"],
      ])
    );

    // Library roots cannot be renamed, and Escape leaves a field without renaming.
    expect(screen.queryByRole("button", { name: "Rename SoulseekSync" })).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Rename Discogs" }));
    fireEvent.keyDown(screen.getByRole("textbox", { name: "Rename Discogs" }), { key: "Escape" });
    expect(screen.queryByRole("textbox", { name: "Rename Discogs" })).not.toBeInTheDocument();
    expect(organizer.renameFolder).toHaveBeenCalledTimes(2);
  });

  it("asks before renaming a sync source folder in the dest root", async () => {
    const organizer = fakeOrganizer();
    useOrganizer(organizer, async () => [source("DISCOGS"), source("Balearic")]);
    useFinderStore.setState({ paneOpen: true });
    renderShell();

    const rename = async (name: string, value: string) => {
      fireEvent.click(await screen.findByRole("button", { name: `Rename ${name}` }));
      const field = screen.getByRole("textbox", { name: `Rename ${name}` });
      fireEvent.change(field, { target: { value } });
      fireEvent.keyDown(field, { key: "Enter" });
    };

    await rename("Discogs", "Discogs Picks");
    const dialog = await screen.findByRole("dialog");
    expect(dialog).toHaveTextContent(
      '"Discogs" is a sync source folder. The sync engine follows the rename: its source delivers new tracks into "Discogs Picks".'
    );
    fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    expect(organizer.renameFolder).not.toHaveBeenCalled();

    await rename("Discogs", "Discogs Picks");
    fireEvent.click(await screen.findByRole("button", { name: "Rename" }));
    await waitFor(() =>
      expect(organizer.renameFolder).toHaveBeenCalledWith("d100000000000000", "Discogs Picks")
    );

    // A share folder is not a sync source folder, whatever its name.
    await rename("Balearic", "Balearic Beats");
    await waitFor(() => expect(organizer.renameFolder).toHaveBeenCalledTimes(2));
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
  });

  it("tells the truth about a source folder rename while the built-in engine is off", async () => {
    setEngineSwitch(false);
    const organizer = fakeOrganizer();
    useOrganizer(organizer, async () => [source("DISCOGS")]);
    useFinderStore.setState({ paneOpen: true });
    renderShell();

    fireEvent.click(await screen.findByRole("button", { name: "Rename Discogs" }));
    const field = screen.getByRole("textbox", { name: "Rename Discogs" });
    fireEvent.change(field, { target: { value: "Discogs Picks" } });
    fireEvent.keyDown(field, { key: "Enter" });

    const dialog = await screen.findByRole("dialog");
    expect(dialog).toHaveTextContent(
      '"Discogs" is a sync source folder, and the built-in engine is off, so its source does not follow the rename. When the engine starts, the source adopts "Discogs Picks" only if that folder holds every file the source delivered. Otherwise the source delivers new tracks into a new "Discogs" folder.'
    );
    expect(dialog).not.toHaveTextContent("The sync engine follows the rename");
    expect(organizer.renameFolder).not.toHaveBeenCalled();

    // The rename still goes ahead when the user confirms.
    fireEvent.click(screen.getByRole("button", { name: "Rename" }));
    await waitFor(() =>
      expect(organizer.renameFolder).toHaveBeenCalledWith("d100000000000000", "Discogs Picks")
    );
  });

  it("renames without asking when the sources list cannot be fetched or only the case changes", async () => {
    const organizer = fakeOrganizer();
    const listSources = vi.fn(async (): Promise<SourceItem[]> => {
      throw new Error("Sync backend is offline");
    });
    useOrganizer(organizer, listSources);
    useFinderStore.setState({ paneOpen: true });
    renderShell();

    fireEvent.click(await screen.findByRole("button", { name: "Rename Discogs" }));
    let field = screen.getByRole("textbox", { name: "Rename Discogs" });
    fireEvent.change(field, { target: { value: "Discogs Picks" } });
    fireEvent.keyDown(field, { key: "Enter" });
    await waitFor(() =>
      expect(organizer.renameFolder).toHaveBeenCalledWith("d100000000000000", "Discogs Picks")
    );
    expect(listSources).toHaveBeenCalledTimes(1);

    listSources.mockResolvedValue([source("Discogs")]);
    fireEvent.click(screen.getByRole("button", { name: "Rename Discogs" }));
    field = screen.getByRole("textbox", { name: "Rename Discogs" });
    fireEvent.change(field, { target: { value: "DISCOGS" } });
    fireEvent.keyDown(field, { key: "Enter" });
    await waitFor(() =>
      expect(organizer.renameFolder).toHaveBeenLastCalledWith("d100000000000000", "DISCOGS")
    );
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
  });
});

function track(id: string, title: string): Track {
  return {
    id,
    root_key: "dest",
    playlist_id: "d100000000000000",
    playlist_name: "Discogs",
    rel_path: `Discogs/${title}.flac`,
    filename: `${title}.flac`,
    title,
    artist: "Four Tet",
    album: "",
    track_number: null,
    duration_secs: 240,
    size_bytes: 1_000,
    format: "FLAC",
    mime_type: "audio/flac",
    bitrate: null,
    sample_rate: 44100,
    bit_depth: 16,
    has_artwork: false,
    lossless: true,
    key: null,
    bpm: null,
    analysis: "none",
    tag_ids: [],
  };
}

const TRACKS = [
  track("t100000000000000", "Track One"),
  track("t200000000000000", "Track Two"),
  track("t300000000000000", "Track Three"),
];

/** A DataTransfer stand-in: jsdom has none. One stub is shared by every event of a drag. */
function dataTransferStub(initial: Record<string, string> = {}): DataTransfer {
  const data = new Map(Object.entries(initial));
  return {
    get types() {
      return [...data.keys()];
    },
    setData: (type: string, value: string) => void data.set(type, value),
    getData: (type: string) => data.get(type) ?? "",
    dropEffect: "none",
    effectAllowed: "all",
  } as unknown as DataTransfer;
}

function renderTracksAndPane(viewMode: ViewMode, selectedIds?: ReadonlySet<string>) {
  return render(
    <MemoryRouter initialEntries={["/listen/d100000000000000"]}>
      <TrackList tracks={TRACKS} viewMode={viewMode} selectedIds={selectedIds} />
      <FinderPane />
    </MemoryRouter>
  );
}

/** The Finder pane row of a folder, which takes drops. */
async function folderRow(name: string): Promise<HTMLElement> {
  const pane = await screen.findByRole("complementary", { name: "Finder pane" });
  const link = await within(pane).findByRole("link", { name: new RegExp(`^${name}`) });
  return link.parentElement as HTMLElement;
}

describe("Dragging tracks onto a Finder pane folder", () => {
  const initialPlayerState = usePlayerStore.getState();

  beforeEach(() => {
    useFinderStore.setState({ paneOpen: true });
    // Seeded so stream rows skip the waveform fetch.
    usePlayerStore.setState({
      waveformCache: Object.fromEntries(
        TRACKS.map((t) => [t.id, { status: "ready" as const, peaks: [0.2, 0.8] }])
      ),
    });
  });

  afterEach(() => {
    cleanup();
    usePlayerStore.getState().resetWaveforms();
    usePlayerStore.setState(initialPlayerState, true);
  });

  it("moves the whole selection when a selected stream row is dragged by its title", async () => {
    const organizer = fakeOrganizer();
    useOrganizer(organizer);
    renderTracksAndPane("stream", new Set(["t100000000000000", "t300000000000000"]));
    const target = await folderRow("Empty Crate");

    const dataTransfer = dataTransferStub();
    fireEvent.dragStart(screen.getByRole("button", { name: "Track One" }), { dataTransfer });
    fireEvent.dragEnter(target, { dataTransfer });
    const accepted = !fireEvent.dragOver(target, { dataTransfer });
    fireEvent.drop(target, { dataTransfer });

    expect(accepted).toBe(true);
    expect(JSON.parse(dataTransfer.getData("application/x-soulsync-track-ids"))).toEqual([
      "t100000000000000",
      "t300000000000000",
    ]);
    await waitFor(() =>
      expect(organizer.moveTracks).toHaveBeenCalledWith(
        ["t100000000000000", "t300000000000000"],
        "d200000000000000"
      )
    );
    expect(organizer.moveTracks).toHaveBeenCalledTimes(1);
  });

  it("drags a stream row by its cover too, but not by its waveform", async () => {
    useOrganizer(fakeOrganizer());
    renderTracksAndPane("stream");
    await folderRow("Empty Crate");

    const fromCover = dataTransferStub();
    fireEvent.dragStart(screen.getByRole("button", { name: "Play Track Two" }), {
      dataTransfer: fromCover,
    });
    const fromWaveform = dataTransferStub();
    fireEvent.dragStart(screen.getByLabelText("Waveform for Track Two"), {
      dataTransfer: fromWaveform,
    });

    expect(fromCover.getData("application/x-soulsync-track-ids")).toBe('["t200000000000000"]');
    expect(fromWaveform.types).toEqual([]);
  });

  it("moves only an unselected table row and names each track that failed to move", async () => {
    const organizer = fakeOrganizer();
    vi.mocked(organizer.moveTracks).mockResolvedValue({
      moved: [],
      failed: [
        {
          track_id: "t200000000000000",
          reason: "name_taken",
          message: "A file with that name is already in the target folder",
        },
      ],
    });
    useOrganizer(organizer);
    renderTracksAndPane("table", new Set(["t100000000000000"]));
    const target = await folderRow("Balearic");

    const dataTransfer = dataTransferStub();
    const row = screen.getByText("Track Two").closest("tr") as HTMLElement;
    fireEvent.dragStart(row, { dataTransfer });
    fireEvent.dragOver(target, { dataTransfer });
    fireEvent.drop(target, { dataTransfer });

    await waitFor(() =>
      expect(organizer.moveTracks).toHaveBeenCalledWith(["t200000000000000"], "s100000000000000")
    );
    await waitFor(() =>
      expect(useToastStore.getState().toasts.map((t) => t.message)).toEqual([
        'Could not move "Track Two" to "Balearic": A file with that name is already in the target folder',
      ])
    );
  });

  it("ignores a drag that carries no tracks, such as files from macOS Finder", async () => {
    const organizer = fakeOrganizer();
    useOrganizer(organizer);
    renderTracksAndPane("stream");
    const target = await folderRow("Empty Crate");

    const dataTransfer = dataTransferStub({ Files: "" });
    const accepted = !fireEvent.dragOver(target, { dataTransfer });
    fireEvent.drop(target, { dataTransfer });

    expect(accepted).toBe(false);
    expect(organizer.moveTracks).not.toHaveBeenCalled();
  });
});
