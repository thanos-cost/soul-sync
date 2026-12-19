import { afterEach, beforeEach, describe, expect, it, vi, type Mock } from "vitest";
import { useState } from "react";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { getAdapters, setAdaptersForTest, type LibraryOrganizer } from "../adapters";
import { usePlayerStore, type PlayerState } from "../stores/playerStore";
import { useTagStore } from "../stores/tagStore";
import { useToastStore } from "../stores/toastStore";
import type { Track } from "../types/library";
import { PLAYLIST_ORDER, sortTracks, type TrackSort } from "../utils/trackFilters";
import { formatDuration } from "../utils/format";
import { useKeyboardShortcuts } from "../hooks/useKeyboardShortcuts";
import { TrackList, type ViewMode } from "./TrackList";

function makeTrack(overrides: Partial<Track> = {}): Track {
  return {
    id: "track-1",
    root_key: "dest",
    playlist_id: "pl-1",
    playlist_name: "Late Night",
    rel_path: "Late Night/track.flac",
    filename: "track.flac",
    title: "Track One",
    artist: "Four Tet",
    album: "Sixteen Oceans",
    track_number: 1,
    duration_secs: 240,
    size_bytes: 32_000_000,
    format: "FLAC",
    mime_type: "audio/flac",
    bitrate: 1024,
    sample_rate: 44100,
    bit_depth: 16,
    has_artwork: false,
    lossless: true,
    key: null,
    bpm: null,
    analysis: "none",
    tag_ids: [],
    ...overrides,
  };
}

const one = makeTrack({ id: "t1", title: "Track One" });
const two = makeTrack({
  id: "t2",
  title: "Track Two",
  artist: "Bicep",
  album: "",
  duration_secs: 185,
  format: "MP3",
  mime_type: "audio/mpeg",
  bitrate: 320,
  bit_depth: null,
  lossless: false,
});

const initialPlayerState = usePlayerStore.getState();

beforeEach(() => {
  usePlayerStore.setState({
    currentTrack: null,
    status: "idle",
    currentTime: 0,
    duration: 0,
    // Seeded so rows skip the waveform fetch.
    waveformCache: {
      t1: { status: "ready", peaks: [0.2, 0.8, 0.5] },
      t2: { status: "ready", peaks: [0.4, 0.6, 0.3] },
      t3: { status: "ready", peaks: [0.3, 0.7, 0.4] },
    },
    canPlayTrack: (track) => track.format !== "MP3",
  });
});

afterEach(() => {
  cleanup();
  usePlayerStore.getState().resetWaveforms();
  usePlayerStore.setState(initialPlayerState, true);
  setAdaptersForTest(null);
  useTagStore.setState({ tags: [] });
});

describe("TrackList stream view", () => {
  it("renders one card per track with number, title, artist, album, format, duration and queue buttons", () => {
    const { container } = render(<TrackList tracks={[one, two]} viewMode="stream" />);

    expect(container.querySelector("table")).toBeNull();
    expect(screen.getByText("01")).toBeInTheDocument();
    expect(screen.getByText("02")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Play Track One" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Track One" })).toBeInTheDocument();
    expect(screen.getByText("· Sixteen Oceans")).toBeInTheDocument();
    expect(screen.getByText("Bicep")).toBeInTheDocument();
    expect(screen.getByText("4:00")).toBeInTheDocument();
    expect(screen.getByText("3:05")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Play Track One next" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Add Track Two to queue" })).toBeInTheDocument();
    expect(screen.getByRole("slider", { name: "Waveform for Track Two" })).toBeInTheDocument();
    expect(screen.getAllByText("Safari / Mac App")).toHaveLength(1);
  });

  it("plays a row with the whole list as its queue, toggles the active row and queues tracks", () => {
    const playTrack = vi.fn(async () => {});
    const togglePlayPause = vi.fn(async () => {});
    const enqueueNext = vi.fn();
    const addToQueue = vi.fn();
    usePlayerStore.setState({ currentTrack: one, status: "playing", playTrack, togglePlayPause, enqueueNext, addToQueue });

    render(<TrackList tracks={[one, two]} viewMode="stream" />);

    fireEvent.click(screen.getByRole("button", { name: "Play Track Two" }));
    expect(playTrack).toHaveBeenCalledWith(two, [one, two]);
    fireEvent.click(screen.getByRole("button", { name: "Pause Track One" }));
    expect(togglePlayPause).toHaveBeenCalledTimes(1);
    fireEvent.click(screen.getByRole("button", { name: "Play Track One next" }));
    expect(enqueueNext).toHaveBeenCalledWith(one);
    fireEvent.click(screen.getByRole("button", { name: "Add Track Two to queue" }));
    expect(addToQueue).toHaveBeenCalledWith(two);
    expect(playTrack).toHaveBeenCalledTimes(1);
  });

  it("marks the playing track with a pause button, its elapsed time and the accent border", () => {
    usePlayerStore.setState({ currentTrack: one, status: "playing", currentTime: 30, duration: 240 });

    render(<TrackList tracks={[one, two]} viewMode="stream" />);

    const pause = screen.getByRole("button", { name: "Pause Track One" });
    expect(screen.getByText("0:30 / 4:00")).toBeInTheDocument();
    expect(pause.closest(".rounded-xl")).toHaveClass("border-[#FF5500]/40");
    expect(screen.getByRole("button", { name: "Play Track Two" }).closest(".rounded-xl")).toHaveClass(
      "border-white/[0.06]"
    );
  });
});

describe("TrackList table view", () => {
  it("renders the column headers and one row per track with an em dash for a missing album", () => {
    render(<TrackList tracks={[one, two]} viewMode="table" />);

    const table = screen.getByRole("table");
    expect(within(table).getAllByRole("columnheader").map((th) => th.textContent)).toEqual([
      "#",
      "Title",
      "Artist",
      "Album",
      "Tags",
      "Format",
      "Key",
      "BPM",
      "Time",
      "Queue",
    ]);
    const rows = within(table).getAllByRole("row").slice(1);
    expect(rows).toHaveLength(2);
    expect(within(rows[0]).getAllByRole("cell").map((td) => td.textContent)).toEqual([
      "1",
      "Track One",
      "Four Tet",
      "Sixteen Oceans",
      "",
      expect.stringContaining("FLAC"),
      "",
      "",
      "4:00",
      "",
    ]);
    expect(within(rows[1]).getAllByRole("cell")[3]).toHaveTextContent("—");
    expect(within(rows[1]).getByText("Requires Safari / Mac app")).toBeInTheDocument();
    expect(rows[1]).toHaveClass("opacity-70");
    expect(within(rows[0]).getByTitle("Play Next")).toBeInTheDocument();
    expect(within(rows[0]).getByTitle("Add to Queue")).toBeInTheDocument();
  });

  it("highlights the playing row and shows a pause icon in place of its number", () => {
    usePlayerStore.setState({ currentTrack: one, status: "playing" });

    render(<TrackList tracks={[one, two]} viewMode="table" />);

    const rows = within(screen.getByRole("table")).getAllByRole("row").slice(1);
    expect(rows[0]).toHaveClass("bg-[#FF5500]/10");
    const numberCell = within(rows[0]).getAllByRole("cell")[0];
    expect(numberCell.querySelector(".lucide-pause")).not.toBeNull();
    expect(numberCell).not.toHaveTextContent("1");
    expect(within(rows[0]).getByText("Track One")).toHaveClass("text-[#FF6B1A]");
    expect(rows[1]).not.toHaveClass("bg-[#FF5500]/10");
  });

  it("plays a clicked row with the whole list as its queue, and the queue buttons do not start playback", () => {
    const playTrack = vi.fn(async () => {});
    const enqueueNext = vi.fn();
    const addToQueue = vi.fn();
    usePlayerStore.setState({ playTrack, enqueueNext, addToQueue });

    render(<TrackList tracks={[one, two]} viewMode="table" />);

    const rows = within(screen.getByRole("table")).getAllByRole("row").slice(1);
    fireEvent.click(within(rows[1]).getByText("Track Two"));
    expect(playTrack).toHaveBeenCalledWith(two, [one, two]);
    fireEvent.click(within(rows[0]).getByTitle("Play Next"));
    expect(enqueueNext).toHaveBeenCalledWith(one);
    fireEvent.click(within(rows[0]).getByTitle("Add to Queue"));
    expect(addToQueue).toHaveBeenCalledWith(one);
    expect(playTrack).toHaveBeenCalledTimes(1);
  });
});

describe("TrackList key and BPM", () => {
  function tableCells(track: Track) {
    render(<TrackList tracks={[track]} viewMode="table" />);
    const row = within(screen.getByRole("table")).getAllByRole("row")[1];
    const cells = within(row).getAllByRole("cell");
    return { key: cells[6], bpm: cells[7] };
  }

  it("shows a key from a key tag as its Camelot code and a BPM tag as a whole number, with a solid ring", () => {
    const { key, bpm } = tableCells(
      makeTrack({
        id: "t1",
        key: { camelot: "2A", source: "tag" },
        bpm: { value: 123.6, source: "tag" },
        analysis: "not_needed",
      })
    );

    expect(key).toHaveTextContent(/^2A$/);
    const badge = within(key).getByText("2A");
    expect(badge).toHaveAttribute("title", "Key 2A from the file's key tag");
    expect(badge).toHaveClass("ring-1");
    expect(badge).not.toHaveClass("outline-dotted");
    expect(bpm).toHaveTextContent(/^124$/);
    expect(within(bpm).getByText("124")).toHaveAttribute("title", "123.6 BPM from the file's BPM tag");
  });

  it("marks a detected key and BPM with a dotted ring and names analysis as the source", () => {
    const { key, bpm } = tableCells(
      makeTrack({
        id: "t1",
        key: { camelot: "11B", source: "analysis" },
        bpm: { value: 97.2, source: "analysis" },
        analysis: "done",
      })
    );

    const badge = within(key).getByText("11B");
    expect(badge).toHaveAttribute("title", "Key 11B detected by analysis");
    expect(badge).toHaveClass("outline-dotted");
    expect(badge).not.toHaveClass("ring-1");
    const label = within(bpm).getByText("97");
    expect(label).toHaveAttribute("title", "97.2 BPM detected by analysis");
    expect(label).toHaveClass("outline-dotted");
  });

  it("shows a muted ellipsis while analysis is queued, a dash after it failed or cannot read the file, and nothing without analysis", () => {
    const cases: [Track["analysis"], string][] = [
      ["queued", "…"],
      ["failed", "—"],
      ["unsupported", "—"],
      ["none", ""],
    ];
    for (const [analysis, shown] of cases) {
      const { key, bpm } = tableCells(makeTrack({ id: "t1", analysis }));
      expect(key.textContent, analysis).toBe(shown);
      expect(bpm.textContent, analysis).toBe(shown);
      if (analysis === "queued") {
        expect(within(key).getByText("…")).toHaveClass("text-[#66667A]");
      }
      cleanup();
    }
  });

  it("keeps a tag value when only the other value waits for analysis", () => {
    const { key, bpm } = tableCells(
      makeTrack({ id: "t1", key: { camelot: "8A", source: "tag" }, bpm: null, analysis: "queued" })
    );

    expect(key).toHaveTextContent(/^8A$/);
    expect(bpm.textContent).toBe("…");
  });

  it("shows the Camelot key and BPM next to the format badge in stream rows", () => {
    render(
      <TrackList
        tracks={[
          makeTrack({
            id: "t1",
            key: { camelot: "2A", source: "tag" },
            bpm: { value: 124, source: "tag" },
            analysis: "not_needed",
          }),
        ]}
        viewMode="stream"
      />
    );

    const badge = screen.getByText("2A");
    expect(badge).toHaveAttribute("title", "Key 2A from the file's key tag");
    expect(screen.getByText("124 BPM")).toHaveAttribute("title", "124 BPM from the file's BPM tag");
    const formatGroup = screen.getByText("FLAC").closest("div");
    expect(formatGroup).toContainElement(badge);
  });
});

describe("TrackList custom tags", () => {
  beforeEach(() => {
    // The desktop app, which has an organizer, shows custom tags.
    setAdaptersForTest({ ...getAdapters(), organizer: {} as LibraryOrganizer });
    useTagStore.setState({
      tags: [
        { id: 2, name: "Disco", colour: "#F472B6", track_count: 1 },
        { id: 1, name: "House", colour: "#60A5FA", track_count: 2 },
        { id: 3, name: "Warm Up", colour: "#FACC15", track_count: 0 },
      ],
    });
  });

  const tagged = makeTrack({ id: "t1", title: "Track One", tag_ids: [1, 2] });
  const plain = makeTrack({ id: "t2", title: "Track Two", tag_ids: [] });

  it("shows the custom tags of a stream row under its artist line, in tag bar order", () => {
    render(<TrackList tracks={[tagged, plain]} viewMode="stream" />);

    const taggedRow = screen.getByRole("button", { name: "Track One" }).closest(".rounded-xl");
    const artistLine = within(taggedRow as HTMLElement).getByText("· Sixteen Oceans").closest("p");
    const chips = artistLine?.nextElementSibling;
    expect(chips?.textContent).toBe("DiscoHouse");
    expect(within(chips as HTMLElement).getByText("Disco")).toHaveStyle({ color: "#F472B6" });
    expect(within(chips as HTMLElement).getByText("House")).toHaveStyle({ color: "#60A5FA" });
    const plainRow = screen.getByRole("button", { name: "Track Two" }).closest(".rounded-xl");
    expect(plainRow).not.toHaveTextContent("Disco");
    expect(plainRow).not.toHaveTextContent("House");
  });

  it("shows a coloured dot per custom tag in the table view, named on hover, at every width", () => {
    render(<TrackList tracks={[tagged, plain]} viewMode="table" />);

    const table = screen.getByRole("table");
    const headerCells = within(table).getAllByRole("columnheader");
    const headers = headerCells.map((th) => th.textContent);
    const tagsIndex = headers.indexOf("Tags");
    expect(tagsIndex).toBeGreaterThan(-1);
    // Columns that only appear at wider widths carry "hidden"; the Tags column never does.
    expect(headerCells[tagsIndex]).not.toHaveClass("hidden");
    const rows = within(table).getAllByRole("row").slice(1);
    const tagsCell = (row: HTMLElement) => within(row).getAllByRole("cell")[tagsIndex];
    expect(tagsCell(rows[0])).not.toHaveClass("hidden");

    const dots = within(tagsCell(rows[0])).getAllByRole("img");
    expect(dots.map((dot) => dot.getAttribute("title"))).toEqual(["Disco", "House"]);
    expect(dots[0]).toHaveAccessibleName("Disco");
    expect(dots[0]).toHaveStyle({ backgroundColor: "#F472B6" });
    expect(dots[1]).toHaveStyle({ backgroundColor: "#60A5FA" });
    expect(tagsCell(rows[1]).textContent).toBe("");
    expect(within(tagsCell(rows[1])).queryAllByRole("img")).toHaveLength(0);
  });

});

describe("TrackList row selection", () => {
  const three = makeTrack({ id: "t3", title: "Track Three", artist: "Floating Points" });

  /** A track list whose selection lives in the test, the way a page keeps it. */
  function SelectableList({ viewMode }: { viewMode: ViewMode }) {
    const [selectedIds, setSelectedIds] = useState<Set<string>>(() => new Set());
    return (
      <TrackList
        tracks={[one, two, three]}
        viewMode={viewMode}
        selectedIds={selectedIds}
        onSelectionChange={setSelectedIds}
      />
    );
  }

  function selectedTitles(): string[] {
    return ["Track One", "Track Two", "Track Three"].filter(
      (title) => (screen.getByRole("checkbox", { name: `Select ${title}` }) as HTMLInputElement).checked
    );
  }

  it("selects stream rows with Cmd-click, Shift-click and the hover checkbox, and a plain click still plays", () => {
    const playTrack = vi.fn(async () => {});
    usePlayerStore.setState({ playTrack });
    render(<SelectableList viewMode="stream" />);
    expect(selectedTitles()).toEqual([]);

    fireEvent.click(screen.getByRole("button", { name: "Track One" }), { metaKey: true });
    expect(selectedTitles()).toEqual(["Track One"]);

    fireEvent.click(screen.getByRole("button", { name: "Play Track Three" }), { shiftKey: true });
    expect(selectedTitles()).toEqual(["Track One", "Track Two", "Track Three"]);

    fireEvent.click(screen.getByRole("checkbox", { name: "Select Track Two" }));
    expect(selectedTitles()).toEqual(["Track One", "Track Three"]);

    fireEvent.click(screen.getByRole("button", { name: "Track One" }), { metaKey: true });
    expect(selectedTitles()).toEqual(["Track Three"]);
    expect(playTrack).not.toHaveBeenCalled();
    const selectedRow = screen.getByRole("button", { name: "Track Three" }).closest(".rounded-xl");
    expect(selectedRow).toHaveClass("ring-[#FF5500]/60");

    fireEvent.click(screen.getByRole("button", { name: "Track Two" }));
    expect(playTrack).toHaveBeenCalledWith(two, [one, two, three]);
    expect(selectedTitles()).toEqual(["Track Three"]);
  });

  it("selects table rows with Cmd-click, Shift-click and the checkbox without starting playback", () => {
    const playTrack = vi.fn(async () => {});
    usePlayerStore.setState({ playTrack });
    render(<SelectableList viewMode="table" />);

    const rows = within(screen.getByRole("table")).getAllByRole("row").slice(1);
    fireEvent.click(within(rows[2]).getByText("Track Three"), { metaKey: true });
    fireEvent.click(within(rows[0]).getByText("Track One"), { shiftKey: true });
    expect(selectedTitles()).toEqual(["Track One", "Track Two", "Track Three"]);

    fireEvent.click(screen.getByRole("checkbox", { name: "Select Track One" }));
    expect(selectedTitles()).toEqual(["Track Two", "Track Three"]);
    expect(rows[1]).toHaveClass("bg-[#24242E]");
    expect(playTrack).not.toHaveBeenCalled();

    fireEvent.click(within(rows[0]).getByText("Track One"));
    expect(playTrack).toHaveBeenCalledWith(one, [one, two, three]);
  });

  it("shows no checkboxes when the page offers no selection", () => {
    render(<TrackList tracks={[one, two]} viewMode="stream" />);

    expect(screen.queryByRole("checkbox")).not.toBeInTheDocument();
  });
});

describe("TrackList column sort", () => {
  /** Holds the sort like a page does and passes the sorted rows back in. */
  function SortHarness({ tracks }: { tracks: Track[] }) {
    const [sort, setSort] = useState<TrackSort>(PLAYLIST_ORDER);
    return (
      <TrackList
        tracks={sortTracks(tracks, sort)}
        viewMode="table"
        sort={sort}
        onSortChange={setSort}
      />
    );
  }

  const titles = () =>
    within(screen.getByRole("table"))
      .getAllByRole("row")
      .slice(1)
      .map((row) => within(row).getAllByRole("cell")[1].textContent);

  it("sorts by a clicked column name, reverses on a second click and marks the active column", () => {
    const alpha = makeTrack({ id: "a", title: "Alpha", bpm: { value: 140, source: "tag" } });
    const charlie = makeTrack({ id: "c", title: "Charlie", bpm: { value: 120, source: "tag" } });
    const bravo = makeTrack({ id: "b", title: "Bravo" });
    render(<SortHarness tracks={[charlie, alpha, bravo]} />);

    const header = (name: string) => screen.getByRole("columnheader", { name });
    expect(header("#")).toHaveAttribute("aria-sort", "ascending");
    expect(header("Title")).not.toHaveAttribute("aria-sort");

    fireEvent.click(screen.getByRole("button", { name: "Title" }));
    expect(titles()).toEqual(["Alpha", "Bravo", "Charlie"]);
    expect(header("Title")).toHaveAttribute("aria-sort", "ascending");
    expect(header("#")).not.toHaveAttribute("aria-sort");

    fireEvent.click(screen.getByRole("button", { name: "Title" }));
    expect(titles()).toEqual(["Charlie", "Bravo", "Alpha"]);
    expect(header("Title")).toHaveAttribute("aria-sort", "descending");

    fireEvent.click(screen.getByRole("button", { name: "BPM" }));
    expect(titles()).toEqual(["Charlie", "Alpha", "Bravo"]);

    fireEvent.click(screen.getByRole("button", { name: "#" }));
    expect(titles()).toEqual(["Charlie", "Alpha", "Bravo"]);
    fireEvent.click(screen.getByRole("button", { name: "#" }));
    expect(titles()).toEqual(["Bravo", "Alpha", "Charlie"]);
  });

  it("keeps plain column names when the page offers no sort", () => {
    render(<TrackList tracks={[one, two]} viewMode="table" />);

    expect(screen.queryByRole("button", { name: "Title" })).not.toBeInTheDocument();
    expect(screen.getByRole("columnheader", { name: "#" })).not.toHaveAttribute("aria-sort");
  });
});

describe("TrackList row delete", () => {
  let deleteTrack: Mock<LibraryOrganizer["deleteTrack"]>;
  let playTrack: Mock<PlayerState["playTrack"]>;
  let forgetTrack: Mock<PlayerState["forgetTrack"]>;

  beforeEach(() => {
    deleteTrack = vi.fn(async () => {});
    playTrack = vi.fn(async () => {});
    forgetTrack = vi.fn();
    setAdaptersForTest({
      ...getAdapters(),
      organizer: { deleteTrack } as unknown as LibraryOrganizer,
    });
    usePlayerStore.setState({ playTrack, forgetTrack });
    useToastStore.setState({ toasts: [] });
  });

  async function settle() {
    await Promise.resolve();
    await Promise.resolve();
  }

  it("moves a stream row's track to the Trash without playing it, drops it from the queue and says so", async () => {
    render(<TrackList tracks={[one, two]} viewMode="stream" />);

    fireEvent.click(screen.getByRole("button", { name: "Move Track Two to the Trash" }));
    await settle();

    expect(deleteTrack).toHaveBeenCalledWith("t2");
    expect(forgetTrack).toHaveBeenCalledWith("t2");
    expect(playTrack).not.toHaveBeenCalled();
    expect(useToastStore.getState().toasts.map((t) => t.message)).toEqual([
      'Moved "Track Two" to the Trash',
    ]);
  });

  it("moves a table row's track to the Trash without playing it", async () => {
    render(<TrackList tracks={[one, two]} viewMode="table" />);

    const rows = within(screen.getByRole("table")).getAllByRole("row").slice(1);
    fireEvent.click(within(rows[0]).getByRole("button", { name: "Move Track One to the Trash" }));
    await settle();

    expect(deleteTrack).toHaveBeenCalledWith("t1");
    expect(forgetTrack).toHaveBeenCalledWith("t1");
    expect(playTrack).not.toHaveBeenCalled();
  });

  it("puts a table row's Trash button in a cell shown at every width, beside the duration", () => {
    render(<TrackList tracks={[one]} viewMode="table" />);

    const button = screen.getByRole("button", { name: "Move Track One to the Trash" });
    const cell = button.closest("td");
    // Cells hidden at narrow widths carry the class "hidden" and show again at a breakpoint.
    expect(cell?.className.split(/\s+/)).not.toContain("hidden");
    expect(cell?.textContent).toContain(formatDuration(one.duration_secs));
  });

  it("keeps the track in the queue and shows the reason when the delete fails", async () => {
    deleteTrack.mockRejectedValueOnce(new Error("The track's file is outside the library roots"));
    render(<TrackList tracks={[one]} viewMode="stream" />);

    fireEvent.click(screen.getByRole("button", { name: "Move Track One to the Trash" }));
    await settle();

    expect(forgetTrack).not.toHaveBeenCalled();
    expect(useToastStore.getState().toasts.map((t) => [t.message, t.tone])).toEqual([
      ['Could not move "Track One" to the Trash: The track\'s file is outside the library roots', "error"],
    ]);
  });

});

describe("TrackList row tag button", () => {
  let catalog: Array<{ id: number; name: string; colour: string; track_count: number }>;
  let organizer: {
    listTags: ReturnType<typeof vi.fn>;
    createTag: ReturnType<typeof vi.fn>;
    setTrackTags: ReturnType<typeof vi.fn>;
  };
  let playTrack: Mock<PlayerState["playTrack"]>;
  let rowTracks: Track[];

  beforeEach(() => {
    catalog = [
      { id: 2, name: "Disco", colour: "#F472B6", track_count: 1 },
      { id: 1, name: "House", colour: "#60A5FA", track_count: 1 },
    ];
    rowTracks = [
      makeTrack({ id: "t1", title: "Track One", tag_ids: [1] }),
      makeTrack({ id: "t2", title: "Track Two", tag_ids: [] }),
    ];
    organizer = {
      listTags: vi.fn(async () => catalog.map((tag) => ({ ...tag }))),
      createTag: vi.fn(async (name: string, colour: string) => {
        const tag = { id: 9, name: name.trim(), colour, track_count: 0 };
        catalog = [...catalog, tag];
        return tag;
      }),
      // A fake app database: applies the change to the rows it was given.
      setTrackTags: vi.fn(async (ids: string[], change: { add: number[]; remove: number[] }) =>
        rowTracks
          .filter((t) => ids.includes(t.id))
          .map((t) => ({
            ...t,
            tag_ids: [...t.tag_ids.filter((id) => !change.remove.includes(id)), ...change.add],
          }))
      ),
    };
    setAdaptersForTest({ ...getAdapters(), organizer: organizer as unknown as LibraryOrganizer });
    useTagStore.setState({ tags: catalog.map((tag) => ({ ...tag })) });
    playTrack = vi.fn(async () => {});
    usePlayerStore.setState({ playTrack });
  });

  /** A page that keeps its rows and applies fresh records, as ListenPage and PlaylistDetailPage do. */
  function Page({ viewMode }: { viewMode: ViewMode }) {
    const [tracks, setTracks] = useState(rowTracks);
    return (
      <TrackList
        tracks={tracks}
        viewMode={viewMode}
        onTracksChanged={(fresh) =>
          setTracks((current) => current.map((t) => fresh.find((f) => f.id === t.id) ?? t))
        }
      />
    );
  }

  it("ticks a custom tag for one stream row and the row shows it right away, without playing", async () => {
    render(<Page viewMode="stream" />);

    fireEvent.click(screen.getByRole("button", { name: "Custom tags of Track Two" }));
    const dialog = screen.getByRole("dialog", { name: "Custom tags of Track Two" });
    fireEvent.click(within(dialog).getByRole("checkbox", { name: "Disco" }));

    const row = screen.getByRole("button", { name: "Track Two" }).closest(".rounded-xl");
    expect(await within(row as HTMLElement).findByText("Disco")).toBeInTheDocument();
    expect(organizer.setTrackTags).toHaveBeenCalledWith(["t2"], { add: [2], remove: [] });
    expect(playTrack).not.toHaveBeenCalled();
  });

  it("unticks a custom tag of one table row and its dot goes away, without playing the row", async () => {
    render(<Page viewMode="table" />);

    const rows = within(screen.getByRole("table")).getAllByRole("row").slice(1);
    expect(within(rows[0]).getByRole("img", { name: "House" })).toBeInTheDocument();
    fireEvent.click(within(rows[0]).getByRole("button", { name: "Custom tags of Track One" }));
    const dialog = screen.getByRole("dialog", { name: "Custom tags of Track One" });
    const house = within(dialog).getByRole("checkbox", { name: "House" });
    expect(house).toBeChecked();
    fireEvent.click(house);

    await waitFor(() => expect(within(rows[0]).queryByRole("img", { name: "House" })).toBeNull());
    expect(organizer.setTrackTags).toHaveBeenCalledWith(["t1"], { add: [], remove: [1] });
    expect(playTrack).not.toHaveBeenCalled();
  });

  it("creates a typed tag in the chosen colour on Enter and gives it to the track in one step", async () => {
    render(<Page viewMode="stream" />);

    fireEvent.click(screen.getByRole("button", { name: "Custom tags of Track Two" }));
    const dialog = screen.getByRole("dialog", { name: "Custom tags of Track Two" });
    const box = within(dialog).getByRole("textbox", { name: "Find or create a custom tag" });
    fireEvent.change(box, { target: { value: "Acid" } });
    // No custom tag contains "Acid", so the checklist is empty and the create choices show.
    expect(within(dialog).queryAllByRole("checkbox")).toHaveLength(0);
    fireEvent.click(within(dialog).getByRole("radio", { name: "Violet" }));
    fireEvent.keyDown(box, { key: "Enter" });

    const row = screen.getByRole("button", { name: "Track Two" }).closest(".rounded-xl");
    expect(await within(row as HTMLElement).findByText("Acid")).toHaveStyle({ color: "#A78BFA" });
    expect(organizer.createTag).toHaveBeenCalledWith("Acid", "#A78BFA");
    expect(organizer.setTrackTags).toHaveBeenCalledWith(["t2"], { add: [9], remove: [] });
    expect(playTrack).not.toHaveBeenCalled();
  });

  it("filters the checklist as you type and offers no create for a name that already exists", () => {
    render(<Page viewMode="stream" />);

    fireEvent.click(screen.getByRole("button", { name: "Custom tags of Track Two" }));
    const dialog = screen.getByRole("dialog", { name: "Custom tags of Track Two" });
    const box = within(dialog).getByRole("textbox", { name: "Find or create a custom tag" });
    fireEvent.change(box, { target: { value: "dis" } });
    expect(within(dialog).getAllByRole("checkbox").map((c) => c.closest("label")?.textContent)).toEqual([
      "Disco",
    ]);
    expect(within(dialog).getByRole("button", { name: /Create/ })).toBeInTheDocument();
    fireEvent.change(box, { target: { value: "disco" } });
    expect(within(dialog).queryByRole("button", { name: /Create/ })).toBeNull();
  });

  it("offers no create for a name the app database would treat as the same custom tag", () => {
    useTagStore.setState({
      tags: [
        { id: 20, name: "Straße", colour: "#F87171", track_count: 0 },
        { id: 21, name: "Café", colour: "#60A5FA", track_count: 0 },
      ],
    });
    render(<Page viewMode="stream" />);

    fireEvent.click(screen.getByRole("button", { name: "Custom tags of Track Two" }));
    const dialog = screen.getByRole("dialog", { name: "Custom tags of Track Two" });
    const box = within(dialog).getByRole("textbox", { name: "Find or create a custom tag" });
    // The app database folds case fully, so "ß" matches "SS".
    fireEvent.change(box, { target: { value: "STRASSE" } });
    expect(within(dialog).queryByRole("button", { name: /Create/ })).toBeNull();
    // "e" plus a combining acute accent is "é" after NFC normalization.
    fireEvent.change(box, { target: { value: "café" } });
    expect(within(dialog).queryByRole("button", { name: /Create/ })).toBeNull();
  });

  it("closes on Escape and on an outside click, and player shortcuts do not fire while typing", () => {
    const togglePlayPause = vi.fn(async () => {});
    usePlayerStore.setState({ togglePlayPause });
    function WithShortcuts() {
      useKeyboardShortcuts(() => {});
      return <Page viewMode="table" />;
    }
    render(<WithShortcuts />);

    const button = screen.getByRole("button", { name: "Custom tags of Track Two" });
    fireEvent.click(button);
    const box = screen.getByRole("textbox", { name: "Find or create a custom tag" });
    fireEvent.keyDown(box, { key: " ", code: "Space" });
    expect(togglePlayPause).not.toHaveBeenCalled();
    fireEvent.keyDown(box, { key: "Escape", code: "Escape" });
    expect(screen.queryByRole("dialog")).toBeNull();

    fireEvent.click(button);
    expect(screen.getByRole("dialog")).toBeInTheDocument();
    fireEvent.mouseDown(document.body);
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(playTrack).not.toHaveBeenCalled();
  });

  it("shows the tag button only when the page applies fresh tracks", () => {
    render(<TrackList tracks={rowTracks} viewMode="stream" />);
    expect(screen.queryByRole("button", { name: /Custom tags of/ })).toBeNull();
  });
});

describe("TrackList column resize", () => {
  const WIDTHS_KEY = "soulsync:table_column_widths";

  afterEach(() => {
    window.localStorage.clear();
  });

  /** jsdom lays nothing out, so give a header the width a browser would have measured. */
  function measure(header: HTMLElement, width: number) {
    header.getBoundingClientRect = () => ({ width }) as DOMRect;
  }

  function drag(handle: HTMLElement, fromX: number, toX: number) {
    fireEvent.pointerDown(handle, { clientX: fromX, button: 0 });
    fireEvent.pointerMove(window, { clientX: (fromX + toX) / 2 });
    fireEvent.pointerMove(window, { clientX: toX });
    fireEvent.pointerUp(window, { clientX: toX });
  }

  it("widens a column by dragging its header edge, without sorting, and remembers the width", () => {
    const onSortChange = vi.fn();
    render(
      <TrackList tracks={[one, two]} viewMode="table" sort={PLAYLIST_ORDER} onSortChange={onSortChange} />
    );

    const header = screen.getByRole("columnheader", { name: "Title" });
    measure(header, 200);
    const handle = screen.getByTitle("Drag to resize Title");
    drag(handle, 400, 480);
    fireEvent.click(handle);

    expect(header).toHaveStyle({ width: "280px" });
    // The title cells follow the header, so a long title shows more of itself.
    const titleCell = screen.getByText("Track One").closest("td")!;
    expect(titleCell).toHaveStyle({ width: "280px", maxWidth: "280px" });
    expect(onSortChange).not.toHaveBeenCalled();
    expect(JSON.parse(window.localStorage.getItem(WIDTHS_KEY)!)).toEqual({ title: 280 });
  });

  it("keeps a dragged column at least the minimum width", () => {
    render(<TrackList tracks={[one]} viewMode="table" />);

    const header = screen.getByRole("columnheader", { name: "Artist" });
    measure(header, 150);
    drag(screen.getByTitle("Drag to resize Artist"), 300, 0);

    expect(header).toHaveStyle({ width: "48px" });
  });

  it("restores saved widths when the table view opens again", () => {
    window.localStorage.setItem(WIDTHS_KEY, JSON.stringify({ title: 320, album: 260 }));
    render(<TrackList tracks={[one]} viewMode="table" />);

    expect(screen.getByRole("columnheader", { name: "Title" })).toHaveStyle({ width: "320px" });
    expect(screen.getByRole("columnheader", { name: "Album" })).toHaveStyle({ width: "260px" });
    expect(screen.getByText("Sixteen Oceans").closest("td")!).toHaveStyle({ width: "260px" });
    expect(screen.getByRole("columnheader", { name: "Artist" }).style.width).toBe("");
  });
});
