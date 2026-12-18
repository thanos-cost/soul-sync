import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { act, render, screen } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { setAdaptersForTest, type LibraryAdapter } from "../adapters";
import { useLibraryStore } from "../stores/libraryStore";
import { fakeDesktopShell } from "../test/fakeDesktopShell";
import { fakeOrganizer } from "../test/fakeOrganizer";
import { Sidebar } from "./Sidebar";

function renderSidebar() {
  return render(
    <MemoryRouter>
      <Sidebar onOpenCommandPalette={() => {}} />
    </MemoryRouter>
  );
}

beforeEach(() => {
  setAdaptersForTest({
    library: {} as LibraryAdapter,
    desktopShell: fakeDesktopShell(),
    organizer: fakeOrganizer(),
    syncApi: {} as never,
  });
});

afterEach(() => {
  useLibraryStore.setState({ analysisProgress: null });
  setAdaptersForTest(null);
});

describe("AnalysisStatus in the sidebar", () => {
  it("shows the analysis line and bar while analysis runs and hides them when idle", () => {
    renderSidebar();
    expect(screen.queryByText(/Analyzing/)).not.toBeInTheDocument();

    act(() => {
      useLibraryStore.setState({
        analysisProgress: { queued: 593, done: 310, failed: 2, active: true },
      });
    });
    expect(screen.getByText("Analyzing 312 of 905")).toBeInTheDocument();
    const bar = screen.getByRole("progressbar", { name: "Analysis progress" });
    expect(bar).toHaveAttribute("aria-valuenow", "312");
    expect(bar).toHaveAttribute("aria-valuemax", "905");

    act(() => {
      useLibraryStore.setState({
        analysisProgress: { queued: 0, done: 903, failed: 2, active: false },
      });
    });
    expect(screen.queryByText(/Analyzing/)).not.toBeInTheDocument();
    expect(screen.queryByRole("progressbar", { name: "Analysis progress" })).not.toBeInTheDocument();
  });
});
