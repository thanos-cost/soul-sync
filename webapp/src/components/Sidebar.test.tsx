import { describe, expect, it } from "vitest";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router-dom";
import { Sidebar } from "./Sidebar";

// jsdom has no layout engine, so these tests check the header structure that
// makes the expand button fit, not measured pixel positions.
describe("Sidebar collapse and expand", () => {
  it("keeps the expand button inside the collapsed sidebar and expands it again", async () => {
    const user = userEvent.setup();
    const { container } = render(
      <MemoryRouter>
        <Sidebar onOpenCommandPalette={() => {}} />
      </MemoryRouter>
    );
    const aside = container.querySelector("aside")!;
    expect(aside).toHaveClass("w-[252px]");

    await user.click(screen.getByRole("button", { name: "Collapse sidebar" }));
    expect(aside).toHaveClass("w-[68px]");

    const expand = screen.getByRole("button", { name: "Expand sidebar" });
    expect(aside).toContainElement(expand);
    // The 68px sidebar cannot hold logo (32px) plus toggle (28px) plus padding side by
    // side, so the collapsed header must stack them vertically.
    const header = expand.parentElement!;
    expect(header).toHaveClass("flex-col");
    expect(header).not.toHaveClass("justify-between");

    await user.click(expand);
    expect(aside).toHaveClass("w-[252px]");
    expect(screen.getByRole("button", { name: "Collapse sidebar" }).parentElement).not.toHaveClass("flex-col");
  });
});

describe("Sidebar logo", () => {
  it("shows the Orbit app icon and names the logo button when collapsed", async () => {
    const user = userEvent.setup();
    render(
      <MemoryRouter>
        <Sidebar onOpenCommandPalette={() => {}} />
      </MemoryRouter>
    );
    const expandedLogo = screen.getByRole("presentation");
    expect(expandedLogo).toHaveAttribute("src", "/icon.svg");
    expect(expandedLogo).toHaveAttribute("alt", "");
    expect(expandedLogo).toHaveAttribute("draggable", "false");

    await user.click(screen.getByRole("button", { name: "Collapse sidebar" }));
    const collapsedLogo = screen.getByRole("img", { name: "SoulSync" });
    expect(collapsedLogo).toHaveAttribute("src", "/icon.svg");
    expect(screen.getByRole("button", { name: "SoulSync" })).toContainElement(collapsedLogo);
  });

  it("serves the same art as docs/brand/icon.svg", () => {
    const served = readFileSync(resolve(__dirname, "../../public/icon.svg"), "utf8");
    const brand = readFileSync(resolve(__dirname, "../../../docs/brand/icon.svg"), "utf8");
    expect(served, "webapp/public/icon.svg differs from docs/brand/icon.svg").toBe(brand);
  });
});
