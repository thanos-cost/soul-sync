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
  it("shows the Orbit app icon, the same art as docs/brand/icon.svg", () => {
    const { container } = render(
      <MemoryRouter>
        <Sidebar onOpenCommandPalette={() => {}} />
      </MemoryRouter>
    );
    const logo = container.querySelector("aside img");
    expect(logo).toHaveAttribute("src", "/icon.svg");

    const served = readFileSync(resolve(__dirname, "../../public/icon.svg"));
    const brand = readFileSync(resolve(__dirname, "../../../docs/brand/icon.svg"));
    expect(served.equals(brand)).toBe(true);
  });
});
