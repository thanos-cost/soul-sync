import { afterEach, describe, expect, it } from "vitest";
import { cleanup, render, screen } from "@testing-library/react";
import { EngineStatusDetails } from "./EngineStatusView";
import type { EngineStatus } from "../types/engine";

const RUNNING: EngineStatus = {
  builtInEngine: true,
  slskd: { state: "logged_in", listenPort: 50300 },
  currentRun: null,
  errors: [],
  paused: false,
};

describe("EngineStatusDetails pause", () => {
  afterEach(cleanup);

  it("shows Paused while the engine is paused", () => {
    render(<EngineStatusDetails status={{ ...RUNNING, paused: true }} />);

    expect(screen.getByText("Paused")).toBeInTheDocument();
  });

  it("shows Paused beside a run that is still listed", () => {
    render(
      <EngineStatusDetails
        status={{ ...RUNNING, paused: true, currentRun: { stage: "Searching" } }}
      />
    );

    expect(screen.getByText("Paused")).toBeInTheDocument();
    expect(screen.getByText("Run: Searching")).toBeInTheDocument();
  });

  it("shows no Paused while the engine runs", () => {
    render(<EngineStatusDetails status={RUNNING} />);

    expect(screen.getByText("Engine status")).toBeInTheDocument();
    expect(screen.queryByText("Paused")).not.toBeInTheDocument();
  });
});
