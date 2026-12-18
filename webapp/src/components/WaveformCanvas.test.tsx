import { describe, expect, it, vi } from "vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import { WaveformCanvas } from "./WaveformCanvas";

describe("WaveformCanvas", () => {
  const samplePeaks = Array.from({ length: 160 }, (_, i) =>
    Number((0.2 + 0.7 * Math.abs(Math.sin(i / 10))).toFixed(2))
  );

  it("renders 160-bar ready waveform and triggers seek at accurate proportion on click", () => {
    const onSeek = vi.fn();
    render(
      <WaveformCanvas
        peaks={samplePeaks}
        status="ready"
        progress={0.25}
        durationSecs={200}
        active
        ariaLabel="Track waveform"
        onSeek={onSeek}
      />
    );

    const slider = screen.getByRole("slider", { name: "Track waveform" });
    expect(slider).toHaveAttribute("data-waveform-status", "ready");
    expect(slider).toHaveAttribute("data-bar-count", "160");

    vi.spyOn(slider, "getBoundingClientRect").mockReturnValue({
      left: 100,
      top: 0,
      right: 500,
      bottom: 48,
      width: 400,
      height: 48,
      x: 100,
      y: 0,
      toJSON: () => ({}),
    });

    // Click at x=300 -> (300 - 100) / 400 = 0.5 -> 100 seconds
    fireEvent.click(slider, { clientX: 300 });
    expect(onSeek).toHaveBeenCalledTimes(1);
    expect(onSeek).toHaveBeenCalledWith(100, 0.5);

    // Canvas 2D context should have rendered top + mirrored bars
    const getContextMock = HTMLCanvasElement.prototype.getContext as unknown as ReturnType<
      typeof vi.fn
    >;
    const lastCtx = getContextMock.mock.results.at(-1)?.value as {
      fillRect: ReturnType<typeof vi.fn>;
    };
    expect(lastCtx.fillRect.mock.calls.length).toBeGreaterThanOrEqual(320);
  });

  it("handles pending state with shimmer placeholder", () => {
    const onSeek = vi.fn();
    render(
      <WaveformCanvas
        status="pending"
        progress={0}
        durationSecs={180}
        ariaLabel="Pending waveform"
        onSeek={onSeek}
      />
    );

    const slider = screen.getByRole("slider", { name: "Pending waveform" });
    expect(slider).toHaveAttribute("data-waveform-status", "pending");
    expect(slider.className).toContain("waveform-shimmer");
  });

  it("falls back to interactive linear scrub bar when waveform is unavailable", () => {
    const onSeek = vi.fn();
    render(
      <WaveformCanvas
        status="unavailable"
        progress={0.1}
        durationSecs={120}
        active
        ariaLabel="Fallback scrub bar"
        onSeek={onSeek}
      />
    );

    const slider = screen.getByRole("slider", { name: "Fallback scrub bar" });
    expect(slider).toHaveAttribute("data-waveform-status", "unavailable");

    vi.spyOn(slider, "getBoundingClientRect").mockReturnValue({
      left: 0,
      top: 0,
      right: 400,
      bottom: 40,
      width: 400,
      height: 40,
      x: 0,
      y: 0,
      toJSON: () => ({}),
    });

    // Click at 75% -> 90 seconds
    fireEvent.click(slider, { clientX: 300 });
    expect(onSeek).toHaveBeenCalledWith(90, 0.75);
  });

  it("supports keyboard arrow scrubbing and stops propagation to global shortcuts", () => {
    const onSeek = vi.fn();
    const parentKeyDown = vi.fn();
    render(
      <div onKeyDown={parentKeyDown}>
        <WaveformCanvas
          peaks={samplePeaks}
          status="ready"
          progress={0.5}
          durationSecs={100}
          active
          ariaLabel="Keyboard waveform"
          onSeek={onSeek}
        />
      </div>
    );

    const slider = screen.getByRole("slider", { name: "Keyboard waveform" });
    fireEvent.keyDown(slider, { key: "ArrowRight" });
    expect(onSeek).toHaveBeenLastCalledWith(55, 0.55);

    fireEvent.keyDown(slider, { key: "ArrowLeft" });
    expect(onSeek).toHaveBeenLastCalledWith(45, 0.45);

    fireEvent.keyDown(slider, { key: "ArrowRight", shiftKey: true });
    expect(parentKeyDown).not.toHaveBeenCalled();
  });

  it("supports pointer drag scrubbing without duplicating seek on release click", () => {
    const onSeek = vi.fn();
    render(
      <WaveformCanvas
        peaks={samplePeaks}
        status="ready"
        progress={0}
        durationSecs={200}
        active
        ariaLabel="Drag waveform"
        onSeek={onSeek}
      />
    );

    const slider = screen.getByRole("slider", { name: "Drag waveform" });
    vi.spyOn(slider, "getBoundingClientRect").mockReturnValue({
      left: 0,
      top: 0,
      right: 400,
      bottom: 48,
      width: 400,
      height: 48,
      x: 0,
      y: 0,
      toJSON: () => ({}),
    });

    fireEvent.pointerDown(slider, { button: 0, clientX: 100 });
    fireEvent.pointerMove(slider, { clientX: 200 });
    fireEvent.pointerUp(slider, { clientX: 200 });
    fireEvent.click(slider, { clientX: 200 });

    expect(onSeek).toHaveBeenCalledTimes(2);
    expect(onSeek).toHaveBeenNthCalledWith(1, 50, 0.25);
    expect(onSeek).toHaveBeenNthCalledWith(2, 100, 0.5);
  });
});
