import { StrictMode, type ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";
import { act, renderHook } from "@testing-library/react";
import { MemoryRouter, useNavigate } from "react-router-dom";
import { useWindowRouteReport } from "./useWindowRouteReport";

function renderReporter(report: ((route: string) => Promise<void>) | null, strict = false) {
  const wrapper = ({ children }: { children: ReactNode }) => {
    const routed = <MemoryRouter initialEntries={["/listen"]}>{children}</MemoryRouter>;
    return strict ? <StrictMode>{routed}</StrictMode> : routed;
  };
  return renderHook(
    () => {
      useWindowRouteReport({ report });
      return useNavigate();
    },
    { wrapper }
  );
}

describe("useWindowRouteReport", () => {
  it("reports the route the page starts on and each navigation once", () => {
    const report = vi.fn(async () => {});
    const { result } = renderReporter(report);

    act(() => result.current("/listen/3370512bd26f0be2"));
    act(() => result.current("/settings"));

    expect(report.mock.calls).toEqual([["/listen"], ["/listen/3370512bd26f0be2"], ["/settings"]]);
  });

  it("does not report a navigation to the route it already reported", () => {
    const report = vi.fn(async () => {});
    const { result } = renderReporter(report);

    act(() => result.current("/listen"));
    act(() => result.current("/listen?tab=tracks"));

    expect(report.mock.calls).toEqual([["/listen"]]);
  });

  it("reports each navigation once under StrictMode's double effects", () => {
    const report = vi.fn(async () => {});
    const { result } = renderReporter(report, true);

    act(() => result.current("/downloads"));

    expect(report.mock.calls).toEqual([["/listen"], ["/downloads"]]);
  });

  it("keeps working after a report fails", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const report = vi.fn(async (route: string) => {
      if (route === "/listen") throw new Error("IPC down");
    });
    const { result } = renderReporter(report);
    await act(async () => {});

    act(() => result.current("/activity"));

    expect(report.mock.calls).toEqual([["/listen"], ["/activity"]]);
    expect(warn).toHaveBeenCalledTimes(1);
    warn.mockRestore();
  });

  it("reports nothing outside the desktop app", () => {
    const { result } = renderReporter(null);
    expect(() => act(() => result.current("/sources"))).not.toThrow();
  });
});
