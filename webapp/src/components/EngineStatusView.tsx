import { AlertTriangle, CheckCircle2, Loader2, OctagonAlert, Power } from "lucide-react";
import type { EngineStatus } from "../types/engine";
import { describeEngineStatus, type EngineStatusTone } from "../utils/engineStatus";

const BADGE_CLASSES: Record<EngineStatusTone, string> = {
  neutral: "bg-[#202028] text-[#A1A1B2] ring-white/[0.1]",
  active: "bg-[#60A5FA]/12 text-[#60A5FA] ring-[#60A5FA]/30",
  success: "bg-[#2DD4BF]/12 text-[#2DD4BF] ring-[#2DD4BF]/30",
  warning: "bg-[#F59E0B]/12 text-[#F59E0B] ring-[#F59E0B]/30",
  error: "bg-[#F43F5E]/12 text-[#FB7185] ring-[#F43F5E]/30",
};

export function EngineStatusBadge({ status }: { status: EngineStatus }) {
  const display = describeEngineStatus(status);
  return (
    <span
      className={`inline-flex items-center gap-1.5 rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold ring-1 ring-inset ${BADGE_CLASSES[display.tone]}`}
    >
      {display.busy ? (
        <Loader2 className="h-3 w-3 animate-spin" />
      ) : display.tone === "success" ? (
        <CheckCircle2 className="h-3 w-3" />
      ) : display.tone === "warning" ? (
        <AlertTriangle className="h-3 w-3" />
      ) : display.tone === "error" ? (
        <OctagonAlert className="h-3 w-3" />
      ) : (
        <Power className="h-3 w-3" />
      )}
      {display.badgeLabel}
    </span>
  );
}

export function EngineStatusDetails({ status }: { status: EngineStatus }) {
  const display = describeEngineStatus(status);
  const calloutClass =
    display.tone === "error"
      ? "border-[#F43F5E]/30 bg-[#F43F5E]/10 text-[#FB7185]"
      : "border-[#F59E0B]/30 bg-[#F59E0B]/10 text-[#F59E0B]";

  return (
    <div className="space-y-2.5" role="status" aria-live="polite">
      <div className="flex flex-wrap items-center gap-2">
        <span className="text-[11px] font-medium text-[#A1A1B2]">Engine status</span>
        <EngineStatusBadge status={status} />
        {status.paused && (
          <span className="rounded bg-[#F59E0B]/10 px-2 py-0.5 font-mono text-[11px] font-semibold text-[#F59E0B] ring-1 ring-[#F59E0B]/25">
            Paused
          </span>
        )}
        {display.listenPort !== null && (
          <span className="rounded bg-[#0C0C0E] px-2 py-0.5 font-mono text-[11px] text-[#A1A1B2] ring-1 ring-white/[0.08]">
            Listen port {display.listenPort}
          </span>
        )}
        {display.activeRunStage && (
          <span className="rounded bg-[#60A5FA]/10 px-2 py-0.5 font-mono text-[11px] text-[#60A5FA] ring-1 ring-[#60A5FA]/25">
            Run: {display.activeRunStage}
          </span>
        )}
      </div>

      <p className="text-xs leading-relaxed text-[#A1A1B2]">{display.summary}</p>

      {display.reason && (
        <div
          className={`flex items-start gap-2 rounded-lg border px-3 py-2.5 text-xs ${calloutClass}`}
        >
          {display.tone === "error" ? (
            <OctagonAlert className="mt-0.5 h-4 w-4 flex-shrink-0" />
          ) : (
            <AlertTriangle className="mt-0.5 h-4 w-4 flex-shrink-0" />
          )}
          <div className="space-y-0.5">
            <p className="font-semibold">{display.reason.title}</p>
            <p className="leading-relaxed text-[#F4F4F7]/90">{display.reason.description}</p>
          </div>
        </div>
      )}

      {display.extraErrors.length > 0 && (
        <div className="space-y-2">
          {display.extraErrors.map((err, idx) => (
            <div
              key={`${err.code}-${idx}`}
              className="flex items-start gap-2 rounded-lg border border-[#F59E0B]/30 bg-[#F59E0B]/10 px-3 py-2 text-xs text-[#F59E0B]"
            >
              <AlertTriangle className="mt-0.5 h-4 w-4 flex-shrink-0" />
              <div className="space-y-0.5">
                <p className="font-semibold">{err.title}</p>
                <p className="leading-relaxed text-[#F4F4F7]/90">{err.description}</p>
              </div>
            </div>
          ))}
        </div>
      )}
    </div>
  );
}
