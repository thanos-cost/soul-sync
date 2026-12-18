import { Cpu, Disc3, Loader2, Settings } from "lucide-react";
import { Link } from "react-router-dom";
import { useEngineEvents } from "../hooks/useEngineEvents";
import { useEngineStore } from "../stores/engineStore";
import { EngineStatusDetails } from "./EngineStatusView";

/**
 * Shown in place of a sync page's data while the built-in engine is not serving it. It reports
 * the engine's own status, so a refused or failed start explains itself here.
 */
export function OfflineBanner() {
  useEngineEvents();
  const engineStatus = useEngineStore((s) => s.status);
  const builtInEngine = useEngineStore((s) => s.builtInEngine);
  const engineError = useEngineStore((s) => s.error);
  const waitingForEngineStatus = engineStatus === null && engineError === null;

  if (waitingForEngineStatus) {
    return (
      <div className="rounded-xl border border-white/[0.08] bg-[#18181E] p-5 shadow-lg">
        <div className="flex items-center gap-2.5 text-xs text-[#A1A1B2]">
          <Loader2 className="h-4 w-4 animate-spin text-[#FF5500]" />
          <span>Checking engine status...</span>
        </div>
      </div>
    );
  }

  return (
    <div
      aria-label="Built-in engine status banner"
      className="rounded-xl border border-[#FF5500]/25 bg-[#18181E] p-5 shadow-lg space-y-4"
    >
      <div className="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
        <div className="flex items-start gap-3.5">
          <div className="flex h-10 w-10 flex-shrink-0 items-center justify-center rounded-lg bg-[#FF5500]/12 text-[#FF5500] ring-1 ring-inset ring-[#FF5500]/25">
            <Cpu className="h-5 w-5" />
          </div>
          <div>
            <h3 className="text-sm font-semibold text-[#F4F4F7]">
              {builtInEngine ? "Built-in engine active" : "Built-in engine is off"}
            </h3>
            <p className="mt-1 max-w-xl text-xs leading-relaxed text-[#A1A1B2]">
              {builtInEngine
                ? "The built-in engine is not serving this page yet. Its status is below. You can keep listening to your local library."
                : "Turn on the built-in engine in Settings to sync sources and downloads. You can keep listening to your local library."}
            </p>
          </div>
        </div>

        <div className="flex flex-wrap items-center gap-2.5 flex-shrink-0">
          <Link
            to="/listen"
            className="inline-flex items-center gap-1.5 rounded-lg border border-white/[0.08] bg-[#202028] px-3.5 py-2 text-xs font-medium text-[#F4F4F7] transition-colors hover:bg-[#282834]"
          >
            <Disc3 className="h-3.5 w-3.5 text-[#FF5500]" />
            Open Listen
          </Link>
          <Link
            to="/settings"
            className="inline-flex items-center gap-1.5 rounded-lg bg-[#FF5500] px-3.5 py-2 text-xs font-semibold text-white transition-colors hover:bg-[#FF6B1A]"
          >
            <Settings className="h-3.5 w-3.5" />
            Open Settings
          </Link>
        </div>
      </div>

      <div className="rounded-lg border border-white/[0.07] bg-[#121216] p-3.5">
        {engineStatus ? (
          <EngineStatusDetails status={engineStatus} />
        ) : (
          <p className="text-xs text-[#A1A1B2]">{engineError}</p>
        )}
      </div>
    </div>
  );
}
