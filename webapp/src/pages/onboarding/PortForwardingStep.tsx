import { useEffect, useState } from "react";
import { getAdapters } from "../../adapters";
import { useEngineStore } from "../../stores/engineStore";
import { listenPortDisplay } from "./listenPort";
import { HELP_TEXT_CLASS, PRIMARY_BUTTON_CLASS, StepFrame } from "./StepFrame";

/**
 * Step 4. A note on forwarding the Soulseek listen port, with the port. slskd reports no
 * reachability for that port, so the step shows none. The data folder override is read once, when the step opens.
 */
export function PortForwardingStep({ onContinue }: { onContinue: () => void }) {
  const { desktopShell } = getAdapters();
  const slskd = useEngineStore((s) => s.status?.slskd ?? null);
  const [overrideActive, setOverrideActive] = useState<boolean | null>(null);

  useEffect(() => {
    let cancelled = false;
    desktopShell.getDataFolderOverrideActive().then(
      (active) => {
        if (!cancelled) setOverrideActive(active);
      },
      (err: unknown) => {
        console.warn("onboarding: could not read the data folder override", err);
      }
    );
    return () => {
      cancelled = true;
    };
  }, [desktopShell]);

  const display = listenPortDisplay(slskd, overrideActive);

  return (
    <StepFrame
      title="Port forwarding"
      intro={
        <p>
          Forward the Soulseek listen port on your router and more peers can connect to you.
          SoulSync works without it.
        </p>
      }
      footer={
        <button type="button" onClick={onContinue} className={PRIMARY_BUTTON_CLASS}>
          Continue
        </button>
      }
    >
      <div className="space-y-1 rounded-lg border border-white/[0.08] bg-[#202028] px-3.5 py-3">
        {display.kind === "pending" ? (
          <p className="text-xs text-[#F4F4F7]">
            The port appears once SoulSync is logged in to Soulseek.
          </p>
        ) : (
          <>
            <p className="text-xs font-medium text-[#F4F4F7]">
              Soulseek listen port: {display.port}
            </p>
            {display.kind === "default" && (
              <p className={HELP_TEXT_CLASS}>
                SoulSync listens on this port once it is logged in to Soulseek.
              </p>
            )}
          </>
        )}
      </div>
    </StepFrame>
  );
}
