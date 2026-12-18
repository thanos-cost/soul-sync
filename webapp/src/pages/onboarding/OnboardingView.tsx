import { useEffect, useState } from "react";
import { Loader2 } from "lucide-react";
import { getAdapters } from "../../adapters";
import { ToastStack } from "../../components/ToastStack";
import { useEngineEvents } from "../../hooks/useEngineEvents";
import { LibraryFoldersStep } from "./LibraryFoldersStep";
import { OptionalKeysStep } from "./OptionalKeysStep";
import { PortForwardingStep } from "./PortForwardingStep";
import { SoulseekAccountStep } from "./SoulseekAccountStep";
import { PRIMARY_BUTTON_CLASS, StepError, StepFrame } from "./StepFrame";

/** The steps in order. A new step goes before `finish`, which records completion. */
const STEPS = ["soulseek", "library", "keys", "port-forwarding", "finish"] as const;
type StepId = (typeof STEPS)[number];

/**
 * First-run setup in place of the app shell. Each step saves through the commands Settings
 * uses; `onFinished` runs once completion is recorded.
 */
export function OnboardingView({ onFinished }: { onFinished: () => void }) {
  useEngineEvents();
  const [stepIndex, setStepIndex] = useState(0);
  const step: StepId = STEPS[stepIndex];

  useEffect(() => {
    console.info(`onboarding: step ${stepIndex + 1} of ${STEPS.length}, ${step}`);
  }, [step, stepIndex]);

  const next = () => setStepIndex((index) => Math.min(index + 1, STEPS.length - 1));

  return (
    <div className="h-screen w-screen overflow-y-auto bg-[#0C0C0E] text-[#F4F4F7]">
      <div className="mx-auto max-w-2xl space-y-6 px-6 py-10">
        <div>
          <p className="text-[11px] font-medium tracking-[0.14em] text-[#FF5500] uppercase">
            Set up SoulSync · Step {stepIndex + 1} of {STEPS.length}
          </p>
          <h1 className="mt-1 text-2xl font-bold tracking-tight">Welcome to SoulSync</h1>
        </div>
        <StepView step={step} onContinue={next} onFinished={onFinished} />
      </div>
      <ToastStack />
    </div>
  );
}

function StepView({
  step,
  onContinue,
  onFinished,
}: {
  step: StepId;
  onContinue: () => void;
  onFinished: () => void;
}) {
  switch (step) {
    case "soulseek":
      return <SoulseekAccountStep onContinue={onContinue} />;
    case "library":
      return <LibraryFoldersStep onContinue={onContinue} />;
    case "keys":
      return <OptionalKeysStep onContinue={onContinue} />;
    case "port-forwarding":
      return <PortForwardingStep onContinue={onContinue} />;
    case "finish":
      return <FinishStep onFinished={onFinished} />;
  }
}

function FinishStep({ onFinished }: { onFinished: () => void }) {
  const { desktopShell } = getAdapters();
  const [finishing, setFinishing] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const finish = async () => {
    if (finishing) return;
    setFinishing(true);
    setError(null);
    try {
      await desktopShell.completeOnboarding();
      onFinished();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Could not record that setup finished");
      setFinishing(false);
    }
  };

  return (
    <StepFrame
      title="SoulSync is set up"
      intro={<p>Every choice here can be changed later in Settings.</p>}
      footer={
        <button
          type="button"
          disabled={finishing}
          onClick={() => void finish()}
          className={PRIMARY_BUTTON_CLASS}
        >
          {finishing && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
          Finish
        </button>
      }
    >
      {error && <StepError>{error}</StepError>}
    </StepFrame>
  );
}
