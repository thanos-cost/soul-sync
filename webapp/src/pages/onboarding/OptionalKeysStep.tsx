import { getAdapters } from "../../adapters";
import { ExternalSourceAccounts } from "../../components/ExternalSourceAccounts";
import { useEngineStore } from "../../stores/engineStore";
import { HELP_TEXT_CLASS, PRIMARY_BUTTON_CLASS, SECONDARY_BUTTON_CLASS, StepFrame } from "./StepFrame";

/**
 * Step 3. The key fields Settings shows. Each field saves through its own Save button, so Skip
 * and Continue both move on without saving what is typed.
 */
export function OptionalKeysStep({ onContinue }: { onContinue: () => void }) {
  const { desktopShell } = getAdapters();
  const builtInEngine = useEngineStore((s) => s.builtInEngine);

  return (
    <StepFrame
      title="Optional keys"
      intro={
        <>
          <p>
            An Anthropic key lets SoulSync read track titles that are not in Artist - Title form;
            without one it uses its own rules. A Discogs token and a Spotify app let it read
            Discogs lists and Spotify playlists. Spotify lists only playlists you own or
            collaborate on.
          </p>
          <p>Skip this step to add keys later in Settings.</p>
        </>
      }
      footer={
        <>
          <button type="button" onClick={onContinue} className={SECONDARY_BUTTON_CLASS}>
            Skip
          </button>
          <button type="button" onClick={onContinue} className={PRIMARY_BUTTON_CLASS}>
            Continue
          </button>
        </>
      }
    >
      {builtInEngine ? (
        <ExternalSourceAccounts desktopShell={desktopShell} />
      ) : (
        <p className={HELP_TEXT_CLASS}>
          Keys can be added once the built-in engine is on. Add them later in Settings.
        </p>
      )}
    </StepFrame>
  );
}
