import { useEffect, useState, type FormEvent } from "react";
import { Loader2 } from "lucide-react";
import { getAdapters, type SoulseekAccountStatus } from "../../adapters";
import { EngineStatusDetails } from "../../components/EngineStatusView";
import { errorText } from "../../components/ExternalSourceAccounts";
import { useEngineStore } from "../../stores/engineStore";
import {
  HELP_TEXT_CLASS,
  PRIMARY_BUTTON_CLASS,
  SECONDARY_BUTTON_CLASS,
  StepError,
  StepFrame,
} from "./StepFrame";

const INPUT_CLASS =
  "w-full rounded-lg border border-white/[0.08] bg-[#0C0C0E] px-3 py-2 font-mono text-xs text-[#F4F4F7] placeholder:text-[#66667A] focus:border-[#FF5500]/50 focus:outline-none";

/**
 * Step 1. Saves the account through the command the Settings form uses, then turns the built-in
 * engine on. Continue needs a saved password and does not wait for the login.
 */
export function SoulseekAccountStep({ onContinue }: { onContinue: () => void }) {
  const { desktopShell } = getAdapters();
  const engineStatus = useEngineStore((s) => s.status);
  const builtInEngine = useEngineStore((s) => s.builtInEngine);
  const setSoulseekCredentials = useEngineStore((s) => s.setSoulseekCredentials);
  const setBuiltInEngine = useEngineStore((s) => s.setBuiltInEngine);

  const [account, setAccount] = useState<SoulseekAccountStatus | null>(null);
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    desktopShell.getSoulseekAccountStatus().then(
      (saved) => {
        if (cancelled) return;
        setAccount(saved);
        setUsername((typed) => typed || (saved.username ?? ""));
      },
      (err) => {
        if (!cancelled) setError(errorText(err, "Could not read the Soulseek account"));
      }
    );
    return () => {
      cancelled = true;
    };
  }, [desktopShell]);

  const save = async (e: FormEvent) => {
    e.preventDefault();
    if (saving) return;
    const name = username.trim();
    if (!name || !password.trim()) {
      setError("Enter a Soulseek username and password.");
      return;
    }
    const submitted = password;
    // The page keeps no password after a submit, whether the save works or not.
    setPassword("");
    setSaving(true);
    setError(null);
    try {
      const status = await setSoulseekCredentials(name, submitted);
      setAccount({ username: name, passwordConfigured: true });
      if (!status.builtInEngine) {
        await setBuiltInEngine(true);
      }
    } catch (err) {
      setError(errorText(err, "Could not save the Soulseek account", [submitted]));
    } finally {
      setSaving(false);
    }
  };

  return (
    <StepFrame
      title="Soulseek account"
      intro={
        <>
          <p>
            SoulSync finds and downloads music on the Soulseek network. Log in with your Soulseek
            account, or pick a new username and password: Soulseek registers a new username the
            first time it logs in.
          </p>
          <p>
            Soulseek runs on sharing. SoulSync shares your library folder, so others can download
            from you as you download from them. Search for a few tracks at a time, not in bursts.
            Many searches at once load the network and can get your account banned.
          </p>
        </>
      }
      footer={
        <button
          type="button"
          disabled={!account?.passwordConfigured}
          onClick={onContinue}
          className={PRIMARY_BUTTON_CLASS}
        >
          Continue
        </button>
      }
    >
      <form onSubmit={save} className="space-y-4">
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
          <div>
            <label
              htmlFor="onboarding-soulseek-username"
              className="mb-1.5 block text-xs font-medium text-[#A1A1B2]"
            >
              Soulseek username
            </label>
            <input
              id="onboarding-soulseek-username"
              type="text"
              autoComplete="username"
              value={username}
              onChange={(e) => setUsername(e.target.value)}
              className={INPUT_CLASS}
            />
          </div>
          <div>
            <label
              htmlFor="onboarding-soulseek-password"
              className="mb-1.5 block text-xs font-medium text-[#A1A1B2]"
            >
              Soulseek password
            </label>
            <input
              id="onboarding-soulseek-password"
              type="password"
              autoComplete="current-password"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
              placeholder={account?.passwordConfigured ? "Saved. Enter a new one to replace it" : ""}
              className={INPUT_CLASS}
            />
          </div>
        </div>
        {error && <StepError>{error}</StepError>}
        <div className="flex flex-wrap items-center justify-between gap-2">
          <p className={HELP_TEXT_CLASS}>
            {builtInEngine
              ? "The built-in engine is on. Saving logs in again with this account."
              : "Saving turns on the built-in engine, which logs in to Soulseek."}{" "}
            The password goes to the app&apos;s private secret store and is never shown again.
          </p>
          <button type="submit" disabled={saving} className={SECONDARY_BUTTON_CLASS}>
            {saving && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
            Save and log in
          </button>
        </div>
      </form>
      {account?.passwordConfigured && builtInEngine && engineStatus && (
        <div className="space-y-2 rounded-lg border border-white/[0.07] bg-[#121216] p-4">
          <EngineStatusDetails status={engineStatus} />
          <p className={HELP_TEXT_CLASS}>You can continue while SoulSync logs in.</p>
        </div>
      )}
    </StepFrame>
  );
}
