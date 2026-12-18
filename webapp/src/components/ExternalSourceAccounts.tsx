import { useEffect, useRef, useState, type FormEvent, type ReactNode } from "react";
import { AlertTriangle, Check, KeyRound, Loader2 } from "lucide-react";
import {
  SpotifyRedirectError,
  type DesktopShell,
  type ProviderCredentialsStatus,
} from "../adapters";
import { useToastStore } from "../stores/toastStore";

const SPOTIFY_POLL_INTERVAL_MS = 2000;
/** Matches how long the shell's loopback listener waits for the browser. */
const SPOTIFY_SIGN_IN_TIMEOUT_MS = 5 * 60 * 1000;

const START_AGAIN = "Click Connect Spotify to start again.";

type SignIn =
  | { kind: "idle" }
  | { kind: "starting" }
  | { kind: "waiting"; loopbackListening: boolean; warning: string | null }
  | { kind: "ended"; message: string };

type Section = "anthropic" | "discogs" | "spotify";

/** An error message with every value the user just submitted hidden. */
export function errorText(err: unknown, fallback: string, submitted: string[] = []): string {
  const message = err instanceof Error ? err.message : fallback;
  return submitted.reduce(
    (text, value) => (value ? text.split(value).join("[hidden]") : text),
    message
  );
}

/**
 * Optional provider keys and the Spotify sign-in for the built-in engine.
 *
 * The fields are write-only. The page learns only whether a value is saved, and a saved value is
 * removed only through a Clear button.
 */
export function ExternalSourceAccounts({ desktopShell }: { desktopShell: DesktopShell }) {
  const pushToast = useToastStore((s) => s.push);

  const [status, setStatus] = useState<ProviderCredentialsStatus | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [errors, setErrors] = useState<Partial<Record<Section, string>>>({});
  const [busy, setBusy] = useState(false);
  const [anthropicKey, setAnthropicKey] = useState("");
  const [discogsToken, setDiscogsToken] = useState("");
  const [clientId, setClientId] = useState("");
  const [clientSecret, setClientSecret] = useState("");
  const [redirectUrl, setRedirectUrl] = useState("");
  const [signIn, setSignIn] = useState<SignIn>({ kind: "idle" });

  // Counts writes, so that a status read that started before a write cannot replace its result.
  const revisionRef = useRef(0);
  // Counts sign-ins, so that an answer for an earlier sign-in is ignored.
  const attemptRef = useRef(0);
  const initialLoadRef = useRef<Promise<ProviderCredentialsStatus> | null>(null);

  const applyWrite = (next: ProviderCredentialsStatus) => {
    revisionRef.current += 1;
    setStatus(next);
    setLoadError(null);
  };

  const setSectionError = (section: Section, message: string | undefined) => {
    setErrors((prev) => ({ ...prev, [section]: message }));
  };

  useEffect(() => {
    let cancelled = false;
    // Reused when StrictMode runs this effect twice, so opening the page reads the status once.
    initialLoadRef.current ??= desktopShell.getProviderCredentialsStatus();
    const revision = revisionRef.current;
    initialLoadRef.current.then(
      (next) => {
        if (!cancelled && revision === revisionRef.current) setStatus(next);
      },
      (err) => {
        if (!cancelled) setLoadError(errorText(err, "Could not read which keys are saved"));
      }
    );
    return () => {
      cancelled = true;
    };
  }, [desktopShell]);

  // The loopback listener reports nothing to the page, so the page reads the status until the
  // account shows as connected or the listener's time is up.
  useEffect(() => {
    if (signIn.kind !== "waiting" || !signIn.loopbackListening) return;
    let cancelled = false;
    let pollTimer: number | undefined;

    const poll = async () => {
      const revision = revisionRef.current;
      try {
        const next = await desktopShell.getProviderCredentialsStatus();
        if (cancelled) return;
        if (revision === revisionRef.current) {
          setStatus(next);
          if (next.spotifyConnected) {
            setErrors((prev) => ({ ...prev, spotify: undefined }));
            setSignIn({ kind: "idle" });
            pushToast("Spotify connected", "success");
            return;
          }
        }
      } catch {
        // One failed read is not the end of the sign-in. The next poll reads again.
      }
      if (!cancelled) pollTimer = window.setTimeout(poll, SPOTIFY_POLL_INTERVAL_MS);
    };

    pollTimer = window.setTimeout(poll, SPOTIFY_POLL_INTERVAL_MS);
    const deadline = window.setTimeout(() => {
      setSignIn({
        kind: "ended",
        message: `Spotify sign-in timed out after 5 minutes. ${START_AGAIN}`,
      });
    }, SPOTIFY_SIGN_IN_TIMEOUT_MS);

    return () => {
      cancelled = true;
      window.clearTimeout(pollTimer);
      window.clearTimeout(deadline);
    };
  }, [desktopShell, pushToast, signIn]);

  const write = async (
    section: Section,
    submitted: string[],
    command: () => Promise<ProviderCredentialsStatus>,
    done: () => void,
    message: string
  ) => {
    setBusy(true);
    setSectionError(section, undefined);
    try {
      applyWrite(await command());
      done();
      pushToast(message, "success");
    } catch (err) {
      setSectionError(section, errorText(err, "Could not update the saved value", submitted));
    } finally {
      setBusy(false);
    }
  };

  const saveAnthropicKey = (e: FormEvent) => {
    e.preventDefault();
    const value = anthropicKey.trim();
    if (!value || busy) return;
    void write(
      "anthropic",
      [value],
      () => desktopShell.setAnthropicApiKey(value),
      () => setAnthropicKey(""),
      "Anthropic API key saved"
    );
  };

  const saveDiscogsToken = (e: FormEvent) => {
    e.preventDefault();
    const value = discogsToken.trim();
    if (!value || busy) return;
    void write(
      "discogs",
      [value],
      () => desktopShell.setDiscogsToken(value),
      () => setDiscogsToken(""),
      "Discogs token saved"
    );
  };

  const saveSpotifyCredentials = (e: FormEvent) => {
    e.preventDefault();
    const id = clientId.trim();
    const secret = clientSecret.trim();
    if (!id || !secret || busy) return;
    void write(
      "spotify",
      [id, secret],
      () => desktopShell.setSpotifyAppCredentials(id, secret),
      () => {
        setClientId("");
        setClientSecret("");
      },
      "Spotify app credentials saved"
    );
  };

  const connectSpotify = async () => {
    const attempt = ++attemptRef.current;
    setSectionError("spotify", undefined);
    setRedirectUrl("");
    setSignIn({ kind: "starting" });
    try {
      const started = await desktopShell.startSpotifyAuth();
      if (attempt !== attemptRef.current) return;
      setSignIn({
        kind: "waiting",
        loopbackListening: started.loopbackListening,
        warning: started.loopbackWarning,
      });
    } catch (err) {
      if (attempt !== attemptRef.current) return;
      setSignIn({ kind: "idle" });
      setSectionError("spotify", errorText(err, "Could not start the Spotify sign-in"));
    }
  };

  const cancelSignIn = async () => {
    attemptRef.current += 1;
    setSignIn({ kind: "idle" });
    setRedirectUrl("");
    setSectionError("spotify", undefined);
    setBusy(true);
    try {
      // Closes the waiting sign-in only. The saved credentials and account stay.
      await desktopShell.cancelSpotifyAuth();
      setSignIn({ kind: "ended", message: `Spotify sign-in cancelled. ${START_AGAIN}` });
    } catch (err) {
      setSectionError("spotify", errorText(err, "Could not cancel the Spotify sign-in"));
    } finally {
      setBusy(false);
    }
  };

  const finishSignIn = async (e: FormEvent) => {
    e.preventDefault();
    const url = redirectUrl.trim();
    if (!url || busy) return;
    const attempt = attemptRef.current;
    setBusy(true);
    setSectionError("spotify", undefined);
    // The address holds a single-use code, so the field is emptied whatever happens.
    setRedirectUrl("");
    try {
      applyWrite(await desktopShell.completeSpotifyAuthUrl(url));
      setSignIn({ kind: "idle" });
      pushToast("Spotify connected", "success");
    } catch (err) {
      if (attempt !== attemptRef.current) return;
      const message = errorText(err, "Could not finish the Spotify sign-in", [url]);
      const code = err instanceof SpotifyRedirectError ? err.code : null;
      if (code === "no_pending_authorization") {
        // The browser may have finished this sign-in first.
        const latest = await desktopShell.getProviderCredentialsStatus().catch(() => null);
        if (attempt !== attemptRef.current) return;
        if (latest) applyWrite(latest);
        setSignIn(
          latest?.spotifyConnected
            ? { kind: "idle" }
            : { kind: "ended", message: `That Spotify sign-in is no longer active. ${START_AGAIN}` }
        );
      } else if (code === "authorization_denied") {
        setSignIn({
          kind: "ended",
          message: `Spotify did not give SoulSync access. ${START_AGAIN}`,
        });
      } else if (code === "state_mismatch") {
        setSectionError(
          "spotify",
          "That address is from an earlier sign-in. Paste the address from the newest browser tab, or click Connect Spotify to start again."
        );
      } else {
        setSectionError(
          "spotify",
          `${message}. Paste the address again, or click Connect Spotify to start again.`
        );
      }
    } finally {
      setBusy(false);
    }
  };

  const disconnectSpotify = () => {
    attemptRef.current += 1;
    setSignIn({ kind: "idle" });
    void write(
      "spotify",
      [],
      () => desktopShell.disconnectSpotify(),
      () => {},
      "Spotify disconnected"
    );
  };

  const appSaved = Boolean(
    status?.spotifyClientIdConfigured && status.spotifyClientSecretConfigured
  );
  const connected = Boolean(status?.spotifyConnected);

  return (
    <section
      aria-label="External source accounts"
      className="rounded-lg border border-white/[0.07] bg-[#121216] p-4 space-y-4"
    >
      <div className="flex items-center gap-2">
        <KeyRound className="h-4 w-4 text-[#2DD4BF]" />
        <div>
          <h3 className="text-xs font-semibold text-[#F4F4F7]">External source accounts</h3>
          <p className="mt-0.5 text-[11px] text-[#66667A]">
            Optional keys for the built-in engine. Stored in the app&apos;s private secret store and
            never displayed after saving.
          </p>
        </div>
      </div>

      {loadError && <ErrorNote>{loadError}</ErrorNote>}

      <form onSubmit={saveAnthropicKey} className="space-y-1.5">
        <FieldHeading
          htmlFor="anthropic-api-key"
          label="Anthropic API key"
          badge={
            status && (
              <Badge on={status.anthropicConfigured}>
                {status.anthropicConfigured ? "Configured" : "Not set, using heuristic fallback"}
              </Badge>
            )
          }
        />
        <div className="flex gap-2">
          <SecretInput id="anthropic-api-key" value={anthropicKey} onChange={setAnthropicKey} />
          <SaveButton name="Save Anthropic API key" disabled={busy || !anthropicKey.trim()} />
          <ClearButton
            name="Clear Anthropic API key"
            disabled={busy || !status?.anthropicConfigured}
            onClick={() =>
              void write(
                "anthropic",
                [],
                () => desktopShell.setAnthropicApiKey(null),
                () => setAnthropicKey(""),
                "Anthropic API key cleared"
              )
            }
          />
        </div>
        {errors.anthropic && <ErrorNote>{errors.anthropic}</ErrorNote>}
      </form>

      <form onSubmit={saveDiscogsToken} className="space-y-1.5">
        <FieldHeading
          htmlFor="discogs-token"
          label="Discogs personal access token"
          badge={
            status && (
              <Badge on={status.discogsConfigured}>
                {status.discogsConfigured ? "Configured" : "Not set"}
              </Badge>
            )
          }
        />
        <div className="flex gap-2">
          <SecretInput id="discogs-token" value={discogsToken} onChange={setDiscogsToken} />
          <SaveButton name="Save Discogs token" disabled={busy || !discogsToken.trim()} />
          <ClearButton
            name="Clear Discogs token"
            disabled={busy || !status?.discogsConfigured}
            onClick={() =>
              void write(
                "discogs",
                [],
                () => desktopShell.setDiscogsToken(null),
                () => setDiscogsToken(""),
                "Discogs token cleared"
              )
            }
          />
        </div>
        {errors.discogs && <ErrorNote>{errors.discogs}</ErrorNote>}
      </form>

      <div className="space-y-3 border-t border-white/[0.07] pt-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <h4 className="text-xs font-semibold text-[#F4F4F7]">Spotify</h4>
          {status && (
            <div className="flex flex-wrap gap-1.5">
              <Badge on={status.spotifyClientIdConfigured}>
                {`Client ID: ${status.spotifyClientIdConfigured ? "Configured" : "Not set"}`}
              </Badge>
              <Badge on={status.spotifyClientSecretConfigured}>
                {`Client Secret: ${status.spotifyClientSecretConfigured ? "Configured" : "Not set"}`}
              </Badge>
              <Badge on={status.spotifyConnected}>
                {`Account: ${status.spotifyConnected ? "Connected" : "Not connected"}`}
              </Badge>
            </div>
          )}
        </div>
        <p className="text-[11px] text-[#66667A]">
          Spotify Development Mode supports playlists you own or collaborate on, not other
          users&apos; public playlists or Spotify editorial playlists. Add{" "}
          <code className="font-mono">http://127.0.0.1:8888/callback</code> as a redirect URI in
          your Spotify app.
        </p>

        <form onSubmit={saveSpotifyCredentials} className="space-y-2">
          <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
            <div className="space-y-1.5">
              <FieldHeading htmlFor="spotify-client-id" label="Spotify Client ID" />
              <SecretInput id="spotify-client-id" value={clientId} onChange={setClientId} />
            </div>
            <div className="space-y-1.5">
              <FieldHeading htmlFor="spotify-client-secret" label="Spotify Client Secret" />
              <SecretInput
                id="spotify-client-secret"
                value={clientSecret}
                onChange={setClientSecret}
              />
            </div>
          </div>
          <div className="flex flex-wrap items-center justify-end gap-2">
            <span className="mr-auto text-[11px] text-[#66667A]">Enter both values to save.</span>
            <SaveButton
              name="Save Spotify app credentials"
              disabled={busy || !clientId.trim() || !clientSecret.trim()}
            />
            <ClearButton
              name="Clear Spotify app credentials"
              disabled={
                busy ||
                !(status?.spotifyClientIdConfigured || status?.spotifyClientSecretConfigured)
              }
              onClick={() =>
                void write(
                  "spotify",
                  [],
                  () => desktopShell.setSpotifyAppCredentials(null, null),
                  () => {
                    setClientId("");
                    setClientSecret("");
                  },
                  "Spotify app credentials cleared"
                )
              }
            />
          </div>
        </form>

        <div className="flex flex-wrap items-center gap-2">
          {connected ? (
            <button
              type="button"
              disabled={busy}
              onClick={disconnectSpotify}
              className="rounded-lg border border-[#F43F5E]/25 bg-[#F43F5E]/10 px-3 py-2 text-xs font-medium text-[#FB7185] hover:bg-[#F43F5E]/20 disabled:opacity-50"
            >
              Disconnect Spotify
            </button>
          ) : (
            <button
              type="button"
              disabled={busy || !appSaved || signIn.kind === "starting"}
              onClick={() => void connectSpotify()}
              className="inline-flex items-center gap-1.5 rounded-lg bg-[#FF5500] px-3.5 py-2 text-xs font-semibold text-white hover:bg-[#FF6B1A] disabled:opacity-50"
            >
              {signIn.kind === "starting" && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
              Connect Spotify
            </button>
          )}
          {status && !appSaved && !connected && (
            <span className="text-[11px] text-[#66667A]">
              Save the Client ID and Client Secret before you connect.
            </span>
          )}
        </div>

        {!connected && signIn.kind === "waiting" && (
          <form
            onSubmit={(e) => void finishSignIn(e)}
            className="space-y-2 rounded-lg border border-[#2DD4BF]/25 bg-[#2DD4BF]/5 p-3"
          >
            <p role="status" className="flex items-center gap-2 text-xs text-[#F4F4F7]">
              <Loader2 className="h-3.5 w-3.5 flex-shrink-0 animate-spin text-[#2DD4BF]" />
              Waiting for Spotify. Sign in using the browser window SoulSync opened.
            </p>
            {signIn.warning && <p className="text-[11px] text-[#F59E0B]">{signIn.warning}</p>}
            <p className="text-[11px] text-[#A1A1B2]">
              If the browser does not come back to SoulSync, copy the whole address of the page it
              stopped on and paste it here. Connect Spotify cancels this sign-in and starts a new
              one.
            </p>
            <FieldHeading htmlFor="spotify-redirect-url" label="Spotify redirect URL" />
            <div className="flex gap-2">
              <input
                id="spotify-redirect-url"
                type="text"
                autoComplete="off"
                spellCheck={false}
                value={redirectUrl}
                onChange={(e) => setRedirectUrl(e.target.value)}
                placeholder="http://127.0.0.1:8888/callback?code=..."
                className={INPUT_CLASS}
              />
              <button
                type="submit"
                aria-label="Finish Spotify sign-in"
                disabled={busy || !redirectUrl.trim()}
                className={SECONDARY_BUTTON_CLASS}
              >
                Finish
              </button>
              <button
                type="button"
                aria-label="Cancel Spotify sign-in"
                disabled={busy}
                onClick={() => void cancelSignIn()}
                className={SECONDARY_BUTTON_CLASS}
              >
                Cancel
              </button>
            </div>
          </form>
        )}
        {!connected && signIn.kind === "ended" && (
          <p role="status" className="text-xs text-[#F59E0B]">
            {signIn.message}
          </p>
        )}
        {errors.spotify && <ErrorNote>{errors.spotify}</ErrorNote>}
      </div>
    </section>
  );
}

const INPUT_CLASS =
  "w-full min-w-0 flex-1 rounded-lg border border-white/[0.08] bg-[#0C0C0E] px-3 py-2 font-mono text-xs text-[#F4F4F7] placeholder:text-[#66667A] focus:border-[#FF5500]/50 focus:outline-none";

const SECONDARY_BUTTON_CLASS =
  "rounded-lg border border-white/[0.08] bg-[#202028] px-3 py-2 text-xs font-medium text-[#A1A1B2] hover:text-[#F4F4F7] disabled:opacity-40";

function FieldHeading({
  htmlFor,
  label,
  badge,
}: {
  htmlFor: string;
  label: string;
  badge?: ReactNode;
}) {
  return (
    <div className="flex flex-wrap items-center justify-between gap-2">
      <label htmlFor={htmlFor} className="block text-xs font-medium text-[#A1A1B2]">
        {label}
      </label>
      {badge}
    </div>
  );
}

function SecretInput({
  id,
  value,
  onChange,
}: {
  id: string;
  value: string;
  onChange: (value: string) => void;
}) {
  return (
    <input
      id={id}
      type="password"
      autoComplete="off"
      spellCheck={false}
      value={value}
      onChange={(e) => onChange(e.target.value)}
      placeholder="Paste a new value"
      className={INPUT_CLASS}
    />
  );
}

function SaveButton({ name, disabled }: { name: string; disabled: boolean }) {
  return (
    <button type="submit" aria-label={name} disabled={disabled} className={SECONDARY_BUTTON_CLASS}>
      Save
    </button>
  );
}

function ClearButton({
  name,
  disabled,
  onClick,
}: {
  name: string;
  disabled: boolean;
  onClick: () => void;
}) {
  return (
    <button
      type="button"
      aria-label={name}
      disabled={disabled}
      onClick={onClick}
      className={SECONDARY_BUTTON_CLASS}
    >
      Clear
    </button>
  );
}

function Badge({ on, children }: { on: boolean; children: ReactNode }) {
  return (
    <span
      className={`inline-flex items-center gap-1.5 rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold ring-1 ring-inset ${
        on
          ? "bg-[#2DD4BF]/12 text-[#2DD4BF] ring-[#2DD4BF]/30"
          : "bg-[#202028] text-[#A1A1B2] ring-white/[0.1]"
      }`}
    >
      {on && <Check className="h-3 w-3" />}
      {children}
    </span>
  );
}

function ErrorNote({ children }: { children: ReactNode }) {
  return (
    <div
      role="alert"
      className="flex items-start gap-2 rounded-lg border border-[#F43F5E]/30 bg-[#F43F5E]/10 px-3 py-2 text-xs text-[#FB7185]"
    >
      <AlertTriangle className="mt-0.5 h-4 w-4 flex-shrink-0" />
      <span className="leading-relaxed">{children}</span>
    </div>
  );
}
