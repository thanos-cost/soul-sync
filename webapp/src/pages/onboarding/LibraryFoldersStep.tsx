import { useCallback, useEffect, useState } from "react";
import { FolderOpen, X } from "lucide-react";
import { getAdapters, type LibraryRootConfig } from "../../adapters";
import { errorText } from "../../components/ExternalSourceAccounts";
import { useEngineStore } from "../../stores/engineStore";
import {
  HELP_TEXT_CLASS,
  PRIMARY_BUTTON_CLASS,
  SECONDARY_BUTTON_CLASS,
  StepError,
  StepFrame,
} from "./StepFrame";

const PATH_CLASS =
  "flex-1 rounded-lg border border-white/[0.08] bg-[#0C0C0E] px-3 py-2 font-mono text-xs text-[#F4F4F7] placeholder:text-[#66667A]";
const CHOOSE_CLASS =
  "inline-flex items-center gap-1.5 rounded-lg border border-[#2DD4BF]/30 bg-[#2DD4BF]/12 px-3.5 py-2 text-xs font-semibold text-[#2DD4BF] hover:bg-[#2DD4BF]/20 disabled:opacity-50 whitespace-nowrap";

type Folder = "library" | "share" | "downloads";

/**
 * Step 2. The dest root (required), the share root and the downloads folder, saved through the
 * commands Settings uses: `set_library_root`, `set_share_root` and `update_sync_settings`.
 */
export function LibraryFoldersStep({ onContinue }: { onContinue: () => void }) {
  const { desktopShell, syncApi } = getAdapters();
  const builtInEngine = useEngineStore((s) => s.builtInEngine);

  const [roots, setRoots] = useState<LibraryRootConfig | null>(null);
  const [downloadsFolder, setDownloadsFolder] = useState<string | null>(null);
  const [downloadsNote, setDownloadsNote] = useState<string | null>(null);
  const [busy, setBusy] = useState<Folder | null>(null);
  const [error, setError] = useState<string | null>(null);

  const loadRoots = useCallback(async () => {
    setRoots(await desktopShell.getLibraryRootConfig());
  }, [desktopShell]);

  useEffect(() => {
    loadRoots().catch((err) => setError(errorText(err, "Could not read the library folders")));
  }, [loadRoots]);

  useEffect(() => {
    if (!builtInEngine) return;
    let cancelled = false;
    syncApi.getSettings().then(
      (settings) => {
        if (!cancelled) setDownloadsFolder(settings.staging_dir);
      },
      (err) => {
        if (!cancelled) setError(errorText(err, "Could not read the downloads folder"));
      }
    );
    return () => {
      cancelled = true;
    };
  }, [builtInEngine, syncApi]);

  const run = async (folder: Folder, action: () => Promise<void>) => {
    if (busy) return;
    setBusy(folder);
    setError(null);
    try {
      await action();
    } catch (err) {
      setError(errorText(err, "Could not save the folder"));
    } finally {
      setBusy(null);
    }
  };

  /** Ask for a folder, then save it with `apply`. A cancelled picker saves nothing. */
  const choose = (folder: Folder, apply: (path: string) => Promise<void>) =>
    run(folder, async () => {
      const picked = await desktopShell.pickFolder();
      if (picked) await apply(picked);
    });

  const saveLibraryFolder = async (path: string) => {
    await desktopShell.setLibraryRoot(path);
    await loadRoots();
  };

  const saveShareFolder = async (path: string | null) => {
    await desktopShell.setShareRoot(path);
    await loadRoots();
  };

  const saveDownloadsFolder = async (path: string) => {
    // The engine refuses a library folder change here, so send back the folders it holds now.
    const current = await syncApi.getSettings();
    const res = await syncApi.updateSettings({
      scheduled_time: current.scheduled_time,
      staging_dir: path,
      final_dir: current.final_dir,
      share_dir: current.share_dir,
    });
    setDownloadsFolder(res.settings?.staging_dir ?? path);
    setDownloadsNote(res.message ?? null);
  };

  return (
    <StepFrame
      title="Library folders"
      intro={<p>Choose where your music goes. You can change each folder later in Settings.</p>}
      footer={
        <button
          type="button"
          disabled={!roots?.destRoot}
          onClick={onContinue}
          className={PRIMARY_BUTTON_CLASS}
        >
          Continue
        </button>
      }
    >
      <div className="space-y-4">
        <FolderRow
          id="onboarding-library-folder"
          label="Library folder"
          value={roots?.destRoot ?? null}
          help="SoulSync delivers finished tracks into this folder."
          chooseName="Choose library folder"
          busy={busy !== null}
          onChoose={() => void choose("library", saveLibraryFolder)}
        />
        <FolderRow
          id="onboarding-share-folder"
          label="Share folder"
          value={roots?.shareRoot ?? null}
          help="Optional. SoulSync always shares the library folder. Choose a share folder to share and browse a second folder as well."
          chooseName="Choose share folder"
          busy={busy !== null}
          onChoose={() => void choose("share", saveShareFolder)}
          onClear={
            roots?.shareRoot ? () => void run("share", () => saveShareFolder(null)) : undefined
          }
        />
        {builtInEngine ? (
          <FolderRow
            id="onboarding-downloads-folder"
            label="Downloads folder"
            value={downloadsFolder}
            help="Optional. SoulSync downloads into this folder, then moves finished tracks into the library folder."
            chooseName="Choose downloads folder"
            busy={busy !== null}
            onChoose={() => void choose("downloads", saveDownloadsFolder)}
          />
        ) : (
          <p className={HELP_TEXT_CLASS}>
            The downloads folder can be chosen once the built-in engine is on.
          </p>
        )}
        {downloadsNote && <p className={HELP_TEXT_CLASS}>{downloadsNote}</p>}
        {error && <StepError>{error}</StepError>}
      </div>
    </StepFrame>
  );
}

function FolderRow({
  id,
  label,
  value,
  help,
  chooseName,
  busy,
  onChoose,
  onClear,
}: {
  id: string;
  label: string;
  value: string | null;
  help: string;
  chooseName: string;
  busy: boolean;
  onChoose: () => void;
  onClear?: () => void;
}) {
  return (
    <div>
      <label htmlFor={id} className="mb-1.5 block text-xs font-medium text-[#A1A1B2]">
        {label}
      </label>
      <div className="flex gap-2">
        <input id={id} type="text" readOnly value={value ?? ""} placeholder="Not set" className={PATH_CLASS} />
        <button
          type="button"
          disabled={busy}
          onClick={onChoose}
          aria-label={chooseName}
          className={CHOOSE_CLASS}
        >
          <FolderOpen className="h-3.5 w-3.5" />
          Choose Folder...
        </button>
        {onClear && (
          <button
            type="button"
            disabled={busy}
            onClick={onClear}
            aria-label={`Clear ${label.toLowerCase()}`}
            className={SECONDARY_BUTTON_CLASS}
          >
            <X className="h-3.5 w-3.5" />
            Clear
          </button>
        )}
      </div>
      <p className={`mt-1 ${HELP_TEXT_CLASS}`}>{help}</p>
    </div>
  );
}
