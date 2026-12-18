import {
  useEffect,
  useMemo,
  useRef,
  useState,
  type DragEvent,
  type KeyboardEvent,
} from "react";
import { NavLink, useLocation } from "react-router-dom";
import { ChevronRight, Folder, FolderPlus, HardDrive, Pencil, X } from "lucide-react";
import { getAdapters } from "../adapters";
import { useEngineStore } from "../stores/engineStore";
import { useFinderStore } from "../stores/finderStore";
import type { FolderNode } from "../types/library";
import { isTrackDrag, readTrackDrag } from "../utils/trackDrag";
import { ConfirmModal } from "./ConfirmModal";

/** The key two folder names collide by, close to the NFC casefold the app and sync engine use. */
function folderKey(name: string): string {
  return name.normalize("NFC").toUpperCase().toLowerCase();
}

/**
 * Whether a dest root folder is a sync source folder or holds one. The rename dialog warns before
 * the rename, and its text depends on whether the built-in engine follows the rename.
 */
function holdsSourceFolder(relPath: string, sourceFolderNames: string[]): boolean {
  const key = folderKey(relPath);
  return sourceFolderNames.some((name) => {
    const sourceKey = folderKey(name);
    return sourceKey === key || sourceKey.startsWith(`${key}/`);
  });
}

/**
 * What the rename dialog says about the source. With the built-in engine on, it moves the source
 * to the new name when the rename commits. With the engine off, nothing follows the rename. The
 * engine's startup reconcile adopts the new name only when the folder holds every file the source
 * delivered.
 */
function renameDialogText(engineOn: boolean, oldName: string, newName: string): string {
  if (engineOn) {
    return `"${oldName}" is a sync source folder. The sync engine follows the rename: its source delivers new tracks into "${newName}".`;
  }
  return `"${oldName}" is a sync source folder, and the built-in engine is off, so its source does not follow the rename. When the engine starts, the source adopts "${newName}" only if that folder holds every file the source delivered. Otherwise the source delivers new tracks into a new "${oldName}" folder.`;
}

type FolderEdit = { kind: "create" | "rename"; folderId: string };

interface EditControls {
  editing: FolderEdit | null;
  start: (edit: FolderEdit) => void;
  cancel: () => void;
  submit: (node: FolderNode, name: string) => void;
}

/** Inline folder name field: Enter submits, Escape or leaving the field cancels. */
function FolderNameField({
  label,
  initial,
  onSubmit,
  onCancel,
}: {
  label: string;
  initial: string;
  onSubmit: (name: string) => void;
  onCancel: () => void;
}) {
  const [draft, setDraft] = useState(initial);
  const doneRef = useRef(false);
  const finish = (submit: boolean) => {
    if (doneRef.current) return;
    doneRef.current = true;
    if (submit) onSubmit(draft);
    else onCancel();
  };

  return (
    <input
      type="text"
      value={draft}
      autoFocus
      onChange={(e) => setDraft(e.target.value)}
      onKeyDown={(e: KeyboardEvent<HTMLInputElement>) => {
        if (e.key === "Enter" && !e.nativeEvent.isComposing) finish(true);
        else if (e.key === "Escape") finish(false);
      }}
      onBlur={() => finish(false)}
      aria-label={label}
      placeholder="Folder name"
      className="min-w-0 flex-1 rounded-md border border-white/[0.08] bg-[#18181E] px-2 py-0.5 text-xs text-[#F4F4F7] placeholder:text-[#66667A] focus:border-[#FF5500]/50 focus:outline-none"
    />
  );
}

/** Child folders keyed by parent folder ID, keeping the tree's order. */
function groupByParent(tree: FolderNode[]): Map<string, FolderNode[]> {
  const children = new Map<string, FolderNode[]>();
  for (const node of tree) {
    if (node.parent_id === null) continue;
    const siblings = children.get(node.parent_id);
    if (siblings) siblings.push(node);
    else children.set(node.parent_id, [node]);
  }
  return children;
}

interface FolderRowProps {
  node: FolderNode;
  depth: number;
  childrenByParent: Map<string, FolderNode[]>;
  edit: EditControls;
}

function FolderRow({ node, depth, childrenByParent, edit }: FolderRowProps) {
  const location = useLocation();
  const expanded = useFinderStore((s) => s.expandedIds.has(node.id));
  const toggleExpanded = useFinderStore((s) => s.toggleExpanded);
  const moveTracks = useFinderStore((s) => s.moveTracks);
  const [dropTarget, setDropTarget] = useState(false);

  const children = childrenByParent.get(node.id) ?? [];
  const to = `/listen/${encodeURIComponent(node.id)}`;
  const active = location.pathname === to || location.pathname === `/listen/${node.id}`;
  const Icon = node.is_root ? HardDrive : Folder;
  const renaming = edit.editing?.kind === "rename" && edit.editing.folderId === node.id;
  const creating = edit.editing?.kind === "create" && edit.editing.folderId === node.id;

  /** A track drag over the row offers a move. Other drags, such as files, pass by. */
  const offerMove = (e: DragEvent<HTMLDivElement>) => {
    if (!isTrackDrag(e.dataTransfer)) return;
    e.preventDefault();
    e.dataTransfer.dropEffect = "move";
    setDropTarget(true);
  };

  return (
    <li>
      <div
        onDragEnter={offerMove}
        onDragOver={offerMove}
        onDragLeave={(e) => {
          if (!e.currentTarget.contains(e.relatedTarget as Node | null)) setDropTarget(false);
        }}
        onDrop={(e) => {
          if (!isTrackDrag(e.dataTransfer)) return;
          e.preventDefault();
          setDropTarget(false);
          const trackIds = readTrackDrag(e.dataTransfer);
          if (trackIds.length > 0) void moveTracks(trackIds, node.id);
        }}
        className={`group flex items-center gap-1 rounded-md py-1.5 pr-2.5 text-xs transition-colors ${
          active || dropTarget
            ? "bg-[#202028] font-medium text-[#F4F4F7]"
            : "text-[#A1A1B2] hover:bg-[#18181E] hover:text-[#F4F4F7]"
        } ${dropTarget ? "ring-1 ring-[#FF5500]/60 ring-inset" : ""}`}
        style={{ paddingLeft: `${4 + depth * 14}px` }}
      >
        {children.length > 0 ? (
          <button
            type="button"
            onClick={() => toggleExpanded(node.id)}
            className="flex h-4 w-4 flex-shrink-0 items-center justify-center rounded text-[#66667A] transition-colors hover:text-[#F4F4F7]"
            aria-label={`${expanded ? "Collapse" : "Expand"} ${node.name}`}
            aria-expanded={expanded}
          >
            <ChevronRight
              className={`h-3 w-3 transition-transform ${expanded ? "rotate-90" : ""}`}
            />
          </button>
        ) : (
          <span className="h-4 w-4 flex-shrink-0" aria-hidden="true" />
        )}
        {renaming ? (
          <FolderNameField
            label={`Rename ${node.name}`}
            initial={node.name}
            onSubmit={(name) => edit.submit(node, name)}
            onCancel={edit.cancel}
          />
        ) : (
          <>
            <NavLink
              to={to}
              className="flex min-w-0 flex-1 items-center justify-between gap-2"
              title={`${node.name} (${node.total_track_count} tracks)`}
            >
              <span className="flex min-w-0 items-center gap-2">
                <Icon
                  className={`h-3.5 w-3.5 flex-shrink-0 ${
                    active ? "text-[#FF5500]" : "text-[#66667A] group-hover:text-[#A1A1B2]"
                  }`}
                />
                <span className="truncate">{node.name}</span>
              </span>
              <span className="flex-shrink-0 rounded bg-white/[0.05] px-1.5 py-0.5 font-mono text-[10px] text-[#66667A] tabular-nums">
                {node.total_track_count}
              </span>
            </NavLink>
            <span
              className={`flex-shrink-0 items-center ${
                active ? "flex" : "hidden group-focus-within:flex group-hover:flex"
              }`}
            >
              <button
                type="button"
                onClick={() => edit.start({ kind: "create", folderId: node.id })}
                className="flex h-5 w-5 items-center justify-center rounded text-[#66667A] transition-colors hover:text-[#F4F4F7]"
                title="New folder"
                aria-label={`New folder in ${node.name}`}
              >
                <FolderPlus className="h-3 w-3" />
              </button>
              {!node.is_root && (
                <button
                  type="button"
                  onClick={() => edit.start({ kind: "rename", folderId: node.id })}
                  className="flex h-5 w-5 items-center justify-center rounded text-[#66667A] transition-colors hover:text-[#F4F4F7]"
                  title="Rename folder"
                  aria-label={`Rename ${node.name}`}
                >
                  <Pencil className="h-3 w-3" />
                </button>
              )}
            </span>
          </>
        )}
      </div>
      {(creating || (expanded && children.length > 0)) && (
        <ul className="space-y-0.5">
          {creating && (
            <li className="flex py-1 pr-2.5" style={{ paddingLeft: `${22 + (depth + 1) * 14}px` }}>
              <FolderNameField
                label={`New folder in ${node.name}`}
                initial=""
                onSubmit={(name) => edit.submit(node, name)}
                onCancel={edit.cancel}
              />
            </li>
          )}
          {expanded &&
            children.map((child) => (
              <FolderRow
                key={child.id}
                node={child}
                depth={depth + 1}
                childrenByParent={childrenByParent}
                edit={edit}
              />
            ))}
        </ul>
      )}
    </li>
  );
}

/** Right-hand pane with the folder tree of both library roots. Desktop app only. */
export function FinderPane() {
  const { syncApi } = getAdapters();
  const paneOpen = useFinderStore((s) => s.paneOpen);
  const tree = useFinderStore((s) => s.tree);
  const loaded = useFinderStore((s) => s.loaded);
  const error = useFinderStore((s) => s.error);
  const loadTree = useFinderStore((s) => s.loadTree);
  const togglePane = useFinderStore((s) => s.togglePane);
  const createFolder = useFinderStore((s) => s.createFolder);
  const renameFolder = useFinderStore((s) => s.renameFolder);
  const [editing, setEditing] = useState<FolderEdit | null>(null);
  const [pendingRename, setPendingRename] = useState<{
    node: FolderNode;
    name: string;
    engineOn: boolean;
  } | null>(null);

  useEffect(() => {
    if (paneOpen) void loadTree();
  }, [loadTree, paneOpen]);

  const childrenByParent = useMemo(() => groupByParent(tree), [tree]);
  const roots = useMemo(() => tree.filter((node) => node.parent_id === null), [tree]);

  const edit = useMemo<EditControls>(() => {
    /** Renaming a sync source folder in the dest root asks first, unless only the case changes. */
    const rename = async (node: FolderNode, name: string) => {
      const caseOnly = folderKey(name) === folderKey(node.name);
      if (node.root_key === "dest" && !caseOnly) {
        // The sources list loads in either engine state. If it cannot be fetched, the rename
        // goes ahead without asking.
        const sources = await syncApi.listSources().catch(() => null);
        const folderNames = (sources ?? []).flatMap((s) => (s.folder_name ? [s.folder_name] : []));
        if (holdsSourceFolder(node.rel_path, folderNames)) {
          // Read the engine state now, so the text matches what this rename will do.
          setPendingRename({ node, name, engineOn: useEngineStore.getState().builtInEngine });
          return;
        }
      }
      await renameFolder(node.id, name);
    };

    return {
      editing,
      start: setEditing,
      cancel: () => setEditing(null),
      submit: (node, rawName) => {
        const kind = editing?.kind;
        setEditing(null);
        const name = rawName.trim();
        if (!name) return;
        if (kind === "create") void createFolder(node.id, name);
        else if (kind === "rename" && name !== node.name) void rename(node, name);
      },
    };
  }, [createFolder, editing, renameFolder, syncApi]);

  if (!paneOpen) return null;

  return (
    <aside
      aria-label="Finder pane"
      className="flex h-full w-[280px] flex-shrink-0 flex-col border-l border-white/[0.08] bg-[#121216]"
    >
      <div
        data-tauri-drag-region=""
        className="flex items-center justify-between border-b border-white/[0.07] px-3.5 pt-7 pb-3.5"
      >
        <p className="flex h-8 items-center px-1 text-[10px] font-semibold tracking-[0.14em] text-[#66667A] uppercase">
          Folders
        </p>
        <button
          type="button"
          onClick={() => togglePane(false)}
          className="flex h-7 w-7 flex-shrink-0 items-center justify-center rounded-md text-[#66667A] transition-colors hover:bg-white/[0.06] hover:text-[#F4F4F7]"
          title="Close Finder pane"
          aria-label="Close Finder pane"
        >
          <X className="h-4 w-4" />
        </button>
      </div>

      <div className="min-h-0 flex-1 overflow-y-auto px-2.5 py-3">
        {error && !loaded ? (
          <p className="px-2.5 py-2 text-[11px] text-[#66667A]">{error}</p>
        ) : roots.length === 0 ? (
          <p className="px-2.5 py-2 text-[11px] text-[#66667A]">
            {loaded ? "No folders indexed yet" : "Loading folders..."}
          </p>
        ) : (
          <ul className="space-y-0.5">
            {roots.map((root) => (
              <FolderRow
                key={root.id}
                node={root}
                depth={0}
                childrenByParent={childrenByParent}
                edit={edit}
              />
            ))}
          </ul>
        )}
      </div>

      <ConfirmModal
        open={pendingRename !== null}
        title="Rename a sync source folder?"
        description={
          pendingRename
            ? renameDialogText(pendingRename.engineOn, pendingRename.node.name, pendingRename.name)
            : ""
        }
        confirmLabel="Rename"
        tone="accent"
        onConfirm={() => {
          const pending = pendingRename;
          setPendingRename(null);
          if (pending) void renameFolder(pending.node.id, pending.name);
        }}
        onCancel={() => setPendingRename(null)}
      />
    </aside>
  );
}
