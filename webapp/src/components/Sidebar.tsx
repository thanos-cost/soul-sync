import { useState } from "react";
import { NavLink, useLocation, useNavigate } from "react-router-dom";
import {
  Activity,
  BookOpen,
  ChevronLeft,
  ChevronRight,
  Cpu,
  Disc3,
  Download,
  Folder,
  Layers,
  Search,
  Settings,
} from "lucide-react";
import { isTauriRuntime } from "../adapters";
import { useEngineEvents } from "../hooks/useEngineEvents";
import { AnalysisStatus } from "./AnalysisStatus";
import { useEngineStore } from "../stores/engineStore";
import { useLibraryStore } from "../stores/libraryStore";
import { usePlayerStore } from "../stores/playerStore";
import { describeEngineStatus } from "../utils/engineStatus";

export interface SidebarProps {
  onOpenCommandPalette: () => void;
}

export function Sidebar({ onOpenCommandPalette }: SidebarProps) {
  const [collapsed, setCollapsed] = useState(false);
  const location = useLocation();
  const navigate = useNavigate();
  const tauri = isTauriRuntime();

  const playlists = useLibraryStore((s) => s.playlists);
  const currentTrack = usePlayerStore((s) => s.currentTrack);
  const playerStatus = usePlayerStore((s) => s.status);

  useEngineEvents();
  const engineStatus = useEngineStore((s) => s.status);
  const engineDisplay = engineStatus ? describeEngineStatus(engineStatus) : null;

  const isPlaying = playerStatus === "playing";

  const navLinkClass = (active: boolean) =>
    `group flex items-center gap-2.5 rounded-lg px-2.5 py-2 text-[13px] font-medium transition-colors ${
      active
        ? "bg-[#FF5500]/12 text-[#F4F4F7] ring-1 ring-inset ring-[#FF5500]/25"
        : "text-[#A1A1B2] hover:bg-[#18181E] hover:text-[#F4F4F7]"
    }`;

  return (
    <aside
      className={`relative flex h-full flex-shrink-0 flex-col border-r border-white/[0.07] bg-[#121216] transition-[width] duration-200 ${
        collapsed ? "w-[68px]" : "w-[252px]"
      }`}
    >
      {/* Top macOS Tauri titlebar drag clearance */}
      <div
        {...(tauri ? { "data-tauri-drag-region": "" } : {})}
        className={`flex items-center border-b border-white/[0.07] px-3.5 pb-3.5 ${
          collapsed ? "flex-col gap-2" : "justify-between"
        } ${tauri ? "pt-7" : "pt-4"}`}
      >
        <button
          type="button"
          onClick={() => navigate("/listen")}
          className="flex min-w-0 items-center gap-2.5 text-left"
        >
          <div className="flex h-8 w-8 flex-shrink-0 items-center justify-center rounded-lg bg-gradient-to-br from-[#FF5500] to-[#C2410C] shadow-md shadow-[#FF5500]/20">
            <Disc3 className={`h-4.5 w-4.5 text-white ${isPlaying ? "vinyl-spin" : ""}`} />
          </div>
          {!collapsed && (
            <div className="min-w-0">
              <div className="flex items-center gap-1.5">
                <span className="truncate text-sm font-semibold tracking-tight text-[#F4F4F7]">
                  SoulSync
                </span>
                <span className="rounded bg-[#2DD4BF]/12 px-1 py-0.5 font-mono text-[9px] font-semibold tracking-wider text-[#2DD4BF]">
                  v2
                </span>
              </div>
              <p className="truncate text-[10px] tracking-wide text-[#66667A]">
                CRATE STUDIO
              </p>
            </div>
          )}
        </button>

        <button
          type="button"
          onClick={() => setCollapsed((c) => !c)}
          className="flex h-7 w-7 flex-shrink-0 items-center justify-center rounded-md text-[#66667A] transition-colors hover:bg-white/[0.06] hover:text-[#F4F4F7]"
          title={collapsed ? "Expand sidebar" : "Collapse sidebar"}
          aria-label={collapsed ? "Expand sidebar" : "Collapse sidebar"}
        >
          {collapsed ? <ChevronRight className="h-4 w-4" /> : <ChevronLeft className="h-4 w-4" />}
        </button>
      </div>

      {/* Quick Command Palette Trigger */}
      <div className="px-2.5 pt-3 pb-1">
        <button
          type="button"
          onClick={onOpenCommandPalette}
          className={`flex w-full items-center rounded-lg border border-white/[0.07] bg-[#18181E] text-xs text-[#66667A] transition-colors hover:border-white/[0.14] hover:text-[#A1A1B2] ${
            collapsed ? "justify-center p-2" : "justify-between px-2.5 py-2"
          }`}
          title="Quick Search (⌘K)"
        >
          <span className="flex items-center gap-2">
            <Search className="h-3.5 w-3.5" />
            {!collapsed && <span>Search crates...</span>}
          </span>
          {!collapsed && (
            <kbd className="rounded bg-[#0C0C0E] px-1.5 py-0.5 font-mono text-[10px] text-[#66667A] ring-1 ring-white/[0.08]">
              ⌘K
            </kbd>
          )}
        </button>
      </div>

      {/* LIBRARY SECTION */}
      <div className="flex min-h-0 flex-1 flex-col overflow-hidden px-2.5 pt-3">
        {!collapsed && (
          <p className="mb-1.5 px-2.5 text-[10px] font-semibold tracking-[0.14em] text-[#66667A] uppercase">
            Library
          </p>
        )}

        <NavLink
          to="/listen"
          end
          className={({ isActive }) => navLinkClass(isActive)}
          title="All Playlists"
        >
          <Disc3
            className={`h-4 w-4 flex-shrink-0 ${
              location.pathname === "/listen" ? "text-[#FF5500]" : "text-[#66667A] group-hover:text-[#A1A1B2]"
            }`}
          />
          {!collapsed && <span className="truncate">All Playlists</span>}
        </NavLink>

        {/* Scrollable Quick-Jump Playlist List */}
        {!collapsed && (
          <div className="mt-1.5 min-h-0 flex-1 overflow-y-auto pr-0.5">
            {playlists.length === 0 ? (
              <p className="px-2.5 py-2 text-[11px] text-[#66667A]">No crates indexed yet</p>
            ) : (
              <ul className="space-y-0.5">
                {playlists.map((pl) => {
                  const activePath = location.pathname === `/listen/${encodeURIComponent(pl.id)}` || location.pathname === `/listen/${pl.id}`;
                  const isPlayingThis = isPlaying && currentTrack?.playlist_id === pl.id;
                  return (
                    <li key={pl.id}>
                      <NavLink
                        to={`/listen/${encodeURIComponent(pl.id)}`}
                        className={`group flex items-center justify-between gap-2 rounded-md px-2.5 py-1.5 text-xs transition-colors ${
                          activePath
                            ? "bg-[#202028] font-medium text-[#F4F4F7]"
                            : "text-[#A1A1B2] hover:bg-[#18181E] hover:text-[#F4F4F7]"
                        }`}
                        title={`${pl.name} (${pl.track_count} tracks)`}
                      >
                        <span className="flex min-w-0 items-center gap-2">
                          {isPlayingThis ? (
                            <span
                              className="flex h-3 w-3 flex-shrink-0 items-end gap-[1.5px]"
                              aria-label="Now playing"
                            >
                              <span className="eq-bar h-full w-[2px] rounded-full bg-[#FF5500]" />
                              <span
                                className="eq-bar h-full w-[2px] rounded-full bg-[#FF5500]"
                                style={{ animationDelay: "0.2s" }}
                              />
                              <span
                                className="eq-bar h-full w-[2px] rounded-full bg-[#FF5500]"
                                style={{ animationDelay: "0.4s" }}
                              />
                            </span>
                          ) : (
                            <Folder
                              className={`h-3.5 w-3.5 flex-shrink-0 ${
                                activePath
                                  ? "text-[#FF5500]"
                                  : "text-[#66667A] group-hover:text-[#A1A1B2]"
                              }`}
                            />
                          )}
                          <span className="truncate">{pl.name}</span>
                        </span>
                        <span className="flex-shrink-0 rounded bg-white/[0.05] px-1.5 py-0.5 font-mono text-[10px] text-[#66667A] tabular-nums">
                          {pl.track_count}
                        </span>
                      </NavLink>
                    </li>
                  );
                })}
              </ul>
            )}
          </div>
        )}
      </div>

      {/* SYNC PIPELINE SECTION */}
      <div className="border-t border-white/[0.07] px-2.5 py-3">
        {!collapsed && (
          <p className="mb-1.5 px-2.5 text-[10px] font-semibold tracking-[0.14em] text-[#66667A] uppercase">
            Sync Pipeline
          </p>
        )}
        <nav className="space-y-0.5">
          <NavLink
            to="/sources"
            className={({ isActive }) => navLinkClass(isActive)}
            title="Sources"
          >
            <Layers
              className={`h-4 w-4 flex-shrink-0 ${
                location.pathname.startsWith("/sources")
                  ? "text-[#FF5500]"
                  : "text-[#66667A] group-hover:text-[#A1A1B2]"
              }`}
            />
            {!collapsed && <span>Sources</span>}
          </NavLink>

          <NavLink
            to="/downloads"
            className={({ isActive }) => navLinkClass(isActive)}
            title="Downloads"
          >
            <Download
              className={`h-4 w-4 flex-shrink-0 ${
                location.pathname.startsWith("/downloads")
                  ? "text-[#FF5500]"
                  : "text-[#66667A] group-hover:text-[#A1A1B2]"
              }`}
            />
            {!collapsed && <span>Downloads</span>}
          </NavLink>

          <NavLink
            to="/activity"
            className={({ isActive }) => navLinkClass(isActive)}
            title="Activity"
          >
            <Activity
              className={`h-4 w-4 flex-shrink-0 ${
                location.pathname.startsWith("/activity")
                  ? "text-[#FF5500]"
                  : "text-[#66667A] group-hover:text-[#A1A1B2]"
              }`}
            />
            {!collapsed && <span>Activity</span>}
          </NavLink>

          <NavLink
            to="/settings"
            className={({ isActive }) => navLinkClass(isActive)}
            title="Settings"
          >
            <Settings
              className={`h-4 w-4 flex-shrink-0 ${
                location.pathname.startsWith("/settings")
                  ? "text-[#FF5500]"
                  : "text-[#66667A] group-hover:text-[#A1A1B2]"
              }`}
            />
            {!collapsed && <span>Settings</span>}
          </NavLink>

          <NavLink
            to="/glossary"
            className={({ isActive }) =>
              `group flex items-center gap-2.5 rounded-lg px-2.5 py-1.5 text-xs transition-colors ${
                isActive
                  ? "bg-[#202028] text-[#F4F4F7]"
                  : "text-[#66667A] hover:bg-[#18181E] hover:text-[#A1A1B2]"
              }`
            }
            title="Status Glossary"
          >
            <BookOpen className="h-3.5 w-3.5 flex-shrink-0" />
            {!collapsed && <span>Status Glossary</span>}
          </NavLink>
        </nav>

        {/* Compact engine status footer */}
        <div className="mt-3 border-t border-white/[0.06] pt-2.5">
          <AnalysisStatus collapsed={collapsed} />
            <button
              type="button"
              onClick={() => navigate("/settings")}
              className={`flex w-full items-center gap-2 rounded-lg px-2.5 py-1.5 text-[11px] transition-colors hover:bg-[#18181E] ${
                collapsed ? "justify-center" : "justify-between"
              }`}
              title={
                engineDisplay
                  ? (engineDisplay.reason?.description ?? engineDisplay.summary)
                  : "Built-in engine status"
              }
            >
              <span className="flex items-center gap-2 min-w-0">
                <span
                  className={`h-2 w-2 flex-shrink-0 rounded-full ${
                    engineDisplay?.tone === "success"
                      ? "bg-[#2DD4BF] shadow-[0_0_8px_rgba(45,212,191,0.6)]"
                      : engineDisplay?.tone === "active"
                        ? "bg-[#60A5FA]"
                        : engineDisplay?.tone === "warning"
                          ? "bg-[#F59E0B]"
                          : engineDisplay?.tone === "error"
                            ? "bg-[#F43F5E]"
                            : "bg-[#66667A]"
                  }`}
                />
                {!collapsed && (
                  <span className="truncate text-[#A1A1B2]">
                    {engineDisplay?.sidebarLabel ?? "Engine · Checking..."}
                  </span>
                )}
              </span>
              {!collapsed && (
                <Cpu
                  className={`h-3 w-3 flex-shrink-0 ${
                    engineDisplay?.tone === "success"
                      ? "text-[#2DD4BF]"
                      : engineDisplay?.tone === "error"
                        ? "text-[#FB7185]"
                        : "text-[#FF5500]"
                  }`}
                />
              )}
            </button>
        </div>
      </div>
    </aside>
  );
}
