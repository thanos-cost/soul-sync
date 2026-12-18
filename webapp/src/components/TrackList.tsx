import {
  memo,
  useEffect,
  type CSSProperties,
  useRef,
  type DragEvent,
  type MouseEvent,
  type PointerEvent,
  type ReactNode,
} from "react";
import { AlertTriangle, ArrowDown, ArrowUp, ListPlus, Pause, Play, Plus, Trash2 } from "lucide-react";
import { CoverArt } from "./CoverArt";
import { TrackFormatBadge } from "./FormatBadge";
import { BpmLabel, KeyBadge } from "./HarmonicBadge";
import { RowTagMenu } from "./RowTagMenu";
import { TagChips } from "./TagChips";
import { WaveformCanvas } from "./WaveformCanvas";
import { useColumnWidths } from "../hooks/useColumnWidths";
import { useInView } from "../hooks/useInView";
import { useLibraryStore } from "../stores/libraryStore";
import { usePlayerStore } from "../stores/playerStore";
import type { Track } from "../types/library";
import { formatDuration } from "../utils/format";
import { startTrackDrag } from "../utils/trackDrag";
import { nextSort, type SortColumn, type TrackSort } from "../utils/trackFilters";

export type ViewMode = "stream" | "table";

/** Whether a click selects rows instead of playing: Cmd toggles a row, Shift adds a range. */
function isSelectClick(e: MouseEvent | PointerEvent): boolean {
  return e.metaKey || e.shiftKey;
}

const CHECKBOX_CLASS = "h-3.5 w-3.5 cursor-pointer accent-[#FF5500]";

interface StreamTrackRowProps {
  track: Track;
  index: number;
  isActive: boolean;
  isPlaying: boolean;
  currentTime: number;
  duration: number;
  playable: boolean;
  onTogglePlay: (track: Track) => void;
  onSeekTrack: (track: Track, seconds: number) => void;
  onPlayNext: (track: Track) => void;
  onAddQueue: (track: Track) => void;
  /** Set in the desktop app, which can move a track's file to the Trash. */
  onDelete?: (track: Track) => void;
  selected: boolean;
  /** Set when the page offers row selection. `range` is true for Shift. */
  onSelect?: (track: Track, range: boolean) => void;
  /** Set when rows can be dragged onto a Finder pane folder. */
  onDragStart?: (track: Track, e: DragEvent) => void;
  /** Set when the row offers its tag button. Receives the fresh record after a change. */
  onTracksChanged?: (fresh: Track[]) => void;
}

const StreamTrackRow = memo(function StreamTrackRow({
  track,
  index,
  isActive,
  isPlaying,
  currentTime,
  duration,
  playable,
  onTogglePlay,
  onSeekTrack,
  onPlayNext,
  onAddQueue,
  onDelete,
  selected,
  onSelect,
  onDragStart,
  onTracksChanged,
}: StreamTrackRowProps) {
  const { ref, hasBeenVisible } = useInView("320px");
  const waveformEntry = usePlayerStore((s) => s.waveformCache[track.id]);
  const ensureWaveform = usePlayerStore((s) => s.ensureWaveform);

  useEffect(() => {
    if (hasBeenVisible) {
      void ensureWaveform(track.id);
    }
  }, [ensureWaveform, hasBeenVisible, track.id]);

  const effectiveDuration = isActive && duration > 0 ? duration : track.duration_secs;
  const progress = isActive && effectiveDuration > 0 ? currentTime / effectiveDuration : 0;
  // The cover and the title block are the drag handle, so a drag on the waveform still scrubs.
  const dragHandle = onDragStart
    ? { draggable: true, onDragStart: (e: DragEvent) => onDragStart(track, e) }
    : {};

  // A Cmd or Shift click anywhere on the row selects it, before buttons or the waveform act.
  const selectHandlers = onSelect
    ? {
        onClickCapture: (e: MouseEvent) => {
          // Clicks in the tag dropdown, which renders outside the row, never select it.
          if (!isSelectClick(e) || !e.currentTarget.contains(e.target as Node)) return;
          e.preventDefault();
          e.stopPropagation();
          onSelect(track, e.shiftKey);
        },
        onPointerDownCapture: (e: PointerEvent) => {
          if (isSelectClick(e)) e.stopPropagation();
        },
        onMouseDown: (e: MouseEvent) => {
          if (e.shiftKey) e.preventDefault();
        },
      }
    : {};

  return (
    <div
      ref={ref}
      {...selectHandlers}
      className={`group rounded-xl border p-3.5 transition-all ${
        isActive
          ? "border-[#FF5500]/40 bg-[#1B1719] shadow-lg shadow-[#FF5500]/5"
          : "border-white/[0.06] bg-[#18181E]/90 hover:border-white/[0.12] hover:bg-[#1E1E26]"
      } ${selected ? "ring-1 ring-[#FF5500]/60" : ""} ${!playable ? "opacity-75" : ""}`}
    >
      <div className="flex items-start gap-3.5">
        {/* Artwork + Play Overlay */}
        <div className="relative flex-shrink-0" {...dragHandle}>
          <CoverArt
            trackId={track.id}
            hasArtwork={track.has_artwork}
            seed={`${track.artist}-${track.album || track.title}`}
            alt={track.title}
            className="h-14 w-14 rounded-lg shadow-md"
          />
          <button
            type="button"
            onClick={() => onTogglePlay(track)}
            aria-label={isPlaying ? `Pause ${track.title}` : `Play ${track.title}`}
            className={`absolute inset-0 flex items-center justify-center rounded-lg transition-all ${
              isActive
                ? "bg-[#FF5500]/85 text-white opacity-100"
                : "bg-black/60 text-white opacity-0 group-hover:opacity-100"
            }`}
          >
            {isPlaying ? (
              <Pause className="h-5 w-5 fill-current" />
            ) : (
              <Play className="h-5 w-5 translate-x-0.5 fill-current" />
            )}
          </button>
        </div>

        {/* Metadata + Per-Track SoundCloud Waveform */}
        <div className="min-w-0 flex-1">
          <div className="flex flex-wrap items-start justify-between gap-2">
            {/* Below @lg the details take their own line, so the title keeps the full width. */}
            <div className="min-w-0 flex-1 @max-lg:basis-full" {...dragHandle}>
              <div className="flex items-center gap-2">
                <span
                  className={`font-mono text-[11px] text-[#66667A] tabular-nums ${
                    onSelect ? (selected ? "hidden" : "group-hover:hidden") : ""
                  }`}
                >
                  {String(index + 1).padStart(2, "0")}
                </span>
                {onSelect && (
                  <input
                    type="checkbox"
                    checked={selected}
                    onChange={() => onSelect(track, false)}
                    aria-label={`Select ${track.title}`}
                    className={`${CHECKBOX_CLASS} ${selected ? "" : "hidden group-hover:block"}`}
                  />
                )}
                <button
                  type="button"
                  onClick={() => onTogglePlay(track)}
                  className={`truncate text-left text-sm font-semibold transition-colors ${
                    isActive ? "text-[#FF6B1A]" : "text-[#F4F4F7] hover:text-[#FF6B1A]"
                  }`}
                >
                  {track.title}
                </button>
                {!playable && (
                  <span
                    className="inline-flex items-center gap-1 rounded bg-[#F59E0B]/12 px-1.5 py-0.5 text-[10px] font-medium text-[#F59E0B] ring-1 ring-inset ring-[#F59E0B]/25"
                    title={`${track.format} playback requires Safari or the SoulSync Mac app`}
                  >
                    <AlertTriangle className="h-2.5 w-2.5" />
                    Safari / Mac App
                  </span>
                )}
              </div>
              <p className="mt-0.5 truncate text-xs text-[#A1A1B2]">
                {track.artist}
                {track.album && <span className="text-[#66667A]"> · {track.album}</span>}
              </p>
              {onTracksChanged ? (
                <div className="mt-1.5 flex flex-wrap items-center gap-1">
                  <TagChips tagIds={track.tag_ids} />
                  <RowTagMenu track={track} onTracksChanged={onTracksChanged} />
                </div>
              ) : (
                <TagChips tagIds={track.tag_ids} className="mt-1.5" />
              )}
            </div>

            {/* Wraps instead of overflowing the row when even its own line is too narrow. */}
            <div className="flex min-w-0 flex-wrap items-center gap-2.5">
              <TrackFormatBadge track={track} showSpec specClassName="hidden @lg:inline" />
              <KeyBadge track={track} />
              <BpmLabel track={track} showUnit />
              <span className="font-mono text-xs text-[#A1A1B2] tabular-nums">
                {isActive
                  ? `${formatDuration(currentTime)} / ${formatDuration(effectiveDuration)}`
                  : formatDuration(track.duration_secs)}
              </span>

              <div className="flex items-center gap-1 opacity-0 transition-opacity group-hover:opacity-100 focus-within:opacity-100">
                <button
                  type="button"
                  onClick={() => onPlayNext(track)}
                  className="rounded-md border border-white/[0.08] bg-[#202028] p-1.5 text-[#A1A1B2] transition-colors hover:border-white/[0.16] hover:text-[#F4F4F7]"
                  title="Play Next"
                  aria-label={`Play ${track.title} next`}
                >
                  <ListPlus className="h-3.5 w-3.5" />
                </button>
                <button
                  type="button"
                  onClick={() => onAddQueue(track)}
                  className="rounded-md border border-white/[0.08] bg-[#202028] p-1.5 text-[#A1A1B2] transition-colors hover:border-white/[0.16] hover:text-[#F4F4F7]"
                  title="Add to Queue"
                  aria-label={`Add ${track.title} to queue`}
                >
                  <Plus className="h-3.5 w-3.5" />
                </button>
                {onDelete && (
                  <button
                    type="button"
                    onClick={() => onDelete(track)}
                    className="rounded-md p-1.5 text-[#66667A] transition-colors hover:text-[#F4F4F7]"
                    title="Move to Trash"
                    aria-label={`Move ${track.title} to the Trash`}
                  >
                    <Trash2 className="h-3.5 w-3.5" />
                  </button>
                )}
              </div>
            </div>
          </div>

          {/* Interactive 160-bar SoundCloud Waveform */}
          <div className="mt-2.5">
            <WaveformCanvas
              peaks={waveformEntry?.peaks}
              status={waveformEntry?.status ?? (hasBeenVisible ? "loading" : "pending")}
              progress={progress}
              durationSecs={effectiveDuration}
              height={46}
              active={isActive}
              seed={track.id}
              ariaLabel={`Waveform for ${track.title}`}
              onSeek={(seconds) => onSeekTrack(track, seconds)}
            />
          </div>
        </div>
      </div>
    </div>
  );
});

interface TrackListProps {
  /** Rows in display order. Playing a row queues this list in this order. */
  tracks: Track[];
  viewMode: ViewMode;
  /**
   * With `onSelectionChange`, rows can be selected. The page keeps the selection. Dragging a
   * selected row drags every selected row.
   */
  selectedIds?: ReadonlySet<string>;
  onSelectionChange?: (ids: Set<string>) => void;
  /**
   * With `onSortChange`, the table view's column names sort the rows. The page keeps the sort
   * and passes `tracks` already sorted, so stream view follows the same sort.
   */
  sort?: TrackSort;
  onSortChange?: (sort: TrackSort) => void;
  /**
   * In the desktop app, with `onTracksChanged`, each row has a tag button. The page applies the
   * fresh records it receives after a change.
   */
  onTracksChanged?: (fresh: Track[]) => void;
}

interface SortHeaderProps {
  column: SortColumn;
  sort?: TrackSort;
  onSortChange?: (sort: TrackSort) => void;
  /** The column's fixed width after a resize, or nothing for an automatic width. */
  style?: CSSProperties;
  /** Starts resizing the column from a drag on the header's right edge. */
  onResizeStart: (column: SortColumn, header: HTMLElement, startX: number) => void;
  className?: string;
  children: ReactNode;
}

/**
 * A table view column name with a drag handle on its right edge that resizes the column. With
 * `onSortChange` the name is a button that sorts by its column.
 */
function SortHeader({
  column,
  sort,
  onSortChange,
  style,
  onResizeStart,
  className = "",
  children,
}: SortHeaderProps) {
  const thClass = `relative px-3.5 py-3 ${className}`;
  // Outside the sort button, so dragging the edge never sorts.
  const handle = (
    <span
      aria-hidden="true"
      title={`Drag to resize ${typeof children === "string" ? children : column}`}
      onPointerDown={(e) => {
        if (e.button !== 0) return;
        e.preventDefault();
        const header = e.currentTarget.parentElement;
        if (header) onResizeStart(column, header, e.clientX);
      }}
      onClick={(e) => e.stopPropagation()}
      className="absolute inset-y-0 right-0 w-1.5 cursor-col-resize before:absolute before:inset-y-2.5 before:right-0 before:w-px before:bg-white/[0.06] before:transition-colors hover:before:bg-[#FF5500]/60"
    />
  );
  if (!onSortChange || !sort) {
    return (
      <th className={thClass} style={style}>
        {children}
        {handle}
      </th>
    );
  }
  const active = sort.column === column;
  const Arrow = sort.direction === "asc" ? ArrowUp : ArrowDown;
  return (
    <th
      className={thClass}
      style={style}
      aria-sort={active ? (sort.direction === "asc" ? "ascending" : "descending") : undefined}
    >
      <button
        type="button"
        onClick={() => onSortChange(nextSort(sort, column))}
        className={`relative inline-flex cursor-pointer items-center font-semibold tracking-wider uppercase transition-colors hover:text-[#A1A1B2] ${
          active ? "text-[#A1A1B2]" : ""
        }`}
      >
        {children}
        {active && (
          <Arrow className="absolute -right-3.5 h-3 w-3 text-[#FF5500]" aria-hidden="true" />
        )}
      </button>
      {handle}
    </th>
  );
}

export function TrackList({
  tracks,
  viewMode,
  selectedIds,
  onSelectionChange,
  sort,
  onSortChange,
  onTracksChanged,
}: TrackListProps) {
  const handleTracksChanged = onTracksChanged;
  const selectionAnchorRef = useRef<string | null>(null);
  const { columnStyle, startResize } = useColumnWidths();
  const currentTrack = usePlayerStore((s) => s.currentTrack);
  const status = usePlayerStore((s) => s.status);
  const currentTime = usePlayerStore((s) => s.currentTime);
  const duration = usePlayerStore((s) => s.duration);
  const playTrack = usePlayerStore((s) => s.playTrack);
  const togglePlayPause = usePlayerStore((s) => s.togglePlayPause);
  const seekTo = usePlayerStore((s) => s.seekTo);
  const enqueueNext = usePlayerStore((s) => s.enqueueNext);
  const addToQueue = usePlayerStore((s) => s.addToQueue);
  const canPlayTrack = usePlayerStore((s) => s.canPlayTrack);
  const deleteTrack = useLibraryStore((s) => s.deleteTrack);
  const handleDelete = (track: Track) => void deleteTrack(track);

  const handleToggleTrack = (track: Track) => {
    if (currentTrack?.id === track.id) {
      void togglePlayPause();
    } else {
      void playTrack(track, tracks);
    }
  };

  /** Toggle one row, or with `range`, add the rows from the last toggled row to this one. */
  const handleSelect = onSelectionChange
    ? (track: Track, range: boolean) => {
        const next = new Set(selectedIds);
        const anchorIndex = range
          ? tracks.findIndex((t) => t.id === selectionAnchorRef.current)
          : -1;
        if (anchorIndex >= 0) {
          const index = tracks.findIndex((t) => t.id === track.id);
          const [from, to] = anchorIndex < index ? [anchorIndex, index] : [index, anchorIndex];
          for (const t of tracks.slice(from, to + 1)) next.add(t.id);
        } else {
          if (next.has(track.id)) next.delete(track.id);
          else next.add(track.id);
          selectionAnchorRef.current = track.id;
        }
        onSelectionChange(next);
      }
    : undefined;

  // Rows drag onto Finder pane folders.
  const handleDragStart = (track: Track, e: DragEvent) => {
    const dragged = selectedIds?.has(track.id)
      ? tracks.filter((t) => selectedIds.has(t.id))
      : [track];
    startTrackDrag(e.dataTransfer, dragged);
  };

  const sortProps = { sort, onSortChange, onResizeStart: startResize };

  const handleSeekOnTrack = (track: Track, seconds: number) => {
    if (currentTrack?.id === track.id && status !== "stopped" && status !== "idle") {
      seekTo(seconds);
    } else {
      // Clicking on an inactive track's waveform starts playing THAT track from THAT timestamp!
      void playTrack(track, tracks, seconds);
    }
  };

  if (viewMode === "stream") {
    return (
      <div className="space-y-2.5">
        {tracks.map((track, idx) => {
          const isActive = currentTrack?.id === track.id;
          const isPlaying = isActive && status === "playing";
          return (
            <StreamTrackRow
              key={track.id}
              track={track}
              index={idx}
              isActive={isActive}
              isPlaying={isPlaying}
              currentTime={isActive ? currentTime : 0}
              duration={isActive ? duration : track.duration_secs}
              playable={canPlayTrack(track)}
              onTogglePlay={handleToggleTrack}
              onSeekTrack={handleSeekOnTrack}
              onPlayNext={enqueueNext}
              onAddQueue={addToQueue}
              onDelete={handleDelete}
              selected={selectedIds?.has(track.id) ?? false}
              onSelect={handleSelect}
              onDragStart={handleDragStart}
              onTracksChanged={handleTracksChanged}
            />
          );
        })}
      </div>
    );
  }

  return (
    /* Compact Crate Table View */
    <div className="overflow-x-auto rounded-xl border border-white/[0.08] bg-[#18181E]">
      <table className="w-full border-collapse text-left">
        <thead>
          <tr className="border-b border-white/[0.07] bg-[#121216] text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
            {handleSelect && <th className="w-8 py-3 pl-3.5" aria-label="Selected" />}
            <SortHeader {...sortProps} style={columnStyle("order")} column="order" className="text-center @md:w-12">
              #
            </SortHeader>
            <SortHeader {...sortProps} style={columnStyle("title")} column="title">
              Title
            </SortHeader>
            <SortHeader {...sortProps} style={columnStyle("artist")} column="artist" className="hidden @xl:table-cell">
              Artist
            </SortHeader>
            <SortHeader {...sortProps} style={columnStyle("album")} column="album" className="hidden @5xl:table-cell">
              Album
            </SortHeader>
            <SortHeader {...sortProps} style={columnStyle("tags")} column="tags">
              Tags
            </SortHeader>
            <SortHeader {...sortProps} style={columnStyle("format")} column="format" className="hidden @2xl:table-cell">
              Format
            </SortHeader>
            <SortHeader {...sortProps} style={columnStyle("key")} column="key" className="hidden @sm:table-cell">
              Key
            </SortHeader>
            <SortHeader {...sortProps} style={columnStyle("bpm")} column="bpm" className="hidden text-right @sm:table-cell">
              BPM
            </SortHeader>
            <SortHeader {...sortProps} style={columnStyle("duration")} column="duration" className="text-right @md:w-20">
              Time
            </SortHeader>
            <th className="hidden w-24 px-3.5 py-3 text-right @4xl:table-cell">Queue</th>
          </tr>
        </thead>
        <tbody className="divide-y divide-white/[0.05]">
          {tracks.map((track, idx) => {
            const isActive = currentTrack?.id === track.id;
            const isPlaying = isActive && status === "playing";
            const playable = canPlayTrack(track);
            const selected = selectedIds?.has(track.id) ?? false;

            return (
              <tr
                key={track.id}
                draggable
                onDragStart={(e) => handleDragStart(track, e)}
                onClick={(e) => {
                  if (handleSelect && isSelectClick(e)) handleSelect(track, e.shiftKey);
                  else handleToggleTrack(track);
                }}
                onMouseDown={(e) => {
                  if (handleSelect && e.shiftKey) e.preventDefault();
                }}
                className={`group cursor-pointer transition-colors ${
                  isActive
                    ? "bg-[#FF5500]/10"
                    : selected
                      ? "bg-[#24242E]"
                      : "hover:bg-[#202028]"
                } ${!playable ? "opacity-70" : ""}`}
              >
                {handleSelect && (
                  <td className="py-2.5 pl-3.5" onClick={(e) => e.stopPropagation()}>
                    <input
                      type="checkbox"
                      checked={selected}
                      onChange={(e) =>
                        handleSelect(track, (e.nativeEvent as globalThis.MouseEvent).shiftKey)
                      }
                      aria-label={`Select ${track.title}`}
                      className={`${CHECKBOX_CLASS} ${
                        selected ? "" : "opacity-0 group-hover:opacity-100 focus:opacity-100"
                      }`}
                    />
                  </td>
                )}
                <td style={columnStyle("order")} className="px-3.5 py-2.5 text-center font-mono text-xs text-[#66667A] tabular-nums">
                  {isPlaying ? (
                    <Pause className="mx-auto h-3.5 w-3.5 fill-current text-[#FF5500]" />
                  ) : (
                    <span className="group-hover:hidden">{idx + 1}</span>
                  )}
                  {!isPlaying && (
                    <Play className="mx-auto hidden h-3.5 w-3.5 fill-current text-[#FF5500] group-hover:block" />
                  )}
                </td>
                <td style={columnStyle("title")} className="max-w-xs px-3.5 py-2.5">
                  <div className="flex items-center gap-2.5">
                    <CoverArt
                      trackId={track.id}
                      hasArtwork={track.has_artwork}
                      seed={`${track.artist}-${track.title}`}
                      className="h-8 w-8 rounded"
                    />
                    {/* A one-column grid has no minimum width, so a long title truncates instead of widening the table. */}
                    <div className="grid min-w-0 grid-cols-1">
                      <p
                        className={`truncate text-xs font-medium ${
                          isActive ? "text-[#FF6B1A]" : "text-[#F4F4F7]"
                        }`}
                      >
                        {track.title}
                      </p>
                      {!playable && (
                        <span className="text-[10px] text-[#F59E0B]">
                          Requires Safari / Mac app
                        </span>
                      )}
                    </div>
                  </div>
                </td>
                <td
                  style={columnStyle("artist")}
                  className="hidden max-w-[180px] px-3.5 py-2.5 text-xs text-[#A1A1B2] @xl:table-cell"
                >
                  <div className="grid grid-cols-1">
                    <span className="truncate">{track.artist}</span>
                  </div>
                </td>
                <td
                  style={columnStyle("album")}
                  className="hidden max-w-[180px] px-3.5 py-2.5 text-xs text-[#66667A] @5xl:table-cell"
                >
                  <div className="grid grid-cols-1">
                    <span className="truncate">{track.album || "—"}</span>
                  </div>
                </td>
                <td style={columnStyle("tags")} className="max-w-[120px] px-3.5 py-2.5">
                  {handleTracksChanged ? (
                    <div className="flex items-center gap-1.5">
                      <TagChips tagIds={track.tag_ids} variant="dots" />
                      <RowTagMenu track={track} onTracksChanged={handleTracksChanged} />
                    </div>
                  ) : (
                    <TagChips tagIds={track.tag_ids} variant="dots" />
                  )}
                </td>
                <td style={columnStyle("format")} className="hidden px-3.5 py-2.5 @2xl:table-cell">
                  <TrackFormatBadge track={track} showSpec compact specClassName="hidden @5xl:inline" />
                </td>
                <td style={columnStyle("key")} className="hidden px-3.5 py-2.5 @sm:table-cell">
                  <KeyBadge track={track} />
                </td>
                <td style={columnStyle("bpm")} className="hidden px-3.5 py-2.5 text-right @sm:table-cell">
                  <BpmLabel track={track} />
                </td>
                <td
                  style={columnStyle("duration")}
                  className="px-3.5 py-2.5 text-right font-mono text-xs text-[#A1A1B2] tabular-nums"
                >
                  <div className="flex items-center justify-end gap-1">
                    <span>{formatDuration(track.duration_secs)}</span>
                    <button
                      type="button"
                      onClick={(e) => {
                        e.stopPropagation();
                        handleDelete(track);
                      }}
                      className="rounded p-1 text-[#66667A] opacity-0 transition-opacity group-hover:opacity-100 hover:bg-white/[0.08] hover:text-[#F4F4F7] focus-visible:opacity-100"
                      title="Move to Trash"
                      aria-label={`Move ${track.title} to the Trash`}
                    >
                      <Trash2 className="h-3.5 w-3.5" />
                    </button>
                  </div>
                </td>
                <td
                  className="hidden px-3.5 py-2.5 text-right @4xl:table-cell"
                  onClick={(e) => e.stopPropagation()}
                >
                  <div className="inline-flex items-center gap-1 opacity-0 transition-opacity group-hover:opacity-100">
                    <button
                      type="button"
                      onClick={() => enqueueNext(track)}
                      className="rounded p-1 text-[#A1A1B2] hover:bg-white/[0.08] hover:text-[#F4F4F7]"
                      title="Play Next"
                    >
                      <ListPlus className="h-3.5 w-3.5" />
                    </button>
                    <button
                      type="button"
                      onClick={() => addToQueue(track)}
                      className="rounded p-1 text-[#A1A1B2] hover:bg-white/[0.08] hover:text-[#F4F4F7]"
                      title="Add to Queue"
                    >
                      <Plus className="h-3.5 w-3.5" />
                    </button>
                  </div>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
