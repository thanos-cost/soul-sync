import { ArrowDown, ArrowUp, Play, Trash2, X } from "lucide-react";
import { usePlayerStore } from "../stores/playerStore";
import { formatDuration } from "../utils/format";
import { CoverArt } from "./CoverArt";
import { TrackFormatBadge } from "./FormatBadge";

export function QueueDrawer() {
  const open = usePlayerStore((s) => s.queueDrawerOpen);
  const queue = usePlayerStore((s) => s.queue);
  const queueIndex = usePlayerStore((s) => s.queueIndex);
  const status = usePlayerStore((s) => s.status);
  const toggleQueueDrawer = usePlayerStore((s) => s.toggleQueueDrawer);
  const playQueueIndex = usePlayerStore((s) => s.playQueueIndex);
  const removeFromQueue = usePlayerStore((s) => s.removeFromQueue);
  const moveQueueItem = usePlayerStore((s) => s.moveQueueItem);
  const clearQueue = usePlayerStore((s) => s.clearQueue);

  if (!open) return null;

  const currentTrack = queueIndex >= 0 ? queue[queueIndex] : null;
  const upcoming = queue
    .map((track, idx) => ({ track, idx }))
    .filter(({ idx }) => idx > queueIndex);
  const previous = queue
    .map((track, idx) => ({ track, idx }))
    .filter(({ idx }) => idx < queueIndex);

  return (
    <aside
      aria-label="Playback Queue"
      className="fixed top-0 right-0 bottom-[88px] z-30 flex w-full max-w-[368px] flex-col border-l border-white/[0.08] bg-[#121216]/98 shadow-2xl backdrop-blur-xl"
    >
      <div className="flex items-center justify-between border-b border-white/[0.07] px-4 py-3.5">
        <div>
          <h2 className="text-sm font-semibold text-[#F4F4F7]">Up Next Queue</h2>
          <p className="font-mono text-[11px] text-[#66667A] tabular-nums">
            {queue.length} {queue.length === 1 ? "track" : "tracks"}
          </p>
        </div>
        <div className="flex items-center gap-2">
          {queue.length > 0 && (
            <button
              type="button"
              onClick={clearQueue}
              className="rounded-md border border-white/[0.07] bg-[#18181E] px-2.5 py-1 text-[11px] font-medium text-[#A1A1B2] transition-colors hover:border-[#F43F5E]/30 hover:text-[#FB7185]"
            >
              Clear
            </button>
          )}
          <button
            type="button"
            onClick={() => toggleQueueDrawer(false)}
            className="rounded-md p-1 text-[#66667A] transition-colors hover:bg-white/[0.06] hover:text-[#F4F4F7]"
            aria-label="Close queue drawer"
          >
            <X className="h-4 w-4" />
          </button>
        </div>
      </div>

      <div className="flex-1 overflow-y-auto p-3 space-y-4">
        {queue.length === 0 ? (
          <div className="flex flex-col items-center justify-center py-16 text-center">
            <p className="text-sm font-medium text-[#A1A1B2]">Queue is empty</p>
            <p className="mt-1 text-xs text-[#66667A]">
              Play any playlist or click &ldquo;Play Next&rdquo; on a track.
            </p>
          </div>
        ) : (
          <>
            {currentTrack && (
              <div>
                <p className="mb-1.5 px-1 text-[10px] font-semibold tracking-[0.14em] text-[#FF5500] uppercase">
                  Now Playing
                </p>
                <div className="flex items-center gap-2.5 rounded-lg border border-[#FF5500]/30 bg-[#FF5500]/8 p-2.5">
                  <CoverArt
                    trackId={currentTrack.id}
                    hasArtwork={currentTrack.has_artwork}
                    seed={`${currentTrack.artist}-${currentTrack.title}`}
                    className="h-10 w-10 rounded-md"
                  />
                  <div className="min-w-0 flex-1">
                    <p className="truncate text-xs font-semibold text-[#F4F4F7]">
                      {currentTrack.title}
                    </p>
                    <p className="truncate text-[11px] text-[#A1A1B2]">{currentTrack.artist}</p>
                    <div className="mt-1 flex items-center gap-2">
                      <TrackFormatBadge track={currentTrack} compact />
                      <span className="font-mono text-[10px] text-[#66667A] tabular-nums">
                        {formatDuration(currentTrack.duration_secs)}
                      </span>
                      {status === "playing" && (
                        <span className="text-[10px] font-medium text-[#FF6B1A]">Playing</span>
                      )}
                    </div>
                  </div>
                </div>
              </div>
            )}

            {upcoming.length > 0 && (
              <div>
                <p className="mb-1.5 px-1 text-[10px] font-semibold tracking-[0.14em] text-[#66667A] uppercase">
                  Up Next ({upcoming.length})
                </p>
                <ul className="space-y-1">
                  {upcoming.map(({ track, idx }) => (
                    <li
                      key={`${track.id}-${idx}`}
                      className="group flex items-center gap-2 rounded-lg p-2 transition-colors hover:bg-[#18181E]"
                    >
                      <button
                        type="button"
                        onClick={() => void playQueueIndex(idx)}
                        className="relative flex h-9 w-9 flex-shrink-0 items-center justify-center overflow-hidden rounded-md"
                        title={`Play ${track.title}`}
                      >
                        <CoverArt
                          trackId={track.id}
                          hasArtwork={track.has_artwork}
                          seed={`${track.artist}-${track.title}`}
                          className="h-9 w-9 rounded-md"
                        />
                        <span className="absolute inset-0 flex items-center justify-center bg-black/60 opacity-0 transition-opacity group-hover:opacity-100">
                          <Play className="h-3.5 w-3.5 fill-current text-white" />
                        </span>
                      </button>

                      <button
                        type="button"
                        onClick={() => void playQueueIndex(idx)}
                        className="min-w-0 flex-1 text-left"
                      >
                        <p className="truncate text-xs font-medium text-[#F4F4F7]">
                          {track.title}
                        </p>
                        <p className="truncate text-[11px] text-[#66667A]">{track.artist}</p>
                      </button>

                      <div className="flex items-center gap-0.5 opacity-60 transition-opacity group-hover:opacity-100">
                        <button
                          type="button"
                          onClick={() => moveQueueItem(idx, idx - 1)}
                          disabled={idx <= queueIndex + 1}
                          className="rounded p-1 text-[#A1A1B2] hover:bg-white/[0.08] hover:text-[#F4F4F7] disabled:opacity-25"
                          title="Move up"
                          aria-label={`Move ${track.title} up`}
                        >
                          <ArrowUp className="h-3 w-3" />
                        </button>
                        <button
                          type="button"
                          onClick={() => moveQueueItem(idx, idx + 1)}
                          disabled={idx >= queue.length - 1}
                          className="rounded p-1 text-[#A1A1B2] hover:bg-white/[0.08] hover:text-[#F4F4F7] disabled:opacity-25"
                          title="Move down"
                          aria-label={`Move ${track.title} down`}
                        >
                          <ArrowDown className="h-3 w-3" />
                        </button>
                        <button
                          type="button"
                          onClick={() => removeFromQueue(idx)}
                          className="rounded p-1 text-[#A1A1B2] hover:bg-[#F43F5E]/15 hover:text-[#FB7185]"
                          title="Remove from queue"
                          aria-label={`Remove ${track.title}`}
                        >
                          <Trash2 className="h-3 w-3" />
                        </button>
                      </div>
                    </li>
                  ))}
                </ul>
              </div>
            )}

            {previous.length > 0 && (
              <div>
                <p className="mb-1.5 px-1 text-[10px] font-semibold tracking-[0.14em] text-[#66667A] uppercase">
                  Played Earlier ({previous.length})
                </p>
                <ul className="space-y-0.5">
                  {previous.map(({ track, idx }) => (
                    <li
                      key={`${track.id}-${idx}`}
                      className="group flex items-center justify-between gap-2 rounded-lg px-2 py-1.5 text-xs text-[#66667A] transition-colors hover:bg-[#18181E] hover:text-[#F4F4F7]"
                    >
                      <button
                        type="button"
                        onClick={() => void playQueueIndex(idx)}
                        className="min-w-0 flex-1 truncate text-left"
                      >
                        <span className="font-medium">{track.title}</span>
                        <span className="ml-1.5 text-[11px] opacity-75">· {track.artist}</span>
                      </button>
                      <button
                        type="button"
                        onClick={() => removeFromQueue(idx)}
                        className="rounded p-1 opacity-0 transition-opacity hover:text-[#FB7185] group-hover:opacity-100"
                        aria-label={`Remove ${track.title}`}
                      >
                        <Trash2 className="h-3 w-3" />
                      </button>
                    </li>
                  ))}
                </ul>
              </div>
            )}
          </>
        )}
      </div>
    </aside>
  );
}
