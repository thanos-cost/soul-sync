import { useEffect } from "react";
import { Link } from "react-router-dom";
import {
  FolderTree,
  ListMusic,
  Loader2,
  Pause,
  Play,
  Repeat,
  Repeat1,
  Shuffle,
  SkipBack,
  SkipForward,
  Square,
  Volume2,
  VolumeX,
} from "lucide-react";
import { useFinderStore } from "../stores/finderStore";
import { usePlayerStore } from "../stores/playerStore";
import { formatDuration } from "../utils/format";
import { CoverArt } from "./CoverArt";
import { TrackFormatBadge } from "./FormatBadge";
import { WaveformCanvas } from "./WaveformCanvas";

export function MediaDock() {
  const currentTrack = usePlayerStore((s) => s.currentTrack);
  const queue = usePlayerStore((s) => s.queue);
  const status = usePlayerStore((s) => s.status);
  const currentTime = usePlayerStore((s) => s.currentTime);
  const duration = usePlayerStore((s) => s.duration);
  const volume = usePlayerStore((s) => s.volume);
  const muted = usePlayerStore((s) => s.muted);
  const shuffle = usePlayerStore((s) => s.shuffle);
  const repeat = usePlayerStore((s) => s.repeat);
  const queueDrawerOpen = usePlayerStore((s) => s.queueDrawerOpen);
  const waveformCache = usePlayerStore((s) => s.waveformCache);

  const togglePlayPause = usePlayerStore((s) => s.togglePlayPause);
  const stop = usePlayerStore((s) => s.stop);
  const next = usePlayerStore((s) => s.next);
  const previous = usePlayerStore((s) => s.previous);
  const seekTo = usePlayerStore((s) => s.seekTo);
  const toggleShuffle = usePlayerStore((s) => s.toggleShuffle);
  const cycleRepeat = usePlayerStore((s) => s.cycleRepeat);
  const setVolume = usePlayerStore((s) => s.setVolume);
  const toggleMute = usePlayerStore((s) => s.toggleMute);
  const toggleQueueDrawer = usePlayerStore((s) => s.toggleQueueDrawer);
  const ensureWaveform = usePlayerStore((s) => s.ensureWaveform);
  const finderPaneOpen = useFinderStore((s) => s.paneOpen);
  const toggleFinderPane = useFinderStore((s) => s.togglePane);

  useEffect(() => {
    if (currentTrack?.id) {
      void ensureWaveform(currentTrack.id);
    }
  }, [currentTrack?.id, ensureWaveform]);

  const effectiveDuration = duration > 0 ? duration : currentTrack?.duration_secs ?? 0;
  const progress = effectiveDuration > 0 ? currentTime / effectiveDuration : 0;
  const waveformEntry = currentTrack ? waveformCache[currentTrack.id] : undefined;
  const isPlaying = status === "playing";
  const isLoading = status === "loading";

  return (
    <footer
      aria-label="Media Player Dock"
      className="relative z-30 flex h-[88px] flex-shrink-0 items-center gap-4 border-t border-white/[0.07] bg-[#121216]/95 px-4 backdrop-blur-xl"
    >
      {/* Left: Track Info & Artwork */}
      <div className="flex w-[260px] min-w-0 flex-shrink-0 items-center gap-3 lg:w-[300px]">
        {currentTrack ? (
          <>
            <CoverArt
              trackId={currentTrack.id}
              hasArtwork={currentTrack.has_artwork}
              seed={`${currentTrack.artist}-${currentTrack.album || currentTrack.title}`}
              alt={currentTrack.title}
              className="h-13 w-13 rounded-lg shadow-lg"
            />
            <div className="min-w-0 flex-1">
              <div className="flex items-center gap-2">
                <p
                  className="truncate text-[13px] font-semibold text-[#F4F4F7]"
                  title={currentTrack.title}
                >
                  {currentTrack.title}
                </p>
              </div>
              <p
                className="mt-0.5 truncate text-xs text-[#A1A1B2]"
                title={currentTrack.artist}
              >
                {currentTrack.artist}
              </p>
              <div className="mt-1 flex items-center gap-2">
                <TrackFormatBadge track={currentTrack} compact />
                {currentTrack.playlist_id && currentTrack.playlist_name && (
                  <Link
                    to={`/listen/${encodeURIComponent(currentTrack.playlist_id)}`}
                    className="truncate rounded bg-white/[0.05] px-1.5 py-0.5 text-[10px] text-[#A1A1B2] transition-colors hover:bg-white/[0.1] hover:text-[#F4F4F7]"
                  >
                    {currentTrack.playlist_name}
                  </Link>
                )}
              </div>
            </div>
          </>
        ) : (
          <div className="flex items-center gap-3">
            <div className="flex h-12 w-12 items-center justify-center rounded-lg border border-dashed border-white/[0.1] bg-[#18181E]">
              <Play className="h-4 w-4 text-[#66667A]" />
            </div>
            <div>
              <p className="text-xs font-medium text-[#A1A1B2]">Ready to spin</p>
              <p className="text-[11px] text-[#66667A]">Pick a track from any crate</p>
            </div>
          </div>
        )}
      </div>

      {/* Center: Transport + Interactive Waveform Scrubber */}
      <div className="flex min-w-0 flex-1 flex-col items-center justify-center gap-1.5">
        <div className="flex items-center gap-2">
          <button
            type="button"
            onClick={toggleShuffle}
            className={`rounded-md p-1.5 transition-colors ${
              shuffle
                ? "bg-[#FF5500]/15 text-[#FF5500]"
                : "text-[#66667A] hover:bg-white/[0.06] hover:text-[#F4F4F7]"
            }`}
            title="Shuffle (S)"
            aria-label="Toggle shuffle"
            aria-pressed={shuffle}
          >
            <Shuffle className="h-3.5 w-3.5" />
          </button>

          <button
            type="button"
            onClick={() => void previous()}
            disabled={!currentTrack}
            className="rounded-md p-1.5 text-[#A1A1B2] transition-colors hover:bg-white/[0.06] hover:text-[#F4F4F7] disabled:opacity-35"
            title="Previous (Shift+←)"
            aria-label="Previous track"
          >
            <SkipBack className="h-4 w-4" />
          </button>

          <button
            type="button"
            onClick={() => void togglePlayPause()}
            disabled={!currentTrack && queue.length === 0}
            className="flex h-9 w-9 items-center justify-center rounded-full bg-[#FF5500] text-white shadow-lg shadow-[#FF5500]/25 transition-all hover:scale-105 hover:bg-[#FF6B1A] active:scale-95 disabled:opacity-40"
            title={isPlaying ? "Pause (Space)" : "Play (Space)"}
            aria-label={isPlaying ? "Pause" : "Play"}
          >
            {isLoading ? (
              <Loader2 className="h-4 w-4 animate-spin" />
            ) : isPlaying ? (
              <Pause className="h-4 w-4 fill-current" />
            ) : (
              <Play className="h-4 w-4 translate-x-0.5 fill-current" />
            )}
          </button>

          <button
            type="button"
            onClick={stop}
            disabled={!currentTrack || status === "idle" || status === "stopped"}
            className="flex h-7 w-7 items-center justify-center rounded-md border border-white/[0.08] bg-[#18181E] text-[#A1A1B2] transition-colors hover:border-white/[0.16] hover:text-[#F4F4F7] disabled:opacity-35"
            title="Stop"
            aria-label="Stop playback"
          >
            <Square className="h-3 w-3 fill-current" />
          </button>

          <button
            type="button"
            onClick={() => void next(false)}
            disabled={!currentTrack}
            className="rounded-md p-1.5 text-[#A1A1B2] transition-colors hover:bg-white/[0.06] hover:text-[#F4F4F7] disabled:opacity-35"
            title="Next (Shift+→)"
            aria-label="Next track"
          >
            <SkipForward className="h-4 w-4" />
          </button>

          <button
            type="button"
            onClick={cycleRepeat}
            className={`rounded-md p-1.5 transition-colors ${
              repeat !== "off"
                ? "bg-[#FF5500]/15 text-[#FF5500]"
                : "text-[#66667A] hover:bg-white/[0.06] hover:text-[#F4F4F7]"
            }`}
            title={`Repeat: ${repeat} (L)`}
            aria-label={`Repeat mode: ${repeat}`}
          >
            {repeat === "one" ? (
              <Repeat1 className="h-3.5 w-3.5" />
            ) : (
              <Repeat className="h-3.5 w-3.5" />
            )}
          </button>
        </div>

        {/* Scrubber Row */}
        <div className="flex w-full max-w-2xl items-center gap-2.5">
          <span className="w-10 text-right font-mono text-[11px] text-[#A1A1B2] tabular-nums">
            {formatDuration(currentTime)}
          </span>
          <div className="min-w-0 flex-1">
            {currentTrack ? (
              <WaveformCanvas
                peaks={waveformEntry?.peaks}
                status={waveformEntry?.status ?? "loading"}
                progress={progress}
                durationSecs={effectiveDuration}
                height={32}
                active={status !== "stopped" && status !== "idle"}
                seed={currentTrack.id}
                ariaLabel={`Seek ${currentTrack.title}`}
                onSeek={(seconds) => seekTo(seconds)}
              />
            ) : (
              <div className="h-1.5 w-full rounded-full bg-[#24242E]" />
            )}
          </div>
          <span className="w-10 font-mono text-[11px] text-[#66667A] tabular-nums">
            {formatDuration(effectiveDuration)}
          </span>
        </div>
      </div>

      {/* Right: Volume + Queue Toggle + Finder Pane Toggle */}
      <div className="flex w-[236px] flex-shrink-0 items-center justify-end gap-2.5">
        <button
          type="button"
          onClick={toggleMute}
          className="rounded-md p-1.5 text-[#A1A1B2] transition-colors hover:bg-white/[0.06] hover:text-[#F4F4F7]"
          title={muted ? "Unmute (M)" : "Mute (M)"}
          aria-label={muted ? "Unmute" : "Mute"}
        >
          {muted || volume === 0 ? (
            <VolumeX className="h-4 w-4 text-[#F43F5E]" />
          ) : (
            <Volume2 className="h-4 w-4" />
          )}
        </button>

        <input
          type="range"
          min={0}
          max={1}
          step={0.01}
          value={muted ? 0 : volume}
          onChange={(e) => setVolume(Number(e.target.value))}
          aria-label="Volume"
          className="studio-slider w-22 cursor-pointer"
        />

        <button
          type="button"
          onClick={() => toggleQueueDrawer()}
          className={`relative flex items-center gap-1.5 rounded-lg border px-2.5 py-1.5 text-xs font-medium transition-colors ${
            queueDrawerOpen
              ? "border-[#FF5500]/40 bg-[#FF5500]/15 text-[#FF6B1A]"
              : "border-white/[0.08] bg-[#18181E] text-[#A1A1B2] hover:text-[#F4F4F7]"
          }`}
          title="Up Next Queue"
          aria-label="Toggle queue drawer"
          aria-expanded={queueDrawerOpen}
        >
          <ListMusic className="h-3.5 w-3.5" />
          <span className="font-mono text-[11px] tabular-nums">{queue.length}</span>
        </button>

        <button
          type="button"
          onClick={() => toggleFinderPane()}
          className={`relative flex items-center gap-1.5 rounded-lg border px-2.5 py-1.5 text-xs font-medium transition-colors ${
            finderPaneOpen
              ? "border-[#FF5500]/40 bg-[#FF5500]/15 text-[#FF6B1A]"
              : "border-white/[0.08] bg-[#18181E] text-[#A1A1B2] hover:text-[#F4F4F7]"
          }`}
          title="Finder Pane"
          aria-label="Toggle Finder pane"
          aria-expanded={finderPaneOpen}
        >
          <FolderTree className="h-3.5 w-3.5" />
        </button>
      </div>
    </footer>
  );
}
