import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { formatDuration, hashString } from "../utils/format";

export interface WaveformCanvasProps {
  peaks?: number[];
  status: "loading" | "ready" | "pending" | "unavailable";
  progress: number; // 0..1
  durationSecs: number;
  height?: number;
  active?: boolean;
  seed?: string;
  ariaLabel?: string;
  onSeek: (seconds: number, proportion: number) => void;
}

const DEFAULT_BARS = 160;

function generatePlaceholderPeaks(seed: string, count = DEFAULT_BARS): number[] {
  const base = hashString(seed || "soulsync");
  const peaks: number[] = [];
  for (let i = 0; i < count; i += 1) {
    const t = i / count;
    const envelope = Math.sin(t * Math.PI) * 0.55 + 0.25;
    const ripple =
      Math.sin((i + (base % 23)) * 0.37) * 0.16 +
      Math.cos((i * 0.83 + (base % 41))) * 0.12;
    peaks.push(Math.max(0.14, Math.min(0.92, envelope + ripple)));
  }
  return peaks;
}

export function clampProportion(value: number): number {
  if (!Number.isFinite(value)) return 0;
  return Math.max(0, Math.min(1, value));
}

export function computeSeekProportion(clientX: number, rect: DOMRect): number {
  if (!rect || rect.width <= 0) return 0;
  return clampProportion((clientX - rect.left) / rect.width);
}

export function WaveformCanvas({
  peaks,
  status,
  progress,
  durationSecs,
  height = 52,
  active = false,
  seed = "track",
  ariaLabel = "Audio waveform scrubber",
  onSeek,
}: WaveformCanvasProps) {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const draggingRef = useRef(false);
  const handledPointerDownRef = useRef(false);
  const [width, setWidth] = useState(480);
  const [hoverFrac, setHoverFrac] = useState<number | null>(null);

  const clampedProgress = clampProportion(progress);
  const effectivePeaks = useMemo(() => {
    if (status === "ready" && peaks && peaks.length > 0) return peaks;
    return generatePlaceholderPeaks(seed, DEFAULT_BARS);
  }, [peaks, seed, status]);

  // Measure container width dynamically with ResizeObserver
  useEffect(() => {
    const el = containerRef.current;
    if (!el || typeof ResizeObserver === "undefined") return;
    const update = () => {
      const w = Math.floor(el.getBoundingClientRect().width);
      if (w > 0) setWidth(w);
    };
    update();
    const ro = new ResizeObserver((entries) => {
      const entry = entries[0];
      if (entry && entry.contentRect.width > 0) {
        setWidth(Math.floor(entry.contentRect.width));
      }
    });
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  // Draw HiDPI SoundCloud mirrored waveform bars
  useEffect(() => {
    if (status === "unavailable") return;
    const canvas = canvasRef.current;
    if (!canvas) return;
    const ctx = canvas.getContext("2d");
    if (!ctx) return;

    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    canvas.width = Math.max(1, Math.floor(width * dpr));
    canvas.height = Math.max(1, Math.floor(height * dpr));
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, width, height);

    const barCount = effectivePeaks.length;
    const step = width / barCount;
    const barW = Math.max(1.2, step - (step > 3.2 ? 1.15 : 0.65));
    const horizonY = Math.round(height * 0.68);
    const topMaxH = Math.max(6, horizonY - 3);
    const botMaxH = Math.max(4, height - horizonY - 3);
    const isPending = status === "pending" || status === "loading";

    for (let i = 0; i < barCount; i += 1) {
      const frac = (i + 0.5) / barCount;
      const amp = Math.max(0.08, Math.min(1, effectivePeaks[i] ?? 0.1));
      const x = i * step;
      const topH = Math.max(2, amp * topMaxH);
      const botH = Math.max(1.5, amp * botMaxH * 0.92);

      const isPlayed = active && frac <= clampedProgress;
      const isHoverPreview =
        hoverFrac !== null &&
        ((active && frac > clampedProgress && frac <= hoverFrac) ||
          (active && frac <= clampedProgress && frac > hoverFrac) ||
          (!active && frac <= hoverFrac));

      let topColor: string;
      let botColor: string;

      if (isPending) {
        topColor = isHoverPreview ? "rgba(255, 85, 0, 0.45)" : "rgba(74, 74, 92, 0.42)";
        botColor = isHoverPreview ? "rgba(255, 85, 0, 0.14)" : "rgba(74, 74, 92, 0.14)";
      } else if (isPlayed) {
        topColor = hoverFrac !== null ? "#FF6B1A" : "#FF5500";
        botColor = "rgba(255, 85, 0, 0.28)";
      } else if (isHoverPreview) {
        topColor = active ? "rgba(255, 107, 26, 0.65)" : "rgba(255, 85, 0, 0.72)";
        botColor = "rgba(255, 85, 0, 0.22)";
      } else {
        topColor = active ? "#3E3E4C" : "#343442";
        botColor = active ? "rgba(62, 62, 76, 0.28)" : "rgba(52, 52, 66, 0.24)";
      }

      // Top bar
      ctx.fillStyle = topColor;
      ctx.fillRect(x, horizonY - topH - 0.5, barW, topH);

      // Mirrored bottom reflection (classic SoundCloud lower glow)
      ctx.fillStyle = botColor;
      ctx.fillRect(x, horizonY + 1, barW, botH);
    }

    // Subtle center horizon hairline
    ctx.fillStyle = "rgba(255, 255, 255, 0.05)";
    ctx.fillRect(0, horizonY, width, 0.75);

    // Active playhead indicator
    if (active && clampedProgress > 0 && clampedProgress < 1) {
      const px = Math.round(clampedProgress * width) + 0.5;
      ctx.fillStyle = "#FF6B1A";
      ctx.fillRect(px - 0.75, 1, 1.5, height - 2);
    }

    // Hover ghost playhead
    if (hoverFrac !== null) {
      const hx = Math.round(hoverFrac * width) + 0.5;
      ctx.fillStyle = "rgba(244, 244, 247, 0.65)";
      ctx.fillRect(hx - 0.5, 0, 1, height);
    }
  }, [active, clampedProgress, effectivePeaks, height, hoverFrac, status, width]);

  const emitSeek = useCallback(
    (clientX: number) => {
      const el = containerRef.current;
      if (!el) return;
      const frac = computeSeekProportion(clientX, el.getBoundingClientRect());
      const seconds = durationSecs > 0 ? frac * durationSecs : 0;
      onSeek(seconds, frac);
    },
    [durationSecs, onSeek]
  );

  const handlePointerDown = (e: React.PointerEvent<HTMLDivElement>) => {
    if (typeof e.button === "number" && e.button !== 0) return;
    e.stopPropagation();
    handledPointerDownRef.current = true;
    draggingRef.current = true;
    if (typeof e.currentTarget.setPointerCapture === "function") {
      try {
        e.currentTarget.setPointerCapture(e.pointerId);
      } catch {
        // Ignore pointer capture error in synthetic test events
      }
    }
    const rect = e.currentTarget.getBoundingClientRect();
    setHoverFrac(computeSeekProportion(e.clientX, rect));
    emitSeek(e.clientX);
  };

  const handlePointerMove = (e: React.PointerEvent<HTMLDivElement>) => {
    const rect = e.currentTarget.getBoundingClientRect();
    const frac = computeSeekProportion(e.clientX, rect);
    setHoverFrac(frac);
    if (draggingRef.current) {
      emitSeek(e.clientX);
    }
  };

  const handlePointerUp = (e: React.PointerEvent<HTMLDivElement>) => {
    if (draggingRef.current) {
      draggingRef.current = false;
      if (typeof e.currentTarget.releasePointerCapture === "function") {
        try {
          e.currentTarget.releasePointerCapture(e.pointerId);
        } catch {
          // Ignore
        }
      }
    }
  };

  const handleClick = (e: React.MouseEvent<HTMLDivElement>) => {
    e.stopPropagation();
    if (handledPointerDownRef.current) {
      handledPointerDownRef.current = false;
      return;
    }
    emitSeek(e.clientX);
  };

  const handleKeyDown = (e: React.KeyboardEvent<HTMLDivElement>) => {
    if (durationSecs <= 0) return;
    if (e.key === "ArrowRight") {
      e.preventDefault();
      e.stopPropagation();
      const nextSecs = Math.min(durationSecs, clampedProgress * durationSecs + 5);
      onSeek(nextSecs, clampProportion(nextSecs / durationSecs));
    } else if (e.key === "ArrowLeft") {
      e.preventDefault();
      e.stopPropagation();
      const nextSecs = Math.max(0, clampedProgress * durationSecs - 5);
      onSeek(nextSecs, clampProportion(nextSecs / durationSecs));
    }
  };

  const hoverTimeLabel =
    hoverFrac !== null && durationSecs > 0 ? formatDuration(hoverFrac * durationSecs) : null;
  const tooltipLeftPct =
    hoverFrac !== null ? Math.max(4, Math.min(96, hoverFrac * 100)) : 50;

  if (status === "unavailable") {
    return (
      <div
        ref={containerRef}
        role="slider"
        tabIndex={0}
        aria-label={ariaLabel}
        aria-valuemin={0}
        aria-valuemax={Math.round(durationSecs)}
        aria-valuenow={Math.round(clampedProgress * durationSecs)}
        data-waveform-status="unavailable"
        onPointerDown={handlePointerDown}
        onPointerMove={handlePointerMove}
        onPointerUp={handlePointerUp}
        onPointerLeave={() => {
          setHoverFrac(null);
          draggingRef.current = false;
        }}
        onClick={handleClick}
        onKeyDown={handleKeyDown}
        style={{ height }}
        className="group relative flex w-full cursor-pointer select-none items-center touch-none focus:outline-none focus-visible:ring-1 focus-visible:ring-[#FF5500]/60 rounded"
      >
        <div className="relative h-1.5 w-full overflow-hidden rounded-full bg-[#2A2A35]">
          <div
            className="h-full rounded-full bg-[#FF5500] transition-[width] duration-75"
            style={{ width: `${(active ? clampedProgress : 0) * 100}%` }}
          />
          {hoverFrac !== null && (
            <div
              className="pointer-events-none absolute top-0 bottom-0 w-0.5 bg-white/80"
              style={{ left: `${hoverFrac * 100}%` }}
            />
          )}
        </div>
        {hoverTimeLabel && (
          <div
            className="pointer-events-none absolute -top-6 -translate-x-1/2 rounded bg-[#0C0C0E]/95 px-1.5 py-0.5 font-mono text-[10px] font-medium text-[#F4F4F7] tabular-nums shadow-md ring-1 ring-white/10"
            style={{ left: `${tooltipLeftPct}%` }}
          >
            {hoverTimeLabel}
          </div>
        )}
      </div>
    );
  }

  return (
    <div
      ref={containerRef}
      role="slider"
      tabIndex={0}
      aria-label={ariaLabel}
      aria-valuemin={0}
      aria-valuemax={Math.round(durationSecs)}
      aria-valuenow={Math.round(clampedProgress * durationSecs)}
      data-waveform-status={status}
      data-bar-count={effectivePeaks.length}
      onPointerDown={handlePointerDown}
      onPointerMove={handlePointerMove}
      onPointerUp={handlePointerUp}
      onPointerLeave={() => {
        setHoverFrac(null);
        draggingRef.current = false;
      }}
      onClick={handleClick}
      onKeyDown={handleKeyDown}
      style={{ height }}
      className={`group relative w-full cursor-pointer select-none touch-none rounded focus:outline-none focus-visible:ring-1 focus-visible:ring-[#FF5500]/60 ${
        status === "pending" || status === "loading" ? "waveform-shimmer" : ""
      }`}
    >
      <canvas
        ref={canvasRef}
        className="block h-full w-full"
        style={{ width: "100%", height }}
      />
      {hoverTimeLabel && (
        <div
          className="pointer-events-none absolute -top-6 z-20 -translate-x-1/2 rounded bg-[#0C0C0E]/95 px-1.5 py-0.5 font-mono text-[10px] font-medium text-[#F4F4F7] tabular-nums shadow-lg ring-1 ring-white/12"
          style={{ left: `${tooltipLeftPct}%` }}
        >
          {hoverTimeLabel}
        </div>
      )}
    </div>
  );
}
