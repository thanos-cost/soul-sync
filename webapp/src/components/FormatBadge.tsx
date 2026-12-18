import type { Track } from "../types/library";
import { formatTechSpec, LOSSLESS_FORMATS } from "../utils/format";

export interface FormatBadgeProps {
  format: string;
  lossless?: boolean;
  bitrate?: number | null;
  sampleRate?: number | null;
  bitDepth?: number | null;
  showSpec?: boolean;
  compact?: boolean;
  /** Extra classes for the spec text, for example to hide it in a narrow column. */
  specClassName?: string;
}

export function FormatBadge({
  format,
  lossless,
  bitrate,
  sampleRate,
  bitDepth,
  showSpec = false,
  compact = false,
  specClassName = "",
}: FormatBadgeProps) {
  const fmt = (format || "AUDIO").toUpperCase();
  const isLossless = lossless ?? LOSSLESS_FORMATS.has(fmt);
  const spec = showSpec
    ? formatTechSpec({
        bit_depth: bitDepth ?? null,
        sample_rate: sampleRate ?? null,
        bitrate: bitrate ?? null,
        lossless: isLossless,
      })
    : null;

  return (
    <span className="inline-flex items-center gap-1.5 font-mono tabular-nums">
      <span
        className={`inline-flex items-center rounded font-semibold tracking-wide ${
          compact ? "px-1.5 py-0.5 text-[10px]" : "px-2 py-0.5 text-[10px]"
        } ${
          isLossless
            ? "bg-[#2DD4BF]/12 text-[#2DD4BF] ring-1 ring-inset ring-[#2DD4BF]/25"
            : "bg-white/[0.06] text-[#A1A1B2] ring-1 ring-inset ring-white/[0.08]"
        }`}
      >
        {fmt}
        {!isLossless && !showSpec && bitrate ? ` ${Math.round(bitrate)}` : ""}
      </span>
      {spec && (
        <span className={`text-[11px] text-[#66667A] whitespace-nowrap ${specClassName}`}>
          {spec}
        </span>
      )}
    </span>
  );
}

export function TrackFormatBadge({
  track,
  showSpec = false,
  compact = false,
  specClassName,
}: {
  track: Pick<Track, "format" | "lossless" | "bitrate" | "sample_rate" | "bit_depth">;
  showSpec?: boolean;
  compact?: boolean;
  specClassName?: string;
}) {
  return (
    <FormatBadge
      format={track.format}
      lossless={track.lossless}
      bitrate={track.bitrate}
      sampleRate={track.sample_rate}
      bitDepth={track.bit_depth}
      showSpec={showSpec}
      compact={compact}
      specClassName={specClassName}
    />
  );
}
