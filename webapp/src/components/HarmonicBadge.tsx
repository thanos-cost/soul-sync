import type { AnalysisState, Track, ValueSource } from "../types/library";

type HarmonicFacts = Pick<Track, "key" | "bpm" | "analysis">;

/** A detected value gets a dotted ring; a tag value keeps the solid ring of the format badge. */
const DETECTED_RING = "outline-1 outline-dotted -outline-offset-1 outline-white/[0.32]";

const MISSING_TITLES: Partial<Record<AnalysisState, string>> = {
  queued: "Waiting for analysis",
  failed: "Analysis failed",
  unsupported: "Analysis cannot decode this file",
};

/** What a track shows while it has no key or no BPM, by analysis state. */
function MissingValue({ analysis }: { analysis: AnalysisState }) {
  if (analysis === "none") return null;
  return (
    <span className="font-mono text-xs text-[#66667A]" title={MISSING_TITLES[analysis]}>
      {analysis === "queued" ? "…" : "—"}
    </span>
  );
}

function sourceText(source: ValueSource, tagName: string): string {
  return source === "tag" ? `from the file's ${tagName}` : "detected by analysis";
}

export function KeyBadge({ track }: { track: HarmonicFacts }) {
  if (!track.key) return <MissingValue analysis={track.analysis} />;
  const { camelot, source } = track.key;
  return (
    <span
      className={`inline-flex items-center rounded bg-white/[0.06] px-1.5 py-0.5 font-mono text-[10px] font-semibold tracking-wide text-[#A1A1B2] tabular-nums ${
        source === "tag" ? "ring-1 ring-inset ring-white/[0.08]" : DETECTED_RING
      }`}
      title={`Key ${camelot} ${sourceText(source, "key tag")}`}
    >
      {camelot}
    </span>
  );
}

export function BpmLabel({ track, showUnit = false }: { track: HarmonicFacts; showUnit?: boolean }) {
  if (!track.bpm) return <MissingValue analysis={track.analysis} />;
  const { value, source } = track.bpm;
  const rounded = Math.round(value);
  return (
    <span
      className={`font-mono text-xs whitespace-nowrap text-[#A1A1B2] tabular-nums ${
        source === "tag" ? "" : `rounded px-1 ${DETECTED_RING}`
      }`}
      title={`${value} BPM ${sourceText(source, "BPM tag")}`}
    >
      {showUnit ? `${rounded} BPM` : rounded}
    </span>
  );
}
