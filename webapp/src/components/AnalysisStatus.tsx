import { useLibraryStore } from "../stores/libraryStore";

/**
 * "Analyzing 312 of 905" over a thin bar while analysis works through the backlog. Renders
 * nothing while analysis is idle. A collapsed sidebar shows only the bar.
 */
export function AnalysisStatus({ collapsed = false }: { collapsed?: boolean }) {
  const progress = useLibraryStore((s) => s.analysisProgress);
  if (!progress?.active) return null;

  const finished = progress.done + progress.failed;
  const total = finished + progress.queued;
  const label = `Analyzing ${finished} of ${total}`;
  const percent = total > 0 ? (finished / total) * 100 : 0;

  return (
    <div className="px-2.5 pb-2" title={label}>
      {!collapsed && (
        <p className="mb-1.5 truncate text-[11px] text-[#A1A1B2] tabular-nums">{label}</p>
      )}
      <div
        role="progressbar"
        aria-label="Analysis progress"
        aria-valuemin={0}
        aria-valuemax={total}
        aria-valuenow={finished}
        className="h-0.5 overflow-hidden rounded-full bg-white/[0.06]"
      >
        <div
          className="h-full rounded-full bg-[#FF5500] transition-[width] duration-500"
          style={{ width: `${percent}%` }}
        />
      </div>
    </div>
  );
}
