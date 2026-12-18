import { useCallback, useEffect, useRef, useState } from "react";
import {
  Activity,
  CalendarClock,
  CheckCircle2,
  Clock,
  FolderSync,
  Loader2,
  Play,
  RefreshCw,
} from "lucide-react";
import { getAdapters } from "../adapters";
import { OfflineBanner } from "../components/OfflineBanner";
import { StatusBadge } from "../components/StatusBadge";
import { useEngineEvents } from "../hooks/useEngineEvents";
import { useSyncEvents } from "../hooks/useSyncEvents";
import { useEngineStore } from "../stores/engineStore";
import { useToastStore } from "../stores/toastStore";
import type { ActivityResponse } from "../types/sync";
import { formatEngineTime, formatRunDuration } from "../utils/format";

function computeCountdown(isoTarget: string | null, nowMs: number): string {
  if (!isoTarget) return "—";
  const targetMs = new Date(isoTarget).getTime();
  if (!Number.isFinite(targetMs)) return "—";
  const diffSecs = Math.max(0, Math.floor((targetMs - nowMs) / 1000));
  if (diffSecs === 0) return "Starting...";
  const h = Math.floor(diffSecs / 3600);
  const m = Math.floor((diffSecs % 3600) / 60);
  const s = diffSecs % 60;
  if (h > 0) return `${h}h ${m}m`;
  if (m > 0) return `${m}m ${s}s`;
  return `${s}s`;
}

const HEADLINE_CLASS: Record<string, string> = {
  error: "text-[#FB7185]",
  warning: "text-[#F59E0B]",
  success: "text-[#2DD4BF]",
  info: "text-[#A1A1B2]",
};

export function ActivityPage() {
  const pushToast = useToastStore((s) => s.push);

  useEngineEvents();
  const engineStatus = useEngineStore((s) => s.status);
  const engineError = useEngineStore((s) => s.error);
  const builtInEngine = useEngineStore((s) => s.builtInEngine);
  const waitingForEngineStatus = engineStatus === null && engineError === null;

  const [data, setData] = useState<ActivityResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [triggering, setTriggering] = useState<"pipeline" | "delivery" | null>(null);
  const [nowMs, setNowMs] = useState(() => Date.now());
  // Requests are numbered. An answer is dropped only when a later one has already been shown,
  // so a slow answer still updates the page.
  const loadSeqRef = useRef(0);
  const shownSeqRef = useRef(0);

  const loadActivity = useCallback(
    async (silent = false) => {
      if (waitingForEngineStatus || !builtInEngine) return;
      const seq = ++loadSeqRef.current;
      if (!silent) setLoading(true);
      else setRefreshing(true);
      setError(null);
      try {
        const res = await getAdapters().syncApi.getActivity();
        if (seq < shownSeqRef.current) return;
        shownSeqRef.current = seq;
        setData(res);
      } catch (err) {
        if (seq < shownSeqRef.current) return;
        shownSeqRef.current = seq;
        setError(err instanceof Error ? err.message : "Failed to load activity");
      } finally {
        if (seq >= shownSeqRef.current) {
          setLoading(false);
          setRefreshing(false);
        }
      }
    },
    [builtInEngine, waitingForEngineStatus]
  );

  // Declared before the first read below, so a change that lands during it is not lost.
  useSyncEvents(["activity", "settings"], () => void loadActivity(true));

  useEffect(() => {
    // Runs must not stay on screen after the engine switch changes.
    setData(null);
    // Also drop any answer still on its way from before the change.
    shownSeqRef.current = loadSeqRef.current + 1;
    void loadActivity(false);
  }, [loadActivity]);

  // The engine reports each stage change on engine:status.
  const liveRun = engineStatus?.currentRun ?? null;
  const isRunning = liveRun !== null;
  const stage = liveRun?.stage;
  const updates = "Live";

  // 1-second countdown ticker
  useEffect(() => {
    const id = window.setInterval(() => setNowMs(Date.now()), 1000);
    return () => window.clearInterval(id);
  }, []);

  const handleTrigger = async (kind: "pipeline" | "delivery") => {
    setTriggering(kind);
    try {
      const syncApi = getAdapters().syncApi;
      const res =
        kind === "pipeline"
          ? await syncApi.triggerPipeline()
          : await syncApi.triggerDelivery();
      // The engine answers at once. The run and its deliveries arrive as events.
      pushToast(
        res.message ?? (kind === "pipeline" ? "Pipeline run started" : "Delivery started"),
        res.ok ? "success" : "warning"
      );
    } catch (err) {
      pushToast(err instanceof Error ? err.message : "Trigger failed", "error");
    } finally {
      setTriggering(null);
    }
  };

  const countdown = computeCountdown(data?.next_run_at ?? null, nowMs);

  return (
    <div className="mx-auto max-w-7xl space-y-6">
      <div className="flex flex-col gap-4 sm:flex-row sm:items-end sm:justify-between">
        <div>
          <div className="flex items-center gap-2 text-[11px] font-medium tracking-[0.14em] text-[#FF5500] uppercase">
            <Activity className="h-3.5 w-3.5" />
            Sync Engine Schedule
          </div>
          <h1 className="mt-1 text-2xl font-bold tracking-tight text-[#F4F4F7]">
            Pipeline Activity
          </h1>
          <p className="mt-1 text-xs text-[#66667A]">
            Live stage status, manual run triggers, and historical sync runs.
          </p>
        </div>

        <button
          type="button"
          onClick={() => void loadActivity(true)}
          disabled={refreshing || loading}
          className="inline-flex items-center gap-1.5 rounded-lg border border-white/[0.08] bg-[#18181E] px-3 py-2 text-xs font-medium text-[#A1A1B2] hover:text-[#F4F4F7]"
        >
          <RefreshCw className={`h-3.5 w-3.5 ${refreshing ? "animate-spin text-[#FF5500]" : ""}`} />
          Refresh
        </button>
      </div>

      {!builtInEngine ? (
        <OfflineBanner />
      ) : (
        <>
          {engineStatus && engineStatus.errors.length > 0 && (
            <div
              role="alert"
              className="space-y-1 rounded-xl border border-[#F59E0B]/35 bg-[#F59E0B]/10 px-4 py-3 text-xs text-[#F4F4F7]"
            >
              {engineStatus.errors.map((engineProblem) => (
                <p key={engineProblem.code}>{engineProblem.message}</p>
              ))}
            </div>
          )}

          {/* Live Pipeline Banner */}
          <div
            className={`flex flex-col gap-4 rounded-xl border p-5 sm:flex-row sm:items-center sm:justify-between ${
              isRunning
                ? "border-[#60A5FA]/35 bg-[#151A24]"
                : "border-white/[0.08] bg-[#18181E]"
            }`}
          >
            <div className="flex items-center gap-3.5">
              <div
                className={`flex h-11 w-11 flex-shrink-0 items-center justify-center rounded-xl ${
                  isRunning
                    ? "bg-[#60A5FA]/15 text-[#60A5FA] ring-1 ring-[#60A5FA]/30"
                    : "bg-[#202028] text-[#A1A1B2]"
                }`}
              >
                {isRunning ? (
                  <Loader2 className="h-5 w-5 animate-spin" />
                ) : (
                  <Clock className="h-5 w-5" />
                )}
              </div>
              <div>
                <div className="flex items-center gap-2">
                  <span className="text-sm font-semibold text-[#F4F4F7]">
                    {isRunning ? "Pipeline Running" : "Pipeline Idle"}
                  </span>
                  <StatusBadge status={isRunning ? "running" : "idle"} labelOverride={`${isRunning ? "Active" : "Idle"} · ${updates}`} />
                </div>
                <p className="mt-1 text-xs text-[#A1A1B2]">
                  {isRunning
                    ? stage || "Processing sources & transfers..."
                    : data?.next_run_at
                      ? `Next scheduled run in ${countdown}`
                      : "Waiting for next scheduled run"}
                </p>
              </div>
            </div>

            <div className="flex flex-wrap items-center gap-2.5">
              <button
                type="button"
                disabled={triggering !== null}
                onClick={() => void handleTrigger("pipeline")}
                className="inline-flex items-center gap-1.5 rounded-lg bg-[#FF5500] px-4 py-2 text-xs font-semibold text-white shadow-lg shadow-[#FF5500]/20 transition-colors hover:bg-[#FF6B1A] disabled:opacity-50"
              >
                {triggering === "pipeline" ? (
                  <Loader2 className="h-3.5 w-3.5 animate-spin" />
                ) : (
                  <Play className="h-3.5 w-3.5 fill-current" />
                )}
                Run Pipeline Now
              </button>

              <button
                type="button"
                disabled={triggering !== null}
                onClick={() => void handleTrigger("delivery")}
                className="inline-flex items-center gap-1.5 rounded-lg border border-[#2DD4BF]/30 bg-[#2DD4BF]/10 px-4 py-2 text-xs font-semibold text-[#2DD4BF] transition-colors hover:bg-[#2DD4BF]/20 disabled:opacity-50"
              >
                {triggering === "delivery" ? (
                  <Loader2 className="h-3.5 w-3.5 animate-spin" />
                ) : (
                  <FolderSync className="h-3.5 w-3.5" />
                )}
                Deliver Now
              </button>
            </div>
          </div>

          {/* 3 KPI Metric Cards */}
          <div className="grid grid-cols-1 gap-4 sm:grid-cols-3">
            <div className="rounded-xl border border-white/[0.07] bg-[#18181E] p-4">
              <div className="flex items-center justify-between">
                <span className="text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                  Next Run
                </span>
                <Clock className="h-4 w-4 text-[#60A5FA]" />
              </div>
              <p className="mt-2 font-mono text-2xl font-bold text-[#60A5FA] tabular-nums">
                {countdown}
              </p>
              <p className="mt-0.5 text-[11px] text-[#66667A]">until scheduled execution</p>
            </div>

            <div className="rounded-xl border border-white/[0.07] bg-[#18181E] p-4">
              <div className="flex items-center justify-between">
                <span className="text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                  Daily Schedule
                </span>
                <CalendarClock className="h-4 w-4 text-[#FF6B1A]" />
              </div>
              <p className="mt-2 font-mono text-2xl font-bold text-[#FF6B1A] tabular-nums">
                {data?.scheduled_time ?? "00:00"}
              </p>
              <p className="mt-0.5 text-[11px] text-[#66667A]">24-hour local timezone</p>
            </div>

            <div className="rounded-xl border border-white/[0.07] bg-[#18181E] p-4">
              <div className="flex items-center justify-between">
                <span className="text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                  Last Run
                </span>
                <CheckCircle2 className="h-4 w-4 text-[#2DD4BF]" />
              </div>
              <p className="mt-2 font-mono text-2xl font-bold text-[#2DD4BF] tabular-nums">
                {data?.last_run ? formatRunDuration(data.last_run.duration_secs) : "—"}
              </p>
              <p className="mt-0.5 text-[11px] text-[#66667A]">
                {data?.last_run
                  ? `Run #${data.last_run.run_number} · ${data.last_run.status}`
                  : "No runs recorded yet"}
              </p>
            </div>
          </div>

          {error && (
            <div className="rounded-xl border border-[#F43F5E]/30 bg-[#F43F5E]/10 px-4 py-3 text-xs text-[#FB7185]">
              {error}
            </div>
          )}

          {/* Run History Table */}
          {loading ? (
            <div className="flex items-center justify-center py-20">
              <Loader2 className="h-6 w-6 animate-spin text-[#FF5500]" />
            </div>
          ) : !data || data.runs.length === 0 ? (
            <div className="rounded-xl border border-dashed border-white/[0.1] bg-[#18181E]/50 px-6 py-16 text-center">
              <Activity className="mx-auto h-9 w-9 text-[#66667A]" />
              <p className="mt-3 text-sm font-medium text-[#F4F4F7]">No pipeline runs yet</p>
              <p className="mt-1 text-xs text-[#66667A]">
                Click &ldquo;Run Pipeline Now&rdquo; above or wait for the next scheduled window.
              </p>
            </div>
          ) : (
            <div className="overflow-x-auto rounded-xl border border-white/[0.08] bg-[#18181E]">
              <table className="w-full border-collapse text-left">
                <thead>
                  <tr className="border-b border-white/[0.07] bg-[#121216] text-[10px] font-semibold tracking-wider text-[#66667A] uppercase">
                    <th className="px-4 py-3">Run</th>
                    <th className="px-4 py-3">Summary</th>
                    <th className="px-4 py-3">Started</th>
                    <th className="px-4 py-3">Duration</th>
                    <th className="px-4 py-3 text-right">New</th>
                    <th className="px-4 py-3 text-right">Queued</th>
                    <th className="px-4 py-3 text-right">Delivered</th>
                    <th className="px-4 py-3">Status</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-white/[0.05]">
                  {data.runs.map((run) => (
                    <tr key={run.id} className="transition-colors hover:bg-[#202028]">
                      <td className="px-4 py-3 font-mono text-xs font-semibold text-[#F4F4F7] tabular-nums">
                        #{run.run_number}
                      </td>
                      <td
                        className={`max-w-md px-4 py-3 text-xs ${
                          HEADLINE_CLASS[run.headline_level ?? "info"] ?? "text-[#A1A1B2]"
                        }`}
                      >
                        {run.headline || "—"}
                      </td>
                      <td className="px-4 py-3 font-mono text-xs text-[#A1A1B2] tabular-nums">
                        {formatEngineTime(run.started_at)}
                      </td>
                      <td className="px-4 py-3 font-mono text-xs text-[#A1A1B2] tabular-nums">
                        {formatRunDuration(run.duration_secs)}
                      </td>
                      <td className="px-4 py-3 text-right font-mono text-xs text-[#A1A1B2] tabular-nums">
                        {run.new_songs ?? 0}
                      </td>
                      <td className="px-4 py-3 text-right font-mono text-xs text-[#A1A1B2] tabular-nums">
                        {run.downloads_queued ?? 0}
                      </td>
                      <td className="px-4 py-3 text-right font-mono text-xs font-semibold text-[#2DD4BF] tabular-nums">
                        {run.delivered ?? 0}
                      </td>
                      <td className="px-4 py-3">
                        <StatusBadge status={run.status} />
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </>
      )}
    </div>
  );
}
