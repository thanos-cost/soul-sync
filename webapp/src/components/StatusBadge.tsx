interface BadgeStyle {
  bg: string;
  text: string;
  dot: string;
  ring: string;
  label?: string;
  pulse?: boolean;
}

const STATUS_STYLES: Record<string, BadgeStyle> = {
  delivered: {
    bg: "bg-[#2DD4BF]/12",
    text: "text-[#2DD4BF]",
    dot: "bg-[#2DD4BF]",
    ring: "ring-[#2DD4BF]/25",
  },
  downloaded: {
    bg: "bg-[#2DD4BF]/12",
    text: "text-[#2DD4BF]",
    dot: "bg-[#2DD4BF]",
    ring: "ring-[#2DD4BF]/25",
  },
  upgraded: {
    bg: "bg-[#2DD4BF]/15",
    text: "text-[#2DD4BF]",
    dot: "bg-[#2DD4BF]",
    ring: "ring-[#2DD4BF]/30",
    label: "Upgraded FLAC",
  },
  completed: {
    bg: "bg-[#2DD4BF]/12",
    text: "text-[#2DD4BF]",
    dot: "bg-[#2DD4BF]",
    ring: "ring-[#2DD4BF]/25",
  },
  downloading: {
    bg: "bg-[#60A5FA]/14",
    text: "text-[#60A5FA]",
    dot: "bg-[#60A5FA]",
    ring: "ring-[#60A5FA]/25",
    pulse: true,
  },
  running: {
    bg: "bg-[#60A5FA]/14",
    text: "text-[#60A5FA]",
    dot: "bg-[#60A5FA]",
    ring: "ring-[#60A5FA]/25",
    pulse: true,
  },
  searching: {
    bg: "bg-[#FF5500]/14",
    text: "text-[#FF6B1A]",
    dot: "bg-[#FF5500]",
    ring: "ring-[#FF5500]/25",
    pulse: true,
  },
  queued: {
    bg: "bg-[#F59E0B]/14",
    text: "text-[#F59E0B]",
    dot: "bg-[#F59E0B]",
    ring: "ring-[#F59E0B]/25",
  },
  pending: {
    bg: "bg-[#F59E0B]/14",
    text: "text-[#F59E0B]",
    dot: "bg-[#F59E0B]",
    ring: "ring-[#F59E0B]/25",
  },
  upgrade_queued: {
    bg: "bg-[#FF5500]/14",
    text: "text-[#FF6B1A]",
    dot: "bg-[#FF5500]",
    ring: "ring-[#FF5500]/25",
    label: "Upgrade Queued",
  },
  stalled: {
    bg: "bg-[#F59E0B]/14",
    text: "text-[#F59E0B]",
    dot: "bg-[#F59E0B]",
    ring: "ring-[#F59E0B]/25",
  },
  not_found: {
    bg: "bg-[#F43F5E]/14",
    text: "text-[#FB7185]",
    dot: "bg-[#F43F5E]",
    ring: "ring-[#F43F5E]/25",
  },
  no_match: {
    bg: "bg-[#F43F5E]/14",
    text: "text-[#FB7185]",
    dot: "bg-[#F43F5E]",
    ring: "ring-[#F43F5E]/25",
  },
  stalled_waiting: {
    bg: "bg-[#F43F5E]/14",
    text: "text-[#FB7185]",
    dot: "bg-[#F43F5E]",
    ring: "ring-[#F43F5E]/25",
    label: "Stalled Waiting",
  },
  failed: {
    bg: "bg-[#F43F5E]/14",
    text: "text-[#FB7185]",
    dot: "bg-[#F43F5E]",
    ring: "ring-[#F43F5E]/25",
  },
  missing: {
    bg: "bg-[#F43F5E]/14",
    text: "text-[#FB7185]",
    dot: "bg-[#F43F5E]",
    ring: "ring-[#F43F5E]/25",
    label: "Missing File",
  },
  new: {
    bg: "bg-white/[0.06]",
    text: "text-[#A1A1B2]",
    dot: "bg-[#66667A]",
    ring: "ring-white/[0.08]",
  },
  removed: {
    bg: "bg-white/[0.04]",
    text: "text-[#66667A]",
    dot: "bg-[#66667A]",
    ring: "ring-white/[0.06]",
  },
};

function formatStatusLabel(status: string): string {
  return status
    .replace(/_/g, " ")
    .replace(/\b\w/g, (c) => c.toUpperCase());
}

export function StatusBadge({
  status,
  labelOverride,
}: {
  status: string;
  labelOverride?: string;
}) {
  const key = (status || "unknown").toLowerCase();
  const style = STATUS_STYLES[key] ?? {
    bg: "bg-white/[0.06]",
    text: "text-[#A1A1B2]",
    dot: "bg-[#66667A]",
    ring: "ring-white/[0.08]",
  };

  return (
    <span
      className={`inline-flex items-center gap-1.5 rounded-md px-2 py-0.5 text-[11px] font-medium ring-1 ring-inset whitespace-nowrap ${style.bg} ${style.text} ${style.ring}`}
    >
      <span
        className={`h-1.5 w-1.5 rounded-full ${style.dot} ${
          style.pulse ? "animate-pulse" : ""
        }`}
      />
      {labelOverride ?? style.label ?? formatStatusLabel(status)}
    </span>
  );
}
