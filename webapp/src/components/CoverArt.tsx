import { useEffect, useMemo, useState } from "react";
import { getAdapters } from "../adapters";
import { hashString } from "../utils/format";

// In-memory artwork URL cache for current session only (never persisted to localStorage).
const artworkUrlMemo = new Map<string, string | null>();

const PALETTES: ReadonlyArray<[string, string, string]> = [
  ["#1A1412", "#FF5500", "#FFB38A"],
  ["#101A1B", "#2DD4BF", "#99F6E4"],
  ["#1A1624", "#A78BFA", "#FF5500"],
  ["#1E1714", "#F59E0B", "#2DD4BF"],
  ["#141923", "#60A5FA", "#F472B6"],
  ["#1B1419", "#FB7185", "#FBBF24"],
  ["#131C18", "#34D399", "#F97316"],
  ["#1D1A16", "#E879F9", "#2DD4BF"],
];

function VinylLabelSvg({ seed, className }: { seed: string; className?: string }) {
  const { bg, accent, secondary, variant, angle } = useMemo(() => {
    const h = hashString(seed || "soulsync");
    const pal = PALETTES[h % PALETTES.length];
    return {
      bg: pal[0],
      accent: pal[1],
      secondary: pal[2],
      variant: (h >>> 4) % 3,
      angle: ((h >>> 8) % 6) * 30,
    };
  }, [seed]);

  return (
    <svg
      viewBox="0 0 120 120"
      className={className}
      aria-hidden="true"
      xmlns="http://www.w3.org/2000/svg"
    >
      <rect width="120" height="120" fill={bg} />
      {variant === 0 && (
        <>
          <circle cx="60" cy="60" r="46" fill="#0C0C0E" stroke="rgba(255,255,255,0.08)" strokeWidth="1" />
          <circle cx="60" cy="60" r="37" fill="none" stroke="rgba(255,255,255,0.06)" strokeWidth="0.9" />
          <circle cx="60" cy="60" r="28" fill="none" stroke="rgba(255,255,255,0.06)" strokeWidth="0.9" />
          <circle cx="60" cy="60" r="18" fill={accent} />
          <path d={`M60 42 A18 18 0 0 1 78 60 L60 60 Z`} fill={secondary} opacity="0.55" />
          <circle cx="60" cy="60" r="3.5" fill="#0C0C0E" />
        </>
      )}
      {variant === 1 && (
        <>
          <g transform={`rotate(${angle} 60 60)`}>
            <rect x="-10" y="18" width="140" height="16" fill={accent} opacity="0.85" />
            <rect x="-10" y="42" width="140" height="6" fill={secondary} opacity="0.5" />
            <rect x="-10" y="88" width="140" height="12" fill="rgba(255,255,255,0.07)" />
          </g>
          <circle cx="60" cy="60" r="22" fill="#0C0C0E" stroke="rgba(255,255,255,0.12)" strokeWidth="1" />
          <circle cx="60" cy="60" r="7" fill={accent} />
          <circle cx="60" cy="60" r="2" fill="#0C0C0E" />
        </>
      )}
      {variant === 2 && (
        <>
          <polygon points="0,120 120,24 120,120" fill={accent} opacity="0.22" />
          <polygon points="0,0 88,0 0,88" fill={secondary} opacity="0.14" />
          <circle cx="60" cy="60" r="34" fill="none" stroke={accent} strokeWidth="2.5" opacity="0.75" />
          <circle cx="60" cy="60" r="22" fill="none" stroke={secondary} strokeWidth="1.2" opacity="0.55" />
          <circle cx="60" cy="60" r="8" fill={accent} />
          <circle cx="60" cy="60" r="2.5" fill="#0C0C0E" />
        </>
      )}
    </svg>
  );
}

export interface CoverArtProps {
  trackId?: string;
  hasArtwork?: boolean;
  seed: string;
  alt?: string;
  className?: string;
  spinning?: boolean;
}

export function CoverArt({
  trackId,
  hasArtwork = false,
  seed,
  alt = "",
  className = "h-12 w-12 rounded-md",
  spinning = false,
}: CoverArtProps) {
  const [url, setUrl] = useState<string | null>(() => {
    if (!trackId || !hasArtwork) return null;
    return artworkUrlMemo.get(trackId) ?? null;
  });
  const [failed, setFailed] = useState(false);

  useEffect(() => {
    setFailed(false);
    if (!trackId || !hasArtwork) {
      setUrl(null);
      return;
    }
    if (artworkUrlMemo.has(trackId)) {
      setUrl(artworkUrlMemo.get(trackId) ?? null);
      return;
    }
    let cancelled = false;
    void getAdapters()
      .library.getArtworkUrl(trackId)
      .then((resolved) => {
        artworkUrlMemo.set(trackId, resolved);
        if (!cancelled) setUrl(resolved);
      })
      .catch(() => {
        artworkUrlMemo.set(trackId, null);
        if (!cancelled) setUrl(null);
      });
    return () => {
      cancelled = true;
    };
  }, [hasArtwork, trackId]);

  if (url && !failed) {
    return (
      <div
        className={`relative overflow-hidden bg-[#18181E] ring-1 ring-white/[0.08] flex-shrink-0 ${className}`}
      >
        <img
          src={url}
          alt={alt}
          loading="lazy"
          decoding="async"
          onError={() => setFailed(true)}
          className={`h-full w-full object-cover ${spinning ? "vinyl-spin rounded-full" : ""}`}
        />
      </div>
    );
  }

  return (
    <div
      className={`relative overflow-hidden bg-[#18181E] ring-1 ring-white/[0.08] flex-shrink-0 ${className}`}
    >
      <VinylLabelSvg
        seed={seed}
        className={`h-full w-full ${spinning ? "vinyl-spin" : ""}`}
      />
    </div>
  );
}

export interface MosaicCoverProps {
  trackIds: string[];
  seed: string;
  className?: string;
}

export function MosaicCover({
  trackIds,
  seed,
  className = "aspect-square w-full rounded-lg",
}: MosaicCoverProps) {
  const uniqueIds = useMemo(
    () => Array.from(new Set(trackIds.filter(Boolean))).slice(0, 4),
    [trackIds]
  );

  if (uniqueIds.length === 0) {
    return (
      <div
        className={`relative overflow-hidden bg-[#18181E] ring-1 ring-white/[0.08] ${className}`}
      >
        <VinylLabelSvg seed={seed} className="h-full w-full" />
      </div>
    );
  }

  if (uniqueIds.length === 1) {
    return (
      <CoverArt
        trackId={uniqueIds[0]}
        hasArtwork
        seed={seed}
        className={className}
      />
    );
  }

  const cells =
    uniqueIds.length >= 4
      ? uniqueIds.slice(0, 4)
      : [
          uniqueIds[0],
          uniqueIds[1],
          uniqueIds[2] ?? uniqueIds[1],
          uniqueIds[3] ?? uniqueIds[0],
        ];

  return (
    <div
      className={`relative grid grid-cols-2 grid-rows-2 gap-px overflow-hidden bg-[#0C0C0E] ring-1 ring-white/[0.08] ${className}`}
    >
      {cells.map((tid, idx) => (
        <CoverArt
          key={`${tid}-${idx}`}
          trackId={tid}
          hasArtwork
          seed={`${seed}-${idx}`}
          className="h-full w-full rounded-none ring-0"
        />
      ))}
    </div>
  );
}
