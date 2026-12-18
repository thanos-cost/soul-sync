import { BookOpen } from "lucide-react";
import { StatusBadge } from "../components/StatusBadge";

interface GlossaryGroup {
  title: string;
  entries: Array<{ status: string; meaning: string }>;
}

const GROUPS: GlossaryGroup[] = [
  {
    title: "Normal Pipeline Flow",
    entries: [
      { status: "new", meaning: "Song ingested into the database, waiting to be searched on Soulseek." },
      { status: "searching", meaning: "Actively querying peers on the Soulseek network." },
      { status: "queued", meaning: "Download enqueued with a Soulseek peer, awaiting transfer slot." },
      { status: "downloading", meaning: "Active track or album folder transfer in progress." },
      { status: "downloaded", meaning: "File completed into the staging folder, awaiting delivery into the dest root." },
      { status: "delivered", meaning: "Verified and moved into its source folder in the dest root." },
    ],
  },
  {
    title: "Lossless Upgrades",
    entries: [
      { status: "upgrade_queued", meaning: "FLAC replacement enqueued for an existing MP3 track." },
      { status: "upgraded", meaning: "Verified FLAC delivered across all active playlists and old MP3 safely removed." },
    ],
  },
  {
    title: "Needs Attention",
    entries: [
      { status: "not_found", meaning: "No results returned on Soulseek after trying all query variants." },
      { status: "no_match", meaning: "Peers returned files, but none satisfied quality or filename filters." },
      { status: "stalled", meaning: "Transfer stalled without progress; pipeline will try an alternative peer." },
      { status: "stalled_waiting", meaning: "Transfer stalled and all automatic alternative peers were exhausted." },
      { status: "missing", meaning: "Previously delivered track or playlist copy is missing on disk." },
    ],
  },
  {
    title: "Archive",
    entries: [
      { status: "removed", meaning: "Hidden from Downloads or removed from source playlist — kept in history." },
    ],
  },
];

export function GlossaryPage() {
  return (
    <div className="mx-auto max-w-3xl space-y-6">
      <div>
        <div className="flex items-center gap-2 text-[11px] font-medium tracking-[0.14em] text-[#FF5500] uppercase">
          <BookOpen className="h-3.5 w-3.5" />
          Reference
        </div>
        <h1 className="mt-1 text-2xl font-bold tracking-tight text-[#F4F4F7]">
          Status Glossary
        </h1>
        <p className="mt-1 text-xs text-[#66667A]">
          Every status a track, album, or playlist membership can hold in SoulSync v2.
        </p>
      </div>

      {GROUPS.map((group) => (
        <section key={group.title} className="space-y-2">
          <h2 className="text-[11px] font-semibold tracking-wider text-[#66667A] uppercase">
            {group.title}
          </h2>
          <div className="overflow-hidden rounded-xl border border-white/[0.08] bg-[#18181E]">
            <table className="w-full border-collapse text-left">
              <tbody className="divide-y divide-white/[0.05]">
                {group.entries.map((entry) => (
                  <tr key={entry.status}>
                    <td className="w-44 px-4 py-3">
                      <StatusBadge status={entry.status} />
                    </td>
                    <td className="px-4 py-3 text-xs leading-relaxed text-[#A1A1B2]">
                      {entry.meaning}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      ))}
    </div>
  );
}
