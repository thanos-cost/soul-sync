import { formatSongStatusNote } from "./songStatusNote.mts";
const mk = (nb: string) => ({ kind: "album_file_retry", failed_files: 2, retry: 2, retry_limit: 3, not_before: nb });
const now = Date.parse("2026-12-19T21:30:00Z");
for (const nb of ["2026-12-19T21:42:00Z", "2026-12-19T22:15:00Z", "2026-12-20T01:00:00Z"]) console.log(nb, "=>", formatSongStatusNote(mk(nb) as any, now));
