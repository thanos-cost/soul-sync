import { formatSongStatusNote } from "./songStatusNote.mts";
const note = { kind: "album_file_retry", failed_files: 1, retry: 1, retry_limit: 3, not_before: "2026-12-07T13:00:00Z" } as const;
console.log(formatSongStatusNote(note as any, Date.parse("2026-12-07T16:00:00Z")));
