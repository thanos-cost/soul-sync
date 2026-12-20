# A failed album file is retried from the same peer before the album resets

When one file of an album download failed, the sync engine reset the whole album: it cancelled the album's other transfers, marked the peer failed, sent the album back to `new` and searched again. The files that had finished lost their records, and the abandoned staged file rule deleted them 7 days later. On 2026-12-19 a peer delivered 3 of an album's 4 files, and the 4th failed 3 times in about 2 minutes, from an inactivity timeout, a transfer the remote side reported as failed, and a read failure at 85%. Those are network faults, not a missing or broken file, and slskd's own attempts gave the peer no time to recover. The sync engine now retries a failed album file from the same peer, up to 3 times per file, each retry at least 1 hour after that file's last failure by wall clock. The album stays `downloading` while a file waits, so its finished files keep their records and staged bindings. Only a file that fails after its third retry resets the album as before. Decided on 2026-12-20.

## Considered options

- Reset the album on the first failure, as before. A short fault on one file throws away every finished file and the peer that delivered them.
- After the retries, take only the missing file from another peer. slskd stages a download in a folder named after the peer's own folder, so that file would land in a second staging folder, with another rip's file names and tags. Delivery would have to join two folders into one album, and the album would mix two rips. This is left for a later decision.
- Keep the retry count and failure time in the transfer poll's memory. That needs no schema change, but a quit, a sleep or a crash would forget both, and the source detail page could not show them.
- A new album file status for a file that waits. SQLite would need a table rebuild to widen the status check, and every reader that treats `failed` as "this transfer did not finish" would need a second case. A `failed` row with a retry count says the same.

## Consequences

- Sync schema version 4 adds a retry count and a failure time to each album file. The change is additive, and existing rows read a count of 0 and no failure time. A failed row with no failure time counts from its queue time.
- An older build refuses a database at version 4, because its schema version is newer than the build knows. Going back to an older build means restoring a backup.
- A file's 3 retries take at least 3 hours, so an album whose file keeps failing stays `downloading` at least that long before it resets. The 7-day stall rule still resets an album that makes no byte progress.
- A manual search or a manual folder enqueue replaces the album's files, so their retry counts start again.
