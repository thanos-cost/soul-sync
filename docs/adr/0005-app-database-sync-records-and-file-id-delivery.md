# The app database holds the sync engine's records, and delivery records point at file IDs

One desktop app process now owns both the library and the sync engine, from ADR-0004. The sync engine therefore keeps its sources, songs, memberships, delivery records and run history in the app database, beside file IDs, custom tags and analysis results. A delivery record names a delivered audio file by its file ID and keeps the byte size the file had at delivery. The sync stack instead records a delivered file by path and compares files by byte size, so a move, a folder rename or a fill-empty write leaves it acting on wrong records. With one database, delivery can register a placed file in the library and write its delivery record in one transaction. The owner approved this decision on 2026-12-06. The tables already exist in `crates/soulsync-sync/src/migrations.rs`, and Phase 5 applies the rules below to them.

## Rules that follow

These rules come from the Phase 5 spec. They bind the sync engine. The sync stack keeps `songs.db` and its own rules until cutover.

### What a delivery record holds

- For a track, the membership holds `delivered_file_id` and `delivered_size`, beside the path at delivery time in `delivered_path`.
- For an album, `delivered_album_files(song_id, source_pk, file_id, rel_in_album, delivered_size)` holds one row for each audio file. The membership keeps the album folder's path at delivery time. `rel_in_album` keeps disc subfolders such as `CD1/`. Non-audio files such as `cover.jpg`, `.cue` and `.log` have no file ID.
- `delivered_size` may be empty, for an imported file with no known size.

### Committing a delivery

- Delivery registers each placed audio file in the library with `register_file`, in the same app database transaction that writes the delivery record. An upgrade copies the custom tags of one replaced MP3 in that transaction too: the first delivered membership's file in an active source. When the upgrade replaces more MP3s, it copies each one's custom tags in its own transaction after the commit, and a failed copy keeps that MP3.
- `register_file` returns the live file ID when the path has a live row, and updates that row's inode, byte size and modified time. When a vanished file holds the path, `register_file` parks that row first, because `files.abs_path` is unique. The parked row keeps its custom tags.
- Final placement uses `renamex_np(RENAME_EXCL)`, so delivery never replaces a file that already holds the target name.
- Delivery deletes staging files and an upgraded MP3 only after the transaction commits.
- An album's first delivery copies only the files its own `album_files` rows name, and deletes only those files from staging. slskd stages every finished file in `<downloads>/<last remote folder>`, so two albums whose remote folders share their last name, such as two "Greatest Hits", share one staging folder. A file that no row of the album names is never copied or deleted, and the staging folder stays while it holds one.
- After the commit, delivery asks for a rescan of the dest root, so the Listen view updates and analysis picks up the file.
- No database lock is held across a file copy, from `CODING_STANDARDS.md` rule 3.

### Deleting staged files

Three rounds of review each found one more way to delete a finished download from staging, because each delete site guessed from slskd's current row which song owned a file. The engine now records that fact. When a poll records a download complete, the same transaction writes a staged binding: a `staged_bindings` row that names the staged file's path and the one transfer that wrote it, by peer, remote path and recorded size. A path is bound to at most one transfer. Two songs share one transfer when slskd skips the second enqueue of a file already in progress, and then they share its staged file and its binding.

A song or album holds a binding while it is in a kept status and its record names the binding's staged path or waits on the binding's transfer. The transitions that let go of a staged file release the binding in their own transaction once no song or album holds it: a reset to `new`, an album reset for retry, Retry, Remove, a delivery commit, and the return of an upgrade to its delivered MP3 when its staged file vanished. The release records the time on the engine's clock and the song that let go last. A song that binds the same file again clears the release and stamps the binding with the new time. An album file retry releases no binding and deletes no file, because the album stays `downloading` while its failed file waits.

slskd moves a finished download with `File.Move`, a rename that keeps the modification time of the download's last write (`FileService.cs:573` at slskd 0.26.2). The engine stamps a song's queue time and each binding's time on its own clock, stored to the second, so each comparison with a file's modification time allows a margin of 2 s. Two facts follow:

- A file at a transfer's finished location that was last written more than 2 s before the song was queued is an earlier transfer's download, whatever its name, size or binding. It is never bound to the song. A file an earlier attempt left, or a pair of files the engine could not tell apart, therefore never blocks a later download into the same folder.
- A file at a bound path that was last written more than 2 s after the binding, or that has another size than the binding recorded, is not the file the binding names. This holds for a binding of the song's own transfer too: the file is paired with the finished transfers like any unbound file. A stale binding, left when the engine stops between a delete and the binding update, never makes it deletable. Once no song or album holds the stale binding, the poll binds that file to its own transfer, and the same transaction drops the stale binding.

The sync engine deletes a file in `downloads/` or `incomplete/` only for one of these three reasons, each with its evidence:

- Delivered. Delivery copied the file into the library, and the commit that records the delivery succeeded. The file must be one that commit recorded: `songs.local_path` for a track or an upgrade, an `album_files.local_path` for an album. No other song in a kept status, and no `album_files` row of another album in a kept status, may record the same staged path, so the last delivery of a shared file deletes it.
- Unfinished. The slskd row of the same poll is the transfer the engine recorded for the song: its size equals the size recorded at enqueue, above 0. The row says the transfer did not complete, the file is shorter than that size, and no other song or album record names the same remote file.
- Abandoned. A staged binding names the file. Every song and album that held the binding released it, the release is at least 7 days old, the file still has the size the binding recorded, and the file was last written no later than 2 s after the binding and more than 2 s before the release. Inside a margin the engine cannot tell the bound file from a later download that slskd moved to the path after the release, so the margin keeps the file. One pipeline run deletes at most 20 such files and logs how many more it would have deleted.

A binding row goes when its file does: after a Delivered or Abandoned delete, or when delivery or the cleanup finds the file missing. The cleanup also drops a released binding whose path holds a file written after it, and keeps the file.

The engine keeps every other file. A file no binding names is never deleted, whatever the song records say: the owner's own files, the old stack's leftovers and the files of rows the Phase 6 importer brings in all stay. The engine logs their number once per launch, with the two staging folders and no file name, so the owner can clear them by hand. The folder a file lies in never decides whether the file is finished: slskd leaves a complete file in `incomplete/` when its move fails. A name never decides either. Delivery writes its temp files beside the target in the dest root, never in a staging folder, so the temp sweep skips both staging folders.

- `StagingIndex::delete` in `crates/soulsync-sync/src/staging/` is the only code that deletes a staged file. Each caller names its reason as a `StagedDelete` variant and passes the evidence: the `DeliveredStaging` that a delivery commit returns, the slskd row with the recorded size, or the path with the engine's clock time. The rule reads the bindings and song records itself.
- The repo invariant `no_file_delete_in_the_sync_crate_bypasses_the_staging_delete_rule` fails when sync crate code outside the staging module gains a file delete call.
- The pipeline's cleanup stage runs the Abandoned reason after it removes finished transfers from slskd. The owner's Remove cancels the song's transfers, deletes their partial files and releases the song's bindings, so a finished download goes 7 days later.
- While a song's sources are only disabled, the poller keeps the song's slskd rows listed. A finished row is the record that its transfer completed. Before this rule, the poller removed that row, and the complete file in `incomplete/` lost its only record.
- The Phase 5 spec asked for orphan staging cleanup by name. The rule above narrows it, and the spec was amended on 2026-12-08: the alternative, deleting every file no kept record names as the old stack does, deletes good files whenever a record is wrong or missing, such as after an import.

### Adoption and Retry

- A delivery that finds a file of the same name in the target folder adopts it when the byte sizes match.
- It also adopts the file when the file's file ID has a delivery record whose recorded size equals the incoming size. Any membership's record counts. This covers a file that a fill-empty write changed.
- Album adoption uses both rules for audio files and byte size alone for non-audio files.
- A file that fails both rules stays, and the delivery writes a ` (2)` name beside it, as `automator/delivery.py` does today.
- Retry keeps the old delivery records, file ID and recorded size included, so the next delivery can adopt the file. Only the next delivery replaces a record.
- Fan-out, upgrades and Play act only on memberships whose status is `delivered`.

### Fan-out

- Fan-out finds a delivered track through `delivered_file_id` and `files.abs_path`, and copies the file from where it now is.
- An album's current place is the common folder of its audio files after removing each `rel_in_album`.
- Album fan-out marks the membership `missing` when the audio files no longer resolve to one album folder under the dest root. It does the same when that folder is the dest root itself or a source folder.

### Upgrades

- When the MP3 still sits under the dest root and outside the legacy `Unsorted` and `YYYY-MM` folders, the FLAC goes where the MP3 is now and replaces it.
- Otherwise the FLAC goes to the source folder and the MP3 stays.
- In both cases the FLAC gets the MP3's custom tags, and the app queues analysis and a fill-empty write for it.

### Source folder renames

- Before the app renames a folder directly under the dest root, it asks the sync engine whether the new name is allowed. Subfolders and share root folders skip this check.
- The sync engine refuses a name that collides with the `folder_key` of any source, soft-deleted sources included. It also refuses the reserved names `Unsorted` and `YYYY-MM`.
- `soulsync-core` then renames the folder, and the sync engine updates the source's folder when the library change reaches it. `LibraryChange` gains a list of folder renames as `(root_key, old_rel_path, new_rel_path)`, because today it names a renamed folder only by folder ID.
- A startup reconcile repairs an update the sync engine missed. A source takes a new folder only when its recorded folder is gone, its delivered files now share one top-level folder directly under the dest root, and that folder passes the same name checks. It never takes a subfolder or a folder outside the dest root.
- While the built-in engine is off, neither the check nor the update runs.

## What happens to a delivery record

- A move in the app keeps the file ID, so the record stays valid and fan-out and upgrades follow the file.
- A folder rename in the app keeps every file ID inside the folder. The records stay valid. No rule rewrites `delivered_path`.
- A move or rename in macOS Finder reaches the record when a scan relinks the file by inode and byte size.
- A move out of the dest root leaves track fan-out working while a library root still holds the file. An upgrade puts the FLAC in the source folder and keeps the MP3. Album fan-out marks the membership `missing`.
- Move to Trash makes the file a vanished file, and the record keeps pointing at it. Fan-out from that record marks the new membership `missing`. A Put Back and a scan make the record work again.
- Trashing an MP3 does not stop its upgrade. The FLAC lands in the source folder with the vanished file's custom tags.
- A file copied to another volume, or moved in macOS Finder and edited before the next scan, vanishes under its old file ID, from ADR-0001. The record stays on that vanished file.
- An unavailable dest root pauses delivery, so unplugging its volume marks no membership `missing`.

## Delivery records at cutover

The Phase 6a importer turns the sync stack's records into delivery records. It reads `songs.db` and never changes it, so `songs.db` stays as the backup.

- It matches delivered tracks to file IDs through a scan, and matches album audio files into `delivered_album_files`.
- A delivery it cannot match, such as a file moved before cutover, stays `delivered` with no file ID and appears in the importer's report.
- An album file's recorded size is the Soulseek size in `album_files.size`. An album audio file with no unique `album_files` match follows the track rule.
- A track's recorded size is its current size when the app database has no fill-empty write for the file. A file counts as written when its analysis row has `fill_empty_write = 'done'`, or a non-empty `written_key` or `written_bpm`.
- For a written file the size stays empty, because `songs.db` keeps no delivered size for tracks and about half the library already had key and BPM written into it. With an empty size, adoption matches on the current size, as today.

## What ADR-0001 and the glossary still say

ADR-0001's decision stands. The app database gives each file a file ID, scans relink files, track IDs stay the public identifiers, file IDs never reach the webview, and the app never deletes vanished files. Delivery records now attach to file IDs as custom tags and analysis results do.

No sentence in ADR-0001's context states that the library and the sync records live in separate databases. The second sentence assumes it with the clause "a track ID is a hash of the path that the Python sync stack also computes". This ADR supersedes that assumption for the sync engine, which runs inside the app and names a delivered file by file ID. The clause stays true of the sync stack until Phase 6b removes it.

This ADR supersedes both sentences of the glossary's earlier "App database" entry:

- "The desktop app's own durable record of file IDs, custom tags, analysis results and the settings store, stored in the data folder." The record now also holds the sync engine's records.
- "It is separate from the files and from the sync stack's database." The app database stays separate from the files. Its definition no longer separates it from sync records. `songs.db` stays a different file that the sync stack writes until cutover.

## Considered options

- Delivery records keyed by path, as the sync stack keeps them. It needs no link to the library's tables. It loses because every move or folder rename leaves the records wrong: an upgrade puts the FLAC in the old folder, fan-out marks memberships `missing`, and the next delivery creates the renamed folder again. Matching by byte size alone also makes ` (2)` copies after a fill-empty write.
- A Rust sync engine with its own `songs.db`. The design note in `crates/soulsync-sync/src/migrations.rs` rejects it, because no transaction could cover both a delivery record and its `files` row, and WAL, backup and shutdown would need handling twice.
- A Python sidecar that keeps `songs.db`, option B in ADR-0004. It avoids porting the sync code. It loses because two databases cannot share a transaction, and file ID delivery records would need calls between processes. ADR-0004 records the rest of that choice.

## Consequences

- The risk of an upgraded FLAC arriving bare closes through the custom tag copy, new analysis and a fill-empty write. File tags that other tools wrote into the MP3, its Finder tags and its analysis result do not carry over.
- An upgrade that replaces an MP3 deletes it after the commit. The engine does not move it to the Trash, so the user has no Put Back.
- The risk of ` (2)` duplicates closes for a file with a recorded size. Three cases can still produce one after a fill-empty write: an imported file with an empty size, a copy the user made themselves, and a file placed just before a crash that stopped the commit.
- Adoption looks only for the same name in the target folder. A Retry after the user moved or renamed the file writes it again.
- The risk of records drifting after moves and folder renames closes for records read through file IDs. It stays open wherever code reads `delivered_path`, and wherever ADR-0001 loses the file ID.
- The risk of a silent overwrite of the user's file closes through `renamex_np(RENAME_EXCL)`. The delivery fails instead.
- Fan-out writes a new file with its own file ID. Only upgrades copy custom tags, so that file starts with none.
- Sync tables hold foreign keys to `files`, so the `sync` migrations run after the `core` migrations, and SQLite refuses to delete a referenced `files` row.
- Library writes and sync writes share one writer connection, so each waits for the other. Short transactions limit the wait, and commands that only read use `AppDb::read()`.

## Open points

These points were open when the decision was made. The Phase 5 tickets settled them.

The delivery work settled these points:

- A record whose file ID has a live row with nothing at its path, as after a move in macOS Finder that no scan has seen: fan-out leaves the new membership `pending` and asks for a dest rescan, so a later batch copies the file or marks the membership `missing` once the scan marks the file vanished. An upgrade treats such an MP3 as vanished: the FLAC goes to the source folder and the old file stays.
- A `delivered` membership with no file ID: fan-out marks the new membership `missing`, and an upgrade puts the FLAC in the source folder and keeps the old file. An imported album with no row for one of its audio files: album fan-out copies the whole album folder and registers every audio file in the copy.
- An upgrade keeps the old MP3 while any delivery record of any song points at its file ID, and before deleting it checks that the file at the old path still has the inode of that file ID's live row.
- A source folder may change only its letter case: the rename check allows it, and the source's `folder_name` follows.

Phase 5 settled the other open points:

- The startup reconcile runs in the scheduler's startup preparation, before any delivery, and does not wait for a scan. It reads `files.abs_path`, so a rename made in macOS Finder that no scan has seen leaves the source's folder unchanged until a later app start.
- A run that sleep interrupts runs again once the wake settles. This reverses the scheduler's first rule, "a run that sleep interrupts does not run again after wake", because sleep pauses the scheduler, and a paused run that never resumes leaves that day's songs unsearched. The scheduler saves the moment of the interruption as `engine.next_run_at`, so a quit before the rerun starts leaves the run owed. At the next launch, the scheduler's catch-up rule runs it: a run is owed when `engine.next_run_at` has passed and no run started after it, other than a run that sleep or a quit interrupted. A run cut short by a quit is not owed, because it saved the next day's time when it started.
- The engine never deletes a finished download because its song lost its sources. When every source of a song is deleted, the poller cancels the song's unfinished transfers and deletes their partial files in `incomplete/`. A song with no finished file goes back to `new`. A finished track, upgrade or album keeps its status and its staged files, and delivery places it once an enabled source holds it again. `engine.log` says once per song that the finished download is kept. An album with some files finished stays `downloading` with every `album_files` row, so it never completes with a file missing. Once a source holds that album again, its unfinished files have no transfer, and the album stall limit sends it back to `new` for a new search. When a song's sources are only disabled, nothing is cancelled or deleted. Python keeps such files too (`automator/delivery.py:746-759`), and the Phase 6 importer brings deleted and disabled sources across as they are, so the first run of the new engine must not delete what the old stack kept.
- Play on a source's page follows the file ID. `compute_library_ids` in `songs/store.rs` derives the track ID from the live `files.abs_path` of `delivered_file_id`, and an album's playlist ID from the live folder of its delivered album files. It falls back to `delivered_path` when the file ID is empty, its file vanished, or its path is outside the dest and share roots.
