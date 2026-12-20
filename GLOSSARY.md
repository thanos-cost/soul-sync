# SoulSync

SoulSync downloads the tracks of followed playlists into a local music library, and its desktop app plays and organizes that library. This glossary covers the library, the desktop app's key, BPM, custom tag and folder tools, the sync engine terms those tools touch, and how the desktop app runs in the menu bar.

## Language

### Library

**Library**:
Every audio file under the configured library roots, as the desktop app shows it.
_Avoid_: collection, SSD

**Library root**:
One of the configured top folders of the library: the dest root, which the sync engine delivers into, and the optional share root, an explicit second folder that excludes the dest root when it contains it.
_Avoid_: root folder, music folder

**Dest sentinel**:
The `.soulsync-dest` file inside a dest root that records that root's unique volume identifier. The app adopts an existing dest sentinel without overwriting it and writes a new one when the file is absent.
_Avoid_: marker file, SSD sentinel, volume marker

**Dest available**:
The state of a configured dest root when its volume is mounted and its dest sentinel carries the identifier recorded in the settings store. Delivery and dest root scans run only while dest available is true.
_Avoid_: SSD mounted, drive mounted

**Folder**:
A directory inside a library root, including an empty one. Every folder is a playlist.
_Avoid_: directory

**Playlist**:
The tracks inside one folder and its subfolders, shown as a list. The interface copy calls playlists "crates".
_Avoid_: crate

**Loose tracks**:
The playlist of tracks that sit directly in a library root instead of in a folder below it.

**Folder tree**:
All folders of the configured library roots, nested as they are on disk, including empty folders.

**Track**:
One audio file of the library as the app shows it, with its file metadata, key, BPM and custom tags.
_Avoid_: song

**Queue**:
The player's Up Next list of tracks.
_Avoid_: playlist, when meaning the Up Next list

**Stream view**:
The playlist layout with one large row per track that shows cover art and a waveform.

**Table view**:
The compact playlist layout with one row per track and one column per field.

**Scan**:
One walk of the library roots in which the app reads every audio file and folder and relinks moved files.
_Avoid_: sync, refresh, index

### Identity

**File ID**:
The app's own lasting identity for one audio file. It survives moves, folder renames, scans and library root changes.
_Avoid_: inode

**Track ID**:
The public identifier of a track, derived from its library root and its path inside that root. A move or folder rename gives the track a new track ID. A song has its own song ID, which is not a track ID.

**Folder ID**:
The public identifier of a folder and of its playlist, derived from its library root and its path inside that root. A folder rename gives that folder and every folder inside it a new folder ID.
_Avoid_: playlist ID

**Relink**:
Reattaching a file ID to a file found at a new path, matched by the same inode and byte size.
_Avoid_: rematch, reattach

**Vanished file**:
A file the app knows whose path was missing the last time its library root was scanned. It keeps its custom tags and analysis results in case a later scan relinks it.
_Avoid_: deleted file, missing track

**Live file**:
A file the app knows that is not a vanished file. A delivery registers its placed file as a live file, and a scan keeps that file ID.

**ID alias**:
A link from a track ID or folder ID that a move or folder rename replaced to the ID that replaced it, kept while the app runs.
_Avoid_: redirect

**App database**:
The desktop app's own durable record of file IDs, custom tags, analysis results, the settings store and the sync engine's records, stored in the data folder. It is separate from the files.
_Avoid_: library cache, songs database

**Data folder**:
The durable folder that holds the app database and the secret file. By default it is the app's Application Support folder. `SOULSYNC_DATA_DIR` overrides it and puts the caches in its `caches` subfolder.
_Avoid_: app folder, data directory, config folder

### Settings and secrets

**Settings store**:
The persistent configuration store inside the app database that holds library roots and app settings.
_Avoid_: config file, config.json, preferences

**Secret store**:
The private credential store in the data folder that holds Soulseek, slskd, Anthropic, Discogs and Spotify credentials and tokens.
_Avoid_: keychain, env file, .env, credentials cache

**Provider secret seeder**:
The `seed_provider_secrets` Cargo example and its `provider_seed` module, which copy the Anthropic key, the Discogs token and the Spotify client ID, client secret and refresh token from a `.env` file and a Spotify cache file into a test data folder's secret store. It never writes Soulseek credentials, and the desktop app never runs it.
_Avoid_: secret importer, credential copier

### Files on disk

**File metadata**:
Everything a file carries besides its audio: its file tags and cover art, plus macOS data such as Finder tags, Finder comments, label colors and birth time.

**File tag**:
A metadata field stored inside an audio file, such as title, artist, key or BPM.
_Avoid_: tag, ID3 tag

**Finder tag**:
A macOS color label stored with a file outside its audio data. It is part of the file metadata and is not a custom tag.
_Avoid_: tag

**Move**:
Relocating a track's file into another folder on the same volume while keeping its bytes and file metadata. The track leaves its old playlist and joins the new folder's playlist.
_Avoid_: copy, transfer, relocate

**Move to Trash**:
Sending a track's file to the macOS Trash from its row. The track leaves every playlist, and its file ID becomes a vanished file that keeps its custom tags and analysis results, so a Put Back from the Trash relinks it on the next scan.
_Avoid_: delete, remove

**Folder rename**:
Giving a folder a new name in place. Every track inside it gets a new path and a new track ID.

**Finder pane**:
The right-side panel of the desktop app that shows the folder tree, takes dropped tracks, and creates and renames folders.
_Avoid_: Finder, file browser, sidebar

### Key and BPM

**Camelot key**:
A key code from 1A to 12B, where the number is the position on the Camelot wheel, A means minor and B means major.
_Avoid_: key code, harmonic key, Mixed In Key notation

**Open Key**:
Traktor's key notation from 1m to 12d, where m means minor and d means major. Open Key 1 is Camelot 8.

**Musical key notation**:
A key spelled with note names, such as "Abm", "G# minor" or "B m".
_Avoid_: classic notation, standard notation

**Key tag**:
The file tag that holds a track's key, in any notation.

**BPM tag**:
The file tag that holds a track's tempo in beats per minute.

**Empty field**:
A key tag or BPM tag that is absent or blank, or a BPM tag that holds 0. Key text the app cannot parse is not an empty field.

**Detected key**:
The Camelot key the app's analysis found for a file.
_Avoid_: analyzed key, estimated key, computed key

**Detected BPM**:
The tempo the app's analysis found for a file.
_Avoid_: analyzed BPM, estimated BPM

**Value source**:
Whether the key or BPM the app shows for a track came from its file tag or from analysis.

**Analysis**:
One decode of a file's audio that produces its detected key and detected BPM.
_Avoid_: harmonic analysis, detection, scan

**Analysis backlog**:
The files that still need analysis.
_Avoid_: analysis queue

**Fill-empty write**:
Writing a detected key or detected BPM into a file only where that field is an empty field.
_Avoid_: retag, tag write, overwrite

**Playback pin**:
The file the player streamed most recently. Fill-empty writes skip it.

### Custom tags

**Custom tag**:
A label the user creates and attaches to tracks, stored only in the app database and never in files.
_Avoid_: tag, label, genre

**Tag colour**:
The one colour of the app's eight palette colours that a custom tag shows in. A new custom tag takes the palette colour the fewest custom tags use, unless the user picks one.
_Avoid_: tag color, label color

**Tag catalog**:
The set of all custom tags.
_Avoid_: tag list

**Tag bar**:
The strip at the top of the track views that lists every custom tag and holds the tag filter.

**Tag filter**:
The custom tags selected in the tag bar. A track matches when it has any of them.
_Avoid_: tag search

**Tag filter scope**:
The tracks the tag filter searches: "This view", meaning the open playlist or library root, or "Library", meaning every track in the configured library roots.
_Avoid_: global filter

### Sync engine

**Sync engine**:
The in-app subsystem that downloads tracks for each source and delivers them into the dest root.
_Avoid_: automator, local backend, sync service

**Source**:
A remote playlist or list that the sync engine follows and delivers into one source folder.
_Avoid_: feed, subscription

**Source folder**:
The folder directly under the dest root that a source delivers into. The sync engine's records follow a folder rename of it.

**Delivery**:
The sync engine placing a downloaded track or album into the dest root. It goes into a source folder, unless an upgrade puts it where the replaced MP3 is.

**Upgrade**:
Replacing a delivered MP3 with a FLAC download of the same recording. The sync engine puts the FLAC where the MP3 is now and gives it the MP3's custom tags. When the MP3 has left the dest root or sits in `Unsorted` or a `YYYY-MM` folder, the sync engine keeps the MP3 and puts the FLAC in the source folder.
_Avoid_: FLAC replacement

**Built-in engine**:
The setting that turns the sync engine on or off inside the desktop app. A new data folder starts with it off.
_Avoid_: native engine, local engine, internal engine

**Engine status**:
The live state of the sync engine. It reports whether the built-in engine is enabled, the helper state, any active run, and any refusal or error.
_Avoid_: health status, sync status

**slskd helper**:
The bundled slskd process that the desktop app supervises for the sync engine's Soulseek connection and transfers.
_Avoid_: slskd sidecar, slskd daemon, slskd service

**yt-dlp helper**:
The managed yt-dlp executable in the data folder that the sync engine updates and runs to list YouTube playlists.
_Avoid_: yt-dlp sidecar, yt-dlp binary, youtube-dl

**yt-dlp executable**:
The `yt-dlp_macos` file inside one version folder of the yt-dlp helper, which the sync engine runs. Code names its path with "executable".
_Avoid_: binary, yt-dlp binary

**Provider client**:
The HTTP client the sync engine uses to call one provider: Anthropic, Discogs, Spotify, oEmbed or GitHub Releases. The desktop app builds each provider client on first use or when the built-in engine starts, never at launch, and reports one that fails to build in the engine status.
_Avoid_: API client, provider SDK

**Live window**:
A brief period with the installed app stopped so a test app can log in to a Soulseek account. Only one live window is open at a time.
_Avoid_: maintenance window, test window

**Song**:
One track or album entry the sync engine tracks through its download lifecycle, from source entry to delivery. It is distinct from a library track, which is an audio file on disk.
_Avoid_: library track, file

**Membership**:
One source listing one song. Each membership has its own delivery status.
_Avoid_: source link, song link

**Delivery record**:
What the sync engine keeps about an audio file it delivered for a membership: its file ID and the byte size it had at delivery. A delivered album has one for each audio file.
_Avoid_: delivery log, delivery history

**Fan-out**:
Delivering an already delivered song to another membership of that song, from the file the library already holds.
_Avoid_: replication, cross-delivery

**Adoption**:
A delivery taking a file already in the target folder as its delivered file instead of writing a second one.
_Avoid_: takeover, file reuse

**Staging folder**:
The folder where the slskd helper writes finished downloads before delivery: `<data folder>/slskd/downloads`, or the `engine.download_dir` setting when it is set. `slskd.yml` names it as `directories.downloads`, and the sync engine reads the same folder, both resolved once per engine start. slskd's `incomplete` folder stays `<data folder>/slskd/incomplete`. The sync engine deletes a file in these folders only after its delivery commits, when its transfer did not complete, or when it is an abandoned staged file, from ADR-0005. Outside them it deletes only its own files in the dest root, such as an upgrade's replaced MP3 or a delivery temp file.
_Avoid_: temp folder, scratch folder

**Staged binding**:
The sync engine's record that one file in a staging folder is the download of one transfer it enqueued, named by peer, remote path and size. Songs that share the transfer share the binding.
_Avoid_: file claim, staging link, ownership record

**Abandoned staged file**:
A file in a staging folder whose staged binding every song and album released at least 7 days ago, which still has the bound size and was last written no later than 2 s after it was bound and more than 2 s before the release. A file no staged binding names is never an abandoned staged file.
_Avoid_: orphan file, stale download

**Delivered staging**:
The staged files that one committed delivery recorded as delivered. Only that commit can name them, and the staging delete rule deletes a file for a delivery only when the file is among them.
_Avoid_: delivery receipt, commit token

**Delivery temp file**:
The `.soulsync.tmp.*` file or folder that delivery writes beside its target in the dest root before it renames it into place. It never lies in a staging folder.
_Avoid_: engine temp file, temp download

**Pipeline run**:
One pass of the sync engine over every enabled source: sync sources, the login wait, search, poll transfers, deliver, clean up. Each run has one row in `pipeline_runs`.
_Avoid_: job, sync job

**Login wait**:
The wait until slskd reports logged in on two checks in a row, 5 s apart. Every pipeline run waits this way after its source sync, and again when a search, browse or enqueue fails while slskd is logged out, then tries that song once more. Only the second try's outcome counts, and a second failure is a song failure. Each wait lasts at most 3 minutes, and a run still waiting then skips the rest of its searches and its transfer poll. The scheduler waits the same way after a wake, a resume or a launch that owes a catch-up run.

**Song failure**:
One song or album in a pipeline run whose search, browse or enqueue failed without stopping its search loop. A failure that starts a login wait is not one, since that song is tried again. It gives the run a warning headline that counts the failures, where any other run error gives the error headline.
_Avoid_: failed song

**Catch-up run**:
The one pipeline run that stands in for the scheduled times missed while the Mac slept, the engine was paused or the app was closed. It starts after the wake, resume or launch, once slskd has reported logged in on two checks a few seconds apart.
_Avoid_: makeup run, missed-run retry

**Pause**:
The user's request, from the tray menu, that the sync engine behaves as if the Mac slept. The run in progress ends `interrupted` and runs again after the resume, and scheduled runs, catch-up runs and transfer polling hold. Resume behaves like a wake. A run asked for during a pause waits for the resume. A pause lives in memory, so quitting or switching the built-in engine off ends it. Code calls it `Scheduler::set_paused`, and `EngineStatus` reports it as `paused`.
_Avoid_: stop, suspend, disable

**Active time**:
Time that counts toward a download's stall limit: only time while the sync engine runs and slskd reports logged in, at most one poll interval per poll tick. Sleep, pause, quit and outages add none.
_Avoid_: stall time, elapsed time

**Album file retry**:
The sync engine downloading one failed file of a downloading album again from the same peer, at least 1 hour after that file last failed. Each file gets up to 3 before the album resets. It is distinct from Retry, the user's action that sends a song back to `new`.
_Avoid_: re-download, transfer retry

**Search gate**:
The one pacing point every slskd search of the sync engine passes through, manual or automated: one search at a time, two starts at least 2 s apart, and a bounded retry when slskd answers 429. Code calls it `SearchGate`.
_Avoid_: search lock, start gate, rate limiter

**Owned search**:
A search the sync engine started on slskd and has not deleted yet. The sync engine deletes it after reading its results, when the search is abandoned, and in the sweep at the end of a pipeline run or at shutdown.
_Avoid_: tracked search, orphan search

### Desktop app

**Menu bar app**:
The desktop app's mode of running with its icon in the macOS menu bar and its window closed. Closing the window leaves the app, the sync engine and the slskd helper running, and the tray menu is the way back in.
_Avoid_: background app, daemon, tray app

**Tray menu**:
The menu of the app's menu bar icon, with Open SoulSync, Run now, Pause or Resume, and Quit SoulSync. Run now and Pause are disabled while the built-in engine is off.
_Avoid_: status menu, dock menu, menu bar menu

**Background launch**:
Starting the desktop app with its menu bar icon and no window, either with the `--background` argument or because macOS opened the app at login. A background launch of an app that already runs changes nothing.
_Avoid_: hidden launch, silent start, headless launch

**Open at login**:
The setting that makes macOS start the desktop app as a background launch each time the user logs in to the Mac. It is off by default, and macOS may ask the user to approve it in System Settings.
_Avoid_: autostart, launch at login, startup item

**Playback state report**:
The page's message to the desktop app of what the player is doing: playing, paused, stopped or ended. The app trusts the latest report to decide whether a closed window is hidden, so the music goes on, or destroyed, so its memory is freed.
_Avoid_: playback event, player status

**Onboarding**:
The first-run view that replaces the app shell until the user finishes it. It walks through the Soulseek account, the library folders, the optional keys and a note on port forwarding. It shows only while the settings store has no dest root and no recorded completion.
_Avoid_: setup wizard, first-run wizard, welcome screen

### Cutover

**Legacy setup**:
The earlier three-container Docker setup (slskd, automator, and dashboard) that preceded the standalone desktop app. The importer reads its `songs.db` and `.env`.
_Avoid_: sync stack, earlier setup, old sync setup, earlier sync services

**Cutover**:
The one-time migration from the legacy Docker setup to the built-in sync engine: backups, a dry run of the importer on copies, stopping the legacy setup, running the importer on the real files, and verifying a full pipeline run in `engine.log`.
_Avoid_: switchover, go-live

**Importer**:
The `soulsync import` command that carries the sources, songs, memberships, delivery records, pipeline runs, secrets and engine settings of the legacy setup into the app database. It reads that setup's `songs.db` read-only, refuses while an app instance or engine data could conflict, and turns on the built-in engine last.
_Avoid_: migrator, migration tool, sync import

**Reset engine data**:
The `soulsync reset-engine-data` command that deletes every row of the sync engine's tables and turns the built-in engine off, so the importer can run on a data folder that holds engine data. It keeps library files, custom tags, analysis, library roots and the secret file.
_Avoid_: wipe, clear engine, factory reset
