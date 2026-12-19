<p align="center">
  <img src="docs/brand/icon.svg" width="128" height="128" alt="SoulSync icon">
</p>

# SoulSync

[![CI](https://github.com/thanos-cost/soul-sync/actions/workflows/ci.yml/badge.svg)](https://github.com/thanos-cost/soul-sync/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/thanos-cost/soul-sync)](https://github.com/thanos-cost/soul-sync/releases/latest)
[![License: AGPL v3](https://img.shields.io/badge/License-AGPL_v3-blue.svg)](LICENSE)
![Platform: macOS Apple Silicon](https://img.shields.io/badge/macOS-Apple_Silicon-black?logo=apple)

**Sync your playlists from Soulseek. Play, tag and sort your library by key and BPM.**

SoulSync is a macOS desktop app that keeps a music folder in sync with your playlists. It reads your YouTube playlists, Spotify playlists, Discogs collection and text file lists, finds each track on the Soulseek network, downloads the best quality on offer, and delivers it into your music folder. The same app plays that folder, detects each track's key and BPM, tags tracks with your own labels, and moves files between folders on disk.

Everything runs inside the app. The built-in engine does the syncing, and the app starts its own copy of slskd, the Soulseek client, as a child process. You need no Python and no terminal to run it.

SoulSync runs on macOS 13 or later, on Apple silicon. Download the latest `.dmg` from [GitHub Releases](https://github.com/thanos-cost/soul-sync/releases/latest), or build it from source with the steps in [Build the .dmg](#build-the-dmg).

![The library: a playlist with tags, key and BPM, the player and the folder pane](docs/screenshots/library.png)

## What it does

- Follows four kinds of source: YouTube playlists, Spotify playlists, Discogs collections and wantlists, and text files that list tracks or albums.
- Prefers FLAC, then other lossless formats, then MP3 at 320 kbps or better, then any other MP3, then any other audio.
- Replaces a delivered MP3 with a FLAC of the same recording when one turns up.
- Delivers each track or album into a folder named after its source, directly under your dest root.
- Runs once a day at a time you choose. After a sleep or a launch it makes up a missed run once slskd is logged in.
- Retries a song that no peer offered after a 7-day cooldown.
- Splits messy YouTube titles into artist and title with Claude Haiku when you give it an Anthropic API key, and with fixed rules when you do not.
- Plays the folder with waveforms and a queue.
- Detects the key and BPM of each file, shows the key on the Camelot wheel, and writes both into empty tag fields.
- Tags tracks with your own coloured custom tags, and filters a playlist or the whole library by them.
- Moves tracks between folders from the Finder pane, and the files move on disk.
- Keeps running in the menu bar after you close the window, so the daily run still happens.

## What you need

- A Mac with Apple silicon, running macOS 13 or later.
- A free [Soulseek](https://www.slsknet.org/) account. The app logs in to it from the built-in slskd. Soulseek allows one login per account at a time.
- Optional: an [Anthropic API key](https://console.anthropic.com/) for title parsing, a Spotify developer app for Spotify sources, and a [Discogs personal access token](https://www.discogs.com/settings/developers) for Discogs sources.

## Install

Download `SoulSync_<version>_aarch64.dmg` (and verify it with `SHA256SUMS.txt`) from [GitHub Releases](https://github.com/thanos-cost/soul-sync/releases/latest), or [build the `.dmg` from source](#build-the-dmg):

1. Open the `.dmg`.
2. Drag **SoulSync** into your **Applications** folder.
3. Open SoulSync from Applications. A fresh install shows the [first run](#first-run) window.

Prebuilt `.dmg` releases are ad-hoc signed and not notarized with an Apple Developer ID, so macOS Gatekeeper blocks the first open of a downloaded `.dmg`:

1. Open SoulSync from Applications. macOS blocks the open.
2. Open **System Settings**, then **Privacy & Security**.
3. Scroll to the security section and click **Open Anyway** next to SoulSync.
4. Confirm in the dialog that follows.

A `.dmg` that you build yourself on the same Mac carries no quarantine flag and opens without this step.

If your library sits on an external volume, the first open also asks once for access to removable volumes. Allow it, or SoulSync cannot read the library or deliver into it.

## Build the .dmg

To build the `.dmg` from source on an Apple silicon Mac, install the Xcode command line tools, cmake, Rust and Node, then run:

```bash
git clone https://github.com/thanos-cost/soul-sync.git
cd soul-sync
scripts/build-dmg.sh
```

`scripts/build-dmg.sh` stages the pinned slskd release, runs `npm ci` in `webapp` when `webapp/node_modules` is missing, builds the release app and the `.dmg`, and signs both ad hoc. The first build downloads slskd and compiles every dependency, which takes several minutes. Run `scripts/build-dmg.sh --help` for the full list of steps.

The script ends with the `.dmg` path and its sha256 on the last two lines. The `.dmg` lands in `target/release/bundle/dmg/`, named `SoulSync_<version>_aarch64.dmg`, and the app in `target/release/bundle/macos/SoulSync.app`. Set `CARGO_TARGET_DIR` to build under another folder, for example on an external drive. The script then downloads, builds and writes its result under that folder, and writes nowhere else.

The script checks its own result. To check by hand, run these two commands on the paths it printed:

```bash
codesign --verify --deep --strict target/release/bundle/macos/SoulSync.app
hdiutil verify target/release/bundle/dmg/SoulSync_<version>_aarch64.dmg
```

Each command exits 0 when its check passes. The script never installs the app, opens the `.dmg` or writes to `/Applications`.

## First run

A fresh install opens an onboarding window before anything else. Onboarding appears only when the settings store has no dest root and no recorded completion, so an app folder that already has a dest root never shows it. Each step saves through its own button, and you can change every choice later in **Settings**.

1. **Soulseek account.** Enter a Soulseek username and password, then click **Save and log in**. A username that Soulseek does not know yet registers the first time the app logs in with it. The step states the network's sharing etiquette and turns on the **Built-in engine** switch. You can continue while SoulSync logs in.
2. **Library folders.** Choose the library folder, which is the dest root that SoulSync delivers into. You can also choose a share folder and a downloads folder. Both are optional. The share folder is the share root in **Settings**.
3. **Optional keys.** Save an Anthropic key, a Discogs token or a Spotify app, or click **Skip**. The step needs the built-in engine on, which step 1 turned on.
4. **Port forwarding.** The step shows the Soulseek listen port and why to forward it. slskd reports no port reachability, so the step cannot say whether peers reach you. See [Sharing back](#sharing-back).

A closing screen then says SoulSync is set up. Click **Finish** to record that onboarding is done. The window counts that screen as step 5 of 5.

## Set up in Settings

Onboarding does steps 1 to 3 for you. To set up by hand, or to change a choice later:

1. Open **Settings**. Under **SoulSync Mac Desktop App**, choose a **dest root**. This is the folder that SoulSync delivers into. Choose a **share root** only if you keep a second folder that you want to share on Soulseek.
2. Under **Soulseek account**, save your Soulseek username and password.
3. Turn on the **Built-in engine** switch. The engine is off until you turn it on.
4. Wait until the engine status shows that slskd is logged in. While slskd starts or restarts, the status reads **Starting** or **Restarting** for up to about 8 minutes before it reads **Failed**. A missing slskd binary, ports the app cannot get, or rejected Soulseek credentials show at once, as **Refused** or **Failed**.
5. Set the daily run time under **Daily Pipeline Run Time**. The default is 00:00.

The app keeps your credentials in `secrets.json` in its data folder, with mode 0600. It never writes them to a log.

## Add sources

![Sources](docs/screenshots/dashboard-sources.png)

Open **Sources** and choose **Add Source**.

### YouTube

Paste a playlist URL. YouTube sources need no key. The app manages its own copy of yt-dlp in the data folder and updates it.

### Spotify

SoulSync lists tracks only for Spotify playlists that you own or collaborate on. Spotify apps in Development Mode cannot read other users' public playlists or Spotify's editorial playlists.

1. Create a free app in the [Spotify Developer Dashboard](https://developer.spotify.com/dashboard).
2. In the app's settings, add `http://127.0.0.1:8888/callback` as a Redirect URI.
3. Under **User Management**, add the email of your Spotify account.
4. In SoulSync, open **Settings**, find **External source accounts**, and save the app's Client ID and Client Secret.
5. Click **Connect Spotify** and sign in with your browser. If the browser does not come back to SoulSync, paste the address it stopped on into **Spotify redirect URL**.
6. Add your playlist as a source.

The token refreshes on its own after that.

### Discogs

1. Save your personal access token under **External source accounts** in **Settings**.
2. Add a source of type **Discogs Collection / Wantlist**, enter your Discogs username, and choose collection or wantlist.

### Text file

Use a text file for music that sits in no playlist.

1. Add a source of type **Text File List**.
2. Choose a mode. In track mode, write one song per line as `Artist - Title`. In album mode, write one album per line as `Artist - Album`.
3. Type or paste the list into the editor.

## Run it

The app syncs by itself at the daily time. **Sync source** on a source page lists its tracks at once, and the **Downloads** and **Activity** pages show transfers and runs as they happen. Click **Search** on any song to search Soulseek by hand. The results group by quality tier, and you can browse a peer's folders.

To start a run from a shell while the app runs:

```bash
/Applications/SoulSync.app/Contents/MacOS/soulsync run-now
```

### How a run works

A pipeline run passes over every enabled source in these stages:

1. Sync sources. Fetch the tracks of each source and parse their titles.
2. Reset retries. Put songs that failed more than 7 days ago back in the queue.
3. Search. Query Soulseek for FLAC upgrades of delivered MP3s, then for new tracks, then for albums. Pick the best match and ask slskd to download it.
4. Check downloads. Watch the downloads in slskd. A stalled download is queued again from another peer.
5. Deliver. Place each finished file in its source folder.
6. Clean up. Remove finished transfers from slskd and delete staged files that no song needs any more.

### Folder layout

Each source delivers into one folder directly under the dest root:

```
dest root/
├── My YouTube Playlist/
│   ├── Artist - Track.flac
│   └── Artist - Track.mp3
├── Jazz Spotify/
│   └── Artist - Track.flac
└── Vinyl Collection/          a Discogs source, delivered as albums
    ├── Miles Davis - Kind of Blue/
    │   ├── 01 - So What.flac
    │   └── 02 - Freddie Freeloader.flac
    └── Coltrane - A Love Supreme/
        └── ...
```

The dest root's volume must be mounted and carry its `.soulsync-dest` file. The app writes that file when the folder has none. While the volume is not mounted, delivery and dest root scans do not run.

## Menu bar

SoulSync is a menu bar app. Its icon sits in the menu bar whenever the app runs, with or without a window.

### Closing the window

Closing the window does not quit SoulSync. The engine, slskd and the daily run keep going, and the closed window gives its memory back.

- While music plays, closing the window hides it instead of destroying it, so the music keeps playing. SoulSync destroys the hidden window when playback stops, including a pause, and when the Up Next queue finishes. A track change inside the queue does not count as stopped.
- A destroyed window loses the Up Next queue. The queue is not saved.
- To get the window back, choose **Open SoulSync** in the tray menu, click the Dock icon, or open SoulSync again. The window returns on the route you left.
- **Cmd+Q** and **Quit SoulSync** quit the app.

### Tray menu

| Item | What it does |
|---|---|
| **Open SoulSync** | Shows the window, or creates it on the last route. |
| **Run now** | Starts a pipeline run. It is disabled while the built-in engine is off. |
| **Pause** or **Resume** | Holds the sync engine as if the Mac slept, or lets it go on. It is disabled while the built-in engine is off. |
| **Quit SoulSync** | Quits the app and stops its slskd, the same way `kill -TERM` does. |

A pause cancels the run in progress, which ends `interrupted` and runs again after you resume, and holds scheduled runs, catch-up runs and transfer polling. A run you ask for while paused waits for **Resume**. The engine status in **Settings** shows a **Paused** badge while the engine is paused. A pause lasts until you resume, quit or switch the built-in engine off.

### Dock icon

The setting **Hide the Dock icon while the window is closed** is off by default. In **Settings**, under **SoulSync Mac Desktop App**, turn it on to keep the Dock icon only while the window is open. SoulSync then also hides the icon after a `--background` launch.

### Open at login

The **Open at login** setting is off by default. In **Settings**, under **SoulSync Mac Desktop App**, turn it on to register SoulSync as a login item through macOS's `SMAppService`. The next time you log in to the Mac, SoulSync should start in the menu bar with no window. That rests on macOS marking the launch as a login item launch, which no test has confirmed yet. If the window opens at login, SoulSync did not find the mark. The app then works as after any other launch.

After that login, `logs/engine.log` in the app data folder shows the result, as long as the built-in engine is on. Next to the line `built-in engine starting` it reads `login launch: login item flag found` or `login launch: no login item flag, an ordinary launch`.

macOS may need your approval before the login item runs. **Settings** then reads **Waiting for approval** and shows **Open System Settings**, which opens **Login Items**. Allow SoulSync there.

### Start with no window

`soulsync --background` starts the app with the menu bar icon and no window. A second `--background` launch leaves a running app as it is. A launch without the flag opens the window of the running app. See [Command line](#command-line).

## Where the app keeps its data

The data folder is `~/Library/Application Support/com.soulsync.desktop/`. Set `SOULSYNC_DATA_DIR` to another folder to use that folder as the data folder instead. The caches then go in its `caches` subfolder.

| Path in the data folder | Holds |
|---|---|
| `library.db` | The app database: file identities, custom tags, analysis results, settings and the sync engine's records |
| `secrets.json` | Soulseek, Anthropic, Discogs and Spotify credentials and tokens, mode 0600 |
| `logs/engine.log` | One line for each engine event, and no secrets |
| `slskd/` | slskd's configuration, `downloads/` and `incomplete/` |

### Files the built-in engine keeps in its download folders

slskd writes downloads into `downloads/` and `incomplete/` under `slskd/` in the data folder. When the `engine.download_dir` setting is set, finished downloads go to that folder instead of `downloads/`. The engine deletes a file there only when it can prove the file is its own download: after delivering it, when its transfer failed, or 7 days after every song let go of it. It keeps every other file.

Once per launch, `logs/engine.log` has a line like this:

```
staged files no binding names, kept for the owner to clear by hand count=3 downloads=... incomplete=...
```

`count` is the number of files in the two folders that the engine never recorded as one of its downloads. They include your own files, files that the legacy setup left behind, files of songs that `soulsync import` brought over, two downloads the engine could not tell apart, and the partial files of downloads still running.

To clear them by hand:

1. Turn off the **Built-in engine** switch in **Settings**, or quit SoulSync, so no download is running.
2. In Finder, open the two folders and delete the files you do not want.

A song whose file you deleted downloads it again.

## Sharing back

Soulseek is a community built on sharing. The slskd helper shares your dest root and share root. For other users to download from you, forward the TCP port that **Settings** shows as **Listen port** on your router to your Mac's local IP. The default is 50300. A launch under `SOULSYNC_DATA_DIR` picks a free port instead. slskd reports no port reachability, so SoulSync cannot tell you whether the forwarding works.

## Command line

The binary is `SoulSync.app/Contents/MacOS/soulsync`. It starts the app only when you give it no arguments, the single argument `--background`, or the `-psn_<number>_<number>` argument that macOS adds to an app opened from Finder, alone or with `--background`. Any other argument names one of these commands or exits with status 2 and a usage message. `soulsync --help` is one such argument: it prints the usage and exits 2.

| Command | What it does |
|---|---|
| `soulsync --background` | Starts the app with the menu bar icon and no window. A second launch with the flag leaves a running app as it is. |
| `soulsync run-now [--data-dir <path>]` | Asks the running app to start a pipeline run. Exits 1 when no app runs for the data folder, the engine is off, or a run is under way. |
| `soulsync import --songs-db <path> --env <path> --spotify-cache <path>` | For users of the old Docker version only. Carries the sources, songs, delivery records, run history, secrets and settings of the legacy setup into the app database, then turns on the built-in engine. |
| `soulsync reset-engine-data` | Deletes every row of the sync engine's tables and turns the built-in engine off, so `import` can run again. It keeps library files, custom tags, analysis, library roots and `secrets.json`. |

`import` and `reset-engine-data` open no window and refuse to run while the app holds the data folder. Quit SoulSync first.

## If you moved from the legacy setup

This section matters only if you ran the old Docker version of SoulSync. New users can skip it.

The legacy setup ran three containers: slskd, automator and dashboard. Do not start them again. The app no longer checks for them, so a second slskd would log in to your Soulseek account beside the app's slskd, and Soulseek would drop one of the two logins. The `songs.db` and `.env` files of the legacy setup stay where they are, and `soulsync import` reads them without changing them.

## Tech stack

The items and versions below come from the `Cargo.toml` files, `webapp/package.json`, `crates/soulsync-core/vendor/` and `webapp/src-tauri/slskd-manifest.json`.

- **Languages.** Rust, edition 2021, for the app and the sync engine. TypeScript for the window. C++ for libKeyFinder and a small shim, `crates/soulsync-core/native/kf_shim.cpp`.
- **Desktop app.** Tauri 2 with its tray icon feature, `tauri-plugin-dialog` and `tauri-plugin-opener`. The `objc2` crates call macOS APIs: `NSWorkspace` sleep and wake notifications, `SMAppService` for **Open at login**, and the Trash.
- **Window.** React 19, React Router 7, Zustand 5 for state, Tailwind CSS 4, lucide-react icons, and `@tauri-apps/api` to call the Rust side.
- **Rust runtime and network.** tokio, reqwest with rustls for HTTPS, and axum with tower-http for the local audio server.
- **Storage.** SQLite through rusqlite, with SQLite compiled in. serde and serde_json for JSON.
- **Audio.** symphonia decodes audio, lofty reads file tags, and rustfft computes the spectrum for BPM detection.
- **Key and BPM detection.** libKeyFinder 2.2.8 with FFTW 3.3.10 for key, built from the tarballs in `crates/soulsync-core/vendor/`. tempo-cnn's fcn model for BPM, run as ONNX by tract-onnx.
- **Helper programs.** slskd 0.26.2, the Soulseek client, which the app starts as a child process. yt-dlp, which the app downloads and runs to list YouTube playlists.
- **Logging.** tracing and tracing-subscriber.
- **Build.** Cargo, the cc and cmake crates for the native code, npm, Vite 6, the Tauri CLI, and the scripts in `scripts/`.
- **Tests.** Rust's built-in tests with tempfile, and Vitest with Testing Library and jsdom for the window.

## Architecture

SoulSync is one macOS process, the desktop app. It starts slskd as a child process, and it runs yt-dlp each time it reads a YouTube playlist.

```
SoulSync.app, one process
|
|  Window: React and TypeScript, shown by Tauri in a WebKit view
|     |                                    |
|     | Tauri commands and events          | audio and artwork over HTTP on 127.0.0.1
|     v                                    v
|  Desktop shell, webapp/src-tauri: window, menu bar, login item,
|  audio server, slskd supervisor, single-instance socket
|     |
|     +-- soulsync-core: library, app database, file tools, key and BPM analysis
|     +-- soulsync-sync: sources, scheduler, pipeline, transfers, delivery, importer
|            |                          |                       |
|            | HTTP on 127.0.0.1        | runs yt-dlp           | HTTPS
|            v                          v                       v
|         slskd child process        YouTube playlists       Spotify, Discogs, Anthropic,
|            |                                               YouTube oEmbed, GitHub releases
|            v
|         Soulseek network
```

### The window and the Rust side

Tauri 2 shows the React app in macOS's built-in WebKit view. The page asks the Rust side for data and actions through Tauri commands, in `webapp/src-tauri/src/commands.rs`. The Rust side pushes changes back as Tauri events, such as `library:changed`, `engine:status`, `sync:changed` and `downloads:progress`.

The page plays music with an HTML audio element. The audio comes from a small HTTP server inside the app, in `webapp/src-tauri/src/audio_server.rs`. It listens only on 127.0.0.1 on a random port, needs a token that changes every launch, and takes a track ID, never a file path.

### The two crates

- `crates/soulsync-core` holds the music library: scanning folders, file identities, custom tags, waveforms, and key and BPM analysis. It also owns the app database and the settings and secrets stores.
- `crates/soulsync-sync` holds the sync engine: the sources, the title parser, the slskd client, search, transfers, delivery, the pipeline, the scheduler, and the importer for the legacy setup. It depends on `soulsync-core`.

Neither crate depends on Tauri, so their tests run without a window. `webapp/src-tauri` is the desktop shell that ties both crates to the window. `crates/soulsync-test-support` holds helpers for tests only.

### The sync pipeline

`Pipeline` in `crates/soulsync-sync/src/pipeline/` owns the stage order of one run: sync sources, reset retries, search, check downloads, deliver, and clean up. [How a run works](#how-a-run-works) describes each stage. `Scheduler` decides when a run starts, and `Pipeline` decides what the run does.

### slskd

`scripts/build-dmg.sh` puts the slskd 0.26.2 binary inside the app bundle. When the **Built-in engine** switch is on, the desktop shell starts slskd as a child process. Before each start it writes `slskd.yml` into `slskd/` in the data folder, with no secrets in it, and passes the Soulseek credentials as environment variables. The supervisor in `webapp/src-tauri/src/slskd_supervisor/` watches slskd, restarts it after a crash, and reports its state as the engine status. The sync engine talks to slskd through slskd's HTTP API on 127.0.0.1. When SoulSync quits, it sends slskd `SIGTERM` and, after 10 seconds, `SIGKILL`.

### The app database

`library.db` in the data folder is a SQLite database in WAL mode. The app writes through one connection and reads through a second, read-only one. It holds file identities, custom tags, analysis results and settings, and the sync engine's sources, songs, delivery records and run history. A delivery record points at a file ID, so a delivered file keeps its record after a move or a rename. ADR-0001 and ADR-0005 explain this. A second database, `library_cache.db`, holds only rows the app can rebuild and lives in the macOS Caches folder, or in `caches` under a `SOULSYNC_DATA_DIR` folder. Credentials stay out of both databases, in `secrets.json`.

### The data folder

The data folder holds the app database, `secrets.json`, `logs/engine.log`, slskd's configuration and downloads, and the managed copy of yt-dlp. [Where the app keeps its data](#where-the-app-keeps-its-data) lists the paths.

### The scheduler and the menu bar

The scheduler runs on the sync engine's own tokio runtime. One loop starts every run: the daily run, a catch-up run after a launch or a wake, and each request from **Run now** in the menu bar, the **Activity** page, or `soulsync run-now`. Only one run happens at a time. Between runs, every 10 seconds, it checks downloads and delivers finished files. When the Mac sleeps, it cancels the work in progress. After a wake, it waits until slskd reports a login before it starts anything.

The menu bar icon keeps the process alive after you close the window, so the scheduler and slskd keep going. **Pause** holds the scheduler as a sleep does, and **Resume** releases it as a wake does. `soulsync run-now` and a second launch reach the running app through a Unix socket that `webapp/src-tauri/src/single_instance.rs` opens, one socket for each data folder.

`docs/adr/` records the decisions behind this shape. ADR-0004 explains why the engine lives inside the app.

## Development

```bash
scripts/check.sh
```

The script runs the Rust tests, `cargo fmt --check` and clippy, the vendored tarball check, and the frontend typecheck and Vitest suite. It runs `npm ci` in `webapp` when `node_modules` is missing, and prints one summary line for each suite.

```bash
cd webapp && npm run tauri:dev
```

This starts the app in dev mode with live reload. Run `scripts/prepare-slskd.sh` first. A debug build never registers a login item: **Open at login** keeps its state in memory there.

See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines and [SECURITY.md](SECURITY.md) for reporting vulnerabilities.

## License

Copyright 2026 Thanos Kostopoulos.

SoulSync is free software under the GNU Affero General Public License, version 3 only (AGPL-3.0-only). The full text is in [LICENSE](LICENSE).

- You may use, study, change and share SoulSync for any purpose.
- If you give a copy to anyone, changed or not, you must also give them its source code under the same license.
- If you change SoulSync and let other people use your version over a network, you must offer those people the source code of your version.
- SoulSync comes with no warranty.

The app includes libKeyFinder, FFTW and tempo-cnn, whose licenses set these terms. It also runs slskd and yt-dlp as separate programs. [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) lists each one with its license. ADR-0002 and ADR-0006 in `docs/adr/` record the decisions.
