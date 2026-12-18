//! Responsiveness benchmark: the player and the Finder pane must respond as they do today
//! while the engine runs a full pipeline.
//!
//! It measures, in alternating idle and active pairs, the latency of the three Finder pane reads
//! (`folder_tree`, `list_playlists`, `list_tracks`, each run on a blocking thread the way the
//! Tauri command does) and of HTTP `Range` reads from the real `EmbeddedAudioServer`. In an active
//! phase the real Phase 5 engine runs one full pipeline run on its utility-QoS `EngineRuntime`:
//! `Pipeline` over `TransfersService` and `DeliveryService`, a paced `InMemorySlskd` whose
//! simulated peer writes the staging files, real delivery copies with `full_fsync` and
//! `rename_exclusive`, `AppDb` transactions in WAL mode, and the shell's
//! `CoalescingRescanTrigger` rescanning the dest root through `LibraryState`.
//!
//! Everything lives in a fresh folder under `$CARGO_TARGET_DIR/tmp/` that the benchmark creates
//! and deletes. It makes no network call outside 127.0.0.1 and starts no slskd.
//!
//! ```text
//! CARGO_TARGET_DIR=/Volumes/External/cargo-targets/<name> \
//!   cargo run --release --example responsiveness_bench -- [--pairs 5] [--batch 8]
//! CARGO_TARGET_DIR=... cargo run --release --example responsiveness_bench -- --profile 20
//! ```
//!
//! `--profile <secs>` runs the separate profiling pass: one active window with macOS `sample`
//! attached to this process. It reports no gates. Exit codes: 0 every gate passed (or the
//! profiling pass finished), 1 the benchmark could not run, 2 a gate failed.

use std::collections::HashMap;
use std::fmt::{self, Display, Write as _};
use std::fs;
use std::io::Write as _;
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle as ThreadHandle;
use std::time::{Duration, Instant};

use soulsync_core::app_db::AppDb;
use soulsync_core::app_paths::{DestRootPath, ShareRootPath};
use soulsync_core::dest_sentinel::{adopt_or_create, SentinelOutcome};
use soulsync_core::events::IgnoringObserver;
use soulsync_core::library::LibraryState;
use soulsync_core::settings::SettingsStore;
use soulsync_desktop_lib::audio_server::EmbeddedAudioServer;
use soulsync_desktop_lib::engine_shell::{CoalescingRescanTrigger, DestRescan, DestRescanError};
use soulsync_sync::delivery::{DeliveryDeps, DeliveryService, LibraryRescanTrigger};
use soulsync_sync::events::{
    CoalescingSyncEventObserver, FakeSyncEventObserver, SyncEventObserver,
};
use soulsync_sync::pacing;
use soulsync_sync::slskd::{
    InMemorySlskd, PeerUsername, RemotePath, SearchFile, SearchGate, SearchResponse, Slskd,
    SlskdCall, TransferStep,
};
use soulsync_sync::songs::{SearchMode, SongLifecycle, SongRecord, SongStatus, SongStore};
use soulsync_sync::sources::{CreateSourceInput, SourceConfig, Sources};
use soulsync_sync::status::{EngineStatusStore, IgnoringEngineStatusObserver, SlskdHelperState};
use soulsync_sync::{
    CancelToken, Clock, EngineRuntime, Pipeline, PipelineDeps, PipelinePacingConfig,
    PipelineRunStatus, PipelineRunner, RunTrigger, StagingIndex, StagingRoot, SystemClock,
    TransferEnd, TransferState, TransfersDeps, TransfersService,
};

// ---------------------------------------------------------------------------------------------
// Workload numbers. Each one says what it stands for.
// ---------------------------------------------------------------------------------------------

/// Alternating idle and active pairs that must pass the load check.
const DEFAULT_PAIRS: usize = 5;
/// New songs per active run. The same number of the previous run's MP3s are upgraded to FLAC in
/// the same run, so one active run searches, downloads and delivers `2 * batch` files.
const DEFAULT_BATCH: usize = 8;
/// Bytes of one downloaded MP3: a 4-minute track at 320 kbit/s is about 9.6 MB.
const MP3_BYTES: u64 = 9_600_000;
/// Bytes of one downloaded FLAC: a 4-minute 16-bit stereo track is about 25 to 35 MB.
const FLAC_BYTES: u64 = 30_000_000;
/// How long the simulated peer takes before it starts writing a queued transfer. slskd writes the
/// file into `incomplete/` and moves it into `downloads/<folder>/` when it completes.
const PEER_START_DELAY: Duration = Duration::from_millis(500);
/// How long one simulated search waits for responses. The real search waits up to
/// `pacing::TRACK_SEARCH_TIMEOUT` (10 s); a shorter wait keeps each active window under a minute
/// while the `SearchGate` keeps its production gaps.
const SEARCH_RESPONSE_DELAY: Duration = Duration::from_secs(1);
/// Tick between the active window's follow-up polls after `run_once`, for transfers that complete
/// after the run's own poll. Production ticks every `pacing::ACTIVE_POLL_INTERVAL` (10 s); 1 s
/// polls more often, so it adds contention, and ends the window sooner.
const FOLLOW_UP_POLL: Duration = Duration::from_secs(1);
/// The active window fails gate 2 when its scripted work is not committed by then.
const ACTIVE_DEADLINE: Duration = Duration::from_secs(240);
/// One sampling round: the three Finder reads and one `Range` read, then a wait to the next tick.
const SAMPLE_TICK: Duration = Duration::from_millis(100);
/// Bytes of one player `Range` read.
const RANGE_BYTES: u64 = 256 * 1024;
/// The load gate: timed pairs start only under this 1-minute load average.
const LOAD_LIMIT: f64 = 4.0;
/// How long to wait for the load to fall under `LOAD_LIMIT` before a pair.
const LOAD_WAIT: Duration = Duration::from_secs(20 * 60);
/// Give up when this many pairs in a row fail the load check.
const MAX_LOAD_RETRIES: usize = 10;
/// Unmeasured idle sampling before the first pair.
const WARMUP_IDLE: Duration = Duration::from_secs(5);
/// Gate 4 ceilings.
const AUDIO_P95_CEILING_MS: f64 = 50.0;
const FINDER_P95_CEILING_MS: f64 = 100.0;

/// Seeded library: share folders of mixed formats, dest folders, and the player's tracks.
const SHARE_FOLDERS: usize = 12;
const TRACKS_PER_SHARE_FOLDER: usize = 24;
const SEED_TRACK_BYTES: usize = 1_000_000;
const DEST_FOLDERS: usize = 4;
const TRACKS_PER_DEST_FOLDER: usize = 10;
const PLAYER_FOLDER: &str = "Now Playing";
const PLAYER_TRACKS: usize = 4;
const PLAYER_TRACK_BYTES: usize = 24_000_000;

const PEER: &str = "bench peer";
const ARTISTS: [&str; 8] = [
    "Lumen Drift",
    "Coral Static",
    "Northern Vale",
    "Velvet Orbit",
    "Paper Lantern",
    "Glass Meridian",
    "Hollow Pines",
    "Quiet Engine",
];
const TITLE_WORDS: [&str; 12] = [
    "Amber", "Cobalt", "Harbor", "Ember", "Willow", "Granite", "Saffron", "Tidal", "Lattice",
    "Meadow", "Cinder", "Falcon",
];
/// With `TITLE_NOUNS`, gives 96 batches before a title repeats.
const TITLE_TIMES: [&str; 8] = [
    "Dawn", "Noon", "Dusk", "Midnight", "Winter", "Spring", "Summer", "Autumn",
];
const TITLE_NOUNS: [&str; 12] = [
    "Signal",
    "Shoreline",
    "Avenue",
    "Satellite",
    "Garden",
    "Canyon",
    "Mirror",
    "Lighthouse",
    "Thunder",
    "Compass",
    "Orchard",
    "Glacier",
];

// ---------------------------------------------------------------------------------------------
// Errors: the example's own type. It is not a crate interface.
// ---------------------------------------------------------------------------------------------

struct BenchError(String);

impl<E: Display> From<E> for BenchError {
    fn from(err: E) -> Self {
        Self(err.to_string())
    }
}

fn fail(message: impl Into<String>) -> BenchError {
    BenchError(message.into())
}

type BenchResult<T> = Result<T, BenchError>;

// ---------------------------------------------------------------------------------------------
// Statistics
// ---------------------------------------------------------------------------------------------

/// Latency summary of one operation in one phase, in milliseconds. Percentiles use the nearest
/// rank: the value at rank `ceil(p * n)` of the sorted samples.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Summary {
    samples: usize,
    median: f64,
    p95: f64,
    q1: f64,
    q3: f64,
    min: f64,
    max: f64,
}

impl Summary {
    fn iqr(&self) -> f64 {
        self.q3 - self.q1
    }
}

fn nearest_rank(sorted: &[f64], fraction: f64) -> f64 {
    let n = sorted.len();
    let rank = ((fraction * n as f64).ceil() as usize).clamp(1, n);
    sorted[rank - 1]
}

fn summarize(samples_ms: &[f64]) -> Option<Summary> {
    if samples_ms.is_empty() {
        return None;
    }
    let mut sorted = samples_ms.to_vec();
    sorted.sort_by(f64::total_cmp);
    Some(Summary {
        samples: sorted.len(),
        median: nearest_rank(&sorted, 0.5),
        p95: nearest_rank(&sorted, 0.95),
        q1: nearest_rank(&sorted, 0.25),
        q3: nearest_rank(&sorted, 0.75),
        min: sorted[0],
        max: sorted[sorted.len() - 1],
    })
}

/// Gate 3: the largest active median that still counts as "responds as today":
/// `max(2 x idle median, idle median + max(idle IQR, 10 ms))`.
fn regression_limit_ms(idle: &Summary) -> f64 {
    (2.0 * idle.median).max(idle.median + idle.iqr().max(10.0))
}

// ---------------------------------------------------------------------------------------------
// Generated audio files
// ---------------------------------------------------------------------------------------------

/// Deterministic pseudo-random bytes, so a `Range` read can be checked byte for byte.
fn noise(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        out.extend_from_slice(&state.to_le_bytes());
    }
    out.truncate(len);
    out
}

/// A 16-bit stereo 44.1 kHz PCM WAV file of exactly `len` bytes.
fn wav_bytes(len: usize, seed: u64) -> Vec<u8> {
    let data_len = len.saturating_sub(44);
    let mut out = Vec::with_capacity(len);
    out.extend_from_slice(b"RIFF");
    out.extend_from_slice(&((len.saturating_sub(8)) as u32).to_le_bytes());
    out.extend_from_slice(b"WAVEfmt ");
    out.extend_from_slice(&16u32.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&2u16.to_le_bytes());
    out.extend_from_slice(&44_100u32.to_le_bytes());
    out.extend_from_slice(&(44_100u32 * 4).to_le_bytes());
    out.extend_from_slice(&4u16.to_le_bytes());
    out.extend_from_slice(&16u16.to_le_bytes());
    out.extend_from_slice(b"data");
    out.extend_from_slice(&(data_len as u32).to_le_bytes());
    out.extend_from_slice(&noise(data_len, seed));
    out
}

/// An MPEG-1 Layer III file of exactly `len` bytes: 128 kbit/s 44.1 kHz frames of 417 bytes.
fn mp3_bytes(len: usize) -> Vec<u8> {
    const FRAME: usize = 417;
    let mut out = Vec::with_capacity(len);
    while out.len() + FRAME <= len {
        out.extend_from_slice(&[0xFF, 0xFB, 0x90, 0x00]);
        out.resize(out.len() + FRAME - 4, 0);
    }
    out.resize(len, 0);
    out
}

/// A FLAC file of exactly `len` bytes: `fLaC`, a STREAMINFO block for 4 minutes of 16-bit stereo
/// 44.1 kHz, then PADDING blocks.
fn flac_bytes(len: usize) -> Vec<u8> {
    const MAX_BLOCK: usize = 0x00FF_FFFF;
    let mut out = Vec::with_capacity(len);
    out.extend_from_slice(b"fLaC");
    out.push(0x00);
    out.extend_from_slice(&[0x00, 0x00, 34]);
    out.extend_from_slice(&4096u16.to_be_bytes());
    out.extend_from_slice(&4096u16.to_be_bytes());
    out.extend_from_slice(&[0; 6]);
    let total_samples: u64 = 44_100 * 240;
    let packed: u64 = (44_100u64 << 44) | (1u64 << 41) | (15u64 << 36) | total_samples;
    out.extend_from_slice(&packed.to_be_bytes());
    out.extend_from_slice(&[0; 16]);
    while out.len() < len {
        if len - out.len() < 4 {
            out.resize(len, 0);
            break;
        }
        let room = len - out.len() - 4;
        let block = room.min(MAX_BLOCK);
        let last = block == room;
        out.push(if last { 0x81 } else { 0x01 });
        out.extend_from_slice(&(block as u32).to_be_bytes()[1..]);
        out.resize(out.len() + block, 0);
    }
    out
}

fn audio_bytes(extension: &str, len: usize, seed: u64) -> Vec<u8> {
    match extension {
        "mp3" => mp3_bytes(len),
        "flac" => flac_bytes(len),
        _ => wav_bytes(len, seed),
    }
}

// ---------------------------------------------------------------------------------------------
// Machine load
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct LoadReading {
    load1: f64,
    uptime: String,
    cargo: usize,
    rustc: usize,
}

impl Display for LoadReading {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "load1 {:.2} (cargo {}, rustc {}) [{}]",
            self.load1, self.cargo, self.rustc, self.uptime
        )
    }
}

fn command_output(program: &str, args: &[&str]) -> String {
    Command::new(program)
        .args(args)
        .output()
        .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_string())
        .unwrap_or_default()
}

fn process_count(name: &str) -> usize {
    command_output("pgrep", &["-x", name]).lines().count()
}

fn read_load() -> BenchResult<LoadReading> {
    let raw = command_output("sysctl", &["-n", "vm.loadavg"]);
    let load1 = raw
        .trim_matches(|c| c == '{' || c == '}' || c == ' ')
        .split_whitespace()
        .next()
        .and_then(|value| value.parse::<f64>().ok())
        .ok_or_else(|| fail(format!("could not read the load average from {raw:?}")))?;
    Ok(LoadReading {
        load1,
        uptime: command_output("uptime", &[]),
        cargo: process_count("cargo"),
        rustc: process_count("rustc"),
    })
}

fn wait_for_low_load() -> BenchResult<LoadReading> {
    let start = Instant::now();
    loop {
        let reading = read_load()?;
        if reading.load1 < LOAD_LIMIT || start.elapsed() > LOAD_WAIT {
            return Ok(reading);
        }
        println!("  waiting for load1 < {LOAD_LIMIT}: {reading}");
        std::thread::sleep(Duration::from_secs(15));
    }
}

// ---------------------------------------------------------------------------------------------
// Workspace and seeded library
// ---------------------------------------------------------------------------------------------

struct Workspace {
    dir: tempfile::TempDir,
    data: PathBuf,
    share: PathBuf,
    dest: PathBuf,
    downloads: PathBuf,
    incomplete: PathBuf,
}

/// Refuse any folder outside `$CARGO_TARGET_DIR` or inside `~/Library`.
fn workspace() -> BenchResult<Workspace> {
    let target = std::env::var_os("CARGO_TARGET_DIR")
        .ok_or_else(|| fail("CARGO_TARGET_DIR must be set; the workspace goes under it"))?;
    let target = fs::canonicalize(PathBuf::from(target))?;
    let home_library = std::env::var_os("HOME").map(|home| PathBuf::from(home).join("Library"));
    if home_library
        .as_ref()
        .is_some_and(|bad| target.starts_with(bad))
    {
        return Err(fail(format!(
            "refusing CARGO_TARGET_DIR {} inside ~/Library",
            target.display()
        )));
    }
    let parent = target.join("tmp");
    fs::create_dir_all(&parent)?;
    let dir = tempfile::Builder::new()
        .prefix("responsiveness-bench-")
        .tempdir_in(&parent)?;
    let root = fs::canonicalize(dir.path())?;
    let share = root.join("library").join("MUSIC");
    let ws = Workspace {
        data: root.join("data"),
        dest: share.join("SoulseekSync"),
        share,
        downloads: root.join("slskd").join("downloads"),
        incomplete: root.join("slskd").join("incomplete"),
        dir,
    };
    for folder in [&ws.data, &ws.dest, &ws.downloads, &ws.incomplete] {
        fs::create_dir_all(folder)?;
    }
    Ok(ws)
}

struct SeededLibrary {
    files: usize,
    folders: usize,
    bytes: u64,
}

fn seed_library(ws: &Workspace) -> BenchResult<SeededLibrary> {
    let mut seeded = SeededLibrary {
        files: 0,
        folders: 0,
        bytes: 0,
    };
    let mut write = |path: PathBuf, bytes: Vec<u8>| -> BenchResult<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        seeded.bytes += bytes.len() as u64;
        seeded.files += 1;
        fs::write(path, bytes)?;
        Ok(())
    };
    let formats = ["wav", "mp3", "flac"];
    for folder in 0..SHARE_FOLDERS {
        let dir = ws.share.join(format!("Crate {folder:02}"));
        for track in 0..TRACKS_PER_SHARE_FOLDER {
            let ext = formats[track % formats.len()];
            let seed = (folder * 1000 + track) as u64;
            write(
                dir.join(format!("Seed Artist {folder} - Seed Track {track}.{ext}")),
                audio_bytes(ext, SEED_TRACK_BYTES, seed),
            )?;
        }
    }
    for folder in 0..DEST_FOLDERS {
        let dir = ws.dest.join(format!("Existing Crate {folder}"));
        for track in 0..TRACKS_PER_DEST_FOLDER {
            let ext = formats[track % formats.len()];
            let seed = (90_000 + folder * 1000 + track) as u64;
            write(
                dir.join(format!("Dest Artist {folder} - Dest Track {track}.{ext}")),
                audio_bytes(ext, SEED_TRACK_BYTES, seed),
            )?;
        }
    }
    for track in 0..PLAYER_TRACKS {
        write(
            ws.share
                .join(PLAYER_FOLDER)
                .join(format!("Player Artist - Long Track {track}.wav")),
            wav_bytes(PLAYER_TRACK_BYTES, 7_000 + track as u64),
        )?;
    }
    seeded.folders = SHARE_FOLDERS + DEST_FOLDERS + 1;
    Ok(seeded)
}

// ---------------------------------------------------------------------------------------------
// Dest rescans, timed: the shell's `CoalescingRescanTrigger` calls this instead of calling
// `LibraryState` directly, so the report can tell which samples overlapped a rescan.
// ---------------------------------------------------------------------------------------------

/// Start and end of each dest rescan.
type Spans = Vec<(Instant, Instant)>;

struct TimedRescan {
    library: Arc<LibraryState>,
    spans: Mutex<Spans>,
    in_flight: AtomicUsize,
    failures: AtomicUsize,
}

impl DestRescan for TimedRescan {
    fn rescan_dest(&self) -> Result<(), DestRescanError> {
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        let start = Instant::now();
        let result = self.library.rescan_dest();
        let end = Instant::now();
        if result.is_err() {
            self.failures.fetch_add(1, Ordering::SeqCst);
        }
        if let Ok(mut spans) = self.spans.lock() {
            spans.push((start, end));
        }
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        result
    }
}

impl TimedRescan {
    fn spans_between(&self, from: Instant, to: Instant) -> Spans {
        self.spans
            .lock()
            .map(|spans| {
                spans
                    .iter()
                    .copied()
                    .filter(|(start, end)| *end >= from && *start <= to)
                    .collect()
            })
            .unwrap_or_default()
    }

    fn last_end(&self) -> Option<Instant> {
        self.spans
            .lock()
            .ok()
            .and_then(|spans| spans.iter().map(|(_, end)| *end).max())
    }

    /// Wait until no dest rescan has run for `quiet`, so an idle phase does not start inside the
    /// tail of the previous active run.
    fn wait_until_quiet(&self, quiet: Duration, limit: Duration) {
        let start = Instant::now();
        while start.elapsed() < limit {
            let calm = self.in_flight.load(Ordering::SeqCst) == 0
                && self.last_end().is_none_or(|end| end.elapsed() >= quiet);
            if calm {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Simulated Soulseek peer: completes each queued transfer the way slskd 0.26.2 saves it.
// ---------------------------------------------------------------------------------------------

struct Peer {
    stop: Arc<AtomicBool>,
    completed: Arc<AtomicUsize>,
    errors: Arc<Mutex<Vec<String>>>,
    handle: Option<ThreadHandle<()>>,
}

impl Peer {
    fn start(slskd: Arc<InMemorySlskd>, downloads: PathBuf, incomplete: PathBuf) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let completed = Arc::new(AtomicUsize::new(0));
        let errors = Arc::new(Mutex::new(Vec::new()));
        let (thread_stop, thread_completed, thread_errors) = (
            Arc::clone(&stop),
            Arc::clone(&completed),
            Arc::clone(&errors),
        );
        let handle = std::thread::Builder::new()
            .name("bench-peer".to_string())
            .spawn(move || {
                let mut first_seen: HashMap<String, Instant> = HashMap::new();
                while !thread_stop.load(Ordering::SeqCst) {
                    let transfers = match slskd.active_transfers() {
                        Ok(transfers) => transfers,
                        Err(err) => {
                            push_error(&thread_errors, format!("active transfers: {err}"));
                            Vec::new()
                        }
                    };
                    for transfer in transfers {
                        let seen = *first_seen
                            .entry(transfer.id.to_string())
                            .or_insert_with(Instant::now);
                        if seen.elapsed() < PEER_START_DELAY {
                            continue;
                        }
                        let finished = stage_transfer(
                            &downloads,
                            &incomplete,
                            transfer.filename.as_str(),
                            transfer.size,
                        )
                        .and_then(|()| {
                            slskd
                                .drive_transfer(
                                    &transfer.id,
                                    TransferStep::State(TransferState::Completed(
                                        TransferEnd::Succeeded,
                                    )),
                                )
                                .map(|_| ())
                                .map_err(BenchError::from)
                        });
                        match finished {
                            Ok(()) => {
                                thread_completed.fetch_add(1, Ordering::SeqCst);
                            }
                            Err(err) => push_error(
                                &thread_errors,
                                format!("transfer {}: {}", transfer.filename.as_str(), err.0),
                            ),
                        }
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
            })
            .ok();
        if handle.is_none() {
            push_error(&errors, "could not start the peer thread".to_string());
        }
        Self {
            stop,
            completed,
            errors,
            handle,
        }
    }

    fn completed(&self) -> usize {
        self.completed.load(Ordering::SeqCst)
    }

    fn errors(&self) -> Vec<String> {
        self.errors.lock().map(|e| e.clone()).unwrap_or_default()
    }

    fn stop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn push_error(errors: &Mutex<Vec<String>>, message: String) {
    if let Ok(mut errors) = errors.lock() {
        errors.push(message);
    }
}

/// Write the file in 1 MiB chunks into `incomplete/`, then move it to
/// `<downloads>/<parent folder>/<name>` as slskd does when a transfer completes.
fn stage_transfer(downloads: &Path, incomplete: &Path, remote: &str, size: u64) -> BenchResult<()> {
    let mut parts = remote.rsplit('\\');
    let name = parts
        .next()
        .ok_or_else(|| fail("remote path has no name"))?;
    let folder = parts
        .next()
        .ok_or_else(|| fail("remote path has no folder"))?;
    let extension = name.rsplit('.').next().unwrap_or_default();
    let len = usize::try_from(size)?;
    let bytes = audio_bytes(extension, len, len as u64);
    let partial = incomplete.join(name);
    {
        let mut file = fs::File::create(&partial)?;
        for chunk in bytes.chunks(1 << 20) {
            file.write_all(chunk)?;
        }
    }
    let target_dir = downloads.join(folder);
    fs::create_dir_all(&target_dir)?;
    fs::rename(&partial, target_dir.join(name))?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Scripted pipeline work
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct ScriptedSong {
    artist: String,
    title: String,
}

impl ScriptedSong {
    fn line(&self) -> String {
        format!("{} - {}", self.artist, self.title)
    }

    fn album(&self) -> String {
        format!("{} Sessions", self.title)
    }

    fn remote(&self, extension: &str) -> String {
        format!(
            r"@@bench\Music\{}\{}\{} - {}.{extension}",
            self.artist,
            self.album(),
            self.artist,
            self.title
        )
    }
}

fn batch_songs(batch: usize, size: usize) -> Vec<ScriptedSong> {
    (0..size)
        .map(|i| ScriptedSong {
            artist: ARTISTS[i % ARTISTS.len()].to_string(),
            title: format!(
                "{} {} {}",
                TITLE_WORDS[i % TITLE_WORDS.len()],
                TITLE_NOUNS[batch % TITLE_NOUNS.len()],
                TITLE_TIMES[(batch / TITLE_NOUNS.len()) % TITLE_TIMES.len()]
            ),
        })
        .collect()
}

fn search_file(song: &ScriptedSong, extension: &str) -> BenchResult<SearchFile> {
    let lossless = extension == "flac";
    Ok(SearchFile {
        filename: RemotePath::new(song.remote(extension))?,
        size: if lossless { FLAC_BYTES } else { MP3_BYTES },
        extension: extension.to_string(),
        bit_rate: if lossless { None } else { Some(320) },
        bit_depth: if lossless { Some(16) } else { None },
        sample_rate: if lossless { Some(44_100) } else { None },
        length: Some(240),
        is_variable_bit_rate: Some(false),
        code: 1,
    })
}

/// Offer `new_songs` as MP3 and `upgrades` as FLAC to every search.
fn offer(
    slskd: &InMemorySlskd,
    new_songs: &[ScriptedSong],
    upgrades: &[ScriptedSong],
) -> BenchResult<()> {
    let mut files = Vec::new();
    for song in new_songs {
        files.push(search_file(song, "mp3")?);
    }
    for song in upgrades {
        files.push(search_file(song, "flac")?);
    }
    slskd.set_default_search_responses(vec![SearchResponse {
        username: PeerUsername::new(PEER)?,
        token: 1,
        has_free_upload_slot: true,
        upload_speed: 5_000_000,
        queue_length: 0,
        files,
        locked_file_count: 0,
    }])?;
    Ok(())
}

/// What one active window committed, checked in `AppDb` and on disk.
#[derive(Debug, Clone, Default)]
struct WorkProof {
    expected_new: usize,
    expected_upgrades: usize,
    searched: usize,
    transfers_completed: usize,
    delivered: usize,
    upgraded: usize,
    mp3s_removed: usize,
    run_status: String,
    headline: String,
    rescans: usize,
    failures: Vec<String>,
}

impl WorkProof {
    fn complete(&self) -> bool {
        self.failures.is_empty()
            && self.delivered == self.expected_new
            && self.upgraded == self.expected_upgrades
            && self.mp3s_removed == self.expected_upgrades
            && self.run_status == "Completed"
    }
}

/// Count the songs of `new_songs` committed as delivered MP3s and of `upgrades` committed as
/// FLACs with the MP3 gone, reading `SongStore` and the dest folder.
fn check_work(
    store: &SongStore,
    dest: &Path,
    new_songs: &[ScriptedSong],
    upgrades: &[ScriptedSong],
    proof: &mut WorkProof,
) -> BenchResult<()> {
    let delivered: HashMap<String, SongRecord> = store
        .get_songs_by_status(SongStatus::Delivered)?
        .into_iter()
        .map(|song| (song.title.clone(), song))
        .collect();
    let committed =
        |song: &ScriptedSong, extension: &str, size: u64| -> BenchResult<Option<PathBuf>> {
            let Some(record) = delivered.get(&song.title) else {
                return Ok(None);
            };
            // `delivered_path` is relative to the dest root.
            let Some(path) = record.delivered_path.as_ref().map(|rel| dest.join(rel)) else {
                return Ok(None);
            };
            let has_file_id = store
                .get_memberships(&record.source_id)?
                .iter()
                .any(|membership| membership.delivered_file_id.is_some());
            let on_disk = fs::metadata(&path)
                .map(|meta| meta.len() == size)
                .unwrap_or(false);
            let right_format = path.extension().and_then(|e| e.to_str()) == Some(extension);
            Ok((has_file_id && on_disk && right_format).then_some(path))
        };
    proof.delivered = 0;
    proof.upgraded = 0;
    proof.mp3s_removed = 0;
    for song in new_songs {
        if committed(song, "mp3", MP3_BYTES)?.is_some() {
            proof.delivered += 1;
        }
    }
    for song in upgrades {
        if let Some(flac) = committed(song, "flac", FLAC_BYTES)? {
            proof.upgraded += 1;
            if !flac.with_extension("mp3").exists() {
                proof.mp3s_removed += 1;
            }
        }
    }
    Ok(())
}

/// Where each scripted song stands, for a failed work proof.
fn describe_songs(
    store: &SongStore,
    dest: &Path,
    new_songs: &[ScriptedSong],
    upgrades: &[ScriptedSong],
) -> BenchResult<Vec<String>> {
    let mut lines = Vec::new();
    for song in new_songs.iter().chain(upgrades) {
        let record = store
            .get_songs_by_status(SongStatus::Delivered)?
            .into_iter()
            .chain(store.get_songs_by_status(SongStatus::Downloaded)?)
            .chain(store.get_songs_by_status(SongStatus::Queued)?)
            .chain(store.get_songs_by_status(SongStatus::UpgradeQueued)?)
            .chain(store.get_songs_by_status(SongStatus::New)?)
            .find(|record| record.title == song.title);
        let line = match record {
            Some(record) => {
                let size = record
                    .delivered_path
                    .as_ref()
                    .and_then(|rel| fs::metadata(dest.join(rel)).ok())
                    .map(|meta| meta.len());
                format!(
                    "{}: status {:?}, delivered_path {:?} ({size:?} bytes on disk)",
                    song.title, record.status, record.delivered_path
                )
            }
            None => format!("{}: no song row in the checked statuses", song.title),
        };
        lines.push(line);
    }
    Ok(lines)
}

// ---------------------------------------------------------------------------------------------
// Engine
// ---------------------------------------------------------------------------------------------

struct Engine {
    runtime: Arc<EngineRuntime>,
    pipeline: Pipeline,
    slskd: Arc<InMemorySlskd>,
    sources: Sources,
    store: SongStore,
}

fn build_engine(
    ws: &Workspace,
    db: &Arc<AppDb>,
    settings: &SettingsStore,
    rescan: Arc<dyn LibraryRescanTrigger>,
) -> BenchResult<Engine> {
    let runtime = Arc::new(EngineRuntime::new()?);
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let slskd = Arc::new(InMemorySlskd::with_clock(Arc::clone(&clock)));
    slskd.set_call_delay(SlskdCall::FinishSearch, Some(SEARCH_RESPONSE_DELAY));
    let engine_slskd: Arc<dyn Slskd> = slskd.clone();
    let store = SongStore::new(Arc::clone(db));
    let lifecycle = SongLifecycle::new(store.clone());
    let sources = Sources::new(Arc::clone(db), store.clone(), lifecycle.clone());
    let status = Arc::new(EngineStatusStore::new_disabled(Arc::new(
        IgnoringEngineStatusObserver,
    )));
    let port = NonZeroU16::new(50_300).ok_or_else(|| fail("listen port"))?;
    status.set_slskd_state(SlskdHelperState::LoggedIn { listen_port: port })?;
    // As `engine_shell::build_engine_services` builds them.
    let events: Arc<dyn SyncEventObserver> = Arc::new(CoalescingSyncEventObserver::new(
        Arc::new(FakeSyncEventObserver::new(Arc::clone(&clock))),
        Arc::clone(&clock),
        pacing::SYNC_EVENT_COALESCE_WINDOW,
    ));
    let staging = StagingIndex::new(
        StagingRoot::open(&ws.downloads)?,
        Some(StagingRoot::open(&ws.incomplete)?),
    );
    let search_gate = SearchGate::new(Arc::clone(&clock));
    let transfers = TransfersService::new(TransfersDeps {
        slskd: Arc::clone(&engine_slskd),
        lifecycle: lifecycle.clone(),
        staging: staging.clone(),
        clock: Arc::clone(&clock),
        events: Arc::clone(&events),
        poll_interval: pacing::ACTIVE_POLL_INTERVAL,
        search_gate: search_gate.clone(),
    });
    let delivery = DeliveryService::new(DeliveryDeps {
        db: Arc::clone(db),
        lifecycle: lifecycle.clone(),
        sources: sources.clone(),
        settings: settings.clone(),
        status: Arc::clone(&status),
        staging,
        rescan,
        events: Arc::clone(&events),
        clock: Arc::clone(&clock),
    });
    let pipeline = Pipeline::new(PipelineDeps {
        slskd: engine_slskd,
        sources: sources.clone(),
        lifecycle,
        transfers,
        delivery,
        status,
        events,
        clock,
        pacing: PipelinePacingConfig::default(),
        search_gate,
    });
    Ok(Engine {
        runtime,
        pipeline,
        slskd,
        sources,
        store,
    })
}

/// One full pipeline run on the engine runtime, then follow-up polls until the scripted work is
/// committed. Returns the run's status and headline.
async fn active_work(
    pipeline: Pipeline,
    store: SongStore,
    dest: PathBuf,
    new_songs: Vec<ScriptedSong>,
    upgrades: Vec<ScriptedSong>,
) -> BenchResult<WorkProof> {
    let cancel = CancelToken::new();
    let started = Instant::now();
    let outcome = pipeline.run_once(RunTrigger::Manual, &cancel).await?;
    let mut proof = WorkProof {
        expected_new: new_songs.len(),
        expected_upgrades: upgrades.len(),
        run_status: match outcome.status {
            PipelineRunStatus::Completed => "Completed".to_string(),
            other => format!("{other:?}"),
        },
        headline: outcome.headline.clone(),
        ..WorkProof::default()
    };
    loop {
        check_work(&store, &dest, &new_songs, &upgrades, &mut proof)?;
        if proof.delivered == proof.expected_new
            && proof.upgraded == proof.expected_upgrades
            && proof.mp3s_removed == proof.expected_upgrades
        {
            return Ok(proof);
        }
        if started.elapsed() > ACTIVE_DEADLINE {
            proof
                .failures
                .push(format!("work not committed within {ACTIVE_DEADLINE:?}"));
            proof
                .failures
                .extend(describe_songs(&store, &dest, &new_songs, &upgrades)?);
            return Ok(proof);
        }
        tokio::time::sleep(FOLLOW_UP_POLL).await;
        pipeline.poll_and_deliver(&cancel).await?;
    }
}

// ---------------------------------------------------------------------------------------------
// Sampling the Finder pane and the player
// ---------------------------------------------------------------------------------------------

const OPS: [&str; 4] = [
    "folder_tree",
    "list_playlists",
    "list_tracks",
    "audio_range",
];

#[derive(Debug, Clone, Copy)]
struct Sample {
    op: usize,
    at: Instant,
    ms: f64,
}

#[derive(Debug, Default)]
struct PhaseSamples {
    samples: Vec<Sample>,
    errors: Vec<String>,
    duration: Duration,
}

impl PhaseSamples {
    fn op_ms(&self, op: usize) -> Vec<f64> {
        self.samples
            .iter()
            .filter(|s| s.op == op)
            .map(|s| s.ms)
            .collect()
    }
}

struct PlayerTrack {
    id: String,
    bytes: Vec<u8>,
}

struct Probe {
    library: Arc<LibraryState>,
    host: String,
    token: String,
    tracks: Vec<PlayerTrack>,
    min_tracks: usize,
    min_folders: usize,
}

async fn timed_blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> (f64, Result<T, String>) {
    let start = Instant::now();
    let result = match tokio::task::spawn_blocking(f).await {
        Ok(result) => result,
        Err(err) => Err(format!("blocking task failed: {err}")),
    };
    (start.elapsed().as_secs_f64() * 1000.0, result)
}

/// GET one `Range` and return the body when the server answered 206.
async fn range_read(host: &str, path: &str, from: u64, to: u64) -> Result<Vec<u8>, String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(host)
        .await
        .map_err(|e| format!("connect: {e}"))?;
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {host}\r\nRange: bytes={from}-{to}\r\nConnection: close\r\n\r\n"
    );
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|e| format!("write: {e}"))?;
    let mut response = Vec::with_capacity(RANGE_BYTES as usize + 1024);
    stream
        .read_to_end(&mut response)
        .await
        .map_err(|e| format!("read: {e}"))?;
    let split = response
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or("no header end")?;
    let head = String::from_utf8_lossy(&response[..split]);
    let status = head.lines().next().unwrap_or_default();
    if !status.contains(" 206 ") {
        return Err(format!("status {status:?}"));
    }
    Ok(response[split + 4..].to_vec())
}

impl Probe {
    /// One round: the three Finder reads, then one `Range` read. Each output is checked after its
    /// timer stops.
    async fn round(&self, round: usize, out: &mut PhaseSamples) {
        let lib = Arc::clone(&self.library);
        let (ms, result) = timed_blocking(move || lib.folder_tree()).await;
        let at = Instant::now();
        match result {
            Ok(tree) if tree.len() >= self.min_folders => {
                out.samples.push(Sample { op: 0, at, ms })
            }
            Ok(tree) => out
                .errors
                .push(format!("folder_tree returned {} nodes", tree.len())),
            Err(err) => out.errors.push(format!("folder_tree: {err}")),
        }

        let lib = Arc::clone(&self.library);
        let (ms, result) = timed_blocking(move || lib.list_playlists(None)).await;
        let at = Instant::now();
        match result {
            Ok(list) if list.len() >= self.min_folders => {
                out.samples.push(Sample { op: 1, at, ms })
            }
            Ok(list) => out
                .errors
                .push(format!("list_playlists returned {}", list.len())),
            Err(err) => out.errors.push(format!("list_playlists: {err}")),
        }

        let lib = Arc::clone(&self.library);
        let (ms, result) = timed_blocking(move || lib.list_tracks(None)).await;
        let at = Instant::now();
        match result {
            Ok(list) if list.len() >= self.min_tracks => out.samples.push(Sample { op: 2, at, ms }),
            Ok(list) => out
                .errors
                .push(format!("list_tracks returned {}", list.len())),
            Err(err) => out.errors.push(format!("list_tracks: {err}")),
        }

        let track = &self.tracks[round % self.tracks.len()];
        let chunks = (track.bytes.len() as u64 / RANGE_BYTES).max(1);
        let from = ((round / self.tracks.len()) as u64 % chunks) * RANGE_BYTES;
        let to = (from + RANGE_BYTES).min(track.bytes.len() as u64) - 1;
        let path = format!("/tracks/{}/stream?token={}", track.id, self.token);
        let start = Instant::now();
        let result = range_read(&self.host, &path, from, to).await;
        let ms = start.elapsed().as_secs_f64() * 1000.0;
        let at = Instant::now();
        match result {
            Ok(body) if body == track.bytes[from as usize..=to as usize] => {
                out.samples.push(Sample { op: 3, at, ms })
            }
            Ok(body) => out.errors.push(format!(
                "audio_range {from}-{to} returned {} wrong bytes",
                body.len()
            )),
            Err(err) => out.errors.push(format!("audio_range: {err}")),
        }
    }

    /// Sample until `until` says stop, one round per `SAMPLE_TICK`.
    async fn sample(&self, until: impl Fn(Duration) -> bool) -> PhaseSamples {
        let mut out = PhaseSamples::default();
        let start = Instant::now();
        let mut round = 0usize;
        while !until(start.elapsed()) {
            let tick = Instant::now();
            self.round(round, &mut out).await;
            round += 1;
            if let Some(rest) = SAMPLE_TICK.checked_sub(tick.elapsed()) {
                tokio::time::sleep(rest).await;
            }
        }
        out.duration = start.elapsed();
        out
    }
}

// ---------------------------------------------------------------------------------------------
// Report
// ---------------------------------------------------------------------------------------------

struct Pair {
    index: usize,
    load_before_idle: LoadReading,
    load_before_active: LoadReading,
    load_after_active: LoadReading,
    idle: PhaseSamples,
    active: PhaseSamples,
    proof: WorkProof,
    rescan_spans: Spans,
}

impl Pair {
    fn load_ok(&self) -> bool {
        [
            &self.load_before_idle,
            &self.load_before_active,
            &self.load_after_active,
        ]
        .iter()
        .all(|reading| reading.load1 < LOAD_LIMIT)
    }
}

fn fmt_summary(summary: Option<Summary>) -> String {
    match summary {
        Some(s) => format!(
            "n={:>4} median {:>7.3} p95 {:>7.3} IQR {:>6.3} ({:.3}..{:.3}) min {:.3} max {:.3}",
            s.samples,
            s.median,
            s.p95,
            s.iqr(),
            s.q1,
            s.q3,
            s.min,
            s.max
        ),
        None => "no samples".to_string(),
    }
}

/// Split one op's active samples into those taken while a dest rescan ran and the rest.
fn rescan_split(
    active: &PhaseSamples,
    op: usize,
    spans: &[(Instant, Instant)],
) -> (Vec<f64>, Vec<f64>) {
    let mut during = Vec::new();
    let mut outside = Vec::new();
    for sample in active.samples.iter().filter(|s| s.op == op) {
        let started = sample
            .at
            .checked_sub(Duration::from_secs_f64(sample.ms / 1000.0))
            .unwrap_or(sample.at);
        if spans
            .iter()
            .any(|(from, to)| started <= *to && sample.at >= *from)
        {
            during.push(sample.ms);
        } else {
            outside.push(sample.ms);
        }
    }
    (during, outside)
}

struct Verdict {
    passed: bool,
    lines: Vec<String>,
}

fn evaluate(pairs: &[&Pair], peer_errors: &[String], rescan_failures: usize) -> Verdict {
    let mut lines = Vec::new();
    let mut passed = true;

    let errors: usize = pairs
        .iter()
        .map(|p| p.idle.errors.len() + p.active.errors.len())
        .sum::<usize>()
        + peer_errors.len()
        + rescan_failures;
    let gate1 = errors == 0;
    passed &= gate1;
    lines.push(format!(
        "gate 1 errors == 0: {} ({errors} errors: Finder/audio {}, peer {}, dest rescans {rescan_failures})",
        pass_word(gate1),
        errors - peer_errors.len() - rescan_failures,
        peer_errors.len()
    ));

    let gate2 = pairs.iter().all(|p| p.proof.complete());
    passed &= gate2;
    lines.push(format!(
        "gate 2 all scripted work committed in each active window: {}",
        pass_word(gate2)
    ));

    for (op, name) in OPS.iter().enumerate() {
        let idle: Vec<f64> = pairs.iter().flat_map(|p| p.idle.op_ms(op)).collect();
        let active: Vec<f64> = pairs.iter().flat_map(|p| p.active.op_ms(op)).collect();
        let (Some(idle), Some(active)) = (summarize(&idle), summarize(&active)) else {
            passed = false;
            lines.push(format!("gate 3/4 {name}: FAIL (no samples)"));
            continue;
        };
        let limit = regression_limit_ms(&idle);
        let gate3 = active.median <= limit;
        let ceiling = if op == 3 {
            AUDIO_P95_CEILING_MS
        } else {
            FINDER_P95_CEILING_MS
        };
        let gate4 = active.p95 < ceiling;
        passed &= gate3 && gate4;
        lines.push(format!(
            "gate 3 {name}: active median {:.3} ms <= limit {limit:.3} ms (idle median {:.3}, IQR {:.3}): {}",
            active.median,
            idle.median,
            idle.iqr(),
            pass_word(gate3)
        ));
        lines.push(format!(
            "gate 4 {name}: active p95 {:.3} ms < {ceiling} ms: {}",
            active.p95,
            pass_word(gate4)
        ));
    }
    Verdict { passed, lines }
}

fn pass_word(ok: bool) -> &'static str {
    if ok {
        "PASS"
    } else {
        "FAIL"
    }
}

fn print_pair(pair: &Pair, out: &mut String) {
    let _ = writeln!(
        out,
        "\n### Pair {} (load check {})",
        pair.index,
        if pair.load_ok() {
            "ok"
        } else {
            "FAILED, not counted"
        }
    );
    let _ = writeln!(out, "load before idle:   {}", pair.load_before_idle);
    let _ = writeln!(out, "load before active: {}", pair.load_before_active);
    let _ = writeln!(out, "load after active:  {}", pair.load_after_active);
    let _ = writeln!(
        out,
        "idle {:.1} s, active {:.1} s, errors idle {} active {}",
        pair.idle.duration.as_secs_f64(),
        pair.active.duration.as_secs_f64(),
        pair.idle.errors.len(),
        pair.active.errors.len()
    );
    for err in pair.idle.errors.iter().chain(&pair.active.errors).take(10) {
        let _ = writeln!(out, "  error: {err}");
    }
    for (op, name) in OPS.iter().enumerate() {
        let _ = writeln!(
            out,
            "{name:<15} idle   {}",
            fmt_summary(summarize(&pair.idle.op_ms(op)))
        );
        let _ = writeln!(
            out,
            "{name:<15} active {}",
            fmt_summary(summarize(&pair.active.op_ms(op)))
        );
    }
    let p = &pair.proof;
    let _ = writeln!(
        out,
        "work proof: searched {}, transfers completed by peer {}, delivered MP3 {}/{}, upgraded to FLAC {}/{} (MP3 removed {}), dest rescans {}, run {} \"{}\"{}",
        p.searched,
        p.transfers_completed,
        p.delivered,
        p.expected_new,
        p.upgraded,
        p.expected_upgrades,
        p.mp3s_removed,
        p.rescans,
        p.run_status,
        p.headline,
        if p.failures.is_empty() { String::new() } else { format!(" failures: {:?}", p.failures) }
    );
}

fn print_rescan_split(pairs: &[&Pair], out: &mut String) {
    let _ = writeln!(
        out,
        "\n## Active samples taken while a dest rescan ran, against the rest"
    );
    for (op, name) in OPS.iter().enumerate() {
        let mut during = Vec::new();
        let mut outside = Vec::new();
        for pair in pairs {
            let (d, o) = rescan_split(&pair.active, op, &pair.rescan_spans);
            during.extend(d);
            outside.extend(o);
        }
        let _ = writeln!(
            out,
            "{name:<15} during rescan  {}",
            fmt_summary(summarize(&during))
        );
        let _ = writeln!(
            out,
            "{name:<15} outside rescan {}",
            fmt_summary(summarize(&outside))
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------------------------

struct Options {
    pairs: usize,
    batch: usize,
    profile_secs: Option<u64>,
}

fn parse_options() -> BenchResult<Options> {
    let mut options = Options {
        pairs: DEFAULT_PAIRS,
        batch: DEFAULT_BATCH,
        profile_secs: None,
    };
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut value = || -> BenchResult<usize> {
            args.next()
                .ok_or_else(|| fail(format!("{arg} needs a value")))?
                .parse::<usize>()
                .map_err(BenchError::from)
        };
        match arg.as_str() {
            "--pairs" => options.pairs = value()?.max(1),
            "--batch" => options.batch = value()?.clamp(1, TITLE_WORDS.len()),
            "--profile" => options.profile_secs = Some(value()? as u64),
            other => return Err(fail(format!("unknown argument {other}"))),
        }
    }
    Ok(options)
}

fn main() {
    let code = match run() {
        Ok(true) => 0,
        Ok(false) => 2,
        Err(err) => {
            eprintln!("responsiveness_bench: {}", err.0);
            1
        }
    };
    std::process::exit(code);
}

struct Bench {
    ws: Workspace,
    library: Arc<LibraryState>,
    rescans: Arc<TimedRescan>,
    engine: Engine,
    peer: Peer,
    probe: Probe,
    ui: tokio::runtime::Runtime,
    _server: EmbeddedAudioServer,
    batch: usize,
    next_batch: usize,
    last_active: Duration,
}

impl Bench {
    /// One active window for the next batch: new songs as MP3s, the previous batch upgraded.
    fn active_window(&mut self) -> BenchResult<(PhaseSamples, WorkProof, Spans)> {
        let batch = self.next_batch;
        self.next_batch += 1;
        let new_songs = batch_songs(batch, self.batch);
        let upgrades = if batch == 0 {
            Vec::new()
        } else {
            batch_songs(batch - 1, self.batch)
        };
        offer(&self.engine.slskd, &new_songs, &upgrades)?;
        let text = new_songs
            .iter()
            .map(ScriptedSong::line)
            .collect::<Vec<_>>()
            .join("\n");
        let sources = self.engine.sources.clone();
        self.ui
            .block_on(sources.create_source_async(CreateSourceInput {
                name: format!("Bench Crate {batch:02}"),
                config: SourceConfig::Textfile {
                    mode: SearchMode::Track,
                },
                songs_text: Some(text),
            }))?;

        let searches_before = self.engine.slskd.call_count(SlskdCall::StartSearch);
        let completed_before = self.peer.completed();
        let window_start = Instant::now();
        let work = self.engine.runtime.spawn(active_work(
            self.engine.pipeline.clone(),
            self.engine.store.clone(),
            self.ws.dest.clone(),
            new_songs,
            upgrades,
        ))?;
        let samples = self.ui.block_on(self.probe.sample(|_| work.is_finished()));
        let window_end = Instant::now();
        let mut proof = self
            .ui
            .block_on(work)
            .map_err(|err| fail(format!("active work task failed: {err}")))??;
        proof.searched = self.engine.slskd.call_count(SlskdCall::StartSearch) - searches_before;
        proof.transfers_completed = self.peer.completed() - completed_before;
        let spans = self.rescans.spans_between(window_start, window_end);
        proof.rescans = spans.len();
        self.last_active = samples.duration;
        Ok((samples, proof, spans))
    }

    fn idle_window(&mut self, length: Duration) -> PhaseSamples {
        self.rescans
            .wait_until_quiet(Duration::from_millis(500), Duration::from_secs(60));
        self.ui
            .block_on(self.probe.sample(|elapsed| elapsed >= length))
    }
}

fn setup(options: &Options) -> BenchResult<Bench> {
    let ws = workspace()?;
    println!("workspace: {}", ws.dir.path().display());
    let seed_start = Instant::now();
    let seeded = seed_library(&ws)?;
    println!(
        "seeded {} files in {} folders ({:.0} MB) in {:.1} s",
        seeded.files,
        seeded.folders,
        seeded.bytes as f64 / 1e6,
        seed_start.elapsed().as_secs_f64()
    );

    let db = Arc::new(AppDb::open(
        &ws.data.join("app.db"),
        &[
            soulsync_core::core_migrations(),
            soulsync_sync::sync_migrations(),
        ],
    )?);
    let settings = SettingsStore::new(Arc::clone(&db));
    let dest_path = DestRootPath::from_path(ws.dest.clone())?;
    let sentinel = match adopt_or_create(&dest_path)? {
        SentinelOutcome::Created(sentinel) | SentinelOutcome::Adopted(sentinel) => sentinel,
    };
    settings.set_dest_root(&dest_path, &sentinel.volume_uuid)?;
    settings.set_share_root(Some(&ShareRootPath::from_path(ws.share.clone())?))?;

    let library = LibraryState::new(
        ws.data.clone(),
        ws.data.join("cache").join("library-cache.db"),
        Arc::clone(&db),
        Arc::new(IgnoringObserver),
    )?;
    let scan_start = Instant::now();
    library.ensure_scanned()?;
    let tracks = library.list_tracks(None)?;
    println!(
        "first library scan: {} tracks in {:.1} s",
        tracks.len(),
        scan_start.elapsed().as_secs_f64()
    );
    if tracks.len() < seeded.files {
        return Err(fail(format!(
            "the scan found {} tracks, {} were seeded",
            tracks.len(),
            seeded.files
        )));
    }

    let rescans = Arc::new(TimedRescan {
        library: Arc::clone(&library),
        spans: Mutex::new(Vec::new()),
        in_flight: AtomicUsize::new(0),
        failures: AtomicUsize::new(0),
    });
    let trigger = CoalescingRescanTrigger::new();
    let target: Arc<dyn DestRescan> = rescans.clone();
    trigger.set_target(&target);
    let engine = build_engine(&ws, &db, &settings, Arc::new(trigger))?;
    let peer = Peer::start(
        Arc::clone(&engine.slskd),
        ws.downloads.clone(),
        ws.incomplete.clone(),
    );

    // The app's async runtime, where Tauri commands and the audio server run.
    let ui = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("bench-ui")
        .build()?;
    let lib_for_server = Arc::clone(&library);
    let server = ui.block_on(async move { EmbeddedAudioServer::start(lib_for_server).await })?;
    let mut player = Vec::new();
    for track in tracks.iter().filter(|t| t.playlist_name == PLAYER_FOLDER) {
        let bytes = fs::read(ws.share.join(PLAYER_FOLDER).join(&track.filename))?;
        player.push(PlayerTrack {
            id: track.id.clone(),
            bytes,
        });
    }
    if player.len() != PLAYER_TRACKS {
        return Err(fail(format!("found {} player tracks", player.len())));
    }
    let probe = Probe {
        library: Arc::clone(&library),
        host: format!("127.0.0.1:{}", server.addr.port()),
        token: server.endpoint.token.clone(),
        tracks: player,
        min_tracks: seeded.files,
        min_folders: seeded.folders,
    };
    Ok(Bench {
        ws,
        library,
        rescans,
        engine,
        peer,
        probe,
        ui,
        _server: server,
        batch: options.batch,
        next_batch: 0,
        last_active: Duration::ZERO,
    })
}

fn teardown(bench: Bench) -> BenchResult<()> {
    let Bench {
        ws,
        library,
        rescans,
        engine,
        mut peer,
        probe,
        ui,
        _server,
        ..
    } = bench;
    peer.stop();
    rescans.wait_until_quiet(Duration::from_millis(200), Duration::from_secs(60));
    engine.runtime.shutdown_timeout(Duration::from_secs(10))?;
    drop(_server);
    ui.shutdown_timeout(Duration::from_secs(5));
    drop((probe, engine, rescans, library));
    let path = ws.dir.path().to_path_buf();
    ws.dir.close()?;
    if path.exists() {
        return Err(fail(format!("workspace {} still exists", path.display())));
    }
    println!("workspace removed: {}", path.display());
    Ok(())
}

fn run() -> BenchResult<bool> {
    let options = parse_options()?;
    let commit = command_output("git", &["rev-parse", "HEAD"]);
    println!("# Responsiveness benchmark");
    println!(
        "commit {commit}, build {}, cores {}, pairs {}, batch {}",
        if cfg!(debug_assertions) {
            "DEBUG (not valid for the report)"
        } else {
            "release"
        },
        command_output("sysctl", &["-n", "hw.ncpu"]),
        options.pairs,
        options.batch
    );
    let mut bench = setup(&options)?;

    // Warmup, not measured: batch 0 delivered as MP3s so pair 1 has upgrades, and the sampler's
    // code paths and the WAL file are warm.
    println!("warmup: active run of batch 0 and {WARMUP_IDLE:?} idle sampling");
    let (_, warm_proof, _) = bench.active_window()?;
    if !warm_proof.complete() {
        let _ = teardown(bench);
        return Err(fail(format!("warmup work did not commit: {warm_proof:?}")));
    }
    let _ = bench.idle_window(WARMUP_IDLE);

    if let Some(secs) = options.profile_secs {
        let result = profile_pass(&mut bench, secs);
        teardown(bench)?;
        return result.map(|()| true);
    }

    let mut pairs: Vec<Pair> = Vec::new();
    let mut load_failures_in_a_row = 0usize;
    while pairs.iter().filter(|p| p.load_ok()).count() < options.pairs {
        let index = pairs.len() + 1;
        let load_before_idle = wait_for_low_load()?;
        println!(
            "pair {index}: idle {:.1} s, {load_before_idle}",
            bench.last_active.as_secs_f64()
        );
        let idle = bench.idle_window(bench.last_active);
        let load_before_active = read_load()?;
        let (active, proof, rescan_spans) = bench.active_window()?;
        let load_after_active = read_load()?;
        let pair = Pair {
            index,
            load_before_idle,
            load_before_active,
            load_after_active,
            idle,
            active,
            proof,
            rescan_spans,
        };
        println!(
            "pair {index}: active {:.1} s, work complete {}, load ok {}",
            pair.active.duration.as_secs_f64(),
            pair.proof.complete(),
            pair.load_ok()
        );
        if pair.load_ok() {
            load_failures_in_a_row = 0;
        } else {
            load_failures_in_a_row += 1;
        }
        pairs.push(pair);
        if load_failures_in_a_row >= MAX_LOAD_RETRIES {
            println!("stopping: {MAX_LOAD_RETRIES} pairs in a row ran over the load limit");
            break;
        }
    }

    let mut report = String::new();
    let counted: Vec<&Pair> = pairs.iter().filter(|p| p.load_ok()).collect();
    for pair in &pairs {
        print_pair(pair, &mut report);
    }
    let _ = writeln!(
        report,
        "\n## Pooled over the {} pairs that passed the load check",
        counted.len()
    );
    for (op, name) in OPS.iter().enumerate() {
        let idle: Vec<f64> = counted.iter().flat_map(|p| p.idle.op_ms(op)).collect();
        let active: Vec<f64> = counted.iter().flat_map(|p| p.active.op_ms(op)).collect();
        let medians = |phase: fn(&Pair) -> &PhaseSamples| -> Vec<f64> {
            counted
                .iter()
                .filter_map(|p| summarize(&phase(p).op_ms(op)).map(|s| s.median))
                .collect()
        };
        let idle_medians = medians(|p| &p.idle);
        let active_medians = medians(|p| &p.active);
        let _ = writeln!(
            report,
            "{name:<15} idle   {}",
            fmt_summary(summarize(&idle))
        );
        let _ = writeln!(
            report,
            "{name:<15} active {}",
            fmt_summary(summarize(&active))
        );
        let _ = writeln!(
            report,
            "{name:<15} per-pair medians idle {:?} active {:?}",
            idle_medians
                .iter()
                .map(|m| format!("{m:.3}"))
                .collect::<Vec<_>>(),
            active_medians
                .iter()
                .map(|m| format!("{m:.3}"))
                .collect::<Vec<_>>()
        );
    }
    print_rescan_split(&counted, &mut report);
    let peer_errors = bench.peer.errors();
    let rescan_failures = bench.rescans.failures.load(Ordering::SeqCst);
    let verdict = evaluate(&counted, &peer_errors, rescan_failures);
    let enough = counted.len() >= options.pairs;
    let _ = writeln!(report, "\n## Gates");
    for line in &verdict.lines {
        let _ = writeln!(report, "{line}");
    }
    if !enough {
        let _ = writeln!(
            report,
            "only {} of {} pairs passed the load check: INCONCLUSIVE",
            counted.len(),
            options.pairs
        );
    }
    let passed = verdict.passed && enough;
    let _ = writeln!(report, "verdict: {}", pass_word(passed));
    println!("{report}");
    teardown(bench)?;
    Ok(passed)
}

/// The separate profiling pass: macOS `sample` attached to this process during one active window.
/// Its output goes to `$CARGO_TARGET_DIR/responsiveness-bench-profile.txt`.
fn profile_pass(bench: &mut Bench, secs: u64) -> BenchResult<()> {
    let target = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .ok_or_else(|| fail("CARGO_TARGET_DIR must be set"))?;
    let out = target.join("responsiveness-bench-profile.txt");
    let pid = std::process::id().to_string();
    let secs_text = secs.to_string();
    let out_text = out.to_string_lossy().into_owned();
    println!("profiling pass: sample {pid} {secs} s -> {out_text}");
    let mut sampler = Command::new("/usr/bin/sample")
        .args([
            pid.as_str(),
            secs_text.as_str(),
            "1",
            "-mayDie",
            "-file",
            out_text.as_str(),
        ])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()?;
    let load = read_load()?;
    let (active, proof, spans) = bench.active_window()?;
    let _ = sampler.wait();
    let pair = Pair {
        index: 0,
        load_before_idle: load.clone(),
        load_before_active: load,
        load_after_active: read_load()?,
        idle: PhaseSamples::default(),
        active,
        proof,
        rescan_spans: spans,
    };
    let mut report = String::new();
    print_pair(&pair, &mut report);
    print_rescan_split(&[&pair], &mut report);
    println!("{report}");
    println!("profile written to {out_text}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summary_of_one_to_twenty_uses_nearest_rank_percentiles() {
        let samples: Vec<f64> = (1..=20).rev().map(f64::from).collect();
        let summary = summarize(&samples).expect("summary");
        assert_eq!(summary.samples, 20);
        assert_eq!(summary.min, 1.0);
        assert_eq!(summary.max, 20.0);
        // Nearest rank: ceil(p * n). Median rank 10, q1 rank 5, q3 rank 15, p95 rank 19.
        assert_eq!(summary.median, 10.0);
        assert_eq!(summary.q1, 5.0);
        assert_eq!(summary.q3, 15.0);
        assert_eq!(summary.p95, 19.0);
        assert_eq!(summary.iqr(), 10.0);
    }

    #[test]
    fn a_single_sample_is_every_percentile_and_no_sample_has_no_summary() {
        let summary = summarize(&[4.5]).expect("summary");
        assert_eq!(
            (summary.median, summary.p95, summary.iqr()),
            (4.5, 4.5, 0.0)
        );
        assert_eq!(summarize(&[]), None);
    }

    fn idle(median: f64, q1: f64, q3: f64) -> Summary {
        Summary {
            samples: 100,
            median,
            p95: median,
            q1,
            q3,
            min: q1,
            max: q3,
        }
    }

    #[test]
    fn the_regression_limit_is_the_larger_of_double_and_median_plus_spread_or_10_ms() {
        // Fast operation: 1 ms idle median, IQR 0.5 ms. 2x = 2 ms, +10 ms floor = 11 ms.
        assert_eq!(regression_limit_ms(&idle(1.0, 0.75, 1.25)), 11.0);
        // Wide spread: 3 ms median, IQR 20 ms. 2x = 6, 3 + 20 = 23.
        assert_eq!(regression_limit_ms(&idle(3.0, 1.0, 21.0)), 23.0);
        // Slow operation: 40 ms median, IQR 4 ms. 2x = 80 beats 40 + 10 = 50.
        assert_eq!(regression_limit_ms(&idle(40.0, 38.0, 42.0)), 80.0);
    }

    #[test]
    fn every_scripted_song_title_is_unique_across_many_batches() {
        // A repeated title matches a song an earlier batch already delivered or upgraded, so
        // that batch's work could never commit.
        let mut titles = std::collections::HashSet::new();
        for batch in 0..60 {
            for song in batch_songs(batch, DEFAULT_BATCH) {
                assert!(
                    titles.insert(song.title.clone()),
                    "repeated title {}",
                    song.title
                );
            }
        }
    }

    #[test]
    fn generated_files_have_the_exact_size_and_format_markers() {
        let mp3 = mp3_bytes(10_000);
        assert_eq!(mp3.len(), 10_000);
        assert_eq!(&mp3[..2], &[0xFF, 0xFB]);
        assert_eq!(&mp3[417..419], &[0xFF, 0xFB]);
        let flac = flac_bytes(20_000_000);
        assert_eq!(flac.len(), 20_000_000);
        assert_eq!(&flac[..4], b"fLaC");
        let wav = wav_bytes(5_000, 3);
        assert_eq!(wav.len(), 5_000);
        assert_eq!(&wav[..4], b"RIFF");
        assert_ne!(wav_bytes(5_000, 3)[44..], wav_bytes(5_000, 4)[44..]);
    }
}
