//! Pure-Rust Symphonia waveform decoder + 2-thread background worker pool + SQLite WAL cache.
//!
//! Algorithm:
//! Decode audio to mono `f32` (averaging channels per frame) -> split into 160 equal
//! sample buckets -> `max(abs(sample))` per bucket -> divide by global max (if > 0) ->
//! round to 2 decimal places (`(val * 100.0).round() / 100.0`).
//!
//! Cache database lives strictly under the app cache directory (`library_cache.db`)
//! and NEVER opens `songs.db`.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;

use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension, ToSql, TransactionBehavior};
use serde::{Deserialize, Serialize};

use crate::audio_decode::decode_mono;

pub const DEFAULT_WAVEFORM_BARS: usize = 160;
const WAVEFORM_WORKERS: usize = 2;
/// Cap intermediate peak buffer to ~16 MiB per worker so even multi-hour lossless DJ mixes
/// decode in bounded O(1) memory while short/normal files stay 100% sample-exact (stride=1).
const MAX_ABS_BUFFER_LEN: usize = 4_096_000;
const FAILED_MARKER: &str = "__FAILED__";

enum CachedWaveform {
    Ready(Vec<f32>),
    Failed,
}

struct InFlightGuard {
    in_flight: Arc<Mutex<HashSet<WaveformCacheKey>>>,
    key: WaveformCacheKey,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if let Ok(mut set) = self.in_flight.lock() {
            set.remove(&self.key);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WaveformCacheKey {
    pub root_key: String,
    pub rel_path: String,
    pub size_bytes: u64,
    pub mtime_ns: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "status", rename_all = "lowercase")]
pub enum WaveformResponse {
    Ready { peaks: Vec<f32> },
    Pending,
    Unavailable,
}

/// Compute `bars` normalized 2-decimal waveform peaks from mono PCM samples.
pub fn compute_waveform_peaks_from_mono(samples: &[f32], bars: usize) -> Vec<f32> {
    if bars == 0 {
        return Vec::new();
    }
    if samples.is_empty() {
        return vec![0.0; bars];
    }
    let abs_samples: Vec<f32> = samples.iter().map(|s| s.abs()).collect();
    compute_waveform_peaks_from_abs(&abs_samples, bars)
}

fn compute_waveform_peaks_from_abs(abs_samples: &[f32], bars: usize) -> Vec<f32> {
    if bars == 0 {
        return Vec::new();
    }
    let n = abs_samples.len();
    if n == 0 {
        return vec![0.0; bars];
    }

    let mut raw_peaks = Vec::with_capacity(bars);
    let mut global_peak = 0.0f32;

    for i in 0..bars {
        let start = (i * n) / bars;
        let mut end = ((i + 1) * n) / bars;
        if end <= start {
            end = (start + 1).min(n);
        }
        let mut bucket_peak = 0.0f32;
        for &val in &abs_samples[start..end] {
            if val > bucket_peak {
                bucket_peak = val;
            }
        }
        if bucket_peak > global_peak {
            global_peak = bucket_peak;
        }
        raw_peaks.push(bucket_peak);
    }

    if global_peak <= 0.0 || !global_peak.is_finite() {
        return vec![0.0; bars];
    }

    raw_peaks
        .into_iter()
        .map(|p| {
            let norm = (p / global_peak).clamp(0.0, 1.0);
            ((norm * 100.0).round() / 100.0).clamp(0.0, 1.0)
        })
        .collect()
}

fn fold_halve_peaks(buf: &mut Vec<f32>) {
    let pairs = buf.len() / 2;
    for i in 0..pairs {
        let a = buf[2 * i];
        let b = buf[2 * i + 1];
        buf[i] = if a >= b { a } else { b };
    }
    if buf.len() % 2 == 1 {
        let last = buf[buf.len() - 1];
        buf[pairs] = last;
        buf.truncate(pairs + 1);
    } else {
        buf.truncate(pairs);
    }
}

/// Decode an audio file via pure-Rust `symphonia` into `bars` normalized waveform peaks.
pub fn decode_waveform_peaks(path: &Path, bars: usize) -> Result<Vec<f32>, String> {
    let mut abs_peaks: Vec<f32> = Vec::with_capacity(65_536);
    let mut stride: usize = 1;
    let mut block_max: f32 = 0.0;
    let mut block_count: usize = 0;

    decode_mono(path, &mut |mono| {
        for &s in mono {
            let a = s.abs();
            if a > block_max {
                block_max = a;
            }
            block_count += 1;
            if block_count == stride {
                abs_peaks.push(block_max);
                block_max = 0.0;
                block_count = 0;
                if abs_peaks.len() >= MAX_ABS_BUFFER_LEN {
                    fold_halve_peaks(&mut abs_peaks);
                    stride = stride.saturating_mul(2);
                }
            }
        }
    })?;

    if block_count > 0 {
        abs_peaks.push(block_max);
    }

    Ok(compute_waveform_peaks_from_abs(&abs_peaks, bars))
}

struct DecodeJob {
    key: WaveformCacheKey,
    abs_path: PathBuf,
}

fn run_decode_with_unwind<F>(
    db_path: &Path,
    key: &WaveformCacheKey,
    in_flight: &Arc<Mutex<HashSet<WaveformCacheKey>>>,
    failed: &Arc<Mutex<HashSet<WaveformCacheKey>>>,
    decode_fn: F,
) where
    F: FnOnce() -> Result<Vec<f32>, String>,
{
    let _guard = InFlightGuard {
        in_flight: Arc::clone(in_flight),
        key: key.clone(),
    };

    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(decode_fn)) {
        Ok(Ok(peaks)) => {
            if let Err(err) = write_cached_peaks(db_path, key, &peaks) {
                tracing::warn!("waveform cache write failed: {err}");
            }
        }
        Ok(Err(err)) => {
            tracing::debug!("waveform decode unavailable for {}: {err}", key.rel_path);
            if let Err(werr) = write_cached_failure(db_path, key) {
                tracing::warn!("waveform failure marker write failed: {werr}");
            }
            if let Ok(mut f) = failed.lock() {
                f.insert(key.clone());
            }
        }
        Err(_) => {
            tracing::warn!("waveform decoder panicked for {}", key.rel_path);
            if let Err(werr) = write_cached_failure(db_path, key) {
                tracing::warn!("waveform failure marker write failed: {werr}");
            }
            if let Ok(mut f) = failed.lock() {
                f.insert(key.clone());
            }
        }
    }
}

/// Non-blocking waveform cache + bounded 2-thread Symphonia worker pool.
pub struct WaveformService {
    cache_db_path: PathBuf,
    in_flight: Arc<Mutex<HashSet<WaveformCacheKey>>>,
    failed: Arc<Mutex<HashSet<WaveformCacheKey>>>,
    tx: mpsc::Sender<DecodeJob>,
}

impl WaveformService {
    pub fn new(cache_db_path: PathBuf) -> Result<Self, String> {
        if let Some(parent) = cache_db_path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("failed to create cache dir {}: {e}", parent.display()))?;
        }
        init_waveform_db(&cache_db_path)?;

        let in_flight: Arc<Mutex<HashSet<WaveformCacheKey>>> = Arc::new(Mutex::new(HashSet::new()));
        let failed: Arc<Mutex<HashSet<WaveformCacheKey>>> = Arc::new(Mutex::new(HashSet::new()));
        let (tx, rx) = mpsc::channel::<DecodeJob>();
        let shared_rx = Arc::new(Mutex::new(rx));

        for worker_idx in 0..WAVEFORM_WORKERS {
            let rx_clone = Arc::clone(&shared_rx);
            let db_path = cache_db_path.clone();
            let in_flight_clone = Arc::clone(&in_flight);
            let failed_clone = Arc::clone(&failed);

            let _ = thread::Builder::new()
                .name(format!("soulsync-waveform-{worker_idx}"))
                .spawn(move || loop {
                    let job = {
                        let guard = match rx_clone.lock() {
                            Ok(g) => g,
                            Err(_) => break,
                        };
                        match guard.recv() {
                            Ok(j) => j,
                            Err(_) => break,
                        }
                    };

                    run_decode_with_unwind(
                        &db_path,
                        &job.key,
                        &in_flight_clone,
                        &failed_clone,
                        || decode_waveform_peaks(&job.abs_path, DEFAULT_WAVEFORM_BARS),
                    );
                });
        }

        Ok(Self {
            cache_db_path,
            in_flight,
            failed,
            tx,
        })
    }

    /// Never blocks IPC on audio decoding:
    /// - Cache hit -> `WaveformResponse::Ready { peaks }`
    /// - Known decode failure (in memory or persisted `"__FAILED__"`) -> `WaveformResponse::Unavailable`
    /// - Cache miss -> deduplicated enqueue to 2-thread worker pool & return `WaveformResponse::Pending`
    pub fn get_or_enqueue(&self, key: WaveformCacheKey, abs_path: PathBuf) -> WaveformResponse {
        match read_cached_peaks(&self.cache_db_path, &key) {
            Ok(Some(CachedWaveform::Ready(peaks))) => return WaveformResponse::Ready { peaks },
            Ok(Some(CachedWaveform::Failed)) => return WaveformResponse::Unavailable,
            _ => {}
        }

        if let Ok(f) = self.failed.lock() {
            if f.contains(&key) {
                return WaveformResponse::Unavailable;
            }
        }

        if !abs_path.is_file() {
            return WaveformResponse::Unavailable;
        }

        {
            let mut inflight = match self.in_flight.lock() {
                Ok(g) => g,
                Err(_) => return WaveformResponse::Unavailable,
            };
            if inflight.contains(&key) {
                return WaveformResponse::Pending;
            }
            inflight.insert(key.clone());
        }

        if self
            .tx
            .send(DecodeJob {
                key: key.clone(),
                abs_path,
            })
            .is_err()
        {
            if let Ok(mut inflight) = self.in_flight.lock() {
                inflight.remove(&key);
            }
            return WaveformResponse::Unavailable;
        }

        WaveformResponse::Pending
    }
}

fn open_cache_conn(db_path: &Path) -> Result<Connection, String> {
    let conn = Connection::open(db_path).map_err(|e| format!("sqlite open failed: {e}"))?;
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA busy_timeout = 5000;",
    )
    .map_err(|e| format!("sqlite pragma failed: {e}"))?;
    Ok(conn)
}

fn init_waveform_db(db_path: &Path) -> Result<(), String> {
    let conn = open_cache_conn(db_path)?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS waveform_cache (
            root_key TEXT NOT NULL,
            rel_path TEXT NOT NULL,
            size_bytes INTEGER NOT NULL,
            mtime_ns INTEGER NOT NULL,
            peaks_json TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (root_key, rel_path, size_bytes, mtime_ns)
        );",
    )
    .map_err(|e| format!("waveform table init failed: {e}"))?;
    Ok(())
}

fn read_cached_peaks(
    db_path: &Path,
    key: &WaveformCacheKey,
) -> Result<Option<CachedWaveform>, String> {
    let conn = open_cache_conn(db_path)?;
    let json: Option<String> = conn
        .query_row(
            "SELECT peaks_json FROM waveform_cache
             WHERE root_key = ?1 AND rel_path = ?2 AND size_bytes = ?3 AND mtime_ns = ?4",
            params![
                key.root_key,
                key.rel_path,
                key.size_bytes as i64,
                key.mtime_ns
            ],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| format!("waveform query failed: {e}"))?;

    match json {
        Some(raw) if raw == FAILED_MARKER => Ok(Some(CachedWaveform::Failed)),
        Some(raw) => {
            let peaks: Vec<f32> =
                serde_json::from_str(&raw).map_err(|e| format!("bad peaks json: {e}"))?;
            Ok(Some(CachedWaveform::Ready(peaks)))
        }
        None => Ok(None),
    }
}

fn write_cached_raw(db_path: &Path, key: &WaveformCacheKey, raw: &str) -> Result<(), String> {
    let conn = open_cache_conn(db_path)?;
    let now = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    conn.execute(
        "INSERT INTO waveform_cache (root_key, rel_path, size_bytes, mtime_ns, peaks_json, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(root_key, rel_path, size_bytes, mtime_ns)
         DO UPDATE SET peaks_json = excluded.peaks_json, updated_at = excluded.updated_at",
        params![
            key.root_key,
            key.rel_path,
            key.size_bytes as i64,
            key.mtime_ns,
            raw,
            now
        ],
    )
    .map_err(|e| format!("waveform cache insert failed: {e}"))?;
    Ok(())
}

fn write_cached_peaks(db_path: &Path, key: &WaveformCacheKey, peaks: &[f32]) -> Result<(), String> {
    let peaks_json = serde_json::to_string(peaks).map_err(|e| format!("serialize peaks: {e}"))?;
    write_cached_raw(db_path, key, &peaks_json)
}

fn write_cached_failure(db_path: &Path, key: &WaveformCacheKey) -> Result<(), String> {
    write_cached_raw(db_path, key, FAILED_MARKER)
}

/// Copy cached waveform rows to their new keys with `copy`, an `INSERT ... SELECT` that takes
/// over a row already holding a new key, then delete the rows at their old keys with `delete`,
/// in one transaction.
fn move_waveform_rows(
    db_path: &Path,
    (copy, copy_params): (&str, &[&dyn ToSql]),
    (delete, delete_params): (&str, &[&dyn ToSql]),
) -> Result<(), String> {
    let err = |e: rusqlite::Error| format!("waveform cache re-key failed: {e}");
    let mut conn = open_cache_conn(db_path)?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(err)?;
    let copy = format!(
        "INSERT INTO waveform_cache
            (root_key, rel_path, size_bytes, mtime_ns, peaks_json, updated_at)
         {copy}
         ON CONFLICT (root_key, rel_path, size_bytes, mtime_ns) DO UPDATE SET
            peaks_json = excluded.peaks_json, updated_at = excluded.updated_at"
    );
    tx.execute(&copy, copy_params).map_err(err)?;
    tx.execute(delete, delete_params).map_err(err)?;
    tx.commit().map_err(err)
}

/// Move cached waveform rows of the files under folder `old_dir` to the same place under
/// `new_dir`, after a folder rename. Both are NFC paths relative to the library root.
pub fn rekey_waveform_rows(
    db_path: &Path,
    root_key: &str,
    old_dir: &str,
    new_dir: &str,
) -> Result<(), String> {
    if old_dir == new_dir {
        return Ok(());
    }
    move_waveform_rows(
        db_path,
        (
            "SELECT root_key, ?3 || substr(rel_path, length(?2) + 1), size_bytes, mtime_ns,
                    peaks_json, updated_at
             FROM waveform_cache
             WHERE root_key = ?1 AND substr(rel_path, 1, length(?2) + 1) = ?2 || '/'",
            params![root_key, old_dir, new_dir],
        ),
        (
            "DELETE FROM waveform_cache
             WHERE root_key = ?1 AND substr(rel_path, 1, length(?2) + 1) = ?2 || '/'",
            params![root_key, old_dir],
        ),
    )
}

/// Move the cached waveform rows of one file to its new library root and relative path,
/// after a track move.
pub fn rekey_waveform_row(
    db_path: &Path,
    (old_root, old_rel): (&str, &str),
    (new_root, new_rel): (&str, &str),
) -> Result<(), String> {
    if (old_root, old_rel) == (new_root, new_rel) {
        return Ok(());
    }
    move_waveform_rows(
        db_path,
        (
            "SELECT ?3, ?4, size_bytes, mtime_ns, peaks_json, updated_at FROM waveform_cache
             WHERE root_key = ?1 AND rel_path = ?2",
            params![old_root, old_rel, new_root, new_rel],
        ),
        (
            "DELETE FROM waveform_cache WHERE root_key = ?1 AND rel_path = ?2",
            params![old_root, old_rel],
        ),
    )
}

/// Move a file's cached waveform row from its old size and mtime to the ones it has after a
/// fill-empty write. The write leaves the audio as it was, so the peaks stay valid.
pub fn rekey_waveform_after_fill_empty_write(
    db_path: &Path,
    (root_key, rel_path): (&str, &str),
    old: (u64, i64),
    new: (u64, i64),
) -> Result<(), String> {
    if old == new {
        return Ok(());
    }
    move_waveform_rows(
        db_path,
        (
            "SELECT root_key, rel_path, ?5, ?6, peaks_json, updated_at FROM waveform_cache
             WHERE root_key = ?1 AND rel_path = ?2 AND size_bytes = ?3 AND mtime_ns = ?4",
            params![root_key, rel_path, old.0 as i64, old.1, new.0 as i64, new.1],
        ),
        (
            "DELETE FROM waveform_cache
             WHERE root_key = ?1 AND rel_path = ?2 AND size_bytes = ?3 AND mtime_ns = ?4",
            params![root_key, rel_path, old.0 as i64, old.1],
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[derive(Debug, Deserialize)]
    struct GoldenWaveform {
        wav_file: String,
        bars: usize,
        peaks: Vec<f32>,
    }

    #[test]
    fn decodes_golden_wav_matching_shared_fixture_within_tolerance() {
        let fixtures_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures");
        let golden_json_path = fixtures_dir.join("waveform_golden.json");
        let raw = std::fs::read_to_string(&golden_json_path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", golden_json_path.display()));
        let golden: GoldenWaveform = serde_json::from_str(&raw).expect("valid golden json");

        let wav_path = fixtures_dir.join(&golden.wav_file);
        let decoded = decode_waveform_peaks(&wav_path, golden.bars)
            .unwrap_or_else(|e| panic!("symphonia decode failed for {}: {e}", wav_path.display()));

        assert_eq!(decoded.len(), 160);
        assert_eq!(decoded.len(), golden.peaks.len());

        for (i, (actual, expected)) in decoded.iter().zip(golden.peaks.iter()).enumerate() {
            let diff = (actual - expected).abs();
            assert!(
                diff <= 0.02,
                "bar {i} diverged beyond 0.02 tolerance: actual={actual}, expected={expected}, diff={diff}"
            );
        }
    }

    #[test]
    fn waveform_service_returns_pending_then_caches_ready_peaks() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let cache_db = tmp.path().join("library_cache.db");
        let service = WaveformService::new(cache_db).expect("waveform service");

        let wav_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav");
        let meta = std::fs::metadata(&wav_path).expect("wav metadata");

        let key = WaveformCacheKey {
            root_key: "dest".to_string(),
            rel_path: "golden/waveform_golden.wav".to_string(),
            size_bytes: meta.len(),
            mtime_ns: 123456789,
        };

        let first = service.get_or_enqueue(key.clone(), wav_path.clone());
        assert_eq!(first, WaveformResponse::Pending);

        let deadline = Instant::now() + Duration::from_secs(5);
        let ready_peaks = loop {
            match service.get_or_enqueue(key.clone(), wav_path.clone()) {
                WaveformResponse::Ready { peaks } => break peaks,
                WaveformResponse::Pending => {
                    assert!(Instant::now() < deadline, "timed out waiting for waveform");
                    thread::sleep(Duration::from_millis(25));
                }
                WaveformResponse::Unavailable => panic!("unexpected unavailable waveform"),
            }
        };

        assert_eq!(ready_peaks.len(), 160);
    }

    #[test]
    fn corrupt_and_panicking_decodes_persist_failed_marker_and_release_in_flight() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let cache_db = tmp.path().join("library_cache.db");
        let service = WaveformService::new(cache_db.clone()).expect("waveform service");

        // 1. Corrupt file -> Pending -> Unavailable, and persists "__FAILED__" across restarts
        let corrupt_path = tmp.path().join("corrupt.flac");
        std::fs::write(&corrupt_path, b"not a real flac file at all").unwrap();
        let corrupt_key = WaveformCacheKey {
            root_key: "dest".to_string(),
            rel_path: "Crate/corrupt.flac".to_string(),
            size_bytes: 27,
            mtime_ns: 999,
        };

        assert_eq!(
            service.get_or_enqueue(corrupt_key.clone(), corrupt_path.clone()),
            WaveformResponse::Pending
        );

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match service.get_or_enqueue(corrupt_key.clone(), corrupt_path.clone()) {
                WaveformResponse::Unavailable => break,
                WaveformResponse::Pending => {
                    assert!(
                        Instant::now() < deadline,
                        "timed out waiting for failure marker"
                    );
                    thread::sleep(Duration::from_millis(20));
                }
                WaveformResponse::Ready { .. } => {
                    panic!("corrupt file must not produce ready peaks")
                }
            }
        }

        // Fresh service (simulating app restart) must see "__FAILED__" immediately
        let restarted_service = WaveformService::new(cache_db.clone()).expect("restarted service");
        assert_eq!(
            restarted_service.get_or_enqueue(corrupt_key.clone(), corrupt_path.clone()),
            WaveformResponse::Unavailable
        );

        // 2. Panicking decoder caught by catch_unwind, drop guard removes from in_flight, persists "__FAILED__"
        let panic_path = tmp.path().join("panicking.flac");
        std::fs::write(&panic_path, b"panic trigger").unwrap();
        let panic_key = WaveformCacheKey {
            root_key: "dest".to_string(),
            rel_path: "Crate/panicking.flac".to_string(),
            size_bytes: 13,
            mtime_ns: 1001,
        };
        let in_flight = Arc::new(Mutex::new(HashSet::from([panic_key.clone()])));
        let failed = Arc::new(Mutex::new(HashSet::new()));

        run_decode_with_unwind(&cache_db, &panic_key, &in_flight, &failed, || {
            panic!("simulated symphonia decoder panic");
        });

        assert!(
            !in_flight.lock().unwrap().contains(&panic_key),
            "InFlightGuard must remove key even after panic"
        );
        assert!(failed.lock().unwrap().contains(&panic_key));
        assert_eq!(
            restarted_service.get_or_enqueue(panic_key, panic_path),
            WaveformResponse::Unavailable
        );
    }

    #[test]
    fn re_keying_waveform_rows_replaces_a_stale_row_at_the_new_key() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("cache.db");
        init_waveform_db(&db).unwrap();
        let key = |rel: &str, size: u64, mtime: i64| WaveformCacheKey {
            root_key: "dest".to_string(),
            rel_path: rel.to_string(),
            size_bytes: size,
            mtime_ns: mtime,
        };
        let peaks = |k: &WaveformCacheKey| match read_cached_peaks(&db, k).unwrap() {
            Some(CachedWaveform::Ready(p)) => Some(p),
            _ => None,
        };
        let count = || -> i64 {
            open_cache_conn(&db)
                .unwrap()
                .query_row("SELECT COUNT(*) FROM waveform_cache", [], |r| r.get(0))
                .unwrap()
        };

        // Folder rename: a stale row already sits at the renamed path.
        write_cached_peaks(&db, &key("Warmup/a.wav", 10, 1), &[0.5]).unwrap();
        write_cached_peaks(&db, &key("Early/a.wav", 10, 1), &[0.1]).unwrap();
        write_cached_peaks(&db, &key("Warmupper/b.wav", 10, 1), &[0.7]).unwrap();
        rekey_waveform_rows(&db, "dest", "Warmup", "Early").unwrap();
        assert_eq!(peaks(&key("Early/a.wav", 10, 1)), Some(vec![0.5]));
        assert_eq!(peaks(&key("Warmup/a.wav", 10, 1)), None);
        assert_eq!(peaks(&key("Warmupper/b.wav", 10, 1)), Some(vec![0.7]));
        assert_eq!(count(), 2);

        // Track move to a path that holds a stale row.
        write_cached_peaks(&db, &key("Peak/a.wav", 10, 1), &[0.2]).unwrap();
        rekey_waveform_row(&db, ("dest", "Early/a.wav"), ("dest", "Peak/a.wav")).unwrap();
        assert_eq!(peaks(&key("Peak/a.wav", 10, 1)), Some(vec![0.5]));
        assert_eq!(peaks(&key("Early/a.wav", 10, 1)), None);
        assert_eq!(count(), 2);

        // Fill-empty write to a size and mtime that a stale row holds.
        write_cached_peaks(&db, &key("Peak/a.wav", 20, 2), &[0.3]).unwrap();
        rekey_waveform_after_fill_empty_write(&db, ("dest", "Peak/a.wav"), (10, 1), (20, 2))
            .unwrap();
        assert_eq!(peaks(&key("Peak/a.wav", 20, 2)), Some(vec![0.5]));
        assert_eq!(peaks(&key("Peak/a.wav", 10, 1)), None);
        assert_eq!(count(), 2);
    }
}
