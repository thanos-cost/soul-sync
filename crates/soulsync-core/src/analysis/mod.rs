//! Analysis of a file's audio into its detected key and detected BPM.
//!
//! `AnalysisService` works through the analysis backlog in the background. A dispatcher thread
//! hands files to a pool of worker threads at the utility QoS class, so playback and the UI
//! win any contest for the CPU. Each worker stores its result through `LibraryState` as soon
//! as it comes out.

pub mod keyfinder;
pub mod tempo;

use std::collections::HashSet;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::audio_decode::decode_mono_with_rate;
use crate::harmonic::CamelotKey;
use crate::library::LibraryState;
use keyfinder::KeyFinderSession;
use tempo::estimate_bpm;

/// One file of the analysis backlog.
#[derive(Debug, Clone, PartialEq)]
pub struct AnalysisJob {
    pub file_id: i64,
    pub abs_path: PathBuf,
    /// The file lacks a parseable key tag.
    pub needs_key: bool,
    /// The file lacks a parseable BPM tag.
    pub needs_bpm: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AnalysisOutcome {
    /// Done even when only one value came out.
    Done {
        key: Option<CamelotKey>,
        bpm: Option<f32>,
    },
    Failed(String),
    /// A format the decoder cannot read, such as Opus.
    Unsupported,
    /// The file is missing, for example moved mid-flight. Never stored.
    Retry,
}

pub type Analyzer = Arc<dyn Fn(&AnalysisJob) -> AnalysisOutcome + Send + Sync>;

pub type ProgressListener = Arc<dyn Fn(AnalysisProgress) + Send + Sync>;

/// How far analysis has come through the analysis backlog. `done` and `failed` count from the
/// moment the backlog last started.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
pub struct AnalysisProgress {
    /// Files still in the analysis backlog, including the ones being analyzed.
    pub queued: usize,
    /// Files analyzed, including unsupported formats.
    pub done: usize,
    pub failed: usize,
    pub active: bool,
}

/// Progress reaches the listener at most this often while analysis runs.
const PROGRESS_INTERVAL: Duration = Duration::from_millis(500);

/// Pending fill-empty writes run after each recorded result and at least this often, so a
/// write that waited for the playback pin runs soon after another track plays.
const FILL_EMPTY_WRITE_INTERVAL: Duration = Duration::from_secs(30);

/// Half the available cores, clamped to 1 to 4. The M1 gets 4.
pub fn default_worker_count() -> usize {
    let cores = thread::available_parallelism().map_or(1, |n| n.get());
    (cores / 2).clamp(1, 4)
}

enum Message {
    /// The library changed on disk: look at the backlog again, including set-aside files.
    Nudge,
    Finished {
        file_id: i64,
        end: JobEnd,
    },
    Stop,
}

enum JobEnd {
    Done,
    Failed,
    /// Not stored, such as a missing file. It waits for the next nudge.
    SetAside,
}

/// Background analysis of the analysis backlog. Dropping it stops the threads once their
/// current files finish.
pub struct AnalysisService {
    messages: Sender<Message>,
    progress: Arc<Mutex<AnalysisProgress>>,
}

impl AnalysisService {
    pub fn new(
        library: Arc<LibraryState>,
        workers: usize,
        analyzer: Analyzer,
        on_progress: ProgressListener,
    ) -> Arc<Self> {
        let workers = workers.max(1);
        let (messages, inbox) = mpsc::channel();
        let (jobs, job_inbox) = mpsc::channel::<AnalysisJob>();
        let job_inbox = Arc::new(Mutex::new(job_inbox));

        for n in 0..workers {
            let job_inbox = Arc::clone(&job_inbox);
            let library = Arc::clone(&library);
            let analyzer = Arc::clone(&analyzer);
            let messages = messages.clone();
            let spawned = thread::Builder::new()
                .name(format!("soulsync-analysis-{n}"))
                .spawn(move || {
                    set_utility_qos();
                    run_worker(&job_inbox, &library, &analyzer, &messages);
                });
            if let Err(err) = spawned {
                tracing::warn!("analysis worker {n} did not start: {err}");
            }
        }

        let progress = Arc::new(Mutex::new(AnalysisProgress::default()));
        let dispatcher = Dispatcher {
            library,
            workers,
            jobs,
            inbox,
            progress: Arc::clone(&progress),
            on_progress,
            in_flight: HashSet::new(),
            set_aside: HashSet::new(),
            done: 0,
            failed: 0,
            sent: AnalysisProgress::default(),
            sent_at: None,
            unsent: false,
            fill_empty_writes_at: Instant::now(),
        };
        let spawned = thread::Builder::new()
            .name("soulsync-analysis".to_string())
            .spawn(move || {
                // The first backlog read may run the startup scan. It runs before the QoS drop,
                // so the library loads at normal priority.
                let _ = dispatcher.library.ensure_scanned();
                set_utility_qos();
                dispatcher.run();
            });
        if let Err(err) = spawned {
            tracing::warn!("analysis dispatcher did not start: {err}");
        }

        Arc::new(Self { messages, progress })
    }

    /// Look at the analysis backlog again, for example after a rescan found new files.
    pub fn nudge(&self) {
        let _ = self.messages.send(Message::Nudge);
    }

    pub fn progress(&self) -> AnalysisProgress {
        self.progress.lock().map(|p| *p).unwrap_or_default()
    }
}

impl Drop for AnalysisService {
    fn drop(&mut self) {
        let _ = self.messages.send(Message::Stop);
    }
}

struct Dispatcher {
    library: Arc<LibraryState>,
    workers: usize,
    jobs: Sender<AnalysisJob>,
    inbox: Receiver<Message>,
    progress: Arc<Mutex<AnalysisProgress>>,
    on_progress: ProgressListener,
    /// File IDs the workers hold. The backlog leaves them out, so no file runs twice at once.
    in_flight: HashSet<i64>,
    set_aside: HashSet<i64>,
    done: usize,
    failed: usize,
    /// The progress the listener last got, and when.
    sent: AnalysisProgress,
    sent_at: Option<Instant>,
    /// Progress changed since the listener last got it.
    unsent: bool,
    /// When pending fill-empty writes last ran.
    fill_empty_writes_at: Instant,
}

impl Dispatcher {
    fn run(mut self) {
        loop {
            self.refill();
            let mut wait =
                FILL_EMPTY_WRITE_INTERVAL.saturating_sub(self.fill_empty_writes_at.elapsed());
            if self.unsent {
                wait = wait.min(self.sent_at.map_or(Duration::ZERO, |at| {
                    PROGRESS_INTERVAL.saturating_sub(at.elapsed())
                }));
            }
            let message = match self.inbox.recv_timeout(wait) {
                Ok(message) => Some(message),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => return,
            };
            let mut recorded = false;
            match message {
                None => {}
                Some(Message::Stop) => return,
                Some(Message::Nudge) => self.set_aside.clear(),
                Some(Message::Finished { file_id, end }) => {
                    self.in_flight.remove(&file_id);
                    match end {
                        JobEnd::Done => self.done += 1,
                        JobEnd::Failed => self.failed += 1,
                        JobEnd::SetAside => {
                            self.set_aside.insert(file_id);
                        }
                    }
                    recorded = true;
                }
            }
            if recorded || self.fill_empty_writes_at.elapsed() >= FILL_EMPTY_WRITE_INTERVAL {
                self.run_fill_empty_writes();
            }
        }
    }

    /// Run the pending fill-empty writes, one file at a time.
    fn run_fill_empty_writes(&mut self) {
        if let Err(err) = self
            .library
            .flush_pending_fill_empty_writes_except(&self.in_flight)
        {
            tracing::warn!("fill-empty writes stopped: {err}");
        }
        self.fill_empty_writes_at = Instant::now();
    }

    /// Hand the next backlog files to idle workers and publish the progress.
    fn refill(&mut self) {
        let exclude: HashSet<i64> = self.in_flight.union(&self.set_aside).copied().collect();
        let backlog = self.library.analysis_backlog(usize::MAX, &exclude);
        let queued = backlog.len() + self.in_flight.len();
        let idle = self.workers.saturating_sub(self.in_flight.len());
        for job in backlog.into_iter().take(idle) {
            let file_id = job.file_id;
            if self.jobs.send(job).is_err() {
                break;
            }
            self.in_flight.insert(file_id);
        }
        self.publish(queued);
    }

    /// Store the progress, and send it to the listener when the backlog starts, when it drains,
    /// and at most every `PROGRESS_INTERVAL` while it runs.
    fn publish(&mut self, queued: usize) {
        let active = queued > 0;
        if active && !self.sent.active {
            self.done = 0;
            self.failed = 0;
        }
        let now = AnalysisProgress {
            queued,
            done: self.done,
            failed: self.failed,
            active,
        };
        if let Ok(mut progress) = self.progress.lock() {
            *progress = now;
        }
        if now == self.sent {
            self.unsent = false;
            return;
        }
        let due = self
            .sent_at
            .is_none_or(|at| at.elapsed() >= PROGRESS_INTERVAL);
        if active != self.sent.active || due {
            (self.on_progress)(now);
            self.sent = now;
            self.sent_at = Some(Instant::now());
            self.unsent = false;
        } else {
            self.unsent = true;
        }
    }
}

fn run_worker(
    jobs: &Mutex<Receiver<AnalysisJob>>,
    library: &LibraryState,
    analyzer: &Analyzer,
    messages: &Sender<Message>,
) {
    loop {
        let job = {
            let Ok(inbox) = jobs.lock() else { return };
            match inbox.recv() {
                Ok(job) => job,
                Err(_) => return,
            }
        };
        let outcome = catch_unwind(AssertUnwindSafe(|| analyzer(&job))).unwrap_or_else(|panic| {
            let text = panic
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "unknown panic".to_string());
            AnalysisOutcome::Failed(format!("analysis panicked: {text}"))
        });
        let end = match &outcome {
            AnalysisOutcome::Done { .. } | AnalysisOutcome::Unsupported => JobEnd::Done,
            AnalysisOutcome::Failed(_) => JobEnd::Failed,
            AnalysisOutcome::Retry => JobEnd::SetAside,
        };
        let end = match library.record_analysis(&job, outcome) {
            Ok(()) => end,
            Err(err) => {
                tracing::warn!("analysis result for file {} not stored: {err}", job.file_id);
                JobEnd::SetAside
            }
        };
        let finished = Message::Finished {
            file_id: job.file_id,
            end,
        };
        if messages.send(finished).is_err() {
            return;
        }
    }
}

/// Put the calling thread in the utility QoS class, below playback and the UI.
#[cfg(target_os = "macos")]
fn set_utility_qos() {
    // SAFETY: changes only the calling thread's own QoS class and takes no pointers.
    let rc =
        unsafe { libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_UTILITY, 0) };
    if rc != 0 {
        tracing::warn!("analysis thread QoS not set: error {rc}");
    }
}

#[cfg(not(target_os = "macos"))]
fn set_utility_qos() {}

/// Errors from `decode_mono_with_rate` that mean the decoder cannot read the file at all.
const UNSUPPORTED_DECODE_ERRORS: [&str; 4] = [
    "probe failed",
    "no decodable audio track",
    "decoder init failed",
    "audio stream contained zero decoded frames",
];

/// The default analyzer. One decode of the file feeds every block to libKeyFinder and keeps
/// the whole file's mono samples for `estimate_bpm`, about 10.6 MB per minute at 44.1 kHz. It
/// looks only for the values the job needs.
pub fn analyze_file(job: &AnalysisJob) -> AnalysisOutcome {
    let mut sample_rate = 0;
    let mut key_session: Option<KeyFinderSession> = None;
    let mut bpm_samples: Vec<f32> = Vec::new();
    let decoded = decode_mono_with_rate(&job.abs_path, &mut |block, block_rate| {
        if sample_rate == 0 {
            sample_rate = block_rate;
            // A sample rate libKeyFinder refuses leaves the key out.
            key_session = job
                .needs_key
                .then(|| KeyFinderSession::new(sample_rate).ok())
                .flatten();
        }
        if let Some(session) = key_session.as_mut() {
            session.feed(block);
        }
        if job.needs_bpm {
            bpm_samples.extend_from_slice(block);
        }
    });
    match decoded {
        Ok(_) => AnalysisOutcome::Done {
            key: key_session.and_then(KeyFinderSession::finish),
            bpm: job
                .needs_bpm
                .then(|| estimate_bpm(&bpm_samples, sample_rate))
                .flatten(),
        },
        Err(_) if !job.abs_path.exists() => AnalysisOutcome::Retry,
        Err(err) if UNSUPPORTED_DECODE_ERRORS.iter().any(|e| err.starts_with(e)) => {
            AnalysisOutcome::Unsupported
        }
        Err(err) => AnalysisOutcome::Failed(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::{ChangeReason, LibraryChange, LibraryObserver};
    use crate::harmonic::KeyMode;
    use crate::library::{AnalysisState, Track, ValueSource};
    use std::collections::{BTreeMap, HashMap};
    use std::fs;
    use std::path::Path;
    use std::time::SystemTime;

    const A_MINOR: CamelotKey = CamelotKey {
        number: 8,
        mode: KeyMode::Minor,
    };

    fn fixtures() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures")
    }

    /// A temp folder with a dest root holding copies of fixture files: `(rel_path, fixture)`.
    fn library_with(files: &[(&str, &str)]) -> (tempfile::TempDir, PathBuf) {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_dir = tmp.path().join("SoulseekSync");
        fs::create_dir_all(&dest_dir).unwrap();
        for (rel, fixture) in files {
            let path = dest_dir.join(rel);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::copy(fixtures().join(fixture), path).unwrap();
        }
        (tmp, dest_dir)
    }

    const UNTAGGED: &str = "waveform_golden.wav";

    #[derive(Default)]
    struct RecordingObserver {
        changes: Mutex<Vec<LibraryChange>>,
    }

    impl LibraryObserver for RecordingObserver {
        fn changed(&self, change: LibraryChange) {
            self.changes.lock().unwrap().push(change);
        }
    }

    fn open_library(
        tmp: &tempfile::TempDir,
        dest_dir: &Path,
        observer: Arc<RecordingObserver>,
    ) -> Arc<LibraryState> {
        let app_db = Arc::new(
            crate::app_db::AppDb::open(&tmp.path().join("library.db"), &[crate::core_migrations()])
                .unwrap(),
        );
        let state = LibraryState::new(
            tmp.path().to_path_buf(),
            tmp.path().join("library_cache.db"),
            app_db,
            observer,
        )
        .unwrap();
        state
            .set_library_root(dest_dir.to_string_lossy().into_owned())
            .unwrap();
        state
    }

    /// Progress the listener got, in order.
    type Heard = Arc<Mutex<Vec<AnalysisProgress>>>;

    fn start(
        state: &Arc<LibraryState>,
        workers: usize,
        analyzer: Analyzer,
    ) -> (Arc<AnalysisService>, Heard) {
        let heard: Heard = Arc::default();
        let sink = Arc::clone(&heard);
        let service = AnalysisService::new(
            Arc::clone(state),
            workers,
            analyzer,
            Arc::new(move |p| sink.lock().unwrap().push(p)),
        );
        (service, heard)
    }

    /// Wait until the listener has heard the analysis backlog drain `times` times.
    fn wait_for_drain(heard: &Heard, times: usize) {
        let start = Instant::now();
        loop {
            let drains = heard.lock().unwrap().iter().filter(|p| !p.active).count();
            if drains >= times {
                return;
            }
            assert!(
                start.elapsed() < Duration::from_secs(20),
                "analysis never drained: {:?}",
                heard.lock().unwrap()
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn file_name(job: &AnalysisJob) -> String {
        job.abs_path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .into_owned()
    }

    /// What a track shows: key, BPM and analysis state.
    type ShownTrack = (
        Option<(String, ValueSource)>,
        Option<(f32, ValueSource)>,
        AnalysisState,
    );

    /// What each track shows, keyed by relative path.
    type Shown = BTreeMap<String, ShownTrack>;

    fn shown_tracks(tracks: &[Track]) -> Shown {
        tracks
            .iter()
            .map(|t| {
                (
                    t.rel_path.clone(),
                    (
                        t.key.as_ref().map(|k| (k.camelot.clone(), k.source)),
                        t.bpm.as_ref().map(|b| (b.value, b.source)),
                        t.analysis,
                    ),
                )
            })
            .collect()
    }

    fn shown(state: &LibraryState) -> Shown {
        shown_tracks(&state.list_tracks(None).unwrap())
    }

    fn detected(key: &str, bpm: f32) -> ShownTrack {
        (
            Some((key.to_string(), ValueSource::Analysis)),
            Some((bpm, ValueSource::Analysis)),
            AnalysisState::Done,
        )
    }

    #[test]
    fn queued_tracks_show_detected_values_as_each_finishes_and_keep_them_across_a_rescan_and_a_restart(
    ) {
        let (tmp, dest_dir) = library_with(&[
            ("Crate/01 - One.wav", UNTAGGED),
            ("Crate/02 - Two.wav", UNTAGGED),
        ]);
        let observer = Arc::new(RecordingObserver::default());
        let state = open_library(&tmp, &dest_dir, Arc::clone(&observer));
        // Point fill-empty writes at another volume so this test observes detected values held
        // in the app database instead of values already written into file tags.
        state.set_temp_dir_for_test(PathBuf::from("/dev"));
        assert!(shown(&state).values().all(|s| s.2 == AnalysisState::Queued));

        let (service, heard) = start(
            &state,
            2,
            Arc::new(|_job: &AnalysisJob| AnalysisOutcome::Done {
                key: Some(A_MINOR),
                bpm: Some(123.4),
            }),
        );
        wait_for_drain(&heard, 1);

        let expected: Shown = [
            ("Crate/01 - One.wav".to_string(), detected("8A", 123.4)),
            ("Crate/02 - Two.wav".to_string(), detected("8A", 123.4)),
        ]
        .into();
        assert_eq!(shown(&state), expected);

        // One `analysis` change per track, each carrying the fresh record.
        let changes = observer.changes.lock().unwrap().clone();
        let analysis: Vec<&LibraryChange> = changes
            .iter()
            .filter(|c| c.reason == ChangeReason::Analysis)
            .collect();
        assert_eq!(analysis.len(), 2);
        let carried: Vec<Track> = analysis.iter().flat_map(|c| c.tracks.clone()).collect();
        assert_eq!(shown_tracks(&carried), expected);

        // Progress: the backlog starts with both files and drains with both done.
        let heard = heard.lock().unwrap().clone();
        assert_eq!(
            heard.first(),
            Some(&AnalysisProgress {
                queued: 2,
                done: 0,
                failed: 0,
                active: true
            })
        );
        assert_eq!(
            heard.last(),
            Some(&AnalysisProgress {
                queued: 0,
                done: 2,
                failed: 0,
                active: false
            })
        );
        assert_eq!(
            service.progress(),
            AnalysisProgress {
                queued: 0,
                done: 2,
                failed: 0,
                active: false
            }
        );

        state.rescan(None).unwrap();
        assert_eq!(shown(&state), expected);

        drop(service);
        drop(state);
        let restarted = open_library(&tmp, &dest_dir, Arc::default());
        assert_eq!(shown(&restarted), expected);
        assert!(restarted
            .analysis_backlog(usize::MAX, &HashSet::new())
            .is_empty());
    }

    #[test]
    fn failures_and_panics_are_stored_and_a_retry_is_never_stored() {
        let (tmp, dest_dir) = library_with(&[
            ("Crate/01 - Fails.wav", UNTAGGED),
            ("Crate/02 - Panics.wav", UNTAGGED),
            ("Crate/03 - Missing.wav", UNTAGGED),
        ]);
        let state = open_library(&tmp, &dest_dir, Arc::default());
        let calls: Arc<Mutex<HashMap<String, usize>>> = Arc::default();
        let counted = Arc::clone(&calls);
        let (service, heard) = start(
            &state,
            2,
            Arc::new(move |job: &AnalysisJob| {
                let name = file_name(job);
                *counted.lock().unwrap().entry(name.clone()).or_default() += 1;
                match name.as_str() {
                    "01 - Fails.wav" => AnalysisOutcome::Failed("corrupt frame".to_string()),
                    "02 - Panics.wav" => panic!("analyzer bug"),
                    _ => AnalysisOutcome::Retry,
                }
            }),
        );
        wait_for_drain(&heard, 1);

        let failed = (None, None, AnalysisState::Failed);
        let expected: Shown = [
            ("Crate/01 - Fails.wav".to_string(), failed.clone()),
            ("Crate/02 - Panics.wav".to_string(), failed.clone()),
            (
                "Crate/03 - Missing.wav".to_string(),
                (None, None, AnalysisState::Queued),
            ),
        ]
        .into();
        assert_eq!(shown(&state), expected);
        assert_eq!(
            heard.lock().unwrap().last(),
            Some(&AnalysisProgress {
                queued: 0,
                done: 0,
                failed: 2,
                active: false
            })
        );

        // A nudge, as after a rescan, tries the retried file again, and only that one.
        service.nudge();
        wait_for_drain(&heard, 2);
        let calls_now = calls.lock().unwrap().clone();
        assert_eq!(calls_now["01 - Fails.wav"], 1);
        assert_eq!(calls_now["02 - Panics.wav"], 1);
        assert_eq!(calls_now["03 - Missing.wav"], 2);

        drop(service);
        drop(state);
        let restarted = open_library(&tmp, &dest_dir, Arc::default());
        assert_eq!(shown(&restarted), expected);
        let backlog: Vec<String> = restarted
            .analysis_backlog(usize::MAX, &HashSet::new())
            .iter()
            .map(file_name)
            .collect();
        assert_eq!(backlog, vec!["03 - Missing.wav"]);
    }

    #[test]
    fn a_file_moved_between_enqueue_and_record_keeps_its_result() {
        let (tmp, dest_dir) = library_with(&[("Crate/01 - Moving.wav", UNTAGGED)]);
        let state = open_library(&tmp, &dest_dir, Arc::default());
        // Keep fill-empty writes out of the moved file so this test checks the app database row.
        state.set_temp_dir_for_test(PathBuf::from("/dev"));
        let (started_tx, started_rx) = mpsc::channel::<()>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let started_tx = Mutex::new(started_tx);
        let go_rx = Mutex::new(go_rx);
        let (_service, heard) = start(
            &state,
            1,
            Arc::new(move |_job: &AnalysisJob| {
                started_tx.lock().unwrap().send(()).unwrap();
                go_rx.lock().unwrap().recv().unwrap();
                AnalysisOutcome::Done {
                    key: Some(A_MINOR),
                    bpm: Some(120.0),
                }
            }),
        );

        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        fs::create_dir_all(dest_dir.join("Other")).unwrap();
        fs::rename(
            dest_dir.join("Crate/01 - Moving.wav"),
            dest_dir.join("Other/01 - Moving.wav"),
        )
        .unwrap();
        state.rescan(None).unwrap();
        go_tx.send(()).unwrap();
        wait_for_drain(&heard, 1);

        let expected: Shown = [("Other/01 - Moving.wav".to_string(), detected("8A", 120.0))].into();
        assert_eq!(shown(&state), expected);
    }

    fn set_mtime(path: &Path, age: Duration) {
        let file = fs::File::options().write(true).open(path).unwrap();
        file.set_modified(SystemTime::now() - age).unwrap();
    }

    #[test]
    fn analysis_follows_playlist_order_then_track_order_and_skips_files_with_key_and_bpm_tags() {
        let (tmp, dest_dir) = library_with(&[
            ("A Crate/02 - Two.wav", UNTAGGED),
            ("A Crate/01 - One.wav", UNTAGGED),
            ("B Crate/01 - Untagged.wav", UNTAGGED),
            // TKEY "7m" and TBPM "124".
            (
                "B Crate/02 - Tagged.wav",
                "tags/golden_tkey_7m_tbpm_124.wav",
            ),
            // A Mixed In Key key, and BPM "0", which is an empty field.
            (
                "B Crate/03 - Key only.flac",
                "tags/golden_mik_key_fsharpm_bpm_0.flac",
            ),
            ("Loose.wav", UNTAGGED),
        ]);
        // Crates order newest first, so B Crate comes before A Crate. Loose tracks come last.
        for (rel, hours) in [("A Crate/01 - One.wav", 2), ("A Crate/02 - Two.wav", 2)] {
            set_mtime(&dest_dir.join(rel), Duration::from_secs(hours * 3600));
        }
        for rel in [
            "B Crate/01 - Untagged.wav",
            "B Crate/02 - Tagged.wav",
            "B Crate/03 - Key only.flac",
        ] {
            set_mtime(&dest_dir.join(rel), Duration::from_secs(3600));
        }
        let state = open_library(&tmp, &dest_dir, Arc::default());
        let calls: Arc<Mutex<Vec<(String, bool, bool)>>> = Arc::default();
        let seen = Arc::clone(&calls);
        let (_service, heard) = start(
            &state,
            1,
            Arc::new(move |job: &AnalysisJob| {
                seen.lock()
                    .unwrap()
                    .push((file_name(job), job.needs_key, job.needs_bpm));
                AnalysisOutcome::Done {
                    key: None,
                    bpm: None,
                }
            }),
        );
        wait_for_drain(&heard, 1);

        let call = |name: &str, needs_key, needs_bpm| (name.to_string(), needs_key, needs_bpm);
        assert_eq!(
            *calls.lock().unwrap(),
            vec![
                call("01 - Untagged.wav", true, true),
                call("03 - Key only.flac", false, true),
                call("01 - One.wav", true, true),
                call("02 - Two.wav", true, true),
                call("Loose.wav", true, true),
            ]
        );
        assert_eq!(
            shown(&state)["B Crate/02 - Tagged.wav"].2,
            AnalysisState::NotNeeded
        );
    }

    /// Write 16-bit mono PCM samples as a WAV file.
    fn write_wav(path: &Path, samples: &[f32], sample_rate: u32) {
        let data_len = (samples.len() * 2) as u32;
        let mut bytes = Vec::with_capacity(44 + data_len as usize);
        bytes.extend_from_slice(b"RIFF");
        bytes.extend_from_slice(&(36 + data_len).to_le_bytes());
        bytes.extend_from_slice(b"WAVEfmt ");
        bytes.extend_from_slice(&16u32.to_le_bytes());
        bytes.extend_from_slice(&1u16.to_le_bytes()); // PCM
        bytes.extend_from_slice(&1u16.to_le_bytes()); // mono
        bytes.extend_from_slice(&sample_rate.to_le_bytes());
        bytes.extend_from_slice(&(sample_rate * 2).to_le_bytes());
        bytes.extend_from_slice(&2u16.to_le_bytes());
        bytes.extend_from_slice(&16u16.to_le_bytes());
        bytes.extend_from_slice(b"data");
        bytes.extend_from_slice(&data_len.to_le_bytes());
        for s in samples {
            bytes.extend_from_slice(&((s.clamp(-1.0, 1.0) * 32_767.0) as i16).to_le_bytes());
        }
        fs::write(path, bytes).unwrap();
    }

    /// `secs` of an A minor triad (A3, C4, E4), under 10 ms clicks at `bpm` when given.
    fn a_minor_with_clicks(sample_rate: u32, bpm: Option<f64>, secs: f64) -> Vec<f32> {
        let rate = f64::from(sample_rate);
        let period = bpm.map(|bpm| (rate * 60.0 / bpm).round() as usize);
        let click = sample_rate as usize / 100;
        (0..(rate * secs) as usize)
            .map(|i| {
                let t = i as f64 / rate;
                let triad: f64 = [220.0, 261.63, 329.63]
                    .iter()
                    .map(|f| (std::f64::consts::TAU * f * t).sin())
                    .sum();
                let click = match period {
                    Some(period) if i % period < click => 0.5,
                    _ => 0.0,
                };
                (triad / 8.0 + click) as f32
            })
            .collect()
    }

    fn job_for(path: &Path) -> AnalysisJob {
        AnalysisJob {
            file_id: 1,
            abs_path: path.to_path_buf(),
            needs_key: true,
            needs_bpm: true,
        }
    }

    fn bpm_of(outcome: &AnalysisOutcome) -> f32 {
        match outcome {
            AnalysisOutcome::Done { bpm: Some(bpm), .. } => *bpm,
            other => panic!("expected a detected BPM, got {other:?}"),
        }
    }

    #[test]
    fn analyze_file_detects_key_and_bpm_from_one_decode_and_looks_only_for_needed_values() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("a minor at 120.wav");
        write_wav(
            &path,
            &a_minor_with_clicks(22_050, Some(120.0), 30.0),
            22_050,
        );

        let outcome = analyze_file(&job_for(&path));
        assert!(
            matches!(
                outcome,
                AnalysisOutcome::Done {
                    key: Some(A_MINOR),
                    ..
                }
            ),
            "{outcome:?}"
        );
        assert!((bpm_of(&outcome) - 120.0).abs() <= 1.0, "{outcome:?}");

        let bpm_only = AnalysisJob {
            needs_key: false,
            ..job_for(&path)
        };
        assert!(matches!(
            analyze_file(&bpm_only),
            AnalysisOutcome::Done {
                key: None,
                bpm: Some(_)
            }
        ));
        let key_only = AnalysisJob {
            needs_bpm: false,
            ..job_for(&path)
        };
        assert_eq!(
            analyze_file(&key_only),
            AnalysisOutcome::Done {
                key: Some(A_MINOR),
                bpm: None
            }
        );
    }

    #[test]
    fn the_bpm_comes_from_the_whole_file() {
        // 128 BPM for the first minute and the last 3 minutes, 90 BPM from 60 s to 240 s. Any
        // 180 s window from 60 s hears only 90 BPM; the whole file is mostly 128 BPM.
        let rate = 11_025;
        let mut samples = a_minor_with_clicks(rate, Some(128.0), 60.0);
        samples.extend(a_minor_with_clicks(rate, Some(90.0), 180.0));
        samples.extend(a_minor_with_clicks(rate, Some(128.0), 180.0));
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("long middle section.wav");
        write_wav(&path, &samples, rate);

        let bpm = bpm_of(&analyze_file(&job_for(&path)));
        assert!((bpm - 128.0).abs() <= 1.0, "got {bpm}");
    }

    #[test]
    fn analyze_file_gives_retry_for_a_missing_file_and_unsupported_for_an_undecodable_one() {
        let tmp = tempfile::tempdir().unwrap();
        assert_eq!(
            analyze_file(&job_for(&tmp.path().join("gone.wav"))),
            AnalysisOutcome::Retry
        );

        let junk = tmp.path().join("not audio.mp3");
        fs::write(&junk, b"plain text, not an MP3 frame").unwrap();
        assert_eq!(analyze_file(&job_for(&junk)), AnalysisOutcome::Unsupported);
    }

    #[test]
    fn each_recorded_result_is_written_into_the_files_empty_tags() {
        let (tmp, dest_dir) = library_with(&[
            ("Crate/01 - One.wav", UNTAGGED),
            ("Crate/02 - Two.wav", UNTAGGED),
        ]);
        let state = open_library(&tmp, &dest_dir, Arc::default());
        let (_service, heard) = start(
            &state,
            2,
            Arc::new(|_job: &AnalysisJob| AnalysisOutcome::Done {
                key: Some(A_MINOR),
                bpm: Some(123.4),
            }),
        );
        wait_for_drain(&heard, 1);

        let from_file: ShownTrack = (
            Some(("8A".to_string(), ValueSource::Tag)),
            Some((123.0, ValueSource::Tag)),
            AnalysisState::NotNeeded,
        );
        let start = Instant::now();
        while shown(&state).values().any(|s| *s != from_file) {
            assert!(
                start.elapsed() < Duration::from_secs(20),
                "{:?}",
                shown(&state)
            );
            thread::sleep(Duration::from_millis(10));
        }
    }
}
