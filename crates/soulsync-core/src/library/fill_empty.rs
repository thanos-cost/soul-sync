//! Fill-empty writes driven by the library: the analysis dispatcher calls
//! `flush_pending_fill_empty_writes_except`, which writes each pending file one at a time.
//!
//! Prepare runs outside the index lock: `fill_empty_writer` re-reads the file, clones it into the
//! temp folder and writes the clone. Commit runs under the index lock and then the snapshot
//! write lock: it leaves the write pending while the file holds the playback pin, gives up
//! when the file moved, was replaced or was edited in place since prepare, and otherwise
//! renames the clone over the file, records the written values and patches the walk, the index
//! and the `files` row. After the locks are released it flushes the folder, moves the cache
//! rows to the file's new size and mtime so the file is not probed or decoded again, and
//! reports an `analysis` change. A state update from a flush applies only while the analysis
//! row still holds the pending write the flush read, so a fresh analysis is never lost.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

use super::index::build_index;
use super::meta_cache::{replace_meta_row_after_fill_empty_write, CachedTrackMeta};
use super::scan::{file_inode, system_time_to_iso, system_time_to_mtime_ns, RootWalk};
use super::{LibraryState, RootSpec};
use crate::analysis::keyfinder::KEY_ANALYZER_ID;
use crate::analysis::tempo::BPM_ANALYZER_ID;
use crate::events::{ChangeReason, LibraryChange};
use crate::file_ops::{desktop_temp_dir, fsync_dir, remove_stale_temp_files};
use crate::fill_empty_writer::{prepare_fill_empty, PrepareOutcome, PreparedWrite, SourceStamp};
use crate::harmonic::parse_key_tag;
use crate::library_db::{FillEmptyWrite, PendingFillEmptyWrite};
use crate::waveform::rekey_waveform_after_fill_empty_write;

/// A prepared write of one file, the path the file had when it was cloned, and the pending
/// write it was prepared from.
pub(super) struct FillEmptyWriteJob {
    file_id: i64,
    abs_path: PathBuf,
    prepared: PreparedWrite,
    pending: PendingFillEmptyWrite,
}

/// How a commit ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CommitEnd {
    Written,
    /// The file holds the playback pin. The write stays pending.
    Pinned,
    /// The file moved, vanished, was replaced or was edited in place since prepare, or a fresh
    /// analysis replaced the pending write. The write stays pending.
    Stale,
    /// The rename failed. The write is marked failed.
    Failed,
}

/// What a commit changed, for the steps after the locks are released.
struct Committed {
    root_key: String,
    rel_path: String,
    old: (u64, i64),
    new: (u64, i64),
    meta: CachedTrackMeta,
    track: Option<super::Track>,
}

impl LibraryState {
    /// Run every pending fill-empty write, with no files excluded.
    #[cfg(any(test, feature = "test-support"))]
    pub fn flush_pending_fill_empty_writes(&self) -> Result<usize, String> {
        self.flush_pending_fill_empty_writes_except(&std::collections::HashSet::new())
    }

    /// Run every pending fill-empty write, one file at a time, except for the files in
    /// `in_flight`, which analysis workers hold. A file that holds the playback pin, or that
    /// moved or vanished, stays pending for the next call. Returns how many files were written.
    pub fn flush_pending_fill_empty_writes_except(
        &self,
        in_flight: &std::collections::HashSet<i64>,
    ) -> Result<usize, String> {
        self.ensure_scanned()?;
        let mut written = 0;
        for pending in self.db.pending_fill_empty_writes()? {
            if in_flight.contains(&pending.file_id) {
                continue;
            }
            let Some(job) = self.prepare_fill_empty_write(&pending)? else {
                continue;
            };
            if self.commit_fill_empty_write(job)? == CommitEnd::Written {
                written += 1;
            }
        }
        Ok(written)
    }

    /// Clone and write one pending file, outside the index lock. None when there is nothing
    /// to commit: the file is pinned, missing, needs nothing, or cannot be written.
    pub(super) fn prepare_fill_empty_write(
        &self,
        pending: &PendingFillEmptyWrite,
    ) -> Result<Option<FillEmptyWriteJob>, String> {
        let file_id = pending.file_id;
        if self.playback_pin.load(Ordering::SeqCst) == file_id {
            return Ok(None);
        }
        // A value from an analyzer that is no longer current is dropped, so it never lands in
        // the file. While its field stays empty, the analysis backlog runs the file again and
        // stores a fresh result to write.
        let key = (pending.key_analyzer == KEY_ANALYZER_ID)
            .then_some(pending.key_camelot.as_deref())
            .flatten()
            .and_then(parse_key_tag);
        let bpm = (pending.bpm_analyzer == BPM_ANALYZER_ID)
            .then_some(pending.bpm)
            .flatten();
        if key.is_none() && bpm.is_none() {
            let reason = "only values from older analyzers";
            self.end_fill_empty_write(pending, FillEmptyWrite::NotNeeded, reason)?;
            return Ok(None);
        }
        let Some(abs_path) = self.indexed_path(file_id) else {
            return Ok(None);
        };
        let temp_dir = match self.temp_dir_for(&abs_path) {
            Ok(dir) => dir,
            Err(reason) => {
                self.end_fill_empty_write(pending, FillEmptyWrite::Unsupported, &reason)?;
                return Ok(None);
            }
        };
        match prepare_fill_empty(&abs_path, &temp_dir, key, bpm, pending.written_bpm) {
            Ok(PrepareOutcome::Ready(prepared)) => Ok(Some(FillEmptyWriteJob {
                file_id,
                abs_path,
                prepared,
                pending: pending.clone(),
            })),
            Ok(PrepareOutcome::NothingToWrite) => {
                let reason = "fields already hold values";
                self.end_fill_empty_write(pending, FillEmptyWrite::NotNeeded, reason)?;
                Ok(None)
            }
            Ok(PrepareOutcome::Unsupported(reason)) => {
                self.end_fill_empty_write(pending, FillEmptyWrite::Unsupported, &reason)?;
                Ok(None)
            }
            // A file that moved or vanished mid-prepare waits for the next flush.
            Err(_) if !abs_path.exists() => Ok(None),
            Err(message) => {
                self.end_fill_empty_write(pending, FillEmptyWrite::Failed, &message)?;
                Ok(None)
            }
        }
    }

    /// Rename a prepared clone over its file under the index lock and the snapshot write lock,
    /// unless the file holds the playback pin, the file changed since prepare, or a fresh
    /// analysis replaced the pending write. The written values are recorded under the same
    /// locks, so the index holds them. A clone that is not renamed is deleted.
    pub(super) fn commit_fill_empty_write(
        &self,
        job: FillEmptyWriteJob,
    ) -> Result<CommitEnd, String> {
        let FillEmptyWriteJob {
            file_id,
            abs_path,
            prepared,
            pending,
        } = job;
        let written_key = prepared.written_key.clone();
        let written_bpm = prepared.written_bpm;

        let committed = {
            let _index = self.lock_index()?;
            let mut snap = self
                .snapshot
                .write()
                .map_err(|_| "library snapshot lock poisoned".to_string())?;
            if self.playback_pin.load(Ordering::SeqCst) == file_id {
                return Ok(CommitEnd::Pinned);
            }
            let Some(track_id) = snap
                .index
                .tracks_by_id
                .values()
                .find(|it| it.file_id == Some(file_id) && it.abs_path == abs_path)
                .map(|it| it.track.id.clone())
            else {
                return Ok(CommitEnd::Stale);
            };
            let stamp_now = fs::metadata(&abs_path).ok().map(|m| SourceStamp::of(&m));
            if stamp_now != Some(prepared.source) {
                return Ok(CommitEnd::Stale);
            }
            if !self.db.holds_pending_fill_empty_write(&pending)? {
                return Ok(CommitEnd::Stale);
            }
            if let Err(err) = prepared.commit_over(&abs_path) {
                self.db
                    .set_fill_empty_write(&pending, FillEmptyWrite::Failed)?;
                tracing::warn!("fill-empty write of {} failed: {err}", abs_path.display());
                return Ok(CommitEnd::Failed);
            }

            // The file is written now, so a failed record must not leave the walk behind.
            if let Err(err) =
                self.db
                    .record_fill_empty_written(&pending, written_key.as_deref(), written_bpm)
            {
                tracing::warn!("fill-empty write of file {file_id} was not recorded: {err}");
            }
            let written = fs::metadata(&abs_path)
                .map_err(|e| format!("cannot read {} after the write: {e}", abs_path.display()))?;
            let modified = written.modified().ok();
            let new = (
                written.len(),
                modified.map(system_time_to_mtime_ns).unwrap_or(0),
            );
            let Some((root_key, rel_path, old, meta)) = patch_walked_file(
                &mut snap.walks,
                file_id,
                PatchedFile {
                    size_bytes: new.0,
                    mtime_ns: new.1,
                    added_at: modified.and_then(system_time_to_iso),
                    inode: file_inode(&written),
                    written_key: written_key.clone(),
                    written_bpm,
                },
            ) else {
                return Err(format!(
                    "file {file_id} is indexed but not in the last walk"
                ));
            };
            snap.index = build_index(&snap.walks, self.file_facts());
            // A failed row update is not fatal: the next scan matches the file by its path.
            if let Err(err) = self
                .db
                .set_file_identity(file_id, file_inode(&written), new.0, new.1)
            {
                tracing::warn!("fill-empty write left the files row behind: {err}");
            }
            Committed {
                root_key,
                rel_path,
                old,
                new,
                meta,
                track: snap
                    .index
                    .tracks_by_id
                    .get(&track_id)
                    .map(|it| it.track.clone()),
            }
        };

        if let Some(dir) = abs_path.parent() {
            if let Err(err) = fsync_dir(dir) {
                tracing::warn!("folder flush after a fill-empty write failed: {err}");
            }
        }
        let cache = &self.cache_db_path;
        let rel = (committed.rel_path.clone(), committed.new.0, committed.new.1);
        let root_key = committed.root_key.as_str();
        if let Err(err) =
            replace_meta_row_after_fill_empty_write(cache, root_key, &rel, &committed.meta)
        {
            tracing::warn!("fill-empty write left a metadata cache row behind: {err}");
        }
        let file = (committed.root_key.as_str(), committed.rel_path.as_str());
        if let Err(err) =
            rekey_waveform_after_fill_empty_write(cache, file, committed.old, committed.new)
        {
            tracing::warn!("fill-empty write left a waveform cache row behind: {err}");
        }
        self.observer.changed(LibraryChange {
            reason: ChangeReason::Analysis,
            track_ids: Vec::new(),
            folder_ids: Vec::new(),
            tracks: committed.track.into_iter().collect(),
            folder_renames: Vec::new(),
        });
        Ok(CommitEnd::Written)
    }

    /// Delete leftover clones from the temp folders of the available library roots' volumes. Runs
    /// at the first scan, before any fill-empty write starts. Does nothing when no roots are
    /// configured or available.
    pub(super) fn sweep_temp_dirs(&self, available_specs: &[&RootSpec]) {
        if available_specs.is_empty() {
            return;
        }
        let Ok(stale_after) = self.temp_dirs.read().map(|t| t.stale_after) else {
            return;
        };
        let mut dirs: Vec<PathBuf> = match self.override_temp_dir() {
            Some(dir) => vec![dir],
            None => available_specs
                .iter()
                .filter_map(|spec| desktop_temp_dir(&spec.path, &self.data_dir).ok())
                .collect(),
        };
        dirs.sort();
        dirs.dedup();
        for dir in dirs {
            let removed = remove_stale_temp_files(&dir, stale_after);
            if removed > 0 {
                tracing::info!("deleted {removed} leftover clones from {}", dir.display());
            }
        }
    }

    /// The path of an indexed file. None for a file the index does not hold, such as a
    /// vanished one.
    fn indexed_path(&self, file_id: i64) -> Option<PathBuf> {
        let snap = self.snapshot.read().ok()?;
        snap.index
            .tracks_by_id
            .values()
            .find(|it| it.file_id == Some(file_id))
            .map(|it| it.abs_path.clone())
    }

    fn override_temp_dir(&self) -> Option<PathBuf> {
        #[cfg(any(test, feature = "test-support"))]
        {
            self.temp_dirs.read().ok().and_then(|t| t.dir.clone())
        }
        #[cfg(not(any(test, feature = "test-support")))]
        {
            None
        }
    }

    fn temp_dir_for(&self, file: &Path) -> Result<PathBuf, String> {
        match self.override_temp_dir() {
            Some(dir) => Ok(dir),
            None => desktop_temp_dir(file, &self.data_dir)
                .map_err(|e| format!("no temp folder for {}: {e}", file.display())),
        }
    }

    /// Store how a fill-empty write ended without writing the file, unless a fresh analysis
    /// replaced the pending write since it was read.
    fn end_fill_empty_write(
        &self,
        pending: &PendingFillEmptyWrite,
        state: FillEmptyWrite,
        reason: &str,
    ) -> Result<(), String> {
        let file_id = pending.file_id;
        tracing::info!("fill-empty write of file {file_id} ended {state:?}: {reason}");
        let _index = self.lock_index()?;
        self.db.set_fill_empty_write(pending, state).map(|_| ())
    }

    /// Put fill-empty clones into `dir` instead of the resolved volume temp folder.
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn set_temp_dir_for_test(&self, dir: PathBuf) {
        self.temp_dirs
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .dir = Some(dir);
    }

    #[cfg(test)]
    pub(crate) fn set_stale_temp_age_for_test(&self, age: std::time::Duration) {
        self.temp_dirs.write().unwrap().stale_after = age;
    }
}

/// A walked file's state after a fill-empty write.
struct PatchedFile {
    size_bytes: u64,
    mtime_ns: i64,
    added_at: Option<String>,
    inode: u64,
    written_key: Option<String>,
    written_bpm: Option<u16>,
}

/// Patch the walked file with `file_id` after a fill-empty write: new size, mtime, date added
/// and inode, and the written key and BPM as its tag text. Returns its library root, relative
/// path, old size and mtime, and patched metadata.
fn patch_walked_file(
    walks: &mut [RootWalk],
    file_id: i64,
    patch: PatchedFile,
) -> Option<(String, String, (u64, i64), CachedTrackMeta)> {
    walks.iter_mut().find_map(|walk| {
        let file = walk.files.iter_mut().find(|f| f.file_id == Some(file_id))?;
        let old = (file.size_bytes, file.mtime_ns);
        file.size_bytes = patch.size_bytes;
        file.mtime_ns = patch.mtime_ns;
        file.added_at = patch.added_at.clone();
        file.inode = patch.inode;
        if let Some(key) = &patch.written_key {
            file.meta.tag_key_raw.push(key.clone());
        }
        if let Some(bpm) = patch.written_bpm {
            file.meta.tag_bpm_raw = Some(bpm.to_string());
        }
        Some((
            walk.spec.key.clone(),
            file.rel_path.clone(),
            old,
            file.meta.clone(),
        ))
    })
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashSet};
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use crate::analysis::AnalysisOutcome;
    use crate::events::{ChangeReason, LibraryChange, LibraryObserver};
    use crate::harmonic::{CamelotKey, KeyMode};
    use crate::library::meta_cache::load_root_meta_cache;
    use crate::library::{AnalysisState, LibraryState, Track, ValueSource};
    use crate::track_id::compute_track_id;
    use crate::waveform::{WaveformCacheKey, WaveformResponse, WaveformService};

    const A_MINOR: CamelotKey = CamelotKey {
        number: 8,
        mode: KeyMode::Minor,
    };
    const C_MAJOR: CamelotKey = CamelotKey {
        number: 8,
        mode: KeyMode::Major,
    };

    #[derive(Default)]
    struct RecordingObserver {
        heard: Mutex<Vec<LibraryChange>>,
    }

    impl LibraryObserver for RecordingObserver {
        fn changed(&self, change: LibraryChange) {
            self.heard.lock().unwrap().push(change);
        }
    }

    fn golden() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav")
    }

    /// A dest root holding copies of the untagged golden WAV, with the fill-empty temp folder
    /// beside it on the same volume.
    struct TestLibrary {
        tmp: tempfile::TempDir,
        dest: PathBuf,
        temp_dir: PathBuf,
        cache_db: PathBuf,
        state: Arc<LibraryState>,
        observer: Arc<RecordingObserver>,
    }

    impl TestLibrary {
        fn new(rel_paths: &[&str]) -> Self {
            let tmp = tempfile::tempdir().unwrap();
            let dest = tmp.path().join("SoulseekSync");
            for rel in rel_paths {
                let path = dest.join(rel);
                fs::create_dir_all(path.parent().unwrap()).unwrap();
                fs::copy(golden(), path).unwrap();
            }
            let temp_dir = tmp.path().join(".soulsync-desktop-tmp");
            let cache_db = tmp.path().join("library_cache.db");
            let observer = Arc::new(RecordingObserver::default());
            let state = Self::open(&tmp, observer.clone(), &temp_dir);
            state
                .set_library_root(dest.to_string_lossy().into_owned())
                .unwrap();
            let dest = dest.canonicalize().unwrap();
            Self {
                tmp,
                dest,
                temp_dir,
                cache_db,
                state,
                observer,
            }
        }

        fn open(
            tmp: &tempfile::TempDir,
            observer: Arc<RecordingObserver>,
            temp_dir: &Path,
        ) -> Arc<LibraryState> {
            let app_db = Arc::new(
                crate::app_db::AppDb::open(
                    &tmp.path().join("library.db"),
                    &[crate::core_migrations()],
                )
                .unwrap(),
            );
            let state = LibraryState::new(
                tmp.path().to_path_buf(),
                tmp.path().join("library_cache.db"),
                app_db,
                observer,
            )
            .unwrap();
            state.set_temp_dir_for_test(temp_dir.to_path_buf());
            state
        }

        fn restart(&mut self) {
            self.observer = Arc::new(RecordingObserver::default());
            self.state = Self::open(&self.tmp, self.observer.clone(), &self.temp_dir);
        }

        /// Store an analysis result of key 8A and BPM 123.4 for each track, which makes their
        /// fill-empty writes pending.
        fn analyze_8a_123(&self, rel_paths: &[&str]) {
            for job in self.state.analysis_backlog(usize::MAX, &HashSet::new()) {
                let rel = job
                    .abs_path
                    .strip_prefix(&self.dest)
                    .unwrap()
                    .to_string_lossy();
                if rel_paths.contains(&rel.as_ref()) {
                    let done = AnalysisOutcome::Done {
                        key: Some(A_MINOR),
                        bpm: Some(123.4),
                    };
                    self.state.record_analysis(&job, done).unwrap();
                }
            }
        }

        fn file_id(&self, rel: &str) -> i64 {
            self.state.file_id(&compute_track_id("dest", rel)).unwrap()
        }

        fn fill_empty_write(&self, rel: &str) -> (String, Option<String>, Option<i64>) {
            self.state.db.fill_empty_write_for_test(self.file_id(rel))
        }

        fn temp_files(&self) -> Vec<PathBuf> {
            fs::read_dir(&self.temp_dir)
                .map(|rd| rd.flatten().map(|e| e.path()).collect())
                .unwrap_or_default()
        }

        fn waveform_key(&self, rel: &str) -> (WaveformCacheKey, PathBuf) {
            let r = self
                .state
                .resolve_track_path(&compute_track_id("dest", rel))
                .unwrap();
            (
                WaveformCacheKey {
                    root_key: r.root_key,
                    rel_path: r.rel_path,
                    size_bytes: r.size_bytes,
                    mtime_ns: r.mtime_ns,
                },
                r.abs_path,
            )
        }
    }

    /// What a track shows: key, BPM and analysis state.
    type Shown = (
        Option<(String, ValueSource)>,
        Option<(f32, ValueSource)>,
        AnalysisState,
    );

    fn shown_track(t: &Track) -> Shown {
        (
            t.key.as_ref().map(|k| (k.camelot.clone(), k.source)),
            t.bpm.as_ref().map(|b| (b.value, b.source)),
            t.analysis,
        )
    }

    fn shown(state: &LibraryState) -> BTreeMap<String, Shown> {
        state
            .list_tracks(None)
            .unwrap()
            .iter()
            .map(|t| (t.rel_path.clone(), shown_track(t)))
            .collect()
    }

    fn from_file(key: &str, bpm: f32) -> Shown {
        (
            Some((key.to_string(), ValueSource::Tag)),
            Some((bpm, ValueSource::Tag)),
            AnalysisState::NotNeeded,
        )
    }

    fn detected(key: &str, bpm: f32) -> Shown {
        (
            Some((key.to_string(), ValueSource::Analysis)),
            Some((bpm, ValueSource::Analysis)),
            AnalysisState::Done,
        )
    }

    #[test]
    fn a_pending_write_fills_the_files_tags_and_the_track_then_shows_the_values_from_the_file() {
        const ONE: &str = "Crate/01 - One.wav";
        const TWO: &str = "Crate/02 - Two.wav";
        let mut lib = TestLibrary::new(&[ONE, TWO]);
        lib.analyze_8a_123(&[ONE]);
        assert_eq!(shown(&lib.state)[ONE], detected("8A", 123.4));
        assert_eq!(lib.fill_empty_write(ONE).0, "pending");

        // Cache the waveform before the write, so the test can see it kept.
        let waveforms = WaveformService::new(lib.cache_db.clone()).unwrap();
        let (key, abs) = lib.waveform_key(ONE);
        let deadline = Instant::now() + Duration::from_secs(20);
        while !matches!(
            waveforms.get_or_enqueue(key.clone(), abs.clone()),
            WaveformResponse::Ready { .. }
        ) {
            assert!(Instant::now() < deadline, "waveform never became ready");
            std::thread::sleep(Duration::from_millis(20));
        }
        let file_id = lib.file_id(ONE);
        let untouched = fs::read(lib.dest.join(TWO)).unwrap();

        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 1);

        let expected_one = from_file("8A", 123.0);
        assert_eq!(shown(&lib.state)[ONE], expected_one);
        assert_eq!(fs::read(lib.dest.join(TWO)).unwrap(), untouched);
        assert_eq!(
            lib.fill_empty_write(ONE),
            ("done".to_string(), Some("8A".to_string()), Some(123))
        );
        assert!(lib.temp_files().is_empty(), "no clone left");

        // One `analysis` change carries the fresh track.
        let heard = lib.observer.heard.lock().unwrap().clone();
        let written: Vec<&LibraryChange> = heard
            .iter()
            .filter(|c| {
                c.reason == ChangeReason::Analysis
                    && c.tracks.iter().any(|t| {
                        t.rel_path == ONE
                            && t.key.as_ref().is_some_and(|k| k.source == ValueSource::Tag)
                    })
            })
            .collect();
        assert_eq!(written.len(), 1);
        assert_eq!(shown_track(&written[0].tracks[0]), expected_one);

        // The waveform and metadata cache rows follow the file's new size and mtime.
        let (new_key, new_abs) = lib.waveform_key(ONE);
        assert_ne!(new_key, key, "the write changed size and mtime");
        assert!(matches!(
            waveforms.get_or_enqueue(new_key.clone(), new_abs),
            WaveformResponse::Ready { .. }
        ));
        let cached = load_root_meta_cache(&lib.cache_db, "dest");
        let row = &cached[&(ONE.to_string(), new_key.size_bytes, new_key.mtime_ns)];
        assert_eq!(row.tag_key_raw, vec!["8A".to_string()]);
        assert_eq!(row.tag_bpm_raw.as_deref(), Some("123"));
        assert_eq!(cached.keys().filter(|k| k.0 == ONE).count(), 1);

        // After a restart the file keeps its file ID and shows the values from its tags,
        // first from the cache and then from a fresh probe of the file itself.
        lib.restart();
        assert_eq!(shown(&lib.state)[ONE], expected_one);
        assert_eq!(lib.file_id(ONE), file_id);
        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 0);
        drop(waveforms);
        for suffix in ["", "-wal", "-shm"] {
            let _ = fs::remove_file(format!("{}{suffix}", lib.cache_db.display()));
        }
        lib.restart();
        assert_eq!(shown(&lib.state)[ONE], expected_one);
    }

    fn pending(lib: &TestLibrary, rel: &str) -> crate::library_db::PendingFillEmptyWrite {
        let file_id = lib.file_id(rel);
        lib.state
            .db
            .pending_fill_empty_writes()
            .unwrap()
            .into_iter()
            .find(|p| p.file_id == file_id)
            .unwrap()
    }

    #[test]
    fn a_pinned_files_write_waits_and_runs_after_another_track_streams() {
        const PLAYING: &str = "Crate/01 - Playing.wav";
        const NEXT: &str = "Crate/02 - Next.wav";
        let lib = TestLibrary::new(&[PLAYING, NEXT]);
        lib.analyze_8a_123(&[PLAYING, NEXT]);
        let playing_bytes = fs::read(lib.dest.join(PLAYING)).unwrap();

        lib.state
            .resolve_stream(&compute_track_id("dest", PLAYING))
            .unwrap();
        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 1);
        assert_eq!(fs::read(lib.dest.join(PLAYING)).unwrap(), playing_bytes);
        assert_eq!(lib.fill_empty_write(PLAYING).0, "pending");
        assert_eq!(shown(&lib.state)[PLAYING], detected("8A", 123.4));
        assert_eq!(shown(&lib.state)[NEXT], from_file("8A", 123.0));
        // A paused or stopped player keeps the pin.
        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 0);
        assert!(lib.temp_files().is_empty());

        lib.state
            .resolve_stream(&compute_track_id("dest", NEXT))
            .unwrap();
        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 1);
        assert_eq!(shown(&lib.state)[PLAYING], from_file("8A", 123.0));
        assert_eq!(lib.fill_empty_write(PLAYING).0, "done");
    }

    #[test]
    fn a_stream_that_starts_between_prepare_and_commit_keeps_the_write_pending() {
        const ONE: &str = "Crate/01 - One.wav";
        let lib = TestLibrary::new(&[ONE]);
        lib.analyze_8a_123(&[ONE]);
        let before = fs::read(lib.dest.join(ONE)).unwrap();

        let job = lib
            .state
            .prepare_fill_empty_write(&pending(&lib, ONE))
            .unwrap()
            .unwrap();
        assert_eq!(lib.temp_files().len(), 1);
        lib.state
            .resolve_stream(&compute_track_id("dest", ONE))
            .unwrap();
        assert_eq!(
            lib.state.commit_fill_empty_write(job).unwrap(),
            super::CommitEnd::Pinned
        );

        assert_eq!(fs::read(lib.dest.join(ONE)).unwrap(), before);
        assert!(lib.temp_files().is_empty(), "the clone is deleted");
        assert_eq!(lib.fill_empty_write(ONE).0, "pending");
    }

    #[test]
    fn a_fresh_analysis_between_prepare_and_commit_keeps_the_write_pending_with_the_new_values() {
        const ONE: &str = "Crate/01 - One.wav";
        let lib = TestLibrary::new(&[ONE]);
        let job = lib
            .state
            .analysis_backlog(usize::MAX, &HashSet::new())
            .remove(0);
        let first = AnalysisOutcome::Done {
            key: Some(A_MINOR),
            bpm: Some(123.4),
        };
        lib.state.record_analysis(&job, first).unwrap();
        let before = fs::read(lib.dest.join(ONE)).unwrap();
        let write = lib
            .state
            .prepare_fill_empty_write(&pending(&lib, ONE))
            .unwrap()
            .unwrap();

        // A worker analyzes the file again before the commit.
        let fresh = AnalysisOutcome::Done {
            key: Some(C_MAJOR),
            bpm: Some(125.6),
        };
        lib.state.record_analysis(&job, fresh).unwrap();
        assert_eq!(
            lib.state.commit_fill_empty_write(write).unwrap(),
            super::CommitEnd::Stale
        );

        assert_eq!(fs::read(lib.dest.join(ONE)).unwrap(), before);
        let now = pending(&lib, ONE);
        assert_eq!(
            (now.key_camelot.as_deref(), now.bpm),
            (Some("8B"), Some(125.6))
        );
        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 1);
        assert_eq!(shown(&lib.state)[ONE], from_file("8B", 126.0));
    }

    #[test]
    fn a_written_bpm_is_in_the_index_right_after_the_write_so_a_new_bpm_can_replace_it() {
        const ONE: &str = "Crate/01 - One.wav";
        let lib = TestLibrary::new(&[ONE]);
        let job = lib
            .state
            .analysis_backlog(usize::MAX, &HashSet::new())
            .remove(0);
        let first = AnalysisOutcome::Done {
            key: Some(A_MINOR),
            bpm: Some(123.4),
        };
        lib.state.record_analysis(&job, first).unwrap();
        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 1);

        // A new BPM arrives before any rescan rebuilds the index from the app database.
        let fresh = AnalysisOutcome::Done {
            key: Some(A_MINOR),
            bpm: Some(125.6),
        };
        lib.state.record_analysis(&job, fresh).unwrap();
        assert_eq!(lib.fill_empty_write(ONE).0, "pending");
        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 1);
        assert_eq!(shown(&lib.state)[ONE], from_file("8A", 126.0));
    }

    #[test]
    fn a_flush_skips_files_a_worker_is_analyzing() {
        const ONE: &str = "Crate/01 - One.wav";
        const TWO: &str = "Crate/02 - Two.wav";
        let lib = TestLibrary::new(&[ONE, TWO]);
        lib.analyze_8a_123(&[ONE, TWO]);
        let before = fs::read(lib.dest.join(ONE)).unwrap();

        let in_flight = HashSet::from([lib.file_id(ONE)]);
        assert_eq!(
            lib.state
                .flush_pending_fill_empty_writes_except(&in_flight)
                .unwrap(),
            1
        );

        assert_eq!(fs::read(lib.dest.join(ONE)).unwrap(), before);
        assert_eq!(lib.fill_empty_write(ONE).0, "pending");
        assert_eq!(lib.fill_empty_write(TWO).0, "done");
    }

    #[test]
    fn a_file_moved_or_replaced_between_prepare_and_commit_aborts_and_leaves_no_temp_file() {
        const ONE: &str = "Crate/01 - One.wav";
        const TWO: &str = "Crate/02 - Two.wav";
        let lib = TestLibrary::new(&[ONE, TWO]);
        lib.analyze_8a_123(&[ONE, TWO]);
        let before = fs::read(lib.dest.join(ONE)).unwrap();

        // Moved in the app.
        let job = lib
            .state
            .prepare_fill_empty_write(&pending(&lib, ONE))
            .unwrap()
            .unwrap();
        let moved = lib
            .state
            .move_tracks(
                &[compute_track_id("dest", ONE)],
                &crate::track_id::compute_folder_id("dest", ""),
            )
            .unwrap();
        assert_eq!(moved.moved.len(), 1);
        assert_eq!(
            lib.state.commit_fill_empty_write(job).unwrap(),
            super::CommitEnd::Stale
        );
        assert!(lib.temp_files().is_empty());
        assert_eq!(fs::read(lib.dest.join("01 - One.wav")).unwrap(), before);
        assert_eq!(lib.fill_empty_write("01 - One.wav").0, "pending");

        // Replaced by another program: same path, new inode.
        let job = lib
            .state
            .prepare_fill_empty_write(&pending(&lib, TWO))
            .unwrap()
            .unwrap();
        let path = lib.dest.join(TWO);
        let replacement = path.with_file_name("replacement.tmp");
        fs::copy(golden(), &replacement).unwrap();
        fs::rename(&replacement, &path).unwrap();
        assert_eq!(
            lib.state.commit_fill_empty_write(job).unwrap(),
            super::CommitEnd::Stale
        );
        assert!(lib.temp_files().is_empty());
        assert_eq!(fs::read(&path).unwrap(), fs::read(golden()).unwrap());
        assert_eq!(lib.fill_empty_write(TWO).0, "pending");

        // The next flush writes the moved file at its new path.
        assert!(lib.state.flush_pending_fill_empty_writes().unwrap() >= 1);
        assert_eq!(shown(&lib.state)["01 - One.wav"], from_file("8A", 123.0));
    }

    #[test]
    fn a_file_another_tool_edits_in_place_between_prepare_and_commit_stays_as_that_tool_left_it() {
        use std::os::unix::fs::MetadataExt;
        const ONE: &str = "Crate/01 - One.wav";
        let lib = TestLibrary::new(&[ONE]);
        lib.analyze_8a_123(&[ONE]);
        let path = lib.dest.join(ONE);
        let inode = fs::metadata(&path).unwrap().ino();

        let job = lib
            .state
            .prepare_fill_empty_write(&pending(&lib, ONE))
            .unwrap()
            .unwrap();
        // A DJ tool rewrites the file's tags in place: same inode, new size and mtime.
        let tagged = fs::read(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../shared/fixtures/tags/golden_tkey_7m_tbpm_124.wav"),
        )
        .unwrap();
        fs::write(&path, &tagged).unwrap();
        assert_eq!(fs::metadata(&path).unwrap().ino(), inode);

        assert_eq!(
            lib.state.commit_fill_empty_write(job).unwrap(),
            super::CommitEnd::Stale
        );
        assert_eq!(fs::read(&path).unwrap(), tagged);
        assert!(lib.temp_files().is_empty());
        assert_eq!(lib.fill_empty_write(ONE).0, "pending");
    }

    #[test]
    fn a_file_that_gained_key_and_bpm_tags_after_analysis_stays_unchanged() {
        const ONE: &str = "Crate/01 - One.wav";
        let lib = TestLibrary::new(&[ONE]);
        lib.analyze_8a_123(&[ONE]);
        // Another tool tags the file in place before the write runs: TKEY 7m, TBPM 124.
        let tagged = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../shared/fixtures/tags/golden_tkey_7m_tbpm_124.wav");
        fs::copy(&tagged, lib.dest.join(ONE)).unwrap();

        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 0);
        assert_eq!(
            fs::read(lib.dest.join(ONE)).unwrap(),
            fs::read(&tagged).unwrap()
        );
        assert_eq!(
            lib.fill_empty_write(ONE),
            ("not_needed".to_string(), None, None)
        );
        assert!(lib.temp_files().is_empty());
    }

    #[test]
    fn a_temp_dir_on_another_volume_skips_the_write_and_the_values_stay_in_the_app() {
        const ONE: &str = "Crate/01 - One.wav";
        let lib = TestLibrary::new(&[ONE]);
        lib.state.set_temp_dir_for_test(PathBuf::from("/dev"));
        lib.analyze_8a_123(&[ONE]);
        let before = fs::read(lib.dest.join(ONE)).unwrap();

        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 0);
        assert_eq!(fs::read(lib.dest.join(ONE)).unwrap(), before);
        assert_eq!(lib.fill_empty_write(ONE).0, "unsupported");
        assert_eq!(shown(&lib.state)[ONE], detected("8A", 123.4));
        // Unsupported is final: the next flush does not try again.
        lib.state.set_temp_dir_for_test(lib.temp_dir.clone());
        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 0);
        assert_eq!(fs::read(lib.dest.join(ONE)).unwrap(), before);
    }

    #[test]
    fn startup_deletes_leftover_clones_older_than_the_stale_age_and_keeps_newer_ones() {
        const ONE: &str = "Crate/01 - One.wav";
        let mut lib = TestLibrary::new(&[ONE]);
        fs::create_dir_all(&lib.temp_dir).unwrap();
        let leftover = lib.temp_dir.join("fill-0123456789abcdef.wav");
        fs::write(&leftover, b"half-written clone").unwrap();

        // A clone younger than 10 minutes survives a restart.
        lib.restart();
        assert_eq!(shown(&lib.state).len(), 1);
        assert!(leftover.exists());

        // Once it counts as stale, the next startup deletes it. Later scans do not sweep.
        lib.restart();
        lib.state.set_stale_temp_age_for_test(Duration::ZERO);
        assert_eq!(shown(&lib.state).len(), 1);
        assert!(!leftover.exists());
        fs::write(&leftover, b"another").unwrap();
        lib.state.rescan(None).unwrap();
        assert!(leftover.exists());
        assert_eq!(
            fs::read(lib.dest.join(ONE)).unwrap(),
            fs::read(golden()).unwrap()
        );
    }

    #[test]
    fn startup_sweeps_stale_clones_from_boot_volume_data_dir_tmp_without_test_override() {
        const ONE: &str = "Crate/01 - One.wav";
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("data");
        let cache_db = tmp.path().join("caches/library_cache.db");
        let dest = tmp.path().join("SoulseekSync");
        let track_path = dest.join(ONE);
        fs::create_dir_all(track_path.parent().unwrap()).unwrap();
        fs::copy(golden(), &track_path).unwrap();

        let open_without_override = || {
            let app_db = Arc::new(
                crate::app_db::AppDb::open(
                    &data_dir.join("library.db"),
                    &[crate::core_migrations()],
                )
                .unwrap(),
            );
            LibraryState::new(
                data_dir.clone(),
                cache_db.clone(),
                app_db,
                Arc::new(RecordingObserver::default()),
            )
            .unwrap()
        };

        let initial = open_without_override();
        initial
            .set_library_root(dest.to_string_lossy().into_owned())
            .unwrap();
        drop(initial);

        let data_tmp = data_dir.join("tmp");
        fs::create_dir_all(&data_tmp).unwrap();
        let leftover = data_tmp.join("fill-abcdef0123456789.wav");
        fs::write(&leftover, b"leftover boot-volume clone").unwrap();

        let restarted = open_without_override();
        restarted.set_stale_temp_age_for_test(Duration::ZERO);
        assert_eq!(shown(&restarted).len(), 1);
        assert!(
            !leftover.exists(),
            "startup sweep must delete stale clones from <data_dir>/tmp"
        );
    }

    /// Store the pending write of 8A and 123.4 for `rel` as if stratum-dsp, the BPM analyzer
    /// before tempo-cnn, had detected the BPM.
    fn mark_bpm_from_older_analyzer(lib: &TestLibrary, rel: &str) {
        let file_id = lib.file_id(rel);
        let mut record = lib.state.db.analysis_records().unwrap()[&file_id].clone();
        record.bpm_analyzer = "stratum-dsp-2.2.0".to_string();
        lib.state
            .db
            .store_analysis(
                file_id,
                &record,
                None,
                crate::library_db::FillEmptyWrite::Pending,
            )
            .unwrap();
        lib.state.rescan(None).unwrap();
    }

    #[test]
    fn a_value_from_an_older_analyzer_is_dropped_and_the_current_value_is_written() {
        const ONE: &str = "Crate/01 - One.wav";
        let lib = TestLibrary::new(&[ONE]);
        lib.analyze_8a_123(&[ONE]);
        mark_bpm_from_older_analyzer(&lib, ONE);

        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 1);
        assert_eq!(
            lib.fill_empty_write(ONE),
            ("done".to_string(), Some("8A".to_string()), None)
        );
        let key = shown(&lib.state)[ONE].0.clone();
        assert_eq!(key, Some(("8A".to_string(), ValueSource::Tag)));

        // The BPM field stays empty, so the backlog runs the file again for its BPM only, and
        // then the fresh BPM is written.
        let jobs = lib.state.analysis_backlog(usize::MAX, &HashSet::new());
        assert_eq!(jobs.len(), 1);
        assert!(!jobs[0].needs_key && jobs[0].needs_bpm);
        let done = AnalysisOutcome::Done {
            key: None,
            bpm: Some(125.6),
        };
        lib.state.record_analysis(&jobs[0], done).unwrap();
        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 1);
        assert_eq!(shown(&lib.state)[ONE], from_file("8A", 126.0));
    }

    #[test]
    fn the_current_key_lands_after_another_tool_fills_the_bpm_of_a_pending_write() {
        const ONE: &str = "Crate/01 - One.wav";
        let lib = TestLibrary::new(&[ONE]);
        lib.analyze_8a_123(&[ONE]);
        mark_bpm_from_older_analyzer(&lib, ONE);
        // Another tool writes BPM 124 into the file before the write runs.
        another_tool_writes_bpm(&lib, ONE, 124.0);
        lib.state.rescan(None).unwrap();
        assert!(lib
            .state
            .analysis_backlog(usize::MAX, &HashSet::new())
            .is_empty());

        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 1);
        assert_eq!(
            lib.fill_empty_write(ONE),
            ("done".to_string(), Some("8A".to_string()), None)
        );
        assert_eq!(shown(&lib.state)[ONE], from_file("8A", 124.0));
    }

    /// Record that the BPM analyzer before the current one detected the BPM of `rel`, as after
    /// an app update that changed `BPM_ANALYZER_ID`.
    fn mark_bpm_from_previous_tempo_cnn(lib: &TestLibrary, rel: &str) {
        let file_id = lib.file_id(rel);
        let mut record = lib.state.db.analysis_records().unwrap()[&file_id].clone();
        record.bpm_analyzer = "tempo-cnn-fcn-onnx-1".to_string();
        let state = lib.fill_empty_write(rel).0;
        let state = match state.as_str() {
            "done" => crate::library_db::FillEmptyWrite::Done,
            _ => crate::library_db::FillEmptyWrite::NotNeeded,
        };
        lib.state
            .db
            .store_analysis(file_id, &record, None, state)
            .unwrap();
        lib.state.rescan(None).unwrap();
    }

    /// Write `bpm` into the empty BPM field of `rel` the way another tool would.
    fn another_tool_writes_bpm(lib: &TestLibrary, rel: &str, bpm: f32) {
        let path = lib.dest.join(rel);
        let outcome = crate::fill_empty_writer::prepare_fill_empty(
            &path,
            &lib.temp_dir,
            None,
            Some(bpm),
            None,
        );
        match outcome {
            Ok(crate::fill_empty_writer::PrepareOutcome::Ready(prepared)) => {
                prepared.commit_over(&path).unwrap()
            }
            _ => panic!("the BPM-only write was not prepared"),
        }
    }

    #[test]
    fn a_bpm_the_app_wrote_is_replaced_after_a_new_tempo_cnn_while_the_field_still_holds_it() {
        const ONE: &str = "Crate/01 - One.wav";
        let lib = TestLibrary::new(&[ONE]);
        lib.analyze_8a_123(&[ONE]);
        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 1);
        mark_bpm_from_previous_tempo_cnn(&lib, ONE);
        assert_eq!(shown(&lib.state)[ONE], from_file("8A", 123.0));

        let jobs = lib.state.analysis_backlog(usize::MAX, &HashSet::new());
        assert_eq!(jobs.len(), 1);
        assert!(!jobs[0].needs_key && jobs[0].needs_bpm);
        let done = AnalysisOutcome::Done {
            key: None,
            bpm: Some(125.6),
        };
        lib.state.record_analysis(&jobs[0], done).unwrap();
        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 1);

        assert_eq!(shown(&lib.state)[ONE], from_file("8A", 126.0));
        assert_eq!(
            lib.fill_empty_write(ONE),
            ("done".to_string(), Some("8A".to_string()), Some(126))
        );
        assert!(lib
            .state
            .analysis_backlog(usize::MAX, &HashSet::new())
            .is_empty());
        lib.state.rescan(None).unwrap();
        assert_eq!(shown(&lib.state)[ONE], from_file("8A", 126.0));
    }

    #[test]
    fn a_bpm_the_app_wrote_stays_when_the_field_holds_a_different_value_at_write_time() {
        const ONE: &str = "Crate/01 - One.wav";
        let lib = TestLibrary::new(&[ONE]);
        lib.analyze_8a_123(&[ONE]);
        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 1);
        mark_bpm_from_previous_tempo_cnn(&lib, ONE);
        let jobs = lib.state.analysis_backlog(usize::MAX, &HashSet::new());
        assert_eq!(jobs.len(), 1);
        let done = AnalysisOutcome::Done {
            key: None,
            bpm: Some(125.6),
        };
        lib.state.record_analysis(&jobs[0], done).unwrap();
        // Another tool tags the file in place before the write runs: TKEY 7m, TBPM 124.
        let tagged = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../shared/fixtures/tags/golden_tkey_7m_tbpm_124.wav");
        fs::copy(&tagged, lib.dest.join(ONE)).unwrap();

        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 0);
        assert_eq!(
            fs::read(lib.dest.join(ONE)).unwrap(),
            fs::read(&tagged).unwrap()
        );
        assert!(lib.temp_files().is_empty());
        lib.state.rescan(None).unwrap();
        assert!(lib
            .state
            .analysis_backlog(usize::MAX, &HashSet::new())
            .is_empty());
    }

    #[test]
    fn a_bpm_another_tool_wrote_stays_even_when_it_equals_the_detected_bpm() {
        const ONE: &str = "Crate/01 - One.wav";
        let lib = TestLibrary::new(&[ONE]);
        lib.analyze_8a_123(&[ONE]);
        // Another tool writes the same BPM the app detected before the app's write runs.
        another_tool_writes_bpm(&lib, ONE, 123.0);
        lib.state.rescan(None).unwrap();
        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 1);
        assert_eq!(
            lib.fill_empty_write(ONE),
            ("done".to_string(), Some("8A".to_string()), None)
        );
        mark_bpm_from_previous_tempo_cnn(&lib, ONE);
        let before = fs::read(lib.dest.join(ONE)).unwrap();

        assert!(lib
            .state
            .analysis_backlog(usize::MAX, &HashSet::new())
            .is_empty());
        assert_eq!(lib.state.flush_pending_fill_empty_writes().unwrap(), 0);
        assert_eq!(fs::read(lib.dest.join(ONE)).unwrap(), before);
        assert_eq!(shown(&lib.state)[ONE], from_file("8A", 123.0));
    }
}
