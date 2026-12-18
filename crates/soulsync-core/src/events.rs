//! Library change events and observer types. `LibraryState` reports every change to the
//! library through a `LibraryObserver`, after it releases its locks. `CoalescingObserver`
//! limits how often fact-only changes (`tags` and `analysis`) reach the downstream observer.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::library::Track;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ChangeReason {
    Rescan,
    Move,
    Folder,
    Tags,
    Analysis,
    /// A track's file went to the macOS Trash.
    Delete,
}

/// A track ID or folder ID that a change replaced, and the ID that replaced it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct IdChange {
    pub old_id: String,
    pub new_id: String,
}

/// A folder rename in the app, by library root key and the folder's path relative to that
/// root before and after. The sync engine follows a source folder's rename through it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FolderRename {
    pub root_key: String,
    pub old_rel_path: String,
    pub new_rel_path: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct LibraryChange {
    pub reason: ChangeReason,
    pub track_ids: Vec<IdChange>,
    pub folder_ids: Vec<IdChange>,
    /// Fresh records of the changed tracks. Empty for `Rescan`, which changes every track.
    pub tracks: Vec<Track>,
    /// The folder renames of a `Folder` change. Empty for every other change.
    pub folder_renames: Vec<FolderRename>,
}

impl LibraryChange {
    pub fn rescan() -> Self {
        Self {
            reason: ChangeReason::Rescan,
            track_ids: Vec::new(),
            folder_ids: Vec::new(),
            tracks: Vec::new(),
            folder_renames: Vec::new(),
        }
    }

    /// A custom tag change with the fresh records of the tracks whose custom tags changed.
    pub fn tags(tracks: Vec<Track>) -> Self {
        Self {
            reason: ChangeReason::Tags,
            track_ids: Vec::new(),
            folder_ids: Vec::new(),
            tracks,
            folder_renames: Vec::new(),
        }
    }
}

pub trait LibraryObserver: Send + Sync {
    fn changed(&self, change: LibraryChange);
}

/// The shortest time between two changes of one fact-only reason that reach the downstream
/// observer.
pub const FACT_CHANGE_INTERVAL: Duration = Duration::from_secs(1);

/// Passes changes on to `inner`, each fact-only reason, `tags` or `analysis`, at most once per
/// `interval`. The first change of a reason after a quiet interval passes at once. Changes of
/// that reason arriving sooner wait for the interval's end and pass as one change, with their
/// track records merged and the newest record of each track kept. Other reasons pass at once.
pub struct CoalescingObserver {
    shared: Arc<Coalescer>,
}

struct Coalescer {
    inner: Arc<dyn LibraryObserver>,
    interval: Duration,
    slots: Mutex<HashMap<ChangeReason, FactSlot>>,
}

#[derive(Default)]
struct FactSlot {
    last_sent: Option<Instant>,
    /// The merged change waiting for the interval's end. A flush is due while it is set.
    pending: Option<LibraryChange>,
}

impl CoalescingObserver {
    pub fn new(inner: Arc<dyn LibraryObserver>, interval: Duration) -> Self {
        Self {
            shared: Arc::new(Coalescer {
                inner,
                interval,
                slots: Mutex::new(HashMap::new()),
            }),
        }
    }
}

/// Add `next` to `pending`. A track in both keeps the record from `next`.
fn merge_changes(pending: &mut LibraryChange, next: LibraryChange) {
    pending.track_ids.extend(next.track_ids);
    pending.folder_ids.extend(next.folder_ids);
    pending.folder_renames.extend(next.folder_renames);
    for track in next.tracks {
        match pending.tracks.iter_mut().find(|t| t.id == track.id) {
            Some(existing) => *existing = track,
            None => pending.tracks.push(track),
        }
    }
}

impl Coalescer {
    /// Wait until `due`, then pass on the merged change of `reason`.
    fn flush_at(&self, reason: ChangeReason, due: Instant) {
        std::thread::sleep(due.saturating_duration_since(Instant::now()));
        self.flush(reason);
    }

    fn flush(&self, reason: ChangeReason) {
        let pending = {
            let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
            let slot = slots.entry(reason).or_default();
            slot.last_sent = Some(Instant::now());
            slot.pending.take()
        };
        if let Some(change) = pending {
            self.inner.changed(change);
        }
    }
}

impl LibraryObserver for CoalescingObserver {
    fn changed(&self, change: LibraryChange) {
        let reason = change.reason;
        if !matches!(reason, ChangeReason::Tags | ChangeReason::Analysis) {
            self.shared.inner.changed(change);
            return;
        }

        let mut slots = self
            .shared
            .slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let slot = slots.entry(reason).or_default();
        if let Some(pending) = slot.pending.as_mut() {
            merge_changes(pending, change);
            return;
        }
        let now = Instant::now();
        match slot.last_sent {
            Some(last) if now.duration_since(last) < self.shared.interval => {
                let due = last + self.shared.interval;
                slot.pending = Some(change);
                drop(slots);
                let shared = Arc::clone(&self.shared);
                let spawned = std::thread::Builder::new()
                    .name("library-change-coalescer".to_string())
                    .spawn(move || shared.flush_at(reason, due));
                if let Err(err) = spawned {
                    tracing::warn!("library change flush thread failed to start: {err}");
                    self.shared.flush(reason);
                }
            }
            _ => {
                slot.last_sent = Some(now);
                drop(slots);
                self.shared.inner.changed(change);
            }
        }
    }
}

/// Observer that discards every library change.
pub struct IgnoringObserver;

impl LibraryObserver for IgnoringObserver {
    fn changed(&self, _change: LibraryChange) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::library::AnalysisState;

    fn track(id: &str, tag_ids: &[i64]) -> Track {
        Track {
            id: id.to_string(),
            root_key: "dest".to_string(),
            playlist_id: "0123456789abcdef".to_string(),
            playlist_name: "Harvey Bali".to_string(),
            rel_path: format!("Harvey Bali/{id}.wav"),
            filename: format!("{id}.wav"),
            title: id.to_string(),
            artist: "Artist".to_string(),
            album: String::new(),
            track_number: None,
            duration_secs: 60.0,
            size_bytes: 1_000,
            format: "WAV".to_string(),
            mime_type: "audio/wav".to_string(),
            bitrate: None,
            sample_rate: Some(44_100),
            bit_depth: Some(16),
            has_artwork: false,
            lossless: true,
            mtime_ns: 1,
            added_at: None,
            key: None,
            bpm: None,
            analysis: AnalysisState::Queued,
            tag_ids: tag_ids.to_vec(),
        }
    }

    fn change(reason: ChangeReason, tracks: Vec<Track>) -> LibraryChange {
        LibraryChange {
            reason,
            track_ids: Vec::new(),
            folder_ids: Vec::new(),
            tracks,
            folder_renames: Vec::new(),
        }
    }

    /// Records each change with the time it arrived.
    #[derive(Default)]
    struct TimedRecorder {
        heard: Mutex<Vec<(Instant, LibraryChange)>>,
    }

    impl LibraryObserver for TimedRecorder {
        fn changed(&self, change: LibraryChange) {
            self.heard.lock().unwrap().push((Instant::now(), change));
        }
    }

    fn summary(change: &LibraryChange) -> (ChangeReason, Vec<(String, Vec<i64>)>) {
        (
            change.reason,
            change
                .tracks
                .iter()
                .map(|t| (t.id.clone(), t.tag_ids.clone()))
                .collect(),
        )
    }

    #[test]
    fn fact_only_changes_pass_at_most_once_per_second_with_their_track_records_merged() {
        let inner = Arc::new(TimedRecorder::default());
        let observer = CoalescingObserver::new(inner.clone(), FACT_CHANGE_INTERVAL);
        let start = Instant::now();

        observer.changed(change(ChangeReason::Tags, vec![track("a", &[1])]));
        observer.changed(change(ChangeReason::Tags, vec![track("b", &[1])]));
        observer.changed(LibraryChange::rescan());
        observer.changed(change(
            ChangeReason::Tags,
            vec![track("a", &[1, 2]), track("c", &[2])],
        ));
        observer.changed(change(ChangeReason::Analysis, vec![track("d", &[])]));

        while inner.heard.lock().unwrap().len() < 4 && start.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(20));
        }
        // Nothing else arrives later.
        std::thread::sleep(Duration::from_millis(300));

        let heard = inner.heard.lock().unwrap();
        let summaries: Vec<_> = heard.iter().map(|(_, c)| summary(c)).collect();
        assert_eq!(
            summaries,
            vec![
                (ChangeReason::Tags, vec![("a".to_string(), vec![1])]),
                (ChangeReason::Rescan, vec![]),
                (ChangeReason::Analysis, vec![("d".to_string(), vec![])]),
                (
                    ChangeReason::Tags,
                    vec![
                        ("b".to_string(), vec![1]),
                        ("a".to_string(), vec![1, 2]),
                        ("c".to_string(), vec![2]),
                    ]
                ),
            ]
        );
        // The first change of each reason and every other reason pass at once.
        for (at, _) in &heard[..3] {
            assert!(at.duration_since(start) < Duration::from_millis(200));
        }
        // The merged change waits for a full second after the first.
        assert!(heard[3].0.duration_since(heard[0].0) >= FACT_CHANGE_INTERVAL);
    }

    fn rename(old_rel_path: &str, new_rel_path: &str) -> FolderRename {
        FolderRename {
            root_key: "dest".to_string(),
            old_rel_path: old_rel_path.to_string(),
            new_rel_path: new_rel_path.to_string(),
        }
    }

    #[test]
    fn merging_changes_keeps_the_folder_renames_of_both_in_order() {
        let mut pending = change(ChangeReason::Tags, vec![track("a", &[1])]);
        pending.folder_renames = vec![rename("Warmup", "Early Hours")];
        let mut next = change(ChangeReason::Tags, vec![track("b", &[2])]);
        next.folder_renames = vec![rename("Peak", "Closing")];

        merge_changes(&mut pending, next);

        assert_eq!(
            pending.folder_renames,
            vec![rename("Warmup", "Early Hours"), rename("Peak", "Closing")]
        );
    }

    #[test]
    fn a_folder_change_passes_the_coalescing_observer_at_once_with_its_folder_renames() {
        let inner = Arc::new(TimedRecorder::default());
        let observer = CoalescingObserver::new(inner.clone(), FACT_CHANGE_INTERVAL);
        let mut first = change(ChangeReason::Folder, Vec::new());
        first.folder_renames = vec![rename("Warmup", "Early Hours")];
        let mut second = change(ChangeReason::Folder, Vec::new());
        second.folder_renames = vec![rename("Early Hours/Deep", "Early Hours/Deeper")];

        observer.changed(first);
        observer.changed(second);

        let heard = inner.heard.lock().unwrap();
        let renames: Vec<Vec<FolderRename>> = heard
            .iter()
            .map(|(_, c)| c.folder_renames.clone())
            .collect();
        assert_eq!(
            renames,
            vec![
                vec![rename("Warmup", "Early Hours")],
                vec![rename("Early Hours/Deep", "Early Hours/Deeper")],
            ]
        );
    }

    #[test]
    fn rescan_and_custom_tag_changes_carry_no_folder_renames() {
        assert!(LibraryChange::rescan().folder_renames.is_empty());
        assert!(LibraryChange::tags(vec![track("a", &[1])])
            .folder_renames
            .is_empty());
    }
}
