//! Tauri event emission for library changes, analysis progress, engine status, and sync engine
//! changes.
//!
//! `TauriObserver` emits each library change to the webview as `library:changed` and nudges
//! analysis after a rescan. Analysis progress goes to the webview as `analysis:progress`.
//! `TauriEngineStatusObserver` emits each engine status change as `engine:status`.
//! `TauriSyncEventObserver` emits the sync engine's `sync:changed` and `downloads:progress`.
//! `EngineLibraryObserver` hands each library change to the sync engine before the webview.

use std::error::Error;
use std::fmt;
use std::sync::{Arc, OnceLock, Weak};

use serde::Serialize;
use soulsync_core::analysis::AnalysisService;
use soulsync_core::events::{ChangeReason, IdChange, LibraryChange, LibraryObserver};
use soulsync_core::library::Track;
use soulsync_sync::events::{
    DownloadsProgressSnapshot, SyncChange, SyncEventError, SyncEventFuture, SyncEventObserver,
    DOWNLOADS_PROGRESS_EVENT, SYNC_CHANGED_EVENT,
};
use soulsync_sync::status::{EngineStatus, EngineStatusObserver};
use tauri::{AppHandle, Emitter};

pub const EVENT_LIBRARY_CHANGED: &str = "library:changed";
pub const EVENT_ANALYSIS_PROGRESS: &str = "analysis:progress";
pub const EVENT_ENGINE_STATUS: &str = "engine:status";

/// Emits each library change to the webview as `library:changed`. A rescan also nudges
/// analysis, so new files from a delivery get analyzed.
pub struct TauriObserver {
    app: AppHandle,
    /// Set once the analysis service exists, which needs the library this observer serves.
    analysis: OnceLock<Weak<AnalysisService>>,
}

impl TauriObserver {
    pub fn new(app: AppHandle) -> Self {
        Self {
            app,
            analysis: OnceLock::new(),
        }
    }

    pub fn set_analysis(&self, analysis: &Arc<AnalysisService>) {
        let _ = self.analysis.set(Arc::downgrade(analysis));
    }
}

/// The `library:changed` payload: the library change without `folder_renames`, which only the
/// sync engine reads, so the webview receives the same shape with the engine on or off.
#[derive(Debug, Clone, Serialize)]
pub struct LibraryChangedPayload {
    pub reason: ChangeReason,
    pub track_ids: Vec<IdChange>,
    pub folder_ids: Vec<IdChange>,
    pub tracks: Vec<Track>,
}

impl From<LibraryChange> for LibraryChangedPayload {
    fn from(change: LibraryChange) -> Self {
        Self {
            reason: change.reason,
            track_ids: change.track_ids,
            folder_ids: change.folder_ids,
            tracks: change.tracks,
        }
    }
}

impl LibraryObserver for TauriObserver {
    fn changed(&self, change: LibraryChange) {
        let rescan = change.reason == ChangeReason::Rescan;
        let payload = LibraryChangedPayload::from(change);
        if let Err(err) = self.app.emit(EVENT_LIBRARY_CHANGED, payload) {
            tracing::warn!("failed to emit {EVENT_LIBRARY_CHANGED}: {err}");
        }
        if rescan {
            if let Some(analysis) = self.analysis.get().and_then(Weak::upgrade) {
                analysis.nudge();
            }
        }
    }
}

/// Typed error returned when delivering an `engine:status` event fails.
#[derive(Debug)]
pub enum EngineStatusEmitError {
    Tauri(tauri::Error),
    Failed(String),
}

impl fmt::Display for EngineStatusEmitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tauri(err) => write!(f, "Tauri event emit failed: {err}"),
            Self::Failed(reason) => write!(f, "event emit failed: {reason}"),
        }
    }
}

impl Error for EngineStatusEmitError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Tauri(err) => Some(err),
            Self::Failed(_) => None,
        }
    }
}

/// Sink that delivers an emitted event name and [`EngineStatus`] payload.
pub trait EngineStatusEmitter: Send + Sync {
    fn emit_engine_status(
        &self,
        event: &str,
        status: EngineStatus,
    ) -> Result<(), EngineStatusEmitError>;
}

impl<E: EngineStatusEmitter + ?Sized> EngineStatusEmitter for Arc<E> {
    fn emit_engine_status(
        &self,
        event: &str,
        status: EngineStatus,
    ) -> Result<(), EngineStatusEmitError> {
        (**self).emit_engine_status(event, status)
    }
}

impl EngineStatusEmitter for AppHandle {
    fn emit_engine_status(
        &self,
        event: &str,
        status: EngineStatus,
    ) -> Result<(), EngineStatusEmitError> {
        self.emit(event, status)
            .map_err(EngineStatusEmitError::Tauri)
    }
}

/// Emits each [`EngineStatus`] change to the webview as `engine:status`.
pub struct TauriEngineStatusObserver<E = AppHandle> {
    emitter: E,
}

impl TauriEngineStatusObserver<AppHandle> {
    pub fn new(app: AppHandle) -> Self {
        Self { emitter: app }
    }
}

impl<E: EngineStatusEmitter> TauriEngineStatusObserver<E> {
    pub fn with_emitter(emitter: E) -> Self {
        Self { emitter }
    }
}

impl<E: EngineStatusEmitter> EngineStatusObserver for TauriEngineStatusObserver<E> {
    fn changed(&self, status: EngineStatus) {
        if let Err(err) = self.emitter.emit_engine_status(EVENT_ENGINE_STATUS, status) {
            tracing::warn!("failed to emit {EVENT_ENGINE_STATUS}: {err}");
        }
    }
}

/// Receiver of library changes inside the sync engine (`SyncEngineController`).
pub trait LibraryChangeSink: Send + Sync {
    /// Called after a change committed. Must not panic and must not block for long.
    fn library_changed(&self, change: &LibraryChange);
}

impl<S> LibraryChangeSink for crate::engine_shell::SyncEngineController<S>
where
    S: crate::engine_shell::SlskdHelperSupervisor + 'static,
{
    fn library_changed(&self, change: &LibraryChange) {
        self.forward_library_change(change);
    }
}

/// [`LibraryObserver`] that hands each change to the sync engine, then to `inner` (the webview
/// path). The engine forwards folder renames to `DeliveryService::handle_library_change` only
/// while the built-in engine is on. A panic in the engine sink is caught and logged, so it
/// never escapes `LibraryState::rename_folder` after the rename committed, and `inner` still
/// sees the change.
pub struct EngineLibraryObserver {
    inner: Arc<dyn LibraryObserver>,
    engine: Arc<dyn LibraryChangeSink>,
}

impl EngineLibraryObserver {
    pub fn new(inner: Arc<dyn LibraryObserver>, engine: Arc<dyn LibraryChangeSink>) -> Self {
        Self { inner, engine }
    }
}

impl LibraryObserver for EngineLibraryObserver {
    fn changed(&self, change: LibraryChange) {
        let engine = Arc::clone(&self.engine);
        let forwarded = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            engine.library_changed(&change);
        }));
        if forwarded.is_err() {
            tracing::error!(target: "soulsync_desktop_lib::engine_shell", "sync engine library observer panicked; the change was not recorded");
        }
        self.inner.changed(change);
    }
}

/// Typed error of one [`SyncEventEmitter`] call.
#[derive(Debug)]
pub enum SyncEventEmitError {
    Tauri(tauri::Error),
    Failed(String),
}

impl fmt::Display for SyncEventEmitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tauri(err) => write!(f, "Tauri event emit failed: {err}"),
            Self::Failed(reason) => write!(f, "event emit failed: {reason}"),
        }
    }
}

impl Error for SyncEventEmitError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Tauri(err) => Some(err),
            Self::Failed(_) => None,
        }
    }
}

/// Sink that delivers the sync engine's two events to the webview.
pub trait SyncEventEmitter: Send + Sync {
    fn emit_sync_changed(&self, change: &SyncChange) -> Result<(), SyncEventEmitError>;
    fn emit_downloads_progress(
        &self,
        snapshot: &DownloadsProgressSnapshot,
    ) -> Result<(), SyncEventEmitError>;
}

impl SyncEventEmitter for AppHandle {
    fn emit_sync_changed(&self, change: &SyncChange) -> Result<(), SyncEventEmitError> {
        self.emit(SYNC_CHANGED_EVENT, change)
            .map_err(SyncEventEmitError::Tauri)
    }

    fn emit_downloads_progress(
        &self,
        snapshot: &DownloadsProgressSnapshot,
    ) -> Result<(), SyncEventEmitError> {
        self.emit(DOWNLOADS_PROGRESS_EVENT, snapshot)
            .map_err(SyncEventEmitError::Tauri)
    }
}

impl<E: SyncEventEmitter + ?Sized> SyncEventEmitter for Arc<E> {
    fn emit_sync_changed(&self, change: &SyncChange) -> Result<(), SyncEventEmitError> {
        (**self).emit_sync_changed(change)
    }

    fn emit_downloads_progress(
        &self,
        snapshot: &DownloadsProgressSnapshot,
    ) -> Result<(), SyncEventEmitError> {
        (**self).emit_downloads_progress(snapshot)
    }
}

/// [`SyncEventObserver`] that emits `sync:changed` and `downloads:progress` to the webview. The
/// engine wraps it in a `CoalescingSyncEventObserver`, which merges bursts and logs refusals.
pub struct TauriSyncEventObserver<E = AppHandle> {
    emitter: E,
}

impl TauriSyncEventObserver<AppHandle> {
    pub fn new(app: AppHandle) -> Self {
        Self { emitter: app }
    }
}

impl<E: SyncEventEmitter> TauriSyncEventObserver<E> {
    pub fn with_emitter(emitter: E) -> Self {
        Self { emitter }
    }
}

fn emit_error(err: SyncEventEmitError) -> SyncEventError {
    SyncEventError::Emit {
        detail: err.to_string(),
    }
}

impl<E: SyncEventEmitter> SyncEventObserver for TauriSyncEventObserver<E> {
    fn sync_changed(&self, change: SyncChange) -> SyncEventFuture<'_> {
        let result = self.emitter.emit_sync_changed(&change).map_err(emit_error);
        Box::pin(async move { result })
    }

    fn downloads_progress(&self, snapshot: DownloadsProgressSnapshot) -> SyncEventFuture<'_> {
        let result = self
            .emitter
            .emit_downloads_progress(&snapshot)
            .map_err(emit_error);
        Box::pin(async move { result })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroU16;
    use std::sync::Mutex;

    use soulsync_sync::status::{EngineError, EngineStatus, EngineStatusStore, SlskdHelperState};

    struct RecordingEmitter {
        emitted: Mutex<Vec<(String, EngineStatus)>>,
        fail_message: Option<String>,
    }

    impl RecordingEmitter {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                emitted: Mutex::new(Vec::new()),
                fail_message: None,
            })
        }

        fn failing(message: &str) -> Arc<Self> {
            Arc::new(Self {
                emitted: Mutex::new(Vec::new()),
                fail_message: Some(message.to_string()),
            })
        }

        fn events(&self) -> Vec<(String, EngineStatus)> {
            self.emitted.lock().expect("emitted lock").clone()
        }
    }

    impl EngineStatusEmitter for RecordingEmitter {
        fn emit_engine_status(
            &self,
            event: &str,
            status: EngineStatus,
        ) -> Result<(), EngineStatusEmitError> {
            self.emitted
                .lock()
                .expect("emitted lock")
                .push((event.to_string(), status));
            if let Some(message) = &self.fail_message {
                return Err(EngineStatusEmitError::Failed(message.clone()));
            }
            Ok(())
        }
    }

    #[test]
    fn engine_status_observer_emits_engine_status_event_for_each_state_change() {
        let recorder = RecordingEmitter::new();
        let observer = Arc::new(TauriEngineStatusObserver::with_emitter(Arc::clone(
            &recorder,
        )));
        let store = EngineStatusStore::new_disabled(observer);

        // Unchanged Disabled emits nothing.
        store.set_disabled().expect("idempotent disabled");
        assert!(recorder.events().is_empty());

        // Distinct transitions emit `engine:status` with exact payloads in order.
        let refused = EngineError::MissingCredentials;
        store
            .set_slskd_state(SlskdHelperState::Refused {
                reason: refused.clone(),
            })
            .expect("set refused");
        let port = NonZeroU16::new(50301).expect("non-zero port");
        store
            .set_slskd_state(SlskdHelperState::LoggedIn { listen_port: port })
            .expect("set logged in");
        // Duplicate state emits nothing.
        store
            .set_slskd_state(SlskdHelperState::LoggedIn { listen_port: port })
            .expect("duplicate logged in");
        store.set_disabled().expect("set disabled");

        let events = recorder.events();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].0, "engine:status");
        assert_eq!(events[0].0, EVENT_ENGINE_STATUS);
        assert_eq!(
            events[0].1,
            EngineStatus::from_slskd(SlskdHelperState::Refused { reason: refused })
        );
        assert_eq!(events[1].0, "engine:status");
        assert_eq!(
            events[1].1,
            EngineStatus::from_slskd(SlskdHelperState::LoggedIn { listen_port: port })
        );
        assert_eq!(events[2].0, "engine:status");
        assert_eq!(events[2].1, EngineStatus::disabled());

        // Serialized payload matches the UI contract.
        let json = serde_json::to_value(&events[1].1).expect("serialize logged_in");
        assert_eq!(
            json,
            serde_json::json!({
                "built_in_engine": true,
                "slskd": { "state": "logged_in", "listen_port": 50301 },
                "current_run": null,
                "errors": [],
                "paused": false,
            })
        );
    }

    #[test]
    fn engine_status_observer_swallows_emit_errors_without_panicking() {
        let recorder = RecordingEmitter::failing("webview closed");
        let observer = Arc::new(TauriEngineStatusObserver::with_emitter(Arc::clone(
            &recorder,
        )));
        let store = EngineStatusStore::new_disabled(observer);

        let updated = store
            .set_slskd_state(SlskdHelperState::Starting)
            .expect("emit failure must not fail status store update");
        assert_eq!(
            updated,
            EngineStatus::from_slskd(SlskdHelperState::Starting)
        );
        assert_eq!(recorder.events().len(), 1);
    }

    struct Recorded {
        changes: Mutex<Vec<LibraryChange>>,
    }

    impl LibraryObserver for Recorded {
        fn changed(&self, change: LibraryChange) {
            self.changes.lock().expect("changes").push(change);
        }
    }

    struct PanickingSink;

    impl LibraryChangeSink for PanickingSink {
        fn library_changed(&self, _change: &LibraryChange) {
            panic!("sync engine handler failed");
        }
    }

    #[test]
    fn a_failing_engine_handler_never_escapes_the_library_observer_and_the_webview_still_hears() {
        let recorded = Arc::new(Recorded {
            changes: Mutex::new(Vec::new()),
        });
        let observer = EngineLibraryObserver::new(recorded.clone(), Arc::new(PanickingSink));
        let ((), lines) = soulsync_test_support::capture_tracing(|| {
            observer.changed(LibraryChange::rescan());
        });
        assert_eq!(recorded.changes.lock().expect("changes").len(), 1);
        assert!(
            lines
                .iter()
                .any(|line| line.starts_with("ERROR") && line.contains("library observer panicked")),
            "{lines:#?}"
        );
    }

    #[test]
    fn library_changed_payload_keeps_the_pre_phase_5_shape() {
        let mut change = LibraryChange::rescan();
        change.folder_renames = vec![soulsync_core::events::FolderRename {
            root_key: "dest".to_string(),
            old_rel_path: "Crate A".to_string(),
            new_rel_path: "Crate B".to_string(),
        }];
        let json = serde_json::to_value(LibraryChangedPayload::from(change)).expect("json");
        assert_eq!(
            json,
            serde_json::json!({
                "reason": "rescan",
                "track_ids": [],
                "folder_ids": [],
                "tracks": [],
            })
        );
    }

    #[derive(Default)]
    struct RecordingSyncEmitter {
        changes: Mutex<Vec<serde_json::Value>>,
        snapshots: Mutex<Vec<serde_json::Value>>,
        fail: bool,
    }

    impl SyncEventEmitter for RecordingSyncEmitter {
        fn emit_sync_changed(&self, change: &SyncChange) -> Result<(), SyncEventEmitError> {
            self.changes
                .lock()
                .expect("changes")
                .push(serde_json::to_value(change).expect("json"));
            if self.fail {
                return Err(SyncEventEmitError::Failed("webview closed".to_string()));
            }
            Ok(())
        }

        fn emit_downloads_progress(
            &self,
            snapshot: &DownloadsProgressSnapshot,
        ) -> Result<(), SyncEventEmitError> {
            self.snapshots
                .lock()
                .expect("snapshots")
                .push(serde_json::to_value(snapshot).expect("json"));
            if self.fail {
                return Err(SyncEventEmitError::Failed("webview closed".to_string()));
            }
            Ok(())
        }
    }

    #[test]
    fn tauri_sync_event_observer_emits_both_events_and_reports_a_failed_emit_as_typed() {
        use soulsync_sync::events::SyncDomain;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let emitter = Arc::new(RecordingSyncEmitter::default());
        let observer = TauriSyncEventObserver::with_emitter(Arc::clone(&emitter));
        runtime
            .block_on(observer.sync_changed(SyncChange::new([
                SyncDomain::Downloads,
                SyncDomain::Activity,
            ])))
            .expect("sync changed");
        runtime
            .block_on(observer.downloads_progress(DownloadsProgressSnapshot::default()))
            .expect("progress");
        assert_eq!(
            *emitter.changes.lock().expect("changes"),
            vec![serde_json::json!({ "domains": ["downloads", "activity"], "source_ids": [] })]
        );
        let snapshots = emitter.snapshots.lock().expect("snapshots").clone();
        assert_eq!(snapshots.len(), 1);
        assert!(snapshots[0].get("downloads").is_some() && snapshots[0].get("counts").is_some());
        assert_eq!(SYNC_CHANGED_EVENT, "sync:changed");
        assert_eq!(DOWNLOADS_PROGRESS_EVENT, "downloads:progress");

        let failing = TauriSyncEventObserver::with_emitter(Arc::new(RecordingSyncEmitter {
            fail: true,
            ..RecordingSyncEmitter::default()
        }));
        let err = runtime
            .block_on(failing.sync_changed(SyncChange::new([SyncDomain::Songs])))
            .expect_err("failed emit");
        assert!(
            matches!(err, SyncEventError::Emit { ref detail } if detail.contains("webview closed")),
            "{err:?}"
        );
        assert!(runtime
            .block_on(failing.downloads_progress(DownloadsProgressSnapshot::default()))
            .is_err());
    }
}
