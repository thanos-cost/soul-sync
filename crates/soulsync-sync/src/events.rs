//! How engine changes reach the webview without the engine knowing Tauri.
//!
//! Engine modules call a [`SyncEventObserver`] after their writes commit, holding no lock. The
//! shell passes a `TauriSyncEventObserver` wrapped in [`CoalescingSyncEventObserver`],
//! which turns calls into the `sync:changed` and `downloads:progress` Tauri events. Tests pass
//! [`FakeSyncEventObserver`], which records calls and can delay or refuse them.
//!
//! Rules every caller keeps:
//!
//! - Emit only after the transaction that made the change has committed.
//! - A refused emit is logged as a warning and never rolls back, aborts, or retries the work.
//! - A slow emit delays only the caller's return, never a commit. In production the coalescing
//!   wrapper returns at once and forwards on its own schedule.

use std::collections::BTreeSet;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::runtime::Handle;
use tracing::instrument::WithSubscriber as _;

use crate::clock::Clock;
use crate::fault::FaultPlan;
use crate::songs::SourcePk;
use crate::transfers::{DownloadCounts, DownloadRow};

/// Name of the Tauri event that carries a [`SyncChange`].
pub const SYNC_CHANGED_EVENT: &str = "sync:changed";

/// Name of the Tauri event that carries a [`DownloadsProgressSnapshot`].
pub const DOWNLOADS_PROGRESS_EVENT: &str = "downloads:progress";

/// Object-safe boxed future returned by [`SyncEventObserver`] methods.
pub type SyncEventFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), SyncEventError>> + Send + 'a>>;

/// Area of engine data that changed, so a page refreshes only what it shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SyncDomain {
    Sources,
    Songs,
    Downloads,
    Activity,
    Settings,
}

/// Payload of `sync:changed`: which domains changed and, when known, for which sources.
/// An empty `source_ids` means "any source".
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncChange {
    pub domains: BTreeSet<SyncDomain>,
    pub source_ids: BTreeSet<SourcePk>,
}

impl SyncChange {
    pub fn new(domains: impl IntoIterator<Item = SyncDomain>) -> Self {
        Self {
            domains: domains.into_iter().collect(),
            source_ids: BTreeSet::new(),
        }
    }

    pub fn with_sources(mut self, source_ids: impl IntoIterator<Item = SourcePk>) -> Self {
        self.source_ids.extend(source_ids);
        self
    }

    /// Fold `other` into `self` without losing any domain or source. A change for any source
    /// (empty `source_ids`) keeps the result for any source.
    pub fn merge(&mut self, other: SyncChange) {
        if other.is_empty() {
            return;
        }
        if self.is_empty() {
            *self = other;
            return;
        }
        if self.source_ids.is_empty() || other.source_ids.is_empty() {
            self.source_ids.clear();
        } else {
            self.source_ids.extend(other.source_ids);
        }
        self.domains.extend(other.domains);
    }

    pub fn is_empty(&self) -> bool {
        self.domains.is_empty()
    }
}

/// Payload of `downloads:progress`: the active transfers and counts after one poll tick. A later
/// snapshot replaces an earlier one.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DownloadsProgressSnapshot {
    pub downloads: Vec<DownloadRow>,
    pub counts: DownloadCounts,
}

/// Typed errors of [`SyncEventObserver`] calls.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncEventError {
    /// The receiver refused the event (a test refusal, or a closed webview).
    Refused { detail: String },
    /// Emitting failed after the receiver accepted it.
    Emit { detail: String },
}

impl fmt::Display for SyncEventError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused { detail } => write!(f, "sync event refused: {detail}"),
            Self::Emit { detail } => write!(f, "sync event emit failed: {detail}"),
        }
    }
}

impl Error for SyncEventError {}

/// Receiver of engine change notifications.
pub trait SyncEventObserver: Send + Sync {
    /// Engine data in `change.domains` changed and committed.
    fn sync_changed(&self, change: SyncChange) -> SyncEventFuture<'_>;

    /// The latest transfer progress after a poll tick.
    fn downloads_progress(&self, snapshot: DownloadsProgressSnapshot) -> SyncEventFuture<'_>;
}

/// Observer that drops every event. Used while nothing listens.
#[derive(Debug, Clone, Copy, Default)]
pub struct IgnoringSyncEventObserver;

impl SyncEventObserver for IgnoringSyncEventObserver {
    fn sync_changed(&self, _change: SyncChange) -> SyncEventFuture<'_> {
        Box::pin(async { Ok(()) })
    }

    fn downloads_progress(&self, _snapshot: DownloadsProgressSnapshot) -> SyncEventFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}

/// How many windows in a row a refused event is sent before it waits for the next one.
const MAX_REFUSALS_IN_A_ROW: u32 = 3;

/// Observer that merges `sync:changed` bursts inside a window measured on [`Clock`] and keeps only
/// the latest `downloads:progress` snapshot, then forwards to `inner`.
///
/// Both calls return at once. A task spawned on the caller's runtime sends what is pending when
/// the window ends, so `inner` sees each event at most once per window. The two events forward
/// independently, and each one is sent one call at a time, so an older payload never lands after a
/// newer one.
///
/// Nothing is thrown away. A payload `inner` refuses, or one whose runtime shuts down mid-send, is
/// merged back (a newer snapshot still replaces it). A refusal is logged and tried again for a few
/// windows, then goes out with the next event of its kind.
pub struct CoalescingSyncEventObserver {
    changes: Arc<Lane<SyncChange>>,
    progress: Arc<Lane<DownloadsProgressSnapshot>>,
}

impl CoalescingSyncEventObserver {
    /// Wrap `inner`, merging events inside `window` (production passes
    /// [`crate::pacing::SYNC_EVENT_COALESCE_WINDOW`]).
    pub fn new(inner: Arc<dyn SyncEventObserver>, clock: Arc<dyn Clock>, window: Duration) -> Self {
        Self {
            changes: Arc::new(Lane::new(Arc::clone(&inner), Arc::clone(&clock), window)),
            progress: Arc::new(Lane::new(inner, clock, window)),
        }
    }

    /// Send everything pending now instead of at the end of its window. Call it before shutting
    /// down the runtime the engine emits from, or the last events wait for the next one. This
    /// waits for `inner`, so a caller that must not hang bounds the wait; a dropped flush keeps
    /// what it had not sent.
    pub async fn flush(&self) -> Result<(), SyncEventError> {
        let changes = self.changes.send_pending().await;
        let progress = self.progress.send_pending().await;
        changes.and(progress)
    }
}

impl SyncEventObserver for CoalescingSyncEventObserver {
    fn sync_changed(&self, change: SyncChange) -> SyncEventFuture<'_> {
        Box::pin(async move { Lane::accept(&self.changes, change) })
    }

    fn downloads_progress(&self, snapshot: DownloadsProgressSnapshot) -> SyncEventFuture<'_> {
        Box::pin(async move { Lane::accept(&self.progress, snapshot) })
    }
}

/// What the coalescing observer needs to know about one kind of event.
trait Coalesce: Clone + Send + 'static {
    const EVENT: &'static str;

    /// Fold a newer payload into this older one.
    fn absorb(&mut self, newer: Self);

    fn send(self, to: &dyn SyncEventObserver) -> SyncEventFuture<'_>;
}

impl Coalesce for SyncChange {
    const EVENT: &'static str = SYNC_CHANGED_EVENT;

    fn absorb(&mut self, newer: Self) {
        self.merge(newer);
    }

    fn send(self, to: &dyn SyncEventObserver) -> SyncEventFuture<'_> {
        to.sync_changed(self)
    }
}

impl Coalesce for DownloadsProgressSnapshot {
    const EVENT: &'static str = DOWNLOADS_PROGRESS_EVENT;

    fn absorb(&mut self, newer: Self) {
        *self = newer;
    }

    fn send(self, to: &dyn SyncEventObserver) -> SyncEventFuture<'_> {
        to.downloads_progress(self)
    }
}

/// The pending payload of one kind of event and the task that forwards it.
struct Lane<T> {
    inner: Arc<dyn SyncEventObserver>,
    clock: Arc<dyn Clock>,
    window: Duration,
    state: Mutex<LaneState<T>>,
    sending: tokio::sync::Mutex<()>,
}

struct LaneState<T> {
    pending: Option<T>,
    /// An event arrived since the last send started.
    fresh: bool,
    forwarding: bool,
}

impl<T: Coalesce> Lane<T> {
    fn new(inner: Arc<dyn SyncEventObserver>, clock: Arc<dyn Clock>, window: Duration) -> Self {
        Self {
            inner,
            clock,
            window,
            state: Mutex::new(LaneState {
                pending: None,
                fresh: false,
                forwarding: false,
            }),
            sending: tokio::sync::Mutex::new(()),
        }
    }

    fn accept(lane: &Arc<Self>, payload: T) -> Result<(), SyncEventError> {
        let runtime = Handle::try_current();
        let start = {
            let mut state = lock(&lane.state);
            match &mut state.pending {
                Some(pending) => pending.absorb(payload),
                empty => *empty = Some(payload),
            }
            state.fresh = true;
            let start = runtime.is_ok() && !state.forwarding;
            state.forwarding |= start;
            start
        };
        let runtime = runtime.map_err(|error| SyncEventError::Emit {
            detail: format!("no runtime to forward on: {error}"),
        })?;
        if start {
            // Built outside the task so that a task dropped before its first poll still resets.
            let forwarding = Forwarding(Some(Arc::clone(lane)));
            runtime.spawn(forwarding.run().with_current_subscriber());
        }
        Ok(())
    }

    /// Send the pending payload, if any. It stays pending unless `inner` accepts it.
    async fn send_pending(&self) -> Result<(), SyncEventError> {
        let _one_at_a_time = self.sending.lock().await;
        let payload = {
            let mut state = lock(&self.state);
            state.fresh = false;
            state.pending.take()
        };
        let Some(payload) = payload else {
            return Ok(());
        };
        let mut unsent = Unsent {
            lane: self,
            payload: Some(payload.clone()),
        };
        let sent = payload.send(self.inner.as_ref()).await;
        match &sent {
            Ok(()) => unsent.payload = None,
            Err(error) => tracing::warn!(
                event = %T::EVENT,
                cause = %error,
                "sync event not delivered"
            ),
        }
        sent
    }
}

/// Puts a payload back unless it was sent: after a refusal, or when the send is dropped.
struct Unsent<'a, T: Coalesce> {
    lane: &'a Lane<T>,
    payload: Option<T>,
}

impl<T: Coalesce> Drop for Unsent<'_, T> {
    fn drop(&mut self) {
        if let Some(mut older) = self.payload.take() {
            let mut state = lock(&self.lane.state);
            if let Some(newer) = state.pending.take() {
                older.absorb(newer);
            }
            state.pending = Some(older);
        }
    }
}

/// The forwarding task of a lane. Dropping it early, as a runtime shutdown does, lets the next
/// event start another.
struct Forwarding<T: Coalesce>(Option<Arc<Lane<T>>>);

impl<T: Coalesce> Forwarding<T> {
    async fn run(mut self) {
        let Some(lane) = self.0.clone() else {
            return;
        };
        let mut refusals = 0;
        loop {
            lane.clock.sleep(lane.window).await;
            let sent = lane.send_pending().await;
            let mut state = lock(&lane.state);
            refusals = match sent {
                Err(_) if !state.fresh => refusals + 1,
                _ => 0,
            };
            if state.pending.is_none() || refusals >= MAX_REFUSALS_IN_A_ROW {
                // Cleared under the same lock that saw nothing left, so no event is stranded.
                state.forwarding = false;
                self.0 = None;
                return;
            }
        }
    }
}

impl<T: Coalesce> Drop for Forwarding<T> {
    fn drop(&mut self) {
        if let Some(lane) = self.0.take() {
            lock(&lane.state).forwarding = false;
        }
    }
}

/// Test observer that records every call and can delay or refuse each kind of call.
///
/// Delays run on the [`Clock`] given at construction, so a `FakeClock` controls them. A refused
/// call is still recorded.
pub struct FakeSyncEventObserver {
    clock: Arc<dyn Clock>,
    changes: Mutex<Vec<SyncChange>>,
    snapshots: Mutex<Vec<DownloadsProgressSnapshot>>,
    change_plan: FaultPlan<SyncEventError>,
    progress_plan: FaultPlan<SyncEventError>,
}

impl FakeSyncEventObserver {
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            changes: Mutex::new(Vec::new()),
            snapshots: Mutex::new(Vec::new()),
            change_plan: FaultPlan::new(),
            progress_plan: FaultPlan::new(),
        }
    }

    /// Delay every later call of both kinds by `delay` on the clock, or stop delaying with `None`.
    pub fn set_delay(&self, delay: Option<Duration>) {
        self.change_plan.set_delay(delay);
        self.progress_plan.set_delay(delay);
    }

    /// Refuse the next `sync_changed` call with `error`.
    pub fn refuse_next_change(&self, error: SyncEventError) {
        self.change_plan.refuse_next(error);
    }

    /// Refuse the next `downloads_progress` call with `error`.
    pub fn refuse_next_progress(&self, error: SyncEventError) {
        self.progress_plan.refuse_next(error);
    }

    /// Refuse every later call of both kinds with `error`, or stop with `None`.
    pub fn refuse_always(&self, error: Option<SyncEventError>) {
        let factory = |error: SyncEventError| -> Box<dyn Fn() -> SyncEventError + Send + Sync> {
            Box::new(move || error.clone())
        };
        self.change_plan.refuse_always(error.clone().map(factory));
        self.progress_plan.refuse_always(error.map(factory));
    }

    /// Every `sync_changed` payload received, refused ones included.
    pub fn changes(&self) -> Vec<SyncChange> {
        lock(&self.changes).clone()
    }

    /// Every `downloads_progress` payload received, refused ones included.
    pub fn snapshots(&self) -> Vec<DownloadsProgressSnapshot> {
        lock(&self.snapshots).clone()
    }

    /// Number of `sync_changed` calls, refused ones included.
    pub fn change_calls(&self) -> usize {
        self.change_plan.calls()
    }

    /// Number of `downloads_progress` calls, refused ones included.
    pub fn progress_calls(&self) -> usize {
        self.progress_plan.calls()
    }
}

impl SyncEventObserver for FakeSyncEventObserver {
    fn sync_changed(&self, change: SyncChange) -> SyncEventFuture<'_> {
        Box::pin(async move {
            lock(&self.changes).push(change);
            self.change_plan.enter(self.clock.as_ref()).await
        })
    }

    fn downloads_progress(&self, snapshot: DownloadsProgressSnapshot) -> SyncEventFuture<'_> {
        Box::pin(async move {
            lock(&self.snapshots).push(snapshot);
            self.progress_plan.enter(self.clock.as_ref()).await
        })
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::task::{Context, Poll, Waker};

    use super::*;
    use crate::clock::FakeClock;
    use crate::transfers::DownloadCategory;
    use chrono::{DateTime, Utc};
    use soulsync_test_support::capture_tracing_async;

    fn clock() -> FakeClock {
        FakeClock::new(
            DateTime::parse_from_rfc3339("2026-12-08T00:00:00Z")
                .expect("timestamp")
                .with_timezone(&Utc),
        )
    }

    #[test]
    fn sync_change_merges_domains_and_sources_and_serializes_lowercase() {
        let mut change =
            SyncChange::new([SyncDomain::Downloads]).with_sources([SourcePk::new(2).expect("pk")]);
        change.merge(
            SyncChange::new([SyncDomain::Songs, SyncDomain::Downloads])
                .with_sources([SourcePk::new(1).expect("pk")]),
        );
        assert_eq!(
            serde_json::to_value(&change).expect("serialize"),
            serde_json::json!({ "domains": ["songs", "downloads"], "source_ids": [1, 2] })
        );
        assert!(!change.is_empty());
        assert!(SyncChange::default().is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn fake_observer_records_delays_on_the_clock_and_refuses_on_request() {
        let clock = clock();
        let observer = Arc::new(FakeSyncEventObserver::new(Arc::new(clock.clone())));

        observer.refuse_next_change(SyncEventError::Refused {
            detail: "webview closed".to_string(),
        });
        let refused = observer
            .sync_changed(SyncChange::new([SyncDomain::Activity]))
            .await;
        assert!(matches!(refused, Err(SyncEventError::Refused { .. })));
        assert_eq!(observer.changes().len(), 1);

        observer.set_delay(Some(Duration::from_secs(3)));
        let delayed = tokio::spawn({
            let observer = Arc::clone(&observer);
            async move {
                observer
                    .downloads_progress(DownloadsProgressSnapshot::default())
                    .await
            }
        });
        clock.wait_for_waiters(1).await;
        assert!(!delayed.is_finished());
        clock.advance(Duration::from_secs(3));
        assert_eq!(delayed.await.expect("delayed emit"), Ok(()));
        assert_eq!(observer.progress_calls(), 1);
        assert_eq!(observer.snapshots().len(), 1);

        observer.set_delay(None);
        observer.refuse_always(Some(SyncEventError::Emit {
            detail: "boom".to_string(),
        }));
        assert!(observer
            .sync_changed(SyncChange::new([SyncDomain::Songs]))
            .await
            .is_err());
        observer.refuse_always(None);
        assert_eq!(
            observer
                .sync_changed(SyncChange::new([SyncDomain::Songs]))
                .await,
            Ok(())
        );
        assert_eq!(observer.change_calls(), 3);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ignoring_observer_accepts_everything() {
        let observer = IgnoringSyncEventObserver;
        assert_eq!(observer.sync_changed(SyncChange::default()).await, Ok(()));
        assert_eq!(
            observer
                .downloads_progress(DownloadsProgressSnapshot::default())
                .await,
            Ok(())
        );
    }

    const WINDOW: Duration = Duration::from_millis(250);

    fn change(domain: SyncDomain, source: i64) -> SyncChange {
        SyncChange::new([domain]).with_sources([SourcePk::new(source).expect("pk")])
    }

    fn snapshot(downloading: u64) -> DownloadsProgressSnapshot {
        DownloadsProgressSnapshot {
            downloads: Vec::new(),
            counts: DownloadCounts {
                downloading,
                ..DownloadCounts::default()
            },
        }
    }

    fn coalescing(clock: &FakeClock) -> (CoalescingSyncEventObserver, Arc<FakeSyncEventObserver>) {
        let inner = Arc::new(FakeSyncEventObserver::new(Arc::new(clock.clone())));
        let observer = CoalescingSyncEventObserver::new(
            Arc::clone(&inner) as Arc<dyn SyncEventObserver>,
            Arc::new(clock.clone()),
            WINDOW,
        );
        (observer, inner)
    }

    /// Let every woken task on this current-thread runtime run until it waits again.
    async fn settle() {
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
    }

    /// Wait for a forwarding task to start its window, then end the window.
    async fn end_window(clock: &FakeClock) {
        clock.wait_for_waiters(1).await;
        clock.advance(WINDOW);
        settle().await;
    }

    fn refused() -> SyncEventError {
        SyncEventError::Refused {
            detail: "webview closed".to_string(),
        }
    }

    #[test]
    fn merging_with_a_change_for_any_source_stays_for_any_source() {
        let any_source = SyncChange::new([SyncDomain::Activity]);

        let mut narrow_first = change(SyncDomain::Songs, 1);
        narrow_first.merge(any_source.clone());
        let mut any_first = any_source.clone();
        any_first.merge(change(SyncDomain::Songs, 1));
        let both = SyncChange::new([SyncDomain::Songs, SyncDomain::Activity]);
        assert_eq!(narrow_first, both);
        assert_eq!(any_first, both);

        let mut nothing_yet = SyncChange::default();
        nothing_yet.merge(change(SyncDomain::Songs, 1));
        nothing_yet.merge(SyncChange::default());
        assert_eq!(nothing_yet, change(SyncDomain::Songs, 1));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_burst_of_changes_arrives_as_one_change_at_the_end_of_the_window() {
        let clock = clock();
        let (observer, inner) = coalescing(&clock);

        for (domain, source) in [
            (SyncDomain::Songs, 1),
            (SyncDomain::Downloads, 2),
            (SyncDomain::Activity, 1),
        ] {
            assert_eq!(observer.sync_changed(change(domain, source)).await, Ok(()));
        }
        clock.wait_for_waiters(1).await;
        clock.advance(WINDOW - Duration::from_millis(1));
        settle().await;
        assert_eq!(inner.change_calls(), 0);

        clock.advance(Duration::from_millis(1));
        settle().await;
        assert_eq!(
            inner.changes(),
            [SyncChange::new([
                SyncDomain::Songs,
                SyncDomain::Downloads,
                SyncDomain::Activity
            ])
            .with_sources([1, 2].map(|id| SourcePk::new(id).expect("pk")))]
        );
        assert_eq!(clock.pending_waiters(), 0, "an idle observer sets no timer");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn only_the_latest_progress_snapshot_of_a_window_arrives() {
        let clock = clock();
        let (observer, inner) = coalescing(&clock);

        for downloading in [3, 2, 0] {
            assert_eq!(
                observer.downloads_progress(snapshot(downloading)).await,
                Ok(())
            );
        }
        end_window(&clock).await;

        assert_eq!(inner.snapshots(), [snapshot(0)]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_slow_receiver_delays_no_caller_and_a_later_run_end_still_arrives() {
        let clock = clock();
        let (observer, inner) = coalescing(&clock);
        let hour = Duration::from_secs(3600);
        inner.set_delay(Some(hour));

        let first = change(SyncDomain::Songs, 1);
        let run_end = SyncChange::new([SyncDomain::Activity]);
        assert_eq!(observer.sync_changed(first.clone()).await, Ok(()));
        end_window(&clock).await;
        clock.wait_for_waiters(1).await;
        // The receiver now sits in `first`. Both calls return without the clock moving.
        assert_eq!(observer.sync_changed(run_end.clone()).await, Ok(()));
        assert_eq!(observer.downloads_progress(snapshot(1)).await, Ok(()));
        assert_eq!(inner.changes(), std::slice::from_ref(&first));

        inner.set_delay(None);
        clock.wait_for_waiters(2).await;
        clock.advance(WINDOW);
        settle().await;
        assert_eq!(
            inner.snapshots(),
            [snapshot(1)],
            "progress does not queue behind a slow change"
        );
        clock.advance(hour);
        settle().await;
        end_window(&clock).await;
        assert_eq!(inner.changes(), [first, run_end]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_refused_event_is_logged_without_its_payload_and_tried_again() {
        let clock = clock();
        let (observer, inner) = coalescing(&clock);
        inner.refuse_next_change(refused());
        inner.refuse_next_progress(refused());
        let mut progress = snapshot(1);
        progress.downloads.push(download_row());

        let ((), lines) = capture_tracing_async(async {
            let run_end = SyncChange::new([SyncDomain::Activity]);
            assert_eq!(observer.sync_changed(run_end.clone()).await, Ok(()));
            assert_eq!(observer.downloads_progress(progress.clone()).await, Ok(()));
            clock.wait_for_waiters(2).await;
            clock.advance(WINDOW);
            settle().await;
            clock.wait_for_waiters(2).await;
            clock.advance(WINDOW);
            settle().await;

            assert_eq!(inner.changes(), [run_end.clone(), run_end]);
            assert_eq!(inner.snapshots(), [progress.clone(), progress.clone()]);
        })
        .await;

        assert_eq!(lines.len(), 2, "{lines:?}");
        for event in [SYNC_CHANGED_EVENT, DOWNLOADS_PROGRESS_EVENT] {
            assert!(
                lines.contains(&format!(
                    "WARN soulsync_sync::events message=sync event not delivered \
                     event={event} cause=sync event refused: webview closed"
                )),
                "{lines:?}"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_receiver_that_keeps_refusing_stops_the_timers_and_loses_nothing() {
        let clock = clock();
        let (observer, inner) = coalescing(&clock);
        inner.refuse_always(Some(refused()));

        let run_end = SyncChange::new([SyncDomain::Activity]);
        assert_eq!(observer.sync_changed(run_end.clone()).await, Ok(()));
        for _ in 0..3 {
            end_window(&clock).await;
        }
        assert_eq!(inner.change_calls(), 3);
        assert_eq!(clock.pending_waiters(), 0);

        inner.refuse_always(None);
        assert_eq!(
            observer.sync_changed(change(SyncDomain::Songs, 1)).await,
            Ok(())
        );
        end_window(&clock).await;
        assert_eq!(
            inner.changes().last(),
            Some(&SyncChange::new([SyncDomain::Songs, SyncDomain::Activity]))
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_event_that_arrives_during_the_last_failing_try_is_still_sent() {
        let clock = clock();
        let (observer, inner) = coalescing(&clock);
        inner.refuse_always(Some(refused()));

        assert_eq!(observer.downloads_progress(snapshot(2)).await, Ok(()));
        end_window(&clock).await;
        end_window(&clock).await;
        inner.set_delay(Some(Duration::from_secs(5)));
        end_window(&clock).await;
        clock.wait_for_waiters(1).await;
        assert_eq!(observer.downloads_progress(snapshot(0)).await, Ok(()));
        inner.set_delay(None);
        inner.refuse_always(None);
        clock.advance(Duration::from_secs(5));
        settle().await;
        end_window(&clock).await;

        assert_eq!(inner.snapshots().last(), Some(&snapshot(0)));
        assert_eq!(inner.progress_calls(), 4);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn flush_sends_what_is_pending_at_once_and_keeps_what_is_refused() {
        let clock = clock();
        let (observer, inner) = coalescing(&clock);
        let run_end = SyncChange::new([SyncDomain::Activity]);
        assert_eq!(observer.sync_changed(run_end.clone()).await, Ok(()));
        assert_eq!(observer.downloads_progress(snapshot(0)).await, Ok(()));
        inner.refuse_next_change(refused());

        assert_eq!(observer.flush().await, Err(refused()));
        assert_eq!(inner.snapshots(), [snapshot(0)]);
        assert_eq!(observer.flush().await, Ok(()));
        assert_eq!(inner.changes(), [run_end.clone(), run_end]);

        assert_eq!(observer.flush().await, Ok(()));
        assert_eq!((inner.change_calls(), inner.progress_calls()), (2, 1));
    }

    #[test]
    fn a_batch_survives_the_runtime_that_was_forwarding_it() {
        let runtime = || {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime")
        };
        let clock = clock();
        let (observer, inner) = coalescing(&clock);
        let run_end = SyncChange::new([SyncDomain::Activity]);
        inner.set_delay(Some(Duration::from_secs(3600)));

        // Stopping the built-in engine drops its runtime while the receiver holds the batch.
        let stopping = runtime();
        stopping.block_on(async {
            assert_eq!(observer.sync_changed(run_end.clone()).await, Ok(()));
            end_window(&clock).await;
            clock.wait_for_waiters(1).await;
        });
        drop(stopping);
        inner.set_delay(None);

        runtime().block_on(async {
            assert_eq!(
                observer.sync_changed(change(SyncDomain::Songs, 1)).await,
                Ok(())
            );
            end_window(&clock).await;
        });

        assert_eq!(
            inner.changes(),
            [
                run_end,
                SyncChange::new([SyncDomain::Songs, SyncDomain::Activity])
            ]
        );
    }

    #[test]
    fn a_call_outside_an_async_runtime_is_an_error_and_keeps_the_event() {
        let clock = clock();
        let (observer, inner) = coalescing(&clock);
        let run_end = SyncChange::new([SyncDomain::Activity]);

        let mut context = Context::from_waker(Waker::noop());
        let polled = observer
            .sync_changed(run_end.clone())
            .as_mut()
            .poll(&mut context);
        assert!(
            matches!(polled, Poll::Ready(Err(SyncEventError::Emit { .. }))),
            "{polled:?}"
        );

        let flushed = observer.flush();
        let polled = std::pin::pin!(flushed).poll(&mut context);
        assert_eq!(polled, Poll::Ready(Ok(())));
        assert_eq!(inner.changes(), [run_end]);
    }

    fn download_row() -> DownloadRow {
        DownloadRow {
            username: "peer".to_string(),
            filename: "Music\\Artist - Title.flac".to_string(),
            basename: "Artist - Title.flac".to_string(),
            size: 10,
            size_display: "10 B".to_string(),
            transferred: 5,
            transferred_display: "5 B".to_string(),
            percent: 50.0,
            speed: 1.0,
            speed_display: "1 B/s".to_string(),
            state_raw: "InProgress".to_string(),
            category: DownloadCategory::Downloading,
            error: String::new(),
            requested_at: String::new(),
            ended_at: String::new(),
            song_id: Some("song".to_string()),
            source_type: "text".to_string(),
            source_name: "Set".to_string(),
            date_queued: String::new(),
        }
    }

    /// A new field on an event type fails this test until someone confirms it holds no secret.
    #[test]
    fn event_payloads_and_errors_carry_no_credential_field() {
        let keys = |value: serde_json::Value| -> Vec<String> {
            value.as_object().expect("object").keys().cloned().collect()
        };
        let change = change(SyncDomain::Settings, 1);
        let progress = DownloadsProgressSnapshot {
            downloads: vec![download_row()],
            counts: DownloadCounts::default(),
        };

        assert_eq!(
            keys(serde_json::to_value(&change).expect("change")),
            ["domains", "source_ids"]
        );
        assert_eq!(
            keys(serde_json::to_value(&progress).expect("progress")),
            ["counts", "downloads"]
        );
        assert_eq!(
            keys(serde_json::to_value(progress.counts).expect("counts")),
            ["completed", "downloading", "failed", "queued", "stuck"]
        );
        assert_eq!(
            keys(serde_json::to_value(download_row()).expect("row")),
            [
                "basename",
                "category",
                "date_queued",
                "ended_at",
                "error",
                "filename",
                "percent",
                "requested_at",
                "size",
                "size_display",
                "song_id",
                "source_name",
                "source_type",
                "speed",
                "speed_display",
                "state_raw",
                "transferred",
                "transferred_display",
                "username",
            ]
        );

        let debug = format!(
            "{change:?} {progress:?} {:?} {:?}",
            refused(),
            SyncEventError::Emit {
                detail: "boom".to_string()
            }
        )
        .to_lowercase();
        for word in ["password", "token", "secret", "api_key", "credential"] {
            assert!(!debug.contains(word), "{word} in {debug}");
        }
    }
}
