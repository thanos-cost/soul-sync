//! Shared test-only tracing capture helpers for SoulSync workspace crates.
//!
//! In `tracing-core`, `DISPATCHERS.has_just_one` stays `true` while at most one `Dispatch` exists.
//! If a test installs a thread-local subscriber (`with_subscriber`, `set_default`, or
//! `with_default`) without a global `Interest::sometimes()` fallback, another test thread with no
//! subscriber can register an unseen callsite first through `Rebuilder::JustOne` using
//! `NoSubscriber` and cache `Interest::never()` for the whole process, silently dropping events in
//! the listening test.
//!
//! [`capture_tracing`] and [`capture_tracing_async`] install a process-wide fallback subscriber
//! once via `set_global_default` (returning `Interest::sometimes()` and enabling nothing) followed
//! by `rebuild_interest_cache()`, then capture events only for the current test closure or future.
//!
//! [`fixed_loopback_test_port`] gives tests of code that binds a configured fixed address, such
//! as the Spotify sign-in listener, a port that no port-0 bind can take before the code binds it.

use std::fmt::{self, Write as _};
use std::future::Future;
use std::net::{Ipv4Addr, TcpListener};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, Once};

const FIXED_TEST_PORT_FIRST: u16 = 20_000;
const FIXED_TEST_PORT_COUNT: u32 = 12_000;

/// Return a free `127.0.0.1` port between 20000 and 31999 for code that binds a fixed address
/// itself and so cannot take a pre-bound listener or port 0.
///
/// The range sits below the ports the OS hands out for port-0 binds and outgoing connections
/// (49152 and up on macOS, 32768 and up on Linux), so no other socket takes the port between this
/// check and the code's own bind unless it asks for that exact number. Each call in a process
/// returns a different port, and the starting point depends on the process ID.
///
/// # Panics
///
/// Panics when every port in the range is taken.
pub fn fixed_loopback_test_port() -> u16 {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let start = std::process::id().wrapping_mul(37) % FIXED_TEST_PORT_COUNT;
    for _ in 0..FIXED_TEST_PORT_COUNT {
        let offset = (start + NEXT.fetch_add(1, Ordering::SeqCst)) % FIXED_TEST_PORT_COUNT;
        let port = FIXED_TEST_PORT_FIRST + offset as u16;
        if TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok() {
            return port;
        }
    }
    panic!("no free loopback test port between 20000 and 31999");
}

use tracing::field::{Field, Visit};
use tracing::instrument::WithSubscriber;
use tracing::level_filters::LevelFilter;
use tracing::subscriber::Interest;
use tracing::{Event, Metadata, Subscriber};

struct TestInterestSubscriber;

impl Subscriber for TestInterestSubscriber {
    fn register_callsite(&self, _metadata: &'static Metadata<'static>) -> Interest {
        Interest::sometimes()
    }

    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        false
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::TRACE)
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, _event: &Event<'_>) {}

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

fn ensure_global_test_tracing() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        let _ = tracing::subscriber::set_global_default(TestInterestSubscriber);
        tracing::callsite::rebuild_interest_cache();
    });
}

#[derive(Clone, Default)]
struct RecordingSubscriber {
    lines: Arc<Mutex<Vec<String>>>,
}

struct FieldRecorder(String);

impl FieldRecorder {
    fn push_sep(&mut self) {
        if !self.0.is_empty() {
            self.0.push(' ');
        }
    }
}

impl Visit for FieldRecorder {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.push_sep();
        let _ = write!(self.0, "{}={value:?}", field.name());
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.push_sep();
        let _ = write!(self.0, "{}={value}", field.name());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.push_sep();
        let _ = write!(self.0, "{}={value}", field.name());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.push_sep();
        let _ = write!(self.0, "{}={value}", field.name());
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.push_sep();
        let _ = write!(self.0, "{}={value}", field.name());
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.push_sep();
        let _ = write!(self.0, "{}={value}", field.name());
    }
}

impl Subscriber for RecordingSubscriber {
    fn register_callsite(&self, _metadata: &'static Metadata<'static>) -> Interest {
        Interest::sometimes()
    }

    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::TRACE)
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut visitor = FieldRecorder(String::new());
        event.record(&mut visitor);
        let level = event.metadata().level();
        let target = event.metadata().target();
        let line = if visitor.0.is_empty() {
            format!("{level} {target}")
        } else {
            format!("{level} {target} {}", visitor.0)
        };
        let mut guard = self.lines.lock().unwrap_or_else(|e| e.into_inner());
        guard.push(line);
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

/// Captures tracing events emitted on the current thread during `f`.
///
/// Installs the process-wide `Interest::sometimes()` fallback subscriber once before attaching a
/// thread-local recording subscriber for `f`. Each returned line has the format
/// `"<LEVEL> <target> <field>=<value> ..."` (or `"<LEVEL> <target>"` when an event has no fields).
pub fn capture_tracing<F, R>(f: F) -> (R, Vec<String>)
where
    F: FnOnce() -> R,
{
    ensure_global_test_tracing();
    let subscriber = RecordingSubscriber::default();
    let lines = Arc::clone(&subscriber.lines);
    let output = tracing::subscriber::with_default(subscriber, f);
    let captured = std::mem::take(&mut *lines.lock().unwrap_or_else(|e| e.into_inner()));
    (output, captured)
}

/// Captures tracing events emitted while polling `future`.
///
/// Installs the process-wide `Interest::sometimes()` fallback subscriber once before attaching a
/// recording subscriber to `future` via `WithSubscriber`. Each returned line has the format
/// `"<LEVEL> <target> <field>=<value> ..."` (or `"<LEVEL> <target>"` when an event has no fields).
pub async fn capture_tracing_async<F>(future: F) -> (F::Output, Vec<String>)
where
    F: Future,
{
    ensure_global_test_tracing();
    let subscriber = RecordingSubscriber::default();
    let lines = Arc::clone(&subscriber.lines);
    let output = future.with_subscriber(subscriber).await;
    let captured = std::mem::take(&mut *lines.lock().unwrap_or_else(|e| e.into_inner()));
    (output, captured)
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

    use super::{capture_tracing, capture_tracing_async, fixed_loopback_test_port};

    #[test]
    fn fixed_loopback_test_port_returns_distinct_free_ports_below_the_ephemeral_range() {
        let first = fixed_loopback_test_port();
        let second = fixed_loopback_test_port();
        assert_ne!(first, second);
        for port in [first, second] {
            assert!((20_000..32_000).contains(&port), "{port}");
            std::net::TcpListener::bind(("127.0.0.1", port)).expect("the port is free");
        }
    }

    fn block_on_simple<F: Future>(future: F) -> F::Output {
        fn clone(_: *const ()) -> RawWaker {
            noop_raw_waker()
        }
        fn noop(_: *const ()) {}
        fn noop_raw_waker() -> RawWaker {
            static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);
            RawWaker::new(std::ptr::null(), &VTABLE)
        }

        // SAFETY: The vtable functions are no-ops on a null data pointer.
        let waker = unsafe { Waker::from_raw(noop_raw_waker()) };
        let mut cx = Context::from_waker(&waker);
        let mut future = std::pin::pin!(future);
        loop {
            match future.as_mut().poll(&mut cx) {
                Poll::Ready(out) => return out,
                Poll::Pending => std::thread::yield_now(),
            }
        }
    }

    struct YieldOnce(bool);

    impl Future for YieldOnce {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            if self.0 {
                Poll::Ready(())
            } else {
                self.0 = true;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }
    }

    fn emit_sync_before_callsite(marker: &str) {
        tracing::info!(
            marker = marker,
            count = 1u64,
            ok = true,
            "sync before event"
        );
    }

    fn emit_sync_during_callsite(marker: &str) {
        tracing::warn!(marker = marker, delta = -2i64, "sync during event");
    }

    fn emit_async_before_callsite(marker: &str) {
        tracing::debug!(marker = marker, "async before event");
    }

    fn emit_async_during_callsite(marker: &str) {
        tracing::error!(marker = marker, "async during event");
    }

    #[test]
    fn capture_tracing_records_levels_targets_fields_and_returns_value() {
        let (value, lines) = capture_tracing(|| {
            tracing::info!(model = "haiku", calls = 3u64, "parsed title");
            tracing::debug!("debug detail");
            42
        });

        assert_eq!(value, 42);
        assert!(
            lines.iter().any(|line| {
                line.starts_with("INFO soulsync_test_support::tests ")
                    && line.contains("model=haiku")
                    && line.contains("calls=3")
                    && line.contains("message=parsed title")
            }),
            "expected formatted info line, got: {lines:?}"
        );
        assert!(
            lines.iter().any(|line| {
                line.starts_with("DEBUG soulsync_test_support::tests ")
                    && line.contains("message=debug detail")
            }),
            "expected formatted debug line, got: {lines:?}"
        );
    }

    #[test]
    fn capture_tracing_survives_unsubscribed_threads_and_stays_isolated() {
        std::thread::spawn(|| {
            emit_sync_before_callsite("sync-before-unsubscribed");
        })
        .join()
        .expect("join pre-capture thread");

        let ((), lines) = capture_tracing(|| {
            std::thread::spawn(|| {
                emit_sync_during_callsite("sync-during-unsubscribed");
            })
            .join()
            .expect("join mid-capture thread");

            emit_sync_before_callsite("sync-before-mine");
            emit_sync_during_callsite("sync-during-mine");
        });

        assert!(
            lines
                .iter()
                .any(|line| line.starts_with("INFO ") && line.contains("marker=sync-before-mine")),
            "expected pre-registered callsite event, got: {lines:?}"
        );
        assert!(
            lines.iter().any(|line| {
                line.starts_with("WARN ")
                    && line.contains("marker=sync-during-mine")
                    && line.contains("delta=-2")
            }),
            "expected mid-capture callsite event, got: {lines:?}"
        );
        assert!(
            lines
                .iter()
                .all(|line| !line.contains("sync-before-unsubscribed")
                    && !line.contains("sync-during-unsubscribed")),
            "unsubscribed thread events leaked into capture_tracing: {lines:?}"
        );
    }

    #[test]
    fn capture_tracing_async_survives_unsubscribed_threads_across_yields_and_stays_isolated() {
        std::thread::spawn(|| {
            emit_async_before_callsite("async-before-unsubscribed");
        })
        .join()
        .expect("join pre-capture thread");

        let (out, lines) = block_on_simple(capture_tracing_async(async {
            std::thread::spawn(|| {
                emit_async_during_callsite("async-during-unsubscribed");
            })
            .join()
            .expect("join mid-capture thread");

            emit_async_before_callsite("async-before-mine");
            YieldOnce(false).await;
            emit_async_during_callsite("async-during-mine");
            "done"
        }));

        assert_eq!(out, "done");
        assert!(
            lines.iter().any(|line| {
                line.starts_with("DEBUG ") && line.contains("marker=async-before-mine")
            }),
            "expected pre-registered async event, got: {lines:?}"
        );
        assert!(
            lines.iter().any(|line| {
                line.starts_with("ERROR ") && line.contains("marker=async-during-mine")
            }),
            "expected post-yield async event, got: {lines:?}"
        );
        assert!(
            lines
                .iter()
                .all(|line| !line.contains("async-before-unsubscribed")
                    && !line.contains("async-during-unsubscribed")),
            "unsubscribed thread events leaked into capture_tracing_async: {lines:?}"
        );
    }
}
