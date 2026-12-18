//! How macOS sleep and wake reach the engine.
//!
//! `Scheduler` pulls [`PowerEvent`]s from one [`PowerEventSource`]. In the app that source is a
//! [`ChannelPowerSource`]: the shell keeps its [`PowerEventSender`] and calls
//! [`PowerEventSender::send`] from the `NSWorkspaceWillSleepNotification` and
//! `NSWorkspaceDidWakeNotification` observers and from the debug-only `simulate_power_event`
//! command and `dev_drive` ops. Real and simulated events therefore take the same path into
//! `Scheduler`. Tests use [`FakePowerSource`], which can also delay and refuse.

use std::collections::VecDeque;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::{mpsc, Notify};

use crate::clock::Clock;
use crate::fault::FaultPlan;

/// A macOS power transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PowerEvent {
    /// The Mac is about to sleep.
    Sleep,
    /// The Mac woke.
    Wake,
}

/// Typed errors of [`PowerEventSource`] and [`PowerEventSender`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PowerEventError {
    /// The other end of the channel is gone; no more events will arrive.
    Closed,
    /// A test refusal from [`FakePowerSource`].
    Refused { detail: String },
}

impl fmt::Display for PowerEventError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => write!(f, "power event channel closed"),
            Self::Refused { detail } => write!(f, "power event refused: {detail}"),
        }
    }
}

impl Error for PowerEventError {}

/// Object-safe boxed future returned by [`PowerEventSource::next_event`].
pub type PowerFuture<'a> =
    Pin<Box<dyn Future<Output = Result<PowerEvent, PowerEventError>> + Send + 'a>>;

/// A stream of power events for `Scheduler`.
pub trait PowerEventSource: Send + Sync {
    /// Wait for the next event. [`PowerEventError::Closed`] means none will come.
    fn next_event(&self) -> PowerFuture<'_>;
}

/// Production [`PowerEventSource`] fed through a [`PowerEventSender`].
pub struct ChannelPowerSource {
    receiver: tokio::sync::Mutex<mpsc::UnboundedReceiver<PowerEvent>>,
}

/// Cloneable sending end of a [`ChannelPowerSource`].
#[derive(Debug, Clone)]
pub struct PowerEventSender {
    sender: mpsc::UnboundedSender<PowerEvent>,
}

impl ChannelPowerSource {
    pub fn new() -> (Self, PowerEventSender) {
        let (sender, receiver) = mpsc::unbounded_channel();
        (
            Self {
                receiver: tokio::sync::Mutex::new(receiver),
            },
            PowerEventSender { sender },
        )
    }
}

impl PowerEventSender {
    /// Hand `event` to the scheduler without waiting. Safe to call from any thread, including an
    /// `NSNotificationCenter` callback.
    pub fn send(&self, event: PowerEvent) -> Result<(), PowerEventError> {
        self.sender.send(event).map_err(|_| PowerEventError::Closed)
    }
}

impl PowerEventSource for ChannelPowerSource {
    fn next_event(&self) -> PowerFuture<'_> {
        Box::pin(async move {
            self.receiver
                .lock()
                .await
                .recv()
                .await
                .ok_or(PowerEventError::Closed)
        })
    }
}

/// Test [`PowerEventSource`] with scripted events, delays on a [`Clock`], and refusals.
pub struct FakePowerSource {
    clock: Arc<dyn Clock>,
    plan: FaultPlan<PowerEventError>,
    queue: Mutex<FakePowerQueue>,
    pushed: Notify,
}

#[derive(Default)]
struct FakePowerQueue {
    events: VecDeque<PowerEvent>,
    closed: bool,
}

impl FakePowerSource {
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            plan: FaultPlan::new(),
            queue: Mutex::new(FakePowerQueue::default()),
            pushed: Notify::new(),
        }
    }

    /// Queue `event` for the next [`PowerEventSource::next_event`].
    pub fn push(&self, event: PowerEvent) {
        self.lock_queue().events.push_back(event);
        self.pushed.notify_waiters();
    }

    /// After queued events run out, report [`PowerEventError::Closed`].
    pub fn close(&self) {
        self.lock_queue().closed = true;
        self.pushed.notify_waiters();
    }

    /// Delay each delivered event by `delay` on the clock, or stop with `None`.
    pub fn set_delay(&self, delay: Option<Duration>) {
        self.plan.set_delay(delay);
    }

    /// Refuse the next delivery with `error`. The queued event stays queued.
    pub fn refuse_next(&self, error: PowerEventError) {
        self.plan.refuse_next(error);
    }

    /// Number of `next_event` calls that reached an event or closure, refused ones included.
    pub fn deliveries(&self) -> usize {
        self.plan.calls()
    }

    fn lock_queue(&self) -> MutexGuard<'_, FakePowerQueue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl PowerEventSource for FakePowerSource {
    fn next_event(&self) -> PowerFuture<'_> {
        Box::pin(async move {
            loop {
                let notified = self.pushed.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let ready = {
                    let queue = self.lock_queue();
                    !queue.events.is_empty() || queue.closed
                };
                if ready {
                    break;
                }
                notified.await;
            }
            self.plan.enter(self.clock.as_ref()).await?;
            let mut queue = self.lock_queue();
            match queue.events.pop_front() {
                Some(event) => Ok(event),
                None => Err(PowerEventError::Closed),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::FakeClock;
    use chrono::{DateTime, Utc};

    #[tokio::test(flavor = "current_thread")]
    async fn channel_source_delivers_sent_events_in_order_and_reports_closure() {
        let (source, sender) = ChannelPowerSource::new();
        sender.send(PowerEvent::Sleep).expect("send sleep");
        sender.clone().send(PowerEvent::Wake).expect("send wake");
        assert_eq!(source.next_event().await, Ok(PowerEvent::Sleep));
        assert_eq!(source.next_event().await, Ok(PowerEvent::Wake));
        drop(sender);
        assert_eq!(source.next_event().await, Err(PowerEventError::Closed));

        let (source, sender) = ChannelPowerSource::new();
        drop(source);
        assert_eq!(sender.send(PowerEvent::Wake), Err(PowerEventError::Closed));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn fake_source_waits_for_pushes_delays_refuses_and_closes() {
        let clock = FakeClock::new(
            DateTime::parse_from_rfc3339("2026-12-08T00:00:00Z")
                .expect("timestamp")
                .with_timezone(&Utc),
        );
        let source = Arc::new(FakePowerSource::new(Arc::new(clock.clone())));

        let waiting = tokio::spawn({
            let source = Arc::clone(&source);
            async move { source.next_event().await }
        });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        source.push(PowerEvent::Sleep);
        assert_eq!(waiting.await.expect("waiting task"), Ok(PowerEvent::Sleep));

        source.push(PowerEvent::Wake);
        source.refuse_next(PowerEventError::Refused {
            detail: "observer not ready".to_string(),
        });
        assert!(source.next_event().await.is_err());
        source.set_delay(Some(Duration::from_secs(1)));
        let delayed = tokio::spawn({
            let source = Arc::clone(&source);
            async move { source.next_event().await }
        });
        clock.wait_for_waiters(1).await;
        clock.advance(Duration::from_secs(1));
        assert_eq!(delayed.await.expect("delayed task"), Ok(PowerEvent::Wake));

        source.set_delay(None);
        source.close();
        assert_eq!(source.next_event().await, Err(PowerEventError::Closed));
        assert_eq!(source.deliveries(), 4);
    }
}
