//! macOS sleep and wake notifications for the sync engine.
//!
//! [`NsWorkspacePowerNotifications`] registers observers for `NSWorkspaceWillSleepNotification`
//! and `NSWorkspaceDidWakeNotification` on `NSWorkspace`'s notification center. Each observer
//! calls [`PowerEventSender::send`], the one path into `Scheduler` that the debug-only
//! `simulate_power_event` command and the `dev_drive` `sleep` and `wake` ops also use.
//!
//! The shell subscribes only when the built-in engine starts and drops the [`PowerSubscription`]
//! when it stops, so with the "Built-in engine" switch off no observer is registered.

use std::error::Error;
use std::fmt;

use soulsync_sync::scheduler::{PowerEvent, PowerEventSender};

/// Typed errors of [`PowerNotifications::subscribe`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PowerObserverError {
    /// This platform has no sleep and wake notifications.
    Unsupported,
    /// A test refusal.
    Refused { detail: String },
}

impl fmt::Display for PowerObserverError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsupported => write!(f, "sleep and wake notifications are not supported here"),
            Self::Refused { detail } => write!(f, "power notifications refused: {detail}"),
        }
    }
}

impl Error for PowerObserverError {}

/// A live subscription to sleep and wake. Dropping it removes the observers.
pub struct PowerSubscription {
    _guard: Box<dyn Send + Sync>,
}

impl PowerSubscription {
    /// Wrap whatever keeps the observers registered; dropping `guard` must remove them.
    pub fn new(guard: Box<dyn Send + Sync>) -> Self {
        Self { _guard: guard }
    }
}

impl fmt::Debug for PowerSubscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PowerSubscription")
    }
}

/// Source of macOS sleep and wake notifications.
pub trait PowerNotifications: Send + Sync {
    /// Forward every sleep and wake to `sender` until the returned subscription is dropped.
    fn subscribe(&self, sender: PowerEventSender) -> Result<PowerSubscription, PowerObserverError>;
}

/// Hand `event` to the scheduler and log it. Runs inside an `NSNotificationCenter` callback, so
/// it never panics: a closed channel is logged and dropped.
pub(crate) fn forward_power_event(sender: &PowerEventSender, event: PowerEvent, origin: &str) {
    match sender.send(event) {
        Ok(()) => tracing::info!(event = ?event, origin, "power event"),
        Err(err) => tracing::warn!(
            event = ?event,
            origin,
            cause = %err,
            "power event not delivered"
        ),
    }
}

/// Production [`PowerNotifications`] on `NSWorkspace`'s notification center.
#[derive(Debug, Clone, Copy, Default)]
pub struct NsWorkspacePowerNotifications;

#[cfg(target_os = "macos")]
mod macos {
    use std::ptr::NonNull;

    use block2::RcBlock;
    use objc2::rc::Retained;
    use objc2::runtime::{NSObjectProtocol, ProtocolObject};
    use objc2_app_kit::{
        NSWorkspace, NSWorkspaceDidWakeNotification, NSWorkspaceWillSleepNotification,
    };
    use objc2_foundation::{NSNotification, NSNotificationCenter, NSNotificationName};
    use soulsync_sync::scheduler::{PowerEvent, PowerEventSender};

    use super::{forward_power_event, PowerSubscription};

    /// The observer tokens `addObserverForName:object:queue:usingBlock:` returned, removed on
    /// drop.
    struct WorkspaceObservers {
        center: Retained<NSNotificationCenter>,
        tokens: Vec<Retained<ProtocolObject<dyn NSObjectProtocol>>>,
    }

    // SAFETY: the tokens are opaque observer objects that this struct only ever passes back to
    // `NSNotificationCenter::removeObserver`, and Apple documents `NSNotificationCenter` as
    // thread-safe for adding and removing observers. Nothing else messages the tokens.
    unsafe impl Send for WorkspaceObservers {}
    // SAFETY: see `Send`; no method reads the tokens through a shared reference.
    unsafe impl Sync for WorkspaceObservers {}

    impl Drop for WorkspaceObservers {
        fn drop(&mut self) {
            for token in self.tokens.drain(..) {
                // SAFETY: `token` is an observer this center returned from
                // `addObserverForName:object:queue:usingBlock:`.
                unsafe { self.center.removeObserver(token.as_ref()) };
            }
        }
    }

    fn observe(
        center: &NSNotificationCenter,
        name: &NSNotificationName,
        sender: PowerEventSender,
        event: PowerEvent,
    ) -> Retained<ProtocolObject<dyn NSObjectProtocol>> {
        let block = RcBlock::new(move |_note: NonNull<NSNotification>| {
            forward_power_event(&sender, event, "macos");
        });
        // SAFETY: `name` is an `NSNotificationName` constant, the object filter is nil, and a nil
        // queue runs the block on the posting thread. The block only sends on a thread-safe
        // channel and logs, so it is safe to call from any thread.
        unsafe { center.addObserverForName_object_queue_usingBlock(Some(name), None, None, &block) }
    }

    pub(super) fn subscribe(sender: PowerEventSender) -> PowerSubscription {
        let center = NSWorkspace::sharedWorkspace().notificationCenter();
        // SAFETY: both are immutable `NSString` constants exported by AppKit.
        let (will_sleep, did_wake) = unsafe {
            (
                NSWorkspaceWillSleepNotification,
                NSWorkspaceDidWakeNotification,
            )
        };
        let tokens = vec![
            observe(&center, will_sleep, sender.clone(), PowerEvent::Sleep),
            observe(&center, did_wake, sender, PowerEvent::Wake),
        ];
        tracing::info!("sleep and wake notifications subscribed");
        PowerSubscription::new(Box::new(WorkspaceObservers { center, tokens }))
    }
}

impl PowerNotifications for NsWorkspacePowerNotifications {
    #[cfg(target_os = "macos")]
    fn subscribe(&self, sender: PowerEventSender) -> Result<PowerSubscription, PowerObserverError> {
        Ok(macos::subscribe(sender))
    }

    #[cfg(not(target_os = "macos"))]
    fn subscribe(
        &self,
        _sender: PowerEventSender,
    ) -> Result<PowerSubscription, PowerObserverError> {
        Err(PowerObserverError::Unsupported)
    }
}

/// Parse the debug `simulate_power_event` and `dev_drive` argument: `"sleep"` or `"wake"`.
pub fn parse_power_event(raw: &str) -> Option<PowerEvent> {
    match raw.trim() {
        "sleep" => Some(PowerEvent::Sleep),
        "wake" => Some(PowerEvent::Wake),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use soulsync_sync::scheduler::{ChannelPowerSource, PowerEventSource};

    #[test]
    fn parse_power_event_accepts_sleep_and_wake_only() {
        assert_eq!(parse_power_event("sleep"), Some(PowerEvent::Sleep));
        assert_eq!(parse_power_event(" wake\n"), Some(PowerEvent::Wake));
        assert_eq!(parse_power_event("Sleep"), None);
        assert_eq!(parse_power_event("hibernate"), None);
        assert_eq!(parse_power_event(""), None);
    }

    #[test]
    fn forwarding_reaches_the_scheduler_channel_and_survives_a_closed_one() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let (source, sender) = ChannelPowerSource::new();
        let ((), lines) = soulsync_test_support::capture_tracing(|| {
            forward_power_event(&sender, PowerEvent::Sleep, "test");
            forward_power_event(&sender, PowerEvent::Wake, "test");
        });
        assert_eq!(runtime.block_on(source.next_event()), Ok(PowerEvent::Sleep));
        assert_eq!(runtime.block_on(source.next_event()), Ok(PowerEvent::Wake));
        assert!(
            lines
                .iter()
                .any(|line| line.starts_with("INFO soulsync_desktop_lib::power")
                    && line.contains("event=Sleep")),
            "{lines:#?}"
        );

        drop(source);
        let ((), lines) = soulsync_test_support::capture_tracing(|| {
            forward_power_event(&sender, PowerEvent::Wake, "test");
        });
        assert!(
            lines
                .iter()
                .any(|line| line.starts_with("WARN") && line.contains("power event not delivered")),
            "{lines:#?}"
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn the_workspace_subscription_registers_and_removes_its_observers() {
        let (_source, sender) = ChannelPowerSource::new();
        let subscription = NsWorkspacePowerNotifications
            .subscribe(sender)
            .expect("subscribe");
        drop(subscription);
    }
}
