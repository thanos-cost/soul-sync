//! The "Open at login" login item: SoulSync registers itself as `SMAppService.mainApp`, and a
//! launch that macOS starts as the login item opens no window.
//!
//! The design has two halves: register `SMAppService.mainApp`, and let a login launch reach
//! the closed window state through the `keyAELaunchedAsLogInItem` check in `setup`.
//!
//! Every build carries the installed app's bundle id `com.soulsync.desktop`, so a register or
//! unregister from a test, a verify run or a debug launch would change the owner's login item.
//! [`LoginItem::for_this_build`] therefore hands debug and test builds the recording fake, and the
//! SMAppService adapter is compiled only into release builds that are not test builds.

use std::fmt;
use std::sync::Arc;
#[cfg(any(debug_assertions, test))]
use std::sync::{Mutex, PoisonError};

use serde::Serialize;

use crate::window_lifecycle::LaunchOrigin;

/// `SMAppService.Status` of the app's main app service. Apple's values, in the order of the SDK's
/// `SMAppService.h`: `NotRegistered, Enabled, RequiresApproval, NotFound`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LoginItemStatus {
    /// Not registered, or registered and then unregistered.
    NotRegistered,
    /// Registered and allowed to open at login.
    Enabled,
    /// Registered, but the user must allow it in System Settings, Login Items.
    RequiresApproval,
    /// What a bundle that never registered reports. The toggle shows it as off.
    NotFound,
}

/// The code of the `NSError` a register or unregister returned. Apple's `kSMError*` constants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SmErrorCode(pub(crate) isize);

impl SmErrorCode {
    /// `kSMErrorJobNotFound`: unregister of a service that is not registered.
    pub(crate) const JOB_NOT_FOUND: Self = Self(6);
    /// `kSMErrorLaunchDeniedByUser`: register of a service the user has not approved.
    pub(crate) const LAUNCH_DENIED_BY_USER: Self = Self(11);
    /// `kSMErrorAlreadyRegistered`: register of a service that is registered.
    pub(crate) const ALREADY_REGISTERED: Self = Self(12);
}

impl fmt::Display for SmErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let meaning = match self.0 {
            2 => "internal failure",
            3 => "the app's code signature is not valid",
            4 => "authorization failure",
            7 => "the service is unavailable",
            _ => "see kSMError codes in ServiceManagement",
        };
        write!(f, "SMAppService error {}: {meaning}", self.0)
    }
}

/// The login item operations SoulSync needs from macOS. The SMAppService adapter calls Apple's
/// framework; [`RecordingLoginItem`] keeps the status in memory.
pub(crate) trait LoginItemService: Send + Sync {
    /// `SMAppService.mainApp.status`. Apple's call cannot fail.
    fn status(&self) -> LoginItemStatus;
    /// `register()` when `enabled`, else `unregister()`, with the code of a refusal.
    fn set_enabled(&self, enabled: bool) -> Result<(), SmErrorCode>;
    /// `SMAppService.openSystemSettingsLoginItems()`.
    fn open_login_items(&self);
    /// Which adapter this is, so a test proves which one a build picked without calling it.
    #[cfg(test)]
    fn adapter(&self) -> LoginItemAdapter;
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LoginItemAdapter {
    RecordingFake,
    /// The release adapter, which test builds do not compile: no test can get this answer.
    #[allow(dead_code)]
    SmAppService,
}

/// A register or unregister macOS refused with an error the toggle cannot read as a status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LoginItemError {
    /// `SMAppService.mainApp.register()` failed.
    Register(SmErrorCode),
    /// `SMAppService.mainApp.unregister()` failed.
    Unregister(SmErrorCode),
}

impl fmt::Display for LoginItemError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Register(code) => write!(f, "macOS did not turn on Open at login ({code})"),
            Self::Unregister(code) => write!(f, "macOS did not turn off Open at login ({code})"),
        }
    }
}

impl std::error::Error for LoginItemError {}

/// The "Open at login" login item behind one [`LoginItemService`] adapter.
#[derive(Clone)]
pub(crate) struct LoginItem {
    service: Arc<dyn LoginItemService>,
}

impl LoginItem {
    pub(crate) fn new(service: Arc<dyn LoginItemService>) -> Self {
        Self { service }
    }

    /// The adapter this build uses. Debug and test builds always get the recording fake, whatever
    /// the environment; only a release build that is not a test build calls SMAppService.
    pub(crate) fn for_this_build() -> Self {
        #[cfg(any(debug_assertions, test))]
        {
            tracing::info!("login item: debug build, using the recording fake");
            Self::new(Arc::new(RecordingLoginItem::new()))
        }
        #[cfg(not(any(debug_assertions, test)))]
        {
            Self::new(Arc::new(sm_app_service::SmAppServiceLoginItem))
        }
    }

    pub(crate) fn status(&self) -> LoginItemStatus {
        self.service.status()
    }

    /// Turn "Open at login" on or off and return the status the toggle shows next.
    ///
    /// Apple's refusals that describe a state are that state, not errors:
    /// "already registered" is enabled, "launch denied by user" needs approval, and
    /// "job not found" on unregister is not registered. Every other refusal is an error.
    pub(crate) fn set_enabled(&self, enabled: bool) -> Result<LoginItemStatus, LoginItemError> {
        match (enabled, self.service.set_enabled(enabled)) {
            (_, Ok(())) => Ok(self.service.status()),
            (true, Err(SmErrorCode::ALREADY_REGISTERED)) => Ok(LoginItemStatus::Enabled),
            (true, Err(SmErrorCode::LAUNCH_DENIED_BY_USER)) => {
                Ok(LoginItemStatus::RequiresApproval)
            }
            (true, Err(code)) => Err(LoginItemError::Register(code)),
            (false, Err(SmErrorCode::JOB_NOT_FOUND)) => Ok(LoginItemStatus::NotRegistered),
            (false, Err(code)) => Err(LoginItemError::Unregister(code)),
        }
    }

    pub(crate) fn open_login_items(&self) {
        self.service.open_login_items();
    }

    #[cfg(test)]
    pub(crate) fn adapter(&self) -> LoginItemAdapter {
        self.service.adapter()
    }
}

/// One call the recording fake received, in order.
#[cfg(any(debug_assertions, test))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RecordedCall {
    /// A status read and the status it answered.
    Status(LoginItemStatus),
    Register,
    Unregister,
    OpenLoginItems,
}

#[cfg(any(debug_assertions, test))]
#[derive(Debug)]
struct RecordingState {
    status: LoginItemStatus,
    /// What a register sets the status to: enabled, or requires approval.
    registered_status: LoginItemStatus,
    refusal: Option<SmErrorCode>,
    calls: Vec<RecordedCall>,
}

/// The login item of debug and test builds: the status lives in memory, every call is recorded,
/// and nothing reaches macOS. It starts at `NotFound`, what a bundle that never registered reports.
#[cfg(any(debug_assertions, test))]
#[derive(Debug)]
pub(crate) struct RecordingLoginItem {
    state: Mutex<RecordingState>,
}

#[cfg(any(debug_assertions, test))]
impl RecordingLoginItem {
    pub(crate) fn new() -> Self {
        Self::with_status(LoginItemStatus::NotFound)
    }

    pub(crate) fn with_status(status: LoginItemStatus) -> Self {
        Self {
            state: Mutex::new(RecordingState {
                status,
                registered_status: LoginItemStatus::Enabled,
                refusal: None,
                calls: Vec::new(),
            }),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, RecordingState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The next registers leave the status at requires approval, as macOS does until the user
    /// allows SoulSync in System Settings.
    #[cfg(test)]
    pub(crate) fn answer_requires_approval(&self) {
        self.state().registered_status = LoginItemStatus::RequiresApproval;
    }

    /// The next registers and unregisters fail with `code` and change nothing.
    #[cfg(test)]
    pub(crate) fn refuse_with(&self, code: SmErrorCode) {
        self.state().refusal = Some(code);
    }

    #[cfg(test)]
    pub(crate) fn calls(&self) -> Vec<RecordedCall> {
        self.state().calls.clone()
    }
}

#[cfg(any(debug_assertions, test))]
impl LoginItemService for RecordingLoginItem {
    fn status(&self) -> LoginItemStatus {
        let mut state = self.state();
        let status = state.status;
        state.calls.push(RecordedCall::Status(status));
        status
    }

    fn set_enabled(&self, enabled: bool) -> Result<(), SmErrorCode> {
        let mut state = self.state();
        state.calls.push(if enabled {
            RecordedCall::Register
        } else {
            RecordedCall::Unregister
        });
        if let Some(code) = state.refusal {
            return Err(code);
        }
        state.status = if enabled {
            state.registered_status
        } else {
            LoginItemStatus::NotRegistered
        };
        Ok(())
    }

    fn open_login_items(&self) {
        self.state().calls.push(RecordedCall::OpenLoginItems);
    }

    #[cfg(test)]
    fn adapter(&self) -> LoginItemAdapter {
        LoginItemAdapter::RecordingFake
    }
}

/// The SMAppService adapter. Not compiled into debug or test builds, so none of them can reach it.
#[cfg(not(any(debug_assertions, test)))]
mod sm_app_service {
    use objc2_service_management::{SMAppService, SMAppServiceStatus};

    use super::{LoginItemService, LoginItemStatus, SmErrorCode};

    pub(super) struct SmAppServiceLoginItem;

    impl LoginItemService for SmAppServiceLoginItem {
        fn status(&self) -> LoginItemStatus {
            // SAFETY: `mainAppService` and `status` take no arguments and are safe to call from
            // any thread (ServiceManagement marks neither main-thread-only).
            let raw = unsafe { SMAppService::mainAppService().status() };
            match raw {
                SMAppServiceStatus::NotRegistered => LoginItemStatus::NotRegistered,
                SMAppServiceStatus::Enabled => LoginItemStatus::Enabled,
                SMAppServiceStatus::RequiresApproval => LoginItemStatus::RequiresApproval,
                SMAppServiceStatus::NotFound => LoginItemStatus::NotFound,
                other => {
                    tracing::warn!(raw = other.0, "unknown SMAppService status; shown as off");
                    LoginItemStatus::NotFound
                }
            }
        }

        fn set_enabled(&self, enabled: bool) -> Result<(), SmErrorCode> {
            // SAFETY: as in `status`; both calls report failure through the returned NSError.
            let result = unsafe {
                let service = SMAppService::mainAppService();
                if enabled {
                    service.registerAndReturnError()
                } else {
                    service.unregisterAndReturnError()
                }
            };
            result.map_err(|err| SmErrorCode(err.code()))
        }

        fn open_login_items(&self) {
            // SAFETY: takes no arguments; opens System Settings, Login Items.
            unsafe { SMAppService::openSystemSettingsLoginItems() }
        }
    }
}

// Login launch detection. Codes from the SDK's AE.framework headers.

/// `kCoreEventClass = 'aevt'` (AppleEvents.h).
const CORE_EVENT_CLASS: u32 = u32::from_be_bytes(*b"aevt");
/// `kAEOpenApplication = 'oapp'` (AppleEvents.h).
const OPEN_APPLICATION: u32 = u32::from_be_bytes(*b"oapp");
/// `keyAEPropData = 'prdt'` (AERegistry.h).
const PROP_DATA: u32 = u32::from_be_bytes(*b"prdt");
/// `keyAELaunchedAsLogInItem = 'lgit'` (AERegistry.h): "If present in a kAEOpenApplication
/// event, application was launched as a login item".
const LAUNCHED_AS_LOGIN_ITEM: u32 = u32::from_be_bytes(*b"lgit");

/// The Apple event AppKit was handling when `setup` ran: its class, its ID, and the enum code of
/// its `keyAEPropData` parameter when it has one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LaunchAppleEvent {
    pub(crate) class: u32,
    pub(crate) id: u32,
    pub(crate) prop_data: Option<u32>,
}

/// A login launch is an open-application event whose `keyAEPropData` is
/// `keyAELaunchedAsLogInItem`. Any other event, or none, is an ordinary launch.
pub(crate) fn launch_origin(event: Option<LaunchAppleEvent>) -> LaunchOrigin {
    match event {
        Some(LaunchAppleEvent {
            class: CORE_EVENT_CLASS,
            id: OPEN_APPLICATION,
            prop_data: Some(LAUNCHED_AS_LOGIN_ITEM),
        }) => LaunchOrigin::LoginItem,
        _ => LaunchOrigin::Ordinary,
    }
}

/// Read the launch's Apple event and log whether the login item flag was found. Call it
/// synchronously in `setup`: `currentAppleEvent` is nil outside AppKit's handling of the event.
pub(crate) fn this_launch_origin() -> LaunchOrigin {
    let event = current_apple_event();
    let origin = launch_origin(event);
    match origin {
        LaunchOrigin::LoginItem => tracing::info!("{}", launch_origin_line(origin)),
        LaunchOrigin::Ordinary => {
            tracing::info!(apple_event = ?event, "{}", launch_origin_line(origin))
        }
    }
    origin
}

/// The log line that tells the owner whether a launch found the login item flag. app.log and
/// engine.log both carry it.
pub(crate) fn launch_origin_line(origin: LaunchOrigin) -> &'static str {
    match origin {
        LaunchOrigin::LoginItem => "login launch: login item flag found",
        LaunchOrigin::Ordinary => "login launch: no login item flag, an ordinary launch",
    }
}

#[cfg(target_os = "macos")]
fn current_apple_event() -> Option<LaunchAppleEvent> {
    use objc2_foundation::NSAppleEventManager;

    let event = NSAppleEventManager::sharedAppleEventManager().currentAppleEvent()?;
    Some(LaunchAppleEvent {
        class: event.eventClass(),
        id: event.eventID(),
        prop_data: event
            .paramDescriptorForKeyword(PROP_DATA)
            .map(|descriptor| descriptor.enumCodeValue()),
    })
}

#[cfg(not(target_os = "macos"))]
fn current_apple_event() -> Option<LaunchAppleEvent> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use soulsync_test_support::capture_tracing;

    fn item_with(fake: &Arc<RecordingLoginItem>) -> LoginItem {
        LoginItem::new(Arc::clone(fake) as Arc<dyn LoginItemService>)
    }

    #[test]
    fn enabling_from_not_registered_registers_and_reads_enabled() {
        for start in [LoginItemStatus::NotRegistered, LoginItemStatus::NotFound] {
            let fake = Arc::new(RecordingLoginItem::with_status(start));
            let item = item_with(&fake);
            assert_eq!(item.status(), start);
            assert_eq!(item.set_enabled(true), Ok(LoginItemStatus::Enabled));
            assert_eq!(
                fake.calls(),
                vec![
                    RecordedCall::Status(start),
                    RecordedCall::Register,
                    RecordedCall::Status(LoginItemStatus::Enabled),
                ]
            );
        }
    }

    #[test]
    fn disabling_from_enabled_unregisters_and_reads_not_registered() {
        let fake = Arc::new(RecordingLoginItem::with_status(LoginItemStatus::Enabled));
        let item = item_with(&fake);
        assert_eq!(item.set_enabled(false), Ok(LoginItemStatus::NotRegistered));
        assert_eq!(
            fake.calls(),
            vec![
                RecordedCall::Unregister,
                RecordedCall::Status(LoginItemStatus::NotRegistered),
            ]
        );
    }

    #[test]
    fn enabling_that_macos_holds_for_approval_reads_requires_approval() {
        let fake = Arc::new(RecordingLoginItem::new());
        fake.answer_requires_approval();
        let item = item_with(&fake);
        assert_eq!(
            item.set_enabled(true),
            Ok(LoginItemStatus::RequiresApproval)
        );
        item.open_login_items();
        assert_eq!(
            fake.calls(),
            vec![
                RecordedCall::Register,
                RecordedCall::Status(LoginItemStatus::RequiresApproval),
                RecordedCall::OpenLoginItems,
            ]
        );
    }

    #[test]
    fn refusals_that_name_a_state_are_that_state() {
        let cases = [
            (
                true,
                SmErrorCode::LAUNCH_DENIED_BY_USER,
                LoginItemStatus::RequiresApproval,
            ),
            (
                true,
                SmErrorCode::ALREADY_REGISTERED,
                LoginItemStatus::Enabled,
            ),
            (
                false,
                SmErrorCode::JOB_NOT_FOUND,
                LoginItemStatus::NotRegistered,
            ),
        ];
        for (enabled, code, expected) in cases {
            let fake = Arc::new(RecordingLoginItem::with_status(LoginItemStatus::NotFound));
            fake.refuse_with(code);
            assert_eq!(
                item_with(&fake).set_enabled(enabled),
                Ok(expected),
                "{code:?}"
            );
        }
    }

    #[test]
    fn a_refused_call_is_an_error_and_changes_nothing() {
        let invalid_signature = SmErrorCode(3);
        let fake = Arc::new(RecordingLoginItem::with_status(LoginItemStatus::NotFound));
        fake.refuse_with(invalid_signature);
        let item = item_with(&fake);
        let err = item.set_enabled(true).expect_err("register refused");
        assert_eq!(err, LoginItemError::Register(invalid_signature));
        assert!(err.to_string().contains("code signature"), "{err}");
        assert_eq!(item.status(), LoginItemStatus::NotFound);

        // Apple's "job not found" counts only for unregister, "already registered" only for
        // register.
        for (enabled, code, expected) in [
            (
                false,
                SmErrorCode(3),
                LoginItemError::Unregister(SmErrorCode(3)),
            ),
            (
                true,
                SmErrorCode::JOB_NOT_FOUND,
                LoginItemError::Register(SmErrorCode::JOB_NOT_FOUND),
            ),
            (
                false,
                SmErrorCode::ALREADY_REGISTERED,
                LoginItemError::Unregister(SmErrorCode::ALREADY_REGISTERED),
            ),
        ] {
            let fake = Arc::new(RecordingLoginItem::with_status(LoginItemStatus::Enabled));
            fake.refuse_with(code);
            assert_eq!(item_with(&fake).set_enabled(enabled), Err(expected));
        }
    }

    const CHILD_MARKER: &str = "SOULSYNC_LOGIN_ITEM_PICK_CHILD";

    /// Runs only inside the child process `debug_builds_pick_the_recording_fake...` starts.
    #[test]
    fn pick_in_child_process() {
        if std::env::var_os(CHILD_MARKER).is_none() {
            return;
        }
        let (item, lines) = capture_tracing(LoginItem::for_this_build);
        assert_eq!(item.adapter(), LoginItemAdapter::RecordingFake);
        assert!(
            lines
                .iter()
                .any(|line| line.contains("login item: debug build, using the recording fake")),
            "{lines:?}"
        );
    }

    #[test]
    fn debug_builds_pick_the_recording_fake_with_and_without_the_verify_root_limit() {
        // Without the variable, in this process.
        assert!(std::env::var_os(soulsync_core::root_limit::VERIFY_ROOT_LIMIT_ENV_VAR).is_none());
        let (item, lines) = capture_tracing(LoginItem::for_this_build);
        assert_eq!(item.adapter(), LoginItemAdapter::RecordingFake);
        assert!(
            lines
                .iter()
                .any(|line| line.contains("login item: debug build, using the recording fake")),
            "{lines:?}"
        );

        // With the variable, in a child process, so no parallel test reads it.
        let exe = std::env::current_exe().expect("test binary path");
        let output = std::process::Command::new(exe)
            .args([
                "--exact",
                "login_item::tests::pick_in_child_process",
                "--test-threads=1",
            ])
            .env(CHILD_MARKER, "1")
            .env(
                soulsync_core::root_limit::VERIFY_ROOT_LIMIT_ENV_VAR,
                std::env::temp_dir(),
            )
            .output()
            .expect("run the child test");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{stdout}");
        assert!(stdout.contains("1 passed"), "{stdout}");
    }

    fn event(class: &[u8; 4], id: &[u8; 4], prop_data: Option<&[u8; 4]>) -> LaunchAppleEvent {
        LaunchAppleEvent {
            class: u32::from_be_bytes(*class),
            id: u32::from_be_bytes(*id),
            prop_data: prop_data.map(|code| u32::from_be_bytes(*code)),
        }
    }

    #[test]
    fn an_open_application_event_marked_login_item_is_a_login_launch() {
        assert_eq!(
            launch_origin(Some(event(b"aevt", b"oapp", Some(b"lgit")))),
            LaunchOrigin::LoginItem
        );
    }

    #[test]
    fn every_other_launch_is_ordinary() {
        for other in [
            None,
            // The probe's `open` launch: `keyAEPropData=(none)`.
            Some(event(b"aevt", b"oapp", None)),
            Some(event(b"aevt", b"oapp", Some(b"xxxx"))),
            // A document or reopen event, even with the flag.
            Some(event(b"aevt", b"odoc", Some(b"lgit"))),
            Some(event(b"aevt", b"rapp", Some(b"lgit"))),
            Some(event(b"misc", b"oapp", Some(b"lgit"))),
        ] {
            assert_eq!(launch_origin(other), LaunchOrigin::Ordinary, "{other:?}");
        }
    }

    #[test]
    fn a_launch_says_whether_it_found_the_login_item_flag() {
        // A test process handles no Apple event: an ordinary launch, and the log says so.
        let (origin, lines) = capture_tracing(this_launch_origin);
        assert_eq!(origin, LaunchOrigin::Ordinary);
        assert!(
            lines
                .iter()
                .any(|line| line.contains("login launch: no login item flag")),
            "{lines:?}"
        );
    }
}
