//! The menu bar icon and its tray menu: Open SoulSync, Run now, Pause (Resume while paused), a
//! separator and Quit SoulSync.
//!
//! [`menu_state`] maps an [`EngineStatus`] to each item's label and enabled state. Each item has
//! one crate-private handler ([`open`], [`run_now`], [`pause_or_resume`], [`quit`]) that the menu
//! and `dev_drive` call alike. The handlers reach the app and the engine through [`MenuBarApp`] and
//! [`TrayEngine`], so tests run them on fakes without a real tray.
//!
//! A tray that fails to build is logged and SoulSync keeps running with its window: see [`start`].

use std::fmt;
use std::sync::{Arc, Weak};

use soulsync_sync::status::{
    EngineStatus, EngineStatusError, EngineStatusObserver, EngineStatusStore,
};
use tauri::image::Image;
use tauri::menu::{Menu, MenuEvent, MenuItem, PredefinedMenuItem};
use tauri::tray::TrayIconBuilder;
use tauri::{AppHandle, Wry};

use crate::engine_shell::{SyncEngineControlError, SyncEngineController};
use crate::single_instance::RunNowOutcome;
use crate::window_lifecycle::{self, OpenSource};

/// The tray icon's id in Tauri's tray registry.
const TRAY_ID: &str = "soulsync";
const TOOLTIP: &str = "SoulSync";

/// The engine log target, so the outcome of Run now and Pause lands in `engine.log` next to the
/// scheduler's own lines, as `soulsync run-now` does.
const ENGINE_LOG_TARGET: &str = "soulsync_desktop_lib::engine_shell";

/// A monochrome template image, black with alpha only, so macOS tints it for light and dark menu
/// bars: a ring around five waveform bars, the app icon's shape. It is the 44 px file of the
/// `tray-template.png` pair. Tauri hands the tray its pixels at one pixel per point, and the
/// tray-icon crate draws anything taller than the 22 pt menu bar at 22 pt, so 44 px stay sharp on
/// Retina displays.
const ICON: Image<'static> = tauri::include_image!("icons/tray-template@2x.png");

/// One item of the tray menu that does something.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TrayItem {
    Open,
    RunNow,
    PauseOrResume,
    Quit,
}

impl TrayItem {
    /// The items in menu order. A separator stands before [`TrayItem::Quit`].
    pub(crate) const IN_ORDER: [TrayItem; 4] = [
        TrayItem::Open,
        TrayItem::RunNow,
        TrayItem::PauseOrResume,
        TrayItem::Quit,
    ];

    fn id(self) -> &'static str {
        match self {
            TrayItem::Open => "open",
            TrayItem::RunNow => "run-now",
            TrayItem::PauseOrResume => "pause-or-resume",
            TrayItem::Quit => "quit",
        }
    }

    fn from_id(id: &str) -> Option<Self> {
        Self::IN_ORDER.into_iter().find(|item| item.id() == id)
    }
}

/// What one menu item shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ItemState {
    pub(crate) label: &'static str,
    pub(crate) enabled: bool,
}

/// Each item's label and enabled state for `status`, in menu order. Run now and Pause are
/// disabled while the built-in engine is off; Pause reads Resume while the engine is paused.
pub(crate) fn menu_state(status: &EngineStatus) -> [(TrayItem, ItemState); 4] {
    TrayItem::IN_ORDER.map(|item| (item, item_state(item, status)))
}

fn item_state(item: TrayItem, status: &EngineStatus) -> ItemState {
    let engine_on = status.built_in_engine();
    match item {
        TrayItem::Open => ItemState {
            label: "Open SoulSync",
            enabled: true,
        },
        TrayItem::RunNow => ItemState {
            label: "Run now",
            enabled: engine_on,
        },
        TrayItem::PauseOrResume => ItemState {
            label: if status.paused() { "Resume" } else { "Pause" },
            enabled: engine_on,
        },
        TrayItem::Quit => ItemState {
            label: "Quit SoulSync",
            enabled: true,
        },
    }
}

/// The app as the tray menu uses it.
pub(crate) trait MenuBarApp {
    /// Send open requested to the window lifecycle.
    fn open_main_window(&self);
    /// `AppHandle::exit`: the run loop then runs `AppQuitCoordinator`.
    fn exit(&self, code: i32);
}

impl MenuBarApp for AppHandle {
    fn open_main_window(&self) {
        window_lifecycle::open_requested(self, OpenSource::Tray);
    }

    fn exit(&self, code: i32) {
        AppHandle::exit(self, code);
    }
}

/// The sync engine as the tray menu uses it.
pub(crate) trait TrayEngine {
    fn run_now(&self) -> Result<RunNowOutcome, SyncEngineControlError>;
    fn set_paused(&self, paused: bool) -> Result<EngineStatus, SyncEngineControlError>;
    fn status(&self) -> Result<EngineStatus, EngineStatusError>;
}

impl TrayEngine for SyncEngineController {
    fn run_now(&self) -> Result<RunNowOutcome, SyncEngineControlError> {
        SyncEngineController::run_now(self)
    }

    fn set_paused(&self, paused: bool) -> Result<EngineStatus, SyncEngineControlError> {
        SyncEngineController::set_paused(self, paused)
    }

    fn status(&self) -> Result<EngineStatus, EngineStatusError> {
        self.status_store().snapshot()
    }
}

/// Open SoulSync: create or show the main window.
pub(crate) fn open(app: &impl MenuBarApp) {
    tracing::info!("tray: Open SoulSync");
    app.open_main_window();
}

/// Run now: ask the engine for a pipeline run and log the answer. A refusal or `Deferred`
/// changes nothing else.
pub(crate) fn run_now(engine: &impl TrayEngine) -> Result<RunNowOutcome, SyncEngineControlError> {
    let answer = engine.run_now();
    match &answer {
        Ok(RunNowOutcome::Started) => {
            tracing::info!(target: ENGINE_LOG_TARGET, "tray Run now: a pipeline run started");
        }
        Ok(RunNowOutcome::Paused) => tracing::info!(
            target: ENGINE_LOG_TARGET,
            "tray Run now: accepted; the engine is paused, so the run starts after Resume"
        ),
        Ok(RunNowOutcome::Deferred) => tracing::info!(
            target: ENGINE_LOG_TARGET,
            "tray Run now: accepted; the run starts once the engine has finished starting or slskd is logged in"
        ),
        Ok(RunNowOutcome::AlreadyRunning) => tracing::info!(
            target: ENGINE_LOG_TARGET,
            "tray Run now: a pipeline run is already in progress; no second run started"
        ),
        Ok(RunNowOutcome::EngineOff) => tracing::info!(
            target: ENGINE_LOG_TARGET,
            "tray Run now refused: the built-in engine is off"
        ),
        Err(err) => {
            tracing::warn!(target: ENGINE_LOG_TARGET, cause = %err, "tray Run now refused");
        }
    }
    answer
}

/// Pause or Resume: pause a running engine, resume a paused one. Returns the engine status after
/// the change.
pub(crate) fn pause_or_resume(
    engine: &impl TrayEngine,
) -> Result<EngineStatus, SyncEngineControlError> {
    let answer = engine
        .status()
        .map_err(SyncEngineControlError::Status)
        .and_then(|status| engine.set_paused(!status.paused()));
    match &answer {
        Ok(status) if status.paused() => {
            tracing::info!(target: ENGINE_LOG_TARGET, "tray Pause: the sync engine is paused");
        }
        Ok(_) => tracing::info!(target: ENGINE_LOG_TARGET, "tray Resume: the sync engine resumed"),
        Err(err) => tracing::warn!(
            target: ENGINE_LOG_TARGET,
            cause = %err,
            "tray Pause or Resume refused"
        ),
    }
    answer
}

/// Quit SoulSync: `exit(0)`, which the run loop turns into one run of `AppQuitCoordinator`.
pub(crate) fn quit(app: &impl MenuBarApp) {
    tracing::info!("tray: Quit SoulSync");
    app.exit(0);
}

/// A failed step of building the tray.
#[derive(Debug)]
pub(crate) enum TrayError {
    /// Building a menu item or the menu, or changing an item's label or enabled state.
    Menu(tauri::Error),
    /// The template image could not be set on the tray icon.
    IconImage(tauri::Error),
    /// Tauri could not add the icon to the menu bar.
    Build(tauri::Error),
    /// Reading the engine status for the menu, or subscribing to its changes.
    EngineStatus(EngineStatusError),
}

impl fmt::Display for TrayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Menu(source) => write!(f, "cannot build the tray menu: {source}"),
            Self::IconImage(source) => write!(f, "cannot set the tray icon image: {source}"),
            Self::Build(source) => write!(f, "cannot add the tray icon: {source}"),
            Self::EngineStatus(source) => {
                write!(
                    f,
                    "cannot read the engine status for the tray menu: {source}"
                )
            }
        }
    }
}

impl std::error::Error for TrayError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Menu(source) | Self::IconImage(source) | Self::Build(source) => Some(source),
            Self::EngineStatus(source) => Some(source),
        }
    }
}

/// Build the tray, then open the window whatever the tray's outcome: a tray failure is logged and
/// never stops a launch.
pub(crate) fn start(
    build_tray: impl FnOnce() -> Result<(), TrayError>,
    open_window: impl FnOnce(),
) {
    match build_tray() {
        Ok(()) => tracing::info!("tray icon added to the menu bar"),
        Err(err) => tracing::error!(
            cause = %err,
            "tray icon unavailable; SoulSync runs with its window only"
        ),
    }
    open_window();
}

/// The two items whose label or enabled state follows the engine status.
#[derive(Clone)]
struct EngineItems {
    run_now: MenuItem<Wry>,
    pause_or_resume: MenuItem<Wry>,
}

impl EngineItems {
    fn apply(&self, status: &EngineStatus) -> Result<(), TrayError> {
        for (item, state) in menu_state(status) {
            let menu_item = match item {
                TrayItem::RunNow => &self.run_now,
                TrayItem::PauseOrResume => &self.pause_or_resume,
                TrayItem::Open | TrayItem::Quit => continue,
            };
            menu_item.set_text(state.label).map_err(TrayError::Menu)?;
            menu_item
                .set_enabled(state.enabled)
                .map_err(TrayError::Menu)?;
        }
        Ok(())
    }
}

/// Keeps the two engine items in step with the engine status. Each change posts one update to the
/// main thread, which reads the latest status, so updates that arrive out of order still end on
/// the current one.
struct TrayStatusObserver {
    app: AppHandle,
    items: EngineItems,
    store: Weak<EngineStatusStore>,
}

impl EngineStatusObserver for TrayStatusObserver {
    fn changed(&self, status: EngineStatus) {
        let items = self.items.clone();
        let store = self.store.clone();
        let posted = self.app.run_on_main_thread(move || {
            let latest = match store.upgrade().map(|store| store.snapshot()) {
                Some(Ok(latest)) => latest,
                Some(Err(_)) | None => status,
            };
            if let Err(err) = items.apply(&latest) {
                tracing::warn!(cause = %err, "tray menu update failed");
            }
        });
        if let Err(err) = posted {
            tracing::warn!(cause = %err, "tray menu update not posted to the main thread");
        }
    }
}

/// Add the tray icon with its menu to the menu bar. Runs on the main thread, in `setup`.
pub(crate) fn build(app: &AppHandle, engine: Arc<SyncEngineController>) -> Result<(), TrayError> {
    let store = Arc::clone(engine.status_store());
    let status = store.snapshot().map_err(TrayError::EngineStatus)?;
    let state = menu_state(&status);
    let menu_item = |index: usize| {
        let (item, ItemState { label, enabled }) = state[index];
        MenuItem::with_id(app, item.id(), label, enabled, None::<&str>).map_err(TrayError::Menu)
    };
    let open_item = menu_item(0)?;
    let items = EngineItems {
        run_now: menu_item(1)?,
        pause_or_resume: menu_item(2)?,
    };
    let quit_item = menu_item(3)?;
    let separator = PredefinedMenuItem::separator(app).map_err(TrayError::Menu)?;
    let menu = Menu::with_items(
        app,
        &[
            &open_item,
            &items.run_now,
            &items.pause_or_resume,
            &separator,
            &quit_item,
        ],
    )
    .map_err(TrayError::Menu)?;

    let tray = TrayIconBuilder::with_id(TRAY_ID)
        .tooltip(TOOLTIP)
        .menu(&menu)
        .show_menu_on_left_click(true)
        .on_menu_event(move |app, event| on_menu_event(app, &engine, &event))
        .build(app)
        .map_err(TrayError::Build)?;
    // `TrayIconBuilder::icon_templated` drops an image it cannot convert without a word;
    // `set_icon_templated` reports it.
    if let Err(err) = tray.set_icon_templated(Some(ICON)) {
        app.remove_tray_by_id(TRAY_ID);
        return Err(TrayError::IconImage(err));
    }

    store
        .add_observer(Arc::new(TrayStatusObserver {
            app: app.clone(),
            items: items.clone(),
            store: Arc::downgrade(&store),
        }))
        .map_err(TrayError::EngineStatus)?;
    // A change between the first snapshot and the subscription reached no observer.
    let latest = store.snapshot().map_err(TrayError::EngineStatus)?;
    items.apply(&latest)
}

/// Run the clicked item's handler. Open and Quit run here on the main thread; Run now and Pause
/// run on a blocking task, so the menu never waits on the engine.
fn on_menu_event(app: &AppHandle, engine: &Arc<SyncEngineController>, event: &MenuEvent) {
    let Some(item) = TrayItem::from_id(event.id().as_ref()) else {
        return;
    };
    match item {
        TrayItem::Open | TrayItem::Quit => handle_item(item, app, engine.as_ref()),
        TrayItem::RunNow | TrayItem::PauseOrResume => {
            let app = app.clone();
            let engine = Arc::clone(engine);
            tauri::async_runtime::spawn_blocking(move || {
                handle_item(item, &app, engine.as_ref());
            });
        }
    }
}

/// The handler of each item.
fn handle_item(item: TrayItem, app: &impl MenuBarApp, engine: &impl TrayEngine) {
    match item {
        TrayItem::Open => open(app),
        TrayItem::RunNow => {
            let _ = run_now(engine);
        }
        TrayItem::PauseOrResume => {
            let _ = pause_or_resume(engine);
        }
        TrayItem::Quit => quit(app),
    }
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU16, NonZeroU32};
    use std::sync::Mutex;

    use soulsync_sync::status::{EngineError, EngineRunStatus, SlskdHelperState};
    use soulsync_test_support::capture_tracing;

    use super::*;
    use crate::shutdown::QuitTrigger;
    use crate::window_lifecycle::{exit_decision, ExitDecision, ExitSignal};

    fn item(label: &'static str, enabled: bool) -> ItemState {
        ItemState { label, enabled }
    }

    fn logged_in() -> EngineStatus {
        EngineStatus::from_slskd(SlskdHelperState::LoggedIn {
            listen_port: NonZeroU16::new(50300).expect("non-zero port"),
        })
    }

    #[test]
    fn menu_state_with_the_engine_off_disables_run_now_and_pause() {
        assert_eq!(
            menu_state(&EngineStatus::disabled()),
            [
                (TrayItem::Open, item("Open SoulSync", true)),
                (TrayItem::RunNow, item("Run now", false)),
                (TrayItem::PauseOrResume, item("Pause", false)),
                (TrayItem::Quit, item("Quit SoulSync", true)),
            ]
        );
    }

    #[test]
    fn menu_state_with_the_engine_on_enables_every_item_and_offers_pause() {
        let running_a_run = logged_in()
            .with_current_run(Some(
                EngineRunStatus::new("searching").with_run(7, "2026-12-12T09:00:00Z"),
            ))
            .expect("a run on an enabled engine");
        let restarting = EngineStatus::from_slskd(SlskdHelperState::Restarting {
            attempt: NonZeroU32::new(1).expect("non-zero attempt"),
            reason: None::<EngineError>,
        });
        for status in [
            logged_in(),
            running_a_run,
            EngineStatus::from_slskd(SlskdHelperState::Starting),
            restarting,
        ] {
            assert_eq!(
                menu_state(&status),
                [
                    (TrayItem::Open, item("Open SoulSync", true)),
                    (TrayItem::RunNow, item("Run now", true)),
                    (TrayItem::PauseOrResume, item("Pause", true)),
                    (TrayItem::Quit, item("Quit SoulSync", true)),
                ],
                "{status:?}"
            );
        }
    }

    #[test]
    fn menu_state_while_paused_offers_resume() {
        let paused = logged_in()
            .with_paused(true)
            .expect("pause an enabled engine");
        assert_eq!(
            menu_state(&paused),
            [
                (TrayItem::Open, item("Open SoulSync", true)),
                (TrayItem::RunNow, item("Run now", true)),
                (TrayItem::PauseOrResume, item("Resume", true)),
                (TrayItem::Quit, item("Quit SoulSync", true)),
            ]
        );
    }

    #[test]
    fn every_item_id_names_its_item_and_unknown_ids_name_none() {
        for item in TrayItem::IN_ORDER {
            assert_eq!(TrayItem::from_id(item.id()), Some(item));
        }
        assert_eq!(TrayItem::from_id("Quit"), None);
        assert_eq!(TrayItem::from_id(""), None);
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum AppCall {
        OpenMainWindow,
        Exit(ExitDecision),
    }

    /// Records what the tray asked of the app. `exit` turns its code into the run loop's exit
    /// signal, as `AppHandle::exit` does.
    #[derive(Default)]
    struct FakeApp {
        calls: Mutex<Vec<AppCall>>,
    }

    impl FakeApp {
        fn calls(&self) -> Vec<AppCall> {
            self.calls.lock().expect("calls").clone()
        }
    }

    impl MenuBarApp for FakeApp {
        fn open_main_window(&self) {
            self.calls
                .lock()
                .expect("calls")
                .push(AppCall::OpenMainWindow);
        }

        fn exit(&self, code: i32) {
            let decision = exit_decision(ExitSignal::ExitRequested { code: Some(code) });
            self.calls
                .lock()
                .expect("calls")
                .push(AppCall::Exit(decision));
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum EngineCall {
        RunNow,
        SetPaused(bool),
    }

    /// A controller that answers with `outcome`, or refuses every call with `EngineNotRunning`
    /// when `refuse` is set.
    struct FakeEngine {
        status: EngineStatus,
        outcome: RunNowOutcome,
        refuse: bool,
        calls: Mutex<Vec<EngineCall>>,
    }

    impl FakeEngine {
        fn new(status: EngineStatus, outcome: RunNowOutcome) -> Self {
            Self {
                status,
                outcome,
                refuse: false,
                calls: Mutex::new(Vec::new()),
            }
        }

        fn refusing(status: EngineStatus) -> Self {
            Self {
                refuse: true,
                ..Self::new(status, RunNowOutcome::Started)
            }
        }

        fn calls(&self) -> Vec<EngineCall> {
            self.calls.lock().expect("calls").clone()
        }
    }

    impl TrayEngine for FakeEngine {
        fn run_now(&self) -> Result<RunNowOutcome, SyncEngineControlError> {
            self.calls.lock().expect("calls").push(EngineCall::RunNow);
            if self.refuse {
                return Err(SyncEngineControlError::EngineNotRunning);
            }
            Ok(self.outcome)
        }

        fn set_paused(&self, paused: bool) -> Result<EngineStatus, SyncEngineControlError> {
            self.calls
                .lock()
                .expect("calls")
                .push(EngineCall::SetPaused(paused));
            if self.refuse {
                return Err(SyncEngineControlError::EngineNotRunning);
            }
            Ok(self.status.clone().with_paused(paused)?)
        }

        fn status(&self) -> Result<EngineStatus, EngineStatusError> {
            Ok(self.status.clone())
        }
    }

    #[test]
    fn open_sends_open_requested_and_leaves_the_engine_alone() {
        let app = FakeApp::default();
        let engine = FakeEngine::new(logged_in(), RunNowOutcome::Started);

        handle_item(TrayItem::Open, &app, &engine);

        assert_eq!(app.calls(), [AppCall::OpenMainWindow]);
        assert_eq!(engine.calls(), []);
    }

    #[test]
    fn run_now_asks_the_engine_once_and_logs_its_answer() {
        for (outcome, logged) in [
            (RunNowOutcome::Started, "a pipeline run started"),
            (RunNowOutcome::Deferred, "accepted; the run starts once"),
            (
                RunNowOutcome::Paused,
                "accepted; the engine is paused, so the run starts after Resume",
            ),
            (RunNowOutcome::AlreadyRunning, "already in progress"),
            (
                RunNowOutcome::EngineOff,
                "refused: the built-in engine is off",
            ),
        ] {
            let app = FakeApp::default();
            let engine = FakeEngine::new(logged_in(), outcome);

            let ((), lines) = capture_tracing(|| handle_item(TrayItem::RunNow, &app, &engine));

            assert_eq!(engine.calls(), [EngineCall::RunNow], "{outcome:?}");
            assert_eq!(app.calls(), [], "{outcome:?}");
            assert!(
                lines.iter().any(|line| line.contains(logged)),
                "{outcome:?}: {lines:?}"
            );
        }
    }

    #[test]
    fn a_refused_run_now_is_logged_and_changes_nothing_else() {
        let app = FakeApp::default();
        let engine = FakeEngine::refusing(logged_in());

        let (answer, lines) = capture_tracing(|| run_now(&engine));

        assert!(matches!(
            answer,
            Err(SyncEngineControlError::EngineNotRunning)
        ));
        assert_eq!(engine.calls(), [EngineCall::RunNow]);
        assert_eq!(app.calls(), []);
        assert!(
            lines
                .iter()
                .any(|line| line.contains("tray Run now refused") && line.contains("WARN")),
            "{lines:?}"
        );
    }

    #[test]
    fn pause_or_resume_pauses_a_running_engine_and_resumes_a_paused_one() {
        let running = FakeEngine::new(logged_in(), RunNowOutcome::Started);
        let paused = FakeEngine::new(
            logged_in().with_paused(true).expect("pause"),
            RunNowOutcome::Started,
        );
        let app = FakeApp::default();

        handle_item(TrayItem::PauseOrResume, &app, &running);
        handle_item(TrayItem::PauseOrResume, &app, &paused);

        assert_eq!(running.calls(), [EngineCall::SetPaused(true)]);
        assert_eq!(paused.calls(), [EngineCall::SetPaused(false)]);
        assert_eq!(app.calls(), []);
    }

    #[test]
    fn a_refused_pause_is_logged_and_changes_nothing_else() {
        let app = FakeApp::default();
        let engine = FakeEngine::refusing(EngineStatus::disabled());

        let ((), lines) = capture_tracing(|| handle_item(TrayItem::PauseOrResume, &app, &engine));

        assert_eq!(engine.calls(), [EngineCall::SetPaused(true)]);
        assert_eq!(app.calls(), []);
        assert!(
            lines
                .iter()
                .any(|line| line.contains("tray Pause or Resume refused")),
            "{lines:?}"
        );
    }

    #[test]
    fn quit_reaches_the_quit_coordinator_once_through_exit_zero() {
        let app = FakeApp::default();
        let engine = FakeEngine::new(logged_in(), RunNowOutcome::Started);

        handle_item(TrayItem::Quit, &app, &engine);

        assert_eq!(
            app.calls(),
            [AppCall::Exit(ExitDecision::Quit(
                QuitTrigger::ExitRequested
            ))]
        );
        assert_eq!(engine.calls(), []);
    }

    #[test]
    fn a_failing_tray_build_is_logged_and_the_window_still_opens() {
        let app = FakeApp::default();

        let ((), lines) = capture_tracing(|| {
            start(
                || Err(TrayError::Build(tauri::Error::FailedToReceiveMessage)),
                || app.open_main_window(),
            );
        });

        assert_eq!(app.calls(), [AppCall::OpenMainWindow]);
        assert!(
            lines.iter().any(|line| line.contains("ERROR")
                && line.contains("tray icon unavailable")
                && line.contains("cannot add the tray icon")),
            "{lines:?}"
        );
    }

    #[test]
    fn a_built_tray_opens_the_window_too() {
        let app = FakeApp::default();

        let ((), lines) = capture_tracing(|| start(|| Ok(()), || app.open_main_window()));

        assert_eq!(app.calls(), [AppCall::OpenMainWindow]);
        assert!(
            lines.iter().any(|line| line.contains("tray icon added")),
            "{lines:?}"
        );
    }
}
