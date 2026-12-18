//! The main window's lifecycle. Closing the window destroys it, which frees WebKit's memory, and
//! SoulSync keeps running. While the page reports that music plays, closing hides the window
//! instead, and the next report of anything else destroys the hidden window. An open request
//! (Dock icon, second launch, tray menu) shows a hidden window, or recreates a destroyed one on
//! the last route the page reported.
//!
//! A close in macOS native full screen, or during the animation into it, first takes the window
//! out of full screen and closes it once the exit finished: a window closed or hidden in full
//! screen leaves a black Space behind. When the exit does not finish in time, the lifecycle drops
//! the close and the window stays open. A window that is created or shown again and is smaller
//! than the `minWidth` and `minHeight` of its `tauri.conf.json` entry grows to that size and moves
//! to the centre of its screen.
//!
//! [`WindowLifecycle`] is a pure state machine with no Tauri types. The adapter below it turns
//! Tauri window and run events into [`WindowEvent`]s and carries out the [`WindowAction`]s on the
//! main thread. No other code creates, hides or destroys the main window.

use std::fmt;
use std::sync::{Mutex, PoisonError};

use serde::{Deserialize, Serialize};
use tauri::{AppHandle, Manager, WebviewUrl, WebviewWindow, WebviewWindowBuilder};

use soulsync_core::settings::SettingsStore;

use crate::cli::{parse_launch_args, LaunchMode};
use crate::shutdown::QuitTrigger;

/// The window label `tauri.conf.json` and `capabilities/default.json` name.
pub(crate) const MAIN_WINDOW_LABEL: &str = "main";

/// The route a window opens on when the page has reported none, or reported one the router does
/// not know.
const FALLBACK_ROUTE: &str = "/listen";

/// The router's sections and how many path segments each takes after its name. It mirrors the
/// `<Routes>` table in `webapp/src/App.tsx`, and a test fails when the two differ.
const ROUTER_SECTIONS: &[(&str, &[usize])] = &[
    ("listen", &[0, 1]),
    ("sources", &[0, 1]),
    ("search", &[1]),
    ("downloads", &[0]),
    ("activity", &[0]),
    ("settings", &[0]),
    ("glossary", &[0]),
];

/// The route a recreated window opens on: a path the router knows, such as
/// `/listen/3370512bd26f0be2`. Built only by [`RestoreRoute::from_report`], so every value is safe
/// to join to the app's base URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RestoreRoute(String);

impl RestoreRoute {
    /// Read a route the page reported. A route the router does not know restores `/listen`.
    pub(crate) fn from_report(reported: &str) -> Self {
        if is_router_route(reported) {
            Self(reported.to_string())
        } else {
            Self::fallback()
        }
    }

    fn fallback() -> Self {
        Self(FALLBACK_ROUTE.to_string())
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

fn is_router_route(route: &str) -> bool {
    let Some(path) = route.strip_prefix('/') else {
        return false;
    };
    let mut segments = path.split('/');
    let Some(section) = segments.next() else {
        return false;
    };
    let params: Vec<&str> = segments.collect();
    if !params.iter().all(|segment| is_path_segment(segment)) {
        return false;
    }
    ROUTER_SECTIONS
        .iter()
        .any(|(name, counts)| *name == section && counts.contains(&params.len()))
}

/// One non-empty path segment of RFC 3986 `pchar`s, as `encodeURIComponent` leaves an id, and
/// never `.` or `..`.
fn is_path_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment != "."
        && segment != ".."
        && segment
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-._~%!$&'()*+,;=:@".contains(c))
}

/// What the page's player is doing, as the page reports it. The IPC boundary refuses any other
/// value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum PlaybackStateReport {
    /// A track plays, or the player moves between two tracks of the Up Next queue.
    Playing,
    Paused,
    Stopped,
    /// The Up Next queue finished and the player stopped.
    Ended,
}

/// What asked for the window to open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OpenSource {
    /// The app's own launch.
    Launch,
    /// A Dock icon click with no window open.
    Dock,
    /// A second launch on the same data folder.
    SecondLaunch,
    /// Open SoulSync in the tray menu.
    Tray,
}

/// What happened to the main window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WindowEvent {
    CloseRequested,
    OpenRequested(OpenSource),
    RouteReported(RestoreRoute),
    PlaybackStateReported(PlaybackStateReport),
    /// The `ui.hide_dock_icon_when_closed` setting is now this value. The launch sends it once,
    /// and the Settings checkbox sends it on each change.
    HideDockIconSettingChanged(bool),
    WindowCreated,
    /// The window is gone, or a create failed and it never came.
    WindowDestroyed,
    /// The window started its animation into macOS native full screen. On macOS this is
    /// `NSWindowWillEnterFullScreenNotification`.
    FullScreenEntering,
    /// The window entered macOS native full screen.
    FullScreenEntered,
    /// The window's exit from native full screen finished. On macOS this is
    /// `NSWindowDidExitFullScreenNotification`, not the start of the exit.
    FullScreenExited,
    /// The exit that [`WindowAction::ExitFullScreen`] with this `attempt` asked for did not
    /// finish in time, or could not start.
    FullScreenExitFailed {
        attempt: u64,
    },
}

/// What the adapter does to the main window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WindowAction {
    Create {
        route: RestoreRoute,
    },
    ShowAndFocus,
    Hide,
    Destroy,
    SetDockVisibility(DockVisibility),
    /// Leave native full screen, and report [`WindowEvent::FullScreenExitFailed`] with this
    /// `attempt` if the exit does not finish.
    ExitFullScreen {
        attempt: u64,
    },
    /// Log that the lifecycle dropped a close because the window did not leave full screen.
    WarnCloseDropped,
}

/// Whether the app has a Dock icon. On macOS this is the activation policy: regular, or
/// accessory, which keeps the menu bar item and drops the Dock icon.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DockVisibility {
    Visible,
    Hidden,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WindowState {
    Closed,
    /// A create is in flight.
    Creating,
    Open,
    /// Closed while music played. The page keeps running and playing.
    Hidden,
    /// A destroy is in flight. `reopen` records an open request that arrived meanwhile.
    Destroying {
        reopen: bool,
    },
    /// Closed while in native full screen. A window closed or hidden in full screen leaves its
    /// full screen Space behind, black, so the close waits until the exit from full screen
    /// finished. The window stays on screen meanwhile.
    LeavingFullScreen {
        attempt: u64,
    },
}

/// The main window's state, the route a recreated window opens on and the page's latest
/// playback state report.
#[derive(Debug)]
pub(crate) struct WindowLifecycle {
    state: WindowState,
    last_route: RestoreRoute,
    /// `Stopped` whenever no page is there, so a new window counts as not playing until its page
    /// reports.
    playback: PlaybackStateReport,
    /// The `ui.hide_dock_icon_when_closed` setting. False until the launch reads it.
    hide_dock_icon_when_closed: bool,
    /// The Dock visibility the machine last asked for. A new app has its Dock icon.
    dock: DockVisibility,
    /// The window is in native full screen, on its way in, or on its way out.
    full_screen: bool,
    /// The number of the last [`WindowAction::ExitFullScreen`], so the lifecycle drops a failure
    /// report from an earlier exit.
    exit_attempts: u64,
}

impl WindowLifecycle {
    /// No window, restoring `/listen`, with the Dock icon and the setting off.
    pub(crate) fn new() -> Self {
        Self {
            state: WindowState::Closed,
            last_route: RestoreRoute::fallback(),
            playback: PlaybackStateReport::Stopped,
            hide_dock_icon_when_closed: false,
            dock: DockVisibility::Visible,
            full_screen: false,
            exit_attempts: 0,
        }
    }

    /// Apply one event and return what the adapter must do. The Dock icon follows the window:
    /// it comes back before a window is built or shown and goes after the window is gone or
    /// hidden, so the actions list the Dock change first or last accordingly.
    pub(crate) fn handle(&mut self, event: WindowEvent) -> Vec<WindowAction> {
        if let WindowEvent::HideDockIconSettingChanged(hide) = event {
            self.hide_dock_icon_when_closed = hide;
        }
        let mut actions = self.transition(event);
        let wanted = self.wanted_dock();
        if wanted != self.dock {
            self.dock = wanted;
            let change = WindowAction::SetDockVisibility(wanted);
            match wanted {
                DockVisibility::Visible => actions.insert(0, change),
                DockVisibility::Hidden => actions.push(change),
            }
        }
        actions
    }

    /// The Dock icon the window's state asks for. A window that is going away keeps the icon as
    /// it is, so a close that destroys the window hides the icon when the window is gone, and
    /// destroying an already hidden window never flashes it. An open request that waits for the
    /// destroy asks for the icon at once.
    fn wanted_dock(&self) -> DockVisibility {
        use WindowState::{Closed, Creating, Destroying, Hidden, LeavingFullScreen, Open};
        match self.state {
            Creating | Open | LeavingFullScreen { .. } | Destroying { reopen: true } => {
                DockVisibility::Visible
            }
            Closed | Hidden if self.hide_dock_icon_when_closed => DockVisibility::Hidden,
            Closed | Hidden => DockVisibility::Visible,
            Destroying { reopen: false } => self.dock,
        }
    }

    fn transition(&mut self, event: WindowEvent) -> Vec<WindowAction> {
        use WindowState::{Closed, Creating, Destroying, Hidden, LeavingFullScreen, Open};
        match (self.state, event) {
            (_, WindowEvent::HideDockIconSettingChanged(_)) => Vec::new(),
            (_, WindowEvent::FullScreenEntering | WindowEvent::FullScreenEntered) => {
                self.full_screen = true;
                Vec::new()
            }
            (LeavingFullScreen { .. }, WindowEvent::FullScreenExited) => {
                self.full_screen = false;
                self.close_now()
            }
            (_, WindowEvent::FullScreenExited) => {
                self.full_screen = false;
                Vec::new()
            }
            (
                LeavingFullScreen { attempt },
                WindowEvent::FullScreenExitFailed { attempt: failed },
            ) if attempt == failed => {
                self.state = Open;
                vec![WindowAction::WarnCloseDropped]
            }
            (_, WindowEvent::FullScreenExitFailed { .. }) => Vec::new(),
            // The user wants the window after all: it stays open, out of full screen.
            (LeavingFullScreen { .. }, WindowEvent::OpenRequested(_)) => {
                self.state = Open;
                vec![WindowAction::ShowAndFocus]
            }
            (LeavingFullScreen { .. }, WindowEvent::CloseRequested) => Vec::new(),
            (Open, WindowEvent::CloseRequested) if self.full_screen => {
                self.exit_attempts += 1;
                self.state = LeavingFullScreen {
                    attempt: self.exit_attempts,
                };
                vec![WindowAction::ExitFullScreen {
                    attempt: self.exit_attempts,
                }]
            }
            (_, WindowEvent::RouteReported(route)) => {
                self.last_route = route;
                Vec::new()
            }
            (Closed, WindowEvent::OpenRequested(_)) => self.create(),
            (Creating, WindowEvent::OpenRequested(_)) => Vec::new(),
            (Open, WindowEvent::OpenRequested(_)) => vec![WindowAction::ShowAndFocus],
            (Hidden, WindowEvent::OpenRequested(_)) => {
                self.state = Open;
                vec![WindowAction::ShowAndFocus]
            }
            (Destroying { .. }, WindowEvent::OpenRequested(_)) => {
                self.state = Destroying { reopen: true };
                Vec::new()
            }
            (Open, WindowEvent::CloseRequested) => self.close_now(),
            (Closed | Creating | Hidden | Destroying { .. }, WindowEvent::CloseRequested) => {
                Vec::new()
            }
            (
                Creating | Open | Hidden | LeavingFullScreen { .. },
                WindowEvent::PlaybackStateReported(report),
            ) => {
                self.playback = report;
                if self.state == Hidden && report != PlaybackStateReport::Playing {
                    self.destroy()
                } else {
                    Vec::new()
                }
            }
            // No page that counts is there: a report from a page on its way out is dropped.
            (Closed | Destroying { .. }, WindowEvent::PlaybackStateReported(_)) => Vec::new(),
            (Creating | Open, WindowEvent::WindowCreated) => {
                self.state = Open;
                Vec::new()
            }
            (
                Closed | Hidden | Destroying { .. } | LeavingFullScreen { .. },
                WindowEvent::WindowCreated,
            ) => Vec::new(),
            (Destroying { reopen: true }, WindowEvent::WindowDestroyed) => {
                self.playback = PlaybackStateReport::Stopped;
                self.full_screen = false;
                self.create()
            }
            (_, WindowEvent::WindowDestroyed) => {
                self.playback = PlaybackStateReport::Stopped;
                self.full_screen = false;
                self.state = Closed;
                Vec::new()
            }
        }
    }

    /// Close a window that is not in full screen: hide it while music plays, destroy it
    /// otherwise.
    fn close_now(&mut self) -> Vec<WindowAction> {
        if self.playback == PlaybackStateReport::Playing {
            self.state = WindowState::Hidden;
            vec![WindowAction::Hide]
        } else {
            self.destroy()
        }
    }

    fn destroy(&mut self) -> Vec<WindowAction> {
        self.state = WindowState::Destroying { reopen: false };
        vec![WindowAction::Destroy]
    }

    /// What the lifecycle holds, for `dev_drive`'s status. A window that is being created or
    /// destroyed reads closed: it is not there for the user yet, or any more.
    #[cfg(all(debug_assertions, target_os = "macos"))]
    pub(crate) fn snapshot(&self) -> WindowSnapshot {
        let window = match self.state {
            WindowState::Open | WindowState::LeavingFullScreen { .. } => WindowPresence::Open,
            WindowState::Hidden => WindowPresence::Hidden,
            WindowState::Closed | WindowState::Creating | WindowState::Destroying { .. } => {
                WindowPresence::Closed
            }
        };
        WindowSnapshot {
            window,
            last_route: self.last_route.as_str().to_string(),
            playback: self.playback,
            dock: self.dock,
        }
    }

    fn create(&mut self) -> Vec<WindowAction> {
        self.state = WindowState::Creating;
        vec![WindowAction::Create {
            route: self.last_route.clone(),
        }]
    }
}

/// One window call that keeps the window at its minimum size.
#[derive(Debug, Clone, Copy, PartialEq)]
enum MinSizeStep {
    /// Set the content size to `(width, height)` in points.
    Resize(f64, f64),
    /// Centre the window on its screen.
    Centre,
}

/// The window calls that grow a window of `size` to at least `min` in each direction, or none
/// when it already is. Sizes are `(width, height)` in points.
fn min_size_steps(size: (f64, f64), min: (f64, f64)) -> Vec<MinSizeStep> {
    if size.0 >= min.0 && size.1 >= min.1 {
        return Vec::new();
    }
    vec![
        MinSizeStep::Resize(size.0.max(min.0), size.1.max(min.1)),
        MinSizeStep::Centre,
    ]
}

/// Whether the user has a window: shown, hidden while music plays, or none.
#[cfg(all(debug_assertions, target_os = "macos"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum WindowPresence {
    Open,
    Hidden,
    Closed,
}

/// What `dev_drive`'s status reads from the window lifecycle.
#[cfg(all(debug_assertions, target_os = "macos"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WindowSnapshot {
    pub(crate) window: WindowPresence,
    pub(crate) last_route: String,
    pub(crate) playback: PlaybackStateReport,
    pub(crate) dock: DockVisibility,
}

/// The two Tauri run events that can end the app.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExitSignal {
    /// `RunEvent::ExitRequested`. Tauri sends `code: None` only when the last window is
    /// destroyed. `app.exit(0)` from tray Quit and `dev_drive`'s `quit` sends `Some(0)`, then
    /// `Exit`; `AppHandle::restart` sends `Some(i32::MAX)`.
    ExitRequested { code: Option<i32> },
    /// `RunEvent::Exit`. Cmd+Q arrives as this event only. `kill -TERM` sends no run event.
    Exit,
}

/// What the run loop does with an [`ExitSignal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExitDecision {
    /// The last window was destroyed: prevent the exit, SoulSync keeps running.
    KeepRunning,
    /// A quit: run `AppQuitCoordinator`, which runs once however many signals arrive.
    Quit(QuitTrigger),
}

pub(crate) fn exit_decision(signal: ExitSignal) -> ExitDecision {
    match signal {
        ExitSignal::ExitRequested { code: None } => ExitDecision::KeepRunning,
        ExitSignal::ExitRequested { code: Some(_) } => {
            ExitDecision::Quit(QuitTrigger::ExitRequested)
        }
        ExitSignal::Exit => ExitDecision::Quit(QuitTrigger::NormalExit),
    }
}

/// What the app's startup reads to plan its window: the launch arguments, and whether macOS
/// launched the app as its login item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StartupInput {
    pub(crate) launch_mode: LaunchMode,
    pub(crate) origin: LaunchOrigin,
}

/// Who started this launch. `setup` reads it from the launch's Apple event
/// (`login_item::this_launch_origin`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LaunchOrigin {
    /// The user, Finder, `open`, or anything that is not the login item.
    Ordinary,
    /// macOS, opening SoulSync at login because "Open at login" is on.
    LoginItem,
}

/// What a launch does with the main window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LaunchWindow {
    /// Open the window on the restore route.
    Open,
    /// Leave the lifecycle closed: the tray is the only way in until an open request.
    Closed,
}

/// The startup's plan for the main window. Every other part of startup, the single-instance
/// guard, the app database, the engine, the scheduler and the tray, runs for every plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StartupPlan {
    pub(crate) window: LaunchWindow,
}

pub(crate) fn startup_plan(input: StartupInput) -> StartupPlan {
    let window = match (input.launch_mode, input.origin) {
        (LaunchMode::Window, LaunchOrigin::Ordinary) => LaunchWindow::Open,
        (LaunchMode::Background, _) | (_, LaunchOrigin::LoginItem) => LaunchWindow::Closed,
    };
    StartupPlan { window }
}

/// Carry out the launch's window plan: `open_window` runs only for [`LaunchWindow::Open`]. Then
/// `apply_dock_setting` hands the Dock icon setting to the lifecycle. It runs second, so a launch
/// with a window never hides the icon for the moment before the window is created.
pub(crate) fn start_window(
    window: LaunchWindow,
    open_window: impl FnOnce(),
    apply_dock_setting: impl FnOnce(),
) {
    match window {
        LaunchWindow::Open => open_window(),
        LaunchWindow::Closed => tracing::info!("background launch: no window"),
    }
    apply_dock_setting();
}

/// The saved `ui.hide_dock_icon_when_closed` setting for the launch. A setting that cannot be
/// read keeps the Dock icon and never stops the launch.
pub(crate) fn startup_dock_setting(settings: &SettingsStore) -> bool {
    settings.hide_dock_icon_when_closed().unwrap_or_else(|err| {
        tracing::warn!(
            cause = %err,
            "cannot read ui.hide_dock_icon_when_closed; the Dock icon stays"
        );
        false
    })
}

/// What a second launch on the same data folder does with the running app's window. A launch
/// the running app cannot read, such as the `import` command's guard request, opens the window
/// as every second launch did before `--background`.
pub(crate) fn second_launch_window(args: &[String]) -> LaunchWindow {
    match parse_launch_args(args) {
        Ok(launch_mode) => {
            startup_plan(StartupInput {
                launch_mode,
                origin: LaunchOrigin::Ordinary,
            })
            .window
        }
        Err(_) => LaunchWindow::Open,
    }
}

// The adapter: Tauri events in, window calls out.

/// A failed Tauri call on the main window.
#[derive(Debug)]
pub(crate) enum WindowLifecycleError {
    /// `tauri.conf.json` has no window entry labelled `main`.
    MissingConfig,
    /// The window is not there although the lifecycle has it open.
    MissingWindow,
    Build(tauri::Error),
    Unminimize(tauri::Error),
    Show(tauri::Error),
    Focus(tauri::Error),
    Hide(tauri::Error),
    Destroy(tauri::Error),
    FullScreen(tauri::Error),
    Resize(tauri::Error),
    /// The activation policy call failed, so the Dock icon did not change.
    ActivationPolicy(tauri::Error),
    MainThreadDispatch(tauri::Error),
}

impl fmt::Display for WindowLifecycleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingConfig => write!(
                f,
                "tauri.conf.json has no window labelled {MAIN_WINDOW_LABEL:?}"
            ),
            Self::MissingWindow => f.write_str("the main window is not there"),
            Self::Build(source) => write!(f, "cannot build the main window: {source}"),
            Self::Unminimize(source) => write!(f, "cannot unminimize the main window: {source}"),
            Self::Show(source) => write!(f, "cannot show the main window: {source}"),
            Self::Focus(source) => write!(f, "cannot focus the main window: {source}"),
            Self::Hide(source) => write!(f, "cannot hide the main window: {source}"),
            Self::Destroy(source) => write!(f, "cannot destroy the main window: {source}"),
            Self::FullScreen(source) => {
                write!(
                    f,
                    "cannot take the main window out of full screen: {source}"
                )
            }
            Self::Resize(source) => write!(f, "cannot resize the main window: {source}"),
            Self::ActivationPolicy(source) => {
                write!(f, "cannot change the Dock icon: {source}")
            }
            Self::MainThreadDispatch(source) => {
                write!(f, "cannot reach the main thread: {source}")
            }
        }
    }
}

impl std::error::Error for WindowLifecycleError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::MissingConfig | Self::MissingWindow => None,
            Self::Build(source)
            | Self::Unminimize(source)
            | Self::Show(source)
            | Self::Focus(source)
            | Self::Hide(source)
            | Self::Destroy(source)
            | Self::FullScreen(source)
            | Self::Resize(source)
            | Self::ActivationPolicy(source)
            | Self::MainThreadDispatch(source) => Some(source),
        }
    }
}

/// The app's one [`WindowLifecycle`], managed as Tauri state.
pub(crate) struct MainWindow {
    lifecycle: Mutex<WindowLifecycle>,
    /// The current window's full screen observers, dropped with the window.
    #[cfg(target_os = "macos")]
    full_screen_observers: Mutex<Option<macos::FullScreenObservers>>,
}

impl MainWindow {
    pub(crate) fn new() -> Self {
        Self {
            lifecycle: Mutex::new(WindowLifecycle::new()),
            #[cfg(target_os = "macos")]
            full_screen_observers: Mutex::new(None),
        }
    }
}

/// How long a close waits for the window to leave full screen before it gives up. macOS's exit
/// animation takes about a second.
const FULL_SCREEN_EXIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Ask for the main window: create it if it is closed, show and focus it if it is open.
pub(crate) fn open_requested(app: &AppHandle, source: OpenSource) {
    tracing::info!(?source, "main window open requested");
    let actions = send(app, WindowEvent::OpenRequested(source));
    post_actions(app, actions);
}

/// The lifecycle's state for `dev_drive`'s status, or `None` before the app manages it.
#[cfg(all(debug_assertions, target_os = "macos"))]
pub(crate) fn snapshot(app: &AppHandle) -> Option<WindowSnapshot> {
    let main_window = app.try_state::<MainWindow>()?;
    let lifecycle = main_window
        .lifecycle
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    Some(lifecycle.snapshot())
}

/// Keep the route the page reported, for the next window.
pub(crate) fn report_route(app: &AppHandle, reported: &str) {
    let route = RestoreRoute::from_report(reported);
    tracing::debug!(route = route.as_str(), "main window route reported");
    send(app, WindowEvent::RouteReported(route));
}

/// Keep the page's playback state report. Any report but `playing` destroys a hidden window.
pub(crate) fn report_playback_state(app: &AppHandle, report: PlaybackStateReport) {
    tracing::debug!(?report, "playback state reported");
    let actions = send(app, WindowEvent::PlaybackStateReported(report));
    if actions.contains(&WindowAction::Destroy) {
        tracing::info!(
            ?report,
            "music stopped in the hidden main window; destroying it, SoulSync keeps running"
        );
    }
    post_actions(app, actions);
}

/// Hand the `ui.hide_dock_icon_when_closed` setting to the lifecycle, which changes the Dock icon
/// at once when the window is closed.
pub(crate) fn hide_dock_icon_setting_changed(app: &AppHandle, hide: bool) {
    tracing::debug!(hide, "Dock icon setting changed");
    let actions = send(app, WindowEvent::HideDockIconSettingChanged(hide));
    post_actions(app, actions);
}

/// Feed one event to the lifecycle. The lock is held for the state change only, never across a
/// window call.
fn send(app: &AppHandle, event: WindowEvent) -> Vec<WindowAction> {
    let Some(main_window) = app.try_state::<MainWindow>() else {
        tracing::warn!("main window lifecycle is not managed; {event:?} ignored");
        return Vec::new();
    };
    let mut lifecycle = main_window
        .lifecycle
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    lifecycle.handle(event)
}

/// Run the actions on a later turn of the main thread's event loop, never inside the Tauri
/// callback that produced them: a window built inside a `Destroyed` handler would meet the old
/// window's label still registered.
fn post_actions(app: &AppHandle, actions: Vec<WindowAction>) {
    if actions.is_empty() {
        return;
    }
    let handle = app.clone();
    tauri::async_runtime::spawn(async move {
        let main_thread_handle = handle.clone();
        if let Err(err) = handle.run_on_main_thread(move || {
            for action in actions {
                run_action(&main_thread_handle, action);
            }
        }) {
            log_failure(&WindowLifecycleError::MainThreadDispatch(err));
        }
    });
}

fn run_action(app: &AppHandle, action: WindowAction) {
    let result = match action {
        WindowAction::Create { route } => create_window(app, &route),
        WindowAction::ShowAndFocus => show_and_focus(app),
        WindowAction::Hide => hide(app),
        WindowAction::Destroy => destroy(app),
        WindowAction::SetDockVisibility(visibility) => set_dock_visibility(app, visibility),
        WindowAction::ExitFullScreen { attempt } => exit_full_screen(app, attempt),
        WindowAction::WarnCloseDropped => {
            tracing::warn!(
                "the main window did not leave full screen; the lifecycle dropped the close"
            );
            Ok(())
        }
    };
    if let Err(err) = result {
        log_failure(&err);
    }
}

fn log_failure(err: &WindowLifecycleError) {
    tracing::warn!(cause = %err, "main window action failed");
}

/// Build the main window from its `tauri.conf.json` entry (`"create": false`) on `route`.
fn create_window(app: &AppHandle, route: &RestoreRoute) -> Result<(), WindowLifecycleError> {
    let built = build_window(app, route);
    let window = match built {
        Ok(window) => window,
        Err(err) => {
            // The window never came: the next open request tries again.
            send(app, WindowEvent::WindowDestroyed);
            return Err(err);
        }
    };
    tracing::info!(route = route.as_str(), "main window created");
    send(app, WindowEvent::WindowCreated);
    let handle = app.clone();
    window.on_window_event(move |event| on_window_event(&handle, event));
    #[cfg(target_os = "macos")]
    observe_full_screen(app, &window);
    if let Err(err) = keep_min_size(app, &window) {
        log_failure(&err);
    }
    #[cfg(all(debug_assertions, target_os = "macos"))]
    crate::dev_drive::keep_page_running(&window);
    Ok(())
}

fn build_window(
    app: &AppHandle,
    route: &RestoreRoute,
) -> Result<WebviewWindow, WindowLifecycleError> {
    let mut config = app
        .config()
        .app
        .windows
        .iter()
        .find(|window| window.label == MAIN_WINDOW_LABEL)
        .cloned()
        .ok_or(WindowLifecycleError::MissingConfig)?;
    // Tauri joins the path to `devUrl` in debug builds and to `tauri://localhost/` in release
    // builds, and serves `index.html` for it; the router reads the path on start.
    config.url = WebviewUrl::App(route.as_str().trim_start_matches('/').into());
    config.create = true;
    WebviewWindowBuilder::from_config(app, &config)
        .and_then(WebviewWindowBuilder::build)
        .map_err(WindowLifecycleError::Build)
}

fn main_window(app: &AppHandle) -> Result<WebviewWindow, WindowLifecycleError> {
    app.get_webview_window(MAIN_WINDOW_LABEL)
        .ok_or(WindowLifecycleError::MissingWindow)
}

fn show_and_focus(app: &AppHandle) -> Result<(), WindowLifecycleError> {
    let window = main_window(app)?;
    window
        .unminimize()
        .map_err(WindowLifecycleError::Unminimize)?;
    window.show().map_err(WindowLifecycleError::Show)?;
    keep_min_size(app, &window)?;
    window.set_focus().map_err(WindowLifecycleError::Focus)
}

/// Grow the window to the `minWidth` and `minHeight` of its `tauri.conf.json` entry when it is
/// smaller, and centre it so the grown window stays on screen. A window shown again after it left
/// full screen must never come back tiny.
fn keep_min_size(app: &AppHandle, window: &WebviewWindow) -> Result<(), WindowLifecycleError> {
    let Some(config) = app
        .config()
        .app
        .windows
        .iter()
        .find(|window| window.label == MAIN_WINDOW_LABEL)
    else {
        return Err(WindowLifecycleError::MissingConfig);
    };
    let min = (
        config.min_width.unwrap_or(0.0),
        config.min_height.unwrap_or(0.0),
    );
    let size = logical_inner_size(window).map_err(WindowLifecycleError::Resize)?;
    for step in min_size_steps((size.width, size.height), min) {
        match step {
            MinSizeStep::Resize(width, height) => {
                tracing::info!(
                    from_width = size.width,
                    from_height = size.height,
                    width,
                    height,
                    "main window below its minimum size; growing and centring it"
                );
                window
                    .set_size(tauri::LogicalSize::new(width, height))
                    .map_err(WindowLifecycleError::Resize)?;
            }
            MinSizeStep::Centre => window.center().map_err(WindowLifecycleError::Resize)?,
        }
    }
    Ok(())
}

/// The window's content size in points.
pub(crate) fn logical_inner_size(window: &WebviewWindow) -> tauri::Result<tauri::LogicalSize<f64>> {
    let scale = window.scale_factor()?;
    Ok(window.inner_size()?.to_logical(scale))
}

/// Ask the window to leave full screen. The close goes on when macOS reports the exit finished,
/// as [`WindowEvent::FullScreenExited`]. During the animation into full screen, tao keeps the
/// request and leaves full screen once the window has entered it. If the exit cannot start, or
/// has not finished after [`FULL_SCREEN_EXIT_TIMEOUT`], the lifecycle drops the close.
fn exit_full_screen(app: &AppHandle, attempt: u64) -> Result<(), WindowLifecycleError> {
    tracing::info!("main window closed in full screen; leaving full screen first");
    let started = main_window(app).and_then(|window| {
        window
            .set_fullscreen(false)
            .map_err(WindowLifecycleError::FullScreen)
    });
    if started.is_err() {
        full_screen_exit_failed(app, attempt);
        return started;
    }
    let handle = app.clone();
    tauri::async_runtime::spawn(async move {
        tokio::time::sleep(FULL_SCREEN_EXIT_TIMEOUT).await;
        full_screen_exit_failed(&handle, attempt);
    });
    Ok(())
}

/// Tell the lifecycle that exit `attempt` failed. The lifecycle ignores the report when that exit
/// finished.
fn full_screen_exit_failed(app: &AppHandle, attempt: u64) {
    let actions = send(app, WindowEvent::FullScreenExitFailed { attempt });
    post_actions(app, actions);
}

/// Hand a full screen change macOS reported to the lifecycle.
fn full_screen_changed(app: &AppHandle, event: WindowEvent) {
    tracing::debug!(?event, "main window full screen changed");
    let actions = send(app, event);
    post_actions(app, actions);
}

/// Watch the window's full screen notifications. The lifecycle counts the window in full screen
/// from the start of the animation into it until the exit finished. Tauri's `is_fullscreen()`
/// turns false as soon as an exit starts, so the lifecycle listens for the notification that the
/// exit finished. It needs no notification for the start of an exit: the window still counts as
/// in full screen until the exit finished.
#[cfg(target_os = "macos")]
fn observe_full_screen(app: &AppHandle, window: &WebviewWindow) {
    let Ok(ns_window) = window.ns_window() else {
        tracing::warn!("main window has no NSWindow; full screen is not watched");
        return;
    };
    let observers = macos::FullScreenObservers::new(app, ns_window);
    if let Some(main_window) = app.try_state::<MainWindow>() {
        *main_window
            .full_screen_observers
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(observers);
    }
}

#[cfg(target_os = "macos")]
mod macos {
    use std::ffi::c_void;
    use std::ptr::NonNull;

    use block2::RcBlock;
    use objc2::rc::Retained;
    use objc2::runtime::{AnyObject, NSObjectProtocol, ProtocolObject};
    use objc2_app_kit::{
        NSWindowDidEnterFullScreenNotification, NSWindowDidExitFullScreenNotification,
        NSWindowWillEnterFullScreenNotification,
    };
    use objc2_foundation::{NSNotification, NSNotificationCenter, NSNotificationName};
    use tauri::AppHandle;

    use super::{full_screen_changed, WindowEvent};

    /// The observer tokens of one window's full screen notifications, removed on drop.
    pub(super) struct FullScreenObservers {
        center: Retained<NSNotificationCenter>,
        tokens: Vec<Retained<ProtocolObject<dyn NSObjectProtocol>>>,
    }

    // SAFETY: the tokens are opaque observer objects that this struct only ever passes back to
    // `NSNotificationCenter::removeObserver`, and Apple documents `NSNotificationCenter` as
    // thread-safe for adding and removing observers. Nothing else messages the tokens.
    unsafe impl Send for FullScreenObservers {}
    // SAFETY: see `Send`; no method reads the tokens through a shared reference.
    unsafe impl Sync for FullScreenObservers {}

    impl Drop for FullScreenObservers {
        fn drop(&mut self) {
            for token in self.tokens.drain(..) {
                // SAFETY: `token` is an observer this center returned from
                // `addObserverForName:object:queue:usingBlock:`.
                unsafe { self.center.removeObserver(token.as_ref()) };
            }
        }
    }

    impl FullScreenObservers {
        /// Observe `ns_window`, the `NSWindow` pointer Tauri hands out, which is alive here.
        pub(super) fn new(app: &AppHandle, ns_window: *mut c_void) -> Self {
            let center = NSNotificationCenter::defaultCenter();
            // SAFETY: `ns_window` is the live `NSWindow` of the window just built. The center
            // uses it only to match the posting object and does not keep it.
            let window: &AnyObject = unsafe { &*ns_window.cast::<AnyObject>() };
            // SAFETY: both are immutable `NSString` constants exported by AppKit.
            let (entering, entered, exited) = unsafe {
                (
                    NSWindowWillEnterFullScreenNotification,
                    NSWindowDidEnterFullScreenNotification,
                    NSWindowDidExitFullScreenNotification,
                )
            };
            let tokens = vec![
                observe(
                    &center,
                    entering,
                    window,
                    app,
                    WindowEvent::FullScreenEntering,
                ),
                observe(
                    &center,
                    entered,
                    window,
                    app,
                    WindowEvent::FullScreenEntered,
                ),
                observe(&center, exited, window, app, WindowEvent::FullScreenExited),
            ];
            Self { center, tokens }
        }
    }

    fn observe(
        center: &NSNotificationCenter,
        name: &NSNotificationName,
        window: &AnyObject,
        app: &AppHandle,
        event: WindowEvent,
    ) -> Retained<ProtocolObject<dyn NSObjectProtocol>> {
        let app = app.clone();
        let block = RcBlock::new(move |_note: NonNull<NSNotification>| {
            full_screen_changed(&app, event.clone());
        });
        // SAFETY: `name` is an `NSNotificationName` constant and `window` a live `NSWindow`. A
        // nil queue runs the block on the posting thread, AppKit's main thread. The block only
        // locks the lifecycle and queues actions for a later turn of the main thread.
        unsafe {
            center.addObserverForName_object_queue_usingBlock(
                Some(name),
                Some(window),
                None,
                &block,
            )
        }
    }
}

fn hide(app: &AppHandle) -> Result<(), WindowLifecycleError> {
    main_window(app)?.hide().map_err(WindowLifecycleError::Hide)
}

fn destroy(app: &AppHandle) -> Result<(), WindowLifecycleError> {
    main_window(app)?
        .destroy()
        .map_err(WindowLifecycleError::Destroy)
}

/// The regular activation policy shows the Dock icon, the accessory one drops it. The tray icon
/// stays under both. Other platforms have no Dock.
fn set_dock_visibility(
    app: &AppHandle,
    visibility: DockVisibility,
) -> Result<(), WindowLifecycleError> {
    tracing::info!(?visibility, "Dock icon");
    #[cfg(target_os = "macos")]
    {
        let policy = match visibility {
            DockVisibility::Visible => tauri::ActivationPolicy::Regular,
            DockVisibility::Hidden => tauri::ActivationPolicy::Accessory,
        };
        app.set_activation_policy(policy)
            .map_err(WindowLifecycleError::ActivationPolicy)
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = app;
        Ok(())
    }
}

fn on_window_event(app: &AppHandle, event: &tauri::WindowEvent) {
    match event {
        tauri::WindowEvent::CloseRequested { api, .. } => {
            let actions = send(app, WindowEvent::CloseRequested);
            // A close that is not prevented is the destroy: Tauri destroys the window itself.
            if actions != [WindowAction::Destroy] {
                if actions == [WindowAction::Hide] {
                    tracing::info!("main window closed while music plays; hiding it");
                }
                api.prevent_close();
                post_actions(app, actions);
            } else {
                tracing::info!("main window closed; destroying it, SoulSync keeps running");
            }
        }
        tauri::WindowEvent::Destroyed => {
            tracing::info!("main window destroyed");
            #[cfg(target_os = "macos")]
            if let Some(main_window) = app.try_state::<MainWindow>() {
                main_window
                    .full_screen_observers
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take();
            }
            let actions = send(app, WindowEvent::WindowDestroyed);
            post_actions(app, actions);
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use soulsync_core::app_db::AppDb;
    use soulsync_core::settings::{SettingKey, SettingWrite};
    use soulsync_test_support::capture_tracing;

    fn route(reported: &str) -> RestoreRoute {
        RestoreRoute::from_report(reported)
    }

    fn create_on(reported: &str) -> Vec<WindowAction> {
        vec![WindowAction::Create {
            route: route(reported),
        }]
    }

    /// A lifecycle whose launch window is open.
    fn open_window() -> WindowLifecycle {
        let mut lifecycle = WindowLifecycle::new();
        lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Launch));
        lifecycle.handle(WindowEvent::WindowCreated);
        lifecycle
    }

    /// A lifecycle whose window was opened and then closed.
    fn closed_window() -> WindowLifecycle {
        let mut lifecycle = open_window();
        lifecycle.handle(WindowEvent::CloseRequested);
        lifecycle.handle(WindowEvent::WindowDestroyed);
        lifecycle
    }

    #[test]
    fn launch_creates_the_window_on_listen() {
        let mut lifecycle = WindowLifecycle::new();
        assert_eq!(
            lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Launch)),
            create_on("/listen")
        );
    }

    #[test]
    fn close_while_open_destroys() {
        let mut lifecycle = open_window();
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            vec![WindowAction::Destroy]
        );
    }

    #[test]
    fn open_while_closed_creates_on_the_last_route() {
        let mut lifecycle = open_window();
        lifecycle.handle(WindowEvent::RouteReported(route(
            "/listen/3370512bd26f0be2",
        )));
        lifecycle.handle(WindowEvent::CloseRequested);
        lifecycle.handle(WindowEvent::WindowDestroyed);

        for source in [OpenSource::Dock, OpenSource::SecondLaunch, OpenSource::Tray] {
            assert_eq!(
                lifecycle.handle(WindowEvent::OpenRequested(source)),
                create_on("/listen/3370512bd26f0be2")
            );
            lifecycle.handle(WindowEvent::WindowCreated);
            lifecycle.handle(WindowEvent::CloseRequested);
            lifecycle.handle(WindowEvent::WindowDestroyed);
        }
    }

    #[test]
    fn open_while_open_shows_and_focuses() {
        let mut lifecycle = open_window();
        for source in [OpenSource::Dock, OpenSource::SecondLaunch, OpenSource::Tray] {
            assert_eq!(
                lifecycle.handle(WindowEvent::OpenRequested(source)),
                vec![WindowAction::ShowAndFocus]
            );
        }
    }

    #[test]
    fn repeated_opens_during_a_create_make_one_window() {
        let mut lifecycle = closed_window();
        let mut creates = lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock));
        creates.extend(lifecycle.handle(WindowEvent::OpenRequested(OpenSource::SecondLaunch)));
        creates.extend(lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock)));
        assert_eq!(creates, create_on("/listen"));

        lifecycle.handle(WindowEvent::WindowCreated);
        assert_eq!(
            lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock)),
            vec![WindowAction::ShowAndFocus]
        );
    }

    #[test]
    fn close_while_closed_does_nothing() {
        let mut lifecycle = closed_window();
        assert_eq!(lifecycle.handle(WindowEvent::CloseRequested), Vec::new());
        assert_eq!(
            WindowLifecycle::new().handle(WindowEvent::CloseRequested),
            Vec::new()
        );
    }

    #[test]
    fn a_second_close_during_a_destroy_does_nothing() {
        let mut lifecycle = open_window();
        lifecycle.handle(WindowEvent::CloseRequested);
        assert_eq!(lifecycle.handle(WindowEvent::CloseRequested), Vec::new());
    }

    #[test]
    fn an_open_during_a_destroy_recreates_once_the_window_is_gone() {
        let mut lifecycle = open_window();
        lifecycle.handle(WindowEvent::RouteReported(route("/downloads")));
        lifecycle.handle(WindowEvent::CloseRequested);
        assert_eq!(
            lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock)),
            Vec::new()
        );
        assert_eq!(
            lifecycle.handle(WindowEvent::WindowDestroyed),
            create_on("/downloads")
        );
    }

    #[test]
    fn a_failed_create_lets_the_next_open_try_again() {
        let mut lifecycle = WindowLifecycle::new();
        lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Launch));
        lifecycle.handle(WindowEvent::WindowDestroyed);
        assert_eq!(
            lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock)),
            create_on("/listen")
        );
    }

    #[test]
    fn the_route_report_updates_the_restore_route() {
        let mut lifecycle = open_window();
        lifecycle.handle(WindowEvent::RouteReported(route("/sources/12")));
        lifecycle.handle(WindowEvent::RouteReported(route("/settings")));
        lifecycle.handle(WindowEvent::CloseRequested);
        lifecycle.handle(WindowEvent::WindowDestroyed);
        assert_eq!(
            lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock)),
            create_on("/settings")
        );
    }

    #[test]
    fn an_unknown_route_restores_listen() {
        for reported in [
            "",
            "/",
            "listen",
            "/nowhere",
            "/settings/extra",
            "/search",
            "/listen/a/b",
            "/listen/",
            "/listen/..",
            "/listen/abc?x=1",
            "/listen/abc#top",
            "//evil.example/listen",
            "https://evil.example/listen",
        ] {
            assert_eq!(route(reported).as_str(), "/listen", "reported {reported:?}");
        }
    }

    #[test]
    fn every_router_route_restores_itself() {
        for reported in [
            "/listen",
            "/listen/3370512bd26f0be2",
            "/listen/Folder%20One%2Fset",
            "/sources",
            "/sources/12",
            "/search/song-7",
            "/downloads",
            "/activity",
            "/settings",
            "/glossary",
        ] {
            assert_eq!(route(reported).as_str(), reported);
        }
    }

    /// The page routes of the `<Routes>` table in `webapp/src/App.tsx`, each `:param` filled in.
    /// The two redirects to `/listen`, `/` and `*`, are left out.
    fn app_tsx_routes() -> Vec<String> {
        route_paths(include_str!("../../src/App.tsx"))
    }

    /// The `path` of every `<Route>` element in `app_tsx`, each `:param` filled in, minus the
    /// redirects `/` and `*`.
    fn route_paths(app_tsx: &str) -> Vec<String> {
        app_tsx
            .split("<Route")
            .skip(1)
            .filter(|element| element.starts_with(char::is_whitespace))
            .filter_map(|element| {
                let (start, _) = element
                    .match_indices("path=\"")
                    .find(|(at, _)| element[..*at].ends_with(char::is_whitespace))?;
                let rest = &element[start + "path=\"".len()..];
                let path = &rest[..rest.find('"')?];
                (path != "/" && path != "*").then(|| {
                    path.split('/')
                        .map(|segment| {
                            if segment.starts_with(':') {
                                "p1"
                            } else {
                                segment
                            }
                        })
                        .collect::<Vec<_>>()
                        .join("/")
                })
            })
            .collect()
    }

    #[test]
    fn the_app_tsx_route_list_reads_a_route_written_over_several_lines() {
        let app_tsx = r#"
          <Routes>
            <Route path="/" element={<Navigate to="/listen" replace />} />
            <Route path="/listen" element={<ListenPage />} />
            <Route
              element={<StatsPage />}
              path="/stats/:range"
            />
            <Route path="*" element={<Navigate to="/listen" replace />} />
          </Routes>
        "#;
        assert_eq!(route_paths(app_tsx), ["/listen", "/stats/p1"]);
    }

    #[test]
    fn the_restore_routes_are_the_routes_of_app_tsx() {
        let routes = app_tsx_routes();
        for reported in &routes {
            assert_eq!(
                route(reported).as_str(),
                reported,
                "App.tsx route {reported}"
            );
        }
        let mut in_app: Vec<(String, usize)> = routes
            .iter()
            .map(|route| {
                let mut segments = route.trim_start_matches('/').split('/');
                let section = segments.next().unwrap_or_default().to_string();
                (section, segments.count())
            })
            .collect();
        let mut restorable: Vec<(String, usize)> = ROUTER_SECTIONS
            .iter()
            .flat_map(|(section, params)| {
                params
                    .iter()
                    .map(move |count| (section.to_string(), *count))
            })
            .collect();
        in_app.sort();
        restorable.sort();
        assert_eq!(restorable, in_app);
    }

    /// An open window whose page reported `report`.
    fn open_window_reporting(report: PlaybackStateReport) -> WindowLifecycle {
        let mut lifecycle = open_window();
        lifecycle.handle(WindowEvent::PlaybackStateReported(report));
        lifecycle
    }

    /// A window hidden by a close while music played.
    fn hidden_window() -> WindowLifecycle {
        let mut lifecycle = open_window_reporting(PlaybackStateReport::Playing);
        lifecycle.handle(WindowEvent::CloseRequested);
        lifecycle
    }

    const NOT_PLAYING: [PlaybackStateReport; 3] = [
        PlaybackStateReport::Paused,
        PlaybackStateReport::Stopped,
        PlaybackStateReport::Ended,
    ];

    #[test]
    fn close_while_playing_hides() {
        let mut lifecycle = open_window_reporting(PlaybackStateReport::Playing);
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            vec![WindowAction::Hide]
        );
    }

    #[test]
    fn close_while_paused_stopped_or_ended_destroys() {
        for report in NOT_PLAYING {
            let mut lifecycle = open_window_reporting(report);
            assert_eq!(
                lifecycle.handle(WindowEvent::CloseRequested),
                vec![WindowAction::Destroy],
                "after {report:?}"
            );
        }
    }

    #[test]
    fn close_uses_the_latest_report() {
        let mut lifecycle = open_window_reporting(PlaybackStateReport::Playing);
        lifecycle.handle(WindowEvent::PlaybackStateReported(
            PlaybackStateReport::Paused,
        ));
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            vec![WindowAction::Destroy]
        );

        let mut lifecycle = open_window_reporting(PlaybackStateReport::Stopped);
        lifecycle.handle(WindowEvent::PlaybackStateReported(
            PlaybackStateReport::Playing,
        ));
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            vec![WindowAction::Hide]
        );
    }

    #[test]
    fn any_report_but_playing_while_hidden_destroys() {
        for report in NOT_PLAYING {
            let mut lifecycle = hidden_window();
            assert_eq!(
                lifecycle.handle(WindowEvent::PlaybackStateReported(report)),
                vec![WindowAction::Destroy],
                "after {report:?}"
            );
            assert_eq!(
                lifecycle.handle(WindowEvent::WindowDestroyed),
                Vec::new(),
                "after {report:?}"
            );
            assert_eq!(
                lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock)),
                create_on("/listen"),
                "after {report:?}"
            );
        }
    }

    #[test]
    fn playing_while_hidden_keeps_the_window_hidden() {
        let mut lifecycle = hidden_window();
        assert_eq!(
            lifecycle.handle(WindowEvent::PlaybackStateReported(
                PlaybackStateReport::Playing
            )),
            Vec::new()
        );
        assert_eq!(lifecycle.handle(WindowEvent::CloseRequested), Vec::new());
        assert_eq!(
            lifecycle.handle(WindowEvent::PlaybackStateReported(
                PlaybackStateReport::Ended
            )),
            vec![WindowAction::Destroy]
        );
    }

    #[test]
    fn open_while_hidden_shows_and_focuses() {
        for source in [OpenSource::Dock, OpenSource::SecondLaunch, OpenSource::Tray] {
            let mut lifecycle = hidden_window();
            assert_eq!(
                lifecycle.handle(WindowEvent::OpenRequested(source)),
                vec![WindowAction::ShowAndFocus]
            );
            // The shown window is open again: a pause leaves it alone, and a close destroys it.
            assert_eq!(
                lifecycle.handle(WindowEvent::PlaybackStateReported(
                    PlaybackStateReport::Paused
                )),
                Vec::new()
            );
            assert_eq!(
                lifecycle.handle(WindowEvent::CloseRequested),
                vec![WindowAction::Destroy]
            );
        }
    }

    #[test]
    fn a_report_while_open_changes_nothing_on_screen() {
        for report in [PlaybackStateReport::Playing]
            .into_iter()
            .chain(NOT_PLAYING)
        {
            let mut lifecycle = open_window();
            assert_eq!(
                lifecycle.handle(WindowEvent::PlaybackStateReported(report)),
                Vec::new(),
                "{report:?}"
            );
        }
    }

    #[test]
    fn a_destroyed_window_forgets_the_playback_state() {
        // The hidden window's page dies without a report, so the window is destroyed under it.
        let mut lifecycle = hidden_window();
        lifecycle.handle(WindowEvent::WindowDestroyed);
        lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock));
        lifecycle.handle(WindowEvent::WindowCreated);
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            vec![WindowAction::Destroy]
        );

        // An open window destroyed while its page reported playing.
        let mut lifecycle = open_window_reporting(PlaybackStateReport::Playing);
        lifecycle.handle(WindowEvent::WindowDestroyed);
        lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock));
        lifecycle.handle(WindowEvent::WindowCreated);
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            vec![WindowAction::Destroy]
        );
    }

    #[test]
    fn a_report_from_a_page_that_is_gone_is_dropped() {
        // A report that arrives after the window was destroyed belongs to the old page.
        let mut lifecycle = closed_window();
        lifecycle.handle(WindowEvent::PlaybackStateReported(
            PlaybackStateReport::Playing,
        ));
        lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock));
        lifecycle.handle(WindowEvent::WindowCreated);
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            vec![WindowAction::Destroy]
        );
    }

    #[test]
    fn the_report_command_reads_the_four_states() {
        for (raw, report) in [
            ("playing", PlaybackStateReport::Playing),
            ("paused", PlaybackStateReport::Paused),
            ("stopped", PlaybackStateReport::Stopped),
            ("ended", PlaybackStateReport::Ended),
        ] {
            let parsed: PlaybackStateReport =
                serde_json::from_value(serde_json::json!(raw)).expect(raw);
            assert_eq!(parsed, report);
        }
    }

    #[test]
    fn the_report_command_refuses_an_unknown_state() {
        for raw in [
            serde_json::json!("loading"),
            serde_json::json!("idle"),
            serde_json::json!("Playing"),
            serde_json::json!(""),
            serde_json::json!(1),
            serde_json::json!(null),
        ] {
            assert!(
                serde_json::from_value::<PlaybackStateReport>(raw.clone()).is_err(),
                "{raw} was accepted"
            );
        }
    }

    // The Dock icon.

    const SHOW_DOCK: WindowAction = WindowAction::SetDockVisibility(DockVisibility::Visible);
    const HIDE_DOCK: WindowAction = WindowAction::SetDockVisibility(DockVisibility::Hidden);

    fn setting(hide: bool) -> WindowEvent {
        WindowEvent::HideDockIconSettingChanged(hide)
    }

    /// An open window with the setting `hide`, as a launch with the window leaves it.
    fn open_window_with_setting(hide: bool) -> WindowLifecycle {
        let mut lifecycle = open_window();
        assert_eq!(lifecycle.handle(setting(hide)), Vec::new());
        lifecycle
    }

    /// A closed window whose Dock icon is hidden or shown as the setting says.
    fn closed_window_with_setting(hide: bool) -> WindowLifecycle {
        let mut lifecycle = open_window_with_setting(hide);
        lifecycle.handle(WindowEvent::CloseRequested);
        lifecycle.handle(WindowEvent::WindowDestroyed);
        lifecycle
    }

    #[test]
    fn closing_the_window_hides_the_dock_icon_once_the_window_is_gone() {
        let mut lifecycle = open_window_with_setting(true);
        // The icon stays while the window is still there.
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            vec![WindowAction::Destroy]
        );
        assert_eq!(
            lifecycle.handle(WindowEvent::WindowDestroyed),
            vec![HIDE_DOCK]
        );
    }

    #[test]
    fn opening_the_window_shows_the_dock_icon_before_the_window_is_built() {
        let mut lifecycle = closed_window_with_setting(true);
        for source in [OpenSource::Dock, OpenSource::SecondLaunch, OpenSource::Tray] {
            assert_eq!(
                lifecycle.handle(WindowEvent::OpenRequested(source)),
                vec![
                    SHOW_DOCK,
                    WindowAction::Create {
                        route: route("/listen")
                    }
                ],
                "{source:?}"
            );
            lifecycle.handle(WindowEvent::WindowCreated);
            lifecycle.handle(WindowEvent::CloseRequested);
            assert_eq!(
                lifecycle.handle(WindowEvent::WindowDestroyed),
                vec![HIDE_DOCK],
                "{source:?}"
            );
        }
    }

    #[test]
    fn with_the_setting_off_the_dock_icon_is_never_touched() {
        let mut lifecycle = open_window_with_setting(false);
        let mut seen: Vec<WindowAction> = Vec::new();
        for _ in 0..2 {
            seen.extend(lifecycle.handle(WindowEvent::CloseRequested));
            seen.extend(lifecycle.handle(WindowEvent::WindowDestroyed));
            seen.extend(lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock)));
            seen.extend(lifecycle.handle(WindowEvent::WindowCreated));
        }
        // Hidden while music plays, shown again, then hidden window destroyed.
        seen.extend(lifecycle.handle(WindowEvent::PlaybackStateReported(
            PlaybackStateReport::Playing,
        )));
        seen.extend(lifecycle.handle(WindowEvent::CloseRequested));
        seen.extend(lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Tray)));
        seen.extend(lifecycle.handle(WindowEvent::CloseRequested));
        seen.extend(lifecycle.handle(WindowEvent::PlaybackStateReported(
            PlaybackStateReport::Stopped,
        )));
        seen.extend(lifecycle.handle(WindowEvent::WindowDestroyed));
        assert!(
            !seen
                .iter()
                .any(|action| matches!(action, WindowAction::SetDockVisibility(_))),
            "{seen:?}"
        );
    }

    #[test]
    fn a_background_launch_hides_the_dock_icon_with_the_setting_on() {
        let mut lifecycle = WindowLifecycle::new();
        assert_eq!(lifecycle.handle(setting(true)), vec![HIDE_DOCK]);
        // The tray opens the window: the icon returns first.
        assert_eq!(
            lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Tray)),
            vec![
                SHOW_DOCK,
                WindowAction::Create {
                    route: route("/listen")
                }
            ]
        );
    }

    #[test]
    fn a_background_launch_leaves_the_dock_icon_with_the_setting_off() {
        let mut lifecycle = WindowLifecycle::new();
        assert_eq!(lifecycle.handle(setting(false)), Vec::new());
    }

    #[test]
    fn a_window_launch_never_hides_the_dock_icon() {
        let mut lifecycle = WindowLifecycle::new();
        let mut seen = lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Launch));
        seen.extend(lifecycle.handle(setting(true)));
        seen.extend(lifecycle.handle(WindowEvent::WindowCreated));
        assert_eq!(seen, create_on("/listen"));
    }

    #[test]
    fn a_window_hidden_while_music_plays_counts_as_closed() {
        let mut lifecycle = open_window_with_setting(true);
        lifecycle.handle(WindowEvent::PlaybackStateReported(
            PlaybackStateReport::Playing,
        ));
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            vec![WindowAction::Hide, HIDE_DOCK]
        );
        // An open request shows the icon, then the window.
        assert_eq!(
            lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Tray)),
            vec![SHOW_DOCK, WindowAction::ShowAndFocus]
        );
    }

    #[test]
    fn destroying_a_hidden_window_does_not_flash_the_dock_icon() {
        let mut lifecycle = open_window_with_setting(true);
        lifecycle.handle(WindowEvent::PlaybackStateReported(
            PlaybackStateReport::Playing,
        ));
        lifecycle.handle(WindowEvent::CloseRequested);
        assert_eq!(
            lifecycle.handle(WindowEvent::PlaybackStateReported(
                PlaybackStateReport::Ended
            )),
            vec![WindowAction::Destroy]
        );
        assert_eq!(lifecycle.handle(WindowEvent::WindowDestroyed), Vec::new());
    }

    #[test]
    fn turning_the_setting_on_while_closed_hides_the_icon_at_once() {
        let mut lifecycle = closed_window_with_setting(false);
        assert_eq!(lifecycle.handle(setting(true)), vec![HIDE_DOCK]);
        // The same value again changes nothing.
        assert_eq!(lifecycle.handle(setting(true)), Vec::new());
    }

    #[test]
    fn turning_the_setting_off_while_closed_shows_the_icon_at_once() {
        let mut lifecycle = closed_window_with_setting(true);
        assert_eq!(lifecycle.handle(setting(false)), vec![SHOW_DOCK]);
        assert_eq!(lifecycle.handle(setting(false)), Vec::new());
    }

    #[test]
    fn turning_the_setting_off_while_the_window_is_hidden_shows_the_icon() {
        let mut lifecycle = open_window_with_setting(true);
        lifecycle.handle(WindowEvent::PlaybackStateReported(
            PlaybackStateReport::Playing,
        ));
        lifecycle.handle(WindowEvent::CloseRequested);
        assert_eq!(lifecycle.handle(setting(false)), vec![SHOW_DOCK]);
    }

    #[test]
    fn turning_the_setting_on_while_the_window_is_open_waits_for_the_close() {
        let mut lifecycle = open_window_with_setting(false);
        assert_eq!(lifecycle.handle(setting(true)), Vec::new());
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            vec![WindowAction::Destroy]
        );
        assert_eq!(
            lifecycle.handle(WindowEvent::WindowDestroyed),
            vec![HIDE_DOCK]
        );
    }

    #[test]
    fn an_open_during_a_destroy_keeps_the_icon_for_the_new_window() {
        let mut lifecycle = open_window_with_setting(true);
        lifecycle.handle(WindowEvent::CloseRequested);
        assert_eq!(
            lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock)),
            Vec::new()
        );
        assert_eq!(
            lifecycle.handle(WindowEvent::WindowDestroyed),
            create_on("/listen")
        );
        lifecycle.handle(WindowEvent::WindowCreated);
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            vec![WindowAction::Destroy]
        );
    }

    #[test]
    fn an_open_from_a_hidden_icon_during_a_destroy_shows_the_icon_at_once() {
        // Closed with the icon hidden, music window destroyed while an open arrives.
        let mut lifecycle = open_window_with_setting(true);
        lifecycle.handle(WindowEvent::PlaybackStateReported(
            PlaybackStateReport::Playing,
        ));
        lifecycle.handle(WindowEvent::CloseRequested);
        lifecycle.handle(WindowEvent::PlaybackStateReported(
            PlaybackStateReport::Stopped,
        ));
        assert_eq!(
            lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock)),
            vec![SHOW_DOCK]
        );
        assert_eq!(
            lifecycle.handle(WindowEvent::WindowDestroyed),
            create_on("/listen")
        );
    }

    #[test]
    fn a_failed_create_hides_the_icon_again() {
        let mut lifecycle = closed_window_with_setting(true);
        lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock));
        // The create failed: the window never came.
        assert_eq!(
            lifecycle.handle(WindowEvent::WindowDestroyed),
            vec![HIDE_DOCK]
        );
    }

    #[test]
    fn the_launch_opens_the_window_before_it_applies_the_setting() {
        let order = std::cell::RefCell::new(Vec::new());
        start_window(
            LaunchWindow::Open,
            || order.borrow_mut().push("open"),
            || order.borrow_mut().push("dock setting"),
        );
        assert_eq!(*order.borrow(), vec!["open", "dock setting"]);

        let order = std::cell::RefCell::new(Vec::new());
        start_window(
            LaunchWindow::Closed,
            || order.borrow_mut().push("open"),
            || order.borrow_mut().push("dock setting"),
        );
        assert_eq!(*order.borrow(), vec!["dock setting"]);
    }

    // Full screen. Closing a window in macOS native full screen leaves its Space black, so the
    // close leaves full screen first and runs once the exit has finished.

    fn full_screen_window() -> WindowLifecycle {
        let mut lifecycle = open_window();
        assert_eq!(lifecycle.handle(WindowEvent::FullScreenEntered), vec![]);
        lifecycle
    }

    fn exit_full_screen(attempt: u64) -> Vec<WindowAction> {
        vec![WindowAction::ExitFullScreen { attempt }]
    }

    #[test]
    fn close_in_full_screen_leaves_full_screen_and_destroys_once_the_exit_finished() {
        let mut lifecycle = full_screen_window();
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            exit_full_screen(1)
        );
        assert_eq!(
            lifecycle.handle(WindowEvent::FullScreenExited),
            vec![WindowAction::Destroy]
        );
        assert_eq!(lifecycle.handle(WindowEvent::WindowDestroyed), vec![]);
        assert_eq!(
            lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock)),
            create_on("/listen")
        );
    }

    #[test]
    fn close_in_full_screen_while_playing_hides_once_the_exit_finished() {
        let mut lifecycle = full_screen_window();
        lifecycle.handle(WindowEvent::PlaybackStateReported(
            PlaybackStateReport::Playing,
        ));
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            exit_full_screen(1)
        );
        assert_eq!(
            lifecycle.handle(WindowEvent::FullScreenExited),
            vec![WindowAction::Hide]
        );
        assert_eq!(
            lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock)),
            vec![WindowAction::ShowAndFocus]
        );
    }

    #[test]
    fn the_deferred_close_uses_the_playback_report_that_arrived_during_the_exit() {
        let mut lifecycle = full_screen_window();
        lifecycle.handle(WindowEvent::PlaybackStateReported(
            PlaybackStateReport::Playing,
        ));
        lifecycle.handle(WindowEvent::CloseRequested);
        lifecycle.handle(WindowEvent::PlaybackStateReported(
            PlaybackStateReport::Paused,
        ));
        assert_eq!(
            lifecycle.handle(WindowEvent::FullScreenExited),
            vec![WindowAction::Destroy]
        );
    }

    #[test]
    fn a_second_close_during_the_exit_does_nothing() {
        let mut lifecycle = full_screen_window();
        lifecycle.handle(WindowEvent::CloseRequested);
        assert_eq!(lifecycle.handle(WindowEvent::CloseRequested), vec![]);
        assert_eq!(
            lifecycle.handle(WindowEvent::FullScreenExited),
            vec![WindowAction::Destroy]
        );
    }

    #[test]
    fn an_open_request_during_the_exit_cancels_the_close() {
        let mut lifecycle = full_screen_window();
        lifecycle.handle(WindowEvent::CloseRequested);
        assert_eq!(
            lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock)),
            vec![WindowAction::ShowAndFocus]
        );
        assert_eq!(lifecycle.handle(WindowEvent::FullScreenExited), vec![]);
        // The window is open and out of full screen: the next close destroys it at once.
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            vec![WindowAction::Destroy]
        );
    }

    #[test]
    fn a_failed_exit_keeps_the_window_open_with_no_close_pending() {
        let mut lifecycle = full_screen_window();
        lifecycle.handle(WindowEvent::CloseRequested);
        assert_eq!(
            lifecycle.handle(WindowEvent::FullScreenExitFailed { attempt: 1 }),
            vec![WindowAction::WarnCloseDropped]
        );
        // An exit that finishes later, by the user's own hand, closes nothing.
        assert_eq!(lifecycle.handle(WindowEvent::FullScreenExited), vec![]);
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            vec![WindowAction::Destroy]
        );
    }

    #[test]
    fn a_failed_exit_in_full_screen_lets_the_next_close_try_again() {
        let mut lifecycle = full_screen_window();
        lifecycle.handle(WindowEvent::CloseRequested);
        lifecycle.handle(WindowEvent::FullScreenExitFailed { attempt: 1 });
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            exit_full_screen(2)
        );
    }

    #[test]
    fn a_failure_report_from_an_earlier_exit_is_dropped() {
        let mut lifecycle = full_screen_window();
        lifecycle.handle(WindowEvent::CloseRequested);
        lifecycle.handle(WindowEvent::FullScreenExitFailed { attempt: 1 });
        lifecycle.handle(WindowEvent::CloseRequested);
        assert_eq!(
            lifecycle.handle(WindowEvent::FullScreenExitFailed { attempt: 1 }),
            vec![]
        );
        assert_eq!(
            lifecycle.handle(WindowEvent::FullScreenExited),
            vec![WindowAction::Destroy]
        );
    }

    #[test]
    fn a_window_that_left_full_screen_closes_at_once() {
        let mut lifecycle = full_screen_window();
        assert_eq!(lifecycle.handle(WindowEvent::FullScreenExited), vec![]);
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            vec![WindowAction::Destroy]
        );
    }

    #[test]
    fn a_recreated_window_is_not_in_full_screen() {
        let mut lifecycle = full_screen_window();
        lifecycle.handle(WindowEvent::CloseRequested);
        lifecycle.handle(WindowEvent::FullScreenExited);
        lifecycle.handle(WindowEvent::WindowDestroyed);
        lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Dock));
        lifecycle.handle(WindowEvent::WindowCreated);
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            vec![WindowAction::Destroy]
        );
    }

    #[test]
    fn the_dock_icon_stays_while_the_window_leaves_full_screen() {
        let mut lifecycle = full_screen_window();
        lifecycle.handle(setting(true));
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            exit_full_screen(1)
        );
        assert_eq!(
            lifecycle.handle(WindowEvent::FullScreenExited),
            vec![WindowAction::Destroy]
        );
        assert_eq!(
            lifecycle.handle(WindowEvent::WindowDestroyed),
            vec![WindowAction::SetDockVisibility(DockVisibility::Hidden)]
        );
    }

    #[test]
    fn a_close_during_the_enter_animation_waits_for_full_screen_to_end() {
        let mut lifecycle = open_window();
        assert_eq!(lifecycle.handle(WindowEvent::FullScreenEntering), vec![]);
        assert_eq!(
            lifecycle.handle(WindowEvent::CloseRequested),
            exit_full_screen(1)
        );
        assert_eq!(lifecycle.handle(WindowEvent::FullScreenEntered), vec![]);
        assert_eq!(
            lifecycle.handle(WindowEvent::FullScreenExited),
            vec![WindowAction::Destroy]
        );
    }

    #[test]
    fn a_window_below_the_minimum_size_grows_to_it_and_centres() {
        let min = (1024.0, 680.0);
        assert_eq!(
            min_size_steps((200.0, 120.0), min),
            vec![MinSizeStep::Resize(1024.0, 680.0), MinSizeStep::Centre]
        );
        assert_eq!(
            min_size_steps((1380.0, 300.0), min),
            vec![MinSizeStep::Resize(1380.0, 680.0), MinSizeStep::Centre]
        );
        assert_eq!(min_size_steps((1380.0, 880.0), min), vec![]);
        assert_eq!(min_size_steps((1024.0, 680.0), min), vec![]);
    }

    fn store_with(raw: Option<&str>) -> SettingsStore {
        let db = std::sync::Arc::new(
            AppDb::open_in_memory(&[soulsync_core::core_migrations()]).expect("open mem db"),
        );
        let store = SettingsStore::new(db);
        if let Some(raw) = raw {
            store
                .apply_writes(&[SettingWrite::Set {
                    key: SettingKey::ui("hide_dock_icon_when_closed").expect("valid key"),
                    value: raw.to_string(),
                }])
                .expect("store the raw value");
        }
        store
    }

    #[test]
    fn the_launch_reads_the_saved_setting() {
        assert!(!startup_dock_setting(&store_with(None)));
        assert!(!startup_dock_setting(&store_with(Some("false"))));
        assert!(startup_dock_setting(&store_with(Some("true"))));
    }

    #[test]
    fn a_setting_the_launch_cannot_read_keeps_the_icon_and_says_so() {
        let (hide, lines) = capture_tracing(|| startup_dock_setting(&store_with(Some("maybe"))));
        assert!(!hide);
        assert!(
            lines
                .iter()
                .any(|line| line.contains("ui.hide_dock_icon_when_closed")),
            "{lines:?}"
        );
    }

    fn plan(launch_mode: LaunchMode) -> StartupPlan {
        startup_plan(StartupInput {
            launch_mode,
            origin: LaunchOrigin::Ordinary,
        })
    }

    #[test]
    fn a_login_launch_starts_closed_like_background() {
        for launch_mode in [LaunchMode::Window, LaunchMode::Background] {
            let login = startup_plan(StartupInput {
                launch_mode,
                origin: LaunchOrigin::LoginItem,
            });
            assert_eq!(login, plan(LaunchMode::Background), "{launch_mode:?}");
            let (_, actions) = launch(login.window);
            assert_eq!(actions, Vec::new());
        }
    }

    #[test]
    fn a_launch_that_is_not_a_login_launch_still_opens_the_window() {
        let ordinary = startup_plan(StartupInput {
            launch_mode: LaunchMode::Window,
            origin: LaunchOrigin::Ordinary,
        });
        assert_eq!(ordinary.window, LaunchWindow::Open);
        let (_, actions) = launch(ordinary.window);
        assert_eq!(actions, create_on("/listen"));
    }

    /// The launch's window actions: the lifecycle the app manages, fed the launch's open request
    /// when the plan opens the window.
    fn launch(window: LaunchWindow) -> (WindowLifecycle, Vec<WindowAction>) {
        let mut lifecycle = WindowLifecycle::new();
        let mut actions = Vec::new();
        start_window(
            window,
            || {
                actions = lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Launch));
            },
            || {},
        );
        (lifecycle, actions)
    }

    #[test]
    fn a_plain_launch_creates_the_window_on_listen() {
        let (_, actions) = launch(plan(LaunchMode::Window).window);
        assert_eq!(actions, create_on("/listen"));
    }

    #[test]
    fn a_background_launch_creates_no_window_and_says_so() {
        let ((mut lifecycle, actions), lines) =
            capture_tracing(|| launch(plan(LaunchMode::Background).window));
        assert_eq!(actions, Vec::new());
        assert!(
            lines
                .iter()
                .any(|line| line.contains("background launch: no window")),
            "{lines:?}"
        );

        // A close or a playback report finds no window to act on.
        assert_eq!(lifecycle.handle(WindowEvent::CloseRequested), Vec::new());
        assert_eq!(
            lifecycle.handle(WindowEvent::PlaybackStateReported(
                PlaybackStateReport::Playing
            )),
            Vec::new()
        );
        for source in [OpenSource::Tray, OpenSource::Dock, OpenSource::SecondLaunch] {
            let (mut lifecycle, _) = launch(plan(LaunchMode::Background).window);
            assert_eq!(
                lifecycle.handle(WindowEvent::OpenRequested(source)),
                create_on("/listen"),
                "{source:?}"
            );
        }
    }

    #[test]
    fn a_background_launch_still_builds_the_tray() {
        let mut tray_built = false;
        let mut window_opened = false;
        crate::tray::start(
            || {
                tray_built = true;
                Ok(())
            },
            || {
                start_window(
                    plan(LaunchMode::Background).window,
                    || window_opened = true,
                    || {},
                )
            },
        );
        assert!(tray_built);
        assert!(!window_opened);

        let mut window_opened = false;
        crate::tray::start(
            || Ok(()),
            || {
                start_window(
                    plan(LaunchMode::Window).window,
                    || window_opened = true,
                    || {},
                )
            },
        );
        assert!(window_opened);
    }

    fn args(raw: &[&str]) -> Vec<String> {
        raw.iter().map(|arg| arg.to_string()).collect()
    }

    #[test]
    fn a_second_background_launch_leaves_the_window_as_it_is() {
        for second in [vec!["--background"], vec!["-psn_0_1", "--background"]] {
            assert_eq!(
                second_launch_window(&args(&second)),
                LaunchWindow::Closed,
                "{second:?}"
            );
        }
    }

    #[test]
    fn a_second_launch_without_the_flag_opens_the_window() {
        for second in [
            vec![],
            vec!["-psn_0_1"],
            vec!["import"],
            vec!["--Background"],
        ] {
            assert_eq!(
                second_launch_window(&args(&second)),
                LaunchWindow::Open,
                "{second:?}"
            );
        }
    }

    #[test]
    fn a_window_close_keeps_the_app_running() {
        assert_eq!(
            exit_decision(ExitSignal::ExitRequested { code: None }),
            ExitDecision::KeepRunning
        );
    }

    #[test]
    fn every_quit_path_runs_the_quit() {
        // `app.exit(0)`: tray Quit and `dev_drive` quit.
        assert_eq!(
            exit_decision(ExitSignal::ExitRequested { code: Some(0) }),
            ExitDecision::Quit(QuitTrigger::ExitRequested)
        );
        // `AppHandle::restart`.
        assert_eq!(
            exit_decision(ExitSignal::ExitRequested {
                code: Some(i32::MAX)
            }),
            ExitDecision::Quit(QuitTrigger::ExitRequested)
        );
        // Cmd+Q, and the `Exit` that follows every `app.exit`.
        assert_eq!(
            exit_decision(ExitSignal::Exit),
            ExitDecision::Quit(QuitTrigger::NormalExit)
        );
    }

    /// What `dev_drive`'s status reads: the window, its route, the playback report and the Dock.
    #[cfg(all(debug_assertions, target_os = "macos"))]
    mod snapshot {
        use super::*;

        fn playing(lifecycle: &mut WindowLifecycle) {
            lifecycle.handle(WindowEvent::PlaybackStateReported(
                PlaybackStateReport::Playing,
            ));
        }

        #[test]
        fn a_new_lifecycle_reads_closed_on_listen_with_the_dock_icon() {
            assert_eq!(
                WindowLifecycle::new().snapshot(),
                WindowSnapshot {
                    window: WindowPresence::Closed,
                    last_route: "/listen".to_string(),
                    playback: PlaybackStateReport::Stopped,
                    dock: DockVisibility::Visible,
                }
            );
        }

        #[test]
        fn an_open_window_reads_open_with_the_route_and_playback_the_page_reported() {
            let mut lifecycle = open_window();
            lifecycle.handle(WindowEvent::RouteReported(route("/listen/abc123")));
            playing(&mut lifecycle);
            let snapshot = lifecycle.snapshot();
            assert_eq!(snapshot.window, WindowPresence::Open);
            assert_eq!(snapshot.last_route, "/listen/abc123");
            assert_eq!(snapshot.playback, PlaybackStateReport::Playing);
        }

        #[test]
        fn closing_while_music_plays_reads_hidden_and_closing_otherwise_reads_closed() {
            let mut hidden = open_window();
            playing(&mut hidden);
            hidden.handle(WindowEvent::CloseRequested);
            assert_eq!(hidden.snapshot().window, WindowPresence::Hidden);

            let mut destroying = open_window();
            destroying.handle(WindowEvent::CloseRequested);
            // The window is on its way out: it no longer counts as open.
            assert_eq!(destroying.snapshot().window, WindowPresence::Closed);
            destroying.handle(WindowEvent::WindowDestroyed);
            assert_eq!(destroying.snapshot().window, WindowPresence::Closed);
        }

        #[test]
        fn the_route_and_a_stopped_player_survive_the_close_that_a_reopen_restores() {
            let mut lifecycle = open_window();
            lifecycle.handle(WindowEvent::RouteReported(route("/settings")));
            playing(&mut lifecycle);
            lifecycle.handle(WindowEvent::WindowDestroyed);
            let snapshot = lifecycle.snapshot();
            assert_eq!(snapshot.window, WindowPresence::Closed);
            assert_eq!(snapshot.last_route, "/settings");
            assert_eq!(snapshot.playback, PlaybackStateReport::Stopped);
        }

        #[test]
        fn a_created_window_reads_open_and_the_dock_follows_the_setting() {
            let mut lifecycle = closed_window();
            lifecycle.handle(WindowEvent::HideDockIconSettingChanged(true));
            assert_eq!(lifecycle.snapshot().dock, DockVisibility::Hidden);
            lifecycle.handle(WindowEvent::OpenRequested(OpenSource::Tray));
            lifecycle.handle(WindowEvent::WindowCreated);
            let snapshot = lifecycle.snapshot();
            assert_eq!(snapshot.window, WindowPresence::Open);
            assert_eq!(snapshot.dock, DockVisibility::Visible);
        }
    }
}
