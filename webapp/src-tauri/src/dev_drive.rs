//! Debug-build-only snapshot, status, and normal-quit hook for the `verify-soulsync-desktop`
//! agent skill.
//!
//! Compiled only with `debug_assertions` on macOS, so release builds never contain it.
//! It stays off unless `SOULSYNC_DEV_SNAPSHOT_PORT` is set. When on, it listens on
//! `127.0.0.1:<port>` and answers:
//! - `snap` with `OK <len>\n` and a PNG of the main webview, taken with
//!   `WKWebView takeSnapshotWithConfiguration`. The app captures its own web content, so no
//!   Screen Recording permission is needed. It writes no files.
//! - `status` with `OK <json>\n` reporting debug-only runtime status, including whether the
//!   verify root limit (`SOULSYNC_VERIFY_ROOT_LIMIT`) is active.
//! - `quit` with `OK\n`, then calls `AppHandle::exit(0)` on the main thread so Tauri's normal
//!   exit path (`RunEvent::ExitRequested` -> `RunEvent::Exit` -> `AppQuitCoordinator`) runs,
//!   without a signal or a second quit sequence.
//! - `sleep` and `wake` with `OK\n` after handing the event to the scheduler through the same
//!   `PowerEventSender` the macOS `NSWorkspace` observers use, or `ERR <reason>\n` when the
//!   built-in engine is not running.
//! - `close-window` with `OK\n` after it asks the main window to close, the request the window's
//!   close button makes, so the window lifecycle decides to hide or destroy it. `ERR no window\n`
//!   when there is none.
//! - `fullscreen on` and `fullscreen off` with `OK\n` after they ask the main window to enter or
//!   leave macOS native full screen, as the green title bar button does. `ERR no window\n` when
//!   there is none.
//! - `tray open`, `tray run-now`, `tray pause`, `tray resume` and `tray quit` with `OK <detail>\n`
//!   or `ERR <reason>\n` after they run the handler of the tray menu item of that name
//!   (`tray::open`, `tray::run_now`, `tray::pause_or_resume`, `tray::quit`). Pause and Resume are
//!   the one menu item that reads Pause or Resume, so `tray pause` while the item reads Resume is
//!   an `ERR`, as no user could click it. `tray quit` answers before the app exits.
//! - `status` also carries `window` (`open`, `hidden` or `closed`), `last_route`, `playback` (the
//!   page's latest report), `paused`, `dock` (`regular` or `accessory`), `background_launch`,
//!   `login_item` (the adapter and its status) and `webkit` (the pids of the window's WebKit
//!   processes, which `scripts/webkit-procs.sh` reads).
//!
//! The skill cannot click the macOS menu bar, the Dock or System Settings, so these call the code
//! those controls run.
//!
//! When on, it also stops WebKit and App Nap from suspending or throttling the app while the
//! window is hidden or the screen is locked. See `keep_page_running`.

use std::io::{BufRead, BufReader, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::{mpsc, Mutex};
use std::time::Duration;

use serde::Serialize;
use soulsync_core::root_limit::VerifyRootLimitStatus;
use soulsync_sync::scheduler::PowerEvent;
use tauri::{AppHandle, Manager};

use crate::cli::{parse_launch_args, LaunchMode};
use crate::commands::AppState;
use crate::engine_shell::SyncEngineControlError;
use crate::login_item::{LoginItem, LoginItemStatus};
use crate::single_instance::RunNowOutcome;
use crate::tray::{self, TrayEngine, TrayItem};
use crate::window_lifecycle::{
    self, DockVisibility, PlaybackStateReport, WindowPresence, WindowSnapshot, MAIN_WINDOW_LABEL,
};

type SnapResult = Result<Vec<u8>, String>;

/// The tray menu items `tray <item>` runs. Pause and Resume are one menu item that reads one or
/// the other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TrayRequest {
    Open,
    RunNow,
    Pause,
    Resume,
    Quit,
}

const TRAY_ITEM_WORDS: &str = "open, run-now, pause, resume or quit";

impl TrayRequest {
    fn parse(item: &str) -> Option<Self> {
        match item {
            "open" => Some(Self::Open),
            "run-now" => Some(Self::RunNow),
            "pause" => Some(Self::Pause),
            "resume" => Some(Self::Resume),
            "quit" => Some(Self::Quit),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DevDriveRequest {
    Snap,
    Status,
    Quit,
    Power(PowerEvent),
    CloseWindow,
    FullScreen(bool),
    Tray(TrayRequest),
}

/// Why a line is no request. Its text follows `ERR ` on the wire.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RequestError {
    Unknown,
    /// `tray` with no item, an unknown item or more words.
    TrayItem(String),
}

impl std::fmt::Display for RequestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unknown => write!(f, "unknown request"),
            Self::TrayItem(item) => {
                write!(f, "unknown tray item {item:?}: use {TRAY_ITEM_WORDS}")
            }
        }
    }
}

fn parse_request(raw: &str) -> Result<DevDriveRequest, RequestError> {
    let line = raw.trim();
    let (verb, rest) = match line.split_once(' ') {
        Some((verb, rest)) => (verb, Some(rest.trim())),
        None => (line, None),
    };
    match (verb, rest) {
        ("snap", None) => Ok(DevDriveRequest::Snap),
        ("status", None) => Ok(DevDriveRequest::Status),
        ("quit", None) => Ok(DevDriveRequest::Quit),
        ("sleep", None) => Ok(DevDriveRequest::Power(PowerEvent::Sleep)),
        ("wake", None) => Ok(DevDriveRequest::Power(PowerEvent::Wake)),
        ("close-window", None) => Ok(DevDriveRequest::CloseWindow),
        ("fullscreen", Some("on")) => Ok(DevDriveRequest::FullScreen(true)),
        ("fullscreen", Some("off")) => Ok(DevDriveRequest::FullScreen(false)),
        ("tray", item) => {
            let item = item.unwrap_or("");
            TrayRequest::parse(item)
                .map(DevDriveRequest::Tray)
                .ok_or_else(|| RequestError::TrayItem(item.to_string()))
        }
        _ => Err(RequestError::Unknown),
    }
}

trait DevDriveBackend {
    fn snapshot_png(&self) -> SnapResult;
    fn status_json(&self) -> Result<String, String>;
    fn request_quit(&self);
    fn power_event(&self, event: PowerEvent) -> Result<(), String>;
    /// Ask the main window to close, as its close button does.
    fn close_window(&self) -> Result<(), String>;
    /// Ask the main window to enter or leave native full screen.
    fn set_full_screen(&self, on: bool) -> Result<(), String>;
    /// Run one tray menu item's handler. The `Ok` text says what happened.
    fn tray(&self, request: TrayRequest) -> Result<String, String>;
}

struct TauriDevDrive<'a>(&'a AppHandle);

impl DevDriveBackend for TauriDevDrive<'_> {
    fn snapshot_png(&self) -> SnapResult {
        snapshot_png(self.0)
    }

    fn status_json(&self) -> Result<String, String> {
        status_json(self.0)
    }

    fn request_quit(&self) {
        request_normal_quit(self.0);
    }

    fn power_event(&self, event: PowerEvent) -> Result<(), String> {
        let state = self.0.state::<AppState>();
        let name = match event {
            PowerEvent::Sleep => "sleep",
            PowerEvent::Wake => "wake",
        };
        crate::commands::run_simulate_power_event(&state.sync_engine, name)
    }

    fn close_window(&self) -> Result<(), String> {
        let window = self
            .0
            .get_webview_window(MAIN_WINDOW_LABEL)
            .ok_or_else(|| NO_WINDOW.to_string())?;
        window.close().map_err(|err| err.to_string())
    }

    fn set_full_screen(&self, on: bool) -> Result<(), String> {
        let window = self
            .0
            .get_webview_window(MAIN_WINDOW_LABEL)
            .ok_or_else(|| NO_WINDOW.to_string())?;
        window.set_fullscreen(on).map_err(|err| err.to_string())
    }

    fn tray(&self, request: TrayRequest) -> Result<String, String> {
        let state = self.0.state::<AppState>();
        match request {
            TrayRequest::Open => {
                tray::open(self.0);
                Ok("the main window was asked to open".to_string())
            }
            TrayRequest::RunNow => run_now_reply(tray::run_now(state.sync_engine.as_ref())),
            TrayRequest::Pause => pause_reply(state.sync_engine.as_ref(), true),
            TrayRequest::Resume => pause_reply(state.sync_engine.as_ref(), false),
            TrayRequest::Quit => {
                let handle = self.0.clone();
                self.0
                    .run_on_main_thread(move || tray::quit(&handle))
                    .map_err(|err| err.to_string())?;
                Ok(String::new())
            }
        }
    }
}

const NO_WINDOW: &str = "no window";

/// What `tray run-now` answers for each outcome of the menu item's handler. The engine being off
/// is an `ERR`: the menu item is disabled then, so no user could click it.
fn run_now_reply(answer: Result<RunNowOutcome, SyncEngineControlError>) -> Result<String, String> {
    match answer {
        Ok(RunNowOutcome::Started) => Ok("a pipeline run started".to_string()),
        Ok(RunNowOutcome::Paused) => {
            Ok("accepted; the engine is paused, so the run starts after Resume".to_string())
        }
        Ok(RunNowOutcome::Deferred) => Ok(
            "accepted; the run starts once the engine has finished starting or slskd is logged in"
                .to_string(),
        ),
        Ok(RunNowOutcome::AlreadyRunning) => {
            Ok("a pipeline run is already in progress; no second run started".to_string())
        }
        Ok(RunNowOutcome::EngineOff) => Err("the built-in engine is off".to_string()),
        Err(err) => Err(err.to_string()),
    }
}

/// `tray pause` or `tray resume`: the one menu item, only while it reads that word.
fn pause_reply(engine: &impl TrayEngine, want_paused: bool) -> Result<String, String> {
    let shown = engine.status().map_err(|err| err.to_string())?;
    let label = tray::menu_state(&shown)
        .into_iter()
        .find(|(item, _)| *item == TrayItem::PauseOrResume)
        .map(|(_, state)| state.label)
        .unwrap_or("Pause");
    let wanted = if want_paused { "Pause" } else { "Resume" };
    if label != wanted {
        return Err(format!(
            "the tray item reads {label}, not {wanted}, so no user could click {wanted} now"
        ));
    }
    tray::pause_or_resume(engine)
        .map(|status| format!("paused={}", status.paused()))
        .map_err(|err| err.to_string())
}

/// Pids of the main window's WebKit processes, for `scripts/webkit-procs.sh`. WebKit's helpers
/// are not children of the app, so the webview reports its own. Each is `None` when there is no
/// window or WebKit does not answer.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
struct WebkitPids {
    web_content: Option<i32>,
    gpu: Option<i32>,
    network: Option<i32>,
}

/// The main window as macOS shows it: whether it is in native full screen and its content size in
/// points. `None` in `status` when there is no window.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
struct NativeWindowReport {
    fullscreen: bool,
    width: f64,
    height: f64,
}

#[derive(Serialize)]
struct LoginItemReport {
    /// Debug builds always use the recording fake, which never reaches SMAppService.
    adapter: &'static str,
    status: LoginItemStatus,
}

#[derive(Serialize)]
struct DevDriveStatus {
    verify_root_limit: VerifyRootLimitStatus,
    window: WindowPresence,
    last_route: String,
    playback: PlaybackStateReport,
    paused: Option<bool>,
    dock: &'static str,
    background_launch: bool,
    login_item: LoginItemReport,
    webkit: WebkitPids,
    native_window: Option<NativeWindowReport>,
}

/// What `status` reads from the app, before it is written out.
struct StatusInputs {
    verify_root_limit: VerifyRootLimitStatus,
    window: WindowSnapshot,
    paused: Option<bool>,
    background_launch: bool,
    login_item: LoginItemStatus,
    webkit: WebkitPids,
    native_window: Option<NativeWindowReport>,
}

fn status_json_from(inputs: StatusInputs) -> Result<String, String> {
    let dock = match inputs.window.dock {
        DockVisibility::Visible => "regular",
        DockVisibility::Hidden => "accessory",
    };
    let payload = DevDriveStatus {
        verify_root_limit: inputs.verify_root_limit,
        window: inputs.window.window,
        last_route: inputs.window.last_route,
        playback: inputs.window.playback,
        paused: inputs.paused,
        dock,
        background_launch: inputs.background_launch,
        login_item: LoginItemReport {
            adapter: "recording_fake",
            status: inputs.login_item,
        },
        webkit: inputs.webkit,
        native_window: inputs.native_window,
    };
    serde_json::to_string(&payload).map_err(|err| err.to_string())
}

pub fn start(app: &AppHandle) {
    let Ok(raw_port) = std::env::var("SOULSYNC_DEV_SNAPSHOT_PORT") else {
        return;
    };
    let Ok(port) = raw_port.trim().parse::<u16>() else {
        tracing::warn!("dev snapshot hook: invalid SOULSYNC_DEV_SNAPSHOT_PORT {raw_port:?}");
        return;
    };
    keep_app_awake();
    let listener = match TcpListener::bind(("127.0.0.1", port)) {
        Ok(listener) => listener,
        Err(err) => {
            tracing::warn!("dev snapshot hook: cannot bind 127.0.0.1:{port}: {err}");
            return;
        }
    };
    tracing::info!("dev snapshot hook listening on 127.0.0.1:{port}");
    let app = app.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            if let Err(err) = handle(&app, stream) {
                tracing::warn!("dev snapshot hook: request failed: {err}");
            }
        }
    });
}

// While the screen is locked or the window is hidden, macOS and WebKit slow the app down in
// three ways, and each one breaks drive commands or snapshots within a minute:
// - WebKit suspends the page's web content process about a second after the screen locks.
//   `inactiveSchedulingPolicy` none (macOS 14+) stops that. The main window's
//   `backgroundThrottling` option in `tauri.conf.json` sets it in every build; the per-window
//   hook sets it again and logs the value.
// - WebKit throttles timers in a hidden page more the longer it stays hidden, until a
//   100 ms timer takes over 15 s, and lets the page's process nap. Two private
//   `WKPreferences` setters turn both off.
// - App Nap throttles this process's timers about 30 s after launch, which stalls the
//   snapshot hook. A user-initiated activity opts out of App Nap.

/// The process-wide part, once per verify run: opt out of App Nap.
fn keep_app_awake() {
    use objc2_foundation::{ns_string, NSActivityOptions, NSProcessInfo};

    // Held for the life of the process.
    std::mem::forget(
        NSProcessInfo::processInfo().beginActivityWithOptions_reason(
            NSActivityOptions::UserInitiatedAllowingIdleSystemSleep,
            ns_string!("SoulSync verification run"),
        ),
    );
}

/// The per-window part, for every main window the window lifecycle creates in a verify run.
pub(crate) fn keep_page_running(window: &tauri::WebviewWindow) {
    if std::env::var_os("SOULSYNC_DEV_SNAPSHOT_PORT").is_none() {
        return;
    }
    let result = window.with_webview(|webview| {
        use objc2::runtime::{Bool, MessageReceiver, NSObjectProtocol};
        use objc2::sel;
        use objc2_web_kit::{WKInactiveSchedulingPolicy, WKWebView};

        // SAFETY: on macOS, Tauri's `PlatformWebview::inner()` is the live WKWebView of this
        // window, and this closure runs on the main thread.
        let webview = unsafe { &*(webview.inner() as *const WKWebView) };
        // The configuration is a copy, but it shares the webview's live preferences object.
        let preferences = unsafe { webview.configuration().preferences() };
        // The property exists on macOS 14 and later.
        if preferences.respondsToSelector(sel!(setInactiveSchedulingPolicy:)) {
            // SAFETY: the selector exists, checked above.
            let policy = unsafe {
                preferences.setInactiveSchedulingPolicy(WKInactiveSchedulingPolicy::None);
                preferences.inactiveSchedulingPolicy()
            };
            tracing::info!(
                "dev snapshot hook: inactiveSchedulingPolicy is now {}",
                policy.0
            );
        } else {
            tracing::warn!("dev snapshot hook: inactiveSchedulingPolicy needs macOS 14");
        }

        // Private setters, present in WebKit for years.
        for setter in [
            sel!(_setHiddenPageDOMTimerThrottlingEnabled:),
            sel!(_setPageVisibilityBasedProcessSuppressionEnabled:),
        ] {
            if preferences.respondsToSelector(setter) {
                // SAFETY: the setter exists, checked above, and takes one BOOL.
                let () =
                    unsafe { MessageReceiver::send_message(&*preferences, setter, (Bool::NO,)) };
            } else {
                tracing::warn!("dev snapshot hook: WKPreferences has no {setter:?}");
            }
        }
    });
    if let Err(err) = result {
        tracing::warn!("dev snapshot hook: cannot reach the webview: {err}");
    }
}

fn handle(app: &AppHandle, stream: TcpStream) -> std::io::Result<()> {
    let backend = TauriDevDrive(app);
    handle_stream(stream, &backend)
}

fn handle_stream(mut stream: TcpStream, backend: &dyn DevDriveBackend) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    let mut line = String::new();
    BufReader::new(stream.try_clone()?).read_line(&mut line)?;
    match parse_request(&line) {
        Ok(DevDriveRequest::Snap) => match backend.snapshot_png() {
            Ok(png) => {
                stream.write_all(format!("OK {}\n", png.len()).as_bytes())?;
                stream.write_all(&png)
            }
            Err(err) => stream.write_all(format!("ERR {err}\n").as_bytes()),
        },
        Ok(DevDriveRequest::Status) => match backend.status_json() {
            Ok(json) => stream.write_all(format!("OK {json}\n").as_bytes()),
            Err(err) => stream.write_all(format!("ERR {err}\n").as_bytes()),
        },
        Ok(DevDriveRequest::Quit) => {
            // Reply and flush before scheduling `app.exit(0)` so the caller reliably reads `OK`
            // even if the main thread exits before this worker thread is rescheduled.
            stream.write_all(b"OK\n")?;
            stream.flush()?;
            let _ = stream.shutdown(Shutdown::Write);
            backend.request_quit();
            Ok(())
        }
        Ok(DevDriveRequest::Power(event)) => match backend.power_event(event) {
            Ok(()) => stream.write_all(b"OK\n"),
            Err(err) => stream.write_all(format!("ERR {err}\n").as_bytes()),
        },
        Ok(DevDriveRequest::CloseWindow) => match backend.close_window() {
            Ok(()) => stream.write_all(b"OK\n"),
            Err(err) => stream.write_all(format!("ERR {err}\n").as_bytes()),
        },
        Ok(DevDriveRequest::FullScreen(on)) => match backend.set_full_screen(on) {
            Ok(()) => stream.write_all(b"OK\n"),
            Err(err) => stream.write_all(format!("ERR {err}\n").as_bytes()),
        },
        Ok(DevDriveRequest::Tray(TrayRequest::Quit)) => {
            // As `quit`: the caller reads `OK` before the app exits.
            stream.write_all(b"OK\n")?;
            stream.flush()?;
            let _ = stream.shutdown(Shutdown::Write);
            if let Err(err) = backend.tray(TrayRequest::Quit) {
                tracing::warn!("dev snapshot hook: tray quit failed: {err}");
            }
            Ok(())
        }
        Ok(DevDriveRequest::Tray(request)) => match backend.tray(request) {
            Ok(detail) if detail.is_empty() => stream.write_all(b"OK\n"),
            Ok(detail) => stream.write_all(format!("OK {detail}\n").as_bytes()),
            Err(err) => stream.write_all(format!("ERR {err}\n").as_bytes()),
        },
        Err(err) => stream.write_all(format!("ERR {err}\n").as_bytes()),
    }
}

/// Request a normal app exit on the main thread so Tauri emits `RunEvent::ExitRequested` and
/// `RunEvent::Exit` into the single `AppQuitCoordinator` in `lib.rs`.
fn request_normal_quit(app: &AppHandle) {
    let handle = app.clone();
    if let Err(err) = app.run_on_main_thread(move || {
        handle.exit(0);
    }) {
        tracing::warn!("dev snapshot hook: failed to schedule normal quit on main thread: {err}");
    }
}

fn status_json(app: &AppHandle) -> Result<String, String> {
    let state = app.state::<AppState>();
    let window = window_lifecycle::snapshot(app)
        .ok_or_else(|| "the window lifecycle is not managed".to_string())?;
    let paused = state
        .sync_engine
        .status_store()
        .snapshot()
        .ok()
        .map(|status| status.paused());
    status_json_from(StatusInputs {
        verify_root_limit: state.library.verify_root_limit_status(),
        window,
        paused,
        background_launch: background_launch(),
        login_item: app.state::<LoginItem>().status(),
        webkit: webkit_pids(app),
        native_window: native_window(app),
    })
}

fn native_window(app: &AppHandle) -> Option<NativeWindowReport> {
    let window = app.get_webview_window(MAIN_WINDOW_LABEL)?;
    let size = crate::window_lifecycle::logical_inner_size(&window).ok()?;
    Some(NativeWindowReport {
        fullscreen: window.is_fullscreen().ok()?,
        width: size.width,
        height: size.height,
    })
}

/// Whether this process was started with `--background`, read from its own arguments as the
/// launch reads them. A login item launch carries no argument and is not seen here: debug builds
/// never register a login item.
fn background_launch() -> bool {
    let args: Vec<String> = std::env::args().skip(1).collect();
    parse_launch_args(&args) == Ok(LaunchMode::Background)
}

/// Ask the webview for the pids of its WebContent, GPU and Networking processes.
fn webkit_pids(app: &AppHandle) -> WebkitPids {
    let Some(window) = app.get_webview_window(MAIN_WINDOW_LABEL) else {
        return WebkitPids::default();
    };
    let (tx, rx) = mpsc::channel::<WebkitPids>();
    let asked = window.with_webview(move |webview| {
        // Runs on the main thread, where WebKit calls must happen.
        let _ = tx.send(read_webkit_pids(webview.inner()));
    });
    if asked.is_err() {
        return WebkitPids::default();
    }
    rx.recv_timeout(Duration::from_secs(1)).unwrap_or_default()
}

fn read_webkit_pids(webview_ptr: *mut std::ffi::c_void) -> WebkitPids {
    use objc2::msg_send;
    use objc2::rc::Retained;
    use objc2::runtime::{AnyObject, MessageReceiver, Sel};
    use objc2::sel;

    fn pid_of(object: &AnyObject, getter: Sel) -> Option<i32> {
        // SAFETY: `respondsToSelector:` is NSObject's, and every Objective-C object answers it.
        let responds: bool = unsafe { msg_send![object, respondsToSelector: getter] };
        if !responds {
            return None;
        }
        // SAFETY: the getter exists, checked above, and takes no argument and returns a `pid_t`.
        let pid: i32 = unsafe { MessageReceiver::send_message(object, getter, ()) };
        (pid > 0).then_some(pid)
    }

    // SAFETY: on macOS, Tauri's `PlatformWebview::inner()` is the live WKWebView of this window,
    // and every Objective-C object is an `AnyObject`.
    let webview = unsafe { &*(webview_ptr as *const AnyObject) };
    // SAFETY: both selectors are public WKWebView and WKWebViewConfiguration getters.
    let store: Option<Retained<AnyObject>> = unsafe {
        let configuration: Retained<AnyObject> = msg_send![webview, configuration];
        msg_send![&*configuration, websiteDataStore]
    };
    WebkitPids {
        // Private getters, present in WebKit for years (an earlier spike used the same three).
        web_content: pid_of(webview, sel!(_webProcessIdentifier)),
        gpu: pid_of(webview, sel!(_gpuProcessIdentifier)),
        network: store
            .as_deref()
            .and_then(|store| pid_of(store, sel!(_networkProcessIdentifier))),
    }
}

fn snapshot_png(app: &AppHandle) -> SnapResult {
    let window = app
        .get_webview_window(MAIN_WINDOW_LABEL)
        .ok_or_else(|| NO_WINDOW.to_string())?;
    let (tx, rx) = mpsc::channel::<SnapResult>();
    window
        .with_webview(move |webview| {
            // Runs on the main thread, where WebKit calls must happen.
            take_snapshot(webview.inner(), tx);
        })
        .map_err(|err| err.to_string())?;
    rx.recv_timeout(Duration::from_secs(10))
        .map_err(|_| "snapshot timed out".to_string())?
}

fn take_snapshot(webview_ptr: *mut std::ffi::c_void, tx: mpsc::Sender<SnapResult>) {
    use block2::RcBlock;
    use objc2_app_kit::NSImage;
    use objc2_foundation::NSError;
    use objc2_web_kit::WKWebView;

    // The completion block must be `Fn`, so the one-shot sender sits in a Mutex<Option<_>>.
    let tx = Mutex::new(Some(tx));
    let handler = RcBlock::new(move |image: *mut NSImage, error: *mut NSError| {
        // SAFETY: WebKit passes either a valid NSImage or a valid NSError, never a dangling pointer.
        let result = unsafe {
            match (image.as_ref(), error.as_ref()) {
                (Some(image), _) => png_from_image(image),
                (None, Some(error)) => Err(error.localizedDescription().to_string()),
                (None, None) => Err("WebKit returned no image".to_string()),
            }
        };
        if let Some(tx) = tx.lock().ok().and_then(|mut slot| slot.take()) {
            let _ = tx.send(result);
        }
    });
    // SAFETY: on macOS, Tauri's `PlatformWebview::inner()` is the live WKWebView of this window.
    unsafe {
        let webview = &*(webview_ptr as *const WKWebView);
        webview.takeSnapshotWithConfiguration_completionHandler(None, &handler);
    }
}

fn png_from_image(image: &objc2_app_kit::NSImage) -> SnapResult {
    use objc2::AnyThread;
    use objc2_app_kit::{NSBitmapImageFileType, NSBitmapImageRep};
    use objc2_foundation::NSDictionary;

    let tiff = image
        .TIFFRepresentation()
        .ok_or_else(|| "snapshot has no TIFF data".to_string())?;
    let bitmap = NSBitmapImageRep::initWithData(NSBitmapImageRep::alloc(), &tiff)
        .ok_or_else(|| "cannot decode snapshot bitmap".to_string())?;
    // SAFETY: an empty properties dictionary is valid for PNG encoding.
    let png = unsafe {
        bitmap.representationUsingType_properties(NSBitmapImageFileType::PNG, &NSDictionary::new())
    }
    .ok_or_else(|| "PNG encoding failed".to_string())?;
    Ok(png.to_vec())
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::num::NonZeroU16;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    use soulsync_sync::status::{EngineStatus, EngineStatusError, SlskdHelperState};

    use super::*;

    struct RecordingBackend {
        snap_calls: AtomicUsize,
        status_calls: AtomicUsize,
        quit_calls: AtomicUsize,
        close_calls: AtomicUsize,
        power_events: Mutex<Vec<PowerEvent>>,
        power_error: Option<String>,
        close_error: Option<String>,
        full_screen_error: Option<String>,
        tray_requests: Mutex<Vec<TrayRequest>>,
        full_screen_requests: Mutex<Vec<bool>>,
        tray_answer: Result<String, String>,
    }

    impl RecordingBackend {
        fn new() -> Self {
            Self {
                snap_calls: AtomicUsize::new(0),
                status_calls: AtomicUsize::new(0),
                quit_calls: AtomicUsize::new(0),
                close_calls: AtomicUsize::new(0),
                power_events: Mutex::new(Vec::new()),
                power_error: None,
                close_error: None,
                full_screen_error: None,
                tray_requests: Mutex::new(Vec::new()),
                full_screen_requests: Mutex::new(Vec::new()),
                tray_answer: Ok("done".to_string()),
            }
        }

        fn tray_requests(&self) -> Vec<TrayRequest> {
            self.tray_requests.lock().expect("tray requests").clone()
        }

        /// Every handler the request did not name was left alone.
        fn assert_only_tray_was_called(&self) {
            assert_eq!(self.snap_calls.load(Ordering::SeqCst), 0);
            assert_eq!(self.status_calls.load(Ordering::SeqCst), 0);
            assert_eq!(self.quit_calls.load(Ordering::SeqCst), 0);
            assert_eq!(self.close_calls.load(Ordering::SeqCst), 0);
            assert!(self.power_events.lock().expect("power events").is_empty());
        }
    }

    impl DevDriveBackend for RecordingBackend {
        fn snapshot_png(&self) -> SnapResult {
            self.snap_calls.fetch_add(1, Ordering::SeqCst);
            Ok(b"\x89PNG".to_vec())
        }

        fn status_json(&self) -> Result<String, String> {
            self.status_calls.fetch_add(1, Ordering::SeqCst);
            Ok(r#"{"ok":true}"#.to_string())
        }

        fn request_quit(&self) {
            self.quit_calls.fetch_add(1, Ordering::SeqCst);
        }

        fn power_event(&self, event: PowerEvent) -> Result<(), String> {
            self.power_events.lock().expect("power events").push(event);
            match &self.power_error {
                Some(err) => Err(err.clone()),
                None => Ok(()),
            }
        }

        fn close_window(&self) -> Result<(), String> {
            self.close_calls.fetch_add(1, Ordering::SeqCst);
            match &self.close_error {
                Some(err) => Err(err.clone()),
                None => Ok(()),
            }
        }

        fn set_full_screen(&self, on: bool) -> Result<(), String> {
            self.full_screen_requests
                .lock()
                .expect("full screen requests")
                .push(on);
            match &self.full_screen_error {
                Some(err) => Err(err.clone()),
                None => Ok(()),
            }
        }

        fn tray(&self, request: TrayRequest) -> Result<String, String> {
            self.tray_requests
                .lock()
                .expect("tray requests")
                .push(request);
            self.tray_answer.clone()
        }
    }

    fn send_over_loopback(request: &str, backend: &RecordingBackend) -> Vec<u8> {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        let mut client = TcpStream::connect(addr).expect("connect loopback");
        client.write_all(request.as_bytes()).expect("write request");
        client.flush().expect("flush request");

        let (server_stream, _) = listener.accept().expect("accept loopback");
        handle_stream(server_stream, backend).expect("handle stream");

        let mut reply = Vec::new();
        client.read_to_end(&mut reply).expect("read reply");
        reply
    }

    #[test]
    fn parse_request_accepts_known_verbs_and_rejects_unknown_input() {
        assert_eq!(parse_request("snap\n"), Ok(DevDriveRequest::Snap));
        assert_eq!(parse_request("status\r\n"), Ok(DevDriveRequest::Status));
        assert_eq!(parse_request("quit\n"), Ok(DevDriveRequest::Quit));
        assert_eq!(parse_request("  quit \r\n"), Ok(DevDriveRequest::Quit));
        for unknown in ["", "   \n", "QUIT\n", "quit now\n", "exit\n", "SLEEP\n"] {
            assert_eq!(
                parse_request(unknown),
                Err(RequestError::Unknown),
                "{unknown:?}"
            );
        }
        assert_eq!(
            parse_request("sleep\n"),
            Ok(DevDriveRequest::Power(PowerEvent::Sleep))
        );
        assert_eq!(
            parse_request(" wake \r\n"),
            Ok(DevDriveRequest::Power(PowerEvent::Wake))
        );
    }

    #[test]
    fn parse_request_reads_close_window_and_each_tray_item() {
        assert_eq!(
            parse_request("close-window\n"),
            Ok(DevDriveRequest::CloseWindow)
        );
        for (line, item) in [
            ("tray open\n", TrayRequest::Open),
            ("tray run-now\n", TrayRequest::RunNow),
            ("tray pause\n", TrayRequest::Pause),
            ("tray resume\r\n", TrayRequest::Resume),
            ("  tray   quit \n", TrayRequest::Quit),
        ] {
            assert_eq!(
                parse_request(line),
                Ok(DevDriveRequest::Tray(item)),
                "{line:?}"
            );
        }
        for line in [
            "close-window now\n",
            "CLOSE-WINDOW\n",
            "close\n",
            "closewindow\n",
        ] {
            assert_eq!(parse_request(line), Err(RequestError::Unknown), "{line:?}");
        }
    }

    #[test]
    fn an_unknown_tray_item_answers_err_and_runs_no_handler() {
        let backend = RecordingBackend::new();
        for (line, shown) in [
            ("tray\n", ""),
            ("tray   \n", ""),
            ("tray Open\n", "Open"),
            ("tray pause-or-resume\n", "pause-or-resume"),
            ("tray open now\n", "open now"),
            ("tray settings\n", "settings"),
        ] {
            let reply = String::from_utf8(send_over_loopback(line, &backend)).expect("utf8");
            assert_eq!(
                reply,
                format!(
                    "ERR unknown tray item {shown:?}: use open, run-now, pause, resume or quit\n"
                ),
                "{line:?}"
            );
        }
        assert!(backend.tray_requests().is_empty());
        backend.assert_only_tray_was_called();
    }

    #[test]
    fn sleep_and_wake_dispatch_to_the_power_path_and_report_its_refusal() {
        let backend = RecordingBackend::new();
        assert_eq!(send_over_loopback("sleep\n", &backend), b"OK\n");
        assert_eq!(send_over_loopback("wake\n", &backend), b"OK\n");
        assert_eq!(
            *backend.power_events.lock().expect("power events"),
            vec![PowerEvent::Sleep, PowerEvent::Wake]
        );
        assert_eq!(backend.quit_calls.load(Ordering::SeqCst), 0);

        let mut refusing = RecordingBackend::new();
        refusing.power_error = Some("The built-in sync engine is not running.".to_string());
        assert_eq!(
            send_over_loopback("sleep\n", &refusing),
            b"ERR The built-in sync engine is not running.\n"
        );
    }

    #[test]
    fn quit_request_replies_ok_and_invokes_single_quit_entry_point() {
        let backend = RecordingBackend::new();
        let reply = send_over_loopback("quit\n", &backend);

        assert_eq!(reply, b"OK\n");
        assert_eq!(backend.quit_calls.load(Ordering::SeqCst), 1);
        assert_eq!(backend.snap_calls.load(Ordering::SeqCst), 0);
        assert_eq!(backend.status_calls.load(Ordering::SeqCst), 0);
        assert!(backend.tray_requests().is_empty());
    }

    #[test]
    fn close_window_reaches_only_the_close_handler_and_reports_a_missing_window() {
        let backend = RecordingBackend::new();
        assert_eq!(send_over_loopback("close-window\n", &backend), b"OK\n");
        assert_eq!(backend.close_calls.load(Ordering::SeqCst), 1);
        assert_eq!(backend.quit_calls.load(Ordering::SeqCst), 0);
        assert!(backend.tray_requests().is_empty());

        let mut windowless = RecordingBackend::new();
        windowless.close_error = Some(NO_WINDOW.to_string());
        assert_eq!(
            send_over_loopback("close-window\n", &windowless),
            b"ERR no window\n"
        );
    }

    #[test]
    fn fullscreen_on_and_off_reach_only_the_full_screen_handler() {
        assert_eq!(
            parse_request("fullscreen on\n"),
            Ok(DevDriveRequest::FullScreen(true))
        );
        assert_eq!(
            parse_request("fullscreen off\n"),
            Ok(DevDriveRequest::FullScreen(false))
        );
        for unknown in ["fullscreen\n", "fullscreen maybe\n"] {
            assert_eq!(parse_request(unknown), Err(RequestError::Unknown));
        }
        let backend = RecordingBackend::new();
        assert_eq!(send_over_loopback("fullscreen on\n", &backend), b"OK\n");
        assert_eq!(send_over_loopback("fullscreen off\n", &backend), b"OK\n");
        assert_eq!(
            *backend.full_screen_requests.lock().expect("requests"),
            vec![true, false]
        );
        assert_eq!(backend.close_calls.load(Ordering::SeqCst), 0);
        assert!(backend.tray_requests().is_empty());
    }

    #[test]
    fn each_tray_item_reaches_only_its_own_handler() {
        for (line, item) in [
            ("tray open\n", TrayRequest::Open),
            ("tray run-now\n", TrayRequest::RunNow),
            ("tray pause\n", TrayRequest::Pause),
            ("tray resume\n", TrayRequest::Resume),
        ] {
            let backend = RecordingBackend::new();
            assert_eq!(send_over_loopback(line, &backend), b"OK done\n", "{line:?}");
            assert_eq!(backend.tray_requests(), vec![item], "{line:?}");
            backend.assert_only_tray_was_called();
        }
    }

    #[test]
    fn a_tray_handler_that_has_nothing_to_say_answers_a_bare_ok_and_a_refusal_answers_err() {
        let mut quiet = RecordingBackend::new();
        quiet.tray_answer = Ok(String::new());
        assert_eq!(send_over_loopback("tray open\n", &quiet), b"OK\n");

        let mut refusing = RecordingBackend::new();
        refusing.tray_answer = Err("the built-in engine is off".to_string());
        assert_eq!(
            send_over_loopback("tray run-now\n", &refusing),
            b"ERR the built-in engine is off\n"
        );
    }

    #[test]
    fn tray_quit_replies_ok_and_runs_the_tray_handler_not_the_quit_request() {
        let backend = RecordingBackend::new();
        assert_eq!(send_over_loopback("tray quit\n", &backend), b"OK\n");
        assert_eq!(backend.tray_requests(), vec![TrayRequest::Quit]);
        assert_eq!(backend.quit_calls.load(Ordering::SeqCst), 0);
        backend.assert_only_tray_was_called();
    }

    #[test]
    fn unknown_and_non_quit_requests_dispatch_only_their_matching_handler() {
        let backend = RecordingBackend::new();

        let unknown = send_over_loopback("exit\n", &backend);
        assert_eq!(unknown, b"ERR unknown request\n");
        assert_eq!(backend.quit_calls.load(Ordering::SeqCst), 0);
        assert_eq!(backend.snap_calls.load(Ordering::SeqCst), 0);
        assert_eq!(backend.status_calls.load(Ordering::SeqCst), 0);

        let status = send_over_loopback("status\n", &backend);
        assert_eq!(status, b"OK {\"ok\":true}\n");
        assert_eq!(backend.status_calls.load(Ordering::SeqCst), 1);
        assert_eq!(backend.quit_calls.load(Ordering::SeqCst), 0);

        let snap = send_over_loopback("snap\n", &backend);
        assert_eq!(snap, b"OK 4\n\x89PNG");
        assert_eq!(backend.snap_calls.load(Ordering::SeqCst), 1);
        assert_eq!(backend.quit_calls.load(Ordering::SeqCst), 0);
        assert_eq!(backend.close_calls.load(Ordering::SeqCst), 0);
        assert!(backend.tray_requests().is_empty());
    }

    /// A sync engine that holds a status and records the pauses the tray handler asks for.
    struct FakeEngine {
        status: Mutex<EngineStatus>,
        set_paused_calls: Mutex<Vec<bool>>,
        refuse: bool,
    }

    impl FakeEngine {
        fn logged_in() -> Self {
            Self {
                status: Mutex::new(EngineStatus::from_slskd(SlskdHelperState::LoggedIn {
                    listen_port: NonZeroU16::new(50300).expect("non-zero port"),
                })),
                set_paused_calls: Mutex::new(Vec::new()),
                refuse: false,
            }
        }

        fn paused() -> Self {
            let engine = Self::logged_in();
            let paused = engine
                .status
                .lock()
                .expect("status")
                .clone()
                .with_paused(true)
                .expect("pause an enabled engine");
            *engine.status.lock().expect("status") = paused;
            engine
        }

        fn calls(&self) -> Vec<bool> {
            self.set_paused_calls.lock().expect("calls").clone()
        }
    }

    impl TrayEngine for FakeEngine {
        fn run_now(&self) -> Result<RunNowOutcome, SyncEngineControlError> {
            Ok(RunNowOutcome::Started)
        }

        fn set_paused(&self, paused: bool) -> Result<EngineStatus, SyncEngineControlError> {
            self.set_paused_calls.lock().expect("calls").push(paused);
            if self.refuse {
                return Err(SyncEngineControlError::EngineNotRunning);
            }
            let mut status = self.status.lock().expect("status");
            *status = status.clone().with_paused(paused).expect("pause");
            Ok(status.clone())
        }

        fn status(&self) -> Result<EngineStatus, EngineStatusError> {
            Ok(self.status.lock().expect("status").clone())
        }
    }

    #[test]
    fn tray_pause_pauses_a_running_engine_and_tray_resume_resumes_it() {
        let engine = FakeEngine::logged_in();
        assert_eq!(pause_reply(&engine, true), Ok("paused=true".to_string()));
        assert_eq!(engine.calls(), vec![true]);
        assert_eq!(pause_reply(&engine, false), Ok("paused=false".to_string()));
        assert_eq!(engine.calls(), vec![true, false]);
    }

    #[test]
    fn tray_pause_while_the_item_reads_resume_and_the_reverse_are_refused_untouched() {
        let paused = FakeEngine::paused();
        let refused = pause_reply(&paused, true).expect_err("the item reads Resume");
        assert!(refused.contains("reads Resume"), "{refused}");
        assert!(paused.calls().is_empty(), "the engine was not touched");

        let running = FakeEngine::logged_in();
        let refused = pause_reply(&running, false).expect_err("the item reads Pause");
        assert!(refused.contains("reads Pause"), "{refused}");
        assert!(running.calls().is_empty(), "the engine was not touched");
    }

    #[test]
    fn tray_pause_relays_the_engines_typed_refusal() {
        let mut engine = FakeEngine::logged_in();
        engine.refuse = true;
        assert_eq!(
            pause_reply(&engine, true),
            Err(SyncEngineControlError::EngineNotRunning.to_string())
        );
        assert_eq!(engine.calls(), vec![true]);
    }

    #[test]
    fn tray_run_now_names_each_outcome_and_refuses_with_the_engine_off() {
        assert_eq!(
            run_now_reply(Ok(RunNowOutcome::Started)),
            Ok("a pipeline run started".to_string())
        );
        assert_eq!(
            run_now_reply(Ok(RunNowOutcome::Paused)),
            Ok("accepted; the engine is paused, so the run starts after Resume".to_string())
        );
        for accepted in [RunNowOutcome::Deferred, RunNowOutcome::AlreadyRunning] {
            let reply = run_now_reply(Ok(accepted)).expect("an accepted outcome is OK");
            assert!(!reply.is_empty());
        }
        assert_ne!(
            run_now_reply(Ok(RunNowOutcome::Deferred)),
            run_now_reply(Ok(RunNowOutcome::AlreadyRunning))
        );
        assert_eq!(
            run_now_reply(Ok(RunNowOutcome::EngineOff)),
            Err("the built-in engine is off".to_string())
        );
        assert_eq!(
            run_now_reply(Err(SyncEngineControlError::ShuttingDown)),
            Err(SyncEngineControlError::ShuttingDown.to_string())
        );
    }

    fn snapshot(window: WindowPresence, dock: DockVisibility) -> WindowSnapshot {
        WindowSnapshot {
            window,
            last_route: "/listen/2041d3ffbd275387".to_string(),
            playback: PlaybackStateReport::Playing,
            dock,
        }
    }

    fn status_of(inputs: StatusInputs) -> serde_json::Value {
        serde_json::from_str(&status_json_from(inputs).expect("status json")).expect("json")
    }

    #[test]
    fn status_reports_the_window_route_playback_pause_dock_launch_login_item_and_webkit() {
        let status = status_of(StatusInputs {
            verify_root_limit: VerifyRootLimitStatus::inactive(),
            window: snapshot(WindowPresence::Hidden, DockVisibility::Hidden),
            paused: Some(true),
            background_launch: true,
            login_item: LoginItemStatus::RequiresApproval,
            webkit: WebkitPids {
                web_content: Some(74625),
                gpu: Some(74623),
                network: None,
            },
            native_window: Some(NativeWindowReport {
                fullscreen: true,
                width: 1380.0,
                height: 880.0,
            }),
        });
        assert_eq!(
            status,
            serde_json::json!({
                "verify_root_limit": {"active": false, "status": "inactive", "limit": null},
                "window": "hidden",
                "last_route": "/listen/2041d3ffbd275387",
                "playback": "playing",
                "paused": true,
                "dock": "accessory",
                "background_launch": true,
                "login_item": {"adapter": "recording_fake", "status": "requires_approval"},
                "webkit": {"web_content": 74625, "gpu": 74623, "network": null},
                "native_window": {"fullscreen": true, "width": 1380.0, "height": 880.0},
            })
        );
    }

    #[test]
    fn status_words_cover_each_window_dock_and_login_item_state() {
        let words = |window, dock, login_item| {
            let status = status_of(StatusInputs {
                verify_root_limit: VerifyRootLimitStatus::inactive(),
                window: snapshot(window, dock),
                paused: None,
                background_launch: false,
                login_item,
                webkit: WebkitPids::default(),
                native_window: None,
            });
            (
                status["window"].clone(),
                status["dock"].clone(),
                status["login_item"]["status"].clone(),
                status["paused"].clone(),
            )
        };
        assert_eq!(
            words(
                WindowPresence::Open,
                DockVisibility::Visible,
                LoginItemStatus::Enabled
            ),
            (
                "open".into(),
                "regular".into(),
                "enabled".into(),
                serde_json::Value::Null
            )
        );
        assert_eq!(
            words(
                WindowPresence::Closed,
                DockVisibility::Visible,
                LoginItemStatus::NotRegistered
            ),
            (
                "closed".into(),
                "regular".into(),
                "not_registered".into(),
                serde_json::Value::Null
            )
        );
        assert_eq!(
            words(
                WindowPresence::Closed,
                DockVisibility::Hidden,
                LoginItemStatus::NotFound
            ),
            (
                "closed".into(),
                "accessory".into(),
                "not_found".into(),
                serde_json::Value::Null
            )
        );
    }

    #[test]
    fn the_background_launch_flag_follows_this_process_s_arguments_as_the_launch_reads_them() {
        let read = |args: &[&str]| {
            let args: Vec<String> = args.iter().map(|arg| arg.to_string()).collect();
            parse_launch_args(&args) == Ok(LaunchMode::Background)
        };
        assert!(read(&["--background"]));
        assert!(read(&["-psn_0_12345", "--background"]));
        assert!(!read(&[]));
        assert!(!read(&["-psn_0_12345"]));
        // The test binary's own arguments are not a background launch.
        assert!(!background_launch());
    }
}
