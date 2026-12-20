pub mod audio_server;
pub mod commands;
#[cfg(all(debug_assertions, target_os = "macos"))]
mod dev_drive;
pub mod engine_shell;
pub mod events;
mod login_item;
pub mod power;
pub mod provider_clients;
pub mod shutdown;
pub mod single_instance;
pub mod slskd_helper;
pub mod slskd_supervisor;
mod tray;
mod window_lifecycle;

use std::sync::{Arc, OnceLock};

use soulsync_core::analysis::{analyze_file, default_worker_count, AnalysisService};
use soulsync_core::app_db::AppDb;
use soulsync_core::app_paths::{AppPaths, DefaultAppDirs, DATA_DIR_ENV_VAR};
use soulsync_core::events::{CoalescingObserver, FACT_CHANGE_INTERVAL};
use soulsync_core::library::LibraryState;
use soulsync_core::secrets::{FileSecretStore, SecretStore};
use soulsync_core::settings::{LegacyMigrationPlan, LibraryRootMigrationOutcome, SettingsStore};
use soulsync_core::waveform::WaveformService;
use soulsync_sync::clock::{Clock, SystemClock};
use soulsync_sync::logging::RotatingFileWriter;
use soulsync_sync::manual_search::ManualSearchService;
use soulsync_sync::pipeline::PipelinePacingConfig;
use soulsync_sync::runtime::EngineRuntime;
use soulsync_sync::scheduler::{ScheduleTimeZone, SchedulerIntervals};
use soulsync_sync::settings::EngineSettings;
use soulsync_sync::slskd::SearchGate;
use soulsync_sync::songs::{SongLifecycle, SongStore};
use soulsync_sync::status::EngineStatusStore;
use soulsync_sync::yt_dlp::YtDlpPaths;
use tauri::{Emitter, Manager};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::Layer;

use crate::audio_server::EmbeddedAudioServer;
use crate::cli::LaunchMode;
use crate::commands::AppState;
use crate::engine_shell::{
    CoalescingRescanTrigger, DestRescan, EngineLogFilter, EngineLogSink, EngineReadiness,
    EngineSlskd, EngineWiring, OutageLogGate, ReadinessStatusObserver, SyncEngineController,
};
use crate::events::{
    EngineLibraryObserver, TauriEngineStatusObserver, TauriObserver, TauriSyncEventObserver,
    EVENT_ANALYSIS_PROGRESS,
};
use crate::power::NsWorkspacePowerNotifications;
use crate::provider_clients::{
    build_provider_services, HttpProviderClientFactory, ProviderServiceDeps, ProviderServices,
};
use crate::shutdown::{AppQuitCoordinator, QuitTrigger, SigtermHandler};
use crate::single_instance::{
    AcquireOutcome, InstanceCommand, ResponseStatus, RunNowOutcome, SingleInstanceGuard,
};
use crate::slskd_supervisor::SlskdSupervisor;
use crate::window_lifecycle::{
    exit_decision, ExitDecision, ExitSignal, LaunchWindow, MainWindow, OpenSource, StartupInput,
};

fn resolve_app_paths(app: &tauri::AppHandle) -> Result<AppPaths, Box<dyn std::error::Error>> {
    let data_dir_override = match std::env::var(DATA_DIR_ENV_VAR) {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("{DATA_DIR_ENV_VAR} is not valid UTF-8"),
            )
            .into());
        }
    };
    Ok(AppPaths::resolve(
        DefaultAppDirs {
            data_dir: app.path().app_data_dir()?,
            cache_dir: app.path().app_cache_dir()?,
        },
        data_dir_override.as_deref(),
    ))
}

/// Runs inside `Builder::build()` before window creation, `AppDb`, the audio server, or helper
/// supervisors start so a second launch on the same data folder forwards its CLI arguments and
/// exits cleanly without opening a window or touching the app database.
/// The controller `soulsync run-now` reaches, set once the app has built it.
type RunNowTarget = Arc<OnceLock<Arc<SyncEngineController>>>;

/// Answer `soulsync run-now` from the socket listener thread.
fn answer_run_now(target: &RunNowTarget) -> ResponseStatus {
    let Some(sync_engine) = target.get() else {
        return ResponseStatus::Rejected {
            reason: "SoulSync is still starting; try again in a moment".to_string(),
        };
    };
    tracing::info!(target: "soulsync_desktop_lib::engine_shell", "run-now requested");
    match sync_engine.run_now() {
        Ok(outcome) => {
            if outcome == RunNowOutcome::EngineOff {
                tracing::info!(target: "soulsync_desktop_lib", "run-now refused: built-in engine is off");
            }
            ResponseStatus::RunNow { outcome }
        }
        Err(err) => {
            tracing::warn!(target: "soulsync_desktop_lib::engine_shell", cause = %err, "run-now refused");
            ResponseStatus::Rejected {
                reason: err.to_string(),
            }
        }
    }
}

fn single_instance_plugin(run_now_target: RunNowTarget) -> tauri::plugin::TauriPlugin<tauri::Wry> {
    tauri::plugin::Builder::new("single-instance")
        .setup(move |app, _api| {
            let app_paths = resolve_app_paths(app)?;
            if app_paths.is_overridden {
                tracing::info!(
                    "data folder override active ({DATA_DIR_ENV_VAR}): data_dir={}, cache_dir={}",
                    app_paths.data_dir.display(),
                    app_paths.cache_dir.display()
                );
            }

            let launch_args: Vec<String> = std::env::args_os()
                .skip(1)
                .map(|arg| arg.to_string_lossy().into_owned())
                .collect();
            let focus_handle = app.clone();
            let run_now_target = Arc::clone(&run_now_target);
            match single_instance::acquire(
                &app_paths.data_dir,
                InstanceCommand::Launch { args: launch_args },
                move |command| match command {
                    InstanceCommand::Launch { args } => {
                        match window_lifecycle::second_launch_window(&args) {
                            LaunchWindow::Open => {
                                tracing::info!(
                                    "received second launch on single-instance socket ({} args); opening main window",
                                    args.len()
                                );
                                window_lifecycle::open_requested(
                                    &focus_handle,
                                    OpenSource::SecondLaunch,
                                );
                            }
                            LaunchWindow::Closed => tracing::info!(
                                "received second launch with --background on single-instance socket; main window left as it is"
                            ),
                        }
                        ResponseStatus::Accepted
                    }
                    InstanceCommand::RunNow => answer_run_now(&run_now_target),
                },
            )
            .map_err(std::io::Error::other)?
            {
                AcquireOutcome::Primary(guard) => {
                    tracing::info!(
                        "single-instance guard bound at {}",
                        guard.socket_path().display()
                    );
                    app.manage(Arc::new(guard));
                    app.manage(app_paths);
                }
                AcquireOutcome::AlreadyRunning(status) => {
                    tracing::info!(
                        "another SoulSync instance is already running for {} ({status:?}); exiting",
                        app_paths.data_dir.display()
                    );
                    std::process::exit(0);
                }
            }
            Ok(())
        })
        .build()
}

/// Run the one-time library roots migration. A failure is logged and never stops the launch:
/// both library roots stay unset (`None`) and nothing is written, so the next launch tries again.
/// Saving any setting before then ends the retries, because the migration counts a non-empty
/// `settings` table as done.
fn migrate_library_roots_at_launch(
    settings: &SettingsStore,
    plan: &LegacyMigrationPlan,
) -> Option<LibraryRootMigrationOutcome> {
    match settings.migrate_legacy_library_roots(plan) {
        Ok(outcome) => {
            tracing::info!("library root migration completed: {outcome:?}");
            Some(outcome)
        }
        Err(err) => {
            tracing::error!(
                cause = %err,
                "library root migration failed; library roots stay unset"
            );
            None
        }
    }
}

fn run_tauri_quit(app_handle: &tauri::AppHandle, trigger: QuitTrigger) {
    if let Some(quit) = app_handle.try_state::<Arc<AppQuitCoordinator>>() {
        quit.run(trigger);
    } else if let Some(guard) = app_handle.try_state::<Arc<SingleInstanceGuard>>() {
        guard.release();
    }
}

/// A window close keeps SoulSync running; every quit runs `AppQuitCoordinator`, which runs once.
fn on_exit_signal(app_handle: &tauri::AppHandle, signal: ExitSignal) -> ExitDecision {
    let decision = exit_decision(signal);
    if let ExitDecision::Quit(trigger) = decision {
        run_tauri_quit(app_handle, trigger);
    }
    decision
}

/// Start the app for a launch [`cli::launch_app`] accepted.
pub(crate) fn run(launch_mode: LaunchMode) {
    // Standard output (app.log in verify runs) keeps every line under RUST_LOG. engine.log gets
    // the engine targets at INFO and above through its own filter, so RUST_LOG cannot hide its
    // contract lines; it writes nothing until the built-in engine starts.
    let engine_log = EngineLogSink::new();
    let outage_log_gate = OutageLogGate::new();
    let stdout_layer = tracing_subscriber::fmt::layer().with_filter(
        tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
    );
    let engine_layer = tracing_subscriber::fmt::layer()
        .with_ansi(false)
        .with_writer(engine_log.clone())
        .with_filter(EngineLogFilter::new(outage_log_gate.clone()));
    let _ = tracing_subscriber::registry()
        .with(stdout_layer)
        .with(engine_layer)
        .try_init();

    let run_now_target: RunNowTarget = Arc::new(OnceLock::new());
    let setup_run_now_target = Arc::clone(&run_now_target);

    let app = tauri::Builder::default()
        .manage(MainWindow::new())
        .plugin(single_instance_plugin(run_now_target))
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_opener::init())
        .setup(move |app| {
            // First, while AppKit still handles the launch's Apple event: whether macOS started
            // this launch as the login item.
            let launch_origin = login_item::this_launch_origin();
            let startup_plan = window_lifecycle::startup_plan(StartupInput {
                launch_mode,
                origin: launch_origin,
            });
            app.manage(login_item::LoginItem::for_this_build());
            let app_paths = app.state::<AppPaths>().inner().clone();
            let single_instance_guard = Arc::clone(app.state::<Arc<SingleInstanceGuard>>().inner());

            let cache_db_path = app_paths.cache_db_path();
            let app_db_path = app_paths.app_db_path();
            let secrets_path = app_paths.secrets_path();

            let tauri_observer = Arc::new(TauriObserver::new(app.handle().clone()));
            let observer = Arc::new(CoalescingObserver::new(
                tauri_observer.clone(),
                FACT_CHANGE_INTERVAL,
            ));
            let app_db = Arc::new(
                AppDb::open(
                    &app_db_path,
                    &[
                        soulsync_core::core_migrations(),
                        soulsync_sync::sync_migrations(),
                    ],
                )
                .map_err(std::io::Error::other)?,
            );
            let settings = SettingsStore::new(Arc::clone(&app_db));
            #[cfg(debug_assertions)]
            if let Some(limit) = settings.verify_root_limit() {
                match limit {
                    soulsync_core::root_limit::VerifyRootLimit::Active {
                        canonical_dir, ..
                    } => {
                        tracing::info!(
                            "verify root limit active ({}): library roots restricted to folders inside {}",
                            soulsync_core::root_limit::VERIFY_ROOT_LIMIT_ENV_VAR,
                            canonical_dir.display()
                        );
                    }
                    soulsync_core::root_limit::VerifyRootLimit::Invalid { reason, .. } => {
                        tracing::warn!(
                            "verify root limit invalid ({}): {reason}; refusing all library roots (fail closed)",
                            soulsync_core::root_limit::VERIFY_ROOT_LIMIT_ENV_VAR
                        );
                    }
                }
            }
            migrate_library_roots_at_launch(
                &settings,
                &LegacyMigrationPlan::for_app_paths(&app_paths),
            );
            let secrets: Arc<dyn SecretStore> = Arc::new(FileSecretStore::new(secrets_path));
            let engine_settings = EngineSettings::new(settings.clone(), Arc::clone(&secrets));
            let dock_settings = settings.clone();
            // engine.log at <data folder>/logs/engine.log. Opening only checks the path: the
            // file and its folder appear when the built-in engine starts.
            match RotatingFileWriter::open(&app_paths.engine_log_path()) {
                Ok(writer) => {
                    engine_log.attach(writer);
                }
                Err(err) => tracing::warn!("engine.log unavailable: {err}"),
            }
            let readiness = Arc::new(EngineReadiness::new(outage_log_gate.clone()));
            let engine_status_observer = Arc::new(ReadinessStatusObserver::new(
                Arc::clone(&readiness),
                Arc::new(TauriEngineStatusObserver::new(app.handle().clone())),
            ));
            let engine_status = Arc::new(EngineStatusStore::new_disabled(engine_status_observer));
            let engine_runtime = Arc::new(EngineRuntime::new().map_err(std::io::Error::other)?);
            let slskd_supervisor = Arc::new(SlskdSupervisor::new(
                app_paths.clone(),
                settings.clone(),
                engine_settings.clone(),
                Arc::clone(&engine_status),
            ));
            // Phase 4 providers. Wiring builds no provider client, so nothing here can fail,
            // makes a request, binds a socket or starts a thread. Each client is built on first
            // use or when the built-in engine starts, and a client that fails to build is
            // reported through EngineStatus instead of stopping the launch.
            let engine_clock: Arc<dyn Clock> = Arc::new(SystemClock);
            let song_store = SongStore::new(Arc::clone(&app_db));
            // The engine's clock stamps staged binding releases, so the 7 days the staging
            // delete rule waits are measured on the clock the engine runs on.
            let song_lifecycle =
                SongLifecycle::with_clock(song_store.clone(), Arc::clone(&engine_clock));
            let ProviderServices {
                clients: provider_clients,
                yt_dlp_manager,
                sources,
                source_probe,
                tracklists,
                spotify_auth,
            } = build_provider_services(
                Arc::new(HttpProviderClientFactory),
                ProviderServiceDeps {
                    app_db: Arc::clone(&app_db),
                    engine_settings: engine_settings.clone(),
                    engine_status: Arc::clone(&engine_status),
                    song_store: song_store.clone(),
                    song_lifecycle: song_lifecycle.clone(),
                    yt_dlp_paths: YtDlpPaths::from_data_dir(&app_paths.data_dir),
                },
            );

            let sync_engine = Arc::new(SyncEngineController::with_yt_dlp(
                engine_settings,
                engine_status,
                slskd_supervisor,
                Arc::clone(&engine_runtime),
                yt_dlp_manager,
                provider_clients,
            ));
            // One search gate for the engine: manual searches and pipeline runs share it.
            let search_gate = SearchGate::new(Arc::clone(&engine_clock));
            let manual_search = ManualSearchService::with_search_gate(
                song_store.clone(),
                song_lifecycle.clone(),
                search_gate.clone(),
            );
            let rescan_trigger = CoalescingRescanTrigger::new();
            // Wiring only: nothing is built or started until the built-in engine starts.
            sync_engine
                .attach_engine(EngineWiring {
                    app_paths: app_paths.clone(),
                    db: Arc::clone(&app_db),
                    settings: settings.clone(),
                    song_store: song_store.clone(),
                    lifecycle: song_lifecycle.clone(),
                    sources: sources.clone(),
                    clock: engine_clock,
                    slskd: EngineSlskd::Supervised,
                    search_gate,
                    events: Arc::new(TauriSyncEventObserver::new(app.handle().clone())),
                    rescan: Arc::new(rescan_trigger.clone()),
                    power: Arc::new(NsWorkspacePowerNotifications),
                    engine_log: Some(engine_log.clone()),
                    readiness,
                    time_zone: ScheduleTimeZone::SystemLocal,
                    intervals: SchedulerIntervals::default(),
                    pipeline_pacing: PipelinePacingConfig::default(),
                    launch_origin,
                })
                .map_err(std::io::Error::other)?;
            let _ = setup_run_now_target.set(Arc::clone(&sync_engine));
            let tray_engine = Arc::clone(&sync_engine);

            let library = LibraryState::new(
                app_paths.data_dir.clone(),
                cache_db_path.clone(),
                Arc::clone(&app_db),
                Arc::new(EngineLibraryObserver::new(observer, sync_engine.clone())),
            )
            .map_err(std::io::Error::other)?;
            let dest_rescan: Arc<dyn DestRescan> = library.clone();
            rescan_trigger.set_target(&dest_rescan);

            // Analysis starts with the backlog of the first scan and wakes on each rescan.
            let progress_app = app.handle().clone();
            let analysis = AnalysisService::new(
                Arc::clone(&library),
                default_worker_count(),
                Arc::new(analyze_file),
                Arc::new(move |progress| {
                    if let Err(err) = progress_app.emit(EVENT_ANALYSIS_PROGRESS, progress) {
                        tracing::warn!("failed to emit {EVENT_ANALYSIS_PROGRESS}: {err}");
                    }
                }),
            );
            tauri_observer.set_analysis(&analysis);
            let waveforms = Arc::new(
                WaveformService::new(cache_db_path).map_err(std::io::Error::other)?,
            );

            // Start the embedded Axum + tower-http loopback Range server on 127.0.0.1:0
            let server = tauri::async_runtime::block_on(EmbeddedAudioServer::start(Arc::clone(
                &library,
            )))
            .map_err(std::io::Error::other)?;

            let endpoint = server.endpoint.clone();
            tracing::info!(
                "SoulSync embedded audio server listening at {}",
                endpoint.base_url
            );

            // Register the unified quit coordinator and SIGTERM handler before starting the slskd
            // helper so `kill -TERM` at any point stops slskd, shuts down EngineRuntime,
            // checkpoints AppDb WAL, and removes the single-instance socket.
            let quit_coordinator = Arc::new(AppQuitCoordinator::new(
                Arc::clone(&sync_engine),
                Arc::clone(&engine_runtime),
                Arc::clone(&app_db),
                single_instance_guard,
            ));
            let sigterm_quit = Arc::clone(&quit_coordinator);
            let sigterm_handler = SigtermHandler::install(move || {
                tracing::info!("received SIGTERM; running unified quit path");
                sigterm_quit.run_and_exit(QuitTrigger::Sigterm, 0, |code| {
                    std::process::exit(code);
                });
            })
            .map_err(std::io::Error::other)?;
            app.manage(quit_coordinator);
            app.manage(sigterm_handler);

            // Always reap any leftover slskd.pid for this data folder; start the slskd helper and
            // the yt-dlp upkeep task only when the built-in engine switch is enabled. Both run on
            // EngineRuntime, so neither delays window creation.
            match sync_engine.startup() {
                Ok(status) => {
                    tracing::info!(
                        "sync engine startup completed: built_in_engine={}, slskd={:?}",
                        status.built_in_engine(),
                        status.slskd()
                    );
                }
                Err(err) => {
                    tracing::warn!("sync engine startup failed: {err}");
                }
            }

            // Keep the server task handle alive for the entire app lifetime.
            app.manage(server);
            app.manage(AppState {
                library: Arc::clone(&library),
                settings,
                secrets,
                engine_runtime,
                sync_engine,
                song_store,
                song_lifecycle,
                sources,
                source_probe,
                tracklists,
                spotify_auth,
                manual_search,
                waveforms,
                analysis,
                stream_endpoint: endpoint,
                data_dir: app_paths.data_dir.clone(),
            });

            // Warm up library index in background so UI opens instantaneously.
            let warmup_lib = Arc::clone(&library);
            tauri::async_runtime::spawn_blocking(move || {
                if let Err(err) = warmup_lib.ensure_scanned() {
                    tracing::warn!("initial background library scan skipped/failed: {err}");
                }
            });

            // Debug builds only: webview snapshot hook for agent verification runs.
            #[cfg(all(debug_assertions, target_os = "macos"))]
            dev_drive::start(app.handle());

            // The tray first, then the window, which opens once the app state the page reads is
            // managed. A tray that fails to build never stops the launch.
            tray::start(
                || tray::build(app.handle(), tray_engine),
                || {
                    window_lifecycle::start_window(
                        startup_plan.window,
                        || window_lifecycle::open_requested(app.handle(), OpenSource::Launch),
                        || {
                            window_lifecycle::hide_dock_icon_setting_changed(
                                app.handle(),
                                window_lifecycle::startup_dock_setting(&dock_settings),
                            )
                        },
                    )
                },
            );

            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            commands::list_roots,
            commands::list_playlists,
            commands::get_playlist,
            commands::get_track,
            commands::search_tracks,
            commands::list_tracks,
            commands::get_folder_tree,
            commands::create_folder,
            commands::rename_folder,
            commands::move_tracks,
            commands::delete_track,
            commands::list_tags,
            commands::create_tag,
            commands::rename_tag,
            commands::recolour_tag,
            commands::delete_tag,
            commands::set_track_tags,
            commands::rescan_library,
            commands::get_track_waveform,
            commands::get_analysis_progress,
            commands::get_stream_base_url,
            commands::pick_folder,
            commands::reveal_in_finder,
            commands::get_library_root_config,
            commands::set_library_root,
            commands::set_share_root,
            commands::get_engine_status,
            commands::get_engine_settings,
            commands::set_built_in_engine,
            commands::get_soulseek_account_status,
            commands::set_soulseek_credentials,
            commands::list_sources,
            commands::create_source,
            commands::update_source,
            commands::delete_source,
            commands::sync_source,
            commands::get_source_songs,
            commands::probe_source,
            commands::get_song_tracklist,
            commands::get_provider_credentials_status,
            commands::set_anthropic_api_key,
            commands::set_discogs_token,
            commands::set_spotify_app_credentials,
            commands::start_spotify_auth,
            commands::complete_spotify_auth_url,
            commands::cancel_spotify_auth,
            commands::disconnect_spotify,
            commands::manual_search_song,
            commands::browse_peer_folder,
            commands::enqueue_search_result,
            commands::enqueue_peer_folder,
            commands::get_downloads,
            commands::retry_download,
            commands::delete_download,
            commands::get_activity,
            commands::trigger_pipeline,
            commands::trigger_delivery,
            commands::get_sync_settings,
            commands::update_sync_settings,
            commands::report_window_route,
            commands::report_playback_state,
            commands::get_hide_dock_icon_when_closed,
            commands::set_hide_dock_icon_when_closed,
            commands::get_onboarding_due,
            commands::complete_onboarding,
            commands::get_data_folder_override_active,
            commands::get_open_at_login,
            commands::set_open_at_login,
            commands::open_login_items_settings,
            #[cfg(debug_assertions)]
            commands::simulate_power_event,
        ])
        .build(tauri::generate_context!())
        .expect("error while building SoulSync desktop application");

    app.run(|app_handle, event| match event {
        tauri::RunEvent::ExitRequested { code, api, .. } => {
            let signal = ExitSignal::ExitRequested { code };
            if on_exit_signal(app_handle, signal) == ExitDecision::KeepRunning {
                api.prevent_exit();
            }
        }
        tauri::RunEvent::Exit => {
            on_exit_signal(app_handle, ExitSignal::Exit);
        }
        #[cfg(target_os = "macos")]
        tauri::RunEvent::Reopen {
            has_visible_windows: false,
            ..
        } => window_lifecycle::open_requested(app_handle, OpenSource::Dock),
        _ => {}
    });
}

/// CLI subcommands that talk to the running app over the single-instance socket and exit before
/// Tauri initializes.
pub mod cli {
    use std::io::Write;
    use std::path::{Path, PathBuf};

    use soulsync_core::app_paths::{AppPaths, DefaultAppDirs, DATA_DIR_ENV_VAR};

    use crate::single_instance::{
        self, InstanceCommand, ResponseStatus, RunNowOutcome, SingleInstanceError,
        DEFAULT_SOCKET_FOLDER,
    };

    /// The running app took the request.
    pub const EXIT_ACCEPTED: i32 = 0;
    /// No app runs for the data folder, the engine is off, a run is already in progress, or the
    /// app refused the request.
    pub const EXIT_REFUSED: i32 = 1;
    /// The command line is wrong.
    pub const EXIT_USAGE: i32 = 2;

    const RUN_NOW: &str = "run-now";
    const DATA_DIR_FLAG: &str = "--data-dir";
    const BUNDLE_IDENTIFIER: &str = "com.soulsync.desktop";
    const USAGE: &str = "usage: soulsync run-now [--data-dir <path>]";

    /// The launch flag that starts the app with the tray only and no window.
    const BACKGROUND_FLAG: &str = "--background";

    /// The usage of every command and of the app launch.
    pub const APP_USAGE: &str = "usage: soulsync [--background]
       soulsync import --songs-db <path> --env <path> --spotify-cache <path>
       soulsync reset-engine-data
       soulsync run-now [--data-dir <path>]
The data folder is SOULSYNC_DATA_DIR, else ~/Library/Application Support/com.soulsync.desktop.";

    /// How the launch arguments ask the app to start.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum LaunchMode {
        /// No arguments: the app opens its window.
        Window,
        /// `--background`: the app starts with the tray only and no window.
        Background,
    }

    /// Why the launch arguments start nothing.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(crate) enum LaunchArgsError {
        /// An argument that does not start with `-`, such as the typo `imprt`.
        UnknownCommand(String),
        /// A flag other than `--background` and the process serial number.
        UnknownArgument(String),
        /// `--background` given more than once.
        RepeatedBackground,
    }

    impl std::fmt::Display for LaunchArgsError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                Self::UnknownCommand(arg) => write!(f, "unknown command {arg:?}"),
                Self::UnknownArgument(arg) => write!(f, "unknown argument {arg:?}"),
                Self::RepeatedBackground => write!(f, "{BACKGROUND_FLAG} given more than once"),
            }
        }
    }

    impl std::error::Error for LaunchArgsError {}

    /// Read the arguments of an app launch (without `argv[0]`). The app starts only with no
    /// arguments, with one `--background`, and with any process serial number argument
    /// `-psn_<high>_<low>` that LaunchServices passed in macOS releases before 26. Every other
    /// argument is refused, so a mistyped command never opens the app on a data folder.
    pub(crate) fn parse_launch_args(args: &[String]) -> Result<LaunchMode, LaunchArgsError> {
        let mut mode = LaunchMode::Window;
        for arg in args {
            if arg == BACKGROUND_FLAG {
                if mode == LaunchMode::Background {
                    return Err(LaunchArgsError::RepeatedBackground);
                }
                mode = LaunchMode::Background;
            } else if !is_process_serial_number(arg) {
                return Err(if arg.starts_with('-') {
                    LaunchArgsError::UnknownArgument(arg.clone())
                } else {
                    LaunchArgsError::UnknownCommand(arg.clone())
                });
            }
        }
        Ok(mode)
    }

    fn is_process_serial_number(arg: &str) -> bool {
        let Some(number) = arg.strip_prefix("-psn_") else {
            return false;
        };
        match number.split_once('_') {
            Some((high, low)) => [high, low]
                .iter()
                .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit())),
            None => false,
        }
    }

    /// Start the app for the launch arguments `args` (without `argv[0]`), or print why not with
    /// the usage and return [`EXIT_USAGE`] before anything opens the data folder.
    pub fn launch_app(args: &[String]) -> i32 {
        match accepted_launch_mode(args, &mut std::io::stderr()) {
            Ok(launch_mode) => {
                crate::run(launch_mode);
                EXIT_ACCEPTED
            }
            Err(code) => code,
        }
    }

    /// The launch mode of a launch, or the exit code of its refusal after the refusal is written
    /// to `err`.
    pub(crate) fn accepted_launch_mode(
        args: &[String],
        err: &mut dyn Write,
    ) -> Result<LaunchMode, i32> {
        match parse_launch_args(args) {
            Ok(launch_mode) => Ok(launch_mode),
            Err(refusal) => {
                let _ = writeln!(err, "soulsync: {refusal}\n{APP_USAGE}");
                Err(EXIT_USAGE)
            }
        }
    }

    /// Run the CLI subcommand named by `args` (without `argv[0]`), or return `None` when `args`
    /// name no subcommand and the app should start as usual.
    pub fn run(args: &[String]) -> Option<i32> {
        if args.first().map(String::as_str) != Some(RUN_NOW) {
            return None;
        }
        let env_override = match data_dir_env_override() {
            Ok(value) => value,
            Err(err) => {
                eprintln!("soulsync run-now: {err}");
                return Some(EXIT_USAGE);
            }
        };
        let home = home_from_env();
        let stdout = std::io::stdout();
        let stderr = std::io::stderr();
        Some(run_now(
            &args[1..],
            env_override.as_deref(),
            home.as_deref(),
            Path::new(DEFAULT_SOCKET_FOLDER),
            &mut stdout.lock(),
            &mut stderr.lock(),
        ))
    }

    /// `soulsync run-now [--data-dir <path>]` against the socket folder `socket_folder`.
    pub(crate) fn run_now(
        args: &[String],
        env_override: Option<&str>,
        home: Option<&Path>,
        socket_folder: &Path,
        out: &mut dyn Write,
        err: &mut dyn Write,
    ) -> i32 {
        let flag = match parse_run_now_args(args) {
            Ok(flag) => flag,
            Err(message) => {
                let _ = writeln!(err, "soulsync run-now: {message}\n{USAGE}");
                return EXIT_USAGE;
            }
        };
        let data_folder = match resolve_data_folder(flag.as_deref(), env_override, home) {
            Ok(folder) => folder,
            Err(message) => {
                let _ = writeln!(err, "soulsync run-now: {message}");
                return EXIT_USAGE;
            }
        };
        match single_instance::send_command_in(socket_folder, &data_folder, InstanceCommand::RunNow)
        {
            Ok(ResponseStatus::RunNow { outcome }) => report_outcome(outcome, out, err),
            Ok(ResponseStatus::Rejected { reason }) => {
                let _ = writeln!(err, "soulsync run-now: the running app refused: {reason}");
                EXIT_REFUSED
            }
            Ok(ResponseStatus::Accepted) => {
                let _ = writeln!(
                    err,
                    "soulsync run-now: the running app does not support run-now; nothing ran"
                );
                EXIT_REFUSED
            }
            Err(SingleInstanceError::NotRunning { data_folder }) => {
                let _ = writeln!(
                    err,
                    "soulsync run-now: no SoulSync app is running for data folder {}; start the app first",
                    data_folder.display()
                );
                EXIT_REFUSED
            }
            Err(source) => {
                let _ = writeln!(err, "soulsync run-now: {source}");
                EXIT_REFUSED
            }
        }
    }

    fn report_outcome(outcome: RunNowOutcome, out: &mut dyn Write, err: &mut dyn Write) -> i32 {
        match outcome {
            RunNowOutcome::Started => {
                let _ = writeln!(out, "soulsync run-now: a pipeline run started");
                EXIT_ACCEPTED
            }
            RunNowOutcome::Paused => {
                let _ = writeln!(
                    out,
                    "soulsync run-now: accepted; the engine is paused, so the run starts after Resume"
                );
                EXIT_ACCEPTED
            }
            RunNowOutcome::Deferred => {
                let _ = writeln!(
                    out,
                    "soulsync run-now: accepted; the run starts once the engine has finished starting or slskd is logged in"
                );
                EXIT_ACCEPTED
            }
            RunNowOutcome::AlreadyRunning => {
                let _ = writeln!(
                    err,
                    "soulsync run-now: a pipeline run is already in progress; no second run started"
                );
                EXIT_REFUSED
            }
            RunNowOutcome::EngineOff => {
                let _ = writeln!(
                    err,
                    "soulsync run-now: the built-in engine is turned off; turn it on in Settings first"
                );
                EXIT_REFUSED
            }
        }
    }

    /// The `--data-dir` value, if any.
    fn parse_run_now_args(args: &[String]) -> Result<Option<String>, String> {
        let mut data_dir = None;
        let mut rest = args.iter();
        while let Some(arg) = rest.next() {
            let value = if arg == DATA_DIR_FLAG {
                rest.next()
                    .cloned()
                    .ok_or_else(|| format!("{DATA_DIR_FLAG} needs a path"))?
            } else if let Some(value) = arg.strip_prefix("--data-dir=") {
                value.to_string()
            } else {
                return Err(format!("unknown argument {arg:?}"));
            };
            if value.trim().is_empty() {
                return Err(format!("{DATA_DIR_FLAG} needs a path"));
            }
            if data_dir.replace(value).is_some() {
                return Err(format!("{DATA_DIR_FLAG} given more than once"));
            }
        }
        Ok(data_dir)
    }

    /// `--data-dir`, else the data folder rule of [`resolve_app_paths`].
    fn resolve_data_folder(
        flag: Option<&str>,
        env_override: Option<&str>,
        home: Option<&Path>,
    ) -> Result<PathBuf, String> {
        if let Some(flag) = flag {
            return Ok(PathBuf::from(flag));
        }
        match resolve_app_paths(env_override, home) {
            Ok(paths) => Ok(paths.data_dir),
            Err(DataFolderError::HomeNotSet) => Err(format!(
                "HOME is not set; pass {DATA_DIR_FLAG} or set {DATA_DIR_ENV_VAR}"
            )),
            Err(err) => Err(err.to_string()),
        }
    }

    /// Why a CLI subcommand cannot find the data folder.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum DataFolderError {
        /// `SOULSYNC_DATA_DIR` is set to a value that is not UTF-8.
        EnvNotUnicode,
        /// Neither `SOULSYNC_DATA_DIR` nor `HOME` is set.
        HomeNotSet,
    }

    impl std::fmt::Display for DataFolderError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                Self::EnvNotUnicode => write!(f, "{DATA_DIR_ENV_VAR} is not valid UTF-8"),
                Self::HomeNotSet => write!(f, "HOME is not set; set {DATA_DIR_ENV_VAR}"),
            }
        }
    }

    impl std::error::Error for DataFolderError {}

    /// The app paths every CLI subcommand uses, from `SOULSYNC_DATA_DIR` and `HOME` in the
    /// process environment. See [`resolve_app_paths`].
    pub fn app_paths_from_env() -> Result<AppPaths, DataFolderError> {
        let env_override = data_dir_env_override()?;
        resolve_app_paths(env_override.as_deref(), home_from_env().as_deref())
    }

    fn data_dir_env_override() -> Result<Option<String>, DataFolderError> {
        match std::env::var(DATA_DIR_ENV_VAR) {
            Ok(value) => Ok(Some(value)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => Err(DataFolderError::EnvNotUnicode),
        }
    }

    fn home_from_env() -> Option<PathBuf> {
        std::env::var_os("HOME").map(PathBuf::from)
    }

    /// `SOULSYNC_DATA_DIR`, else `~/Library/Application Support/com.soulsync.desktop`: the data
    /// folder the app itself uses. A blank `SOULSYNC_DATA_DIR` counts as unset.
    fn resolve_app_paths(
        env_override: Option<&str>,
        home: Option<&Path>,
    ) -> Result<AppPaths, DataFolderError> {
        let env_override = env_override.filter(|value| !value.trim().is_empty());
        let home = match (env_override, home) {
            (Some(_), home) => home.map(Path::to_path_buf).unwrap_or_default(),
            (None, Some(home)) => home.to_path_buf(),
            (None, None) => return Err(DataFolderError::HomeNotSet),
        };
        Ok(AppPaths::resolve(
            DefaultAppDirs {
                data_dir: home
                    .join("Library")
                    .join("Application Support")
                    .join(BUNDLE_IDENTIFIER),
                cache_dir: home.join("Library").join("Caches").join(BUNDLE_IDENTIFIER),
            },
            env_override,
        ))
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        use std::sync::{Arc, Mutex};

        use crate::single_instance::{acquire_in, AcquireOutcome};

        fn args(raw: &[&str]) -> Vec<String> {
            raw.iter().map(|arg| arg.to_string()).collect()
        }

        fn run_captured(
            raw: &[&str],
            env_override: Option<&str>,
            home: Option<&Path>,
            socket_folder: &Path,
        ) -> (i32, String, String) {
            let mut out = Vec::new();
            let mut err = Vec::new();
            let code = run_now(
                &args(raw),
                env_override,
                home,
                socket_folder,
                &mut out,
                &mut err,
            );
            (
                code,
                String::from_utf8(out).expect("utf8"),
                String::from_utf8(err).expect("utf8"),
            )
        }

        #[test]
        fn no_arguments_or_a_process_serial_number_open_the_window() {
            for launch in [vec![], vec!["-psn_0_12345"]] {
                assert_eq!(
                    parse_launch_args(&args(&launch)),
                    Ok(LaunchMode::Window),
                    "{launch:?}"
                );
            }
        }

        #[test]
        fn one_background_flag_starts_with_no_window() {
            for launch in [
                vec!["--background"],
                vec!["-psn_0_12345", "--background"],
                vec!["--background", "-psn_0_12345"],
            ] {
                assert_eq!(
                    parse_launch_args(&args(&launch)),
                    Ok(LaunchMode::Background),
                    "{launch:?}"
                );
            }
        }

        #[test]
        fn every_other_launch_is_refused() {
            for (refused, error) in [
                (
                    vec!["--background", "--background"],
                    LaunchArgsError::RepeatedBackground,
                ),
                (
                    vec!["--background", "-psn_0_1", "--background"],
                    LaunchArgsError::RepeatedBackground,
                ),
                (
                    vec!["--background", "import"],
                    LaunchArgsError::UnknownCommand("import".into()),
                ),
                (
                    vec!["--background", "run-now"],
                    LaunchArgsError::UnknownCommand("run-now".into()),
                ),
                (
                    vec!["--Background"],
                    LaunchArgsError::UnknownArgument("--Background".into()),
                ),
                (
                    vec!["--background=1"],
                    LaunchArgsError::UnknownArgument("--background=1".into()),
                ),
                (
                    vec!["-background"],
                    LaunchArgsError::UnknownArgument("-background".into()),
                ),
                (
                    vec!["--songs-db", "x", "--background"],
                    LaunchArgsError::UnknownArgument("--songs-db".into()),
                ),
                (
                    vec!["--data-dir=/tmp/a", "--background"],
                    LaunchArgsError::UnknownArgument("--data-dir=/tmp/a".into()),
                ),
                (
                    vec!["imprt"],
                    LaunchArgsError::UnknownCommand("imprt".into()),
                ),
                (
                    vec!["import"],
                    LaunchArgsError::UnknownCommand("import".into()),
                ),
                (
                    vec!["background"],
                    LaunchArgsError::UnknownCommand("background".into()),
                ),
                (vec![""], LaunchArgsError::UnknownCommand(String::new())),
                (
                    vec!["-psn_"],
                    LaunchArgsError::UnknownArgument("-psn_".into()),
                ),
                (
                    vec!["-psn_0"],
                    LaunchArgsError::UnknownArgument("-psn_0".into()),
                ),
                (
                    vec!["-psn_0_"],
                    LaunchArgsError::UnknownArgument("-psn_0_".into()),
                ),
                (
                    vec!["-psn_x_1"],
                    LaunchArgsError::UnknownArgument("-psn_x_1".into()),
                ),
                (
                    vec!["-psn_0_1", "--songs-db", "x"],
                    LaunchArgsError::UnknownArgument("--songs-db".into()),
                ),
                (
                    vec!["-NSDocumentRevisionsDebugMode", "YES"],
                    LaunchArgsError::UnknownArgument("-NSDocumentRevisionsDebugMode".into()),
                ),
                (vec!["-x"], LaunchArgsError::UnknownArgument("-x".into())),
            ] {
                assert_eq!(
                    parse_launch_args(&args(&refused)),
                    Err(error),
                    "{refused:?}"
                );
            }
        }

        #[test]
        fn a_refused_launch_exits_2_with_usage_and_starts_nothing() {
            for refused in [
                vec!["imprt"],
                vec!["--background", "--background"],
                vec!["--background", "import", "--songs-db", "x"],
                vec!["--background=1"],
            ] {
                let mut err = Vec::new();
                let outcome = accepted_launch_mode(&args(&refused), &mut err);
                let err = String::from_utf8(err).expect("utf8");
                assert_eq!(outcome.err(), Some(EXIT_USAGE), "{refused:?}");
                assert!(
                    err.contains("usage: soulsync [--background]"),
                    "{refused:?}: {err}"
                );
            }
        }

        #[test]
        fn an_accepted_launch_writes_nothing() {
            let mut err = Vec::new();
            let launch_mode = accepted_launch_mode(&args(&["--background"]), &mut err);
            assert_eq!(launch_mode, Ok(LaunchMode::Background));
            assert!(err.is_empty());
        }

        #[test]
        fn run_now_refuses_the_background_flag() {
            let socket_tmp = tempfile::tempdir().expect("socket tempdir");
            let (code, out, err) = run_captured(
                &["--background"],
                None,
                Some(Path::new("/nowhere")),
                socket_tmp.path(),
            );
            assert_eq!(code, EXIT_USAGE);
            assert!(out.is_empty());
            assert!(err.contains("unknown argument \"--background\""), "{err}");
        }

        #[test]
        fn only_run_now_is_a_subcommand() {
            assert_eq!(run(&[]), None);
            assert_eq!(run(&args(&["--some-tauri-flag"])), None);
            assert_eq!(run(&args(&["run-now-please"])), None);
        }

        #[test]
        fn the_data_folder_comes_from_the_flag_then_the_env_var_then_the_app_default() {
            let home = Path::new("/Users/tester");
            assert_eq!(
                resolve_data_folder(Some("/tmp/flag-data"), Some("/tmp/env-data"), Some(home)),
                Ok(PathBuf::from("/tmp/flag-data"))
            );
            assert_eq!(
                resolve_data_folder(None, Some("/tmp/env-data"), Some(home)),
                Ok(PathBuf::from("/tmp/env-data"))
            );
            assert_eq!(
                resolve_data_folder(None, Some("/tmp/env-data"), None),
                Ok(PathBuf::from("/tmp/env-data"))
            );
            assert_eq!(
                resolve_data_folder(None, Some("   "), Some(home)),
                Ok(PathBuf::from(
                    "/Users/tester/Library/Application Support/com.soulsync.desktop"
                ))
            );
            assert_eq!(
                resolve_data_folder(None, None, Some(home)),
                Ok(PathBuf::from(
                    "/Users/tester/Library/Application Support/com.soulsync.desktop"
                ))
            );
            assert!(resolve_data_folder(None, None, None).is_err());

            assert_eq!(parse_run_now_args(&[]), Ok(None));
            assert_eq!(
                parse_run_now_args(&args(&["--data-dir", "/tmp/a"])),
                Ok(Some("/tmp/a".to_string()))
            );
            assert_eq!(
                parse_run_now_args(&args(&["--data-dir=/tmp/b"])),
                Ok(Some("/tmp/b".to_string()))
            );
            assert!(parse_run_now_args(&args(&["--data-dir"])).is_err());
            assert!(parse_run_now_args(&args(&["--data-dir", ""])).is_err());
            assert!(parse_run_now_args(&args(&["--force"])).is_err());
            assert!(parse_run_now_args(&args(&["--data-dir=/a", "--data-dir=/b"])).is_err());
        }

        #[test]
        fn usage_errors_exit_2_and_touch_nothing() {
            let socket_tmp = tempfile::tempdir().expect("socket tempdir");
            let (code, out, err) = run_captured(
                &["--bogus"],
                None,
                Some(Path::new("/nowhere")),
                socket_tmp.path(),
            );
            assert_eq!(code, EXIT_USAGE);
            assert!(out.is_empty());
            assert!(
                err.contains("unknown argument") && err.contains("usage:"),
                "{err}"
            );
        }

        #[test]
        fn run_now_with_no_app_running_exits_non_zero_without_creating_anything() {
            let socket_tmp = tempfile::tempdir().expect("socket tempdir");
            let tmp = tempfile::tempdir().expect("tempdir");
            let data = tmp.path().join("never-started");
            let data_arg = data.to_string_lossy().into_owned();

            let (code, out, err) =
                run_captured(&["--data-dir", &data_arg], None, None, socket_tmp.path());

            assert_eq!(code, EXIT_REFUSED);
            assert!(out.is_empty());
            assert!(err.contains("no SoulSync app is running"), "{err}");
            assert!(!data.exists());
            assert_eq!(
                std::fs::read_dir(socket_tmp.path()).expect("list").count(),
                0
            );

            // Through SOULSYNC_DATA_DIR the same.
            let (code, _, err) = run_captured(&[], Some(&data_arg), None, socket_tmp.path());
            assert_eq!(code, EXIT_REFUSED);
            assert!(err.contains(&data_arg), "{err}");
        }

        #[test]
        fn run_now_reports_each_reply_of_the_running_app_with_its_exit_code() {
            let socket_tmp = tempfile::tempdir().expect("socket tempdir");
            let tmp = tempfile::tempdir().expect("tempdir");
            let data = tmp.path().join("running");
            let reply = Arc::new(Mutex::new(ResponseStatus::RunNow {
                outcome: RunNowOutcome::Started,
            }));
            let served = Arc::clone(&reply);
            let guard = match acquire_in(
                socket_tmp.path(),
                &data,
                InstanceCommand::Launch { args: vec![] },
                move |command| {
                    assert_eq!(command, InstanceCommand::RunNow);
                    served.lock().expect("reply").clone()
                },
            )
            .expect("acquire")
            {
                AcquireOutcome::Primary(guard) => guard,
                AcquireOutcome::AlreadyRunning(status) => panic!("unexpected {status:?}"),
            };
            let data_arg = data.to_string_lossy().into_owned();
            let cases = [
                (
                    ResponseStatus::RunNow {
                        outcome: RunNowOutcome::Started,
                    },
                    EXIT_ACCEPTED,
                    "a pipeline run started",
                ),
                (
                    ResponseStatus::RunNow {
                        outcome: RunNowOutcome::Deferred,
                    },
                    EXIT_ACCEPTED,
                    "accepted",
                ),
                (
                    ResponseStatus::RunNow {
                        outcome: RunNowOutcome::Paused,
                    },
                    EXIT_ACCEPTED,
                    "the engine is paused, so the run starts after Resume",
                ),
                (
                    ResponseStatus::RunNow {
                        outcome: RunNowOutcome::AlreadyRunning,
                    },
                    EXIT_REFUSED,
                    "already in progress",
                ),
                (
                    ResponseStatus::RunNow {
                        outcome: RunNowOutcome::EngineOff,
                    },
                    EXIT_REFUSED,
                    "built-in engine is turned off",
                ),
                (
                    ResponseStatus::Rejected {
                        reason: "still starting".to_string(),
                    },
                    EXIT_REFUSED,
                    "still starting",
                ),
            ];
            for (status, expected_code, expected_text) in cases {
                *reply.lock().expect("reply") = status.clone();
                let (code, out, err) =
                    run_captured(&["--data-dir", &data_arg], None, None, socket_tmp.path());
                assert_eq!(code, expected_code, "{status:?}: {out}{err}");
                let text = if expected_code == EXIT_ACCEPTED {
                    &out
                } else {
                    &err
                };
                assert!(text.contains(expected_text), "{status:?}: {out}{err}");
            }
            guard.release();
        }
    }
}

#[cfg(test)]
mod launch_migration_tests {
    use super::*;

    use std::fs;
    use std::path::Path;

    use soulsync_core::app_paths::DestRootPath;
    use soulsync_core::dest_sentinel::SENTINEL_FILENAME;
    use soulsync_core::settings::LibraryRoots;
    use soulsync_test_support::capture_tracing;

    /// One launch: the app database in `data_dir` opened afresh, then the migration.
    fn launch(
        data_dir: &Path,
    ) -> (
        SettingsStore,
        Option<LibraryRootMigrationOutcome>,
        Vec<String>,
    ) {
        let app_db = AppDb::open(
            &data_dir.join("library.db"),
            &[
                soulsync_core::core_migrations(),
                soulsync_sync::sync_migrations(),
            ],
        )
        .expect("open app database");
        let settings = SettingsStore::new(Arc::new(app_db));
        let unused_default = DestRootPath::parse(&data_dir.join("unused").to_string_lossy())
            .expect("absolute default dest root");
        let plan = LegacyMigrationPlan::new(data_dir.join("config.json"), unused_default);
        let (outcome, lines) =
            capture_tracing(|| migrate_library_roots_at_launch(&settings, &plan));
        (settings, outcome, lines)
    }

    fn write_config(data_dir: &Path, dest_root: &Path) {
        let config = serde_json::json!({ "root_path": dest_root });
        fs::write(data_dir.join("config.json"), config.to_string()).expect("write config.json");
    }

    /// Two launches in a row. The second one fails the same way only if the first left the
    /// migration unmarked.
    fn assert_launches_with_roots_unset(data_dir: &Path, cause: &[&str]) {
        for attempt in 1..=2 {
            let (settings, outcome, lines) = launch(data_dir);
            assert_eq!(outcome, None, "launch {attempt}");
            assert_eq!(
                settings.library_roots().expect("read library roots"),
                LibraryRoots::default(),
                "launch {attempt}"
            );
            assert!(
                lines.iter().any(|line| line.starts_with("ERROR ")
                    && cause.iter().all(|part| line.contains(part))),
                "launch {attempt} logged no error naming {cause:?}: {lines:?}"
            );
        }
    }

    fn assert_next_launch_records_dest_root(data_dir: &Path, dest_root: &Path) -> SettingsStore {
        let (settings, outcome, _) = launch(data_dir);
        assert!(
            matches!(
                outcome,
                Some(LibraryRootMigrationOutcome::MigratedFromConfigJson(_))
            ),
            "{outcome:?}"
        );
        let roots = settings.library_roots().expect("read library roots");
        assert_eq!(
            roots.dest_path().map(DestRootPath::as_path),
            Some(dest_root)
        );
        settings
    }

    #[test]
    fn a_legacy_settings_file_that_does_not_parse_leaves_the_app_launching_with_roots_unset() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_root = tmp.path().join("dest");
        fs::create_dir(&dest_root).expect("dest root");
        let config_path = tmp.path().join("config.json");
        fs::write(&config_path, "{ not json").expect("corrupt config.json");

        assert_launches_with_roots_unset(
            tmp.path(),
            &[&config_path.to_string_lossy(), "key must be a string"],
        );

        write_config(tmp.path(), &dest_root);
        assert_next_launch_records_dest_root(tmp.path(), &dest_root);
    }

    #[test]
    fn dest_sentinel_that_does_not_parse_leaves_the_app_launching_with_roots_unset() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_root = tmp.path().join("dest");
        fs::create_dir(&dest_root).expect("dest root");
        let sentinel_path = dest_root.join(SENTINEL_FILENAME);
        fs::write(&sentinel_path, "{ not json").expect("corrupt dest sentinel");
        write_config(tmp.path(), &dest_root);

        assert_launches_with_roots_unset(
            tmp.path(),
            &[&sentinel_path.to_string_lossy(), "corrupt dest sentinel"],
        );

        fs::write(&sentinel_path, r#"{"volume_uuid":"fixed-uuid"}"#).expect("fix dest sentinel");
        let settings = assert_next_launch_records_dest_root(tmp.path(), &dest_root);
        let roots = settings.library_roots().expect("read library roots");
        assert_eq!(
            roots.dest_sentinel_uuid().map(|uuid| uuid.as_str()),
            Some("fixed-uuid")
        );
    }

    #[test]
    fn dest_root_that_is_a_file_leaves_the_app_launching_with_roots_unset() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest_root = tmp.path().join("dest");
        fs::write(&dest_root, "a file where the dest root should be").expect("file at dest root");
        write_config(tmp.path(), &dest_root);

        assert_launches_with_roots_unset(
            tmp.path(),
            &[&dest_root.to_string_lossy(), "is not a folder"],
        );

        fs::remove_file(&dest_root).expect("remove file");
        fs::create_dir(&dest_root).expect("dest root");
        assert_next_launch_records_dest_root(tmp.path(), &dest_root);
    }
}
