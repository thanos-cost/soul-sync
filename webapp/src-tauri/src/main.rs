// Prevents additional console window on Windows in release, DO NOT REMOVE!!
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

fn main() {
    // CLI subcommands run and exit before Tauri initializes, so they never open a window. The
    // arguments are checked before anything opens or creates the data folder, so a typo such as
    // `soulsync imprt`, or `soulsync --songs-db x` with `import` left out, writes nothing.
    let args: Vec<String> = std::env::args_os()
        .skip(1)
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect();
    match args.first().map(String::as_str) {
        Some(command::RUN_NOW) => {
            let code = soulsync_desktop_lib::cli::run(&args).unwrap_or(command::EXIT_USAGE);
            std::process::exit(code);
        }
        Some(command::IMPORT) => std::process::exit(command::import(&args[1..])),
        Some(command::RESET_ENGINE_DATA) => {
            std::process::exit(command::reset_engine_data(&args[1..]))
        }
        // Everything else is an app launch, refused with usage unless the launch arguments are
        // ones the app starts with.
        _ => std::process::exit(soulsync_desktop_lib::cli::launch_app(&args)),
    }
}

/// `soulsync import` and `soulsync reset-engine-data`: run with no window, hold the data folder's
/// single-instance guard for the whole run, print a report and exit non-zero on any error.
mod command {
    use std::sync::Arc;

    use soulsync_core::app_db::AppDb;
    use soulsync_core::app_paths::AppPaths;
    use soulsync_core::secrets::{FileSecretStore, SecretStore};
    use soulsync_core::settings::SettingsStore;
    use soulsync_desktop_lib::single_instance::{
        self, AcquireOutcome, InstanceCommand, ResponseStatus, SingleInstanceGuard,
    };
    use soulsync_sync::importer::{
        reset_engine_data as run_reset, run_import, ImportDeps, ImportOptions, ResetDeps,
        ResetEngineDataError,
    };

    pub const RUN_NOW: &str = "run-now";
    pub const IMPORT: &str = "import";
    pub const RESET_ENGINE_DATA: &str = "reset-engine-data";

    /// The command finished.
    const EXIT_OK: i32 = 0;
    /// The command refused or failed.
    const EXIT_FAILED: i32 = 1;
    /// The command line is wrong.
    pub const EXIT_USAGE: i32 = 2;

    pub const USAGE: &str = soulsync_desktop_lib::cli::APP_USAGE;

    /// `soulsync import --songs-db <path> --env <path> --spotify-cache <path>`.
    pub fn import(args: &[String]) -> i32 {
        let options = match parse_import_args(args) {
            Ok(options) => options,
            Err(message) => return usage_error(IMPORT, &message),
        };
        let app_paths = match resolve_app_paths() {
            Ok(paths) => paths,
            Err(message) => return usage_error(IMPORT, &message),
        };
        init_logging();
        let guard = match acquire_guard(IMPORT, &app_paths) {
            Ok(guard) => guard,
            Err(message) => return fail(IMPORT, &message),
        };
        let secrets: Arc<dyn SecretStore> =
            Arc::new(FileSecretStore::new(app_paths.secrets_path()));
        let result = run_import(options, ImportDeps { app_paths, secrets });
        guard.release();
        match result {
            Ok(report) => {
                println!("{report}");
                EXIT_OK
            }
            Err(err) => fail(IMPORT, &err),
        }
    }

    /// `soulsync reset-engine-data`.
    pub fn reset_engine_data(args: &[String]) -> i32 {
        if let Some(arg) = args.first() {
            return usage_error(RESET_ENGINE_DATA, &format!("unknown argument {arg:?}"));
        }
        let app_paths = match resolve_app_paths() {
            Ok(paths) => paths,
            Err(message) => return usage_error(RESET_ENGINE_DATA, &message),
        };
        init_logging();
        let guard = match acquire_guard(RESET_ENGINE_DATA, &app_paths) {
            Ok(guard) => guard,
            Err(message) => return fail(RESET_ENGINE_DATA, &message),
        };
        let result = reset_with_open_db(&app_paths);
        guard.release();
        match result {
            Ok(report) => {
                println!("{report}");
                EXIT_OK
            }
            Err(err) => fail(RESET_ENGINE_DATA, &err),
        }
    }

    fn reset_with_open_db(
        app_paths: &AppPaths,
    ) -> Result<soulsync_sync::importer::ResetEngineDataReport, ResetEngineDataError> {
        let db = Arc::new(AppDb::open(
            &app_paths.app_db_path(),
            &[
                soulsync_core::core_migrations(),
                soulsync_sync::sync_migrations(),
            ],
        )?);
        let result = run_reset(ResetDeps {
            db: Arc::clone(&db),
            settings: SettingsStore::new(Arc::clone(&db)),
            secrets: Arc::new(FileSecretStore::new(app_paths.secrets_path())),
        });
        if let Err(err) = db.close() {
            tracing::warn!("closing the app database failed: {err}");
        }
        result
    }

    fn usage_error(command: &str, message: &str) -> i32 {
        eprintln!("soulsync {command}: {message}\n{USAGE}");
        EXIT_USAGE
    }

    fn fail(command: &str, err: &dyn std::fmt::Display) -> i32 {
        eprintln!("soulsync {command}: {err}");
        EXIT_FAILED
    }

    /// Log lines go to standard error under `RUST_LOG`, `info` by default.
    fn init_logging() {
        let filter = tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_writer(std::io::stderr)
            .try_init();
    }

    fn parse_import_args(args: &[String]) -> Result<ImportOptions, String> {
        let mut songs_db = None;
        let mut env_file = None;
        let mut spotify_cache = None;
        let mut rest = args.iter();
        while let Some(arg) = rest.next() {
            let (flag, inline) = match arg.split_once('=') {
                Some((flag, value)) if flag.starts_with("--") => (flag, Some(value.to_string())),
                _ => (arg.as_str(), None),
            };
            let slot = match flag {
                "--songs-db" => &mut songs_db,
                "--env" => &mut env_file,
                "--spotify-cache" => &mut spotify_cache,
                _ => return Err(format!("unknown argument {arg:?}")),
            };
            let value = match inline {
                Some(value) => value,
                None => rest
                    .next()
                    .cloned()
                    .ok_or_else(|| format!("{flag} needs a path"))?,
            };
            if value.trim().is_empty() {
                return Err(format!("{flag} needs a path"));
            }
            let path = std::path::absolute(&value)
                .map_err(|err| format!("{flag}: cannot resolve {value:?}: {err}"))?;
            if slot.replace(path).is_some() {
                return Err(format!("{flag} given more than once"));
            }
        }
        Ok(ImportOptions {
            songs_db: songs_db.ok_or("--songs-db is required")?,
            env_file: env_file.ok_or("--env is required")?,
            spotify_cache: spotify_cache.ok_or("--spotify-cache is required")?,
        })
    }

    /// The data folder rule `soulsync run-now` and the app use.
    fn resolve_app_paths() -> Result<AppPaths, String> {
        soulsync_desktop_lib::cli::app_paths_from_env().map_err(|err| err.to_string())
    }

    /// Hold the data folder's single-instance guard, or refuse when an app instance holds it.
    /// While this command holds it, a launch on the data folder is answered as busy and exits
    /// without a window.
    fn acquire_guard(
        command: &'static str,
        app_paths: &AppPaths,
    ) -> Result<SingleInstanceGuard, String> {
        let busy = format!(
            "soulsync {command} is running on this data folder; try again when it has finished"
        );
        match single_instance::acquire(
            &app_paths.data_dir,
            InstanceCommand::Launch {
                args: vec![command.to_string()],
            },
            move |_| ResponseStatus::Rejected {
                reason: busy.clone(),
            },
        ) {
            Ok(AcquireOutcome::Primary(guard)) => Ok(guard),
            Ok(AcquireOutcome::AlreadyRunning(_)) => Err(format!(
                "a SoulSync app instance is running on data folder {}; quit it first",
                app_paths.data_dir.display()
            )),
            Err(err) => Err(err.to_string()),
        }
    }

    #[cfg(test)]
    mod tests {
        use std::path::Path;

        use super::*;

        fn args(raw: &[&str]) -> Vec<String> {
            raw.iter().map(|arg| arg.to_string()).collect()
        }

        #[test]
        fn import_needs_each_of_its_three_paths_once() {
            let options = parse_import_args(&args(&[
                "--songs-db",
                "/a/songs.db",
                "--env=/a/.env",
                "--spotify-cache",
                "/a/data/.spotify_cache",
            ]))
            .expect("parse");
            assert_eq!(options.songs_db, Path::new("/a/songs.db"));
            assert_eq!(options.env_file, Path::new("/a/.env"));
            assert_eq!(options.spotify_cache, Path::new("/a/data/.spotify_cache"));

            for bad in [
                vec![],
                vec!["--songs-db", "/a"],
                vec!["--songs-db", "/a", "--env", "/b", "--spotify-cache"],
                vec![
                    "--songs-db",
                    "/a",
                    "--songs-db",
                    "/b",
                    "--env",
                    "/c",
                    "--spotify-cache",
                    "/d",
                ],
                vec![
                    "--songs-db",
                    "/a",
                    "--env",
                    "/b",
                    "--spotify-cache",
                    "/c",
                    "--force",
                ],
                vec!["--songs-db", "", "--env", "/b", "--spotify-cache", "/c"],
            ] {
                assert!(parse_import_args(&args(&bad)).is_err(), "{bad:?}");
            }
        }

        #[test]
        fn relative_import_paths_become_absolute() {
            let options = parse_import_args(&args(&[
                "--songs-db",
                "songs.db",
                "--env",
                ".env",
                "--spotify-cache",
                "data/.spotify_cache",
            ]))
            .expect("parse");
            assert!(options.songs_db.is_absolute());
            assert!(options.env_file.is_absolute());
            assert!(options.spotify_cache.is_absolute());
        }
    }
}
