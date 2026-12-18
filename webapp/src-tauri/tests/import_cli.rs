//! `soulsync import` through the debug binary, with `SOULSYNC_DATA_DIR` on temp folders.
//!
//! Every run uses a legacy fixture in a `tempfile` folder and the data folder override, so
//! nothing touches the owner's files. `HOME` points at a temp folder too.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use soulsync_core::secrets::{FileSecretStore, SecretStore};
use soulsync_desktop_lib::single_instance::{
    self, socket_path_for_data_folder, AcquireOutcome, InstanceCommand, ResponseStatus,
};
use soulsync_sync::importer::fixture::{LegacyFixture, FIXTURE_SECRET_VALUES};

const BIN: &str = env!("CARGO_BIN_EXE_soulsync");

struct Case {
    tmp: tempfile::TempDir,
    fixture: LegacyFixture,
}

fn standard() -> Case {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (fixture, _) = LegacyFixture::standard(&tmp.path().join("fx"), None).expect("fixture");
    Case { tmp, fixture }
}

fn soulsync(home: &Path, data_dir: &Path, args: &[&str]) -> Command {
    let mut cmd = Command::new(BIN);
    cmd.args(args)
        .env("HOME", home)
        .env("SOULSYNC_DATA_DIR", data_dir)
        .env_remove("SOULSYNC_VERIFY_ROOT_LIMIT")
        .env_remove("RUST_LOG")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    cmd
}

fn import_args(fixture: &LegacyFixture) -> Vec<String> {
    let layout = fixture.layout();
    vec![
        "import".to_string(),
        "--songs-db".to_string(),
        layout.songs_db.display().to_string(),
        "--env".to_string(),
        layout.env_file.display().to_string(),
        "--spotify-cache".to_string(),
        layout.spotify_cache.display().to_string(),
    ]
}

fn run(cmd: &mut Command) -> Output {
    cmd.output().expect("run soulsync")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// Every file under `dir` with its bytes.
fn folder_bytes(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in fs::read_dir(dir).expect("read dir") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                walk(base, &path, out);
            } else {
                let rel = path.strip_prefix(base).expect("relative").to_path_buf();
                out.insert(rel, fs::read(&path).expect("read file"));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(dir, dir, &mut out);
    out
}

fn wait_with_timeout(child: &mut Child, timeout: Duration) -> Option<std::process::ExitStatus> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            return Some(status);
        }
        if Instant::now() >= deadline {
            return None;
        }
        thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_bad_first_argument_exits_with_usage_and_writes_nothing() {
    let case = standard();
    let home = case.tmp.path().join("home");
    fs::create_dir_all(&home).expect("home");
    let data_dir = case.fixture.layout().data_folder.clone();
    let before = folder_bytes(&data_dir);

    let output = run(&mut soulsync(
        &home,
        &data_dir,
        &["imprt", "--songs-db", "/x"],
    ));
    assert_eq!(output.status.code(), Some(2), "{}", text(&output.stderr));
    assert!(
        text(&output.stderr).contains("usage:"),
        "{}",
        text(&output.stderr)
    );
    assert!(output.stdout.is_empty());
    assert_eq!(folder_bytes(&data_dir), before, "the data folder changed");

    // On an empty temp folder no app database appears, and no folder is created.
    let empty = case.tmp.path().join("empty");
    fs::create_dir_all(&empty).expect("empty");
    let never = empty.join("data");
    let output = run(&mut soulsync(&home, &never, &["imprt"]));
    assert_eq!(output.status.code(), Some(2));
    assert!(!never.exists());
    let output = run(&mut soulsync(&home, &empty, &["imprt"]));
    assert_eq!(output.status.code(), Some(2));
    assert!(!empty.join("library.db").exists());
    assert_eq!(fs::read_dir(&empty).expect("list").count(), 0);
    assert_eq!(fs::read_dir(&home).expect("list home").count(), 0);
}

/// A flag with no command before it, such as `soulsync --songs-db x` with `import` left out, is
/// refused with usage before the data folder is opened. Only macOS's own launch arguments start
/// the app.
#[test]
fn a_flag_with_no_command_exits_with_usage_and_writes_nothing() {
    let case = standard();
    let home = case.tmp.path().join("home");
    fs::create_dir_all(&home).expect("home");
    let data_dir = case.fixture.layout().data_folder.clone();
    let before = folder_bytes(&data_dir);
    let empty = case.tmp.path().join("empty");
    fs::create_dir_all(&empty).expect("empty");

    for args in [
        vec!["--songs-db", "x"],
        vec!["--env", "x"],
        vec!["-x"],
        vec!["--data-dir", "x"],
        vec!["--spotify-cache=x"],
        vec!["-psn_0_1", "--songs-db", "x"],
    ] {
        for folder in [&data_dir, &empty] {
            let mut child = soulsync(&home, folder, &args)
                .spawn()
                .expect("spawn soulsync");
            let Some(status) = wait_with_timeout(&mut child, Duration::from_secs(60)) else {
                let _ = child.kill();
                let _ = child.wait();
                panic!("{args:?} started the app instead of exiting with usage");
            };
            let output = child.wait_with_output().expect("output");
            let stderr = text(&output.stderr);
            assert_eq!(status.code(), Some(2), "{args:?}: {stderr}");
            assert!(stderr.contains("usage:"), "{args:?}: {stderr}");
            assert!(output.stdout.is_empty(), "{args:?}");
        }
        assert_eq!(
            folder_bytes(&data_dir),
            before,
            "{args:?} changed the data folder"
        );
        assert_eq!(
            fs::read_dir(&empty).expect("list").count(),
            0,
            "{args:?} wrote to an empty folder"
        );
        assert_eq!(
            fs::read_dir(&home).expect("list home").count(),
            0,
            "{args:?} wrote to HOME"
        );
    }
}

#[test]
fn a_bad_import_argument_exits_with_usage_and_writes_nothing() {
    let case = standard();
    let home = case.tmp.path().join("home");
    fs::create_dir_all(&home).expect("home");
    let data_dir = case.fixture.layout().data_folder.clone();
    let before = folder_bytes(&data_dir);
    let output = run(&mut soulsync(&home, &data_dir, &["import", "--songs-db"]));
    assert_eq!(output.status.code(), Some(2), "{}", text(&output.stderr));
    assert!(text(&output.stderr).contains("usage:"));
    assert_eq!(folder_bytes(&data_dir), before);
}

#[test]
fn a_fixture_import_exits_0_prints_the_report_and_leaves_no_socket() {
    let case = standard();
    let home = case.tmp.path().join("home");
    fs::create_dir_all(&home).expect("home");
    let data_dir = case.fixture.layout().data_folder.clone();
    let args = import_args(&case.fixture);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();

    let output = run(&mut soulsync(&home, &data_dir, &args));
    let stdout = text(&output.stdout);
    let stderr = text(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(0),
        "stdout: {stdout}\nstderr: {stderr}"
    );
    assert!(stdout.contains("SoulSync import report"), "{stdout}");
    assert!(stdout.contains("sources: 6"), "{stdout}"); // the standard fixture's six sources
    assert!(
        stdout.contains("engine.built_in_engine: turned on"),
        "{stdout}"
    );
    assert!(stderr.contains("import finished"), "{stderr}");
    for secret in FIXTURE_SECRET_VALUES {
        assert!(
            !stdout.contains(secret) && !stderr.contains(secret),
            "secret leaked"
        );
    }
    // The slskd API key the import generated is a secret too.
    let stored = FileSecretStore::new(case.fixture.app_paths(true).secrets_path())
        .load()
        .expect("load secrets");
    let api_key = stored.slskd_api_key.expect("generated slskd API key");
    assert!(
        !stdout.contains(api_key.expose()) && !stderr.contains(api_key.expose()),
        "the generated slskd API key leaked"
    );
    let socket = socket_path_for_data_folder(&data_dir).expect("socket path");
    assert!(!socket.exists(), "{} left behind", socket.display());

    // A refusal exits non-zero and prints the reason.
    let output = run(&mut soulsync(
        &home,
        &data_dir,
        &[
            "import",
            "--songs-db",
            &case
                .fixture
                .layout()
                .repo_data_dir
                .join("absent.db")
                .display()
                .to_string(),
            "--env",
            &case.fixture.layout().env_file.display().to_string(),
            "--spotify-cache",
            &case.fixture.layout().spotify_cache.display().to_string(),
        ],
    ));
    assert_eq!(output.status.code(), Some(1));
    assert!(
        text(&output.stderr).contains("could not open songs.db"),
        "{}",
        text(&output.stderr)
    );
    assert!(!socket.exists());
}

#[test]
fn import_refuses_while_an_app_instance_holds_the_data_folder() {
    let case = standard();
    let home = case.tmp.path().join("home");
    fs::create_dir_all(&home).expect("home");
    let data_dir = case.fixture.layout().data_folder.clone();
    let args = import_args(&case.fixture);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let before = folder_bytes(&data_dir);

    let outcome = single_instance::acquire(
        &data_dir,
        InstanceCommand::Launch { args: Vec::new() },
        |_| ResponseStatus::Accepted,
    )
    .expect("acquire the guard");
    let AcquireOutcome::Primary(app_instance) = outcome else {
        panic!("the test did not get the guard: {outcome:?}");
    };

    let refused = run(&mut soulsync(&home, &data_dir, &args));

    let stderr = text(&refused.stderr);
    assert_eq!(refused.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("app instance is running"), "{stderr}");
    assert!(refused.stdout.is_empty(), "{}", text(&refused.stdout));
    assert_eq!(folder_bytes(&data_dir), before, "the data folder changed");

    app_instance.release();
    let done = run(&mut soulsync(&home, &data_dir, &args));
    assert_eq!(done.status.code(), Some(0), "{}", text(&done.stderr));
    assert!(
        text(&done.stdout).contains("engine.built_in_engine: turned on"),
        "{}",
        text(&done.stdout)
    );
}

#[test]
fn a_launch_on_the_data_folder_during_an_import_exits_without_a_window() {
    let case = standard();
    let home = case.tmp.path().join("home");
    fs::create_dir_all(&home).expect("home");
    let data_dir = case.fixture.layout().data_folder.clone();
    let socket = socket_path_for_data_folder(&data_dir).expect("socket path");

    // Hold an exclusive lock on songs.db so the import waits on its first read while it holds
    // the single-instance guard.
    let lock = rusqlite::Connection::open(&case.fixture.layout().songs_db).expect("open lock");
    lock.execute_batch("BEGIN EXCLUSIVE")
        .expect("lock songs.db");

    let args = import_args(&case.fixture);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let mut import = soulsync(&home, &data_dir, &args)
        .spawn()
        .expect("spawn import");
    let deadline = Instant::now() + Duration::from_secs(20);
    while !socket.exists() {
        assert!(
            Instant::now() < deadline,
            "the import never took the single-instance guard"
        );
        assert!(
            import.try_wait().expect("try_wait").is_none(),
            "the import exited early"
        );
        thread::sleep(Duration::from_millis(20));
    }

    let mut launch = soulsync(&home, &data_dir, &[]).spawn().expect("spawn app");
    let status = wait_with_timeout(&mut launch, Duration::from_secs(25));
    if status.is_none() {
        let _ = launch.kill();
        let _ = launch.wait();
    }
    let launch_output = launch.wait_with_output().expect("launch output");
    let status = status.expect("the second launch kept running, so it opened the app");
    assert!(status.success(), "{}", text(&launch_output.stderr));
    assert!(
        text(&launch_output.stdout).contains("another SoulSync instance is already running"),
        "stdout: {}\nstderr: {}",
        text(&launch_output.stdout),
        text(&launch_output.stderr)
    );
    assert!(
        import.try_wait().expect("try_wait").is_none(),
        "the import ended before the launch"
    );

    lock.execute_batch("ROLLBACK").expect("unlock songs.db");
    drop(lock);
    let status = wait_with_timeout(&mut import, Duration::from_secs(40)).expect("import finished");
    let output = import.wait_with_output().expect("import output");
    assert_eq!(status.code(), Some(0), "{}", text(&output.stderr));
    assert!(!socket.exists(), "{} left behind", socket.display());
}

#[test]
fn reset_engine_data_exits_0_and_prints_its_report() {
    let case = standard();
    let home = case.tmp.path().join("home");
    fs::create_dir_all(&home).expect("home");
    let data_dir = case.fixture.layout().data_folder.clone();
    let output = run(&mut soulsync(&home, &data_dir, &["reset-engine-data"]));
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(text(&output.stdout).contains("SoulSync reset engine data report"));
    let output = run(&mut soulsync(
        &home,
        &data_dir,
        &["reset-engine-data", "--now"],
    ));
    assert_eq!(output.status.code(), Some(2));
    assert!(!socket_path_for_data_folder(&data_dir)
        .expect("socket")
        .exists());
}
