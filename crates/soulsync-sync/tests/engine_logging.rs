//! `RotatingFileWriter` on temp folders with small limits. No test writes outside its own temp
//! folder.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::{Path, PathBuf};

use soulsync_sync::{LogInitError, RotatingFileWriter, ENGINE_LOG_BACKUPS, ENGINE_LOG_MAX_BYTES};

fn log_path(root: &Path) -> PathBuf {
    root.join("logs").join("engine.log")
}

fn active_writer(root: &Path, max_bytes: u64, backups: usize) -> RotatingFileWriter {
    let writer = RotatingFileWriter::open_with_limits(&log_path(root), max_bytes, backups)
        .expect("valid path");
    writer.set_active(true).expect("activate");
    writer
}

/// One `write_all` per line, as `tracing_subscriber::fmt` does.
fn line(writer: &mut RotatingFileWriter, text: &str) {
    writer
        .write_all(format!("{text}\n").as_bytes())
        .expect("write line");
}

/// Every file in `logs/` by name with its content.
fn log_files(root: &Path) -> BTreeMap<String, String> {
    fs::read_dir(root.join("logs"))
        .expect("read logs folder")
        .map(|entry| entry.expect("entry"))
        .filter(|entry| entry.file_type().expect("file type").is_file())
        .map(|entry| {
            (
                entry.file_name().to_string_lossy().into_owned(),
                fs::read_to_string(entry.path()).expect("read log file"),
            )
        })
        .collect()
}

fn files(expected: &[(&str, &str)]) -> BTreeMap<String, String> {
    expected
        .iter()
        .map(|(name, content)| (name.to_string(), content.to_string()))
        .collect()
}

#[test]
fn nothing_is_created_until_the_writer_is_activated() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut writer = RotatingFileWriter::open(&log_path(tmp.path())).expect("valid path");

    line(&mut writer, "dropped while the built-in engine is off");
    writer.flush().expect("flush");
    writer.set_active(false).expect("already inactive");
    drop(writer);

    assert_eq!(
        fs::read_dir(tmp.path()).expect("read temp folder").count(),
        0
    );
}

#[test]
fn activation_creates_the_folder_and_appends_until_deactivated() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut writer = active_writer(tmp.path(), 1_000, 3);
    writer.set_active(true).expect("activating twice is fine");

    line(&mut writer, "one");
    writer.set_active(false).expect("deactivate");
    line(&mut writer, "dropped after the engine stopped");
    writer.set_active(true).expect("activate again");
    line(&mut writer, "two");

    assert_eq!(
        log_files(tmp.path()),
        files(&[("engine.log", "one\ntwo\n")])
    );
}

#[test]
fn rotates_only_when_the_next_line_would_pass_the_limit() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut writer = active_writer(tmp.path(), 8, 3);

    line(&mut writer, "aaa");
    line(&mut writer, "bbb");
    assert_eq!(
        log_files(tmp.path()),
        files(&[("engine.log", "aaa\nbbb\n")]),
        "a file may be exactly at the limit"
    );

    line(&mut writer, "ccc");
    assert_eq!(
        log_files(tmp.path()),
        files(&[("engine.log", "ccc\n"), ("engine.log.1", "aaa\nbbb\n")])
    );
}

#[test]
fn keeps_exactly_the_stated_number_of_old_files_and_touches_nothing_else() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let logs = tmp.path().join("logs");
    fs::create_dir_all(logs.join("engine.log.d")).expect("sibling folder");
    let bystanders = [
        ("app.log", "app"),
        ("engine.log.4", "four"),
        ("engine.log.10", "ten"),
        ("engine.log.bak", "bak"),
        ("engine.log.d/keep", "keep"),
    ];
    for (name, content) in bystanders {
        fs::write(logs.join(name), content).expect("bystander");
    }

    let mut writer = active_writer(tmp.path(), 3, 3);
    for text in ["l1", "l2", "l3", "l4", "l5", "l6"] {
        line(&mut writer, text);
    }

    for (name, content) in [
        ("engine.log", "l6\n"),
        ("engine.log.1", "l5\n"),
        ("engine.log.2", "l4\n"),
        ("engine.log.3", "l3\n"),
    ]
    .into_iter()
    .chain(bystanders)
    {
        assert_eq!(
            fs::read_to_string(logs.join(name)).expect(name),
            content,
            "{name}"
        );
    }
    assert_eq!(fs::read_dir(&logs).expect("read logs").count(), 4 + 5);
}

#[test]
fn a_line_longer_than_the_limit_stays_whole() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut writer = active_writer(tmp.path(), 4, 3);

    line(&mut writer, "ab");
    line(&mut writer, "a line far past the limit");
    line(&mut writer, "cd");

    assert_eq!(
        log_files(tmp.path()),
        files(&[
            ("engine.log", "cd\n"),
            ("engine.log.1", "a line far past the limit\n"),
            ("engine.log.2", "ab\n"),
        ])
    );
}

#[test]
fn a_line_written_in_pieces_is_never_split_across_files() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut writer = active_writer(tmp.path(), 5, 3);

    line(&mut writer, "aaaa");
    writer.write_all(b"b").expect("first piece rotates");
    writer.write_all(b"bbbbbbbb").expect("middle piece");
    writer.write_all(b"b\n").expect("last piece");
    line(&mut writer, "cc");

    assert_eq!(
        log_files(tmp.path()),
        files(&[
            ("engine.log", "cc\n"),
            ("engine.log.1", "bbbbbbbbbb\n"),
            ("engine.log.2", "aaaa\n"),
        ])
    );
}

#[test]
fn the_default_limits_rotate_at_ten_mebibytes() {
    assert_eq!((ENGINE_LOG_MAX_BYTES, ENGINE_LOG_BACKUPS), (10_485_760, 3));
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut writer = RotatingFileWriter::open(&log_path(tmp.path())).expect("valid path");
    writer.set_active(true).expect("activate");

    let mebibyte_line = "x".repeat(1_048_575);
    for _ in 0..10 {
        line(&mut writer, &mebibyte_line);
    }
    let logs = tmp.path().join("logs");
    assert!(!logs.join("engine.log.1").exists(), "10 MiB still fits");

    line(&mut writer, "next");
    assert_eq!(
        fs::metadata(logs.join("engine.log.1")).expect(".1").len(),
        10_485_760
    );
    assert_eq!(
        fs::read_to_string(logs.join("engine.log")).expect("live"),
        "next\n"
    );
}

/// The rename steps of one rotation are `.2` to `.3`, `.1` to `.2`, `engine.log` to `.1`, then a
/// new `engine.log`. Each case is the folder a crash after one of those steps leaves.
#[test]
fn a_crash_between_rename_steps_loses_no_further_backup() {
    const FULL: &str = "live....\n";
    let expected = files(&[
        ("engine.log", "new\n"),
        ("engine.log.1", FULL),
        ("engine.log.2", "one\n"),
        ("engine.log.3", "two\n"),
    ]);
    type LeftByCrash = &'static [(&'static str, &'static str)];
    let cases: [(&str, LeftByCrash); 3] = [
        (
            "after .2 to .3",
            &[
                ("engine.log", FULL),
                ("engine.log.1", "one\n"),
                ("engine.log.3", "two\n"),
            ],
        ),
        (
            "after .1 to .2",
            &[
                ("engine.log", FULL),
                ("engine.log.2", "one\n"),
                ("engine.log.3", "two\n"),
            ],
        ),
        (
            "after engine.log to .1",
            &[
                ("engine.log.1", FULL),
                ("engine.log.2", "one\n"),
                ("engine.log.3", "two\n"),
            ],
        ),
    ];

    for (name, left_by_crash) in cases {
        let tmp = tempfile::tempdir().expect("tempdir");
        let logs = tmp.path().join("logs");
        fs::create_dir_all(&logs).expect("logs");
        for (file, content) in left_by_crash {
            fs::write(logs.join(file), content).expect("seed");
        }

        let mut writer = active_writer(tmp.path(), 9, 3);
        line(&mut writer, "new");

        assert_eq!(log_files(tmp.path()), expected, "{name}");
    }
}

#[test]
fn a_line_torn_by_a_crash_does_not_swallow_the_next_line() {
    let tmp = tempfile::tempdir().expect("tempdir");
    fs::create_dir_all(tmp.path().join("logs")).expect("logs");
    fs::write(log_path(tmp.path()), "whole\nto").expect("seed");

    let mut writer = active_writer(tmp.path(), 1_000, 3);
    line(&mut writer, "next");

    assert_eq!(
        log_files(tmp.path()),
        files(&[("engine.log", "whole\nto\nnext\n")])
    );
}

#[test]
fn concurrent_clones_keep_every_line_whole_across_rotations() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let writer = active_writer(tmp.path(), 256, 200);

    let threads: Vec<_> = (0..8)
        .map(|thread| {
            let mut writer = writer.clone();
            std::thread::spawn(move || {
                for index in 0..100 {
                    line(&mut writer, &format!("thread={thread} line={index:03}"));
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().expect("writer thread");
    }

    let all = log_files(tmp.path());
    assert!(all.len() > 50, "the limit forced many rotations");
    let mut seen: Vec<&str> = Vec::new();
    for (name, content) in &all {
        assert!(content.len() <= 256, "{name} is over the limit");
        assert!(content.ends_with('\n'), "{name} ends mid-line");
        seen.extend(content.lines());
    }
    seen.sort_unstable();
    let mut expected: Vec<String> = (0..8)
        .flat_map(|thread| (0..100).map(move |i| format!("thread={thread} line={i:03}")))
        .collect();
    expected.sort_unstable();
    assert_eq!(seen, expected);
}

#[test]
fn a_second_writer_on_the_same_file_cannot_activate() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut first = active_writer(tmp.path(), 1_000, 3);
    let mut second = RotatingFileWriter::open(&log_path(tmp.path())).expect("valid path");

    assert!(matches!(
        second.set_active(true),
        Err(LogInitError::AlreadyOpen { .. })
    ));
    line(&mut first, "from the first writer");
    line(&mut second, "dropped: the second writer is inactive");

    first.set_active(false).expect("release");
    second.set_active(true).expect("free after release");
    line(&mut second, "from the second writer");

    assert_eq!(
        log_files(tmp.path()),
        files(&[(
            "engine.log",
            "from the first writer\nfrom the second writer\n"
        )])
    );
}

#[test]
fn an_unwritable_folder_is_a_typed_error_and_later_lines_are_dropped() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    fs::create_dir(&data).expect("data folder");
    fs::set_permissions(&data, fs::Permissions::from_mode(0o500)).expect("read-only");
    let mut writer = RotatingFileWriter::open(&log_path(&data)).expect("valid path");

    let refused = writer.set_active(true);
    let dropped = writer.write_all(b"never reaches disk\n");
    fs::set_permissions(&data, fs::Permissions::from_mode(0o700)).expect("restore");

    assert!(
        matches!(refused, Err(LogInitError::Io { .. })),
        "{refused:?}"
    );
    assert!(dropped.is_ok());
    assert_eq!(fs::read_dir(&data).expect("read data").count(), 0);
}

#[test]
fn a_log_path_that_is_not_a_regular_file_is_refused() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let logs = tmp.path().join("logs");
    fs::create_dir_all(&logs).expect("logs");
    let elsewhere = tmp.path().join("someone-elses-file");
    fs::write(&elsewhere, "untouched").expect("seed");

    symlink(&elsewhere, log_path(tmp.path())).expect("symlink");
    let writer = RotatingFileWriter::open(&log_path(tmp.path())).expect("valid path");
    assert!(matches!(
        writer.set_active(true),
        Err(LogInitError::InvalidPath { .. })
    ));
    assert_eq!(fs::read_to_string(&elsewhere).expect("read"), "untouched");

    fs::remove_file(log_path(tmp.path())).expect("remove symlink");
    fs::create_dir(log_path(tmp.path())).expect("folder in the way");
    assert!(matches!(
        writer.set_active(true),
        Err(LogInitError::InvalidPath { .. })
    ));
}

#[test]
fn rotation_never_replaces_what_is_not_its_own_file_and_loses_no_line() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let logs = tmp.path().join("logs");
    fs::create_dir_all(&logs).expect("logs");
    let elsewhere = tmp.path().join("someone-elses-file");
    fs::write(&elsewhere, "untouched").expect("seed");
    symlink(&elsewhere, logs.join("engine.log.1")).expect("symlink");

    let mut writer = active_writer(tmp.path(), 4, 3);
    for text in ["aaa", "bbb", "ccc"] {
        line(&mut writer, text);
    }

    assert!(fs::symlink_metadata(logs.join("engine.log.1"))
        .expect(".1")
        .file_type()
        .is_symlink());
    assert_eq!(fs::read_to_string(&elsewhere).expect("read"), "untouched");
    let live = fs::read_to_string(log_path(tmp.path())).expect("live");
    let (notes, kept): (Vec<&str>, Vec<&str>) =
        live.lines().partition(|l| l.contains("rotation failed"));
    assert_eq!(kept, ["aaa", "bbb", "ccc"]);
    assert_eq!(notes.len(), 1, "the failure is noted once: {live}");
    assert!(
        notes[0].starts_with("WARN soulsync_sync::logging: "),
        "{live}"
    );
}

#[test]
fn a_logs_folder_removed_while_active_is_recreated() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut writer = active_writer(tmp.path(), 1_000, 3);
    line(&mut writer, "before");

    fs::remove_dir_all(tmp.path().join("logs")).expect("remove logs");
    line(&mut writer, "after");

    assert_eq!(log_files(tmp.path()), files(&[("engine.log", "after\n")]));
}

/// A file size limit makes the kernel fail a write part way, as a full disk does. The limit is
/// per process, so the body runs in a child process that runs this one test.
#[test]
fn a_write_the_disk_refuses_is_an_error_and_the_next_line_starts_clean() {
    const CHILD_FOLDER: &str = "SOULSYNC_TEST_FULL_DISK_FOLDER";
    const NAME: &str = "a_write_the_disk_refuses_is_an_error_and_the_next_line_starts_clean";

    if let Some(folder) = std::env::var_os(CHILD_FOLDER) {
        let mut writer = active_writer(Path::new(&folder), 1_000, 3);
        line(&mut writer, "before");

        set_file_size_limit(10);
        let refused = writer.write_all(b"too long for the disk\n");
        let still_refused = writer.write_all(b"second\n");
        set_file_size_limit(libc::RLIM_INFINITY);

        assert!(refused.is_err());
        assert!(still_refused.is_err());
        line(&mut writer, "after");
        return;
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let child = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", NAME, "--nocapture"])
        .env(CHILD_FOLDER, tmp.path())
        .output()
        .expect("run child");
    assert!(
        child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stdout)
    );
    assert_eq!(
        log_files(tmp.path()),
        files(&[("engine.log", "before\ntoo\nafter\n")])
    );
}

fn set_file_size_limit(bytes: libc::rlim_t) {
    // SAFETY: plain libc calls on this single-test child process with a valid `rlimit` value.
    unsafe {
        libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        assert_eq!(libc::getrlimit(libc::RLIMIT_FSIZE, &mut limit), 0);
        limit.rlim_cur = bytes;
        assert_eq!(libc::setrlimit(libc::RLIMIT_FSIZE, &limit), 0);
    }
}
