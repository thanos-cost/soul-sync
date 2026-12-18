//! With the "Built-in engine" switch off, no sync engine is attached to the library. This test
//! runs the daily library operations (scan, custom tag edits, track moves, folder renames,
//! folder creation, rescans) on a temp library with an observer that ignores folder renames,
//! and compares the outcomes, the library changes, the files on disk and every app database
//! row with `tests/golden/library_off_switch.txt`. That file was written by this test on the
//! Phase 5 architect base (e74ff1c), before `soulsync-core` gained file-ID registration,
//! custom tag copy, folder rename hooks and folder location resolution, so a match proves those
//! additions change nothing for the off path.
//!
//! Every path is inside a `tempfile::tempdir()`. Only synthetic copies of the golden WAV are
//! scanned, and nothing is moved to the Trash.

use std::fmt::Write as _;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use rusqlite::types::ValueRef;
use soulsync_core::app_db::{AppDb, AppDbError};
use soulsync_core::core_migrations;
use soulsync_core::events::{LibraryChange, LibraryObserver};
use soulsync_core::library::LibraryState;
use soulsync_core::track_id::{compute_folder_id, compute_track_id};

const GOLDEN: &str = include_str!("golden/library_off_switch.txt");

/// Records each change through the fields every observer knew before Phase 5, so it ignores
/// folder renames as today's observers do.
#[derive(Default)]
struct PrePhase5Observer {
    heard: Mutex<Vec<String>>,
}

impl LibraryObserver for PrePhase5Observer {
    fn changed(&self, change: LibraryChange) {
        let mut track_ids: Vec<String> = change
            .track_ids
            .iter()
            .map(|c| format!("{}>{}", c.old_id, c.new_id))
            .collect();
        track_ids.sort();
        let mut folder_ids: Vec<String> = change
            .folder_ids
            .iter()
            .map(|c| format!("{}>{}", c.old_id, c.new_id))
            .collect();
        folder_ids.sort();
        let mut tracks: Vec<String> = change
            .tracks
            .iter()
            .map(|t| format!("{} {} {:?}", t.id, t.rel_path, t.tag_ids))
            .collect();
        tracks.sort();
        self.heard.lock().unwrap().push(format!(
            "{:?} track_ids={track_ids:?} folder_ids={folder_ids:?} tracks={tracks:?}",
            change.reason
        ));
    }
}

struct Fixture {
    tmp: tempfile::TempDir,
    dest: PathBuf,
    share: PathBuf,
    app_db: Arc<AppDb>,
    state: Arc<LibraryState>,
    observer: Arc<PrePhase5Observer>,
}

fn fixture() -> Fixture {
    let tmp = tempfile::tempdir().expect("tempdir");
    let golden_wav =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav");
    let dest = tmp.path().join("SoulseekSync");
    let share = tmp.path().join("Share");
    for rel in [
        "SoulseekSync/Warmup/Artist - Opener.wav",
        "SoulseekSync/Warmup/Deep/Artist - Deeper.wav",
        "SoulseekSync/Peak/Artist - Banger.wav",
        "SoulseekSync/Peak/Artist - Closer.wav",
        "Share/Balearic/Artist - Sunset.wav",
        "Share/Balearic/Edits/Artist - Edit.wav",
    ] {
        let path = tmp.path().join(rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::copy(&golden_wav, path).unwrap();
    }
    fs::write(
        dest.join(".soulsync-dest"),
        "{\"volume_uuid\":\"off-switch-uuid\",\"created_at\":\"2026-12-07T00:00:00Z\"}\n",
    )
    .unwrap();
    let app_db =
        Arc::new(AppDb::open(&tmp.path().join("library.db"), &[core_migrations()]).unwrap());
    let observer = Arc::new(PrePhase5Observer::default());
    let state = LibraryState::new(
        tmp.path().join("data"),
        tmp.path().join("caches/library_cache.db"),
        Arc::clone(&app_db),
        observer.clone(),
    )
    .unwrap();
    state
        .set_library_root(dest.to_string_lossy().into_owned())
        .unwrap();
    state
        .set_share_root(Some(share.to_string_lossy().into_owned()))
        .unwrap();
    let dest = dest.canonicalize().unwrap();
    let share = share.canonicalize().unwrap();
    Fixture {
        tmp,
        dest,
        share,
        app_db,
        state,
        observer,
    }
}

impl Fixture {
    fn temp_root(&self) -> String {
        self.tmp
            .path()
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .into_owned()
    }

    /// Every file and folder under both library roots, relative to the temp folder.
    fn disk(&self) -> Vec<String> {
        let root = self.tmp.path().canonicalize().unwrap();
        let mut out = Vec::new();
        for base in [&self.dest, &self.share] {
            for entry in walkdir::WalkDir::new(base).sort_by_file_name() {
                let entry = entry.unwrap();
                let rel = entry
                    .path()
                    .strip_prefix(&root)
                    .unwrap()
                    .to_string_lossy()
                    .into_owned();
                let kind = if entry.file_type().is_dir() {
                    "dir"
                } else {
                    "file"
                };
                out.push(format!("{kind} {rel}"));
            }
        }
        out
    }

    /// Every row of every app database table, in table name and row ID order. Timestamps
    /// become `<time>`, absolute paths become relative to the temp folder, and inode and mtime
    /// become whether they match the file on disk.
    fn rows(&self) -> String {
        let temp_root = self.temp_root();
        self.app_db
            .read(|conn| {
                let mut out = String::new();
                let tables: Vec<String> = {
                    let mut stmt = conn.prepare(
                        "SELECT name FROM sqlite_master WHERE type = 'table'
                         AND name NOT LIKE 'sqlite_%' ORDER BY name",
                    )?;
                    let rows = stmt.query_map([], |r| r.get(0))?;
                    rows.collect::<Result<_, _>>()?
                };
                for table in tables {
                    writeln!(out, "table {table}").unwrap();
                    let mut stmt =
                        conn.prepare(&format!("SELECT * FROM \"{table}\" ORDER BY rowid"))?;
                    let names: Vec<String> = stmt
                        .column_names()
                        .into_iter()
                        .map(str::to_string)
                        .collect();
                    let mut rows = stmt.query([])?;
                    while let Some(row) = rows.next()? {
                        let mut cells = Vec::new();
                        let mut abs_path = None;
                        for (i, name) in names.iter().enumerate() {
                            let text = match row.get_ref(i)? {
                                ValueRef::Null => "NULL".to_string(),
                                ValueRef::Integer(n) => n.to_string(),
                                ValueRef::Real(x) => x.to_string(),
                                ValueRef::Text(t) => String::from_utf8_lossy(t).into_owned(),
                                ValueRef::Blob(b) => format!("blob:{}", b.len()),
                            };
                            if name == "abs_path" {
                                abs_path = Some(text.clone());
                            }
                            cells.push((name.clone(), text));
                        }
                        let on_disk = abs_path.as_deref().and_then(|p| fs::metadata(p).ok());
                        let line: Vec<String> = cells
                            .into_iter()
                            .map(|(name, text)| {
                                let value = if name.ends_with("_at") && text != "NULL" {
                                    "<time>".to_string()
                                } else if name == "inode" {
                                    format!(
                                        "matches_disk:{}",
                                        on_disk
                                            .as_ref()
                                            .is_some_and(|m| m.ino().to_string() == text)
                                    )
                                } else if name == "mtime_ns" {
                                    format!(
                                        "matches_disk:{}",
                                        on_disk.as_ref().is_some_and(|m| {
                                            (m.mtime() * 1_000_000_000 + m.mtime_nsec()).to_string()
                                                == text
                                        })
                                    )
                                } else {
                                    text.replace(&temp_root, "<tmp>")
                                };
                                format!("{name}={value}")
                            })
                            .collect();
                        writeln!(out, "  {}", line.join(" ")).unwrap();
                    }
                }
                Ok::<_, AppDbError>(out)
            })
            .unwrap()
    }
}

fn dest_folder(rel: &str) -> String {
    compute_folder_id("dest", rel)
}

fn dest_track(rel: &str) -> String {
    compute_track_id("dest", rel)
}

fn step(log: &mut String, name: &str, result: String) {
    writeln!(log, "== {name}\n{result}").unwrap();
}

#[test]
fn daily_library_operations_with_no_sync_engine_attached_match_the_pre_phase_5_golden_run() {
    let fx = fixture();
    let mut log = String::new();

    let opener = dest_track("Warmup/Artist - Opener.wav");
    let banger = dest_track("Peak/Artist - Banger.wav");
    let closer = dest_track("Peak/Artist - Closer.wav");

    let tag_a = fx.state.create_tag("Opener", None).unwrap();
    let tag_b = fx.state.create_tag("Peak Time", None).unwrap();
    step(&mut log, "create_tag", format!("{:?} {:?}", tag_a, tag_b));

    let tagged = fx
        .state
        .set_track_tags(
            &[opener.clone(), banger.clone()],
            &[tag_a.id, tag_b.id],
            &[],
        )
        .unwrap();
    let tagged: Vec<String> = tagged
        .iter()
        .map(|t| format!("{} {:?}", t.id, t.tag_ids))
        .collect();
    step(&mut log, "set_track_tags add", format!("{tagged:?}"));

    let untagged = fx
        .state
        .set_track_tags(std::slice::from_ref(&banger), &[], &[tag_b.id])
        .unwrap();
    let untagged: Vec<String> = untagged
        .iter()
        .map(|t| format!("{} {:?}", t.id, t.tag_ids))
        .collect();
    step(&mut log, "set_track_tags remove", format!("{untagged:?}"));

    let moved = fx
        .state
        .move_tracks(std::slice::from_ref(&closer), &dest_folder("Warmup"))
        .unwrap();
    step(
        &mut log,
        "move_tracks",
        format!("{:?} {:?}", moved.moved, moved.failed),
    );

    // Top-level dest folders renamed to the reserved names the engine refuses, a subfolder
    // rename, a case-only rename, and a share root folder rename. With the switch off none of
    // them is checked.
    for (rel, name) in [
        ("Warmup", "Unsorted"),
        ("Unsorted", "2026-01"),
        ("2026-01/Deep", "Deeper Still"),
        ("Peak", "PEAK"),
    ] {
        let outcome = fx.state.rename_folder(&dest_folder(rel), name).unwrap();
        let mut folder_ids: Vec<String> = outcome
            .folder_ids
            .iter()
            .map(|c| format!("{}>{}", c.old_id, c.new_id))
            .collect();
        folder_ids.sort();
        let mut track_ids: Vec<String> = outcome
            .track_ids
            .iter()
            .map(|c| format!("{}>{}", c.old_id, c.new_id))
            .collect();
        track_ids.sort();
        step(
            &mut log,
            &format!("rename_folder {rel} -> {name}"),
            format!(
                "folder={} {} {} track_ids={track_ids:?} folder_ids={folder_ids:?}",
                outcome.folder.id, outcome.folder.rel_path, outcome.folder.total_track_count
            ),
        );
    }
    let share_outcome = fx
        .state
        .rename_folder(&compute_folder_id("share", "Balearic"), "Balearic Beat")
        .unwrap();
    step(
        &mut log,
        "rename_folder share Balearic -> Balearic Beat",
        format!(
            "folder={} {}",
            share_outcome.folder.id, share_outcome.folder.rel_path
        ),
    );

    let created = fx
        .state
        .create_folder(&dest_folder(""), "Sunday Set")
        .unwrap();
    step(
        &mut log,
        "create_folder",
        format!("{} {}", created.id, created.rel_path),
    );

    // Old track IDs still resolve through their ID aliases.
    let resolved = fx.state.resolve_stream(&opener).map(|r| r.rel_path);
    step(
        &mut log,
        "resolve_stream old opener ID",
        format!("{resolved:?}"),
    );

    let rescan = fx.state.rescan(None).unwrap();
    step(&mut log, "rescan", format!("{rescan:?}"));

    let tracks: Vec<String> = fx
        .state
        .list_tracks(None)
        .unwrap()
        .iter()
        .map(|t| format!("{} {} {} {:?}", t.id, t.root_key, t.rel_path, t.tag_ids))
        .collect();
    step(&mut log, "list_tracks", tracks.join("\n"));
    let tree: Vec<String> = fx
        .state
        .folder_tree()
        .unwrap()
        .iter()
        .map(|n| {
            format!(
                "{} {} {} {}",
                n.id, n.root_key, n.rel_path, n.total_track_count
            )
        })
        .collect();
    step(&mut log, "folder_tree", tree.join("\n"));
    step(
        &mut log,
        "list_tags",
        format!("{:?}", fx.state.list_tags().unwrap()),
    );

    step(
        &mut log,
        "library changes",
        fx.observer.heard.lock().unwrap().join("\n"),
    );
    step(&mut log, "disk", fx.disk().join("\n"));
    step(&mut log, "app database rows", fx.rows());

    if log != GOLDEN {
        // Printed between markers so a reviewer can diff the run against the golden file.
        println!("<<<library_off_switch\n{log}library_off_switch>>>");
    }
    assert!(
        log == GOLDEN,
        "the off-path run differs from the pre-Phase 5 golden run"
    );
}
