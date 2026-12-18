//! `soulsync reset-engine-data` through the debug binary against a held single-instance guard.
//!
//! The run uses a legacy fixture in a `tempfile` folder, with `SOULSYNC_DATA_DIR` and `HOME` on
//! temp folders, so nothing touches the owner's files.

use std::fs;
use std::process::{Command, Output, Stdio};
use std::sync::Arc;

use soulsync_core::app_db::AppDbError;
use soulsync_core::settings::SettingsStore;
use soulsync_desktop_lib::single_instance::{
    self, AcquireOutcome, InstanceCommand, ResponseStatus,
};
use soulsync_sync::importer::fixture::LegacyFixture;

fn reset_command(fixture: &LegacyFixture, home: &std::path::Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_soulsync"))
        .arg("reset-engine-data")
        .env("HOME", home)
        .env("SOULSYNC_DATA_DIR", &fixture.layout().data_folder)
        .env_remove("SOULSYNC_VERIFY_ROOT_LIMIT")
        .env_remove("RUST_LOG")
        .stdin(Stdio::null())
        .output()
        .expect("run soulsync")
}

/// The `sources` row count and the stored `engine.built_in_engine` value.
fn engine_data(fixture: &LegacyFixture) -> (i64, Option<String>) {
    let db = fixture.open_app_db().expect("open app db");
    let sources = db
        .read(|conn| {
            conn.query_row("SELECT COUNT(*) FROM sources", [], |row| row.get(0))
                .map_err(AppDbError::from)
        })
        .expect("count sources");
    let switch = SettingsStore::new(Arc::clone(&db))
        .list_namespace(soulsync_core::settings::SettingNamespace::Engine)
        .expect("engine settings")
        .get("built_in_engine")
        .cloned();
    db.close().expect("close app db");
    (sources, switch)
}

#[test]
fn reset_engine_data_refuses_while_an_app_instance_holds_the_data_folder() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (fixture, _) = LegacyFixture::standard(&tmp.path().join("fx"), None).expect("fixture");
    let home = tmp.path().join("home");
    fs::create_dir_all(&home).expect("home");
    fixture
        .prepare_data_folder_with(|db| {
            db.transaction(|tx| {
                tx.execute_batch(
                    "INSERT INTO sources (type, name, folder_name, folder_key, date_added)
                     VALUES ('youtube', 'A', 'A', 'a', '2026-12-01');
                     INSERT INTO settings (key, value, updated_at)
                     VALUES ('engine.built_in_engine', 'true', '2026-12-01');",
                )
                .map_err(AppDbError::from)
            })
        })
        .expect("engine data");
    let app_db = fixture.app_paths(true).app_db_path();
    let before = fs::read(&app_db).expect("read app db");

    let outcome = single_instance::acquire(
        &fixture.layout().data_folder,
        InstanceCommand::Launch { args: Vec::new() },
        |_| ResponseStatus::Accepted,
    )
    .expect("acquire the guard");
    let AcquireOutcome::Primary(app_instance) = outcome else {
        panic!("the test did not get the guard: {outcome:?}");
    };

    let refused = reset_command(&fixture, &home);

    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert_eq!(refused.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("app instance is running"), "{stderr}");
    assert!(refused.stdout.is_empty());
    assert_eq!(fs::read(&app_db).expect("read app db"), before);
    assert_eq!(engine_data(&fixture), (1, Some("true".to_string())));

    app_instance.release();
    let done = reset_command(&fixture, &home);

    let stdout = String::from_utf8_lossy(&done.stdout);
    assert_eq!(
        done.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&done.stderr)
    );
    assert!(stdout.contains("sources: 1 rows deleted"), "{stdout}");
    assert!(stdout.contains("engine.built_in_engine: off"), "{stdout}");
    assert_eq!(engine_data(&fixture), (0, Some("false".to_string())));
}
