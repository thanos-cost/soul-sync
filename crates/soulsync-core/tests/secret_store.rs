use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;
use std::sync::{Arc, Barrier};
use std::thread;

use soulsync_core::app_paths::{AppPaths, DefaultAppDirs, DATA_DIR_ENV_VAR};
use soulsync_core::secrets::{
    FileSecretStore, InMemorySecretStore, SecretStore, SecretStoreError, SecretValue, Secrets,
};

fn sample_all_eight_secrets() -> Secrets {
    Secrets {
        slsk_username: SecretValue::new("test-slsk-user"),
        slsk_password: SecretValue::new("  test-slsk-pass with spaces  "),
        slskd_api_key: SecretValue::new("test-slskd-api-key-0123456789abcdef"),
        anthropic_api_key: SecretValue::new("test-anthropic-key-fake-0001"),
        discogs_token: SecretValue::new("test-discogs-token-fake-0002"),
        spotify_client_id: SecretValue::new("test-spotify-client-id-fake"),
        spotify_client_secret: SecretValue::new("test-spotify-client-secret-fake"),
        spotify_refresh_token: SecretValue::new("test-spotify-refresh-token-fake"),
    }
}

fn assert_all_eight_secrets_round_trip(store: &dyn SecretStore) {
    let initial = store.load().expect("load empty secret store");
    assert!(initial.is_empty());
    assert_eq!(initial, Secrets::default());

    let expected = sample_all_eight_secrets();
    store.save(&expected).expect("save all eight secrets");

    let loaded = store.load().expect("load saved secrets");
    assert_eq!(loaded, expected);
    assert_eq!(
        loaded.slsk_password.as_ref().map(SecretValue::expose),
        Some("  test-slsk-pass with spaces  ")
    );
}

fn assert_partial_updates(store: &dyn SecretStore) {
    let after_first = store
        .update(&mut |secrets| {
            secrets.slsk_username = SecretValue::new("test-slsk-user");
            secrets.slsk_password = SecretValue::new("test-slsk-pass-v1");
        })
        .expect("first partial update");
    assert_eq!(
        after_first.slsk_username,
        SecretValue::new("test-slsk-user")
    );
    assert_eq!(
        after_first.slsk_password,
        SecretValue::new("test-slsk-pass-v1")
    );
    assert!(after_first.spotify_refresh_token.is_none());

    let after_second = store
        .update(&mut |secrets| {
            secrets.spotify_refresh_token = SecretValue::new("test-spotify-refresh-v1");
            secrets.anthropic_api_key = SecretValue::new("test-anthropic-key-v1");
        })
        .expect("second partial update");
    assert_eq!(
        after_second.slsk_username,
        SecretValue::new("test-slsk-user")
    );
    assert_eq!(
        after_second.slsk_password,
        SecretValue::new("test-slsk-pass-v1")
    );
    assert_eq!(
        after_second.spotify_refresh_token,
        SecretValue::new("test-spotify-refresh-v1")
    );
    assert_eq!(
        after_second.anthropic_api_key,
        SecretValue::new("test-anthropic-key-v1")
    );
    assert_eq!(
        store.load().expect("load after second update"),
        after_second
    );

    let after_third = store
        .update(&mut |secrets| {
            secrets.anthropic_api_key = None;
            secrets.spotify_refresh_token = SecretValue::new("test-spotify-refresh-v2");
        })
        .expect("third partial update");
    assert_eq!(
        after_third.slsk_username,
        SecretValue::new("test-slsk-user")
    );
    assert_eq!(
        after_third.slsk_password,
        SecretValue::new("test-slsk-pass-v1")
    );
    assert!(after_third.anthropic_api_key.is_none());
    assert_eq!(
        after_third.spotify_refresh_token,
        SecretValue::new("test-spotify-refresh-v2")
    );
    assert_eq!(store.load().expect("load after third update"), after_third);
}

fn assert_concurrent_updates(store: Arc<dyn SecretStore>) {
    let barrier = Arc::new(Barrier::new(8));
    let expected = sample_all_eight_secrets();
    let setters: [fn(&mut Secrets); 8] = [
        |s| s.slsk_username = SecretValue::new("test-slsk-user"),
        |s| s.slsk_password = SecretValue::new("  test-slsk-pass with spaces  "),
        |s| s.slskd_api_key = SecretValue::new("test-slskd-api-key-0123456789abcdef"),
        |s| s.anthropic_api_key = SecretValue::new("test-anthropic-key-fake-0001"),
        |s| s.discogs_token = SecretValue::new("test-discogs-token-fake-0002"),
        |s| s.spotify_client_id = SecretValue::new("test-spotify-client-id-fake"),
        |s| s.spotify_client_secret = SecretValue::new("test-spotify-client-secret-fake"),
        |s| s.spotify_refresh_token = SecretValue::new("test-spotify-refresh-token-fake"),
    ];

    let handles: Vec<_> = setters
        .into_iter()
        .map(|setter| {
            let store = Arc::clone(&store);
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                store
                    .update(&mut |secrets| setter(secrets))
                    .expect("concurrent secret update");
            })
        })
        .collect();

    for handle in handles {
        handle.join().expect("join writer thread");
    }

    let final_secrets = store.load().expect("load after concurrent updates");
    assert_eq!(final_secrets, expected);
}

#[test]
fn in_memory_secret_store_round_trips_all_eight_secrets() {
    let store: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::new());
    assert_all_eight_secrets_round_trip(store.as_ref());

    let seeded = sample_all_eight_secrets();
    let seeded_store = InMemorySecretStore::with_secrets(seeded.clone());
    assert_eq!(seeded_store.load().expect("load seeded"), seeded);
}

#[test]
fn in_memory_secret_store_supports_partial_and_concurrent_updates() {
    let partial_store: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::new());
    assert_partial_updates(partial_store.as_ref());

    let concurrent_store: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::new());
    assert_concurrent_updates(concurrent_store);
}

fn assert_mode_0600(path: &Path) {
    let mode = fs::metadata(path)
        .expect("read secret file metadata")
        .permissions()
        .mode()
        & 0o7777;
    assert_eq!(mode, 0o600, "expected mode 0600 at {}", path.display());
}

#[test]
fn file_secret_store_missing_file_reads_empty_and_save_round_trips_all_eight_secrets_at_0600() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data_dir = tmp.path().join("nested-data-folder");
    let secret_path = data_dir.join("secrets.json");

    let store = FileSecretStore::new(secret_path.clone());
    assert_eq!(store.path(), secret_path.as_path());

    // Reading a missing secret file returns empty secrets without creating folders or files.
    let empty = store.load().expect("load missing secret file");
    assert!(empty.is_empty());
    assert!(!data_dir.exists());
    assert!(!secret_path.exists());

    let port: Arc<dyn SecretStore> = Arc::new(store);
    assert_all_eight_secrets_round_trip(port.as_ref());
    assert_mode_0600(&secret_path);

    // No stray temporary files should remain in the data folder after save.
    let mut entries: Vec<String> = fs::read_dir(&data_dir)
        .expect("read data folder")
        .map(|entry| {
            entry
                .expect("dir entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    entries.sort();
    assert_eq!(entries, vec!["secrets.json".to_string()]);

    // Reopening on the same path reads the persisted secrets back.
    let reopened = FileSecretStore::new(secret_path.clone());
    assert_eq!(
        reopened.load().expect("load from reopened store"),
        sample_all_eight_secrets()
    );

    // Clearing all secrets replaces the file atomically and keeps mode 0600.
    reopened
        .save(&Secrets::default())
        .expect("save empty secrets");
    assert!(reopened.load().expect("load cleared secrets").is_empty());
    assert_mode_0600(&secret_path);
}

#[test]
fn file_secret_store_supports_partial_and_concurrent_updates_at_0600() {
    let tmp = tempfile::tempdir().expect("tempdir");

    let partial_path = tmp.path().join("partial").join("secrets.json");
    let partial_store: Arc<dyn SecretStore> = Arc::new(FileSecretStore::new(partial_path.clone()));
    assert_partial_updates(partial_store.as_ref());
    assert_mode_0600(&partial_path);

    let concurrent_path = tmp.path().join("concurrent").join("secrets.json");
    let concurrent_store: Arc<dyn SecretStore> =
        Arc::new(FileSecretStore::new(concurrent_path.clone()));
    assert_concurrent_updates(concurrent_store);
    assert_mode_0600(&concurrent_path);
}

#[test]
fn file_secret_store_tightens_existing_file_with_looser_permissions_to_0600() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let secret_path = tmp.path().join("secrets.json");
    let store = FileSecretStore::new(secret_path.clone());

    let expected = sample_all_eight_secrets();
    store.save(&expected).expect("initial save");

    for loose_mode in [0o644, 0o640, 0o666, 0o755, 0o700] {
        fs::set_permissions(&secret_path, fs::Permissions::from_mode(loose_mode))
            .expect("loosen permissions");
        let loaded = store.load().expect("load file with looser permissions");
        assert_eq!(loaded, expected);
        assert_mode_0600(&secret_path);
    }

    // Replacing a looser file through save() also lands at mode 0600.
    fs::set_permissions(&secret_path, fs::Permissions::from_mode(0o644))
        .expect("loosen permissions before save");
    store.save(&expected).expect("save over looser file");
    assert_mode_0600(&secret_path);
}

#[test]
fn file_secret_store_corrupt_files_return_typed_error_preserve_bytes_and_leak_no_secrets() {
    let canary = "CANARY_FAKE_SECRET_9f8e7d6c";
    let cases: Vec<(&str, Vec<u8>)> = vec![
        ("empty_file", Vec::new()),
        (
            "truncated_json",
            format!(r#"{{"slsk_password": "{canary}""#).into_bytes(),
        ),
        ("invalid_syntax", format!("not-json {canary}").into_bytes()),
        ("top_level_string", format!(r#""{canary}""#).into_bytes()),
        ("top_level_array", format!(r#"["{canary}"]"#).into_bytes()),
        (
            "wrong_field_type",
            format!(r#"{{"slsk_password": "{canary}", "discogs_token": 42}}"#).into_bytes(),
        ),
        (
            "trailing_garbage",
            format!(r#"{{"slsk_username": "alice"}} {canary}"#).into_bytes(),
        ),
        (
            "invalid_utf8",
            [&[0xff, 0xfe][..], canary.as_bytes()].concat(),
        ),
    ];

    for (label, raw_bytes) in cases {
        let tmp = tempfile::tempdir().expect("tempdir");
        let secret_path = tmp.path().join("secrets.json");
        fs::write(&secret_path, &raw_bytes).expect("write corrupt fixture");

        let store = FileSecretStore::new(secret_path.clone());

        let load_err = store
            .load()
            .expect_err(&format!("load must fail for {label}"));
        assert!(
            matches!(&load_err, SecretStoreError::Corrupt { path, .. } if path == &secret_path),
            "expected Corrupt error for {label}, got {load_err:?}"
        );
        let load_display = format!("{load_err}");
        let load_debug = format!("{load_err:?}");
        assert!(
            !load_display.contains(canary),
            "Display leaked secret bytes for {label}: {load_display}"
        );
        assert!(
            !load_debug.contains(canary),
            "Debug leaked secret bytes for {label}: {load_debug}"
        );
        assert_eq!(
            fs::read(&secret_path).expect("read corrupt file after load"),
            raw_bytes,
            "load must leave corrupt bytes untouched for {label}"
        );

        let mut closure_called = false;
        let update_err = store
            .update(&mut |secrets| {
                closure_called = true;
                secrets.slsk_username = SecretValue::new("should-never-write");
            })
            .expect_err(&format!("update must fail for {label}"));
        assert!(
            !closure_called,
            "update must not run mutation callback on corrupt file ({label})"
        );
        assert!(
            matches!(&update_err, SecretStoreError::Corrupt { path, .. } if path == &secret_path),
            "expected Corrupt error from update for {label}, got {update_err:?}"
        );
        assert!(!format!("{update_err}").contains(canary));
        assert!(!format!("{update_err:?}").contains(canary));
        assert_eq!(
            fs::read(&secret_path).expect("read corrupt file after update"),
            raw_bytes,
            "update must leave corrupt bytes untouched for {label}"
        );
    }
}

#[test]
fn debug_formatting_redacts_every_secret_value_across_types_and_adapters() {
    let secrets = sample_all_eight_secrets();
    let raw_values = [
        "test-slsk-user",
        "test-slsk-pass with spaces",
        "test-slskd-api-key-0123456789abcdef",
        "test-anthropic-key-fake-0001",
        "test-discogs-token-fake-0002",
        "test-spotify-client-id-fake",
        "test-spotify-client-secret-fake",
        "test-spotify-refresh-token-fake",
    ];

    let tmp = tempfile::tempdir().expect("tempdir");
    let file_store = FileSecretStore::new(tmp.path().join("secrets.json"));
    file_store.save(&secrets).expect("save secrets");
    let memory_store = InMemorySecretStore::with_secrets(secrets.clone());

    let single_value_debug = format!("{:?}", secrets.slsk_password.as_ref().expect("password"));
    assert_eq!(single_value_debug, "[REDACTED]");

    let formatted_outputs = [
        ("Secrets", format!("{secrets:?}")),
        ("Secrets pretty", format!("{secrets:#?}")),
        ("InMemorySecretStore", format!("{memory_store:?}")),
        ("FileSecretStore", format!("{file_store:?}")),
    ];

    assert!(formatted_outputs[0].1.contains("[REDACTED]"));
    assert!(formatted_outputs[2].1.contains("[REDACTED]"));

    for (label, rendered) in &formatted_outputs {
        for secret in raw_values {
            assert!(
                !rendered.contains(secret),
                "{label} Debug output leaked secret value {secret:?}: {rendered}"
            );
        }
    }
}

#[test]
fn file_secret_store_path_follows_soulsync_data_dir_through_app_paths() {
    assert_eq!(DATA_DIR_ENV_VAR, "SOULSYNC_DATA_DIR");

    let tmp = tempfile::tempdir().expect("tempdir");
    let default_data_dir = tmp.path().join("default-application-support");
    let default_cache_dir = tmp.path().join("default-caches");
    let override_dir = tmp.path().join("override-data");

    let overridden_paths = AppPaths::resolve(
        DefaultAppDirs {
            data_dir: default_data_dir.clone(),
            cache_dir: default_cache_dir.clone(),
        },
        Some(override_dir.to_str().expect("utf8 override path")),
    );
    assert!(overridden_paths.is_overridden);

    let overridden_store = FileSecretStore::new(overridden_paths.secrets_path());
    let expected = sample_all_eight_secrets();
    overridden_store
        .save(&expected)
        .expect("save secrets into overridden data folder");

    let override_file = override_dir.join("secrets.json");
    assert_eq!(overridden_store.path(), override_file.as_path());
    assert!(override_file.is_file());
    assert_mode_0600(&override_file);
    assert_eq!(
        overridden_store
            .load()
            .expect("load from overridden folder"),
        expected
    );
    assert!(
        !default_data_dir.exists(),
        "default data folder must stay untouched under SOULSYNC_DATA_DIR override"
    );
    assert!(
        !default_cache_dir.exists(),
        "default cache folder must stay untouched under SOULSYNC_DATA_DIR override"
    );

    let default_paths = AppPaths::resolve(
        DefaultAppDirs {
            data_dir: default_data_dir.clone(),
            cache_dir: default_cache_dir,
        },
        None,
    );
    assert!(!default_paths.is_overridden);
    let default_store = FileSecretStore::new(default_paths.secrets_path());
    default_store
        .update(&mut |secrets| {
            secrets.slsk_username = SecretValue::new("test-default-user");
        })
        .expect("update default data folder secret file");

    let default_file = default_data_dir.join("secrets.json");
    assert!(default_file.is_file());
    assert_mode_0600(&default_file);
    assert_eq!(
        default_store
            .load()
            .expect("load default store")
            .slsk_username,
        SecretValue::new("test-default-user")
    );
    // Overridden folder remains isolated from default folder writes.
    assert_eq!(
        overridden_store
            .load()
            .expect("overridden store stays independent"),
        expected
    );
}

#[test]
fn file_secret_store_ignores_blank_values_and_stale_temp_files_and_reports_typed_io_errors() {
    let tmp = tempfile::tempdir().expect("tempdir");

    // Blank strings in JSON on disk load as None rather than violating SecretValue invariants.
    let blank_path = tmp.path().join("blank-values").join("secrets.json");
    fs::create_dir_all(blank_path.parent().expect("parent")).expect("create dir");
    fs::write(
        &blank_path,
        r#"{"slsk_username": "   ", "slsk_password": "", "discogs_token": "test-valid-token"}"#,
    )
    .expect("write blank fields fixture");
    let blank_store = FileSecretStore::new(blank_path.clone());
    let loaded = blank_store.load().expect("load blank fields fixture");
    assert!(loaded.slsk_username.is_none());
    assert!(loaded.slsk_password.is_none());
    assert_eq!(loaded.discogs_token, SecretValue::new("test-valid-token"));
    assert_mode_0600(&blank_path);

    // A stale sibling temp file left behind by a prior crash does not block reads or writes.
    let stale_dir = tmp.path().join("stale-temp");
    fs::create_dir_all(&stale_dir).expect("create stale dir");
    fs::write(
        stale_dir.join(".secrets.json.tmp.0000000000000000"),
        b"partial",
    )
    .expect("write stale temp file");
    let stale_store = FileSecretStore::new(stale_dir.join("secrets.json"));
    assert!(stale_store.load().expect("load with stale temp").is_empty());
    stale_store
        .save(&sample_all_eight_secrets())
        .expect("save with stale temp");
    assert_eq!(
        stale_store.load().expect("reload after save"),
        sample_all_eight_secrets()
    );

    // Blocked parent path returns CreateDir and never leaks secret values.
    let blocking_file = tmp.path().join("not-a-folder");
    fs::write(&blocking_file, b"file").expect("write blocking file");
    let blocked_store = FileSecretStore::new(blocking_file.join("secrets.json"));
    let create_dir_err = blocked_store
        .save(&sample_all_eight_secrets())
        .expect_err("save under file parent must fail");
    assert!(
        matches!(&create_dir_err, SecretStoreError::CreateDir { path, .. } if path == &blocking_file),
        "expected CreateDir error, got {create_dir_err:?}"
    );
    assert!(!format!("{create_dir_err}").contains("test-slsk-pass"));
    assert!(!format!("{create_dir_err:?}").contains("test-slsk-pass"));

    // Target path that is a folder returns Io, leaves folder mode unchanged, and leaves no temp file.
    let target_dir = tmp.path().join("target-is-a-folder");
    fs::create_dir_all(&target_dir).expect("create target folder");
    fs::set_permissions(&target_dir, fs::Permissions::from_mode(0o755))
        .expect("set folder mode 0755");
    let dir_store = FileSecretStore::new(target_dir.clone());
    let load_dir_err = dir_store
        .load()
        .expect_err("loading a folder as secret file must fail");
    assert!(matches!(load_dir_err, SecretStoreError::Io { .. }));
    let dir_mode = fs::metadata(&target_dir)
        .expect("read folder metadata")
        .permissions()
        .mode()
        & 0o7777;
    assert_eq!(dir_mode, 0o755, "load must not chmod a folder target");

    let save_dir_err = dir_store
        .save(&sample_all_eight_secrets())
        .expect_err("saving over a folder target must fail");
    assert!(matches!(save_dir_err, SecretStoreError::Io { .. }));
    assert!(!format!("{save_dir_err}").contains("test-slsk-pass"));
    assert!(!format!("{save_dir_err:?}").contains("test-slsk-pass"));
    let leftover_temps: Vec<_> = fs::read_dir(tmp.path())
        .expect("read temp root")
        .filter_map(Result::ok)
        .filter(|entry| entry.file_name().to_string_lossy().contains(".tmp."))
        .collect();
    assert!(
        leftover_temps.is_empty(),
        "failed save must clean up its temp file, found {leftover_temps:?}"
    );
}

#[test]
fn poisoned_adapter_locks_return_lock_poisoned_and_leave_file_intact() {
    let mem_store = InMemorySecretStore::new();
    let initial = sample_all_eight_secrets();
    mem_store.save(&initial).expect("seed memory store");
    let panic_result = catch_unwind(AssertUnwindSafe(|| {
        let _ = mem_store.update(&mut |_| panic!("simulated callback panic"));
    }));
    assert!(panic_result.is_err());
    assert!(matches!(
        mem_store.load(),
        Err(SecretStoreError::LockPoisoned)
    ));
    assert!(matches!(
        mem_store.save(&Secrets::default()),
        Err(SecretStoreError::LockPoisoned)
    ));
    assert!(matches!(
        mem_store.update(&mut |_| {}),
        Err(SecretStoreError::LockPoisoned)
    ));

    let tmp = tempfile::tempdir().expect("tempdir");
    let secret_path = tmp.path().join("secrets.json");
    let file_store = FileSecretStore::new(secret_path.clone());
    file_store.save(&initial).expect("seed file store");
    let file_panic = catch_unwind(AssertUnwindSafe(|| {
        let _ = file_store.update(&mut |secrets| {
            secrets.slsk_username = None;
            panic!("simulated file callback panic");
        });
    }));
    assert!(file_panic.is_err());
    assert!(matches!(
        file_store.load(),
        Err(SecretStoreError::LockPoisoned)
    ));
    assert!(matches!(
        file_store.save(&Secrets::default()),
        Err(SecretStoreError::LockPoisoned)
    ));
    assert!(matches!(
        file_store.update(&mut |_| {}),
        Err(SecretStoreError::LockPoisoned)
    ));

    // A fresh adapter on the same file confirms the panic wrote nothing partial to disk.
    let fresh_reader = FileSecretStore::new(secret_path);
    assert_eq!(fresh_reader.load().expect("load intact file"), initial);
}
