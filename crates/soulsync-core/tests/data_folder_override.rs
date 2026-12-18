use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use soulsync_core::app_db::AppDb;
use soulsync_core::app_paths::{AppPaths, DefaultAppDirs, DestRootPath};
use soulsync_core::core_migrations;
use soulsync_core::events::IgnoringObserver;
use soulsync_core::library::{LibraryRootConfig, LibraryState};
use soulsync_core::secrets::{FileSecretStore, SecretStore, SecretValue};
use soulsync_core::settings::{LegacyMigrationPlan, LibraryRootMigrationOutcome, SettingsStore};
use soulsync_core::waveform::{WaveformCacheKey, WaveformResponse, WaveformService};

#[test]
fn overridden_app_paths_keep_all_database_files_in_override_folder_and_leave_defaults_untouched() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let default_data_dir = tmp.path().join("default-application-support");
    let default_cache_dir = tmp.path().join("default-caches");
    let override_dir = tmp.path().join("override-data");

    let music_dir = tmp.path().join("music");
    let playlist_dir = music_dir.join("Warmup");
    fs::create_dir_all(&playlist_dir).expect("create music folder");
    let golden_wav =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav");
    fs::copy(&golden_wav, playlist_dir.join("01 - Tone.wav")).expect("copy golden wav");

    let paths = AppPaths::resolve(
        DefaultAppDirs {
            data_dir: default_data_dir.clone(),
            cache_dir: default_cache_dir.clone(),
        },
        Some(override_dir.to_str().expect("utf8 override path")),
    );
    assert!(paths.is_overridden);
    assert_eq!(paths.data_dir, override_dir);
    assert_eq!(paths.cache_dir, override_dir.join("caches"));
    assert_eq!(paths.secrets_path(), override_dir.join("secrets.json"));

    let app_db = Arc::new(
        AppDb::open(&paths.app_db_path(), &[core_migrations()]).expect("open overridden AppDb"),
    );
    let settings = SettingsStore::new(Arc::clone(&app_db));
    let migration_plan = LegacyMigrationPlan::new(
        paths.config_path(),
        DestRootPath::from_path(tmp.path().join("unused-legacy-default")).expect("legacy default"),
    );
    assert_eq!(
        settings
            .migrate_legacy_library_roots_with(&migration_plan, |_| {
                panic!("fresh override folder must not probe sentinel")
            })
            .expect("migrate fresh override"),
        LibraryRootMigrationOutcome::InitializedUnset
    );

    let secret_store = FileSecretStore::new(paths.secrets_path());
    secret_store
        .update(&mut |secrets| {
            secrets.slsk_username = SecretValue::new("override-user");
        })
        .expect("write secret into override folder");
    assert_eq!(
        secret_store
            .load()
            .expect("read secret from override folder")
            .slsk_username
            .as_ref()
            .map(SecretValue::expose),
        Some("override-user")
    );

    let library = LibraryState::new(
        paths.data_dir.clone(),
        paths.cache_db_path(),
        Arc::clone(&app_db),
        Arc::new(IgnoringObserver),
    )
    .expect("create LibraryState with overridden paths");
    assert_eq!(library.data_dir(), override_dir.as_path());

    // Fresh override with no configured roots scans nothing and queues no analysis.
    assert_eq!(
        library.get_root_config().expect("empty root config"),
        LibraryRootConfig {
            dest_root: None,
            share_root: None,
            dest_available: false,
        }
    );
    assert!(library.list_roots().expect("empty roots").is_empty());
    assert!(library.list_tracks(None).expect("empty tracks").is_empty());
    assert!(library
        .analysis_backlog(usize::MAX, &std::collections::HashSet::new())
        .is_empty());

    let waveforms =
        WaveformService::new(paths.cache_db_path()).expect("create WaveformService with override");

    library
        .set_library_root(music_dir.to_string_lossy().into_owned())
        .expect("scan music library");

    let canonical_music = music_dir.canonicalize().expect("canonicalize music dir");
    assert_eq!(
        library.get_root_config().expect("configured root config"),
        LibraryRootConfig {
            dest_root: Some(canonical_music.to_string_lossy().into_owned()),
            share_root: None,
            dest_available: true,
        }
    );
    assert_eq!(
        settings
            .library_roots()
            .expect("read persisted roots from overridden AppDb")
            .dest_path()
            .map(|p| p.as_path()),
        Some(canonical_music.as_path())
    );
    assert!(
        canonical_music.join(".soulsync-dest").is_file(),
        "dest sentinel should be initialized on chosen dest root"
    );

    let created_tag = library
        .create_tag("Override Check", None)
        .expect("create custom tag in overridden AppDb");
    assert_eq!(created_tag.name, "Override Check");
    let tags = library
        .list_tags()
        .expect("read custom tags from overridden AppDb");
    assert_eq!(tags.len(), 1);
    assert_eq!(tags[0].name, "Override Check");

    let tracks = library
        .list_tracks(Some("dest"))
        .expect("list scanned tracks");
    assert_eq!(tracks.len(), 1);
    let resolved = library
        .resolve_track_path(&tracks[0].id)
        .expect("resolve scanned track path");
    let key = WaveformCacheKey {
        root_key: resolved.root_key,
        rel_path: resolved.rel_path,
        size_bytes: resolved.size_bytes,
        mtime_ns: resolved.mtime_ns,
    };

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut ready_peaks = None;
    while Instant::now() < deadline {
        match waveforms.get_or_enqueue(key.clone(), resolved.abs_path.clone()) {
            WaveformResponse::Ready { peaks } => {
                ready_peaks = Some(peaks);
                break;
            }
            WaveformResponse::Pending => thread::sleep(Duration::from_millis(25)),
            WaveformResponse::Unavailable => panic!("waveform unavailable for golden wav"),
        }
    }
    let peaks = ready_peaks.expect("waveform decode finished within timeout");
    assert!(!peaks.is_empty());

    // Reopening LibraryState against the overridden AppDb loads the persisted root without config.json.
    drop(library);
    let restarted = LibraryState::new(
        paths.data_dir.clone(),
        paths.cache_db_path(),
        Arc::clone(&app_db),
        Arc::new(IgnoringObserver),
    )
    .expect("reopen LibraryState with overridden paths");
    assert_eq!(
        restarted.get_root_config().expect("restarted root config"),
        LibraryRootConfig {
            dest_root: Some(canonical_music.to_string_lossy().into_owned()),
            share_root: None,
            dest_available: true,
        }
    );
    assert_eq!(
        restarted
            .list_tracks(Some("dest"))
            .expect("list tracks after restart")
            .len(),
        1
    );

    assert!(override_dir.join("library.db").is_file());
    assert!(override_dir.join("secrets.json").is_file());
    assert!(
        !override_dir.join("config.json").exists(),
        "config.json must no longer be written"
    );
    assert!(override_dir
        .join("caches")
        .join("library_cache.db")
        .is_file());
    assert!(
        !override_dir.join("library_cache.db").exists(),
        "cache database must stay separated under <override>/caches"
    );
    assert!(
        !default_data_dir.exists(),
        "default Application Support folder must remain untouched"
    );
    assert!(
        !default_cache_dir.exists(),
        "default Caches folder must remain untouched"
    );
}
