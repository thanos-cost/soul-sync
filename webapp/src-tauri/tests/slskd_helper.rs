//! Integration tests for the slskd helper config writer, spawn environment builder,
//! and binary locator. Never starts slskd or opens any real user folder.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use soulsync_core::app_paths::{AppPaths, DefaultAppDirs, DestRootPath, ShareRootPath};
use soulsync_core::secrets::SecretValue;
use soulsync_core::settings::{ConfiguredDestRoot, LibraryRoots};
use soulsync_desktop_lib::slskd_helper::{
    locate_slskd_binary_in, render_slskd_config, write_slskd_config, ShareRootRole,
    SlskdBinarySource, SlskdConfigError, SlskdEnvError, SlskdLocatorContext, SlskdLocatorError,
    SlskdPathError, SlskdPorts, SlskdSpawnEnv, SlskdWebPassword, SlskdWebPort, SoulseekListenPort,
    DEFAULT_SOULSEEK_LISTEN_PORT, SLSKD_BIN_ENV_VAR,
};
use soulsync_sync::settings::{SlskdApiKey, SlskdLaunchCredentials};

fn default_app_paths() -> AppPaths {
    AppPaths::resolve(
        DefaultAppDirs {
            data_dir: PathBuf::from(
                "/Users/alice/Library/Application Support/com.soulsync.desktop",
            ),
            cache_dir: PathBuf::from("/Users/alice/Library/Caches/com.soulsync.desktop"),
        },
        None,
    )
}

fn override_app_paths() -> AppPaths {
    AppPaths::resolve(
        DefaultAppDirs {
            data_dir: PathBuf::from(
                "/Users/alice/Library/Application Support/com.soulsync.desktop",
            ),
            cache_dir: PathBuf::from("/Users/alice/Library/Caches/com.soulsync.desktop"),
        },
        Some("/Volumes/External/test-data/run"),
    )
}

fn library_roots(dest: Option<&str>, share: Option<&str>) -> LibraryRoots {
    LibraryRoots {
        dest: dest.map(|raw| ConfiguredDestRoot {
            path: DestRootPath::parse(raw).expect("valid dest root"),
            sentinel_uuid: None,
        }),
        share: share.map(|raw| ShareRootPath::parse(raw).expect("valid share root")),
    }
}

#[test]
fn golden_default_mode_single_dest_root() {
    let ports = SlskdPorts::new(
        SlskdWebPort::new(54321).expect("valid web port"),
        SoulseekListenPort::DEFAULT,
    )
    .expect("valid ports");
    let yaml = render_slskd_config(
        &default_app_paths(),
        &library_roots(Some("/Users/alice/Music/SoulseekSync"), None),
        None,
        ports,
    )
    .expect("render default single root yaml");

    assert_eq!(yaml, include_str!("fixtures/slskd/default_single_root.yml"));
}

#[test]
fn golden_override_mode_unset_roots() {
    let ports = SlskdPorts::new(
        SlskdWebPort::new(55100).expect("valid web port"),
        SoulseekListenPort::new(55101).expect("valid listen port"),
    )
    .expect("valid ports");
    let yaml = render_slskd_config(&override_app_paths(), &LibraryRoots::default(), None, ports)
        .expect("render override unset roots yaml");

    assert_eq!(
        yaml,
        include_str!("fixtures/slskd/override_unset_roots.yml")
    );
}

#[test]
fn golden_overlapping_share_contains_dest() {
    let ports = SlskdPorts::new(
        SlskdWebPort::new(54321).expect("valid web port"),
        SoulseekListenPort::DEFAULT,
    )
    .expect("valid ports");
    let yaml = render_slskd_config(
        &default_app_paths(),
        &library_roots(
            Some("/Volumes/External/MUSIC/SoulseekSync"),
            Some("/Volumes/External/MUSIC"),
        ),
        None,
        ports,
    )
    .expect("render overlapping roots yaml");

    assert_eq!(
        yaml,
        include_str!("fixtures/slskd/overlapping_share_contains_dest.yml")
    );
}

#[test]
fn golden_disjoint_roots() {
    let ports = SlskdPorts::new(
        SlskdWebPort::new(54321).expect("valid web port"),
        SoulseekListenPort::DEFAULT,
    )
    .expect("valid ports");
    let yaml = render_slskd_config(
        &default_app_paths(),
        &library_roots(
            Some("/Volumes/External/SoulseekSync"),
            Some("/Users/alice/Archive"),
        ),
        None,
        ports,
    )
    .expect("render disjoint roots yaml");

    assert_eq!(yaml, include_str!("fixtures/slskd/disjoint_roots.yml"));
}

#[test]
fn golden_colliding_basename_disjoint_roots() {
    let ports = SlskdPorts::new(
        SlskdWebPort::new(55200).expect("valid web port"),
        SoulseekListenPort::new(55201).expect("valid listen port"),
    )
    .expect("valid ports");
    let yaml = render_slskd_config(
        &override_app_paths(),
        &library_roots(Some("/Volumes/External/Music"), Some("/Users/alice/Music")),
        None,
        ports,
    )
    .expect("render colliding basename roots yaml");

    assert_eq!(
        yaml,
        include_str!("fixtures/slskd/colliding_basename_roots.yml")
    );
}

#[test]
fn share_deduplication_and_edge_cases() {
    let ports = SlskdPorts::new(
        SlskdWebPort::new(54321).expect("valid web port"),
        SoulseekListenPort::DEFAULT,
    )
    .expect("valid ports");
    let paths = default_app_paths();

    // Identical roots with trailing slashes deduplicate to a single cleaned path.
    let equal_yaml = render_slskd_config(
        &paths,
        &library_roots(
            Some("/Volumes/External/MUSIC/"),
            Some("/Volumes/External/MUSIC"),
        ),
        None,
        ports,
    )
    .expect("equal roots");
    assert!(equal_yaml.contains("  directories:\n    - /Volumes/External/MUSIC\n  filters:"));

    // Dest containing share deduplicates to dest.
    let dest_contains_share = render_slskd_config(
        &paths,
        &library_roots(
            Some("/Volumes/External/MUSIC"),
            Some("/Volumes/External/MUSIC/Archive"),
        ),
        None,
        ports,
    )
    .expect("dest contains share");
    assert!(
        dest_contains_share.contains("  directories:\n    - /Volumes/External/MUSIC\n  filters:")
    );

    // Sibling name sharing only a string prefix is NOT treated as overlapping.
    let prefix_trap = render_slskd_config(
        &paths,
        &library_roots(
            Some("/Volumes/External/MUSIC-Downloads"),
            Some("/Volumes/External/MUSIC"),
        ),
        None,
        ports,
    )
    .expect("prefix trap");
    assert!(prefix_trap.contains(
        "  directories:\n    - /Volumes/External/MUSIC-Downloads\n    - /Volumes/External/MUSIC\n  filters:"
    ));

    // Case-insensitive basename collision is disambiguated.
    let case_collision = render_slskd_config(
        &paths,
        &library_roots(Some("/Volumes/External/MUSIC"), Some("/Users/alice/music")),
        None,
        ports,
    )
    .expect("case-insensitive collision");
    assert!(case_collision.contains(
        "  directories:\n    - '[dest-MUSIC]/Volumes/External/MUSIC'\n    - '[share-music]/Users/alice/music'\n  filters:"
    ));

    // When one colliding path contains `]`, only the other path gets an `[alias]` prefix
    // so slskd's greedy `^\[(.*)\](.*)$` parser in Share.cs never splits the `]` path.
    let one_bracket_collision = render_slskd_config(
        &paths,
        &library_roots(
            Some("/Volumes/External/Sets [2026]/Music"),
            Some("/Users/alice/Music"),
        ),
        None,
        ports,
    )
    .expect("single bracket collision");
    assert!(one_bracket_collision.contains(
        "  directories:\n    - '/Volumes/External/Sets [2026]/Music'\n    - '[share-Music]/Users/alice/Music'\n  filters:"
    ));

    // When both colliding paths contain `]`, refuse cleanly rather than emitting broken config.
    let both_bracket_err = render_slskd_config(
        &paths,
        &library_roots(
            Some("/Volumes/External/Sets [1]/Music"),
            Some("/Users/alice/Sets [2]/Music"),
        ),
        None,
        ports,
    )
    .expect_err("both colliding paths with ] must fail");
    assert!(matches!(
        both_bracket_err,
        SlskdConfigError::UnaliasableShareCollision { .. }
    ));

    // Special YAML characters (apostrophes, `: `, ` #`) are safely single-quoted.
    let special_yaml = render_slskd_config(
        &paths,
        &library_roots(Some("/Users/alice/O'Connor: Mix #1"), None),
        None,
        ports,
    )
    .expect("special yaml chars");
    assert!(special_yaml.contains("    - '/Users/alice/O''Connor: Mix #1'\n"));

    // Invalid share paths (root mount, traversal segments, control chars) fail with typed errors.
    let root_err = render_slskd_config(&paths, &library_roots(Some("/"), None), None, ports)
        .expect_err("root mount must fail");
    assert!(matches!(
        root_err,
        SlskdConfigError::InvalidSharePath {
            role: ShareRootRole::Dest,
            reason: SlskdPathError::RootMount,
        }
    ));

    let dotdot_err = render_slskd_config(
        &paths,
        &library_roots(None, Some("/Users/alice/../Music")),
        None,
        ports,
    )
    .expect_err(".. traversal must fail");
    assert!(matches!(
        dotdot_err,
        SlskdConfigError::InvalidSharePath {
            role: ShareRootRole::Share,
            reason: SlskdPathError::ContainsTraversal { .. },
        }
    ));

    let curdir_err = render_slskd_config(
        &paths,
        &library_roots(Some("/Users/alice/./Music"), None),
        None,
        ports,
    )
    .expect_err(". traversal must fail");
    assert!(matches!(
        curdir_err,
        SlskdConfigError::InvalidSharePath {
            role: ShareRootRole::Dest,
            reason: SlskdPathError::ContainsTraversal { .. },
        }
    ));

    let newline_err = render_slskd_config(
        &paths,
        &library_roots(Some("/Users/alice/Music\nweb:\n  port: 80"), None),
        None,
        ports,
    )
    .expect_err("newline in path must fail");
    assert!(matches!(
        newline_err,
        SlskdConfigError::InvalidSharePath {
            role: ShareRootRole::Dest,
            reason: SlskdPathError::ContainsControlChar { .. },
        }
    ));
}

#[test]
fn port_validation_and_selection_rules() {
    assert!(matches!(
        SlskdWebPort::new(0),
        Err(SlskdConfigError::InvalidWebPort(0))
    ));
    assert!(matches!(
        SoulseekListenPort::new(1023),
        Err(SlskdConfigError::InvalidListenPort(1023))
    ));
    assert_eq!(SoulseekListenPort::DEFAULT.get(), 50300);
    assert_eq!(DEFAULT_SOULSEEK_LISTEN_PORT, 50300);

    let web = SlskdWebPort::new(50300).expect("valid web port");
    assert!(matches!(
        SlskdPorts::new(web, SoulseekListenPort::DEFAULT),
        Err(SlskdConfigError::CollidingPorts(50300))
    ));

    // Override mode must refuse listen_port 50300 even when passed manually.
    let override_50300_err = render_slskd_config(
        &override_app_paths(),
        &LibraryRoots::default(),
        None,
        SlskdPorts::new(
            SlskdWebPort::new(54321).expect("valid web port"),
            SoulseekListenPort::DEFAULT,
        )
        .expect("distinct ports"),
    )
    .expect_err("override mode must reject listen port 50300");
    assert!(matches!(
        override_50300_err,
        SlskdConfigError::ReservedOverrideListenPort
    ));

    // Default mode chooses 50300 for Soulseek and a distinct loopback HTTP port.
    let default_ports = SlskdPorts::choose(false).expect("choose default ports");
    assert_eq!(default_ports.listen_port(), SoulseekListenPort::DEFAULT);
    assert_ne!(
        default_ports.web_port().get(),
        default_ports.listen_port().get()
    );
    assert_eq!(
        default_ports.loopback_base_url(),
        format!("http://127.0.0.1:{}", default_ports.web_port().get())
    );

    // Override mode chooses a Soulseek listen port != 50300 and a distinct web port.
    for _ in 0..8 {
        let override_ports = SlskdPorts::choose(true).expect("choose override ports");
        assert_ne!(
            override_ports.listen_port().get(),
            DEFAULT_SOULSEEK_LISTEN_PORT
        );
        assert!(override_ports.listen_port().get() >= 1024);
        assert_ne!(
            override_ports.web_port().get(),
            override_ports.listen_port().get()
        );
    }
}

#[test]
fn rendered_yaml_contains_zero_secret_keys_and_uses_slskd_0262_keys() {
    let ports = SlskdPorts::new(
        SlskdWebPort::new(54321).expect("valid web port"),
        SoulseekListenPort::DEFAULT,
    )
    .expect("valid ports");
    let yaml = render_slskd_config(
        &default_app_paths(),
        &library_roots(Some("/Volumes/External/MUSIC"), None),
        None,
        ports,
    )
    .expect("render yaml");

    for forbidden in [
        "username",
        "password",
        "api_key",
        "api_keys",
        "authentication",
        "disk: true",
    ] {
        assert!(
            !yaml.contains(forbidden),
            "slskd.yml must not contain {forbidden:?}:\n{yaml}"
        );
    }
}

#[test]
fn write_slskd_config_creates_folders_writes_mode_0600_atomically_and_replaces_idempotently() {
    let tmp = tempfile::tempdir().expect("create tempdir");
    let data_dir = tmp.path().join("data-folder");
    let app_paths = AppPaths {
        data_dir: data_dir.clone(),
        cache_dir: data_dir.join("caches"),
        is_overridden: true,
    };

    // Validation failure happens before any disk mutation.
    let invalid_ports = SlskdPorts::new(
        SlskdWebPort::new(54321).expect("valid web port"),
        SoulseekListenPort::DEFAULT,
    )
    .expect("distinct ports");
    let err = write_slskd_config(&app_paths, &LibraryRoots::default(), None, invalid_ports)
        .expect_err("override mode with port 50300 must fail before touching disk");
    assert!(matches!(err, SlskdConfigError::ReservedOverrideListenPort));
    assert!(!data_dir.join("slskd").exists());

    // First write creates slskd/, downloads/, incomplete/, and slskd.yml at mode 0600.
    let ports_one = SlskdPorts::new(
        SlskdWebPort::new(55300).expect("valid web port"),
        SoulseekListenPort::new(55301).expect("valid listen port"),
    )
    .expect("valid ports");
    let first = write_slskd_config(
        &app_paths,
        &library_roots(Some("/Volumes/External/MUSIC"), None),
        None,
        ports_one,
    )
    .expect("write initial slskd config");

    assert!(first.paths.app_dir().is_dir());
    assert!(first.paths.downloads_dir().is_dir());
    assert!(first.paths.incomplete_dir().is_dir());
    assert_eq!(first.paths.config_path(), data_dir.join("slskd/slskd.yml"));

    let on_disk = fs::read_to_string(first.paths.config_path()).expect("read written slskd.yml");
    assert_eq!(on_disk, first.yaml);
    assert_eq!(
        on_disk,
        render_slskd_config(
            &app_paths,
            &library_roots(Some("/Volumes/External/MUSIC"), None),
            None,
            ports_one,
        )
        .expect("render matching yaml")
    );
    #[cfg(unix)]
    {
        let mode = fs::metadata(first.paths.config_path())
            .expect("stat slskd.yml")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "slskd.yml must have mode 0600, got {mode:o}");
    }

    // Seed an existing download artifact and loosen slskd.yml permissions to 0644, then re-write.
    let existing_download = first.paths.downloads_dir().join("keep.flac");
    let existing_incomplete = first.paths.incomplete_dir().join("part.flac");
    fs::write(&existing_download, b"audio-bytes").expect("seed download file");
    fs::write(&existing_incomplete, b"partial-bytes").expect("seed incomplete file");
    #[cfg(unix)]
    fs::set_permissions(first.paths.config_path(), fs::Permissions::from_mode(0o644))
        .expect("loosen permissions");

    let ports_two = SlskdPorts::new(
        SlskdWebPort::new(55400).expect("valid web port"),
        SoulseekListenPort::new(55401).expect("valid listen port"),
    )
    .expect("valid ports");
    let second = write_slskd_config(
        &app_paths,
        &library_roots(
            Some("/Volumes/External/SoulseekSync"),
            Some("/Users/alice/Archive"),
        ),
        None,
        ports_two,
    )
    .expect("rewrite slskd config atomically");

    let replaced = fs::read_to_string(second.paths.config_path()).expect("read replaced slskd.yml");
    assert_eq!(replaced, second.yaml);
    assert!(replaced.contains("port: 55400"));
    assert!(replaced.contains("listen_port: 55401"));
    assert!(!replaced.contains("port: 55300"));
    assert_eq!(
        fs::read(&existing_download).expect("download preserved"),
        b"audio-bytes"
    );
    assert_eq!(
        fs::read(&existing_incomplete).expect("incomplete preserved"),
        b"partial-bytes"
    );
    #[cfg(unix)]
    {
        let mode = fs::metadata(second.paths.config_path())
            .expect("stat replaced slskd.yml")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            mode, 0o600,
            "replaced slskd.yml must regain mode 0600, got {mode:o}"
        );
    }

    // No leftover temp files remain under <data folder>/slskd.
    let entries: Vec<String> = fs::read_dir(second.paths.app_dir())
        .expect("read slskd dir")
        .map(|entry| {
            entry
                .expect("dir entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    assert!(
        entries.iter().all(|name| !name.contains(".tmp.")),
        "unexpected temp files left behind: {entries:?}"
    );
}

#[test]
fn write_slskd_config_cleans_up_temp_file_on_failure() {
    let tmp = tempfile::tempdir().expect("create tempdir");
    let data_dir = tmp.path().join("blocked-data");
    let app_paths = AppPaths {
        data_dir: data_dir.clone(),
        cache_dir: data_dir.join("caches"),
        is_overridden: true,
    };
    let ports = SlskdPorts::new(
        SlskdWebPort::new(55500).expect("valid web port"),
        SoulseekListenPort::new(55501).expect("valid listen port"),
    )
    .expect("valid ports");

    // Block slskd.yml with a folder so atomic rename fails.
    fs::create_dir_all(data_dir.join("slskd/slskd.yml")).expect("block target with folder");
    let err = write_slskd_config(&app_paths, &LibraryRoots::default(), None, ports)
        .expect_err("rename over a folder must fail");
    assert!(matches!(err, SlskdConfigError::Io { .. }));

    let entries: Vec<String> = fs::read_dir(data_dir.join("slskd"))
        .expect("read slskd dir")
        .map(|entry| {
            entry
                .expect("dir entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    assert!(
        entries.iter().all(|name| !name.contains(".tmp.")),
        "failed write must not leave orphan temp files: {entries:?}"
    );

    // Block downloads folder with a regular file so folder creation fails cleanly.
    let blocked_downloads_root = tmp.path().join("blocked-downloads");
    fs::create_dir_all(blocked_downloads_root.join("slskd")).expect("create slskd dir");
    fs::write(blocked_downloads_root.join("slskd/downloads"), b"not-a-dir")
        .expect("create blocking file");
    let blocked_paths = AppPaths {
        data_dir: blocked_downloads_root.clone(),
        cache_dir: blocked_downloads_root.join("caches"),
        is_overridden: true,
    };
    let err = write_slskd_config(&blocked_paths, &LibraryRoots::default(), None, ports)
        .expect_err("downloads blocked by regular file must fail");
    assert!(matches!(err, SlskdConfigError::CreateFolder { .. }));
}

#[test]
fn engine_download_dir_becomes_slskd_downloads_folder_and_incomplete_stays_in_the_data_folder() {
    let ports = SlskdPorts::new(
        SlskdWebPort::new(54321).expect("valid web port"),
        SoulseekListenPort::DEFAULT,
    )
    .expect("valid ports");
    let yaml = render_slskd_config(
        &default_app_paths(),
        &LibraryRoots::default(),
        Some(Path::new("/Volumes/External/Downloads/Soulseek/")),
        ports,
    )
    .expect("render with a downloads folder");
    assert!(
        yaml.contains(
            "directories:\n  downloads: /Volumes/External/Downloads/Soulseek\n  incomplete: \
             /Users/alice/Library/Application Support/com.soulsync.desktop/slskd/incomplete\n"
        ),
        "{yaml}"
    );

    for (raw, check) in [
        ("relative/downloads", "relative"),
        ("/", "root"),
        ("/tmp/../escape", "traversal"),
        ("/tmp/bad\nline", "control"),
    ] {
        let err = render_slskd_config(
            &default_app_paths(),
            &LibraryRoots::default(),
            Some(Path::new(raw)),
            ports,
        )
        .expect_err(&format!("renderer must reject a {check} downloads folder"));
        assert!(
            matches!(err, SlskdConfigError::InvalidDownloadsFolder(_)),
            "{check}: {err:?}"
        );
    }
}

#[test]
fn write_slskd_config_creates_a_missing_downloads_folder_and_refuses_an_unwritable_one() {
    let tmp = tempfile::tempdir().expect("create tempdir");
    let data_dir = tmp.path().join("data-folder");
    let app_paths = AppPaths {
        data_dir: data_dir.clone(),
        cache_dir: data_dir.join("caches"),
        is_overridden: true,
    };
    let ports = SlskdPorts::new(
        SlskdWebPort::new(55600).expect("valid web port"),
        SoulseekListenPort::new(55601).expect("valid listen port"),
    )
    .expect("valid ports");

    let downloads = tmp.path().join("Owner Downloads").join("soulseek");
    let written = write_slskd_config(
        &app_paths,
        &LibraryRoots::default(),
        Some(&downloads),
        ports,
    )
    .expect("write with a missing downloads folder");
    assert!(
        downloads.is_dir(),
        "slskd needs a custom downloads folder to exist"
    );
    assert_eq!(written.paths.downloads_dir(), downloads);
    assert_eq!(
        written.paths.incomplete_dir(),
        data_dir.join("slskd/incomplete")
    );
    assert!(
        !data_dir.join("slskd/downloads").exists(),
        "the default downloads folder is not created when the setting names another"
    );
    let on_disk = fs::read_to_string(written.paths.config_path()).expect("read slskd.yml");
    assert!(
        on_disk.contains(&format!("  downloads: '{}'\n", downloads.display()))
            || on_disk.contains(&format!("  downloads: {}\n", downloads.display())),
        "{on_disk}"
    );
    assert_eq!(
        fs::read_dir(&downloads).expect("read downloads").count(),
        0,
        "the write check leaves nothing behind"
    );

    let read_only = tmp.path().join("read-only");
    fs::create_dir_all(&read_only).expect("create read-only folder");
    fs::set_permissions(&read_only, fs::Permissions::from_mode(0o555)).expect("chmod 0555");
    let err = write_slskd_config(
        &app_paths,
        &LibraryRoots::default(),
        Some(&read_only),
        ports,
    )
    .expect_err("an unwritable downloads folder must fail before slskd starts");
    fs::set_permissions(&read_only, fs::Permissions::from_mode(0o755)).expect("chmod back");
    match err {
        SlskdConfigError::FolderNotWritable { path, .. } => assert_eq!(path, read_only),
        other => panic!("expected FolderNotWritable, got {other:?}"),
    }
}

fn fake_launch_credentials() -> SlskdLaunchCredentials {
    SlskdLaunchCredentials::new(
        SecretValue::new("fake_slsk_user").expect("valid username"),
        SecretValue::new("fake_slsk_pass with spaces").expect("valid password"),
        SlskdApiKey::new("0123456789abcdef0123456789abcdef").expect("valid api key"),
    )
    .expect("valid launch credentials")
}

#[test]
fn spawn_env_builds_exact_ten_keys_with_expected_values_and_fresh_random_web_password() {
    let app_paths = override_app_paths();
    let credentials = fake_launch_credentials();

    let first = SlskdSpawnEnv::build(&app_paths, &credentials).expect("build first spawn env");
    let second = SlskdSpawnEnv::build(&app_paths, &credentials).expect("build second spawn env");

    let first_map = first.expose_map();
    let expected_keys: BTreeSet<&str> = [
        "DOTNET_BUNDLE_EXTRACT_BASE_DIR",
        "DOTNET_GCConserveMemory",
        "DOTNET_gcConcurrent",
        "DOTNET_gcServer",
        "SLSKD_API_KEY",
        "SLSKD_APP_DIR",
        "SLSKD_HEADLESS",
        "SLSKD_PASSWORD",
        "SLSKD_SLSK_PASSWORD",
        "SLSKD_SLSK_USERNAME",
    ]
    .into_iter()
    .collect();
    let actual_keys: BTreeSet<&str> = first.keys().collect();
    assert_eq!(actual_keys, expected_keys);
    assert_eq!(first.len(), 10);
    assert!(!first.is_empty());

    assert_eq!(
        first_map.get("SLSKD_APP_DIR").copied(),
        Some("/Volumes/External/test-data/run/slskd")
    );
    assert_eq!(
        first_map.get("DOTNET_BUNDLE_EXTRACT_BASE_DIR").copied(),
        Some("/Volumes/External/test-data/run/slskd/dotnet-extract")
    );
    assert_eq!(first_map.get("SLSKD_HEADLESS").copied(), Some("true"));
    // slskd's own Docker image runs workstation GC. The runtime config of the published binary
    // turns server GC on, which gives slskd one heap per core.
    assert_eq!(first_map.get("DOTNET_gcServer").copied(), Some("0"));
    assert_eq!(first_map.get("DOTNET_gcConcurrent").copied(), Some("1"));
    assert_eq!(first_map.get("DOTNET_GCConserveMemory").copied(), Some("9"));
    assert!(
        !first_map.contains_key("DOTNET_GCHeapHardLimit"),
        "a heap hard limit would turn growth past it into a crash"
    );
    assert_eq!(
        first_map.get("SLSKD_SLSK_USERNAME").copied(),
        Some("fake_slsk_user")
    );
    assert_eq!(
        first_map.get("SLSKD_SLSK_PASSWORD").copied(),
        Some("fake_slsk_pass with spaces")
    );
    assert_eq!(
        first_map.get("SLSKD_API_KEY").copied(),
        Some("0123456789abcdef0123456789abcdef")
    );

    let first_web_pw = first_map
        .get("SLSKD_PASSWORD")
        .copied()
        .expect("SLSKD_PASSWORD set");
    let second_web_pw = second
        .expose_map()
        .get("SLSKD_PASSWORD")
        .copied()
        .expect("second SLSKD_PASSWORD set");
    assert_eq!(first_web_pw.len(), 32);
    assert!(first_web_pw
        .bytes()
        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()));
    assert_ne!(first_web_pw, "slskd");
    assert_ne!(
        first_web_pw, second_web_pw,
        "each launch must generate a fresh random SLSKD_PASSWORD"
    );
    assert!(
        first_map.values().all(|value| !value.is_empty()),
        "spawn env must omit unset optional variables instead of setting empty strings"
    );
}

#[test]
fn spawn_env_redacts_all_secrets_in_debug_and_validates_web_password() {
    let app_paths = default_app_paths();
    let credentials = fake_launch_credentials();
    let fixed_pw =
        SlskdWebPassword::new("synthetic-launch-password-987654").expect("valid web password");

    let pw_debug = format!("{fixed_pw:?}");
    assert_eq!(pw_debug, "[REDACTED]");
    assert!(!pw_debug.contains("synthetic-launch-password-987654"));

    let env = SlskdSpawnEnv::build_with_web_password(&app_paths, &credentials, fixed_pw)
        .expect("build deterministic spawn env");
    let debug = format!("{env:?}");
    for secret in [
        "fake_slsk_user",
        "fake_slsk_pass with spaces",
        "0123456789abcdef0123456789abcdef",
        "synthetic-launch-password-987654",
    ] {
        assert!(
            !debug.contains(secret),
            "Debug output must never leak {secret:?}: {debug}"
        );
    }
    assert!(debug.contains("[REDACTED]"), "{debug}");
    assert!(debug.contains("SLSKD_APP_DIR"), "{debug}");
    assert!(debug.contains("SLSKD_HEADLESS"), "{debug}");
    assert!(debug.contains("DOTNET_BUNDLE_EXTRACT_BASE_DIR"), "{debug}");

    let too_long = "x".repeat(256);
    for invalid in ["", "   ", "slskd", "bad\0pw", "bad\npw", too_long.as_str()] {
        let err = SlskdWebPassword::new(invalid).expect_err("invalid web password must fail");
        assert!(matches!(err, SlskdEnvError::InvalidWebPassword(_)));
        assert!(!err.to_string().contains(invalid) || invalid.is_empty() || invalid == "slskd");
    }
}

#[test]
fn spawn_env_apply_to_command_clears_inherited_and_preexisting_slskd_variables() {
    let app_paths = override_app_paths();
    let credentials = fake_launch_credentials();
    let env = SlskdSpawnEnv::build(&app_paths, &credentials).expect("build spawn env");

    let mut cmd = Command::new("/usr/bin/env");
    cmd.env("SLSKD_SHARED_DIR", "/leaked/a;/leaked/b")
        .env("SLSKD_SHARE_FILTER", "leaked")
        .env("SLSKD_SLSK_LISTEN_PORT", "12345")
        .env("ANTHROPIC_API_KEY", "sk-ant-leaked");

    env.apply_to_command(&mut cmd);

    // Command's recorded environment contains only the exact 10 controlled variables.
    let cmd_envs: BTreeMap<String, Option<String>> = cmd
        .get_envs()
        .map(|(k, v)| {
            (
                k.to_string_lossy().into_owned(),
                v.map(|val| val.to_string_lossy().into_owned()),
            )
        })
        .collect();
    assert_eq!(cmd_envs.len(), 10, "unexpected command envs: {cmd_envs:?}");
    assert!(!cmd_envs.contains_key("SLSKD_SHARED_DIR"));
    assert!(!cmd_envs.contains_key("SLSKD_SHARE_FILTER"));
    assert!(!cmd_envs.contains_key("SLSKD_SLSK_LISTEN_PORT"));
    assert!(!cmd_envs.contains_key("ANTHROPIC_API_KEY"));

    // Verify at the OS process boundary via `/usr/bin/env` (never slskd) that zero inherited
    // parent environment variables (such as PATH, HOME, or any SLSKD_*) survive into the child.
    let output = cmd.output().expect("run /usr/bin/env");
    assert!(output.status.success(), "env command failed: {output:?}");
    let stdout = String::from_utf8(output.stdout).expect("utf-8 env output");
    let child_env: BTreeMap<String, String> = stdout
        .lines()
        .map(|line| {
            let (k, v) = line.split_once('=').expect("KEY=VALUE line");
            (k.to_string(), v.to_string())
        })
        .collect();

    let expected: BTreeMap<String, String> = env
        .expose_map()
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    assert_eq!(child_env, expected);
}

fn write_fake_binary(path: &Path, executable: bool) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create fake binary parent");
    }
    fs::write(path, b"#!/bin/sh\nexit 0\n").expect("write fake binary");
    #[cfg(unix)]
    {
        let mode = if executable { 0o755 } else { 0o644 };
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).expect("set fake binary mode");
    }
}

#[test]
fn binary_locator_resolves_env_override_bundle_and_dev_paths_in_priority_order() {
    assert_eq!(SLSKD_BIN_ENV_VAR, "SOULSYNC_SLSKD_BIN");

    let tmp = tempfile::tempdir().expect("create tempdir");
    let root = tmp.path();

    let override_bin = root.join("custom/slskd");
    let app_exe = root.join("SoulSync.app/Contents/MacOS/soulsync");
    let bundle_bin = root.join("SoulSync.app/Contents/Helpers/slskd/slskd");
    let cargo_target = root.join("custom-target");
    let cargo_dev_bin = cargo_target.join("slskd-helper/slskd");
    let workspace_root = root.join("repo");
    let workspace_dev_bin = workspace_root.join("target/slskd-helper/slskd");

    write_fake_binary(&override_bin, true);
    write_fake_binary(&app_exe, true);
    write_fake_binary(&bundle_bin, true);
    write_fake_binary(&cargo_dev_bin, true);
    write_fake_binary(&workspace_dev_bin, true);

    // 1. Explicit SOULSYNC_SLSKD_BIN wins over bundle and dev paths.
    let from_override = locate_slskd_binary_in(&SlskdLocatorContext {
        env_override: Some(OsString::from(&override_bin)),
        current_exe: Some(app_exe.clone()),
        cargo_target_dir: Some(OsString::from(&cargo_target)),
        current_dir: Some(root.to_path_buf()),
        workspace_root: Some(workspace_root.clone()),
    })
    .expect("locate from env override");
    assert_eq!(from_override.source, SlskdBinarySource::EnvOverride);
    assert_eq!(from_override.path, override_bin);

    // Blank override is treated as unset, so bundle path wins next.
    let from_bundle = locate_slskd_binary_in(&SlskdLocatorContext {
        env_override: Some(OsString::from("   ")),
        current_exe: Some(app_exe.clone()),
        cargo_target_dir: Some(OsString::from(&cargo_target)),
        current_dir: Some(root.to_path_buf()),
        workspace_root: Some(workspace_root.clone()),
    })
    .expect("locate from bundle");
    assert_eq!(from_bundle.source, SlskdBinarySource::AppBundle);
    assert_eq!(from_bundle.path, bundle_bin);

    // 3. When running outside a bundle (tauri dev) with CARGO_TARGET_DIR set, uses
    //    <CARGO_TARGET_DIR>/slskd-helper/slskd (including relative CARGO_TARGET_DIR).
    let dev_exe = cargo_target.join("debug/soulsync");
    let from_cargo_target = locate_slskd_binary_in(&SlskdLocatorContext {
        env_override: None,
        current_exe: Some(dev_exe),
        cargo_target_dir: Some(OsString::from("custom-target")),
        current_dir: Some(root.to_path_buf()),
        workspace_root: Some(workspace_root.clone()),
    })
    .expect("locate from relative CARGO_TARGET_DIR");
    assert_eq!(from_cargo_target.source, SlskdBinarySource::DevTarget);
    assert_eq!(from_cargo_target.path, cargo_dev_bin);

    // 4. When CARGO_TARGET_DIR is unset, falls back to <workspace_root>/target/slskd-helper/slskd.
    let from_workspace_target = locate_slskd_binary_in(&SlskdLocatorContext {
        env_override: None,
        current_exe: Some(workspace_root.join("target/debug/soulsync")),
        cargo_target_dir: None,
        current_dir: Some(root.to_path_buf()),
        workspace_root: Some(workspace_root.clone()),
    })
    .expect("locate from default target dir");
    assert_eq!(from_workspace_target.source, SlskdBinarySource::DevTarget);
    assert_eq!(from_workspace_target.path, workspace_dev_bin);
}

#[test]
fn binary_locator_fails_closed_on_bad_override_and_non_executable_or_missing_candidates() {
    let tmp = tempfile::tempdir().expect("create tempdir");
    let root = tmp.path();

    let app_exe = root.join("SoulSync.app/Contents/MacOS/soulsync");
    let bundle_bin = root.join("SoulSync.app/Contents/Helpers/slskd/slskd");
    let workspace_root = root.join("repo");
    let workspace_dev_bin = workspace_root.join("target/slskd-helper/slskd");
    write_fake_binary(&app_exe, true);
    write_fake_binary(&workspace_dev_bin, true);

    // Missing explicit SOULSYNC_SLSKD_BIN must fail closed instead of falling back to dev.
    let missing_override = root.join("missing/slskd");
    let err = locate_slskd_binary_in(&SlskdLocatorContext {
        env_override: Some(OsString::from(&missing_override)),
        current_exe: Some(app_exe.clone()),
        cargo_target_dir: None,
        current_dir: Some(root.to_path_buf()),
        workspace_root: Some(workspace_root.clone()),
    })
    .expect_err("missing explicit override must fail closed");
    assert!(matches!(
        err,
        SlskdLocatorError::OverrideNotFound { ref path } if path == &missing_override
    ));
    assert!(err
        .to_string()
        .contains(&missing_override.display().to_string()));

    // Non-executable file at bundle path fails with NotExecutable instead of falling back.
    write_fake_binary(&bundle_bin, false);
    let err = locate_slskd_binary_in(&SlskdLocatorContext {
        env_override: None,
        current_exe: Some(app_exe.clone()),
        cargo_target_dir: None,
        current_dir: Some(root.to_path_buf()),
        workspace_root: Some(workspace_root.clone()),
    })
    .expect_err("non-executable bundle binary must fail");
    assert!(matches!(
        err,
        SlskdLocatorError::NotExecutable {
            source: SlskdBinarySource::AppBundle,
            ref path,
        } if path == &bundle_bin
    ));
    assert!(err.to_string().contains(&bundle_bin.display().to_string()));

    // Folder at override path fails with NotAFile (folders carry +x on Unix).
    let dir_path = root.join("not-a-file-slskd");
    fs::create_dir_all(&dir_path).expect("create folder");
    let err = locate_slskd_binary_in(&SlskdLocatorContext {
        env_override: Some(OsString::from(&dir_path)),
        current_exe: None,
        cargo_target_dir: None,
        current_dir: None,
        workspace_root: None,
    })
    .expect_err("folder at binary path must fail");
    assert!(matches!(
        err,
        SlskdLocatorError::NotAFile {
            source: SlskdBinarySource::EnvOverride,
            ref path,
        } if path == &dir_path
    ));

    // When all searched locations are absent, NotFound names every path it looked for.
    fs::remove_file(&bundle_bin).expect("remove bundle binary");
    fs::remove_file(&workspace_dev_bin).expect("remove dev binary");
    let err = locate_slskd_binary_in(&SlskdLocatorContext {
        env_override: None,
        current_exe: Some(app_exe),
        cargo_target_dir: None,
        current_dir: Some(root.to_path_buf()),
        workspace_root: Some(workspace_root),
    })
    .expect_err("all missing paths must fail with NotFound");
    match &err {
        SlskdLocatorError::NotFound { searched } => {
            assert_eq!(
                searched.len(),
                2,
                "expected bundle + dev searched: {searched:?}"
            );
            assert_eq!(searched[0].source, SlskdBinarySource::AppBundle);
            assert_eq!(searched[0].path, bundle_bin);
            assert_eq!(searched[1].source, SlskdBinarySource::DevTarget);
            assert_eq!(searched[1].path, workspace_dev_bin);
        }
        other => panic!("expected NotFound, got {other:?}"),
    }
    let message = err.to_string();
    assert!(
        message.contains(&bundle_bin.display().to_string()),
        "{message}"
    );
    assert!(
        message.contains(&workspace_dev_bin.display().to_string()),
        "{message}"
    );
}

#[test]
fn invalid_data_folder_is_rejected_by_both_config_renderer_and_spawn_env() {
    let ports = SlskdPorts::new(
        SlskdWebPort::new(54321).expect("valid web port"),
        SoulseekListenPort::DEFAULT,
    )
    .expect("valid ports");
    let creds = fake_launch_credentials();

    for (raw, check) in [
        ("", "empty"),
        ("relative/data", "relative"),
        ("/", "root"),
        ("/tmp/../escape", "traversal"),
        ("/tmp/bad\nline", "control"),
    ] {
        let bad_paths = AppPaths {
            data_dir: PathBuf::from(raw),
            cache_dir: PathBuf::from("/tmp/caches"),
            is_overridden: false,
        };
        let cfg_err = render_slskd_config(&bad_paths, &LibraryRoots::default(), None, ports)
            .expect_err(&format!("config renderer must reject {check} data folder"));
        assert!(
            matches!(cfg_err, SlskdConfigError::InvalidDataFolder(_)),
            "expected InvalidDataFolder for {check}, got {cfg_err:?}"
        );
        let env_err = SlskdSpawnEnv::build(&bad_paths, &creds)
            .expect_err(&format!("spawn env must reject {check} data folder"));
        assert!(
            matches!(env_err, SlskdEnvError::InvalidDataFolder(_)),
            "expected InvalidDataFolder for {check}, got {env_err:?}"
        );
    }
}

#[test]
fn binary_locator_handles_full_bundle_license_layout_and_detached_dev_target() {
    let tmp = tempfile::tempdir().expect("create tempdir");
    let root = tmp.path();

    // Recreate the exact bundle layout including Contents/Resources/slskd/LICENSE
    // and the relative symlink Contents/Helpers/slskd/LICENSE -> ../../Resources/slskd/LICENSE.
    let contents = root.join("SoulSync.app/Contents");
    let app_exe = contents.join("MacOS/soulsync");
    let bundle_bin = contents.join("Helpers/slskd/slskd");
    let license_real = contents.join("Resources/slskd/LICENSE");
    fs::create_dir_all(license_real.parent().expect("license parent")).expect("create resources");
    fs::write(&license_real, b"AGPL-3.0 placeholder\n").expect("write license");
    write_fake_binary(&app_exe, true);
    write_fake_binary(&bundle_bin, true);
    #[cfg(unix)]
    std::os::unix::fs::symlink(
        "../../Resources/slskd/LICENSE",
        contents.join("Helpers/slskd/LICENSE"),
    )
    .expect("create license symlink");

    // Release-style context (workspace_root = None, cargo_target_dir = None) resolves the bundle binary.
    let found = locate_slskd_binary_in(&SlskdLocatorContext {
        env_override: None,
        current_exe: Some(app_exe.clone()),
        cargo_target_dir: None,
        current_dir: None,
        workspace_root: None,
    })
    .expect("locate bundle binary in release-style context");
    assert_eq!(found.source, SlskdBinarySource::AppBundle);
    assert_eq!(found.path, bundle_bin);

    // Removing the bundle binary in release-style context reports only the bundle candidate.
    fs::remove_file(&bundle_bin).expect("remove bundle binary");
    let err = locate_slskd_binary_in(&SlskdLocatorContext {
        env_override: None,
        current_exe: Some(app_exe),
        cargo_target_dir: None,
        current_dir: None,
        workspace_root: None,
    })
    .expect_err("missing bundle binary in release-style context must fail");
    match err {
        SlskdLocatorError::NotFound { searched } => {
            assert_eq!(searched.len(), 1);
            assert_eq!(searched[0].source, SlskdBinarySource::AppBundle);
            assert_eq!(searched[0].path, bundle_bin);
        }
        other => panic!("expected NotFound, got {other:?}"),
    }

    // Detached dev executable under a custom target dir without CARGO_TARGET_DIR exported
    // still locates <custom-target>/slskd-helper/slskd.
    let detached_target = root.join("detached-target");
    let detached_exe = detached_target.join("debug/soulsync");
    let detached_bin = detached_target.join("slskd-helper/slskd");
    write_fake_binary(&detached_exe, true);
    write_fake_binary(&detached_bin, true);
    let found_dev = locate_slskd_binary_in(&SlskdLocatorContext {
        env_override: None,
        current_exe: Some(detached_exe),
        cargo_target_dir: None,
        current_dir: Some(root.to_path_buf()),
        workspace_root: Some(root.join("empty-repo")),
    })
    .expect("locate detached dev binary");
    assert_eq!(found_dev.source, SlskdBinarySource::DevTarget);
    assert_eq!(found_dev.path, detached_bin);
}
