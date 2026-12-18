//! Offline tests for the pinned slskd helper manifest, hash verification,
//! macOS bundle configuration, entitlements, and preparation script.

#[path = "../slskd_manifest.rs"]
mod slskd_manifest;

use std::collections::BTreeMap;
use std::path::Path;

use serde::Deserialize;
use slskd_manifest::{SlskdManifest, SlskdManifestError};

const SHA256_ABC: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
const SHA256_ABD: &str = "a52d159f262b2c6ddb724a61840befc36eb30c88877a4030b65cbe86298449c9";
const SHA256_EMPTY: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

fn synthetic_manifest(archive_sha256: &str) -> SlskdManifest {
    SlskdManifest {
        version: "0.26.2".to_string(),
        asset: "slskd-synthetic.zip".to_string(),
        url: "https://example.invalid/slskd-synthetic.zip".to_string(),
        sha256: archive_sha256.to_string(),
        binary_sha256: SHA256_EMPTY.to_string(),
        license_sha256: SHA256_EMPTY.to_string(),
        codesign_identifier: "com.soulsync.desktop.slskd".to_string(),
    }
}

#[test]
fn pinned_manifest_matches_slskd_0_26_2_osx_arm64_release() {
    let manifest = SlskdManifest::pinned().expect("embedded slskd manifest should parse");

    assert_eq!(manifest.version, "0.26.2");
    assert_eq!(manifest.asset, "slskd-0.26.2-osx-arm64.zip");
    assert_eq!(
        manifest.url,
        "https://github.com/slskd/slskd/releases/download/0.26.2/slskd-0.26.2-osx-arm64.zip"
    );
    assert_eq!(
        manifest.sha256,
        "18d3ebf7760cd93296b61f640c87b383b41a142cd445a04a633d3b596313ef85"
    );
    assert_eq!(
        manifest.binary_sha256,
        "de9b9a87a33663f5c1460b96b2c03a93dff9563a39f399d0ad64cd90c4f7d1c8"
    );
    assert_eq!(
        manifest.license_sha256,
        "20d71ecbd28812d94e2854bb8445254b942a04b66ef91c03c2c20753f98820cc"
    );
    assert_eq!(manifest.codesign_identifier, "com.soulsync.desktop.slskd");
}

#[test]
fn verify_archive_bytes_accepts_matching_bytes_and_refuses_tampered_bytes() {
    let manifest = synthetic_manifest(SHA256_ABC);

    assert_eq!(manifest.verify_archive_bytes(b"abc"), Ok(()));

    let err = manifest
        .verify_archive_bytes(b"abd")
        .expect_err("tampered bytes must be refused");
    assert_eq!(
        err,
        SlskdManifestError::HashMismatch {
            label: "slskd-synthetic.zip".to_string(),
            expected: SHA256_ABC.to_string(),
            actual: SHA256_ABD.to_string(),
        }
    );
    let message = err.to_string();
    assert!(message.contains("slskd-synthetic.zip"), "{message}");
    assert!(message.contains(SHA256_ABC), "{message}");
    assert!(message.contains(SHA256_ABD), "{message}");
}

#[test]
fn verify_archive_file_checks_matching_tampered_and_missing_paths() {
    let dir = tempfile::tempdir().expect("create tempdir");
    let archive_path = dir.path().join("slskd-synthetic.zip");
    std::fs::write(&archive_path, b"abc").expect("write synthetic archive");

    let manifest = synthetic_manifest(SHA256_ABC);
    assert_eq!(manifest.verify_archive_file(&archive_path), Ok(()));

    std::fs::write(&archive_path, b"abd").expect("tamper synthetic archive");
    let err = manifest
        .verify_archive_file(&archive_path)
        .expect_err("tampered file must be refused");
    assert_eq!(
        err,
        SlskdManifestError::HashMismatch {
            label: "slskd-synthetic.zip".to_string(),
            expected: SHA256_ABC.to_string(),
            actual: SHA256_ABD.to_string(),
        }
    );

    let missing_path = dir.path().join("missing.zip");
    let io_err = manifest
        .verify_archive_file(&missing_path)
        .expect_err("missing file must return an IO error");
    assert!(
        matches!(io_err, SlskdManifestError::Io { ref path, .. } if path == &missing_path),
        "unexpected error: {io_err:?}"
    );
}

#[test]
fn parse_rejects_malformed_hashes_empty_fields_and_unknown_keys() {
    let invalid_cases = [
        // Short hash
        r#"{
            "version": "0.26.2",
            "asset": "slskd.zip",
            "url": "https://example.invalid/slskd.zip",
            "sha256": "deadbeef",
            "binary_sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "license_sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "codesign_identifier": "com.soulsync.desktop.slskd"
        }"#,
        // Uppercase hex hash
        r#"{
            "version": "0.26.2",
            "asset": "slskd.zip",
            "url": "https://example.invalid/slskd.zip",
            "sha256": "BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD",
            "binary_sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "license_sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "codesign_identifier": "com.soulsync.desktop.slskd"
        }"#,
        // Non-HTTPS URL
        r#"{
            "version": "0.26.2",
            "asset": "slskd.zip",
            "url": "http://example.invalid/slskd.zip",
            "sha256": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            "binary_sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "license_sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "codesign_identifier": "com.soulsync.desktop.slskd"
        }"#,
        // Empty version
        r#"{
            "version": "",
            "asset": "slskd.zip",
            "url": "https://example.invalid/slskd.zip",
            "sha256": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            "binary_sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "license_sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "codesign_identifier": "com.soulsync.desktop.slskd"
        }"#,
        // Unknown key
        r#"{
            "version": "0.26.2",
            "asset": "slskd.zip",
            "url": "https://example.invalid/slskd.zip",
            "sha256": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            "binary_sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "license_sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "codesign_identifier": "com.soulsync.desktop.slskd",
            "extra": true
        }"#,
    ];

    for raw in invalid_cases {
        let err = SlskdManifest::parse(raw).expect_err("malformed manifest must fail");
        assert!(
            matches!(err, SlskdManifestError::InvalidManifest(_)),
            "unexpected error: {err:?}"
        );
    }
}

#[derive(Debug, Deserialize)]
struct TauriConfigSubset {
    bundle: TauriBundleSubset,
}

#[derive(Debug, Deserialize)]
struct TauriBundleSubset {
    #[serde(rename = "externalBin")]
    external_bin: Option<serde::de::IgnoredAny>,
    #[serde(rename = "macOS")]
    macos: Option<TauriMacOsBundle>,
}

#[derive(Debug, Deserialize)]
struct TauriMacOsBundle {
    #[serde(rename = "signingIdentity")]
    signing_identity: Option<String>,
    #[serde(rename = "hardenedRuntime")]
    hardened_runtime: Option<bool>,
    files: Option<BTreeMap<String, String>>,
}

#[test]
fn tauri_conf_ad_hoc_signs_app_and_copies_presigned_slskd_without_external_bin() {
    let conf_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tauri.conf.json");
    let raw = std::fs::read_to_string(&conf_path).expect("read tauri.conf.json");
    let conf: TauriConfigSubset = serde_json::from_str(&raw).expect("parse tauri.conf.json");

    assert!(
        conf.bundle.external_bin.is_none(),
        "slskd must not use bundle.externalBin"
    );
    let macos = conf.bundle.macos.expect("bundle.macOS must be configured");
    assert_eq!(macos.signing_identity.as_deref(), Some("-"));
    assert_eq!(macos.hardened_runtime, Some(true));

    let files = macos
        .files
        .expect("bundle.macOS.files must copy staged slskd and LICENSE");
    assert_eq!(
        files.get("Helpers/slskd").map(String::as_str),
        Some("../../target/slskd-helper/staged")
    );
    assert_eq!(
        files.get("Resources/slskd/LICENSE").map(String::as_str),
        Some("../../target/slskd-helper/LICENSE")
    );
    assert_eq!(
        files.len(),
        2,
        "unexpected bundle.macOS.files entries: {files:?}"
    );
}

#[test]
fn slskd_entitlements_plist_declares_four_dotnet_jit_keys() {
    let plist_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("entitlements.slskd.plist");
    let raw = std::fs::read_to_string(&plist_path).expect("read entitlements.slskd.plist");

    for key in [
        "com.apple.security.cs.allow-jit",
        "com.apple.security.cs.allow-unsigned-executable-memory",
        "com.apple.security.cs.allow-dyld-environment-variables",
        "com.apple.security.cs.disable-library-validation",
    ] {
        assert!(
            raw.contains(&format!("<key>{key}</key>")),
            "entitlements plist missing {key}"
        );
    }

    #[cfg(target_os = "macos")]
    {
        let output = std::process::Command::new("/usr/bin/plutil")
            .args(["-convert", "json", "-o", "-"])
            .arg(&plist_path)
            .output()
            .expect("run plutil -convert json");
        assert!(
            output.status.success(),
            "plutil failed on entitlements.slskd.plist: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let parsed: BTreeMap<String, bool> =
            serde_json::from_slice(&output.stdout).expect("parse entitlements JSON");
        let expected = BTreeMap::from([
            (
                "com.apple.security.cs.allow-dyld-environment-variables".to_string(),
                true,
            ),
            ("com.apple.security.cs.allow-jit".to_string(), true),
            (
                "com.apple.security.cs.allow-unsigned-executable-memory".to_string(),
                true,
            ),
            (
                "com.apple.security.cs.disable-library-validation".to_string(),
                true,
            ),
        ]);
        assert_eq!(parsed, expected);
    }
}

#[cfg(target_os = "macos")]
#[test]
fn prepare_slskd_script_refuses_corrupted_cached_archive_without_staging() {
    let manifest = SlskdManifest::pinned().expect("embedded slskd manifest should parse");
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let script = repo_root.join("scripts/prepare-slskd.sh");

    let target_dir = tempfile::tempdir().expect("create temp CARGO_TARGET_DIR");
    let helper_root = target_dir.path().join("slskd-helper");
    std::fs::create_dir_all(&helper_root).expect("create slskd-helper dir");
    std::fs::write(helper_root.join(&manifest.asset), b"abc")
        .expect("write corrupted cached archive");

    let output = std::process::Command::new(&script)
        .env("CARGO_TARGET_DIR", target_dir.path())
        .output()
        .expect("run scripts/prepare-slskd.sh");

    assert!(
        !output.status.success(),
        "corrupted cached archive must fail: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let combined = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        combined.contains(&manifest.sha256),
        "error output must name expected sha256 {}: {combined}",
        manifest.sha256
    );
    assert!(
        combined.contains(SHA256_ABC),
        "error output must name actual sha256 {SHA256_ABC}: {combined}"
    );
    assert!(
        !helper_root.join("staged").exists(),
        "staged directory must not be created on hash mismatch"
    );
    assert!(
        !helper_root.join("slskd").exists(),
        "dev slskd binary must not be created on hash mismatch"
    );
    assert!(
        !helper_root.join("LICENSE").exists(),
        "LICENSE must not be extracted on hash mismatch"
    );
    assert!(
        !helper_root.join("tauri-bundle.json").exists(),
        "tauri-bundle.json must not be written on hash mismatch"
    );
}
