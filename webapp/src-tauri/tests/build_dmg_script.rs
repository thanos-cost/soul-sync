//! Behavior of `scripts/build-dmg.sh` and of the `bundle` section it builds from.
//!
//! The script runs from a fake repo: a copy of `build-dmg.sh` next to a stub `prepare-slskd.sh`,
//! with stub `uname`, `npm`, `codesign`, `hdiutil` and `lipo` first on `PATH`. The stubs log every
//! call and fake the Tauri build's output, so no test downloads, builds, signs or mounts anything.
//! Nothing here touches `/Applications` or the owner's app folder.

use serde::Deserialize;
use std::path::Path;

#[derive(Debug, Deserialize)]
struct TauriConfigSubset {
    bundle: TauriBundleSubset,
}

#[derive(Debug, Deserialize)]
struct TauriBundleSubset {
    targets: Vec<String>,
    #[serde(rename = "macOS")]
    macos: TauriMacOsBundle,
}

#[derive(Debug, Deserialize)]
struct TauriMacOsBundle {
    #[serde(rename = "signingIdentity")]
    signing_identity: Option<String>,
}

#[test]
fn tauri_conf_builds_the_app_and_dmg_bundles_ad_hoc_signed() {
    let conf_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tauri.conf.json");
    let raw = std::fs::read_to_string(&conf_path).expect("read tauri.conf.json");
    let conf: TauriConfigSubset = serde_json::from_str(&raw).expect("parse tauri.conf.json");

    assert_eq!(conf.bundle.targets, ["app", "dmg"]);
    assert_eq!(conf.bundle.macos.signing_identity.as_deref(), Some("-"));
}

#[cfg(target_os = "macos")]
mod script {
    use sha2::{Digest, Sha256};
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::process::{Command, Output};

    const FAKE_DMG_BYTES: &[u8] = b"fake dmg bytes\n";
    const DMG_NAME: &str = "SoulSync_2.0.0_aarch64.dmg";

    const STUB_UNAME: &str = r#"#!/bin/bash
case "$1" in
  -s) echo "${STUB_UNAME_S:-Darwin}" ;;
  -m) echo "${STUB_UNAME_M:-arm64}" ;;
  *) echo "${STUB_UNAME_S:-Darwin}" ;;
esac
"#;

    const STUB_PREPARE: &str = r#"#!/bin/bash
echo "prepare-slskd|$*|target=${CARGO_TARGET_DIR:-unset}" >> "$STUB_LOG"
[ "${STUB_PREPARE_RC:-0}" = 0 ] || { echo "stub prepare-slskd failed" >&2; exit "$STUB_PREPARE_RC"; }
if [ -n "${CARGO_TARGET_DIR:-}" ]; then
  mkdir -p "$CARGO_TARGET_DIR/slskd-helper"
  echo '{}' > "$CARGO_TARGET_DIR/slskd-helper/tauri-bundle.json"
fi
"#;

    // `npm ci` creates node_modules. `npm run tauri -- build ...` fakes the Tauri output unless
    // STUB_BUILD says otherwise.
    const STUB_NPM: &str = r#"#!/bin/bash
echo "npm|$*|CI=${CI:-unset}|cwd=$(pwd -P)" >> "$STUB_LOG"
case "$1" in
  ci) mkdir -p node_modules; exit 0 ;;
  run) ;;
  *) exit 0 ;;
esac
case "${STUB_BUILD:-ok}" in
  fail) echo "stub tauri build failed" >&2; exit 1 ;;
  none) exit 0 ;;
esac
B="${CARGO_TARGET_DIR:-$(pwd -P)/../target}/release/bundle"
A="$B/macos/SoulSync.app/Contents"
mkdir -p "$A/MacOS" "$A/Helpers/slskd" "$A/Resources/slskd" "$B/dmg"
echo exe > "$A/MacOS/soulsync"
echo helper > "$A/Helpers/slskd/slskd"
echo license > "$A/Resources/slskd/LICENSE"
if [ "${STUB_LICENSE:-link}" = link ]; then
  ln -s ../../Resources/slskd/LICENSE "$A/Helpers/slskd/LICENSE"
fi
printf 'fake dmg bytes\n' > "$B/dmg/SoulSync_2.0.0_aarch64.dmg"
"#;

    const STUB_CODESIGN: &str = r#"#!/bin/bash
echo "codesign|$*" >> "$STUB_LOG"
exit "${STUB_CODESIGN_RC:-0}"
"#;

    const STUB_HDIUTIL: &str = r#"#!/bin/bash
echo "hdiutil|$*" >> "$STUB_LOG"
exit "${STUB_HDIUTIL_RC:-0}"
"#;

    const STUB_LIPO: &str = r#"#!/bin/bash
echo "lipo|$*" >> "$STUB_LOG"
case "$2" in
  */Helpers/slskd/slskd) echo "${STUB_LIPO_SLSKD:-arm64}" ;;
  *) echo "${STUB_LIPO_MAIN:-arm64}" ;;
esac
"#;

    struct Fixture {
        _dir: tempfile::TempDir,
        root: PathBuf,
        repo: PathBuf,
        target: PathBuf,
        log: PathBuf,
        stubs: PathBuf,
    }

    fn write_executable(path: &Path, body: &str) {
        fs::write(path, body).expect("write stub");
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).expect("chmod stub");
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().expect("create fixture dir");
            let root = fs::canonicalize(dir.path()).expect("canonicalize fixture dir");
            let repo = root.join("repo");
            let stubs = root.join("stubs");
            fs::create_dir_all(repo.join("scripts")).expect("create scripts dir");
            fs::create_dir_all(repo.join("webapp")).expect("create webapp dir");
            fs::create_dir_all(&stubs).expect("create stubs dir");

            let real = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/build-dmg.sh");
            let copy = repo.join("scripts/build-dmg.sh");
            fs::copy(&real, &copy).expect("copy scripts/build-dmg.sh into the fake repo");
            write_executable(&repo.join("scripts/prepare-slskd.sh"), STUB_PREPARE);

            write_executable(&stubs.join("uname"), STUB_UNAME);
            write_executable(&stubs.join("npm"), STUB_NPM);
            write_executable(&stubs.join("codesign"), STUB_CODESIGN);
            write_executable(&stubs.join("hdiutil"), STUB_HDIUTIL);
            write_executable(&stubs.join("lipo"), STUB_LIPO);

            Fixture {
                target: root.join("cargo-target"),
                log: root.join("calls.log"),
                _dir: dir,
                root,
                repo,
                stubs,
            }
        }

        fn command(&self) -> Command {
            let mut cmd = Command::new("/bin/bash");
            cmd.arg(self.repo.join("scripts/build-dmg.sh"))
                .current_dir(&self.repo)
                .env_clear()
                .env("PATH", format!("{}:/usr/bin:/bin", self.stubs.display()))
                .env("HOME", &self.root)
                .env("STUB_LOG", &self.log)
                .env("CARGO_TARGET_DIR", &self.target);
            cmd
        }

        fn run(&self) -> Output {
            self.command().output().expect("run build-dmg.sh")
        }

        fn calls(&self) -> Vec<String> {
            fs::read_to_string(&self.log)
                .unwrap_or_default()
                .lines()
                .map(str::to_owned)
                .collect()
        }

        fn names(&self) -> Vec<String> {
            self.calls()
                .iter()
                .map(|line| line.split('|').next().unwrap_or_default().to_owned())
                .collect()
        }

        fn bundle_dir(&self) -> PathBuf {
            self.target.join("release/bundle")
        }

        fn dmg_path(&self) -> PathBuf {
            self.bundle_dir().join("dmg").join(DMG_NAME)
        }

        fn make_node_modules(&self) {
            fs::create_dir_all(self.repo.join("webapp/node_modules")).expect("node_modules");
        }
    }

    fn text(bytes: &[u8]) -> String {
        String::from_utf8_lossy(bytes).into_owned()
    }

    fn both(output: &Output) -> String {
        format!("{}\n{}", text(&output.stdout), text(&output.stderr))
    }

    fn last_lines(output: &Output, n: usize) -> Vec<String> {
        let out = text(&output.stdout);
        let lines: Vec<&str> = out.lines().collect();
        lines[lines.len().saturating_sub(n)..]
            .iter()
            .map(|l| (*l).to_owned())
            .collect()
    }

    fn sha256_hex(bytes: &[u8]) -> String {
        hex::encode(Sha256::digest(bytes))
    }

    #[test]
    fn help_prints_usage_environment_and_output_location_and_runs_nothing() {
        let fx = Fixture::new();
        let output = fx.command().arg("--help").output().expect("run --help");

        assert!(output.status.success(), "{}", both(&output));
        let out = text(&output.stdout);
        assert!(out.contains("Usage:"), "{out}");
        assert!(out.contains("CARGO_TARGET_DIR"), "{out}");
        assert!(out.contains("release/bundle/dmg"), "{out}");
        assert!(fx.calls().is_empty(), "help must run no command");
        assert!(!fx.target.exists(), "help must create nothing");
    }

    #[test]
    fn an_unexpected_argument_exits_2_with_usage_and_runs_nothing() {
        let fx = Fixture::new();
        let output = fx.command().arg("--install").output().expect("run script");

        assert_eq!(output.status.code(), Some(2), "{}", both(&output));
        assert!(text(&output.stderr).contains("Usage:"), "{}", both(&output));
        assert!(fx.calls().is_empty());
    }

    #[test]
    fn it_refuses_a_mac_that_is_not_apple_silicon_before_running_anything() {
        let fx = Fixture::new();
        let output = fx
            .command()
            .env("STUB_UNAME_M", "x86_64")
            .output()
            .expect("run script");

        assert_eq!(output.status.code(), Some(1), "{}", both(&output));
        let msg = text(&output.stderr);
        assert!(
            msg.contains("Apple silicon") && msg.contains("x86_64"),
            "message must name the requirement and the machine found: {msg}"
        );
        assert!(fx.calls().is_empty(), "nothing may run: {:?}", fx.calls());
        assert!(!fx.target.exists(), "nothing may be written");
    }

    #[test]
    fn it_refuses_an_operating_system_that_is_not_macos_before_running_anything() {
        let fx = Fixture::new();
        let output = fx
            .command()
            .env("STUB_UNAME_S", "Linux")
            .output()
            .expect("run script");

        assert_eq!(output.status.code(), Some(1), "{}", both(&output));
        assert!(text(&output.stderr).contains("Linux"), "{}", both(&output));
        assert!(fx.calls().is_empty(), "nothing may run: {:?}", fx.calls());
    }

    #[test]
    fn it_stages_slskd_installs_packages_builds_with_ci_set_and_verifies_in_order() {
        let fx = Fixture::new();
        let output = fx.run();

        assert!(output.status.success(), "{}", both(&output));
        let calls = fx.calls();
        let overlay = fx.target.join("slskd-helper/tauri-bundle.json");
        let app = fx.bundle_dir().join("macos/SoulSync.app");
        assert_eq!(
            fx.names(),
            [
                "prepare-slskd",
                "npm",
                "npm",
                "codesign",
                "hdiutil",
                "lipo",
                "lipo"
            ],
            "{calls:?}"
        );
        assert!(
            calls[0].ends_with(&format!("target={}", fx.target.display())),
            "prepare-slskd must see the same CARGO_TARGET_DIR: {}",
            calls[0]
        );
        assert!(
            calls[1].starts_with("npm|ci|") && calls[1].ends_with("webapp"),
            "npm ci runs in webapp: {}",
            calls[1]
        );
        assert!(
            calls[2].starts_with(&format!(
                "npm|run tauri -- build --bundles app,dmg --config {}|CI=true|",
                overlay.display()
            )),
            "the build runs with CI=true and the slskd overlay: {}",
            calls[2]
        );
        assert_eq!(
            calls[3],
            format!("codesign|--verify --deep --strict {}", app.display())
        );
        assert_eq!(
            calls[4],
            format!("hdiutil|verify {}", fx.dmg_path().display())
        );
        assert_eq!(
            calls[5],
            format!(
                "lipo|-archs {}",
                app.join("Contents/MacOS/soulsync").display()
            )
        );
        assert_eq!(
            calls[6],
            format!(
                "lipo|-archs {}",
                app.join("Contents/Helpers/slskd/slskd").display()
            )
        );
    }

    #[test]
    fn the_last_two_lines_are_the_dmg_path_and_its_sha256() {
        let fx = Fixture::new();
        let output = fx.run();

        assert!(output.status.success(), "{}", both(&output));
        assert_eq!(
            last_lines(&output, 2),
            [
                fx.dmg_path().display().to_string(),
                sha256_hex(FAKE_DMG_BYTES)
            ]
        );
    }

    #[test]
    fn it_skips_npm_ci_when_node_modules_exists() {
        let fx = Fixture::new();
        fx.make_node_modules();
        let output = fx.run();

        assert!(output.status.success(), "{}", both(&output));
        let calls = fx.calls();
        assert!(
            calls.iter().all(|c| !c.starts_with("npm|ci|")),
            "no npm ci expected: {calls:?}"
        );
        assert!(calls.iter().any(|c| c.starts_with("npm|run tauri")));
    }

    #[test]
    fn without_cargo_target_dir_it_passes_no_overlay_and_builds_under_the_workspace_target() {
        let fx = Fixture::new();
        let output = fx
            .command()
            .env_remove("CARGO_TARGET_DIR")
            .output()
            .expect("run");

        assert!(output.status.success(), "{}", both(&output));
        let calls = fx.calls();
        assert!(calls[0].ends_with("target=unset"), "{}", calls[0]);
        let build = calls
            .iter()
            .find(|c| c.starts_with("npm|run tauri"))
            .expect("a build call");
        assert!(!build.contains("--config"), "no overlay expected: {build}");
        let dmg = fx.repo.join("target/release/bundle/dmg").join(DMG_NAME);
        assert_eq!(last_lines(&output, 2)[0], dmg.display().to_string());
    }

    #[test]
    fn a_relative_cargo_target_dir_resolves_against_the_callers_directory() {
        let fx = Fixture::new();
        let output = fx
            .command()
            .env("CARGO_TARGET_DIR", "rel-target")
            .output()
            .expect("run");

        assert!(output.status.success(), "{}", both(&output));
        let dmg = fx.repo.join("rel-target/release/bundle/dmg").join(DMG_NAME);
        assert_eq!(last_lines(&output, 2)[0], dmg.display().to_string());
    }

    #[test]
    fn a_second_run_with_nothing_changed_succeeds_with_the_same_result() {
        let fx = Fixture::new();
        let first = fx.run();
        let second = fx.run();

        assert!(first.status.success(), "{}", both(&first));
        assert!(second.status.success(), "{}", both(&second));
        assert_eq!(last_lines(&first, 2), last_lines(&second, 2));
        let npm_ci = fx
            .calls()
            .iter()
            .filter(|c| c.starts_with("npm|ci|"))
            .count();
        assert_eq!(npm_ci, 1, "node_modules exists after the first run");
    }

    #[test]
    fn it_never_verifies_or_reports_output_left_by_an_earlier_run() {
        let fx = Fixture::new();
        let stale_dmg = fx.bundle_dir().join("dmg/SoulSync_1.0.0_aarch64.dmg");
        let stale_app = fx.bundle_dir().join("macos/SoulSync.app/Contents/MacOS");
        fs::create_dir_all(stale_dmg.parent().expect("dmg dir")).expect("stale dmg dir");
        fs::create_dir_all(&stale_app).expect("stale app dir");
        fs::write(&stale_dmg, b"stale").expect("stale dmg");

        let output = fx
            .command()
            .env("STUB_BUILD", "none")
            .output()
            .expect("run");

        assert_ne!(output.status.code(), Some(0), "{}", both(&output));
        assert!(
            fx.names()
                .iter()
                .all(|n| !matches!(n.as_str(), "codesign" | "hdiutil" | "lipo")),
            "stale output must not be verified: {:?}",
            fx.calls()
        );
        assert!(
            !stale_dmg.exists(),
            "stale dmg must be removed before the build"
        );
        assert!(
            !text(&output.stdout).contains(&sha256_hex(b"stale")),
            "stale dmg must not be reported"
        );
    }

    #[test]
    fn a_rebuild_starts_from_an_empty_app_bundle() {
        let fx = Fixture::new();
        let leftover = fx
            .bundle_dir()
            .join("macos/SoulSync.app/Contents/Resources/leftover");
        fs::create_dir_all(leftover.parent().expect("resources dir")).expect("stale app dir");
        fs::write(&leftover, b"from an earlier build").expect("leftover file");

        let output = fx.run();

        assert!(output.status.success(), "{}", both(&output));
        assert!(
            !leftover.exists(),
            "a file of an earlier build must not ship in this app"
        );
    }

    fn assert_fails_without_reporting_a_dmg(output: &Output) {
        assert!(!output.status.success(), "{}", both(output));
        assert!(
            !text(&output.stdout).contains(&sha256_hex(FAKE_DMG_BYTES)),
            "a failed run must not print the sha256: {}",
            both(output)
        );
    }

    #[test]
    fn a_failed_slskd_staging_stops_before_any_build() {
        let fx = Fixture::new();
        let output = fx
            .command()
            .env("STUB_PREPARE_RC", "7")
            .output()
            .expect("run");

        assert_fails_without_reporting_a_dmg(&output);
        assert_eq!(fx.names(), ["prepare-slskd"]);
    }

    #[test]
    fn a_failed_tauri_build_stops_before_any_verification() {
        let fx = Fixture::new();
        let output = fx
            .command()
            .env("STUB_BUILD", "fail")
            .output()
            .expect("run");

        assert_fails_without_reporting_a_dmg(&output);
        assert!(
            fx.names().iter().all(|n| n != "codesign"),
            "{:?}",
            fx.calls()
        );
    }

    #[test]
    fn a_failed_codesign_verification_fails_the_run() {
        let fx = Fixture::new();
        let output = fx
            .command()
            .env("STUB_CODESIGN_RC", "1")
            .output()
            .expect("run");

        assert_fails_without_reporting_a_dmg(&output);
        assert!(
            text(&output.stderr).contains("codesign"),
            "{}",
            both(&output)
        );
    }

    #[test]
    fn a_failed_disk_image_verification_fails_the_run() {
        let fx = Fixture::new();
        let output = fx
            .command()
            .env("STUB_HDIUTIL_RC", "1")
            .output()
            .expect("run");

        assert_fails_without_reporting_a_dmg(&output);
        assert!(
            text(&output.stderr).contains("hdiutil"),
            "{}",
            both(&output)
        );
    }

    #[test]
    fn a_main_executable_that_is_not_arm64_fails_the_run() {
        let fx = Fixture::new();
        let output = fx
            .command()
            .env("STUB_LIPO_MAIN", "x86_64")
            .output()
            .expect("run");

        assert_fails_without_reporting_a_dmg(&output);
        assert!(text(&output.stderr).contains("x86_64"), "{}", both(&output));
    }

    #[test]
    fn a_slskd_helper_that_is_not_exactly_arm64_fails_the_run() {
        for archs in ["x86_64", "x86_64 arm64"] {
            let fx = Fixture::new();
            let output = fx
                .command()
                .env("STUB_LIPO_SLSKD", archs)
                .output()
                .expect("run");

            assert_fails_without_reporting_a_dmg(&output);
            assert!(text(&output.stderr).contains("slskd"), "{}", both(&output));
        }
    }

    #[test]
    fn a_bundle_without_the_license_symlink_fails_the_run() {
        let fx = Fixture::new();
        let output = fx
            .command()
            .env("STUB_LICENSE", "missing")
            .output()
            .expect("run");

        assert_fails_without_reporting_a_dmg(&output);
        assert!(
            text(&output.stderr).contains("LICENSE"),
            "{}",
            both(&output)
        );
    }

    #[test]
    fn a_missing_tool_is_reported_by_name_before_anything_runs() {
        let fx = Fixture::new();
        fs::remove_file(fx.stubs.join("hdiutil")).expect("remove hdiutil stub");
        // /usr/bin has the real hdiutil, so hide it: only the stubs and a few real tools remain.
        let tools = fx.root.join("tools");
        fs::create_dir_all(&tools).expect("tools dir");
        for tool in [
            "awk", "shasum", "rm", "mkdir", "ls", "cat", "dirname", "readlink", "tr", "bash", "env",
        ] {
            let from = ["/usr/bin", "/bin"]
                .iter()
                .map(|d| Path::new(d).join(tool))
                .find(|p| p.exists())
                .expect("system tool");
            std::os::unix::fs::symlink(from, tools.join(tool)).expect("link tool");
        }
        let output = fx
            .command()
            .env(
                "PATH",
                format!("{}:{}", fx.stubs.display(), tools.display()),
            )
            .output()
            .expect("run");

        assert_eq!(output.status.code(), Some(127), "{}", both(&output));
        assert!(
            text(&output.stderr).contains("hdiutil"),
            "{}",
            both(&output)
        );
        assert!(fx.calls().is_empty(), "{:?}", fx.calls());
    }
}
