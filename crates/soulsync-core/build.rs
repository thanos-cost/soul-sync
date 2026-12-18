//! Builds the native key analyzer: FFTW 3.3.10 as a static library and libKeyFinder 2.2.8
//! with the C shim in native/kf_shim.cpp. Both come from the tarballs in vendor/, so the
//! build needs no network. A tarball whose sha256 differs from native/vendored.rs stops
//! the build.

#[path = "native/vendored.rs"]
mod vendored;

use std::env;
use std::fs;
use std::path::{Path, PathBuf};

/// Every source file in libKeyFinder's src/ folder. Compiling them directly skips its
/// CMakeLists.txt, which looks for an installed FFTW.
const KEYFINDER_SOURCES: [&str; 15] = [
    "audiodata.cpp",
    "chromagram.cpp",
    "chromatransform.cpp",
    "chromatransformfactory.cpp",
    "constants.cpp",
    "fftadapter.cpp",
    "keyclassifier.cpp",
    "keyfinder.cpp",
    "lowpassfilter.cpp",
    "lowpassfilterfactory.cpp",
    "spectrumanalyser.cpp",
    "temporalwindowfactory.cpp",
    "toneprofiles.cpp",
    "windowfunctions.cpp",
    "workspace.cpp",
];

fn main() {
    build_key_analyzer();
}

fn build_key_analyzer() {
    println!("cargo:rerun-if-changed=vendor");
    println!("cargo:rerun-if-changed=native");

    let manifest_dir =
        PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let out_dir = PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR"));
    let sources = out_dir.join("vendor-src");
    for tarball in &vendored::TARBALLS {
        unpack(&manifest_dir.join("vendor"), tarball, &sources);
    }

    // libKeyFinder calls the double-precision fftw_* functions, so FFTW is built without
    // ENABLE_FLOAT.
    let fftw = cmake::Config::new(sources.join(vendored::FFTW.dir))
        .define("BUILD_SHARED_LIBS", "OFF")
        .define("BUILD_TESTS", "OFF")
        .define("ENABLE_THREADS", "OFF")
        .define("ENABLE_FLOAT", "OFF")
        .define("DISABLE_FORTRAN", "ON")
        .define("CMAKE_OSX_DEPLOYMENT_TARGET", "11.0")
        // FFTW 3.3.10 declares cmake_minimum_required 3.0, which CMake 4 refuses without this.
        // CMake 3 ignores it.
        .define("CMAKE_POLICY_VERSION_MINIMUM", "3.5")
        .profile("Release")
        .build();
    println!(
        "cargo:rustc-link-search=native={}",
        fftw.join("lib").display()
    );
    println!("cargo:rustc-link-lib=static=fftw3");

    // Level 3 even in debug builds: this C++ belongs to the app crate, so the
    // [profile.dev.package."*"] setting in Cargo.toml does not reach it.
    let keyfinder_src = sources.join(vendored::KEYFINDER.dir).join("src");
    let mut build = cc::Build::new();
    build
        .cpp(true)
        .std("c++11")
        .opt_level(3)
        .warnings(false)
        .include(&keyfinder_src)
        .include(fftw.join("include"));
    for file in KEYFINDER_SOURCES {
        build.file(keyfinder_src.join(file));
    }
    build.file(manifest_dir.join("native/kf_shim.cpp"));
    build.compile("keyfinder_shim");
}

/// Checks the tarball's sha256, then replaces `dest/<tarball.dir>` with a fresh unpack.
fn unpack(vendor: &Path, tarball: &vendored::Tarball, dest: &Path) {
    let path = vendor.join(tarball.file);
    let bytes = fs::read(&path).unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()));
    if let Err(message) = vendored::verify(tarball, &bytes) {
        panic!("{message}");
    }
    let target = dest.join(tarball.dir);
    if target.exists() {
        fs::remove_dir_all(&target)
            .unwrap_or_else(|e| panic!("cannot remove {}: {e}", target.display()));
    }
    tar::Archive::new(flate2::read::GzDecoder::new(bytes.as_slice()))
        .unpack(dest)
        .unwrap_or_else(|e| panic!("cannot unpack {}: {e}", path.display()));
}
