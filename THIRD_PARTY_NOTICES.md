# Third-party notices

SoulSync is licensed under AGPL-3.0-only. See `LICENSE`. This file lists the third-party code whose license sets those terms, and the programs the app runs beside itself.

## Built into the app

| Component | Version | License | Where it lives |
|---|---|---|---|
| [libKeyFinder](https://github.com/mixxxdj/libkeyfinder) | 2.2.8 | GPL-3.0-or-later | `crates/soulsync-core/vendor/libkeyfinder-2.2.8.tar.gz`, compiled into the app for key detection |
| [FFTW](https://www.fftw.org/) | 3.3.10 | GPL-2.0-or-later | `crates/soulsync-core/vendor/fftw-3.3.10.tar.gz`, compiled into the app for libKeyFinder |
| [tempo-cnn](https://github.com/hendriks73/tempo-cnn) by Hendrik Schreiber, fcn model | 0.0.8 | AGPL-3.0 | `crates/soulsync-core/vendor/tempocnn-fcn.onnx`, compiled into the app for BPM detection, run by the Rust port in `crates/soulsync-core/src/analysis/tempo.rs` |

Each tarball carries its own license file. `crates/soulsync-core/vendor/README.md` has the checksums and the steps that produced the ONNX model. `docs/adr/0002-gpl-and-agpl-analysis-libraries-in-a-private-repo.md` and `docs/adr/0006-public-repo-under-agpl-3.0-only.md` explain the license choice.

## Programs the app runs as separate processes

| Program | Version | License | How the app gets it |
|---|---|---|---|
| [slskd](https://github.com/slskd/slskd) | 0.26.2 | AGPL-3.0, version 3 only | `scripts/prepare-slskd.sh` downloads the release named in `webapp/src-tauri/slskd-manifest.json` and checks its sha256. The build puts the binary in `SoulSync.app/Contents/Helpers/slskd` and its license in `SoulSync.app/Contents/Resources/slskd/LICENSE`. The app starts it as a child process and talks to it over HTTP on 127.0.0.1. |
| [yt-dlp](https://github.com/yt-dlp/yt-dlp) | latest release | Unlicense | The app downloads `yt-dlp_macos.zip` from yt-dlp's GitHub releases into `yt-dlp/` in its data folder, checks it against the release's `SHA2-256SUMS`, and runs it to list YouTube playlists. It is not part of the `.dmg`. |

## Other dependencies

The Rust crates in `Cargo.lock` and the npm packages in `webapp/package-lock.json` keep their own licenses, which each package's metadata states.
