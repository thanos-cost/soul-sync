# GPL and AGPL analysis libraries in a private repo

The owner asked for the most accurate open-source key and BPM detection, even under the GPL. Key detection uses libKeyFinder 2.2.8, licensed GPL-3.0-or-later, built from vendored source with FFTW 3.3.10, licensed GPL-2.0-or-later. BPM detection uses a Rust port of tempo-cnn's fcn model, licensed AGPL-3.0, in `crates/soulsync-core/src/analysis/tempo.rs`. The port shipped on 2026-12-04 and replaced stratum-dsp 2.2.0, licensed MIT or Apache-2.0, after it passed its accuracy gate: 60 of 60 test tracks within 0.5 BPM of the Python reference, no track off by a factor of 2, and a median of 233.1 ms per track against 623.5 ms for stratum-dsp. Combined with the MIT-licensed repo, the app must meet AGPL-3.0's terms if it is ever distributed or offered to other people over a network, so the GitHub repo was made private.

## Considered options

- stratum-dsp alone. One Cargo line and a permissive license, but its own benchmark gives 56.3% exact keys on GiantSteps Key and 71.9% BPM accuracy on GiantSteps Tempo, against 60.5% for libKeyFinder and 89.9% for tempo-cnn.
- Essentia's key profiles, licensed AGPL-3.0. Accuracy is close to libKeyFinder on the corrected labels, but the build needs waf and Eigen, and its published accuracy uses settings that differ from its defaults.
- madmom's key CNN. It is about 7 points more accurate than libKeyFinder, but its trained weights are CC BY-NC-SA 4.0, a non-commercial license outside the owner's GPL and AGPL approval, and it is Python only. This option is open for the owner to decide.

## Consequences

- Making the repo public, or giving the built app to anyone, requires releasing the whole app's source under AGPL-3.0, or removing these libraries first. The tempo-cnn model is part of the built app, so removing the key libraries alone does not lift the requirement. On 2026-12-13 the owner made the repo public under AGPL-3.0-only and kept the libraries, as ADR-0006 records.
- The license to publish under is AGPL-3.0-only, not AGPL-3.0-or-later. tempo-cnn's `README.rst` licenses its source code and models under "the GNU AFFERO GENERAL PUBLIC LICENSE v3". Its `setup.py` classifier and the docstrings in `tempocnn/commands.py` both read "GNU Affero General Public License v3". Its `LICENSE` file is the unmodified AGPL-3.0 text. Its "any later version" wording sits in the standard how-to-apply notice, and no file of the repo applies that notice. An "or later" license would grant more than tempo-cnn does. These files were read on 2026-12-12 in the upstream repo github.com/hendriks73/tempo-cnn. They were read again on 2026-12-13 before the repo went public, with the same result. Change this line if upstream adds a later-version grant.
- stratum-dsp stays in `crates/soulsync-core/Cargo.toml` only as a dev dependency of `examples/tempo_gate.rs`, which reruns the gate. It does not ship in the app.
- One public fork made before this decision stays public. Do not push commits that contain these libraries to it.
- A clean build needs cmake and the Xcode command line tools. The built app links only system libraries, so nothing extra ships or installs.
