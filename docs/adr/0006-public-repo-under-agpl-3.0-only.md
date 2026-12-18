# The repo is public under AGPL-3.0-only

On 2026-12-13 the owner decided to make the SoulSync repo public under AGPL-3.0-only and to keep libKeyFinder, FFTW and tempo-cnn. ADR-0002 made the repo private because those libraries put the built app under AGPL-3.0's terms. Publishing the whole app's source under AGPL-3.0-only meets those terms, so the app keeps the most accurate key and BPM detection that ADR-0002 chose.

## Considered options

- Keep the repo private. Nobody else could build or read the app.
- Remove libKeyFinder, FFTW and tempo-cnn, then publish under MIT. Key detection would fall from 60.5% to 56.3% exact keys on GiantSteps Key, and BPM accuracy from 89.9% to 71.9% on GiantSteps Tempo, the figures in ADR-0002.
- Publish under AGPL-3.0-or-later. tempo-cnn grants AGPL v3 only, so an "or later" license would grant more than tempo-cnn does.

## Consequences

- `LICENSE` holds the unmodified AGPL-3.0 text. Every crate inherits `license = "AGPL-3.0-only"` from `[workspace.package]` in the root `Cargo.toml`, and `webapp/package.json` sets the same value.
- The "-only" choice rests on tempo-cnn's upstream files at github.com/hendriks73/tempo-cnn, read again on 2026-12-13. `README.rst` says "GNU AFFERO GENERAL PUBLIC LICENSE v3", `setup.py` says "GNU Affero General Public License v3", the docstrings in `tempocnn/commands.py` say the same, and `LICENSE` is the AGPL-3.0 text with no file applying its "any later version" notice. If upstream adds a later-version grant, this choice may be revisited.
- Anyone who gives a modified app to other people, or runs it for them over a network, must offer them the source of that version under AGPL-3.0-only.
- `THIRD_PARTY_NOTICES.md` lists the third-party code that sets these terms, and slskd and yt-dlp, which the app runs as separate programs.
- ADR-0002 still records why the libraries were chosen. Its consequences now point here for the repo's visibility and license.
