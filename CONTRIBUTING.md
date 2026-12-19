# Contributing to SoulSync

Thanks for your interest in contributing to SoulSync.

## Prerequisites

SoulSync targets macOS 13 or later on Apple silicon (`arm64`). To develop locally you need:

- Xcode Command Line Tools (`xcode-select --install`)
- `cmake` (`brew install cmake`)
- Rust (`stable`, with `rustfmt` and `clippy`)
- Node.js 22.22.2 or later in the 22 line, 24.15 or later in the 24 line, or 26 or later, and `npm`

## Local development

1. Stage the pinned `slskd` helper binary:

   ```bash
   scripts/prepare-slskd.sh
   ```

2. Install frontend dependencies and launch the desktop app with live reload:

   ```bash
   cd webapp
   npm ci
   npm run tauri:dev
   ```

   To isolate dev state from your real SoulSync installation, set `SOULSYNC_DATA_DIR` to a scratch directory before launching.

3. Build and verify a release `.dmg` locally:

   ```bash
   scripts/build-dmg.sh
   ```

## Checks before opening a pull request

Run the full check suite from the repository root:

```bash
scripts/check.sh
```

This runs:
- `cargo test --workspace` (including repository architecture invariants)
- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- Vendored tarball integrity verification
- Frontend TypeScript typecheck (`npm run typecheck`) and Vitest suite

## Engineering standards

- Read [CODING_STANDARDS.md](CODING_STANDARDS.md) — its seven rules are enforced automatically by `webapp/src-tauri/tests/repo_invariants.rs`.
- Read [GLOSSARY.md](GLOSSARY.md) — SoulSync uses consistent domain names across code, tests, and ADRs.
- Architecture decisions are recorded in `docs/adr/`.

## License

By contributing to SoulSync, you agree that your contributions will be licensed under the **GNU Affero General Public License v3.0 only (`AGPL-3.0-only`)**. See [LICENSE](LICENSE).
