# Security Policy

## Supported versions

Security fixes are applied to the latest release on the `main` branch.

## Reporting a vulnerability

**Please do not report security vulnerabilities through public GitHub issues.**

Instead, report them privately using GitHub's Private Vulnerability Reporting:

- https://github.com/thanos-cost/soul-sync/security/advisories/new

Include as much detail as possible:
- Affected component (e.g. credential storage, local audio server, `slskd` supervisor, `yt-dlp` updater, file delivery, or frontend IPC)
- Steps to reproduce or a minimal proof of concept
- Potential impact

You can expect an acknowledgment within 72 hours and updates as the issue is investigated and resolved.

## Security architecture highlights

- **Credentials** (Soulseek login, Anthropic API key, Spotify OAuth tokens, Discogs token) are stored in `secrets.json` with `0600` permissions, never in SQLite databases or logs.
- **Local audio server** binds strictly to `127.0.0.1` on an ephemeral port, requires a per-launch random token, and serves audio by opaque track ID rather than file path.
- **Bundled and managed helpers**: `slskd` is verified against pinned SHA-256 digests in `webapp/src-tauri/slskd-manifest.json`; `yt-dlp` releases are verified against upstream `SHA2-256SUMS`.
- **Vendored native libraries**: `libKeyFinder` and `FFTW` tarballs are verified against pinned SHA-256 hashes at build time.
