#!/usr/bin/env bash
# Build and ad-hoc sign the Apple silicon SoulSync .dmg, then check it.
# Safe to rerun: each run removes the earlier .app and .dmg output and builds both again.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"
WEBAPP_DIR="$REPO_ROOT/webapp"
APP_NAME="SoulSync.app"
LICENSE_SYMLINK_TARGET="../../Resources/slskd/LICENSE"

usage() {
  cat <<'EOF'
Usage: scripts/build-dmg.sh [--help]

Builds the Apple silicon SoulSync.app and .dmg, ad-hoc signs them, and checks them.
Steps:
  1. Stage the pinned, pre-signed slskd helper with scripts/prepare-slskd.sh.
  2. Run npm ci in webapp when webapp/node_modules is missing.
  3. Run the Tauri release build for the app and dmg bundles with CI=true. CI=true stops
     Tauri's .dmg script from driving Finder with AppleScript, which needs an Automation
     permission. With CARGO_TARGET_DIR set, the build uses slskd-helper/tauri-bundle.json
     from step 1 as its --config overlay.
  4. Check codesign --verify --deep --strict on the app, hdiutil verify on the .dmg,
     the slskd LICENSE symlink in the app, and lipo -archs (exactly arm64) on the main
     executable and on Contents/Helpers/slskd/slskd.
  5. Print the .dmg path and then its sha256 on the last two lines.

Environment:
  CARGO_TARGET_DIR  Folder for downloads, build output and the result. A relative path
                    resolves against the current directory. Unset: <repo>/target.

Output:
  <target>/release/bundle/macos/SoulSync.app
  <target>/release/bundle/dmg/SoulSync_<version>_aarch64.dmg

The script writes only under <target>. It never installs the app, opens the .dmg, launches
the app, or writes to /Applications. It exits 0 on success and non-zero on any failure.
EOF
}

if [ "$#" -eq 1 ] && { [ "$1" = "-h" ] || [ "$1" = "--help" ]; }; then
  usage
  exit 0
elif [ "$#" -gt 0 ]; then
  echo "error: unexpected arguments: $*" >&2
  usage >&2
  exit 2
fi

if [ "$(uname -s)" != "Darwin" ] || [ "$(uname -m)" != "arm64" ]; then
  echo "error: scripts/build-dmg.sh builds for macOS on Apple silicon only (found $(uname -s)/$(uname -m))" >&2
  exit 1
fi

# Non-login shells on macOS often omit ~/.cargo/bin, and the Tauri build needs cargo.
if ! command -v cargo >/dev/null 2>&1 && [ -d "${HOME:-}/.cargo/bin" ]; then
  export PATH="${HOME}/.cargo/bin:${PATH}"
fi

for cmd in awk codesign hdiutil lipo mkdir npm readlink rm shasum; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "error: required command not found on PATH: $cmd" >&2
    exit 127
  fi
done

# Resolve CARGO_TARGET_DIR the way scripts/prepare-slskd.sh does, so both scripts agree.
if [ -n "${CARGO_TARGET_DIR:-}" ]; then
  case "$CARGO_TARGET_DIR" in
    /*) TARGET_DIR="$CARGO_TARGET_DIR" ;;
    *) TARGET_DIR="$PWD/$CARGO_TARGET_DIR" ;;
  esac
  mkdir -p "$TARGET_DIR"
  TARGET_DIR="$(cd "$TARGET_DIR" && pwd -P)"
  export CARGO_TARGET_DIR="$TARGET_DIR"
else
  TARGET_DIR="$REPO_ROOT/target"
fi

BUNDLE_DIR="$TARGET_DIR/release/bundle"
APP_PATH="$BUNDLE_DIR/macos/$APP_NAME"
DMG_DIR="$BUNDLE_DIR/dmg"
OVERLAY_JSON="$TARGET_DIR/slskd-helper/tauri-bundle.json"

fail() {
  echo "error: $*" >&2
  exit 1
}

echo "==> Staging the slskd helper"
"$SCRIPT_DIR/prepare-slskd.sh"

if [ ! -d "$WEBAPP_DIR/node_modules" ]; then
  echo "==> webapp/node_modules is missing; running npm ci in $WEBAPP_DIR"
  (cd "$WEBAPP_DIR" && npm ci)
fi

# Remove the last run's output first, so everything checked below comes from this build.
rm -rf "$APP_PATH"
rm -f "$DMG_DIR"/*.dmg

BUILD_ARGS=(run tauri -- build --bundles app,dmg)
if [ -n "${CARGO_TARGET_DIR:-}" ]; then
  [ -f "$OVERLAY_JSON" ] || fail "slskd Tauri config overlay not found at $OVERLAY_JSON"
  BUILD_ARGS+=(--config "$OVERLAY_JSON")
fi

echo "==> Building the app and the .dmg (release build, several minutes on a cold target folder)"
(cd "$WEBAPP_DIR" && CI=true npm "${BUILD_ARGS[@]}")

[ -d "$APP_PATH" ] || fail "the build left no $APP_NAME at $APP_PATH"
DMG_PATH=""
DMG_COUNT=0
for candidate in "$DMG_DIR"/*.dmg; do
  if [ -f "$candidate" ]; then
    DMG_PATH="$candidate"
    DMG_COUNT=$((DMG_COUNT + 1))
  fi
done
[ "$DMG_COUNT" -eq 1 ] || fail "expected exactly one .dmg in $DMG_DIR, found $DMG_COUNT"

echo "==> Checking the app and the .dmg"
codesign --verify --deep --strict "$APP_PATH" || fail "codesign --verify --deep --strict failed on $APP_PATH"
hdiutil verify "$DMG_PATH" || fail "hdiutil verify failed on $DMG_PATH"

HELPER_DIR="$APP_PATH/Contents/Helpers/slskd"
[ -L "$HELPER_DIR/LICENSE" ] && [ "$(readlink "$HELPER_DIR/LICENSE")" = "$LICENSE_SYMLINK_TARGET" ] ||
  fail "$HELPER_DIR/LICENSE is not the symlink to $LICENSE_SYMLINK_TARGET (ADR-0004)"
[ -f "$APP_PATH/Contents/Resources/slskd/LICENSE" ] ||
  fail "$APP_PATH/Contents/Resources/slskd/LICENSE is missing (ADR-0004)"

check_arm64() {
  local label="$1"
  local binary="$2"
  local archs=""
  archs="$(lipo -archs "$binary")" || fail "lipo -archs failed on the $label at $binary"
  [ "$archs" = "arm64" ] || fail "the $label is not arm64 only (lipo -archs: $archs) at $binary"
}
check_arm64 "main executable" "$APP_PATH/Contents/MacOS/soulsync"
check_arm64 "slskd helper" "$HELPER_DIR/slskd"

DMG_SHA256="$(shasum -a 256 "$DMG_PATH" | awk '{print $1}')"
[ -n "$DMG_SHA256" ] || fail "could not hash $DMG_PATH"

echo "==> Built and checked $APP_NAME"
printf '%s\n' "$DMG_PATH"
printf '%s\n' "$DMG_SHA256"
