#!/usr/bin/env bash
# Download, hash-verify, pre-sign, and stage the pinned macOS arm64 slskd helper.
# Safe to rerun: skips work and reports up-to-date when all staged artifacts verify.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"
TAURI_DIR="$REPO_ROOT/webapp/src-tauri"
MANIFEST_PATH="$TAURI_DIR/slskd-manifest.json"
ENTITLEMENTS_PATH="$TAURI_DIR/entitlements.slskd.plist"
LICENSE_SYMLINK_TARGET="../../Resources/slskd/LICENSE"

usage() {
  cat <<'EOF'
Usage: scripts/prepare-slskd.sh [--help]

Downloads the pinned osx-arm64 slskd archive into ${CARGO_TARGET_DIR:-target}/slskd-helper/,
verifies its sha256 before extraction, signs slskd with webapp/src-tauri/entitlements.slskd.plist,
and stages:
  - <target>/slskd-helper/staged/             bundle.macOS.files -> Contents/Helpers/slskd
  - <target>/slskd-helper/LICENSE             bundle.macOS.files -> Contents/Resources/slskd/LICENSE
  - <target>/slskd-helper/slskd               pre-signed binary for tauri dev and debug runs
  - <target>/slskd-helper/tauri-bundle.json   Tauri --config overlay for custom CARGO_TARGET_DIR

Set CARGO_TARGET_DIR to keep downloads and build output outside the worktree.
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
  echo "error: scripts/prepare-slskd.sh supports macOS arm64 only (found $(uname -s)/$(uname -m))" >&2
  exit 1
fi

for cmd in awk chmod cmp codesign cp curl ls mkdir mktemp mv plutil readlink rm shasum tr unzip xattr; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "error: required command not found on PATH: $cmd" >&2
    exit 127
  fi
done

if [ ! -f "$MANIFEST_PATH" ]; then
  echo "error: slskd manifest not found at $MANIFEST_PATH" >&2
  exit 1
fi

if [ ! -f "$ENTITLEMENTS_PATH" ]; then
  echo "error: slskd entitlements plist not found at $ENTITLEMENTS_PATH" >&2
  exit 1
fi

read_manifest_field() {
  local key="$1"
  local value=""
  if ! value="$(/usr/bin/plutil -extract "$key" raw -o - "$MANIFEST_PATH" 2>/dev/null)"; then
    echo "error: failed to read '$key' from $MANIFEST_PATH" >&2
    exit 1
  fi
  if [ -z "$value" ]; then
    echo "error: manifest field '$key' in $MANIFEST_PATH is empty" >&2
    exit 1
  fi
  printf '%s\n' "$value"
}

validate_sha256_format() {
  local field="$1"
  local value="$2"
  if ! printf '%s\n' "$value" | grep -Eq '^[0-9a-f]{64}$'; then
    echo "error: manifest field '$field' is not a 64-character lowercase sha256: $value" >&2
    exit 1
  fi
}

SLSKD_VERSION="$(read_manifest_field version)"
SLSKD_ASSET="$(read_manifest_field asset)"
SLSKD_URL="$(read_manifest_field url)"
SLSKD_SHA256="$(read_manifest_field sha256)"
SLSKD_BINARY_SHA256="$(read_manifest_field binary_sha256)"
SLSKD_LICENSE_SHA256="$(read_manifest_field license_sha256)"
SLSKD_CODESIGN_IDENTIFIER="$(read_manifest_field codesign_identifier)"

validate_sha256_format sha256 "$SLSKD_SHA256"
validate_sha256_format binary_sha256 "$SLSKD_BINARY_SHA256"
validate_sha256_format license_sha256 "$SLSKD_LICENSE_SHA256"

# Preserve relative CARGO_TARGET_DIR against the caller's working directory.
if [ -n "${CARGO_TARGET_DIR:-}" ]; then
  case "$CARGO_TARGET_DIR" in
    /*) TARGET_DIR="$CARGO_TARGET_DIR" ;;
    *) TARGET_DIR="$PWD/$CARGO_TARGET_DIR" ;;
  esac
else
  TARGET_DIR="$REPO_ROOT/target"
fi

mkdir -p "$TARGET_DIR"
TARGET_DIR="$(cd "$TARGET_DIR" && pwd -P)"

HELPER_ROOT="$TARGET_DIR/slskd-helper"
ZIP_PATH="$HELPER_ROOT/$SLSKD_ASSET"
STAGED_DIR="$HELPER_ROOT/staged"
LICENSE_PATH="$HELPER_ROOT/LICENSE"
DEV_BIN="$HELPER_ROOT/slskd"
OVERRIDE_JSON="$HELPER_ROOT/tauri-bundle.json"
STAMP_PATH="$HELPER_ROOT/.staged-manifest"

TMP_DOWNLOAD=""
WORK_DIR=""

cleanup() {
  if [ -n "$TMP_DOWNLOAD" ] && [ -e "$TMP_DOWNLOAD" ]; then
    rm -f "$TMP_DOWNLOAD"
  fi
  if [ -n "$WORK_DIR" ] && [ -d "$WORK_DIR" ]; then
    rm -rf "$WORK_DIR"
  fi
}

on_signal() {
  local sig="$1"
  cleanup
  trap - "$sig" EXIT
  kill -s "$sig" "$$"
}

trap cleanup EXIT
trap 'on_signal INT' INT
trap 'on_signal TERM' TERM

sha256_file() {
  shasum -a 256 "$1" | awk '{print $1}'
}

json_escape() {
  local s="$1"
  case "$s" in
    *$'\n'*|*$'\r'*)
      echo "error: path contains a newline and cannot be encoded into tauri-bundle.json" >&2
      return 1
      ;;
  esac
  s="${s//\\/\\\\}"
  s="${s//\"/\\\"}"
  printf '%s' "$s"
}

render_override_json() {
  local escaped_staged
  local escaped_license
  escaped_staged="$(json_escape "$STAGED_DIR")"
  escaped_license="$(json_escape "$LICENSE_PATH")"
  cat <<EOF
{
  "bundle": {
    "macOS": {
      "files": {
        "Helpers/slskd": "${escaped_staged}",
        "Resources/slskd/LICENSE": "${escaped_license}"
      }
    }
  }
}
EOF
}

render_stamp() {
  local signed_sha="$1"
  cat <<EOF
version=${SLSKD_VERSION}
asset=${SLSKD_ASSET}
zip_sha256=${SLSKD_SHA256}
binary_sha256=${SLSKD_BINARY_SHA256}
license_sha256=${SLSKD_LICENSE_SHA256}
entitlements_sha256=${ENTITLEMENTS_SHA}
codesign_identifier=${SLSKD_CODESIGN_IDENTIFIER}
signed_binary_sha256=${signed_sha}
EOF
}

verify_signed_slskd() {
  local bin="$1"
  local info=""
  local actual_entitlements=""

  codesign --verify --strict "$bin" >/dev/null 2>&1 || return 1
  info="$(codesign -dv "$bin" 2>&1)" || return 1
  printf '%s\n' "$info" | grep -Fqx "Identifier=${SLSKD_CODESIGN_IDENTIFIER}" || return 1
  printf '%s\n' "$info" | grep -Eq '^CodeDirectory .*flags=0x[0-9a-fA-F]+\([^)]*runtime[^)]*\)' || return 1
  actual_entitlements="$(codesign -d --entitlements - --xml "$bin" 2>/dev/null | /usr/bin/plutil -p - 2>/dev/null)" || return 1
  [ "$actual_entitlements" = "$EXPECTED_ENTITLEMENTS" ] || return 1
}

is_staged_up_to_date() {
  local actual_license_sha=""
  local actual_entries=""
  local actual_signed_sha=""
  local expected_stamp=""

  [ -f "$STAMP_PATH" ] || return 1
  [ -f "$LICENSE_PATH" ] && [ ! -L "$LICENSE_PATH" ] || return 1
  actual_license_sha="$(sha256_file "$LICENSE_PATH")" || return 1
  [ "$actual_license_sha" = "$SLSKD_LICENSE_SHA256" ] || return 1

  [ -d "$STAGED_DIR" ] && [ ! -L "$STAGED_DIR" ] || return 1
  actual_entries="$(LC_ALL=C ls -A "$STAGED_DIR" | tr '\n' ' ')" || return 1
  [ "$actual_entries" = "LICENSE slskd " ] || return 1

  [ -f "$STAGED_DIR/slskd" ] && [ ! -L "$STAGED_DIR/slskd" ] && [ -x "$STAGED_DIR/slskd" ] || return 1
  [ -L "$STAGED_DIR/LICENSE" ] || return 1
  [ "$(readlink "$STAGED_DIR/LICENSE")" = "$LICENSE_SYMLINK_TARGET" ] || return 1

  [ -f "$DEV_BIN" ] && [ ! -L "$DEV_BIN" ] && [ -x "$DEV_BIN" ] || return 1
  cmp -s "$STAGED_DIR/slskd" "$DEV_BIN" || return 1
  codesign --verify --strict "$DEV_BIN" >/dev/null 2>&1 || return 1

  [ -f "$OVERRIDE_JSON" ] || return 1
  printf '%s\n' "$EXPECTED_OVERRIDE_JSON" | cmp -s - "$OVERRIDE_JSON" || return 1

  verify_signed_slskd "$STAGED_DIR/slskd" || return 1

  actual_signed_sha="$(sha256_file "$STAGED_DIR/slskd")" || return 1
  expected_stamp="$(render_stamp "$actual_signed_sha")"
  printf '%s\n' "$expected_stamp" | cmp -s - "$STAMP_PATH" || return 1
}

print_summary() {
  local status="$1"
  echo "slskd helper ${SLSKD_VERSION}: ${status}"
  echo "  archive:       ${ZIP_PATH}"
  echo "  staged bundle: ${STAGED_DIR}"
  echo "  license file:  ${LICENSE_PATH}"
  echo "  dev binary:    ${DEV_BIN}"
  echo "  tauri config:  ${OVERRIDE_JSON}"
}

mkdir -p "$HELPER_ROOT"

ARCHIVE_ACTION="cached"
if [ -e "$ZIP_PATH" ] || [ -L "$ZIP_PATH" ]; then
  if [ ! -f "$ZIP_PATH" ]; then
    echo "error: expected archive file at $ZIP_PATH, found non-regular entry" >&2
    exit 1
  fi
  ACTUAL_ZIP_SHA="$(sha256_file "$ZIP_PATH")"
  if [ "$ACTUAL_ZIP_SHA" != "$SLSKD_SHA256" ]; then
    echo "error: cached archive sha256 mismatch for $ZIP_PATH" >&2
    echo "  expected: $SLSKD_SHA256" >&2
    echo "  actual:   $ACTUAL_ZIP_SHA" >&2
    echo "Remove the corrupted archive and re-run scripts/prepare-slskd.sh." >&2
    exit 1
  fi
else
  echo "==> Downloading $SLSKD_URL"
  TMP_DOWNLOAD="$(mktemp "$HELPER_ROOT/.download.XXXXXX")"
  curl --fail --location --silent --show-error --retry 3 --output "$TMP_DOWNLOAD" "$SLSKD_URL"
  ACTUAL_ZIP_SHA="$(sha256_file "$TMP_DOWNLOAD")"
  if [ "$ACTUAL_ZIP_SHA" != "$SLSKD_SHA256" ]; then
    echo "error: downloaded archive sha256 mismatch for $SLSKD_URL" >&2
    echo "  expected: $SLSKD_SHA256" >&2
    echo "  actual:   $ACTUAL_ZIP_SHA" >&2
    exit 1
  fi
  chmod 0644 "$TMP_DOWNLOAD"
  mv "$TMP_DOWNLOAD" "$ZIP_PATH"
  TMP_DOWNLOAD=""
  ARCHIVE_ACTION="downloaded"
fi

ENTITLEMENTS_SHA="$(sha256_file "$ENTITLEMENTS_PATH")"
EXPECTED_ENTITLEMENTS="$(/usr/bin/plutil -p "$ENTITLEMENTS_PATH")"
EXPECTED_OVERRIDE_JSON="$(render_override_json)"

if is_staged_up_to_date; then
  print_summary "up-to-date (no changes needed)"
  exit 0
fi

WORK_DIR="$(mktemp -d "$HELPER_ROOT/.prepare.XXXXXX")"
mkdir -p "$WORK_DIR/staged"

echo "==> Extracting slskd and LICENSE from $ZIP_PATH"
unzip -o -q "$ZIP_PATH" slskd -d "$WORK_DIR/staged"
unzip -o -q "$ZIP_PATH" LICENSE -d "$WORK_DIR"

ACTUAL_BIN_SHA="$(sha256_file "$WORK_DIR/staged/slskd")"
if [ "$ACTUAL_BIN_SHA" != "$SLSKD_BINARY_SHA256" ]; then
  echo "error: extracted slskd binary sha256 mismatch" >&2
  echo "  expected: $SLSKD_BINARY_SHA256" >&2
  echo "  actual:   $ACTUAL_BIN_SHA" >&2
  exit 1
fi

ACTUAL_LICENSE_SHA="$(sha256_file "$WORK_DIR/LICENSE")"
if [ "$ACTUAL_LICENSE_SHA" != "$SLSKD_LICENSE_SHA256" ]; then
  echo "error: extracted LICENSE sha256 mismatch" >&2
  echo "  expected: $SLSKD_LICENSE_SHA256" >&2
  echo "  actual:   $ACTUAL_LICENSE_SHA" >&2
  exit 1
fi

chmod 0755 "$WORK_DIR/staged/slskd"
chmod 0644 "$WORK_DIR/LICENSE"
xattr -cr "$WORK_DIR/staged" "$WORK_DIR/LICENSE"

echo "==> Signing slskd with .NET entitlements and hardened runtime"
codesign --force --sign - \
  --identifier "$SLSKD_CODESIGN_IDENTIFIER" \
  --options runtime \
  --entitlements "$ENTITLEMENTS_PATH" \
  "$WORK_DIR/staged/slskd"

if ! verify_signed_slskd "$WORK_DIR/staged/slskd"; then
  echo "error: signed slskd failed signature or entitlements verification" >&2
  exit 1
fi

ln -s "$LICENSE_SYMLINK_TARGET" "$WORK_DIR/staged/LICENSE"

if ! cp -c -p "$WORK_DIR/staged/slskd" "$WORK_DIR/slskd" 2>/dev/null; then
  cp -p "$WORK_DIR/staged/slskd" "$WORK_DIR/slskd"
fi
cmp -s "$WORK_DIR/staged/slskd" "$WORK_DIR/slskd"

printf '%s\n' "$EXPECTED_OVERRIDE_JSON" > "$WORK_DIR/tauri-bundle.json"
/usr/bin/plutil -convert json -o /dev/null "$WORK_DIR/tauri-bundle.json"

SIGNED_BIN_SHA="$(sha256_file "$WORK_DIR/staged/slskd")"
render_stamp "$SIGNED_BIN_SHA" > "$WORK_DIR/.staged-manifest"

rm -f "$STAMP_PATH"
mv -f "$WORK_DIR/LICENSE" "$LICENSE_PATH"
mv -f "$WORK_DIR/slskd" "$DEV_BIN"
mv -f "$WORK_DIR/tauri-bundle.json" "$OVERRIDE_JSON"
if [ -e "$STAGED_DIR" ] || [ -L "$STAGED_DIR" ]; then
  mv "$STAGED_DIR" "$WORK_DIR/old-staged"
fi
mv "$WORK_DIR/staged" "$STAGED_DIR"
mv -f "$WORK_DIR/.staged-manifest" "$STAMP_PATH"

print_summary "staged (archive ${ARCHIVE_ACTION}, signed ${SLSKD_CODESIGN_IDENTIFIER})"
