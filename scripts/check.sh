#!/usr/bin/env bash
# Run all repository test and lint suites sequentially and print one summary line per suite.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"
WEBAPP_DIR="$REPO_ROOT/webapp"

# Package that owns tests/vendored_tarballs.rs.
VENDORED_TARBALLS_PACKAGE="soulsync-core"

# Preserve relative CARGO_TARGET_DIR against the caller's working directory.
if [ -n "${CARGO_TARGET_DIR:-}" ]; then
  case "$CARGO_TARGET_DIR" in
    /*) ;;
    *) CARGO_TARGET_DIR="$PWD/$CARGO_TARGET_DIR" ;;
  esac
  export CARGO_TARGET_DIR
fi

# Non-login shells on macOS often omit ~/.cargo/bin from PATH.
if ! command -v cargo >/dev/null 2>&1; then
  if [ -d "${HOME:-}/.cargo/bin" ]; then
    export PATH="${HOME}/.cargo/bin:${PATH}"
  fi
fi

SUMMARY_LINES=()
FAILED_COUNT=0
WEBAPP_DEPS_STATE="unchecked"
TMP_BASE="${TMPDIR:-/tmp}"
TMP_DIR="$(mktemp -d "${TMP_BASE%/}/soulsync-check.XXXXXX")"
ACTIVE_TEE_PID=""

cleanup() {
  if [ -n "$ACTIVE_TEE_PID" ]; then
    kill "$ACTIVE_TEE_PID" 2>/dev/null || true
    wait "$ACTIVE_TEE_PID" 2>/dev/null || true
    ACTIVE_TEE_PID=""
  fi
  if [ -n "$TMP_DIR" ] && [ -d "$TMP_DIR" ]; then
    rm -rf "$TMP_DIR"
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

require_cargo() {
  if ! command -v cargo >/dev/null 2>&1; then
    echo "error: cargo not found on PATH or in ${HOME:-~}/.cargo/bin" >&2
    return 127
  fi
}

require_node() {
  if ! command -v node >/dev/null 2>&1; then
    echo "error: node not found on PATH" >&2
    return 127
  fi
}

ensure_webapp_node_modules() {
  if [ "$WEBAPP_DEPS_STATE" = "ready" ]; then
    return 0
  fi
  if [ "$WEBAPP_DEPS_STATE" = "failed" ]; then
    echo "error: skipping frontend suite because npm ci failed in $WEBAPP_DIR" >&2
    return 1
  fi
  if [ -d "$WEBAPP_DIR/node_modules" ]; then
    WEBAPP_DEPS_STATE="ready"
    return 0
  fi
  if ! command -v npm >/dev/null 2>&1; then
    echo "error: npm not found on PATH" >&2
    WEBAPP_DEPS_STATE="failed"
    return 127
  fi
  echo "==> webapp/node_modules is missing; running npm ci in $WEBAPP_DIR"
  if (cd "$WEBAPP_DIR" && npm ci); then
    WEBAPP_DEPS_STATE="ready"
    return 0
  else
    local rc=$?
    echo "error: npm ci failed in $WEBAPP_DIR (exit $rc)" >&2
    WEBAPP_DEPS_STATE="failed"
    return "$rc"
  fi
}

suite_cargo_test() {
  require_cargo || return $?
  (cd "$REPO_ROOT" && env -u SOULSYNC_VERIFY_ROOT_LIMIT cargo test --workspace)
}

suite_cargo_fmt() {
  require_cargo || return $?
  (cd "$REPO_ROOT" && cargo fmt --all -- --check)
}

suite_cargo_clippy() {
  require_cargo || return $?
  (cd "$REPO_ROOT" && cargo clippy --workspace --all-targets -- -D warnings)
}

suite_vendored_tarballs() {
  require_cargo || return $?
  (cd "$REPO_ROOT" && cargo test -p "$VENDORED_TARBALLS_PACKAGE" --test vendored_tarballs)
}

suite_frontend_typecheck() {
  ensure_webapp_node_modules || return $?
  (cd "$WEBAPP_DIR" && npm run typecheck)
}

suite_frontend_vitest() {
  ensure_webapp_node_modules || return $?
  (cd "$WEBAPP_DIR" && npx vitest run)
}

parse_test_count() {
  local kind="$1"
  local output_file="$2"

  LC_ALL=C tr '\r' '\n' < "$output_file" | LC_ALL=C awk -v kind="$kind" '
    function strip_ansi(s) {
      gsub(/\033\[[0-9:;<=>?]*[ -\/]*[@-~]/, "", s)
      gsub(/\033\][^\007\033]*(\007|\033\\)/, "", s)
      gsub(/\033[()#][0-9A-Za-z]/, "", s)
      gsub(/\033[@-Z\\-_]/, "", s)
      return s
    }

    BEGIN {
      total = 0
      matched = 0
      failed = 0
      no_files = 0
    }

    {
      line = strip_ansi($0)

      if (kind == "cargo") {
        if (line ~ /^test result: FAILED\./) {
          failed = 1
        } else if (line ~ /^test result: ok\. [0-9]+ passed; 0 failed; [0-9]+ ignored; [0-9]+ measured; [0-9]+ filtered out/) {
          split(line, fields, /[ \t]+/)
          total += fields[4] + 0
          matched = 1
        }
      } else if (kind == "vitest") {
        if (line ~ /^[ \t]*Tests[ \t]+no tests[ \t]*$/) {
          matched = 1
          failed = 0
          total = 0
        } else if (line ~ /^[ \t]*Tests[ \t]+[0-9]+ [a-z]+( \| [0-9]+ [a-z]+)* \([0-9]+\)[ \t]*$/) {
          matched = 1
          failed = (line ~ /[ \t][0-9]+ failed[ \t]/) ? 1 : 0
          if (match(line, /[ \t][0-9]+ passed[ \t]/)) {
            tok = substr(line, RSTART, RLENGTH)
            gsub(/[^0-9]/, "", tok)
            total = tok + 0
          } else {
            total = 0
          }
        } else if (line ~ /^No test files found/) {
          no_files = 1
        }
      } else if (kind == "node_tap") {
        if (line ~ /^# pass [0-9]+[ \t]*$/) {
          split(line, fields, /[ \t]+/)
          total = fields[3] + 0
          matched = 1
        } else if (line ~ /^# (fail|cancelled) [0-9]+[ \t]*$/) {
          split(line, fields, /[ \t]+/)
          if (fields[3] + 0 > 0) {
            failed = 1
          }
        }
      }
    }

    END {
      if (kind == "vitest" && !matched && no_files) {
        print 0
        exit 0
      }
      if (failed || !matched) {
        exit 1
      }
      print total
    }
  '
}

run_suite() {
  local name="$1"
  local fn="$2"
  local parser="${3:-}"
  local start_secs="$SECONDS"
  local rc=0
  local output_file=""

  printf '\n==> %s\n' "$name"
  if [ -n "$parser" ]; then
    output_file="$TMP_DIR/suite.out"
    local fifo="$TMP_DIR/suite.fifo"
    : > "$output_file"
    rm -f "$fifo"
    mkfifo "$fifo"
    tee "$output_file" < "$fifo" &
    ACTIVE_TEE_PID=$!
    "$fn" > "$fifo" 2>&1 || rc=$?
    wait "$ACTIVE_TEE_PID" || true
    ACTIVE_TEE_PID=""
    rm -f "$fifo"
  else
    "$fn" || rc=$?
  fi

  local elapsed=$((SECONDS - start_secs))
  if [ "$rc" -ne 0 ]; then
    FAILED_COUNT=$((FAILED_COUNT + 1))
    SUMMARY_LINES+=("$(printf 'FAIL  %-20s (exit %d, %ds)' "$name" "$rc" "$elapsed")")
    return 0
  fi

  if [ -z "$parser" ]; then
    SUMMARY_LINES+=("$(printf 'PASS  %-20s (%ds)' "$name" "$elapsed")")
    return 0
  fi

  local count=""
  local parse_rc=0
  count="$(parse_test_count "$parser" "$output_file")" || parse_rc=$?
  case "$count" in
    ''|*[!0-9]*) parse_rc=1 ;;
  esac

  if [ "$parse_rc" -ne 0 ]; then
    echo "error: $name exited 0 but no test count could be parsed" >&2
    FAILED_COUNT=$((FAILED_COUNT + 1))
    SUMMARY_LINES+=("$(printf 'FAIL  %-20s (no test count parsed, %ds)' "$name" "$elapsed")")
  elif [ "$count" -le 0 ]; then
    echo "error: $name exited 0 with 0 passed tests" >&2
    FAILED_COUNT=$((FAILED_COUNT + 1))
    SUMMARY_LINES+=("$(printf 'FAIL  %-20s (0 passed, %ds)' "$name" "$elapsed")")
  else
    SUMMARY_LINES+=("$(printf 'PASS  %-20s (%d passed, %ds)' "$name" "$count" "$elapsed")")
  fi
}

run_suite "cargo test" suite_cargo_test cargo
run_suite "cargo fmt" suite_cargo_fmt
run_suite "cargo clippy" suite_cargo_clippy
run_suite "vendored tarballs" suite_vendored_tarballs cargo
run_suite "frontend typecheck" suite_frontend_typecheck
run_suite "frontend vitest" suite_frontend_vitest vitest

printf '\nSummary:\n'
for line in "${SUMMARY_LINES[@]}"; do
  printf '  %s\n' "$line"
done

if [ "$FAILED_COUNT" -ne 0 ]; then
  exit 1
fi
