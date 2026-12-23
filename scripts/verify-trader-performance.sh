#!/usr/bin/env bash
set -euo pipefail

# Reusable read-only verifier for observed AI trader paper performance vs SPY.
# Wraps the compiled Rust `benchmark_monitor` example with zero hardcoded URLs or paths.
# Descriptive paper diagnostics only: approval stays `unproven` and promotion is always blocked.

CALLER_PWD="$(pwd -P)"
SCRIPT_DIR="$(cd -P -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd -P -- "$SCRIPT_DIR/.." && pwd -P)"

HAS_GNU_REALPATH_M=0
if command -v realpath >/dev/null 2>&1 && realpath -m -- / >/dev/null 2>&1; then
  HAS_GNU_REALPATH_M=1
fi

reject_control_newlines() {
  local raw="$1"
  if [[ "$raw" == *$'\n'* || "$raw" == *$'\r'* ]]; then
    echo "ERROR: path argument must not contain newline or carriage return characters" >&2
    exit 2
  fi
}

# Anchors relative paths against CALLER_PWD WITHOUT dereferencing symlinks,
# preserving Rust's symlink_metadata() checks on --output, --from-snapshot, --save-snapshot, and --state.
anchor_caller_path() {
  local raw="$1"
  if [[ -z "$raw" ]]; then
    echo "ERROR: path argument must not be empty" >&2
    exit 2
  fi
  reject_control_newlines "$raw"
  if [[ "$raw" == /* ]]; then
    printf '%s\n' "$raw"
  else
    printf '%s/%s\n' "${CALLER_PWD%/}" "$raw"
  fi
}

# Canonicalizes a path strictly for containment checks (in-repo --save-snapshot guard)
# and CARGO_TARGET_DIR resolution. Fails closed on symlinks in pure-bash fallback.
canonicalize_for_containment() {
  local raw="$1"
  local candidate
  candidate="$(anchor_caller_path "$raw")"
  if ((HAS_GNU_REALPATH_M == 1)); then
    realpath -m -- "$candidate"
    return 0
  fi
  if command -v python3 >/dev/null 2>&1; then
    python3 -c 'import os, sys; print(os.path.realpath(sys.argv[1]))' "$candidate"
    return 0
  fi
  # Pure-bash fail-closed fallback: walk components left-to-right, reject any symlink (-L)
  # before collapsing '..', and resolve existing parent directories via cd -P.
  local IFS='/'
  local -a parts=()
  read -r -a parts <<< "$candidate"
  local cur=""
  local seg
  for seg in "${parts[@]}"; do
    case "$seg" in
      ""|".")
        continue
        ;;
      "..")
        if [[ -n "$cur" && -L "$cur" ]]; then
          echo "ERROR: refusing symlink traversal in path without realpath/python3: $raw" >&2
          exit 2
        fi
        if [[ -n "$cur" ]]; then
          cur="${cur%/*}"
        fi
        continue
        ;;
      *)
        local next="${cur}/${seg}"
        if [[ -L "$next" ]]; then
          echo "ERROR: refusing symlink component in path without realpath/python3: $raw" >&2
          exit 2
        fi
        if [[ -d "$next" ]]; then
          cur="$(cd -P -- "$next" && pwd -P)"
          cur="${cur%/}"
        else
          cur="$next"
        fi
        ;;
    esac
  done
  if [[ -z "$cur" ]]; then
    printf '/\n'
  else
    printf '%s\n' "$cur"
  fi
}

validate_bin_override() {
  local var_name="$1"
  local raw="$2"
  reject_control_newlines "$raw"
  if [[ "$raw" != */* ]]; then
    echo "ERROR: $var_name must be an explicit file path containing '/': $raw" >&2
    exit 2
  fi
  local candidate
  candidate="$(anchor_caller_path "$raw")"
  if [[ -L "$candidate" || ! -f "$candidate" || ! -x "$candidate" ]]; then
    echo "ERROR: $var_name must point to an executable regular file (not a symlink): $candidate" >&2
    exit 2
  fi
  printf '%s\n' "$candidate"
}

check_offline_cargo_cache() {
  local host_triple
  host_triple="$(rustc -vV 2>/dev/null | awk '/^host:/{print $2}')"
  if [[ -n "$host_triple" ]]; then
    if ! cargo metadata --offline --locked --format-version 1 --filter-platform "$host_triple" >/dev/null 2>&1; then
      echo "ERROR: Cargo offline cache is not populated. Run 'cargo fetch --locked' once, or set BENCHMARK_MONITOR_BIN / TRADER_EVIDENCE_BIN (and --strategy-fingerprint when writing baselines)." >&2
      exit 1
    fi
  else
    if ! cargo metadata --offline --locked --format-version 1 >/dev/null 2>&1; then
      echo "ERROR: Cargo offline cache is not populated. Run 'cargo fetch --locked' once, or set BENCHMARK_MONITOR_BIN / TRADER_EVIDENCE_BIN (and --strategy-fingerprint when writing baselines)." >&2
      exit 1
    fi
  fi
}

usage() {
  cat <<'EOF'
Usage: scripts/verify-trader-performance.sh [OPTIONS]

Verify observed public AI trader paper performance (short-term-alpha & long-term-player)
against split- and dividend-adjusted SPY closes, validate frozen baselines, and compare
descriptive paper telemetry against an immutable incumbent baseline (`benchmark_monitor`).

Modes (choose at most one; defaults to live --observe-only):
  --observe-only              Fetch live read-only public paper telemetry and SPY bars (default)
  --from-snapshot <DIR>       Verify strictly offline from a previously saved snapshot directory
  --verify-baseline <FILE>    Verify strictly offline that a frozen baseline JSON is valid and
                              check alignment with this repository's pinned files
  --state <DIR>               Run recurring monitor mode against a private state directory
  --verify                    With --state <DIR>, verify stored history hashes offline

Options (both `--flag value` and `--flag=value` are accepted):
  --compare-baseline <FILE>   Compare observed performance against a frozen baseline JSON
                              (descriptive drift only; never causal OOS proof)
  --write-baseline <FILE>     Atomically write a new immutable baseline JSON (refuses overwrite;
                              requires --from-snapshot or --save-snapshot and --baseline-id)
  --baseline-id <ID>          Baseline identifier for --write-baseline (e.g. baseline-2026-12-23)
  --incumbent-commit <SHA>    Full git commit SHA for --write-baseline (defaults to HEAD)
  --strategy-fingerprint <H>  64-hex strategy fingerprint (defaults to trader_evidence fingerprint)
  --short-term-ledger-id <ID> Short-term ledger entry ID (defaults to latest in ledger.json)
  --long-term-ledger-id <ID>  Long-term ledger entry ID (defaults to latest in ledger.json)
  --save-snapshot <DIR>       Save raw fetched JSON, capture.json, and sorted inputs.sha256
                              into a new directory outside this Git repository
  --days <N>                  Calendar-day lookback (7..=1095, or 0 for all available up to 1095)
  --api-base-url <URL>        API base URL override (defaults to QUANTVIBE_API_BASE_URL in
                              --observe-only mode or quant_agent::config::DEFAULT_API_BASE_URL;
                              HTTPS public origin required remotely; loopback IP only for HTTP)
  --format <text|json>        Output format (default: text for standalone mode)
  --json                      Shorthand for --format json
  --output <FILE>             Atomically write rendered report to FILE (refuses symlinks)
  --require-latest-matched    Exit nonzero if the most recent completed NY session has a gap
  -h, --help                  Show this help message

Environment:
  QUANTVIBE_API_BASE_URL      Optional API base URL override for live --observe-only mode
  BENCHMARK_MONITOR_BIN       Optional explicit path to prebuilt benchmark_monitor binary
  TRADER_EVIDENCE_BIN         Optional explicit path to prebuilt trader_evidence binary
  CARGO_TARGET_DIR            Optional Cargo target dir (defaults to ~/.cache/quant/cargo-target)
  CARGO_BUILD_JOBS            Optional Cargo parallelism (default: 3)

Examples:
  # Live read-only check compared against the committed frozen baseline
  ./scripts/verify-trader-performance.sh --compare-baseline docs/studies/baselines/baseline-2026-12-23.json

  # Strictly offline validation of the frozen baseline JSON
  ./scripts/verify-trader-performance.sh --verify-baseline docs/studies/baselines/baseline-2026-12-23.json --json

  # Full available history + freeze immutable snapshot outside the repo
  ./scripts/verify-trader-performance.sh --days 0 --save-snapshot "$HOME/.cache/quant/snapshots/$(date -u +%Y%m%dT%H%M%SZ)"

  # Reproducible offline replay from a frozen snapshot compared against baseline (zero network calls)
  ./scripts/verify-trader-performance.sh --from-snapshot "$HOME/.cache/quant/snapshots/<stamp>" --compare-baseline docs/studies/baselines/baseline-2026-12-23.json --json
EOF
}

MODE=""
STATE_DIR=""
VERIFY_STATE=0
FROM_SNAPSHOT=""
VERIFY_BASELINE=""
COMPARE_BASELINE=""
WRITE_BASELINE=""
BASELINE_ID=""
INCUMBENT_COMMIT=""
STRATEGY_FINGERPRINT=""
SHORT_TERM_LEDGER_ID=""
LONG_TERM_LEDGER_ID=""
SAVE_SNAPSHOT=""
DAYS=""
API_BASE_URL=""
FORMAT=""
USED_JSON_FLAG=0
USED_FORMAT_FLAG=0
OUTPUT_FILE=""
REQUIRE_LATEST=0

mode_flag_name() {
  case "$1" in
    observe) printf -- '--observe-only' ;;
    snapshot) printf -- '--from-snapshot' ;;
    verify-baseline) printf -- '--verify-baseline' ;;
    state) printf -- '--state' ;;
    *) printf -- '--%s' "$1" ;;
  esac
}

set_mode() {
  local next="$1"
  if [[ -n "$MODE" ]]; then
    if [[ "$MODE" == "$next" ]]; then
      echo "ERROR: duplicate mode flag specified ($(mode_flag_name "$next"))" >&2
    else
      echo "ERROR: conflicting modes specified ($(mode_flag_name "$MODE") vs $(mode_flag_name "$next")); choose only one" >&2
    fi
    exit 2
  fi
  MODE="$next"
}

require_nonempty_value() {
  local flag="$1"
  local val="$2"
  if [[ -z "$val" ]]; then
    echo "ERROR: $flag requires a non-empty value" >&2
    exit 2
  fi
}

require_two_token_value() {
  local flag="$1"
  local val="$2"
  require_nonempty_value "$flag" "$val"
  if [[ "$val" == -* ]]; then
    echo "ERROR: $flag requires a value (got flag-like token '$val'; prefix literal '-' paths with './' or use '$flag=$val')" >&2
    exit 2
  fi
}

require_nonflag_value() {
  local flag="$1"
  local val="$2"
  require_nonempty_value "$flag" "$val"
  if [[ "$val" == -* ]]; then
    echo "ERROR: $flag value must not start with '-': $val" >&2
    exit 2
  fi
}

reject_duplicate_str() {
  local flag="$1"
  local existing="$2"
  if [[ -n "$existing" ]]; then
    echo "ERROR: $flag cannot be specified multiple times" >&2
    exit 2
  fi
}

reject_duplicate_bool() {
  local flag="$1"
  local existing="$2"
  if ((existing != 0)); then
    echo "ERROR: $flag cannot be specified multiple times" >&2
    exit 2
  fi
}

while (($# > 0)); do
  case "$1" in
    --observe-only)
      set_mode "observe"
      shift
      ;;
    --from-snapshot)
      [[ $# -ge 2 ]] || { echo "ERROR: --from-snapshot requires a directory" >&2; exit 2; }
      require_two_token_value "--from-snapshot" "$2"
      set_mode "snapshot"
      FROM_SNAPSHOT="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --from-snapshot=*)
      val="${1#*=}"
      require_nonempty_value "--from-snapshot" "$val"
      set_mode "snapshot"
      FROM_SNAPSHOT="$(anchor_caller_path "$val")"
      shift
      ;;
    --verify-baseline)
      [[ $# -ge 2 ]] || { echo "ERROR: --verify-baseline requires a baseline JSON file" >&2; exit 2; }
      require_two_token_value "--verify-baseline" "$2"
      set_mode "verify-baseline"
      VERIFY_BASELINE="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --verify-baseline=*)
      val="${1#*=}"
      require_nonempty_value "--verify-baseline" "$val"
      set_mode "verify-baseline"
      VERIFY_BASELINE="$(anchor_caller_path "$val")"
      shift
      ;;
    --compare-baseline)
      [[ $# -ge 2 ]] || { echo "ERROR: --compare-baseline requires a baseline JSON file" >&2; exit 2; }
      reject_duplicate_str "--compare-baseline" "$COMPARE_BASELINE"
      require_two_token_value "--compare-baseline" "$2"
      COMPARE_BASELINE="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --compare-baseline=*)
      val="${1#*=}"
      reject_duplicate_str "--compare-baseline" "$COMPARE_BASELINE"
      require_nonempty_value "--compare-baseline" "$val"
      COMPARE_BASELINE="$(anchor_caller_path "$val")"
      shift
      ;;
    --write-baseline)
      [[ $# -ge 2 ]] || { echo "ERROR: --write-baseline requires a destination file path" >&2; exit 2; }
      reject_duplicate_str "--write-baseline" "$WRITE_BASELINE"
      require_two_token_value "--write-baseline" "$2"
      WRITE_BASELINE="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --write-baseline=*)
      val="${1#*=}"
      reject_duplicate_str "--write-baseline" "$WRITE_BASELINE"
      require_nonempty_value "--write-baseline" "$val"
      WRITE_BASELINE="$(anchor_caller_path "$val")"
      shift
      ;;
    --baseline-id)
      [[ $# -ge 2 ]] || { echo "ERROR: --baseline-id requires an identifier" >&2; exit 2; }
      reject_duplicate_str "--baseline-id" "$BASELINE_ID"
      require_nonflag_value "--baseline-id" "$2"
      BASELINE_ID="$2"
      shift 2
      ;;
    --baseline-id=*)
      val="${1#*=}"
      reject_duplicate_str "--baseline-id" "$BASELINE_ID"
      require_nonflag_value "--baseline-id" "$val"
      BASELINE_ID="$val"
      shift
      ;;
    --incumbent-commit)
      [[ $# -ge 2 ]] || { echo "ERROR: --incumbent-commit requires a git commit SHA" >&2; exit 2; }
      reject_duplicate_str "--incumbent-commit" "$INCUMBENT_COMMIT"
      require_nonflag_value "--incumbent-commit" "$2"
      INCUMBENT_COMMIT="$2"
      shift 2
      ;;
    --incumbent-commit=*)
      val="${1#*=}"
      reject_duplicate_str "--incumbent-commit" "$INCUMBENT_COMMIT"
      require_nonflag_value "--incumbent-commit" "$val"
      INCUMBENT_COMMIT="$val"
      shift
      ;;
    --strategy-fingerprint)
      [[ $# -ge 2 ]] || { echo "ERROR: --strategy-fingerprint requires a 64-hex digest" >&2; exit 2; }
      reject_duplicate_str "--strategy-fingerprint" "$STRATEGY_FINGERPRINT"
      require_nonflag_value "--strategy-fingerprint" "$2"
      STRATEGY_FINGERPRINT="$2"
      shift 2
      ;;
    --strategy-fingerprint=*)
      val="${1#*=}"
      reject_duplicate_str "--strategy-fingerprint" "$STRATEGY_FINGERPRINT"
      require_nonflag_value "--strategy-fingerprint" "$val"
      STRATEGY_FINGERPRINT="$val"
      shift
      ;;
    --short-term-ledger-id)
      [[ $# -ge 2 ]] || { echo "ERROR: --short-term-ledger-id requires a ledger ID" >&2; exit 2; }
      reject_duplicate_str "--short-term-ledger-id" "$SHORT_TERM_LEDGER_ID"
      require_nonflag_value "--short-term-ledger-id" "$2"
      SHORT_TERM_LEDGER_ID="$2"
      shift 2
      ;;
    --short-term-ledger-id=*)
      val="${1#*=}"
      reject_duplicate_str "--short-term-ledger-id" "$SHORT_TERM_LEDGER_ID"
      require_nonflag_value "--short-term-ledger-id" "$val"
      SHORT_TERM_LEDGER_ID="$val"
      shift
      ;;
    --long-term-ledger-id)
      [[ $# -ge 2 ]] || { echo "ERROR: --long-term-ledger-id requires a ledger ID" >&2; exit 2; }
      reject_duplicate_str "--long-term-ledger-id" "$LONG_TERM_LEDGER_ID"
      require_nonflag_value "--long-term-ledger-id" "$2"
      LONG_TERM_LEDGER_ID="$2"
      shift 2
      ;;
    --long-term-ledger-id=*)
      val="${1#*=}"
      reject_duplicate_str "--long-term-ledger-id" "$LONG_TERM_LEDGER_ID"
      require_nonflag_value "--long-term-ledger-id" "$val"
      LONG_TERM_LEDGER_ID="$val"
      shift
      ;;
    --state)
      [[ $# -ge 2 ]] || { echo "ERROR: --state requires a directory" >&2; exit 2; }
      require_two_token_value "--state" "$2"
      set_mode "state"
      STATE_DIR="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --state=*)
      val="${1#*=}"
      require_nonempty_value "--state" "$val"
      set_mode "state"
      STATE_DIR="$(anchor_caller_path "$val")"
      shift
      ;;
    --verify)
      reject_duplicate_bool "--verify" "$VERIFY_STATE"
      VERIFY_STATE=1
      shift
      ;;
    --save-snapshot)
      [[ $# -ge 2 ]] || { echo "ERROR: --save-snapshot requires a directory" >&2; exit 2; }
      reject_duplicate_str "--save-snapshot" "$SAVE_SNAPSHOT"
      require_two_token_value "--save-snapshot" "$2"
      SAVE_SNAPSHOT="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --save-snapshot=*)
      val="${1#*=}"
      reject_duplicate_str "--save-snapshot" "$SAVE_SNAPSHOT"
      require_nonempty_value "--save-snapshot" "$val"
      SAVE_SNAPSHOT="$(anchor_caller_path "$val")"
      shift
      ;;
    --days)
      [[ $# -ge 2 ]] || { echo "ERROR: --days requires an integer" >&2; exit 2; }
      reject_duplicate_str "--days" "$DAYS"
      require_nonflag_value "--days" "$2"
      DAYS="$2"
      shift 2
      ;;
    --days=*)
      val="${1#*=}"
      reject_duplicate_str "--days" "$DAYS"
      require_nonflag_value "--days" "$val"
      DAYS="$val"
      shift
      ;;
    --api-base-url)
      [[ $# -ge 2 ]] || { echo "ERROR: --api-base-url requires a URL" >&2; exit 2; }
      reject_duplicate_str "--api-base-url" "$API_BASE_URL"
      require_nonflag_value "--api-base-url" "$2"
      API_BASE_URL="$2"
      shift 2
      ;;
    --api-base-url=*)
      val="${1#*=}"
      reject_duplicate_str "--api-base-url" "$API_BASE_URL"
      require_nonflag_value "--api-base-url" "$val"
      API_BASE_URL="$val"
      shift
      ;;
    --format)
      [[ $# -ge 2 ]] || { echo "ERROR: --format requires text or json" >&2; exit 2; }
      reject_duplicate_bool "--format" "$USED_FORMAT_FLAG"
      require_nonflag_value "--format" "$2"
      USED_FORMAT_FLAG=1
      FORMAT="$2"
      shift 2
      ;;
    --format=*)
      val="${1#*=}"
      reject_duplicate_bool "--format" "$USED_FORMAT_FLAG"
      require_nonflag_value "--format" "$val"
      USED_FORMAT_FLAG=1
      FORMAT="$val"
      shift
      ;;
    --json)
      reject_duplicate_bool "--json" "$USED_JSON_FLAG"
      USED_JSON_FLAG=1
      FORMAT="json"
      shift
      ;;
    --output)
      [[ $# -ge 2 ]] || { echo "ERROR: --output requires a file path" >&2; exit 2; }
      reject_duplicate_str "--output" "$OUTPUT_FILE"
      require_two_token_value "--output" "$2"
      OUTPUT_FILE="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --output=*)
      val="${1#*=}"
      reject_duplicate_str "--output" "$OUTPUT_FILE"
      require_nonempty_value "--output" "$val"
      OUTPUT_FILE="$(anchor_caller_path "$val")"
      shift
      ;;
    --require-latest-matched)
      reject_duplicate_bool "--require-latest-matched" "$REQUIRE_LATEST"
      REQUIRE_LATEST=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [[ -z "$MODE" ]]; then
  MODE="observe"
fi
if ((USED_JSON_FLAG == 1 && USED_FORMAT_FLAG == 1)); then
  echo "ERROR: --json cannot be combined with --format" >&2
  exit 2
fi
if ((USED_FORMAT_FLAG == 1)) && [[ "$FORMAT" != "text" && "$FORMAT" != "json" ]]; then
  echo "ERROR: --format must be 'text' or 'json' (got '$FORMAT')" >&2
  exit 2
fi
if ((VERIFY_STATE == 1)) && [[ "$MODE" != "state" ]]; then
  echo "ERROR: --verify requires --state <DIR>" >&2
  exit 2
fi
if ((VERIFY_STATE == 1)) && { [[ -n "$SAVE_SNAPSHOT" || -n "$DAYS" || -n "$API_BASE_URL" || -n "$FORMAT" || -n "$OUTPUT_FILE" || -n "$COMPARE_BASELINE" || -n "$WRITE_BASELINE" ]] || ((REQUIRE_LATEST == 1)); }; then
  echo "ERROR: --verify cannot be combined with live fetch, formatting, baseline, or snapshot options" >&2
  exit 2
fi
if [[ "$MODE" == "state" ]] && [[ -n "$COMPARE_BASELINE" || -n "$WRITE_BASELINE" ]]; then
  echo "ERROR: --state cannot be combined with --compare-baseline or --write-baseline" >&2
  exit 2
fi
if [[ "$MODE" == "verify-baseline" ]] && { [[ -n "$SAVE_SNAPSHOT" || -n "$DAYS" || -n "$API_BASE_URL" || -n "$COMPARE_BASELINE" || -n "$WRITE_BASELINE" ]] || ((REQUIRE_LATEST == 1)); }; then
  echo "ERROR: --verify-baseline cannot be combined with live fetch, comparison, write, or snapshot options" >&2
  exit 2
fi
if [[ "$MODE" == "snapshot" ]] && [[ -n "$SAVE_SNAPSHOT" || -n "$API_BASE_URL" ]]; then
  echo "ERROR: --from-snapshot cannot be combined with --save-snapshot or --api-base-url" >&2
  exit 2
fi
if [[ -z "$WRITE_BASELINE" ]] && [[ -n "$BASELINE_ID" || -n "$INCUMBENT_COMMIT" || -n "$STRATEGY_FINGERPRINT" || -n "$SHORT_TERM_LEDGER_ID" || -n "$LONG_TERM_LEDGER_ID" ]]; then
  echo "ERROR: --baseline-id, --incumbent-commit, --strategy-fingerprint, --short-term-ledger-id, and --long-term-ledger-id require --write-baseline <FILE>" >&2
  exit 2
fi
if [[ -n "$WRITE_BASELINE" ]]; then
  if [[ -z "$BASELINE_ID" ]]; then
    echo "ERROR: --write-baseline requires --baseline-id <ID>" >&2
    exit 2
  fi
  if [[ "$MODE" != "snapshot" && -z "$SAVE_SNAPSHOT" ]]; then
    echo "ERROR: --write-baseline requires --from-snapshot <DIR> or --save-snapshot <DIR>" >&2
    exit 2
  fi
fi

# Guard against accidentally writing raw feed snapshots inside the Git working tree
# while passing the non-dereferenced SAVE_SNAPSHOT to Rust so Rust still catches symlinks.
if [[ -n "$SAVE_SNAPSHOT" ]]; then
  CANON_SAVE_SNAPSHOT="$(canonicalize_for_containment "$SAVE_SNAPSHOT")"
  ABS_REPO="$(canonicalize_for_containment "$REPO_ROOT")"
  if [[ "$CANON_SAVE_SNAPSHOT" == "$ABS_REPO" || "$CANON_SAVE_SNAPSHOT" == "$ABS_REPO/"* ]]; then
    echo "ERROR: --save-snapshot must point OUTSIDE the Git repository ($ABS_REPO)" >&2
    exit 2
  fi
fi

if [[ -n "${CARGO_TARGET_DIR:-}" ]]; then
  RESOLVED_CARGO_TARGET_DIR="$(canonicalize_for_containment "$CARGO_TARGET_DIR")"
  export CARGO_TARGET_DIR="$RESOLVED_CARGO_TARGET_DIR"
elif [[ -n "${XDG_CACHE_HOME:-}" ]]; then
  export CARGO_TARGET_DIR="${XDG_CACHE_HOME%/}/quant/cargo-target"
elif [[ -n "${HOME:-}" ]]; then
  export CARGO_TARGET_DIR="${HOME%/}/.cache/quant/cargo-target"
else
  export CARGO_TARGET_DIR="$REPO_ROOT/target"
fi
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-3}"
export CARGO_PROFILE_DEV_DEBUG="${CARGO_PROFILE_DEV_DEBUG:-0}"

RESOLVED_BENCHMARK_BIN=""
if [[ -n "${BENCHMARK_MONITOR_BIN:-}" ]]; then
  RESOLVED_BENCHMARK_BIN="$(validate_bin_override BENCHMARK_MONITOR_BIN "$BENCHMARK_MONITOR_BIN")"
fi
RESOLVED_EVIDENCE_BIN=""
if [[ -n "${TRADER_EVIDENCE_BIN:-}" ]]; then
  RESOLVED_EVIDENCE_BIN="$(validate_bin_override TRADER_EVIDENCE_BIN "$TRADER_EVIDENCE_BIN")"
fi

run_trader_evidence_fp() {
  if [[ -n "$RESOLVED_EVIDENCE_BIN" ]]; then
    (cd -- "$REPO_ROOT" && "$RESOLVED_EVIDENCE_BIN" "$@")
  else
    if ((OFFLINE_CARGO == 1)); then
      (cd -- "$REPO_ROOT" && check_offline_cargo_cache)
      (cd -- "$REPO_ROOT" && cargo run --offline --locked -q --example trader_evidence -- "$@")
    else
      (cd -- "$REPO_ROOT" && cargo run --locked -q --example trader_evidence -- "$@")
    fi
  fi
}

ARGS=()
OFFLINE_CARGO=0
case "$MODE" in
  observe)
    ARGS+=(--observe-only)
    ;;
  snapshot)
    ARGS+=(--from-snapshot "$FROM_SNAPSHOT")
    OFFLINE_CARGO=1
    unset QUANTVIBE_API_BASE_URL
    ;;
  verify-baseline)
    ARGS+=(--verify-baseline "$VERIFY_BASELINE" --repo-root "$REPO_ROOT")
    OFFLINE_CARGO=1
    unset QUANTVIBE_API_BASE_URL
    ;;
  state)
    ARGS+=(--state "$STATE_DIR")
    if ((VERIFY_STATE == 1)); then
      ARGS+=(--verify)
      OFFLINE_CARGO=1
      unset QUANTVIBE_API_BASE_URL
    fi
    ;;
esac

if [[ -n "$COMPARE_BASELINE" ]]; then ARGS+=(--compare-baseline "$COMPARE_BASELINE"); fi
if [[ -n "$WRITE_BASELINE" ]]; then
  if [[ -z "$INCUMBENT_COMMIT" ]]; then
    if ! INCUMBENT_COMMIT="$(git -C "$REPO_ROOT" rev-parse --verify HEAD 2>/dev/null)"; then
      echo "ERROR: could not resolve HEAD commit; pass --incumbent-commit <SHA>" >&2
      exit 2
    fi
  fi
  if [[ -z "$STRATEGY_FINGERPRINT" ]]; then
    if ! RESOLVED_COMMIT="$(git -C "$REPO_ROOT" rev-parse --verify --quiet "${INCUMBENT_COMMIT}^{commit}" 2>/dev/null)"; then
      echo "ERROR: --incumbent-commit is not a resolvable git commit in $REPO_ROOT: $INCUMBENT_COMMIT" >&2
      exit 2
    fi
    INCUMBENT_COMMIT="$RESOLVED_COMMIT"
    INDEX_FP="$(run_trader_evidence_fp fingerprint)"
    COMMIT_FP="$(run_trader_evidence_fp fingerprint --base "$INCUMBENT_COMMIT")"
    if [[ "$INDEX_FP" != "$COMMIT_FP" ]]; then
      echo "ERROR: staged/working strategy sources ($INDEX_FP) do not match --incumbent-commit $INCUMBENT_COMMIT ($COMMIT_FP); commit changes or pass matching --incumbent-commit and --strategy-fingerprint" >&2
      exit 2
    fi
    STRATEGY_FINGERPRINT="$COMMIT_FP"
  fi
  if [[ -z "$SHORT_TERM_LEDGER_ID" || -z "$LONG_TERM_LEDGER_ID" ]]; then
    if ! command -v jq >/dev/null 2>&1; then
      echo "ERROR: jq is required to auto-read docs/studies/ledger.json; install jq or pass --short-term-ledger-id and --long-term-ledger-id" >&2
      exit 2
    fi
    if [[ -z "$SHORT_TERM_LEDGER_ID" ]]; then
      if ! SHORT_TERM_LEDGER_ID="$(jq -er --arg fp "$STRATEGY_FINGERPRINT" '[.[] | select(.mandate == "short_term")] | last | select(. != null and .after_source == $fp) | .id' "$REPO_ROOT/docs/studies/ledger.json" 2>/dev/null)"; then
        echo "ERROR: latest short_term entry in docs/studies/ledger.json is missing or does not match strategy fingerprint $STRATEGY_FINGERPRINT" >&2
        exit 2
      fi
    fi
    if [[ -z "$LONG_TERM_LEDGER_ID" ]]; then
      if ! LONG_TERM_LEDGER_ID="$(jq -er --arg fp "$STRATEGY_FINGERPRINT" '[.[] | select(.mandate == "long_term")] | last | select(. != null and .after_source == $fp) | .id' "$REPO_ROOT/docs/studies/ledger.json" 2>/dev/null)"; then
        echo "ERROR: latest long_term entry in docs/studies/ledger.json is missing or does not match strategy fingerprint $STRATEGY_FINGERPRINT" >&2
        exit 2
      fi
    fi
  fi
  ARGS+=(
    --write-baseline "$WRITE_BASELINE"
    --baseline-id "$BASELINE_ID"
    --incumbent-commit "$INCUMBENT_COMMIT"
    --strategy-fingerprint "$STRATEGY_FINGERPRINT"
    --short-term-ledger-id "$SHORT_TERM_LEDGER_ID"
    --long-term-ledger-id "$LONG_TERM_LEDGER_ID"
    --repo-root "$REPO_ROOT"
  )
fi
if [[ -n "$SAVE_SNAPSHOT" ]]; then ARGS+=(--save-snapshot "$SAVE_SNAPSHOT"); fi
if [[ -n "$DAYS" ]]; then ARGS+=(--days "$DAYS"); fi
if [[ -n "$API_BASE_URL" ]]; then ARGS+=(--api-base-url "$API_BASE_URL"); fi
if [[ -n "$FORMAT" ]]; then ARGS+=(--format "$FORMAT"); fi
if [[ -n "$OUTPUT_FILE" ]]; then ARGS+=(--output "$OUTPUT_FILE"); fi
if ((REQUIRE_LATEST == 1)); then ARGS+=(--require-latest-matched); fi

if [[ -n "$RESOLVED_BENCHMARK_BIN" ]]; then
  exec -- "$RESOLVED_BENCHMARK_BIN" "${ARGS[@]}"
fi

CARGO_FLAGS=(run --locked --example benchmark_monitor)
if ((OFFLINE_CARGO == 1)); then
  CARGO_FLAGS=(run --offline --locked --example benchmark_monitor)
fi
if [[ "$FORMAT" == "json" ]]; then
  CARGO_FLAGS+=(-q)
fi

cd -- "$REPO_ROOT"
if ((OFFLINE_CARGO == 1)); then
  check_offline_cargo_cache
fi
exec cargo "${CARGO_FLAGS[@]}" -- "${ARGS[@]}"
