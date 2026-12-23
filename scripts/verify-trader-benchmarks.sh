#!/usr/bin/env bash
set -euo pipefail

# Reusable offline scientific benchmark, ledger, regression, and replay verifier.
# Strictly offline by default: zero broker, LLM, or network calls (pass --allow-cargo-fetch
# only if you explicitly want Cargo to download locked crate dependencies first).

CALLER_PWD="$(pwd -P)"
SCRIPT_DIR="$(cd -P -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd -P -- "$SCRIPT_DIR/.." && pwd -P)"
unset QUANTVIBE_API_BASE_URL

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
# preserving Rust's symlink_metadata() checks on user-supplied paths.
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

# Canonicalizes a path for CARGO_TARGET_DIR resolution. Fails closed on symlinks in pure-bash fallback.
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

verify_sha256_manifest() {
  local manifest="$1"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum -c --quiet "$manifest" >/dev/null 2>&1
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 -c "$manifest" >/dev/null 2>&1
  else
    echo "ERROR: neither sha256sum nor shasum is installed to verify $manifest" >&2
    return 1
  fi
}

usage() {
  cat <<'EOF'
Usage: scripts/verify-trader-benchmarks.sh [OPTIONS]

Run the repository's offline AI trader mathematical regressions, benchmark checks,
paired study comparisons, evidence ledger verification, frozen baseline integrity checks,
and archive replay checks.

Baseline checks (run by default unless --skip-default-checks is set):
  1. cargo test --offline --locked --lib mandate::tests
  2. cargo test --offline --locked --test benchmark
  3. cargo test --offline --locked --example trader_evidence --example historical_screen --example benchmark_monitor --example ai_benchmark
  4. cargo run  --offline --locked --example trader_evidence -- check [--base <COMMIT_SHA>]
  5. cargo run  --offline --locked --example benchmark_monitor -- --verify-baseline <FILE> --repo-root .
     (for every committed docs/studies/baselines/baseline-*.json; fails closed if none exist)

Additional / targeted checks (both `--flag value` and `--flag=value` are accepted):
  --base <REF_OR_SHA>         Commit SHA or git ref for `trader_evidence check --base`
                              (default: `git rev-parse origin/main`; fails closed if absent
                              unless `--no-base` is explicitly passed)
  --no-base                   Explicitly run `trader_evidence check` without `--base`
  --verify-baseline <FILE>    Run offline `benchmark_monitor --verify-baseline <FILE> --repo-root .`
  --benchmark-input <FILE>    Run offline `quant-agent benchmark --input <FILE>`
  --json                      Pass `--json` to `quant-agent benchmark` (requires
                              `--skip-default-checks` and no other stdout-emitting checks so
                              stdout stays pure JSON for piping to `jq`)
  --paired-study <FILE>       Run `trader_evidence compare` on a paired study JSON
  --trader <SLUG>             Trader slug for `--paired-study` (short-term-alpha or long-term-player)
  --reproduce-inputs <DIR>    Run two-pass byte-exact replay (`trader_evidence reproduce --inputs <DIR>`)
  --replay-checkout <DIR>     Pinned replay checkout directory matching `source.sha256` for
                              `--reproduce-inputs` (required when current checkout has advanced
                              beyond the 2026-12-21 archive)
  --receipt-run-dir <DIR>     Generate replication receipt (requires --receipt-inputs)
  --receipt-inputs <DIR>      Frozen inputs dir for `--receipt-run-dir`
  --monitor-state <DIR>       Verify recurring monitor history (`benchmark_monitor --state <DIR> --verify`)
  --check-release-gate        Run `trader_evidence release` (fails closed without approved evidence)
  --full                      Also run full `cargo test`, offline `live-harness-e2e` `canary_`
                              probes, `cargo clippy --all-targets --all-features -- -D warnings`,
                              and shell script syntax + `--help` checks
  --skip-default-checks       Skip the 5 baseline checks and run only requested targeted checks
  --allow-cargo-fetch         Omit `--offline` on Cargo commands if local crate cache is cold
  -h, --help                  Show this help message

Environment:
  QUANT_AGENT_BIN             Optional explicit path to prebuilt `quant-agent` binary
  TRADER_EVIDENCE_BIN         Optional explicit path to prebuilt `trader_evidence` binary
  BENCHMARK_MONITOR_BIN       Optional explicit path to prebuilt `benchmark_monitor` binary
  APPROVED_TRADER_EVIDENCE    External approval digest checked only by `--check-release-gate`
  CARGO_TARGET_DIR            Optional Cargo target dir (defaults to ~/.cache/quant/cargo-target)
  CARGO_BUILD_JOBS            Optional Cargo parallelism (default: 3)

Examples:
  # Standard pre-PR offline scientific, ledger, and frozen baseline verification
  ./scripts/verify-trader-benchmarks.sh

  # Full CI-equivalent offline check
  ./scripts/verify-trader-benchmarks.sh --full

  # Verify a specific frozen baseline JSON offline
  ./scripts/verify-trader-benchmarks.sh --skip-default-checks --verify-baseline docs/studies/baselines/baseline-2026-12-23.json

  # Evaluate a predeclared offline net-vs-SPY series JSON (clean JSON stdout for jq)
  ./scripts/verify-trader-benchmarks.sh --skip-default-checks --benchmark-input /path/to/series.json --json | jq .

  # Evaluate a paired incumbent-vs-candidate study JSON
  ./scripts/verify-trader-benchmarks.sh --skip-default-checks --paired-study /path/to/study.json --trader short-term-alpha

  # Two-pass deterministic replay of the frozen 2026-12-21 archive inside its pinned checkout
  ./scripts/verify-trader-benchmarks.sh --skip-default-checks --replay-checkout /path/to/pinned-2026-12-21 --reproduce-inputs /path/to/inputs
EOF
}

BASE_SHA=""
NO_BASE=0
VERIFY_BASELINE=""
BENCHMARK_INPUT=""
BENCHMARK_JSON=0
PAIRED_STUDY=""
TRADER_SLUG=""
REPRODUCE_INPUTS=""
REPLAY_CHECKOUT=""
RECEIPT_RUN_DIR=""
RECEIPT_INPUTS=""
MONITOR_STATE=""
CHECK_RELEASE=0
RUN_FULL=0
SKIP_DEFAULT=0
ALLOW_CARGO_FETCH=0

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
    --base)
      [[ $# -ge 2 ]] || { echo "ERROR: --base requires a commit SHA or git ref" >&2; exit 2; }
      reject_duplicate_str "--base" "$BASE_SHA"
      require_nonflag_value "--base" "$2"
      BASE_SHA="$2"
      shift 2
      ;;
    --base=*)
      val="${1#*=}"
      reject_duplicate_str "--base" "$BASE_SHA"
      require_nonflag_value "--base" "$val"
      BASE_SHA="$val"
      shift
      ;;
    --no-base)
      reject_duplicate_bool "--no-base" "$NO_BASE"
      NO_BASE=1
      shift
      ;;
    --verify-baseline)
      [[ $# -ge 2 ]] || { echo "ERROR: --verify-baseline requires a baseline JSON file path" >&2; exit 2; }
      reject_duplicate_str "--verify-baseline" "$VERIFY_BASELINE"
      require_two_token_value "--verify-baseline" "$2"
      VERIFY_BASELINE="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --verify-baseline=*)
      val="${1#*=}"
      reject_duplicate_str "--verify-baseline" "$VERIFY_BASELINE"
      require_nonempty_value "--verify-baseline" "$val"
      VERIFY_BASELINE="$(anchor_caller_path "$val")"
      shift
      ;;
    --benchmark-input)
      [[ $# -ge 2 ]] || { echo "ERROR: --benchmark-input requires a JSON file path" >&2; exit 2; }
      reject_duplicate_str "--benchmark-input" "$BENCHMARK_INPUT"
      require_two_token_value "--benchmark-input" "$2"
      BENCHMARK_INPUT="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --benchmark-input=*)
      val="${1#*=}"
      reject_duplicate_str "--benchmark-input" "$BENCHMARK_INPUT"
      require_nonempty_value "--benchmark-input" "$val"
      BENCHMARK_INPUT="$(anchor_caller_path "$val")"
      shift
      ;;
    --json)
      reject_duplicate_bool "--json" "$BENCHMARK_JSON"
      BENCHMARK_JSON=1
      shift
      ;;
    --paired-study)
      [[ $# -ge 2 ]] || { echo "ERROR: --paired-study requires a JSON file path" >&2; exit 2; }
      reject_duplicate_str "--paired-study" "$PAIRED_STUDY"
      require_two_token_value "--paired-study" "$2"
      PAIRED_STUDY="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --paired-study=*)
      val="${1#*=}"
      reject_duplicate_str "--paired-study" "$PAIRED_STUDY"
      require_nonempty_value "--paired-study" "$val"
      PAIRED_STUDY="$(anchor_caller_path "$val")"
      shift
      ;;
    --trader)
      [[ $# -ge 2 ]] || { echo "ERROR: --trader requires a trader slug" >&2; exit 2; }
      reject_duplicate_str "--trader" "$TRADER_SLUG"
      require_nonflag_value "--trader" "$2"
      TRADER_SLUG="$2"
      shift 2
      ;;
    --trader=*)
      val="${1#*=}"
      reject_duplicate_str "--trader" "$TRADER_SLUG"
      require_nonflag_value "--trader" "$val"
      TRADER_SLUG="$val"
      shift
      ;;
    --reproduce-inputs)
      [[ $# -ge 2 ]] || { echo "ERROR: --reproduce-inputs requires a directory" >&2; exit 2; }
      reject_duplicate_str "--reproduce-inputs" "$REPRODUCE_INPUTS"
      require_two_token_value "--reproduce-inputs" "$2"
      REPRODUCE_INPUTS="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --reproduce-inputs=*)
      val="${1#*=}"
      reject_duplicate_str "--reproduce-inputs" "$REPRODUCE_INPUTS"
      require_nonempty_value "--reproduce-inputs" "$val"
      REPRODUCE_INPUTS="$(anchor_caller_path "$val")"
      shift
      ;;
    --replay-checkout)
      [[ $# -ge 2 ]] || { echo "ERROR: --replay-checkout requires a directory" >&2; exit 2; }
      reject_duplicate_str "--replay-checkout" "$REPLAY_CHECKOUT"
      require_two_token_value "--replay-checkout" "$2"
      REPLAY_CHECKOUT="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --replay-checkout=*)
      val="${1#*=}"
      reject_duplicate_str "--replay-checkout" "$REPLAY_CHECKOUT"
      require_nonempty_value "--replay-checkout" "$val"
      REPLAY_CHECKOUT="$(anchor_caller_path "$val")"
      shift
      ;;
    --receipt-run-dir)
      [[ $# -ge 2 ]] || { echo "ERROR: --receipt-run-dir requires a directory" >&2; exit 2; }
      reject_duplicate_str "--receipt-run-dir" "$RECEIPT_RUN_DIR"
      require_two_token_value "--receipt-run-dir" "$2"
      RECEIPT_RUN_DIR="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --receipt-run-dir=*)
      val="${1#*=}"
      reject_duplicate_str "--receipt-run-dir" "$RECEIPT_RUN_DIR"
      require_nonempty_value "--receipt-run-dir" "$val"
      RECEIPT_RUN_DIR="$(anchor_caller_path "$val")"
      shift
      ;;
    --receipt-inputs)
      [[ $# -ge 2 ]] || { echo "ERROR: --receipt-inputs requires a directory" >&2; exit 2; }
      reject_duplicate_str "--receipt-inputs" "$RECEIPT_INPUTS"
      require_two_token_value "--receipt-inputs" "$2"
      RECEIPT_INPUTS="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --receipt-inputs=*)
      val="${1#*=}"
      reject_duplicate_str "--receipt-inputs" "$RECEIPT_INPUTS"
      require_nonempty_value "--receipt-inputs" "$val"
      RECEIPT_INPUTS="$(anchor_caller_path "$val")"
      shift
      ;;
    --monitor-state)
      [[ $# -ge 2 ]] || { echo "ERROR: --monitor-state requires a directory" >&2; exit 2; }
      reject_duplicate_str "--monitor-state" "$MONITOR_STATE"
      require_two_token_value "--monitor-state" "$2"
      MONITOR_STATE="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --monitor-state=*)
      val="${1#*=}"
      reject_duplicate_str "--monitor-state" "$MONITOR_STATE"
      require_nonempty_value "--monitor-state" "$val"
      MONITOR_STATE="$(anchor_caller_path "$val")"
      shift
      ;;
    --check-release-gate)
      reject_duplicate_bool "--check-release-gate" "$CHECK_RELEASE"
      CHECK_RELEASE=1
      shift
      ;;
    --full)
      reject_duplicate_bool "--full" "$RUN_FULL"
      RUN_FULL=1
      shift
      ;;
    --skip-default-checks)
      reject_duplicate_bool "--skip-default-checks" "$SKIP_DEFAULT"
      SKIP_DEFAULT=1
      shift
      ;;
    --allow-cargo-fetch)
      reject_duplicate_bool "--allow-cargo-fetch" "$ALLOW_CARGO_FETCH"
      ALLOW_CARGO_FETCH=1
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

if [[ -n "$BASE_SHA" && "$NO_BASE" -eq 1 ]]; then
  echo "ERROR: --base and --no-base cannot be combined" >&2
  exit 2
fi
if ((SKIP_DEFAULT == 1)) && { [[ -n "$BASE_SHA" ]] || ((NO_BASE == 1)); }; then
  echo "ERROR: --base and --no-base cannot be combined with --skip-default-checks" >&2
  exit 2
fi
if [[ -n "$PAIRED_STUDY" && -z "$TRADER_SLUG" ]] || [[ -z "$PAIRED_STUDY" && -n "$TRADER_SLUG" ]]; then
  echo "ERROR: --paired-study and --trader <short-term-alpha|long-term-player> must be supplied together" >&2
  exit 2
fi
if [[ -n "$REPLAY_CHECKOUT" && -z "$REPRODUCE_INPUTS" ]]; then
  echo "ERROR: --replay-checkout requires --reproduce-inputs <DIR>" >&2
  exit 2
fi
if ((BENCHMARK_JSON == 1)) && [[ -z "$BENCHMARK_INPUT" ]]; then
  echo "ERROR: --json requires --benchmark-input <FILE>" >&2
  exit 2
fi
if ((BENCHMARK_JSON == 1)) && { ((SKIP_DEFAULT == 0 || RUN_FULL == 1 || CHECK_RELEASE == 1)) || [[ -n "$VERIFY_BASELINE" || -n "$PAIRED_STUDY" || -n "$REPRODUCE_INPUTS" || -n "$RECEIPT_RUN_DIR" || -n "$MONITOR_STATE" ]]; }; then
  echo "ERROR: --json requires --skip-default-checks and cannot be combined with other checks (keeps stdout pure JSON)" >&2
  exit 2
fi
if [[ -n "$RECEIPT_RUN_DIR" && -z "$RECEIPT_INPUTS" ]] || [[ -z "$RECEIPT_RUN_DIR" && -n "$RECEIPT_INPUTS" ]]; then
  echo "ERROR: --receipt-run-dir and --receipt-inputs must be supplied together" >&2
  exit 2
fi
if ((SKIP_DEFAULT == 1 && RUN_FULL == 0 && CHECK_RELEASE == 0)) && \
   [[ -z "$VERIFY_BASELINE" && -z "$BENCHMARK_INPUT" && -z "$PAIRED_STUDY" && -z "$REPRODUCE_INPUTS" && -z "$RECEIPT_RUN_DIR" && -z "$MONITOR_STATE" ]]; then
  echo "ERROR: --skip-default-checks requires at least one targeted verification option" >&2
  exit 2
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
export CARGO_PROFILE_TEST_DEBUG="${CARGO_PROFILE_TEST_DEBUG:-0}"

RESOLVED_QUANT_AGENT_BIN=""
RESOLVED_TRADER_EVIDENCE_BIN=""
RESOLVED_BENCHMARK_MONITOR_BIN=""
if [[ -n "${QUANT_AGENT_BIN:-}" ]]; then
  RESOLVED_QUANT_AGENT_BIN="$(validate_bin_override QUANT_AGENT_BIN "$QUANT_AGENT_BIN")"
fi
if [[ -n "${TRADER_EVIDENCE_BIN:-}" ]]; then
  RESOLVED_TRADER_EVIDENCE_BIN="$(validate_bin_override TRADER_EVIDENCE_BIN "$TRADER_EVIDENCE_BIN")"
fi
if [[ -n "${BENCHMARK_MONITOR_BIN:-}" ]]; then
  RESOLVED_BENCHMARK_MONITOR_BIN="$(validate_bin_override BENCHMARK_MONITOR_BIN "$BENCHMARK_MONITOR_BIN")"
fi

CARGO_NET_FLAGS=(--offline --locked)
if ((ALLOW_CARGO_FETCH == 1)); then
  CARGO_NET_FLAGS=(--locked)
fi

ensure_cargo_ready() {
  local workdir="$1"
  if ((ALLOW_CARGO_FETCH == 0)); then
    local host_triple
    host_triple="$(rustc -vV 2>/dev/null | awk '/^host:/{print $2}')"
    if [[ -n "$host_triple" ]]; then
      if ! (cd -- "$workdir" && cargo metadata --offline --locked --format-version 1 --filter-platform "$host_triple" >/dev/null 2>&1); then
        echo "ERROR: Cargo offline cache is not populated for $workdir. Run 'cargo fetch --locked' once, pass --allow-cargo-fetch, or set QUANT_AGENT_BIN / TRADER_EVIDENCE_BIN / BENCHMARK_MONITOR_BIN." >&2
        exit 1
      fi
    else
      if ! (cd -- "$workdir" && cargo metadata --offline --locked --format-version 1 >/dev/null 2>&1); then
        echo "ERROR: Cargo offline cache is not populated for $workdir. Run 'cargo fetch --locked' once, pass --allow-cargo-fetch, or set QUANT_AGENT_BIN / TRADER_EVIDENCE_BIN / BENCHMARK_MONITOR_BIN." >&2
        exit 1
      fi
    fi
  fi
}

run_trader_evidence() {
  if [[ -n "$RESOLVED_TRADER_EVIDENCE_BIN" ]]; then
    "$RESOLVED_TRADER_EVIDENCE_BIN" "$@"
  else
    ensure_cargo_ready "$REPO_ROOT"
    cargo run "${CARGO_NET_FLAGS[@]}" --example trader_evidence -- "$@"
  fi
}

run_benchmark_monitor_offline() {
  (
    unset QUANTVIBE_API_BASE_URL
    if [[ -n "$RESOLVED_BENCHMARK_MONITOR_BIN" ]]; then
      "$RESOLVED_BENCHMARK_MONITOR_BIN" "$@"
    else
      ensure_cargo_ready "$REPO_ROOT"
      cargo run "${CARGO_NET_FLAGS[@]}" --example benchmark_monitor -- "$@"
    fi
  )
}

cd -- "$REPO_ROOT"

if ((SKIP_DEFAULT == 0)); then
  ensure_cargo_ready "$REPO_ROOT"
  echo "==> [1/5] Running mandate mathematical unit tests" >&2
  cargo test "${CARGO_NET_FLAGS[@]}" --lib mandate::tests

  echo "==> [2/5] Running offline benchmark CLI integration tests" >&2
  cargo test "${CARGO_NET_FLAGS[@]}" --test benchmark

  echo "==> [3/5] Running trader_evidence, historical_screen, benchmark_monitor, and ai_benchmark tests" >&2
  cargo test "${CARGO_NET_FLAGS[@]}" --example trader_evidence --example historical_screen --example benchmark_monitor --example ai_benchmark

  CHECK_ARGS=(check)
  if ((NO_BASE == 0)); then
    if [[ -z "$BASE_SHA" ]]; then
      if git rev-parse --verify --quiet origin/main >/dev/null 2>&1; then
        BASE_SHA="$(git rev-parse --verify origin/main)"
      else
        echo "ERROR: origin/main ref not found; pass --base <COMMIT_SHA> or explicit --no-base (refusing to skip baseline history checks silently)" >&2
        exit 2
      fi
    else
      local_resolved_base=""
      if ! local_resolved_base="$(git rev-parse --verify --quiet "${BASE_SHA}^{commit}")"; then
        echo "ERROR: --base value is not a resolvable git commit: $BASE_SHA" >&2
        exit 2
      fi
      BASE_SHA="$local_resolved_base"
    fi
    CHECK_ARGS+=(--base "$BASE_SHA")
  fi
  echo "==> [4/5] Running trader_evidence ${CHECK_ARGS[*]}" >&2
  run_trader_evidence "${CHECK_ARGS[@]}"

  echo "==> [5/5] Verifying committed frozen baselines under docs/studies/baselines/" >&2
  shopt -s nullglob
  BASELINE_FILES=("$REPO_ROOT"/docs/studies/baselines/*.json)
  shopt -u nullglob
  if ((${#BASELINE_FILES[@]} == 0)); then
    echo "ERROR: no frozen baseline files found under docs/studies/baselines/" >&2
    exit 1
  fi
  for baseline_file in "${BASELINE_FILES[@]}"; do
    base_name="$(basename -- "$baseline_file")"
    if [[ "$base_name" != baseline-*.json ]]; then
      echo "ERROR: unexpected non-baseline JSON file under docs/studies/baselines/: $baseline_file" >&2
      exit 1
    fi
    run_benchmark_monitor_offline --verify-baseline "$baseline_file" --repo-root "$REPO_ROOT"
  done
fi

if ((RUN_FULL == 1)); then
  ensure_cargo_ready "$REPO_ROOT"
  echo "==> [full] Running workspace unit and integration tests" >&2
  cargo test "${CARGO_NET_FLAGS[@]}"

  echo "==> [full] Compiling live-harness-e2e and running offline canary_ probes" >&2
  cargo test "${CARGO_NET_FLAGS[@]}" --features live-harness-e2e --no-run
  cargo test "${CARGO_NET_FLAGS[@]}" --features live-harness-e2e --test live_harness_tools_e2e canary_

  echo "==> [full] Running Clippy across all targets and features (-D warnings)" >&2
  cargo clippy --all-targets --all-features "${CARGO_NET_FLAGS[@]}" -- -D warnings

  echo "==> [full] Checking all shell scripts syntax and --help" >&2
  for script_file in scripts/*.sh; do
    bash -n -- "$script_file"
  done
  ./scripts/verify-trader-performance.sh --help >/dev/null
  ./scripts/verify-trader-benchmarks.sh --help >/dev/null
  ./scripts/run-controlled-ai-benchmark.sh --help >/dev/null
fi

if [[ -n "$VERIFY_BASELINE" ]]; then
  echo "==> Verifying frozen baseline $VERIFY_BASELINE" >&2
  run_benchmark_monitor_offline --verify-baseline "$VERIFY_BASELINE" --repo-root "$REPO_ROOT"
fi

if [[ -n "$BENCHMARK_INPUT" ]]; then
  echo "==> Running offline quant-agent benchmark on $BENCHMARK_INPUT" >&2
  BENCH_ARGS=(benchmark --input "$BENCHMARK_INPUT")
  if ((BENCHMARK_JSON == 1)); then
    BENCH_ARGS+=(--json)
  fi
  if [[ -n "$RESOLVED_QUANT_AGENT_BIN" ]]; then
    "$RESOLVED_QUANT_AGENT_BIN" "${BENCH_ARGS[@]}"
  else
    ensure_cargo_ready "$REPO_ROOT"
    RUN_FLAGS=("${CARGO_NET_FLAGS[@]}")
    if ((BENCHMARK_JSON == 1)); then
      RUN_FLAGS+=(-q)
    fi
    cargo run "${RUN_FLAGS[@]}" --bin quant-agent -- "${BENCH_ARGS[@]}"
  fi
fi

if [[ -n "$PAIRED_STUDY" ]]; then
  echo "==> Running trader_evidence compare ($TRADER_SLUG) on $PAIRED_STUDY" >&2
  run_trader_evidence compare --trader "$TRADER_SLUG" --input "$PAIRED_STUDY"
fi

if [[ -n "$REPRODUCE_INPUTS" ]]; then
  REPLAY_DIR="${REPLAY_CHECKOUT:-$REPO_ROOT}"
  if [[ ! -d "$REPLAY_DIR" ]]; then
    echo "ERROR: replay checkout directory does not exist: $REPLAY_DIR" >&2
    exit 2
  fi
  if [[ ! -f "$REPLAY_DIR/docs/evidence/2026-12-21/source.sha256" ]]; then
    echo "ERROR: $REPLAY_DIR does not contain docs/evidence/2026-12-21/source.sha256" >&2
    exit 2
  fi
  if ! (cd -- "$REPLAY_DIR" && verify_sha256_manifest docs/evidence/2026-12-21/source.sha256); then
    echo "ERROR: $REPLAY_DIR does not match the pinned 2026-12-21 archive sources. Extract the pinned replay package and pass --replay-checkout <PINNED_DIR>." >&2
    exit 2
  fi
  echo "==> Running two-pass historical archive reproduction from $REPRODUCE_INPUTS inside $REPLAY_DIR" >&2
  ensure_cargo_ready "$REPLAY_DIR"
  (cd -- "$REPLAY_DIR" && cargo run --offline --locked --example trader_evidence -- reproduce --inputs "$REPRODUCE_INPUTS")
fi

if [[ -n "$RECEIPT_RUN_DIR" ]]; then
  echo "==> Emitting independent replication receipt" >&2
  run_trader_evidence receipt --run-dir "$RECEIPT_RUN_DIR" --inputs "$RECEIPT_INPUTS"
fi

if [[ -n "$MONITOR_STATE" ]]; then
  echo "==> Verifying recurring monitor history integrity in $MONITOR_STATE" >&2
  run_benchmark_monitor_offline --state "$MONITOR_STATE" --verify
fi

if ((CHECK_RELEASE == 1)); then
  echo "==> Checking release evidence gate (fails closed without approved paired results)" >&2
  run_trader_evidence release
fi

echo "==> Verification commands completed. Note: passing software/archive checks is not proof of financial improvement." >&2
