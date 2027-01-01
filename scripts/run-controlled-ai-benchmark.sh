#!/usr/bin/env bash
set -euo pipefail

# Reusable wrapper for the compiled Rust Controlled Historical MCP Real-AI Benchmark Harness
# (`examples/ai_benchmark`).
#
# Guarantees:
# - Uses a REAL AI API (OpenAI-compatible `/chat/completions`; fails closed on missing API key).
# - Restricts external/market data exclusively to our strictly causal, mandate-scoped QuantVibe MCP
#   server backed by an immutable `inputs.sha256`-verified historical dataset pack.
# - Keeps all private benchmark transcripts and outputs OUTSIDE the Git repository.
# - Provides byte-exact offline `replay-transcript` auditing of recorded MCP traces and 1x/2x math.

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
    echo "ERROR: argument must not contain newline or carriage return characters" >&2
    exit 2
  fi
}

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
  echo "ERROR: neither realpath -m nor python3 is available to verify path containment" >&2
  exit 2
}

ensure_outside_repo() {
  local flag="$1"
  local raw="$2"
  local resolved repo_canon
  resolved="$(canonicalize_for_containment "$raw")"
  repo_canon="$(canonicalize_for_containment "$REPO_ROOT")"
  if [[ "$resolved" == "$repo_canon" || "$resolved" == "$repo_canon/"* ]]; then
    echo "ERROR: $flag must point outside the Git repository ($REPO_ROOT): $resolved" >&2
    exit 2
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
  reject_control_newlines "$val"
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

usage() {
  cat <<'EOF'
Usage: scripts/run-controlled-ai-benchmark.sh <SUBCOMMAND> [OPTIONS]

Run reproducible real-AI-API benchmarks using strictly causal, checksummed historical
datasets where the AI model can ONLY retrieve external/market data through QuantVibe's
mandate-scoped Controlled Historical MCP server.

Subcommands:
  validate-dataset   Validate a frozen Controlled Historical Dataset Pack offline
  serve-mcp          Serve the loopback-only HTTP JSON-RPC 2.0 Controlled Historical MCP server
  run-arm            Run 1..N fresh real-AI trials for one desk (short-term-alpha or long-term-player)
  run-paired         Run paired incumbent-vs-candidate real-AI arms on identical frozen MCP data
  replay-transcript  Verify a saved transcript offline (MCP hashes, Stage A/Dexter, 1x/2x math)

Common options (accepts `--flag value` and `--flag=value`):
  --dataset <DIR>            Path to immutable `inputs.sha256`-checksummed dataset pack
  --desk <SLUG>              `short-term-alpha` or `long-term-player`
  --out-dir <DIR>            Fresh output directory OUTSIDE this repository (`run-arm` / `run-paired`)
  --template <SPEC>          Bundled slug or template `.md` path (`run-arm`, `serve-mcp`, `replay-transcript`)
  --before-template <SPEC>   Incumbent template slug or `.md` path (`run-paired`; defaults to desk slug)
  --after-template <SPEC>    Candidate template slug or `.md` path (`run-paired`)
  --baseline-file <FILE>     Optional frozen baseline JSON (e.g. docs/studies/baselines/baseline-2026-12-23.json)
  --transcript <FILE>        Recorded `transcript-*.json` path (`replay-transcript`)
  --as-of <YYYY-MM-DD>       Point-in-time session date (`serve-mcp`)
  --bind <LOOPBACK_IP>       Loopback IP for `serve-mcp` (default: 127.0.0.1)
  --port <PORT>              TCP port for `serve-mcp` (0 = ephemeral)
  --token-env <ENV_VAR>      Env var holding bearer token for `serve-mcp`
  --model <MODEL>            Real AI model ID (default: quant-agent default)
  --openai-base-url <URL>    OpenAI-compatible API base URL (HTTPS remote or loopback HTTP)
  --api-key-env <ENV_VAR>    Env var holding real AI API key (default: OPENAI_API_KEY)
  --temperature <FLOAT>      Sampling temperature in [0.0, 2.0] (default: 0.0; omitted on reasoning models)
  --seed <UINT>              Optional seed for provider reproducibility controls
  --trials <N>               Number of fresh real-AI trials (1..25, default: 1; preserves all trials)
  --max-tool-rounds <N>      Max MCP tool-calling turns per session (1..32, default: 12)
  --timeout-secs <SECS>      Per-request AI HTTP timeout in seconds (default: 120)
  --starting-cash <USD>      Initial portfolio cash >= 1000 (default: 100000)
  --before-source <SHA64>    Incumbent 64-hex strategy fingerprint (`run-paired` trader_evidence bundle)
  --after-source <SHA64>     Candidate 64-hex strategy fingerprint (`run-paired` trader_evidence bundle)
  --attempted-variants <N>   Total variants tried for multiple-testing penalty (`run-paired`)
  --run-id <ID>              Opaque run ID (`run-paired`)
  --verifier-id <ID>         Opaque verifier ID (`run-paired`)
  --workspace-id <ID>        Opaque workspace ID (`run-paired`)
  --json                     Emit clean JSON to stdout
  --allow-cargo-fetch        Omit `--offline` on Cargo if local crate cache is cold
  -h, --help                 Show this help message

Environment:
  OPENAI_API_KEY             Required for `run-arm` and `run-paired` (unless `--api-key-env` overrides)
  AI_BENCHMARK_BIN           Optional explicit path to prebuilt `ai_benchmark` binary
  CARGO_TARGET_DIR           Optional Cargo target dir (defaults to ~/.cache/quant/cargo-target)
  CARGO_BUILD_JOBS           Optional Cargo parallelism (default: 3)

Examples:
  # 1. Validate a frozen controlled historical dataset pack offline
  ./scripts/run-controlled-ai-benchmark.sh validate-dataset --dataset /path/to/frozen-dataset --json

  # 2. Run 3 fresh real-AI trials for short-term-alpha anchored to the frozen incumbent baseline
  OPENAI_API_KEY=... ./scripts/run-controlled-ai-benchmark.sh run-arm \
    --dataset /path/to/frozen-dataset --desk short-term-alpha \
    --template examples/ai_benchmark/fixtures/2026-12-23/system-short-term-alpha.md \
    --baseline-file docs/studies/baselines/baseline-2026-12-23.json \
    --model gpt-4.1-mini --temperature 0.0 --seed 42 --trials 3 \
    --out-dir /path/outside-repo/run-01

  # 3. Audit a recorded transcript byte-for-byte offline (zero network / zero API key)
  ./scripts/run-controlled-ai-benchmark.sh replay-transcript \
    --dataset /path/to/frozen-dataset \
    --template examples/ai_benchmark/fixtures/2026-12-23/system-short-term-alpha.md \
    --transcript /path/outside-repo/run-01/transcript-trial-1.json --json
EOF
}

if (($# == 0)); then
  usage >&2
  exit 2
fi

case "$1" in
  -h|--help)
    usage
    exit 0
    ;;
  validate-dataset|serve-mcp|run-arm|run-paired|replay-transcript)
    SUBCMD="$1"
    shift
    ;;
  *)
    echo "ERROR: unknown subcommand '$1' (expected validate-dataset, serve-mcp, run-arm, run-paired, or replay-transcript)" >&2
    usage >&2
    exit 2
    ;;
esac

DATASET=""
DESK=""
OUT_DIR=""
TEMPLATE=""
BEFORE_TEMPLATE=""
AFTER_TEMPLATE=""
BASELINE_FILE=""
TRANSCRIPT=""
AS_OF=""
BIND_IP=""
PORT=""
TOKEN_ENV=""
MODEL=""
OPENAI_BASE_URL=""
API_KEY_ENV=""
TEMPERATURE=""
SEED=""
TRIALS=""
MAX_TOOL_ROUNDS=""
TIMEOUT_SECS=""
STARTING_CASH=""
BEFORE_SOURCE=""
AFTER_SOURCE=""
ATTEMPTED_VARIANTS=""
RUN_ID=""
VERIFIER_ID=""
WORKSPACE_ID=""
JSON_OUT=0
ALLOW_CARGO_FETCH=0

while (($# > 0)); do
  case "$1" in
    -h|--help)
      usage
      exit 0
      ;;
    --dataset)
      reject_duplicate_str "--dataset" "$DATASET"
      require_two_token_value "--dataset" "${2:-}"
      DATASET="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --dataset=*)
      reject_duplicate_str "--dataset" "$DATASET"
      require_nonempty_value "--dataset" "${1#*=}"
      DATASET="$(anchor_caller_path "${1#*=}")"
      shift
      ;;
    --desk)
      reject_duplicate_str "--desk" "$DESK"
      require_nonflag_value "--desk" "${2:-}"
      DESK="$2"
      shift 2
      ;;
    --desk=*)
      reject_duplicate_str "--desk" "$DESK"
      require_nonflag_value "--desk" "${1#*=}"
      DESK="${1#*=}"
      shift
      ;;
    --out-dir)
      reject_duplicate_str "--out-dir" "$OUT_DIR"
      require_two_token_value "--out-dir" "${2:-}"
      OUT_DIR="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --out-dir=*)
      reject_duplicate_str "--out-dir" "$OUT_DIR"
      require_nonempty_value "--out-dir" "${1#*=}"
      OUT_DIR="$(anchor_caller_path "${1#*=}")"
      shift
      ;;
    --template)
      reject_duplicate_str "--template" "$TEMPLATE"
      require_two_token_value "--template" "${2:-}"
      TEMPLATE="$2"
      shift 2
      ;;
    --template=*)
      reject_duplicate_str "--template" "$TEMPLATE"
      require_nonempty_value "--template" "${1#*=}"
      TEMPLATE="${1#*=}"
      shift
      ;;
    --before-template)
      reject_duplicate_str "--before-template" "$BEFORE_TEMPLATE"
      require_two_token_value "--before-template" "${2:-}"
      BEFORE_TEMPLATE="$2"
      shift 2
      ;;
    --before-template=*)
      reject_duplicate_str "--before-template" "$BEFORE_TEMPLATE"
      require_nonempty_value "--before-template" "${1#*=}"
      BEFORE_TEMPLATE="${1#*=}"
      shift
      ;;
    --after-template)
      reject_duplicate_str "--after-template" "$AFTER_TEMPLATE"
      require_two_token_value "--after-template" "${2:-}"
      AFTER_TEMPLATE="$2"
      shift 2
      ;;
    --after-template=*)
      reject_duplicate_str "--after-template" "$AFTER_TEMPLATE"
      require_nonempty_value "--after-template" "${1#*=}"
      AFTER_TEMPLATE="${1#*=}"
      shift
      ;;
    --baseline-file)
      reject_duplicate_str "--baseline-file" "$BASELINE_FILE"
      require_two_token_value "--baseline-file" "${2:-}"
      BASELINE_FILE="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --baseline-file=*)
      reject_duplicate_str "--baseline-file" "$BASELINE_FILE"
      require_nonempty_value "--baseline-file" "${1#*=}"
      BASELINE_FILE="$(anchor_caller_path "${1#*=}")"
      shift
      ;;
    --transcript)
      reject_duplicate_str "--transcript" "$TRANSCRIPT"
      require_two_token_value "--transcript" "${2:-}"
      TRANSCRIPT="$(anchor_caller_path "$2")"
      shift 2
      ;;
    --transcript=*)
      reject_duplicate_str "--transcript" "$TRANSCRIPT"
      require_nonempty_value "--transcript" "${1#*=}"
      TRANSCRIPT="$(anchor_caller_path "${1#*=}")"
      shift
      ;;
    --as-of)
      reject_duplicate_str "--as-of" "$AS_OF"
      require_nonflag_value "--as-of" "${2:-}"
      AS_OF="$2"
      shift 2
      ;;
    --as-of=*)
      reject_duplicate_str "--as-of" "$AS_OF"
      require_nonflag_value "--as-of" "${1#*=}"
      AS_OF="${1#*=}"
      shift
      ;;
    --bind)
      reject_duplicate_str "--bind" "$BIND_IP"
      require_nonflag_value "--bind" "${2:-}"
      BIND_IP="$2"
      shift 2
      ;;
    --bind=*)
      reject_duplicate_str "--bind" "$BIND_IP"
      require_nonflag_value "--bind" "${1#*=}"
      BIND_IP="${1#*=}"
      shift
      ;;
    --port)
      reject_duplicate_str "--port" "$PORT"
      require_nonflag_value "--port" "${2:-}"
      PORT="$2"
      shift 2
      ;;
    --port=*)
      reject_duplicate_str "--port" "$PORT"
      require_nonflag_value "--port" "${1#*=}"
      PORT="${1#*=}"
      shift
      ;;
    --token-env)
      reject_duplicate_str "--token-env" "$TOKEN_ENV"
      require_nonflag_value "--token-env" "${2:-}"
      TOKEN_ENV="$2"
      shift 2
      ;;
    --token-env=*)
      reject_duplicate_str "--token-env" "$TOKEN_ENV"
      require_nonflag_value "--token-env" "${1#*=}"
      TOKEN_ENV="${1#*=}"
      shift
      ;;
    --model)
      reject_duplicate_str "--model" "$MODEL"
      require_nonflag_value "--model" "${2:-}"
      MODEL="$2"
      shift 2
      ;;
    --model=*)
      reject_duplicate_str "--model" "$MODEL"
      require_nonflag_value "--model" "${1#*=}"
      MODEL="${1#*=}"
      shift
      ;;
    --openai-base-url)
      reject_duplicate_str "--openai-base-url" "$OPENAI_BASE_URL"
      require_nonflag_value "--openai-base-url" "${2:-}"
      OPENAI_BASE_URL="$2"
      shift 2
      ;;
    --openai-base-url=*)
      reject_duplicate_str "--openai-base-url" "$OPENAI_BASE_URL"
      require_nonflag_value "--openai-base-url" "${1#*=}"
      OPENAI_BASE_URL="${1#*=}"
      shift
      ;;
    --api-key-env)
      reject_duplicate_str "--api-key-env" "$API_KEY_ENV"
      require_nonflag_value "--api-key-env" "${2:-}"
      API_KEY_ENV="$2"
      shift 2
      ;;
    --api-key-env=*)
      reject_duplicate_str "--api-key-env" "$API_KEY_ENV"
      require_nonflag_value "--api-key-env" "${1#*=}"
      API_KEY_ENV="${1#*=}"
      shift
      ;;
    --temperature)
      reject_duplicate_str "--temperature" "$TEMPERATURE"
      require_nonflag_value "--temperature" "${2:-}"
      TEMPERATURE="$2"
      shift 2
      ;;
    --temperature=*)
      reject_duplicate_str "--temperature" "$TEMPERATURE"
      require_nonflag_value "--temperature" "${1#*=}"
      TEMPERATURE="${1#*=}"
      shift
      ;;
    --seed)
      reject_duplicate_str "--seed" "$SEED"
      require_nonflag_value "--seed" "${2:-}"
      SEED="$2"
      shift 2
      ;;
    --seed=*)
      reject_duplicate_str "--seed" "$SEED"
      require_nonflag_value "--seed" "${1#*=}"
      SEED="${1#*=}"
      shift
      ;;
    --trials)
      reject_duplicate_str "--trials" "$TRIALS"
      require_nonflag_value "--trials" "${2:-}"
      TRIALS="$2"
      shift 2
      ;;
    --trials=*)
      reject_duplicate_str "--trials" "$TRIALS"
      require_nonflag_value "--trials" "${1#*=}"
      TRIALS="${1#*=}"
      shift
      ;;
    --max-tool-rounds)
      reject_duplicate_str "--max-tool-rounds" "$MAX_TOOL_ROUNDS"
      require_nonflag_value "--max-tool-rounds" "${2:-}"
      MAX_TOOL_ROUNDS="$2"
      shift 2
      ;;
    --max-tool-rounds=*)
      reject_duplicate_str "--max-tool-rounds" "$MAX_TOOL_ROUNDS"
      require_nonflag_value "--max-tool-rounds" "${1#*=}"
      MAX_TOOL_ROUNDS="${1#*=}"
      shift
      ;;
    --timeout-secs)
      reject_duplicate_str "--timeout-secs" "$TIMEOUT_SECS"
      require_nonflag_value "--timeout-secs" "${2:-}"
      TIMEOUT_SECS="$2"
      shift 2
      ;;
    --timeout-secs=*)
      reject_duplicate_str "--timeout-secs" "$TIMEOUT_SECS"
      require_nonflag_value "--timeout-secs" "${1#*=}"
      TIMEOUT_SECS="${1#*=}"
      shift
      ;;
    --starting-cash)
      reject_duplicate_str "--starting-cash" "$STARTING_CASH"
      require_nonflag_value "--starting-cash" "${2:-}"
      STARTING_CASH="$2"
      shift 2
      ;;
    --starting-cash=*)
      reject_duplicate_str "--starting-cash" "$STARTING_CASH"
      require_nonflag_value "--starting-cash" "${1#*=}"
      STARTING_CASH="${1#*=}"
      shift
      ;;
    --before-source)
      reject_duplicate_str "--before-source" "$BEFORE_SOURCE"
      require_nonflag_value "--before-source" "${2:-}"
      BEFORE_SOURCE="$2"
      shift 2
      ;;
    --before-source=*)
      reject_duplicate_str "--before-source" "$BEFORE_SOURCE"
      require_nonflag_value "--before-source" "${1#*=}"
      BEFORE_SOURCE="${1#*=}"
      shift
      ;;
    --after-source)
      reject_duplicate_str "--after-source" "$AFTER_SOURCE"
      require_nonflag_value "--after-source" "${2:-}"
      AFTER_SOURCE="$2"
      shift 2
      ;;
    --after-source=*)
      reject_duplicate_str "--after-source" "$AFTER_SOURCE"
      require_nonflag_value "--after-source" "${1#*=}"
      AFTER_SOURCE="${1#*=}"
      shift
      ;;
    --attempted-variants)
      reject_duplicate_str "--attempted-variants" "$ATTEMPTED_VARIANTS"
      require_nonflag_value "--attempted-variants" "${2:-}"
      ATTEMPTED_VARIANTS="$2"
      shift 2
      ;;
    --attempted-variants=*)
      reject_duplicate_str "--attempted-variants" "$ATTEMPTED_VARIANTS"
      require_nonflag_value "--attempted-variants" "${1#*=}"
      ATTEMPTED_VARIANTS="${1#*=}"
      shift
      ;;
    --run-id)
      reject_duplicate_str "--run-id" "$RUN_ID"
      require_nonflag_value "--run-id" "${2:-}"
      RUN_ID="$2"
      shift 2
      ;;
    --run-id=*)
      reject_duplicate_str "--run-id" "$RUN_ID"
      require_nonflag_value "--run-id" "${1#*=}"
      RUN_ID="${1#*=}"
      shift
      ;;
    --verifier-id)
      reject_duplicate_str "--verifier-id" "$VERIFIER_ID"
      require_nonflag_value "--verifier-id" "${2:-}"
      VERIFIER_ID="$2"
      shift 2
      ;;
    --verifier-id=*)
      reject_duplicate_str "--verifier-id" "$VERIFIER_ID"
      require_nonflag_value "--verifier-id" "${1#*=}"
      VERIFIER_ID="${1#*=}"
      shift
      ;;
    --workspace-id)
      reject_duplicate_str "--workspace-id" "$WORKSPACE_ID"
      require_nonflag_value "--workspace-id" "${2:-}"
      WORKSPACE_ID="$2"
      shift 2
      ;;
    --workspace-id=*)
      reject_duplicate_str "--workspace-id" "$WORKSPACE_ID"
      require_nonflag_value "--workspace-id" "${1#*=}"
      WORKSPACE_ID="${1#*=}"
      shift
      ;;
    --json)
      reject_duplicate_bool "--json" "$JSON_OUT"
      JSON_OUT=1
      shift
      ;;
    --allow-cargo-fetch)
      reject_duplicate_bool "--allow-cargo-fetch" "$ALLOW_CARGO_FETCH"
      ALLOW_CARGO_FETCH=1
      shift
      ;;
    *)
      echo "ERROR: unknown option '$1'" >&2
      usage >&2
      exit 2
      ;;
  esac
done

anchor_template_spec() {
  local flag="$1"
  local spec="$2"
  reject_control_newlines "$spec"
  local trimmed="${spec#"${spec%%[![:space:]]*}"}"
  trimmed="${trimmed%"${trimmed##*[![:space:]]}"}"
  if [[ -z "$trimmed" ]]; then
    echo "ERROR: $flag requires a non-empty value" >&2
    exit 2
  fi
  if [[ "$trimmed" == *.md || "$trimmed" == */* || "$trimmed" == *\\* ]]; then
    anchor_caller_path "$trimmed"
  else
    require_nonflag_value "$flag" "$trimmed"
    printf '%s\n' "$trimmed"
  fi
}

disallow_option() {
  local subcmd="$1"
  local flag="$2"
  local val="$3"
  if [[ -n "$val" ]]; then
    echo "ERROR: $flag is not valid for subcommand '$subcmd'" >&2
    exit 2
  fi
}

append_opt_if_set() {
  local flag="$1"
  local val="$2"
  if [[ -n "$val" ]]; then
    ARGS+=("$flag" "$val")
  fi
}

if [[ -z "$DATASET" ]]; then
  echo "ERROR: --dataset <DIR> is required" >&2
  exit 2
fi

if [[ -n "$OUT_DIR" ]]; then
  ensure_outside_repo "--out-dir" "$OUT_DIR"
fi

if [[ -n "$TEMPLATE" ]]; then
  TEMPLATE="$(anchor_template_spec "--template" "$TEMPLATE")"
fi
if [[ -n "$BEFORE_TEMPLATE" ]]; then
  BEFORE_TEMPLATE="$(anchor_template_spec "--before-template" "$BEFORE_TEMPLATE")"
fi
if [[ -n "$AFTER_TEMPLATE" ]]; then
  AFTER_TEMPLATE="$(anchor_template_spec "--after-template" "$AFTER_TEMPLATE")"
fi

ARGS=("$SUBCMD" --dataset "$DATASET")
case "$SUBCMD" in
  validate-dataset)
    disallow_option "$SUBCMD" "--desk" "$DESK"
    disallow_option "$SUBCMD" "--out-dir" "$OUT_DIR"
    disallow_option "$SUBCMD" "--template" "$TEMPLATE"
    disallow_option "$SUBCMD" "--before-template" "$BEFORE_TEMPLATE"
    disallow_option "$SUBCMD" "--after-template" "$AFTER_TEMPLATE"
    disallow_option "$SUBCMD" "--baseline-file" "$BASELINE_FILE"
    disallow_option "$SUBCMD" "--transcript" "$TRANSCRIPT"
    disallow_option "$SUBCMD" "--as-of" "$AS_OF"
    disallow_option "$SUBCMD" "--bind" "$BIND_IP"
    disallow_option "$SUBCMD" "--port" "$PORT"
    disallow_option "$SUBCMD" "--token-env" "$TOKEN_ENV"
    disallow_option "$SUBCMD" "--model" "$MODEL"
    disallow_option "$SUBCMD" "--openai-base-url" "$OPENAI_BASE_URL"
    disallow_option "$SUBCMD" "--api-key-env" "$API_KEY_ENV"
    disallow_option "$SUBCMD" "--temperature" "$TEMPERATURE"
    disallow_option "$SUBCMD" "--seed" "$SEED"
    disallow_option "$SUBCMD" "--trials" "$TRIALS"
    disallow_option "$SUBCMD" "--max-tool-rounds" "$MAX_TOOL_ROUNDS"
    disallow_option "$SUBCMD" "--timeout-secs" "$TIMEOUT_SECS"
    disallow_option "$SUBCMD" "--starting-cash" "$STARTING_CASH"
    disallow_option "$SUBCMD" "--before-source" "$BEFORE_SOURCE"
    disallow_option "$SUBCMD" "--after-source" "$AFTER_SOURCE"
    disallow_option "$SUBCMD" "--attempted-variants" "$ATTEMPTED_VARIANTS"
    disallow_option "$SUBCMD" "--run-id" "$RUN_ID"
    disallow_option "$SUBCMD" "--verifier-id" "$VERIFIER_ID"
    disallow_option "$SUBCMD" "--workspace-id" "$WORKSPACE_ID"
    ;;
  serve-mcp)
    disallow_option "$SUBCMD" "--out-dir" "$OUT_DIR"
    disallow_option "$SUBCMD" "--before-template" "$BEFORE_TEMPLATE"
    disallow_option "$SUBCMD" "--after-template" "$AFTER_TEMPLATE"
    disallow_option "$SUBCMD" "--baseline-file" "$BASELINE_FILE"
    disallow_option "$SUBCMD" "--transcript" "$TRANSCRIPT"
    disallow_option "$SUBCMD" "--model" "$MODEL"
    disallow_option "$SUBCMD" "--openai-base-url" "$OPENAI_BASE_URL"
    disallow_option "$SUBCMD" "--api-key-env" "$API_KEY_ENV"
    disallow_option "$SUBCMD" "--temperature" "$TEMPERATURE"
    disallow_option "$SUBCMD" "--seed" "$SEED"
    disallow_option "$SUBCMD" "--trials" "$TRIALS"
    disallow_option "$SUBCMD" "--max-tool-rounds" "$MAX_TOOL_ROUNDS"
    disallow_option "$SUBCMD" "--timeout-secs" "$TIMEOUT_SECS"
    disallow_option "$SUBCMD" "--starting-cash" "$STARTING_CASH"
    disallow_option "$SUBCMD" "--before-source" "$BEFORE_SOURCE"
    disallow_option "$SUBCMD" "--after-source" "$AFTER_SOURCE"
    disallow_option "$SUBCMD" "--attempted-variants" "$ATTEMPTED_VARIANTS"
    disallow_option "$SUBCMD" "--run-id" "$RUN_ID"
    disallow_option "$SUBCMD" "--verifier-id" "$VERIFIER_ID"
    disallow_option "$SUBCMD" "--workspace-id" "$WORKSPACE_ID"
    [[ -n "$DESK" ]] || { echo "ERROR: serve-mcp requires --desk" >&2; exit 2; }
    [[ -n "$AS_OF" ]] || { echo "ERROR: serve-mcp requires --as-of YYYY-MM-DD" >&2; exit 2; }
    ARGS+=(--desk "$DESK" --as-of "$AS_OF")
    append_opt_if_set "--template" "$TEMPLATE"
    append_opt_if_set "--bind" "$BIND_IP"
    append_opt_if_set "--port" "$PORT"
    append_opt_if_set "--token-env" "$TOKEN_ENV"
    ;;
  run-arm)
    disallow_option "$SUBCMD" "--before-template" "$BEFORE_TEMPLATE"
    disallow_option "$SUBCMD" "--after-template" "$AFTER_TEMPLATE"
    disallow_option "$SUBCMD" "--transcript" "$TRANSCRIPT"
    disallow_option "$SUBCMD" "--as-of" "$AS_OF"
    disallow_option "$SUBCMD" "--bind" "$BIND_IP"
    disallow_option "$SUBCMD" "--port" "$PORT"
    disallow_option "$SUBCMD" "--token-env" "$TOKEN_ENV"
    disallow_option "$SUBCMD" "--before-source" "$BEFORE_SOURCE"
    disallow_option "$SUBCMD" "--after-source" "$AFTER_SOURCE"
    disallow_option "$SUBCMD" "--attempted-variants" "$ATTEMPTED_VARIANTS"
    disallow_option "$SUBCMD" "--run-id" "$RUN_ID"
    disallow_option "$SUBCMD" "--verifier-id" "$VERIFIER_ID"
    disallow_option "$SUBCMD" "--workspace-id" "$WORKSPACE_ID"
    [[ -n "$DESK" ]] || { echo "ERROR: run-arm requires --desk" >&2; exit 2; }
    [[ -n "$OUT_DIR" ]] || { echo "ERROR: run-arm requires --out-dir <DIR_OUTSIDE_REPO>" >&2; exit 2; }
    ARGS+=(--desk "$DESK" --out-dir "$OUT_DIR")
    append_opt_if_set "--template" "$TEMPLATE"
    append_opt_if_set "--baseline-file" "$BASELINE_FILE"
    append_opt_if_set "--model" "$MODEL"
    append_opt_if_set "--openai-base-url" "$OPENAI_BASE_URL"
    append_opt_if_set "--api-key-env" "$API_KEY_ENV"
    append_opt_if_set "--temperature" "$TEMPERATURE"
    append_opt_if_set "--seed" "$SEED"
    append_opt_if_set "--trials" "$TRIALS"
    append_opt_if_set "--max-tool-rounds" "$MAX_TOOL_ROUNDS"
    append_opt_if_set "--timeout-secs" "$TIMEOUT_SECS"
    append_opt_if_set "--starting-cash" "$STARTING_CASH"
    ;;
  run-paired)
    disallow_option "$SUBCMD" "--template" "$TEMPLATE"
    disallow_option "$SUBCMD" "--transcript" "$TRANSCRIPT"
    disallow_option "$SUBCMD" "--as-of" "$AS_OF"
    disallow_option "$SUBCMD" "--bind" "$BIND_IP"
    disallow_option "$SUBCMD" "--port" "$PORT"
    disallow_option "$SUBCMD" "--token-env" "$TOKEN_ENV"
    [[ -n "$DESK" ]] || { echo "ERROR: run-paired requires --desk" >&2; exit 2; }
    [[ -n "$AFTER_TEMPLATE" ]] || { echo "ERROR: run-paired requires --after-template" >&2; exit 2; }
    [[ -n "$OUT_DIR" ]] || { echo "ERROR: run-paired requires --out-dir <DIR_OUTSIDE_REPO>" >&2; exit 2; }
    ARGS+=(--desk "$DESK" --after-template "$AFTER_TEMPLATE" --out-dir "$OUT_DIR")
    append_opt_if_set "--before-template" "$BEFORE_TEMPLATE"
    append_opt_if_set "--baseline-file" "$BASELINE_FILE"
    append_opt_if_set "--model" "$MODEL"
    append_opt_if_set "--openai-base-url" "$OPENAI_BASE_URL"
    append_opt_if_set "--api-key-env" "$API_KEY_ENV"
    append_opt_if_set "--temperature" "$TEMPERATURE"
    append_opt_if_set "--seed" "$SEED"
    append_opt_if_set "--trials" "$TRIALS"
    append_opt_if_set "--max-tool-rounds" "$MAX_TOOL_ROUNDS"
    append_opt_if_set "--timeout-secs" "$TIMEOUT_SECS"
    append_opt_if_set "--starting-cash" "$STARTING_CASH"
    append_opt_if_set "--before-source" "$BEFORE_SOURCE"
    append_opt_if_set "--after-source" "$AFTER_SOURCE"
    append_opt_if_set "--attempted-variants" "$ATTEMPTED_VARIANTS"
    append_opt_if_set "--run-id" "$RUN_ID"
    append_opt_if_set "--verifier-id" "$VERIFIER_ID"
    append_opt_if_set "--workspace-id" "$WORKSPACE_ID"
    ;;
  replay-transcript)
    disallow_option "$SUBCMD" "--desk" "$DESK"
    disallow_option "$SUBCMD" "--out-dir" "$OUT_DIR"
    disallow_option "$SUBCMD" "--before-template" "$BEFORE_TEMPLATE"
    disallow_option "$SUBCMD" "--after-template" "$AFTER_TEMPLATE"
    disallow_option "$SUBCMD" "--baseline-file" "$BASELINE_FILE"
    disallow_option "$SUBCMD" "--as-of" "$AS_OF"
    disallow_option "$SUBCMD" "--bind" "$BIND_IP"
    disallow_option "$SUBCMD" "--port" "$PORT"
    disallow_option "$SUBCMD" "--token-env" "$TOKEN_ENV"
    disallow_option "$SUBCMD" "--model" "$MODEL"
    disallow_option "$SUBCMD" "--openai-base-url" "$OPENAI_BASE_URL"
    disallow_option "$SUBCMD" "--api-key-env" "$API_KEY_ENV"
    disallow_option "$SUBCMD" "--temperature" "$TEMPERATURE"
    disallow_option "$SUBCMD" "--seed" "$SEED"
    disallow_option "$SUBCMD" "--trials" "$TRIALS"
    disallow_option "$SUBCMD" "--max-tool-rounds" "$MAX_TOOL_ROUNDS"
    disallow_option "$SUBCMD" "--timeout-secs" "$TIMEOUT_SECS"
    disallow_option "$SUBCMD" "--starting-cash" "$STARTING_CASH"
    disallow_option "$SUBCMD" "--before-source" "$BEFORE_SOURCE"
    disallow_option "$SUBCMD" "--after-source" "$AFTER_SOURCE"
    disallow_option "$SUBCMD" "--attempted-variants" "$ATTEMPTED_VARIANTS"
    disallow_option "$SUBCMD" "--run-id" "$RUN_ID"
    disallow_option "$SUBCMD" "--verifier-id" "$VERIFIER_ID"
    disallow_option "$SUBCMD" "--workspace-id" "$WORKSPACE_ID"
    [[ -n "$TRANSCRIPT" ]] || { echo "ERROR: replay-transcript requires --transcript <FILE>" >&2; exit 2; }
    ARGS+=(--transcript "$TRANSCRIPT")
    append_opt_if_set "--template" "$TEMPLATE"
    ;;
esac

if ((JSON_OUT == 1)); then
  ARGS+=(--json)
fi

if [[ -n "${AI_BENCHMARK_BIN:-}" ]]; then
  BIN_PATH="$(validate_bin_override "AI_BENCHMARK_BIN" "$AI_BENCHMARK_BIN")"
  cd -- "$REPO_ROOT"
  exec -- "$BIN_PATH" "${ARGS[@]}"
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
mkdir -p -- "$CARGO_TARGET_DIR"

CARGO_FLAGS=(run --quiet --locked)
if ((ALLOW_CARGO_FETCH == 0)); then
  CARGO_FLAGS+=(--offline)
fi
CARGO_FLAGS+=(--example ai_benchmark --)

cd -- "$REPO_ROOT"
exec -- cargo "${CARGO_FLAGS[@]}" "${ARGS[@]}"
