#!/usr/bin/env bash
# Single-entrypoint strategy benchmark wrapper for developers and coding agents.
# Wraps the compiled Rust `strategy_benchmark` example, `quant-agent benchmark`,
# and `ai_benchmark` without ad-hoc scripts or network calls.
set -euo pipefail

SCRIPT_DIR="$(cd -P -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd -P -- "$SCRIPT_DIR/.." && pwd -P)"

export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/quant/cargo-target-agent}"

usage() {
  cat <<'EOF'
Usage: scripts/benchmark-strategy.sh <subcommand> [options]

Subcommands:
  walk-forward [args...]   Run a strictly causal (close t -> open t+1, 1x & 2x friction,
                           21-day block bootstrap) Incumbent vs Candidate vs SPY paired
                           walk-forward over a directory of `<SYMBOL>.json` OHLCV bars.
                           Example:
                             ./scripts/benchmark-strategy.sh walk-forward \
                               --bars-dir /path/to/bars --out-dir /path/outside-repo/wf-01

  build-dataset [args...]  Build an immutable, `inputs.sha256`-checksummed
                           `controlled-mcp-dataset-v1` dataset pack from `<SYMBOL>.json`
                           OHLCV bars for `./scripts/run-controlled-ai-benchmark.sh`.
                           Example:
                             ./scripts/benchmark-strategy.sh build-dataset \
                               --bars-dir /path/to/bars --out-dir /path/outside-repo/ds-01

  e2e                      Run the compiled end-to-end benchmark workflow test
                           (`strategy_benchmark` -> `ai_benchmark validate-dataset` +
                           `quant-agent benchmark --input`).

  --help | -h | help       Show this help message.

See docs/benchmark-quickstart.md for the complete step-by-step agent guide.
EOF
}

if [[ $# -eq 0 ]]; then
  usage
  exit 0
fi

subcmd="$1"
shift

case "$subcmd" in
  -h|--help|help)
    usage
    exit 0
    ;;
  walk-forward)
    exec cargo run --manifest-path "$REPO_ROOT/Cargo.toml" --offline --locked -j 8 \
      --example strategy_benchmark -- walk-forward "$@"
    ;;
  build-dataset)
    exec cargo run --manifest-path "$REPO_ROOT/Cargo.toml" --offline --locked -j 8 \
      --example strategy_benchmark -- build-dataset "$@"
    ;;
  e2e)
    cargo build --manifest-path "$REPO_ROOT/Cargo.toml" --offline --locked -j 8 \
      --bin quant-agent --example strategy_benchmark --example ai_benchmark
    exec cargo test --manifest-path "$REPO_ROOT/Cargo.toml" --offline --locked -j 8 \
      --test strategy_benchmark_e2e "$@"
    ;;
  *)
    echo "ERROR: unknown subcommand '$subcmd' (run with --help)" >&2
    exit 2
    ;;
esac
