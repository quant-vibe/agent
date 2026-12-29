# Strategy Benchmark Quickstart (For Developers & Coding Agents)

This 4-step workflow gives any developer or coding agent (Codex, ACP agents, etc.) a single, repeatable path from raw historical OHLCV bars to:
1. A strictly causal paired walk-forward backtest (`Incumbent` vs `Candidate` vs `SPY` at `1x` and `2x` friction + 21-day block bootstrap),
2. Schema-verified `quant-agent benchmark --input` grading,
3. A checksummed `controlled-mcp-dataset-v1` pack for real-AI paired trials (`./scripts/run-controlled-ai-benchmark.sh`), and
4. Passing repository study ledger & CI gates (`./scripts/verify-trader-benchmarks.sh`).

> **Golden Rule:** Keep private historical market datasets and benchmark output folders **outside the Git repository** (for example under `${XDG_CACHE_HOME:-$HOME/.cache}/quant/benchmarks/`). Never commit raw market feeds or unverified claims.

---

## Step 0: Verify the End-to-End Benchmark Harness Works

Run the self-contained compiled E2E test (builds a sample OHLCV universe in a temp dir, runs `strategy_benchmark build-dataset` -> `ai_benchmark validate-dataset`, and runs `strategy_benchmark walk-forward` -> `quant-agent benchmark --input`):

```bash
./scripts/benchmark-strategy.sh e2e
```

Inspect [`tests/strategy_benchmark_e2e.rs`](../tests/strategy_benchmark_e2e.rs) for the exact CLI flags and JSON contracts.

---

## Step 1: Prepare a Directory of Daily OHLCV JSON Bars

Place one `<SYMBOL>.json` file per ticker (must include `SPY.json` plus at least one tradeable equity) in a directory outside the repo (e.g. `$HOME/.cache/quant/benchmarks/bars/`). Both JSON array and `{"bars": [...]}` formats are accepted:

```json
[
  { "date": "2025-01-02", "open": 585.10, "high": 588.40, "low": 583.20, "close": 586.90, "volume": 42000000 }
]
```

Only valid XNYS trading sessions are admitted; weekends and NYSE holidays are filtered deterministically.

---

## Step 2: Run the Causal Paired Walk-Forward & Grade with `quant-agent benchmark`

Compare the incumbent (`6×10%`, static `-8% SL / +18% TP`, no SPY ballast, no loss cooldown) against a candidate parameter set under strict `close(t-1) -> open(t)` execution, adverse gap-through stop fills, and `1x` / `2x` transaction costs:

```bash
OUT_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/quant/benchmarks/wf-$(date -u +%Y%m%dT%H%M%SZ)"

./scripts/benchmark-strategy.sh walk-forward \
  --bars-dir "${XDG_CACHE_HOME:-$HOME/.cache}/quant/benchmarks/bars" \
  --slots 6 \
  --weight-pct 0.15 \
  --stop-loss-pct 0.08 \
  --take-profit-pct 0.18 \
  --spy-ballast true \
  --loss-cooldown-losses 2 \
  --cost-bps 10 \
  --bootstrap-reps 1000 \
  --out-dir "$OUT_DIR"
```

Grade the emitted return series directly with the offline CLI verifier:

```bash
cargo run --offline --locked --bin quant-agent -- \
  benchmark --input "$OUT_DIR/benchmark-input-candidate.json" --json
```

---

## Step 3: Build a Frozen `controlled-mcp-dataset-v1` Pack & Run Real-AI Paired Trials

Convert the same OHLCV bar directory into a checksummed, strictly causal dataset pack (`manifest.json`, `spy.json`, `bars/<SYM>.json`, `snapshots/<DATE>.json`, sorted `inputs.sha256`):

```bash
DATASET_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/quant/benchmarks/ds-$(date -u +%Y%m%dT%H%M%SZ)"

./scripts/benchmark-strategy.sh build-dataset \
  --bars-dir "${XDG_CACHE_HOME:-$HOME/.cache}/quant/benchmarks/bars" \
  --out-dir "$DATASET_DIR" \
  --dataset-id my-study-v1 \
  --max-sessions 65

# Verify causal bounds & SHA-256 manifest strictly offline:
./scripts/run-controlled-ai-benchmark.sh validate-dataset \
  --dataset "$DATASET_DIR" --json
```

Now run real-AI paired trials against the frozen incumbent baseline (or replay saved transcripts strictly offline):

```bash
PAIRED_OUT="${XDG_CACHE_HOME:-$HOME/.cache}/quant/benchmarks/paired-$(date -u +%Y%m%dT%H%M%SZ)"

OPENAI_API_KEY=... ./scripts/run-controlled-ai-benchmark.sh run-paired \
  --dataset "$DATASET_DIR" \
  --desk short-term-alpha \
  --before-template system-short-term-alpha \
  --after-template /path/to/candidate-template.md \
  --baseline-file docs/studies/baselines/baseline-2026-12-23.json \
  --model gpt-4.1-mini --temperature 0.0 --seed 42 --trials 3 \
  --out-dir "$PAIRED_OUT"
```

See [docs/controlled-ai-benchmark.md](controlled-ai-benchmark.md) for loopback MCP server (`serve-mcp`), transcript replay (`replay-transcript`), and replication receipt generation.

---

## Step 4: Record the Study in the Ledger & Run All Offline CI Checks

Whenever you modify `src/` or `templates/` in a way that changes the strategy fingerprint:

1. Compute the new fingerprint after staging your code edits:
   ```bash
   cargo run --offline --locked --example trader_evidence -- fingerprint
   ```
2. Append one `short_term` row and one `long_term` row to [`docs/studies/ledger.json`](studies/ledger.json) referencing exact `--lib` regression test names.
3. Regenerate the README table:
   ```bash
   cargo run --offline --locked --example trader_evidence -- render
   ```
   and replace the block between `<!-- trader-studies:begin -->` and `<!-- trader-studies:end -->` in [`README.md`](../README.md).
4. Run the full offline verification suite:
   ```bash
   ./scripts/verify-trader-benchmarks.sh
   ```
