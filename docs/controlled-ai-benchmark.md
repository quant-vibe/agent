# Controlled Historical MCP Real-AI Benchmark (`ai_benchmark`)

This harness runs **real AI API** evaluations (`OPENAI_API_KEY` against an OpenAI-compatible `/chat/completions` endpoint, or an external MCP client connected to our local loopback HTTP MCP server) while enforcing two strict reproducibility invariants:

1. **Controlled MCP-only data access:** The AI receives only its strategy template, risk limits, portfolio cash/positions, universe ticker list, and the point-in-time `as_of_session` clock. Every market quote, candlestick, ground-truth pack, tactical/value desk card, option chain, and point-in-time news item must be retrieved through QuantVibe's read-only, mandate-scoped Controlled Historical MCP tools (`quantvibe_*`, authorized via `omni-policy` Cedar). Web search, live broker endpoints, and unpermitted/opposite-desk tools are blocked.
2. **Immutable, strictly causal historical data:** All MCP tool calls read exclusively from a private `inputs.sha256`-checksummed **Controlled Historical Dataset Pack** sliced strictly to `date <= as_of_session` and `timestamp <= as_of_utc`. Orders decided at `decision_session` close execute deterministically at **next-session open** (`fill_session` open) under **1× and 2×** explicit transaction friction schedules (commission, spread, and slippage—short-borrow fees and margin carry interest are not modeled in `CostSchedule`), after passing **MCP provenance**, **Stage A hard risk**, **Mandate entry vetoes**, and **Dexter `<= 1.0%` numerical grounding**.

> **Research discipline:** Replaying a saved transcript (`replay-transcript`) deterministically verifies that the frozen dataset, every Controlled Historical MCP response (`response_sha256`), risk/grounding validation, fills, `decision_sha256`, and 1×/2× benchmark returns match byte for byte. Per [the reproducibility contract](reproducibility.md#stochastic-agents-and-historical-integrity), transcript replay audits MCP determinism and downstream accounting—it does **not** prove that a stochastic LLM will regenerate the same decisions. Always run multiple fresh inference trials (`--trials N`), retain all trials without cherry-picking, report dispersion, and keep results `approval: "unproven"` (`eligible_for_promotion: false`) until full paired OOS, independent replication, five reviews, and external approval pass.

---

## Frozen Controlled Dataset Pack Format

Store frozen dataset packs **outside the Git repository** (never commit private market feeds). Every regular file inside `<DATASET_DIR>` (except `inputs.sha256` itself) must be listed in a sorted, LF-terminated `inputs.sha256` with zero unlisted files and zero symlinks:

```text
<DATASET_DIR>/
├── inputs.sha256               # sorted `sha256sum` lines covering every file below
├── manifest.json               # schema_version = "controlled-mcp-dataset-v1", universe, sessions, anchor_session, cost_schedule
├── spy.json                    # frozen SPY total_return daily series matching `sessions`
├── bars/
│   └── <SYMBOL>.json           # strictly ascending OHLCV bars covering lookback + anchor_session + all sessions
└── snapshots/
    └── <YYYY-MM-DD>.json       # point-in-time quotes, ground_truth, desk_cards, tactical_cards, opportunities, options_chains, news (all <= cutoff)
```

Validate any dataset pack strictly offline before running an AI benchmark:

```sh
./scripts/run-controlled-ai-benchmark.sh validate-dataset \
  --dataset /path/outside-repo/frozen-dataset --json
```

---

## Running a Real-AI Controlled MCP Benchmark

### 1. Single-arm multi-trial run anchored to the frozen incumbent baseline

```sh
OPENAI_API_KEY=... ./scripts/run-controlled-ai-benchmark.sh run-arm \
  --dataset /path/outside-repo/frozen-dataset \
  --desk short-term-alpha \
  --template examples/ai_benchmark/fixtures/2026-12-23/system-short-term-alpha.md \
  --baseline-file docs/studies/baselines/baseline-2026-12-23.json \
  --model gpt-4.1-mini \
  --temperature 0.0 \
  --seed 42 \
  --trials 3 \
  --out-dir /path/outside-repo/bench-short-term-01
```

- Fails closed if `OPENAI_API_KEY` is missing/invalid, if `--out-dir` already exists or resides inside the repo, or if the incumbent template SHA-256 differs from `--baseline-file`.
- Writes mode `0700` output directory with mode `0600` artifacts: `transcript-trial-*.json`, `benchmark-input.json`, `trace.json`, `summary.json` (with min/median/mean/max/std_dev dispersion and exact trace match rate across all trials), and `run.sha256`.

### 2. Paired incumbent-vs-candidate run (`trader_evidence`-compatible bundle)

```sh
OPENAI_API_KEY=... ./scripts/run-controlled-ai-benchmark.sh run-paired \
  --dataset /path/outside-repo/frozen-dataset \
  --desk short-term-alpha \
  --before-template examples/ai_benchmark/fixtures/2026-12-23/system-short-term-alpha.md \
  --after-template /path/to/candidate-short-term.md \
  --baseline-file docs/studies/baselines/baseline-2026-12-23.json \
  --before-source 698382d30c264c6d6ef5a342f206ff9a0297f78f531d468622f76e31a6a88f01 \
  --after-source <CANDIDATE_STRATEGY_FINGERPRINT_64_HEX> \
  --run-id run-01 --verifier-id verifier-a --workspace-id clean-ws-a \
  --model gpt-4.1-mini --temperature 0.0 --seed 42 --trials 3 \
  --out-dir /path/outside-repo/paired-run-01
```

When `--before-source` and `--after-source` are provided (with `--before-source` matching `incumbent.strategy_fingerprint` whenever `--baseline-file` is also supplied) **and** every trial in each arm agrees deterministically (`decision_trace_exact_match_rate == 1.0`), `run-paired` emits `study.json`, `before.json`, `after.json`, and `execution.json` matching [`trader_evidence`](trader-research.md) (`trader_evidence_bundle_emitted: true`). You can then emit a clean JSON receipt directly via:

```sh
./scripts/verify-trader-benchmarks.sh --skip-default-checks \
  --receipt-run-dir /path/outside-repo/paired-run-01 \
  --receipt-inputs /path/outside-repo/frozen-dataset > /path/outside-repo/receipt-01.json
```

If multi-trial outputs diverge (`decision_trace_exact_match_rate < 1.0`), all trial transcripts and dispersion stats are still retained in `summary.json` and `run.sha256`, while `study.json`/`execution.json`/`before.json`/`after.json` are withheld (`trader_evidence_bundle_emitted: false`) so non-deterministic Trial-1-only runs cannot enter the deterministic receipt pipeline.

### 3. Deterministic offline transcript & MCP audit

```sh
./scripts/run-controlled-ai-benchmark.sh replay-transcript \
  --dataset /path/outside-repo/frozen-dataset \
  --template examples/ai_benchmark/fixtures/2026-12-23/system-short-term-alpha.md \
  --transcript /path/outside-repo/bench-short-term-01/transcript-trial-1.json \
  --json
```

Pass `--template /path/to/candidate-short-term.md` when replaying a transcript generated from a non-bundled candidate template file. Zero network calls and zero API keys required. Re-verifies `inputs.sha256`, re-executes every recorded MCP tool call against a fresh causal `ControlledMcpServer`, asserts exact `response_sha256` match, and re-runs all risk/grounding/execution/full-field/1×/2× benchmark checks.

### 4. Standalone loopback HTTP Controlled Historical MCP server (for external MCP clients)

```sh
CONTROLLED_MCP_TOKEN="$(openssl rand -hex 24)" \
./scripts/run-controlled-ai-benchmark.sh serve-mcp \
  --dataset /path/outside-repo/frozen-dataset \
  --desk long-term-player \
  --as-of 2026-01-05 \
  --token-env CONTROLLED_MCP_TOKEN \
  --json
```

Binds strictly to loopback (`127.0.0.1` / `::1`), requires constant-time `Authorization: Bearer <token>`, serves `POST /api/v1/platform/mcp` (JSON-RPC 2.0) and `GET /healthz`, and refuses any non-loopback address fail-closed.
