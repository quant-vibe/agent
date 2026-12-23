# QuantVibe Local Agent Skill (`SKILL.md`)

Use this skill whenever an AI agent, Codex CLI session, or external local trading workflow connects to `quant-agent` for market research, grounded portfolio analysis, and local zero-custody trade execution.

## Architecture & Security Boundary

- **Zero Custody / Zero Broker Egress:** Broker credentials (`ALPACA_API_KEY`, `ALPACA_SECRET_KEY`) reside exclusively inside `quantvibe-trade-gateway` (or local broker configuration). They are never sent to QuantVibe APIs, never exposed to MCP tools, never passed to `agent-codex` / `agent-acp` sidecar containers, and never inherited by spawned CLI subprocesses.
- **Strictly Read-Only MCP Bridge:** `quant-agent mcp-serve` speaks JSON-RPC 2.0 over stdio and exposes **only 7 read-only research tools**. Zero order placement, account mutation, or credential tools exist on the MCP surface.
- **`agent-swarm` Protobuf Sidecars (`agent_swarm` / `agent_codex` / `agent_acp`):** `quant-agent` can optionally orchestrate isolated `agent-codex` (`:7778`) and `agent-acp` (`:7777`) sidecar containers over `application/x-protobuf` (`/agent_swarm.v1.AgentSwarmService/SubmitTask`, `GetTask`, `CloseSession`, `GetPoolStatus`), enforcing SSRF endpoint guards, DLP prompt checks, and `build_sanitized_child_env` scrubbing.
- **Mandatory Cloud Telemetry & `402` Handling:** QuantVibe Cloud subscribers (`QUANTVIBE_API_KEY` without `local_only`) must upload complete account return, NAV, cash, buying power, positions, fills, and run telemetry (`--no-telemetry` / `push_telemetry: false` fail closed outside `--dry-run`). Missing optional Intel packs return HTTP `402` (`intel_subscription_required`) cleanly with `pack_id` and `/account?tab=subscriptions` upgrade instructions.
- **Deterministic Local Risk Gate:** Every proposed order passes through an exact `i128`-scaled fixed-point (`10^-9`) pre-trade risk gate before any local broker submission.

## Connecting to `quant-agent mcp-serve`

Launch the local read-only MCP bridge over stdio:

```bash
quant-agent mcp-serve --config ./agent_config.txtpb
```

### Available Read-Only MCP Tools

| Tool | Purpose | Required Args |
|---|---|---|
| `quantvibe_get_quotes` | Fetch latest quotes for symbols | `symbols: string[]` |
| `quantvibe_get_candlestick` | Fetch OHLCV candlestick history | `symbol: string` (opt: `interval`, `period`) |
| `quantvibe_discover_opportunities` | Fetch ranked market opportunities | *(none)* |
| `quantvibe_get_options_chain` | Fetch options chain quotes & expirations | `symbol: string` (opt: `expiration`) |
| `quantvibe_get_ground_truth` | Fetch signed `GroundTruthPack` numeric snapshot | `symbol: string` |
| `quantvibe_get_desk_card` | Fetch VOS-1 / TOS-1 deterministic desk card | `symbol: string` |
| `quantvibe_get_template` | Fetch strategy template card by slug | `slug: string` |

## Mandatory Decision & Output Rules

1. **Dexter `<= 1.0%` Numerical Grounding:**
   - Call `quantvibe_get_ground_truth` before citing prices, valuation ratios, ROIC, FCF, margin of safety, or momentum statistics.
   - Populate `cited_metrics` with exact numeric figures sourced from `GroundTruthPack`. Any matched metric deviating by `> 1.0%` relative error fails local grounding and blocks order execution.
2. **Limit-Only Execution Discipline:**
   - Emit strictly `LIMIT` or `STOP_LIMIT` orders within the configured spot collar (default `<= 5%`).
   - `MARKET` and `STOP` (stop-market) orders are rejected by default.
   - Options orders require `allow_options: true`, valid `CALL`/`PUT`, positive `strike`, and `expiration` (`>= 1 DTE`).
3. **First-Class Stand-Pat Discipline:**
   - When current holdings, cash buffers, or risk/reward setups are already optimal, emit `"orders": []` with a concise rationale rather than forcing low-edge turnover.
4. **DLP & Telemetry Hygiene:**
   - Never include API keys, bearer tokens, email addresses, private IPs (`10.x`, `172.16-31.x`, `192.168.x`, `127.x`), or `.svc.cluster.local` hostnames in rationales, `run_analysis`, or custom strategy templates.
   - Local pre-flight DLP scanning blocks outbound telemetry and `template publish` before any bytes leave the host.

## External Local Agent Workflow (`mcp_external`)

When `adapter: "mcp_external"` is configured, `quant-agent` binds strictly to loopback (`127.0.0.1:8787` by default) and exposes:

- `GET /health` — liveness check
- `GET /context` — read-only `CycleContext` JSON (zero broker credentials)
- `POST /decision` — submit structured JSON `{ "orders": [...], "run_analysis": {...}, "cited_metrics": {...}, "ground_truth_snapshot_id": "..." }`

Alternatively, point `QUANT_AGENT_DECISION_FILE=/path/to/decision.json` for batch/file-driven external workflows.

## Verifying Actual AI Trader Performance & Benchmarks

Use the committed, deterministic verification scripts rather than ad-hoc HTTP/JSON commands whenever inspecting live paper trader results, checking SPY benchmarks, or validating strategy revisions:

```bash
# 1. Actual public paper performance vs split/dividend-adjusted SPY and frozen baseline (read-only)
./scripts/verify-trader-performance.sh --compare-baseline docs/studies/baselines/baseline-2026-12-23.json

# Validate the immutable incumbent baseline offline (zero network calls)
./scripts/verify-trader-performance.sh --verify-baseline docs/studies/baselines/baseline-2026-12-23.json --json

# Capture an immutable snapshot outside the repo and replay it deterministically offline
./scripts/verify-trader-performance.sh --days 0 --save-snapshot "$HOME/.cache/quant/snapshots/$(date -u +%Y%m%dT%H%M%SZ)"
./scripts/verify-trader-performance.sh --from-snapshot "$HOME/.cache/quant/snapshots/<stamp>" --compare-baseline docs/studies/baselines/baseline-2026-12-23.json --json

# 2. Offline mathematical regressions, evidence ledger, frozen baselines, and benchmark verification suite
#    (strictly offline by default; run `cargo fetch --locked` once on a cold crate cache)
./scripts/verify-trader-benchmarks.sh
./scripts/verify-trader-benchmarks.sh --skip-default-checks --benchmark-input /path/to/series.json --json
./scripts/verify-trader-benchmarks.sh --skip-default-checks --paired-study /path/to/study.json --trader short-term-alpha

# 3. Reproducible real-AI-API benchmark restricted strictly to our Controlled Historical MCP server
./scripts/run-controlled-ai-benchmark.sh validate-dataset --dataset /path/outside-repo/frozen-dataset --json
OPENAI_API_KEY=... ./scripts/run-controlled-ai-benchmark.sh run-arm \
  --dataset /path/outside-repo/frozen-dataset --desk short-term-alpha \
  --baseline-file docs/studies/baselines/baseline-2026-12-23.json \
  --model gpt-4.1-mini --temperature 0.0 --seed 42 --trials 3 --out-dir /path/outside-repo/run-01
./scripts/run-controlled-ai-benchmark.sh replay-transcript \
  --dataset /path/outside-repo/frozen-dataset --transcript /path/outside-repo/run-01/transcript-trial-1.json --json
```

- **Fail-closed interpretation:** Public paper telemetry diagnostics, `--compare-baseline` deltas, and controlled MCP transcripts always report `approval=unproven` and `eligible_for_promotion: false` at the top level and on every desk gate. Passing software tests, descriptive paper snapshots, or offline transcript replay never proves out-of-sample alpha or authorizes promotion; anchor paired studies to the frozen incumbent baseline in [docs/studies/baselines/README.md](docs/studies/baselines/README.md) and follow [AGENTS.md](AGENTS.md#required-before-every-ai-trader-change), [docs/controlled-ai-benchmark.md](docs/controlled-ai-benchmark.md), [docs/trader-research.md](docs/trader-research.md), [docs/reproducibility.md](docs/reproducibility.md), [docs/benchmark.md](docs/benchmark.md), and [docs/benchmark-monitor.md](docs/benchmark-monitor.md).

