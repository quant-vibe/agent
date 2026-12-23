# Frozen Incumbent Baselines

Every AI trader strategy improvement claim must be measured against an **immutable, cryptographically bound incumbent baseline** — never against an unversioned snapshot or moving target.

All `docs/studies/baselines/baseline-*.json` files are **append-only and immutable**: `trader_evidence check --base <COMMIT>` enforces that committed JSON files under `docs/studies/` cannot be edited or deleted, and both `./scripts/verify-trader-benchmarks.sh` and CI validate every committed baseline offline via `benchmark_monitor --verify-baseline`.

> **Scientific status:** Frozen paper baselines are **descriptive reference points only** (`approval: "unproven"`, `eligible_for_promotion: false`). Comparing live paper telemetry against a baseline (`--compare-baseline`) tracks observed drift; it **never** proves causal out-of-sample improvement.

## Active Incumbent Baseline (`baseline-2026-12-23`)

| Field | Value |
|---|---|
| Baseline file | [`baseline-2026-12-23.json`](baseline-2026-12-23.json) |
| Baseline file SHA-256 | `1d9ca3b25178674b2bdf991c4d3aa52c1038ca20c37fb6f4046621c5ef477d99` |
| Frozen UTC (`captured_at_utc`) | `2026-12-23T02:50:03.959564422Z` |
| Incumbent Git commit | `5e4182dfe5ddc9af2a45b2f19327d75576be8a22` |
| Incumbent strategy fingerprint (`before_source`) | `698382d30c264c6d6ef5a342f206ff9a0297f78f531d468622f76e31a6a88f01` |
| Ledger entries | `tactical-008` (`short_term`), `ownership-008` (`long_term`) |
| `Cargo.lock` SHA-256 | `c29ecaf365448ce0a8d66a5dd17b7f926132c24aa68e0f9801885cd578fb86a0` |
| `agent_config.example.txtpb` SHA-256 | `85b434834af309ce739fc829121e3b6d1f76f85f2ccda950a44adb3655b36ea6` |
| `templates/system-short-term-alpha.md` (v1.6.0) | `83e9c8696d88cbaaeeb73557cc8e2076122259d21a5316b2a529db8e39da0ac2` |
| `templates/system-long-term-player.md` (v1.1.0) | `b840080aef825f17477263a32ccddfc40e090daf2e204c7279d8a1102fbd5886` |
| Private raw snapshot `inputs.sha256` digest | `c6000e6cf4934f63ea4bc3d687dd74646503975d6e100b38a8d081d2fb5521eb` |
| Private raw archive package (stored outside Git) | `baseline-snapshot-2026-12-23.zip` (`3a70bb0c7b31bc66ae03617b0e052e1a152cee5a241400fe2928055515aeb767`) |

### Observed Paper Reference Metrics (Descriptive Only)

Window captured `2026-12-23T02:50:03Z` (`as_of: 2026-12-22`, `status: coverage_gap`, `latest_matched: false`). Longest jointly matched contiguous run: **8 sessions** (anchor `2026-12-07`, return sessions `2026-12-08` through `2026-12-17`, 9 calendar days; SPY total return `-0.28%`, SPY max drawdown `4.99%`).

| Desk | Return | Excess vs SPY | Max DD (SPY DD) | Win/Loss/Tie | Worst Day vs SPY | Worst 5-Session vs SPY | Indep. Contiguous (Required) | Quality Audit |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `short-term-alpha` | `-3.89%` | `-3.61 pp` | `7.07%` (`4.99%`) | `5/3/0` | `-4.92 pp` (`2026-12-09`) | `-2.48 pp` (end `2026-12-14`) | `8 / 63` sessions (`9 / 84` days) | Profile `1.3.0` / runs `1.6.0` / local `1.6.0`; `0` bad acct; `84/120` non-verified fills |
| `long-term-player` | `-0.57%` | `-0.30 pp` | `4.30%` (`4.99%`) | `3/5/0` | `-1.28 pp` (`2026-12-17`) | `-0.59 pp` (end `2026-12-17`) | `8 / 252` sessions (`9 / 350` days) | Profile `1.0.0` / runs `1.1.0` / local `1.1.0`; `1` bad acct; `35/36` non-verified fills |

## How to Verify and Compare Against This Baseline

```sh
# 1. Strictly offline integrity + repo pinned-file alignment check (zero network calls)
./scripts/verify-trader-performance.sh --verify-baseline docs/studies/baselines/baseline-2026-12-23.json --json

# 2. Live read-only observed paper check compared against the frozen baseline (descriptive only)
./scripts/verify-trader-performance.sh --compare-baseline docs/studies/baselines/baseline-2026-12-23.json

# 3. Deterministic offline replay of a private snapshot compared against the frozen baseline
./scripts/verify-trader-performance.sh \
  --from-snapshot "$HOME/.cache/quant/snapshots/<stamp>" \
  --compare-baseline docs/studies/baselines/baseline-2026-12-23.json --json
```

## How to Prove Improvement Over This Baseline

A descriptive `--compare-baseline` delta **cannot** prove improvement (market windows, regimes, and fills differ). To claim and verify an improvement over `baseline-2026-12-23`:

1. **Pre-register** the candidate hypothesis, desk (`short-term-alpha` or `long-term-player`, never pooled), untouched future test window (`>= 63` sessions / `>= 84` calendar days for short-term; `>= 252` sessions / `>= 350` calendar days for long-term), 5-session embargo, cost model, and trial budget (`attempted_variants`).
2. **Run a same-date paired study** with `before_source = "698382d30c264c6d6ef5a342f206ff9a0297f78f531d468622f76e31a6a88f01"` and `after_source = <candidate fingerprint>` on identical SPY total-return dates at **1× and 2×** friction:
   ```sh
   ./scripts/verify-trader-benchmarks.sh --skip-default-checks \
     --paired-study /path/to/paired-study.json --trader short-term-alpha
   ```
3. **Clear every acceptance gate**: positive net growth and positive excess vs both incumbent and SPY at 1× and 2× friction (beyond `1e-9` cumulative decimal return), drawdown `< 50%`, `<= SPY DD + 5.0 pp`, and no worse than incumbent at both cost levels, plus `>= 12` non-overlapping blocks (`5`-session blocks for short-term, `21`-session blocks for long-term) clearing one-sided sign test `p <= 0.05 / (8 × attempted_variants)` on all four comparisons per desk.
4. **Independently reproduce** both arms in two separate clean workspaces from the same frozen private inputs (`trader_evidence receipt`), publish reviewed non-identifying files (`docs/studies/<id>.json` and `docs/studies/reproductions/<id>.json`), pass five independent reviews, and satisfy the external `APPROVED_TRADER_EVIDENCE` release gate.

## Freezing a Future Baseline (Append-Only)

Never edit or overwrite `baseline-2026-12-23.json`. To freeze a new dated baseline after a verified incumbent revision lands on `main`:

```sh
STAMP="$(date -u +%Y-%m-%d)"
SNAP_DIR="$HOME/.cache/quant/snapshots/baseline-${STAMP}"

# Freeze raw public payloads outside Git, then emit a new immutable baseline JSON inside Git
./scripts/verify-trader-performance.sh --days 0 --save-snapshot "$SNAP_DIR"
./scripts/verify-trader-performance.sh \
  --from-snapshot "$SNAP_DIR" \
  --write-baseline "docs/studies/baselines/baseline-${STAMP}.json" \
  --baseline-id "baseline-${STAMP}"
```
