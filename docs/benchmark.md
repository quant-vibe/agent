# Offline Net-vs-SPY Benchmark Check (`quant-agent benchmark`)

See the [standing paper monitor and study intake](benchmark-monitor.md) for periodic diagnostics, on-demand paper checks (`./scripts/verify-trader-performance.sh`), and the registered comparison process.

`quant-agent benchmark` is a strictly offline, deterministic research check comparing QuantVibe's two system traders (`system-short-term-alpha` and `system-long-term-player`) against SPY total return on a frozen, matched session window.

- **Offline & read-only:** Zero network calls, zero LLM calls, zero file mutations (stdout only), zero invented trades or profits, and zero auto-execution or auto-promotion (`auto_promotion_allowed: false`).
- **Conditional label only:** Because the CLI evaluates human-supplied JSON series and cannot independently authenticate external broker ledgers, any passing outcome is labeled **`conditional_offline_outperformed`**—never an unconditional verified pass, never proof of true out-of-sample (OOS) performance, and never a promise to outperform SPY.

## Usage

```bash
# Human-readable summary (stdout only)
quant-agent benchmark --input ./series.json

# Machine-readable JSON report (stdout only)
quant-agent benchmark --input ./series.json --json

# Or via the reusable offline verification script (run `cargo fetch --locked` once on a cold cache)
./scripts/verify-trader-benchmarks.sh --skip-default-checks --benchmark-input ./series.json --json
```

## Input Schema (Strict, Zero Silent Defaults)

Use actual, cash-flow-adjusted gross portfolio returns including distributions. Express every daily return and friction cost as a decimal fraction of opening NAV. Include spreads, fees, slippage, financing and borrow in friction exactly once. The short example below illustrates the schema only; it is not a historical performance claim. Never use gross diagnostic replay output as a verified record.

All structs use `#[serde(deny_unknown_fields)]`. Every required field must be supplied explicitly.

```json
{
  "benchmark_symbol": "SPY",
  "benchmark_return_basis": "total_return",
  "evaluation_mode": "predeclared_out_of_sample",
  "predeclared_at": "2025-01-01",
  "source_id": "broker-ledger-2025",
  "verification_ref": "sha256:external-statement-digest",
  "spy_sessions": [
    { "date": "2025-01-02", "total_return": 0.0012 }
  ],
  "traders": [
    {
      "trader_id": "system-short-term-alpha",
      "sessions": [
        {
          "date": "2025-01-02",
          "gross_return": 0.0020,
          "friction_cost": 0.0003,
          "reported_net_return": 0.0017
        }
      ]
    }
  ]
}
```

### Field & Data Integrity Rules (Hard Errors)

- `benchmark_symbol`: Must canonicalize to `SPY` (`DEFAULT_BENCHMARK_SYMBOL`).
- `benchmark_return_basis`: Must be `"total_return"`; `"price_only"` SPY series are rejected.
- `trader_id`: Resolved via `AgentConfig::normalize_template_slug` + `Mandate::from_slug` to `ShortTerm` (`system-short-term-alpha`) or `LongTerm` (`system-long-term-player`), including supported aliases. Unknown or duplicate traders are rejected.
- **Frozen exact session window:** Every date must be a valid `YYYY-MM-DD` weekday (Sat/Sun rejected), strictly ascending, with no duplicates and no calendar gap exceeding `5` days. The CLI accepts only completed dates before today (UTC). Dates are matched across supplied series; this check cannot detect a holiday or isolated missing session omitted from all sources. Every trader's session dates must match the exact `spy_sessions` date set 1:1 (sub-window selection, omitted dates, and misaligned dates are rejected).
- **Financial bounds & consistency:**
  - SPY daily `total_return`: finite and within `[-0.50, 0.50]`.
  - Strategy daily `gross_return`: finite and within `[-0.999999, 2.0]`.
  - Explicit daily `friction_cost`: finite and within `[0.0, 0.50]`.
  - Both `net_1x = gross_return - friction_cost` and `net_2x_stress = gross_return - 2 * friction_cost` must be finite and strictly `> -1.0`.
  - Optional `reported_net_return`, if present, must agree with `net_1x` within `1e-9`.
  - Compounding is checked at every session for numerical overflow or non-positive equity.

## Calculations & Eligibility Gates

A single trader can be assessed independently, but the joint flag requires both traders. Differences within 1e-9 in cumulative return are treated as a tie.

For each trader over the matched window (`N` sessions):

- **Compounded returns:** $E_N = \prod_{t=1}^{N}(1 + r_t)$, reported as $(E_N - 1) \times 100$ for SPY total return, strategy gross, strategy 1x-friction net, and strategy 2x-friction stress net.
- **Net excess (percentage points):** `net_excess_pct_pts` (1x) and `stress_2x_excess_pct_pts` (2x stress) minus SPY compounded return.
- **Max drawdowns & ruin guard:** Peak-to-trough max drawdown from initial equity `1.0` for SPY, 1x net, and 2x stress net, plus `net_drawdown_delta_pct_pts`. The drawdown guard requires both 1x and 2x max drawdowns to be `< 50.0%` (ruin ceiling) and `<= spy_max_drawdown_pct + 5.0` percentage points.
- **Friction summary:** Total daily friction (bps), average daily friction (bps/day), and exact compounded friction drag at 1x and 2x stress (percentage points).

### Horizon-Specific Eligibility (`eligible_offline`)

A trader is marked `ineligible` in any of the following cases:

1. `evaluation_mode != "predeclared_out_of_sample"` (**retrospective histories can never pass**).
2. `verification_ref` is `null` or blank (**unverified histories cannot pass**).
3. `first_session_date <= predeclared_at` (`predeclared_at` must be **strictly before** the first evaluated session).
4. All-zero or negligible friction costs (`sum(friction_cost) <= 1e-9`). Validate actual costs and turnover against the source ledger; the offline check cannot audit omissions.
5. Less than the horizon-specific minimum evidence:
   - `system-short-term-alpha` (`ShortTerm`): `>= 63` matched sessions and `>= 84` calendar days.
   - `system-long-term-player` (`LongTerm`): `>= 252` matched sessions and `>= 350` calendar days.

### Verdicts

- `conditional_offline_outperformed`: `eligible_offline == true`, `net_excess_pct_pts > 0`, `stress_2x_excess_pct_pts > 0`, and `respects_drawdown_guard == true` (still strictly conditional on external audit of `verification_ref`).
- `conditional_offline_underperformed`: `eligible_offline == true`, but failed 1x net excess, 2x stress excess, or the drawdown/ruin guard.
- `ineligible`: Failed one or more eligibility gates; metrics are still computed and reported alongside `ineligibility_reasons`.
