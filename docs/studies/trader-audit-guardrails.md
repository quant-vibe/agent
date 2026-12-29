# AI Trader Fleet Audit Guardrails & Deterministic Strategy Study

Frozen on 2026-12-29 UTC. Incumbent strategy fingerprint is `d26fa2045dac54df064112f735d1451c668851c3e7a3a5fa96be5f0cc3e58a11` (`tactical-close-guard-001` / `ownership-close-guard-001`). Candidate strategy fingerprint is `a5fe82b3f98afb35d416947439649441b27e4c6a0f4b644ac13bb2c12a8ed415`.

## Changes Under Evaluation

1. **Regime inverse-ETF metadata & fail-closed safety (`src/regime_policy.rs`):** Recognize ordinary equity asset classes (`equity`, `us_equity`, `stock`, `common_stock`) and nested `decision_card` / `quote` fields while continuing to fail closed when instrument metadata is missing.
2. **Gateway-tracked exit ownership (`src/engine/order_context.rs`, `src/engine.rs`):** Recognize the agent's own gateway-placed `exit_tp_*`/`exit_sl_*` legs so held positions are not falsely frozen in `review_reservations` while foreign/manual orders stay strictly isolated.
3. **T0 ground-truth pinning (`src/quantvibe_client.rs`, `src/engine.rs`):** Persist the cycle-start `T0` ground-truth snapshot via `POST /api/v1/platform/ground-truth/{sym}` (with transparent `GET` fallback) so multi-replica server grounding verification matches the exact `snapshot_id` given to the LLM.
4. **Wide-spread phantom wake filtering & per-symbol cooldowns (`src/price_review.rs`, `src/state.rs`, `src/risk.rs`):** Reject quotes with `> 5%` bid-ask spread in `price_review`, add 15m per-symbol `LargeMove` wake cooldown, and enforce persistent 60m rejection cooldowns and 24h cooldowns after 2 consecutive realized losses (blocking new entries while allowing risk-reducing closes).
5. **Option tail-risk cap & template 1.7.0 (`src/risk.rs`, `templates/system-short-term-alpha.md`):** Enforce `max_trade_risk_pct_nav` against full premium at risk on unstopped long options, tighten `max_single_option_position_pct` from `0.05` to `0.02`, and add small-account minimum-ticket guidance.
6. **Empirically verified deterministic strategy refinements (`src/adapters/deterministic.rs`):** Dual-filter `BullExpansion` `SPY` core ballast for excess cash above 15% reserve with defensive exit on `CorrectionWatch`/`BearTrend`, wide profit ratchets (`>= +14%` / `+20%`), and `-7%` unprotected drawdown cut. Tight `+6%` breakeven ratchets, uncapped `+45%` targets, and 8-slot dilution were explicitly rejected after retrospective causal backtests showed degraded Sharpe and payoff ratios.
7. **Repeatable benchmark workflow (`examples/strategy_benchmark.rs`, `scripts/benchmark-strategy.sh`, `tests/strategy_benchmark_e2e.rs`, `docs/benchmark-quickstart.md`):** Single-command causal walk-forward and `controlled-mcp-dataset-v1` dataset-pack builder for developers and coding agents.

## Research Status

Diagnostic retrospective walk-forward studies and live-fill counterfactuals are retained for engineering verification only. Paired out-of-sample evidence with independent reproduction receipts and five independent reviews has not yet been completed (`approval: "unproven"`, `eligible_for_promotion: false`).
