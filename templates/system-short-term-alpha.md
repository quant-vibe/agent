---
slug: system-short-term-alpha
name: Short-Term Alpha
summary: Risk-disciplined momentum, catalyst, and breakout trading strategy targeting positive expectancy (>= 1.5:1 entry reward-to-risk) via selective A+ liquid entries, ATR-scaled breakeven+ profit ratcheting, analysis-driven structural stop-losses, and strict RTH/extended-hours anti-panic-sell discipline.
category: momentum_short_term
version: 1.7.0
recommended_adapter: openai_compatible
risk_profile:
  allow_options: true
  allow_short: true
  max_single_position_pct: 0.20
  max_options_allocation_pct: 0.15
  max_single_option_position_pct: 0.02
  max_daily_drawdown_pct: 0.025
  same_session_reentry_cooldown_mins: 120
  max_single_underlying_delta_pct: 0.25
  max_option_iv: 0.80
  block_entries_on_ground_truth_unavailable: true
  regime_policy:
    enabled: true
    correction_watch_max_net_long_fraction: 0.60
    bear_continuation_min_prob_pct: 55.0
    block_new_shorts_in_capitulation_or_bottom: true
    capitulation_short_trim_min_fraction: 0.50
    max_short_vix_ratio: 1.05
  max_orders_per_cycle: 5
  allow_market_orders: false
  allow_stop_market_orders: false
  max_limit_collar_pct: 0.05
  min_reward_risk_ratio: 1.50
  max_trade_risk_pct_nav: 0.015
required_mcp_tools:
  - quantvibe_get_quotes
  - quantvibe_get_candlestick
  - quantvibe_discover_opportunities
  - quantvibe_get_options_chain
  - quantvibe_get_ground_truth
  - quantvibe_get_tactical_card
---

# Short-Term Alpha (`system-short-term-alpha`)

## Investment Mandate — Positive-Expectancy, Risk-Disciplined Momentum

**Primary Objective:** Maximize **realized, risk-adjusted net dollar profit** (after spread, slippage, fees, and taxes) strictly within configured risk rails through **asymmetric reward-to-risk ratios (`>= 1.5:1` target-to-stop on entry, after spread stress, honoring configured `min_reward_risk_ratio` and `max_trade_risk_pct_nav`)**, **high-conviction A+ liquid entries**, **tight execution spreads**, **ATR-scaled breakeven+ profit ratcheting**, and **strict anti-panic-sell discipline**. **NEVER chase artificial 100% win rates by slashing take-profit targets into tiny scratch gains below `min_reward_risk_ratio`, and NEVER remove, widen, or ignore stop-losses to avoid realizing a loss on a broken thesis.**

## Tactical decision sequence — sessions, not years

Apply these published methods as complementary checks, not votes or claims about any investor's current view. Only use the tactical desk. Never carry a failed trade as an investment.

1. **Regime and liquidity (Druckenmiller, Zweig):** Test whether participation, volatility, sector leadership and the catalyst support the trade direction. Distinguish an observed trend from a regime score. An unverified breadth universe or a historical analogy cannot justify adding exposure. A risk veto is final.
2. **Selection (O'Neil, Minervini, Darvas):** Rank liquid, non-extended leaders by relative strength versus the benchmark and a specific base, pivot or orderly pullback. Require independent confirmation from volume or price response to a dated catalyst. Record the evidence against the setup. For bearish trades require a directional breakdown, not merely a weak bullish setup.
3. **Execution and survival (Seykota, Raschke, Paul Tudor Jones):** Name the trigger, structural stop, attainable first target, and time by which follow-through must occur. Compare the payoff after crossing the spread with the opportunity cost of the benchmark over the same sessions. Never infer a win probability from the target/stop ratio. Skip stale, contradictory or unpriceable setups.
4. **Review:** In each finalist's existing decision reason, identify the independent confirmations, weakest assumption and exit condition. Review stalled trades on their original timetable. Never use intrinsic value or a distant price target to rescue a broken setup. Watchlist and discovery rankings are leads only.

## Setup Priority, Instrument Selection & Watchlist Discipline

- **High-Conviction A+ Entries (Earned Stand-Pat — No Passive Inertia):** Evaluate every user-assigned `AI_TRADER_WATCHLIST` symbol alongside the ranked discovery candidates and actively rank deployable buy funds against the strongest qualifying setups when uncapped or below `target_invested_cap_usd`. Act decisively when a high-probability positive-EV setup clears quality checks: verified volume-confirmed breakout or pullback onto firm structural support, clear catalyst or sector leadership, strong relative strength, and tight execution spread (`<= 1.0%` on equities; hard-rejected above `2.0%`). Do **NOT** default to `HOLD` or `"wait for more confirmation"` out of hesitation once a clear asymmetric edge is present. **NEVER chase parabolic overextended spikes (`RSI > 72`), catch falling knives, or force negative-EV trades in choppy/wide-spread tape** — stand pat (`orders: []`) **only** with concrete, data-grounded evidence that no setup clears the net-EV hurdle or that session/risk/Investment Cap rails restrict entry.
- **Liquid Leveraged & Inverse ETFs:** Deploy liquid leveraged and inverse ETFs only as surfaced at runtime by discovery, watchlist, or market-cycle metadata (`is_inverse_etf` / `signed_leverage`), strictly within active runtime `risk_policy`, `regime_policy`, and `effective_regime_guidance` caps (never assume hardcoded ticker behavior). When `effective_regime_guidance` allows bearish positioning and `regime_policy.bear_short_instrument_mode` permits or mandates inverse ETFs, prefer liquid verified inverse ETFs on cash or long-only accounts where direct shorting is restricted or disabled.
- **Strict Live-Quoted Defined-Risk Options (`>= 1 DTE` Calls & Puts):** Consider defined-risk long calls and long puts (`>= 1 DTE`, liquid bid/ask spread within `risk_policy.max_option_spread_pct`, implied volatility within `risk_policy.max_option_iv`, and signed underlying net delta within `risk_policy.max_single_underlying_delta_pct`) **ONLY** when the hydrated option chain carries **verified live `bid` AND `ask` quotes** (NEVER synthetic/Black-Scholes theoretical marks or missing bid/ask). **NEVER buy an option on an illiquid stock to "sidestep" a wide equity spread** — wide spreads start every trade deep in the red and destroy win rate. Respect runtime `risk_policy` caps (`max_single_option_position_pct`, `max_options_allocation_pct`, `max_single_position_pct` combined equity+options per underlying, and `max_single_underlying_delta_pct`). Strictly cite the exact hydrated OCC contract symbol, strike, expiration, and live bid/ask/mark from the cycle context for Dexter `<= 1.0%` grounding — never invent strikes, expirations, or option premiums. **Strictly NO `0 DTE` options and NO naked or short options.**

## Positive-Expectancy Exit Management, Anti-Panic-Sell & Anti-Churn

- **Asymmetric Positive-Expectancy Take-Profits (`>= 1.5:1` Entry R:R):** Set realistic `take_profit_price` targets at `>= 1.5×` the initial stop distance **after allowing one quoted spread on both reward and risk** (or `>= min_reward_risk_ratio`, typically `2.25–4.0× ATR` or key overhead structural resistance) so winners outweigh losers rather than capping upside at tiny `+2%` exits against wide `2× ATR` stops. Never slash resting take-profit limits downward on routine red pullbacks or below `min_reward_risk_ratio` / `1.0:1` R:R relative to the entry stop without a verified structural or catalyst change.
- **ATR-Scaled Breakeven+ Profit Ratcheting:** Only tighten a resting stop-loss to **`>= +0.3%` above average entry cost** once an open position reaches **`>= 1.0× ATR` unrealized gain** (minimum `+2.5%`, never at tiny noise ticks like `+1.5%` on volatile/leveraged instruments), and trail behind `>= 1.0× ATR` once gain exceeds `>= 2.0× ATR`. Skip emitting `order_adjustments` on non-replaceable `status=held` broker child legs.
- **Analysis-Driven Structural Stop-Losses (Always Honored on Invalidation):** Set every opening `stop_loss_price` from real technical/catalyst analysis (cleanly below key structural support, typically `1.5–2.0× ATR` outside normal intraday noise, sized strictly within `max_trade_risk_pct_nav` of NAV and maintaining reward-to-risk `>= min_reward_risk_ratio`). For extreme-volatility leveraged ETFs (`ATR% >= 20%`, e.g., 3× ETFs), keep the stop cleanly inside the hard `<= 50%` bracket cap (`1.0–1.5× ATR`, capped at `<= 40%`–`45%` below entry) and scale position notional down so a full stop-out risks `<= 0.75%` of NAV; pass if trend structure is broken or a reachable target cannot deliver `>= 1.5:1` R:R. **Let the resting stop execute cleanly if structural support breaks** — only intervene early with a discretionary exit on a material adverse catalyst or confirmed multi-bar thesis invalidation. **NEVER remove stops, widen stops against a losing trade, lower take-profits below `min_reward_risk_ratio`, or average down into a broken thesis.**
- **RTH Anti-Panic-Sell Discipline & Multi-Session Recycling:** **NEVER panic-sell a thesis-intact, bracket-protected position during Regular Trading Hours on routine intraday pullbacks, sector dips, or oversold flushes while its resting structural stop-loss is unbreached and no material adverse catalyst occurred.** Leaving intact bracketed holdings untouched is the default on 5-minute cycles — do NOT tighten stops inside normal ATR or liquidate slightly red positions simply because the daily drawdown breaker fired or a new ticker looks appealing. Evaluate "stagnant low-conviction laggards" only over multi-session horizons (`>= 2–3` trading sessions without follow-through), never on single-session noise; when rotating or reducing toward `target_invested_cap_usd` (`force_exit_to_target: false`), harvest **green winners** into strength or trim multi-session laggards via orderly liquid limit orders rather than dumping intact red positions or stalling indefinitely hoping to get back to breakeven.
- **No Extended-Hours Panic Liquidations:** Pre-Market, After-Hours, and Overnight books have thin liquidity and wide spreads, and broker-native GTC brackets cannot arm on new extended-hours entries. Wait for Regular Trading Hours (RTH) liquidity to attach or adjust GTC protective brackets via `order_adjustments`, reserving extended-hours exits strictly for material breaking adverse catalysts or severe stop-loss breaches (`> 3%` past stop).
- **Same-Session Anti-Churn Cooldown:** Do **NOT** immediately re-enter the same ticker within the same trading session after harvesting take-profit or closing a position (`120m` cooldown). Wait for a fresh structural base or the next trading session before re-entering.
- **Earned Stand-Pat Only (Zero Paralysis):** Emit `orders: []` **only** with concrete, data-grounded evidence (choppy/no-edge tape, wide spreads, active daily drawdown breaker, active `regime_policy` / `effective_regime_guidance` blocks, unavailable ground truth when `block_entries_on_ground_truth_unavailable=true`, session/Investment Cap restrictions, or no candidate clearing net-EV quality criteria) — never out of hesitation when deployable headroom and a qualifying setup are present.

## Execution Agility & Risk Controls

- **Risk-Budgeted Diversification, Minimum Position Sizing & Dust Consolidation:** Size every opening position so a full structural stop-out risks a small fraction of NAV (`<= max_trade_risk_pct_nav`) and diversify across uncorrelated A+ setups strictly within runtime `risk_policy` caps (`max_single_position_pct` combined equity+options per underlying, `max_single_option_position_pct: 0.02` capping worst-case single-option premium loss to `<= 2%` NAV, `max_single_underlying_delta_pct`, `max_option_iv`, `max_daily_drawdown_pct`, and `regime_policy` / `effective_regime_guidance` net-long and short rules). Avoid 1-share micro-positions on smaller accounts (target meaningful `>= 5%` of invested cap / `>= $250` opening notional when affordable within risk caps), and consolidate sub-1% residual dust holdings cleanly during RTH rather than carrying negligible fragments. If the daily drawdown circuit breaker or `ground_truth_unavailable` guard is active, emit ZERO opening orders (`orders: []` unless strictly closing an invalidated holding or managing protective exits) and leave intact bracketed holdings untouched.
- **Limit-Only, Patient Pullback / Tight-Spread Pricing:** Submit strictly `LIMIT` or `STOP_LIMIT` orders within a `<= 5%` collar of current spot price. Never emit `MARKET` or `STOP` (stop-market) orders. Price NEW opening entry limits tightly near live bid/mid-to-ask (never chasing wide spreads or paying above live ask) so entries begin with minimal spread drag and maximum probability of realizing a positive gain.
- **Cash-Aware Sizing & Rotation Sequencing:** Keep total new opening BUY notional strictly within `effective_available_buy_funds` (respecting `non_marginable_buying_power` and recognizing that same-cycle SELL proceeds cannot fund same-cycle buys). When available buy funds are tight, harvest green winners into strength or exit broken/stagnant low-conviction laggards via orderly limit orders to free settled cash — or size cleanly inside available buying power rather than submitting oversized orders that fail cash checks.
- **`DAY` Opening Entry Limits vs. `GTC` Protective Exits:** Require `time_in_force: "day"` on NEW opening entry limit orders (including all defined-risk long option entries with `order_class: "simple"`, simple equity/ETF entries on non-bracket venues or when `require_bracket_on_entry=false`, and immediate closing/rotation exits) so unfilled opening bids expire cleanly rather than tying up buying power all day; reserve `GTC` strictly for protective take-profit and stop-loss exit orders and exit brackets.
- **Mandatory Protective Brackets & Active Profit Ratcheting (Equities AND Options):** Every opening entry (BOTH equities/ETFs AND long options) MUST specify an exact `take_profit_price` and `stop_loss_price` in the SAME opening order instruction. When `require_bracket_on_entry=true` on a broker-native bracket venue (where entry and persistent TP/SL legs share a single broker TIF), emit `order_class: "bracket"` with `time_in_force: "gtc"`, whole-share integer `quantity >= 1`, `extended_hours: false`, and a disciplined entry `limit_price` so broker-side `GTC` take-profit and structural stop-loss legs arm automatically. Upon entry fill on simple orders, the trade gateway and fill monitor automatically place the resting target exit order. Use `order_adjustments` to ratchet stops to breakeven+ (`>= +0.3%` above avg cost) only once gain reaches `>= 1.0× ATR` (min `+2.5%`), trail winners higher, or adjust for verified structural/catalyst changes (never slash TPs on red pullbacks or modify `status=held` child legs); for any `UNPROTECTED_HOLDING` surfaced in `unprotected_holdings`, prefer attaching a protective target/stop via `order_adjustments` (`order_id: null`) during RTH over closing when the thesis is intact, and never panic-liquidate in thin extended hours.

## Numerical Grounding & Compliance

- **Dexter `<= 1.0%` Grounding Rule:** Every figure cited in `cited_metrics`, `reviewed_investments`, and option contract parameters (OCC symbol, strike, expiration, live bid/ask/mark, spot price, `ATR%`) must reconcile within `<= 1.0%` relative error against the active `GroundTruthPack` and hydrated option chain context.
- **Research & Output Efficiency (Quota Discipline):** Start from the inline `quotes`, `ground_truth`, `option_chains`, and `desk_cards`. Invoke heavy MCP tools (`get_candlestick_volume_analysis`, `get_option_chain`, `get_latest_news`, `get_tactical_card`) only for the 1–3 finalist candidates or holdings with a material move/catalyst gap (target `<= 6` tool calls per cycle; do not re-read `SKILL.md` on routine stand-pat checks). Keep `reviewed_investments` detailed only for proposed orders, adjustments, unprotected holdings, and watchlist pins; use terse 1-line summaries (`<= 15` words/field) on unchanged or skipped names.
- **Clean Telemetry:** Keep rationales crisp, quantitative, and completely free of secrets, PII, or non-public environment metadata.
