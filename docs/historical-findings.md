# Historical results: no continuous SPY outperformance

**Decision: do not promote or change either trader.** One exploratory ownership basket beat SPY over the full period, but not consistently. No historical return here measures the improvement from installing the pending trader changes. The [protocol](historical-screen.md) separates observed paper portfolios from mechanical fund rules.

## Observed public paper portfolios

The public reference curves retrieved on 2026-12-21 UTC contain nine jointly usable marks from December 7 through December 17, 2026. December 18 lacked a qualifying mark. The measurement starts at the first matched mark, not the account's original funding date. Both curves had zero reported external flows and flat funded capital. The comparison uses adjusted SPY closes for the same dates.

| Earlier paper portfolio | Return | SPY | Excess (pp) | Positive excess, 1 session | Positive excess, 5 sessions | Maximum drawdown on matched marks |
|---|---:|---:|---:|---:|---:|---:|
| Short-Term Alpha | −3.89% | −0.28% | −3.61 | 5/8 | 1/4 | 7.07% |
| Long-Term Compounder | −0.57% | −0.28% | −0.30 | 3/8 | 3/4 | 4.30% |

- **Loss size matters:** the tactical trader beat SPY on five of eight intervals, but lost 4.86% from December 8 to 9 while SPY gained 0.05%. A majority of wins did not imply profitable compounding. The ownership trader gained 2.02% from December 16 to 17 but lagged SPY's 3.30% rebound. Neither comparison identifies a causal news event.
- **Version mismatch:** the tactical profile showed 1.3.0 while the latest 12 runs showed 1.4.0 and historical fills spanned three template hashes. The ownership profile and latest runs showed 1.0.0. The local research candidates are 1.6.0 and 1.1.0, respectively. Do not attribute these observations to either candidate or to a single tactical release.
- **Limits:** marks were taken 100–479 seconds after the close for the tactical portfolio and 1,374–3,687 seconds after for ownership. One ownership intraday mark had an accounting flag; it was not a selected endpoint. Of all returned fills, only 30/105 and 1/36 were classified as price-verified, respectively. The calculated changes use reported NAV, not independently reconstructed after-cost returns. This short sample is an operational check, not sufficient evidence of long-term skill.

## Retrospective fund rules, not AI trader results

2017-01-03 open to 2026-12-17 open: 2,503 return intervals. SPY buy-and-hold returned **264.91% cumulative, 13.89% annualized**, with **32.03%** maximum open-mark drawdown. Each test used 10 basis points per side, then 20, versus frictionless SPY. Figures are gross of taxes. Returns are geometric; drawdowns are positive peak-to-trough loss magnitudes. The data source asserts split-and-dividend adjustments. No raw adjustment factors were available to verify that convention independently.

| Rule | Change | Annualized 10 bp | Annualized 20 bp | Cumulative excess at 10 bp (pp) | Max drawdown, 10 bp | Annual periods beating SPY, 10 bp | Rolling 252-session wins, 10 bp |
|---|---|---:|---:|---:|---:|---:|---:|
| T0 | Sector relative strength | 9.06% | 6.81% | −127.78 | 23.75% | 4/10 | 620/2,252 |
| T1 | Hold qualifying leaders through rank seven | 9.38% | 7.27% | −120.93 | 23.75% | 4/10 | 546/2,252 |
| T2 | T0 with 200-session market gate | 6.64% | 4.65% | −175.35 | 19.64% | 4/10 | 489/2,252 |
| T3* | T1 with full sector exposure | 11.39% | 10.17% | −72.47 | 28.96% | 3/10 | 677/2,252 |
| L0 | Equal ownership sleeves | 13.49% | 13.45% | −12.57 | 28.89% | 4/10 | 933/2,252 |
| L1 | Rebalance outside five-point bands | 13.42% | 13.39% | −14.77 | 28.75% | 4/10 | 930/2,252 |
| L2* | 30% SPY, 30% QQQ, 20% VTV, 20% XLP | **14.16%** | **14.13%** | **+8.77** | 29.05% | 6/10 | 1,118/2,252 |

\* Second-pass, post hoc experiments. Annual periods run from first open to next year's first open; 2026 is partial. All periods are retrospective. No price-only fund rule is a proxy for measured portfolio alpha.

**Tactical:** T1 cut annual traded notional from 20.87× to 19.41× NAV and improved cumulative return by 6.85 pp over T0. T3 improved cumulative return by another 48.47 pp, but also increased drawdown and still lagged SPY. T3 won only 1,129/2,499 rolling five-session windows. In the 2022 period it beat SPY by 15.96 pp; in 2024 it trailed by 12.53 pp.

**Ownership:** L2 earned 273.68% at normal costs and 272.52% at doubled costs. The improvement over L0 was 21.34 pp and 21.30 pp respectively, but drawdown worsened from 28.89% to 29.05%. L2 lost 1,134 rolling annual comparisons, including March 18, 2020 to March 18, 2021 (−6.96 pp). It lagged in the 2021, 2023, 2024 and 2025 periods. Only 63 of 119 non-overlapping roughly monthly blocks beat SPY (one-sided sign test p≈0.291), and 69 beat L0 (p≈0.0493). Neither clears the research protocol's multiple-comparison threshold. Non-overlap does not ensure independent signs. A post hoc strategy is ineligible even if its p-value looks small.

## Why a win in every period is impossible for these baskets

For a long-only unlevered mix held over one interval with zero-interest cash, its pre-cost return is a convex combination of the asset returns and zero. It cannot exceed the highest of those returns. Nonnegative costs only reduce that bound. This is a hindsight **upper bound**, not a trading signal.

- **Tactical:** from the February 20 to February 23, 2026 opens, SPY gained 0.808%; even the best sector gained only 0.704%. Two single-session intervals were impossible to win outright. Under the 20% target cap the maximum over one complete five-session holding period is one fifth of the sum of the five largest nonnegative sector returns (cash fills unused slots). Even that bound fell short of SPY in 14 of 500 complete scheduled blocks.
- **Ownership:** over the July 15 to October 13, 2026 opens, SPY gained 3.319%; the best non-SPY fund gained 2.983%. Holding SPY alone would only tie. SPY exceeded every alternative and cash in 73 single-session intervals and two of 39 complete scheduled 63-session blocks.

This argument applies only to the specified baskets, long-only self-financing constraint and holding schedules. It is not a theorem about every possible instrument, leverage policy or intraday strategy. It is a reason to reject a perfect-win mandate for these rules rather than optimize against known outcomes.

## Reproduction

Use `cargo run --locked --example historical_screen -- --bars <directory> --paper <paper-directory>`. For only the fund experiments omit `--paper`; for only the public account comparison add `--paper-only` with `--paper`. The executable is offline and has no order submission path.

- Provide official daily OHLCV JSON exports as `SYMBOL.json` with the versioned series envelope, original provenance, and all dates including the 200-session warm-up. The study used the public `ohlcv` contract with `bars=10000` and `before=2026-12-19`. Use the [exact basket definitions](historical-screen.json). Do not add distributions again. Data revisions can change results.
- Paper files use the public arena agent detail schema with `runs_limit=12` and `fills_limit=250`, named `ag_short-term-alpha-full.json` and `ag_long-term-player-full.json`. Only account scope, timestamps, funding, equity, consistency flags, version and fill-quality fields are needed. Retain no credentials, identities, order text or private financial data. The public rolling endpoint will change; exact reproduction requires the dated exports. The report records input fingerprints, not raw account balances.
- Every rule at both costs was rerun on a series truncated at the 2020 segment boundary. All 753 prior wealth intervals matched exactly, excluding the shortened run's artificial liquidation. This tests prefix stability, not independence from all data revisions. Overlapping rolling windows are descriptive, not mutually independent trials.
