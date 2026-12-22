# SPY challenge: three return winners, no promotion

**Retrospective only.** T5, L3 and L4 earned a positive return and finished ahead of SPY at both ordinary and doubled transaction costs. L3 and L4 additionally beat SPY in all three fixed segments at both costs. Not one candidate beat SPY in every measured interval. These are executable ETF research rules, not results from the AI traders or evidence of future outperformance.

## Measured returns

January 3, 2017 open through December 17, 2026 open, 2,503 open-to-open intervals. SPY is a frictionless split- and dividend-adjusted reference. The candidate portfolios pay proportional transaction costs on both purchases and sales, including initial investment and final liquidation. No cash interest or taxes. The first return column is cumulative; columns labeled CAGR are annualized. Drawdown uses daily open marks and is reported as a positive loss magnitude. The [fixed rules and study limits](historical-challenge.md) and [fund weights](historical-challenge.json) were recorded before evaluating these five candidates. The history had already been inspected in earlier research.

| Portfolio | Total, 10 bp | CAGR, 10 bp | CAGR, 20 bp | CAGR, 50 bp | Max drawdown, 10 bp | Annual wins, 10 bp |
|---|---:|---:|---:|---:|---:|---:|
| SPY | 264.91% | 13.89% | 13.89% | 13.89% | 32.03% | — |
| T4 · 200-session trend | 236.85% | 12.98% | 12.60% | 11.47% | 20.70% | 6/10 |
| T5 · buffered relative strength | 321.08% | 15.54% | 14.83% | 12.73% | 31.08% | 7/10 |
| T6 · offensive/defensive pairs | 278.03% | 14.30% | 13.58% | 11.48% | 33.08% | 5/10 |
| L3 · focused investment tilt | 313.19% | 15.32% | 15.28% | 15.17% | 29.56% | 7/10 |
| L4 · growth and defensive sectors | 358.90% | 16.54% | 16.50% | 16.38% | 29.80% | 8/10 |
| Five-fund equal-weight control | 375.69% | 16.97% | 16.88% | 16.61% | 29.72% | — |
| Eight-fund equal-weight control | 346.62% | 16.23% | 16.13% | 15.85% | 29.41% | — |

Annual periods run from first open to next year's first open, except the partial final year. The two equal-weight controls rebalance every five sessions. The five-fund basket holds SPY, VTV, QQQ, SMH and XLP at 20% each. The eight-fund basket adds XLV, XLK and XLU and equal-weights all eight. These are rebalanced controls, not buy-and-hold funds.

### Where the apparent edge came from

| Cumulative excess over SPY, percentage points | Whole sample at 10 bp | Whole sample at 20 bp | 2017–19, 20 bp | 2020–22, 20 bp | 2023–end, 20 bp | Replace SMH with SPY, whole sample at 20 bp |
|---|---:|---:|---:|---:|---:|---:|
| T4 | −28.06 | −39.13 | −5.90 | −0.07 | −13.60 | −124.10 |
| T5 | +56.17 | +31.12 | +9.56 | +5.49 | −4.22 | −43.25 |
| T6 | +13.13 | −9.63 | +10.30 | −5.79 | −8.41 | −45.84 |
| L3 | +48.28 | +46.91 | +4.26 | +5.60 | +9.73 | −10.95 |
| L4 | +93.99 | +92.41 | +9.37 | +7.88 | +21.23 | +0.18 |

- **Tactical:** T5 improved the previous T3 total return by 128.64 percentage points at 10 bp. But it lagged its equal-weight eight-fund control by 25.55 points, lost its advantage over SPY at 50 bp, and had a deeper drawdown than T3 (31.08% versus 28.96%). Holding the selected universe explains more than the timing signal. T4 and T6 also lost to their respective passive comparators.
- **Ownership:** L4 improved the previous L2 total return by 85.22 points at 10 bp, but drawdown rose from 29.05% to 29.80%. The apparent advantage depends heavily on adding SMH, a sector selected with hindsight. Replacing its path with SPY and recalculating the rules took L4's cumulative 10 bp lead from 93.99 to 1.27 points. At 50 bp the substituted portfolio lagged by 3.06 points. The substitution is a sensitivity test, not pure causal attribution. The funds overlap in underlying companies.
- **Opportunity cost:** L4 lagged in the 2021 and 2024 annual periods. In 2024 it earned 24.01% while SPY earned 26.43%. A positive absolute return was not a benchmark win. T5 lagged in 2021, 2023 and 2024. No headlines, filings, options or AI votes were used.

## Consistency checks

All five T5 calendar phases and all 63 phases for each ownership rule beat SPY in full-period wealth at 10 and 20 bp. These are dependent sensitivity tests on the same data. At 20 bp a one-session older signal still put T5 ahead by 20.50 cumulative points. Static allocations have no signal lag.

L4 beat SPY on **1,748/1,748 continuous rolling 756-session windows** at both ordinary and doubled cost. That is **not** the same as starting from cash on each date:

| L4 · 756 sessions | 10 bp | 20 bp | 50 bp |
|---|---:|---:|---:|
| Continuous wins | 1,748 | 1,748 | 1,748 |
| Fresh starts beating SPY | 1,733 | 1,724 | 1,665 |
| Worst fresh-start excess | −1.59 pp | −1.93 pp | −2.95 pp |

The worst fresh period ran May 18, 2022 to May 23, 2025. Continuous windows inherit old positions; fresh starts reset the review clock, pay to enter at target weights and liquidate at the endpoint. Neither set of overlapping windows provides 1,748 independent observations. On continuous 252-session windows L4 won 1,772/2,252 at 10 bp. T5 won 1,329/2,499 continuous five-session comparisons, but only 1,060 fresh ones at that cost.

L4 won 71 of 119 non-overlapping approximately monthly comparisons against SPY (one-sided sign p≈0.0216) and 67 of 119 versus L2 (p≈0.0996). The [research gate](trader-research.md) requires stronger evidence at both costs and against both comparators. Even counting just the twelve investigated rules, 0.05/(8 × 12) is about 0.000521. The weakest assumptions here are retrospective fund selection, dependence between intervals and the simplified costs. No candidate has fresh out-of-sample proof. Nothing here authorizes a change to the trading system.

## Replication

Use the [original export conventions](historical-findings.md#reproduction), add the SMH daily JSON export, and run `cargo run --locked --example historical_screen -- --bars <directory> --challenge`. Run `cargo test --locked --example historical_screen` for the arithmetic and selection checks. The data source asserts split- and dividend-adjusted OHLC; raw factors were not independently available. No distribution is added twice. Compare the reported specification and input fingerprints before interpreting a rerun; revisions can change historical returns.

For each rule and cost the engine removes observations after the 2023 boundary and verifies that the preceding 1,509 wealth intervals remain identical. The separate accounting audit holds fractional shares, marks directly at scheduled opens, and iterates the cash cost equation rather than using the daily engine's bisection. It verifies the full-sample portfolio at each scheduled review and at liquidation to a relative tolerance of 1e−10. It shares signals and input data, so it cannot independently verify fund selection or data provenance. Fresh-start checks were added after the continuous results to challenge, not tune, those results.

## The strongest result was a control

The five-fund control, fixed before calculation, earned the highest full-sample return of the tested portfolios. Neither an AI forecast nor trend timing was required. At ordinary cost it exceeded SPY by 110.78 cumulative percentage points with a 29.72% maximum open-mark drawdown. It also beat SPY by 9.58, 8.41 and 28.63 cumulative points across the three fixed subperiods. At doubled cost the corresponding differences were 9.22, 8.18 and 27.84 points.

This prompted a **post-screen** check of 756-session windows started from cash on every possible day, with a new five-session clock, entry cost, all rebalance costs and liquidation. Do not confuse those windows with 1,748 independent trials, exact calendar anniversaries, or a promise for future starting dates.

| Cost per side | Fresh wins / 1,748 | Smallest cumulative excess (pp) | Full-period excess after substituting SPY for SMH (pp) |
|---|---:|---:|---:|
| 10 bp | 1,748 | +1.69 | −11.56 |
| 20 bp | 1,748 | +1.12 | −13.47 |
| 50 bp | 1,745 | −0.60 | −19.14 |

The weakest fresh window at all three costs was January 24, 2022 to January 29, 2025. On the shorter 252-session continuous test this basket beat SPY in only 1,705 of 2,252 windows at 10 bp. Its 21-session sign test p≈0.0331 is not significant under the conservative family-wide research hurdle. As the substitution experiment shows, the apparently exceptional result was contingent on owning SMH. Expanding the universe after seeing old results, highlighting the control after it won, and selecting a horizon that shows perfect historical consistency all create selection risk. These risks are not removed by testing higher fees.
