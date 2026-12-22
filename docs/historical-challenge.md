# Second historical challenge — decision record

**Scope.** A new, retrospective fund-rule study after the [first seven experiments](historical-findings.md), not an extension of their claims. Prior SPY and sector returns have been inspected. The semiconductor industry is a plausible beneficiary of investment in computing and a well-known historical winner. Adding it creates selection bias. Freeze five new candidates before calculating any of their returns. No date changes, optimized weights, leverage, single-company selections, individual event rules or substitution of losing strategies. Do not present results as prospective skill or historical decisions of a deployed AI trader.

## Predefined tests

Use [the new specification](historical-challenge.json), [original dates and costs](historical-screen.json), and the existing self-financing engine. Require complete adjusted open and close histories, a 200-session warm-up and all matching session dates. Decide from the previous close and earlier, execute at the next open. No short positions, borrowing or cash interest. Fees and slippage combined at 10 or 20 basis points per side, plus 50 as an extreme sensitivity. Benchmark: frictionless dividend-adjusted SPY, same first and last open. Include entry and liquidation costs. A 20% or 30% weight is a target on rebalance, not a guaranteed cap between reviews.

A historical return winner has positive net growth and higher cumulative wealth than SPY at both 10 and 20 bp. Separately require the same wins in three contiguous segments (2017–19, 2020–22, 2023 through Dec 17 2026) for a **three-segment winner**. Segments use continuous portfolios, not restarts. Also count annual and overlapping rolling 5, 21, 63, 252 and 756 session wins and worst excess, and report peak-to-trough drawdowns on opening marks. Never redefine full-sample performance as winning every interval.

## Five hypotheses

| ID | Mechanism | Exact rule |
|---|---|---|
| T4 | Trend persistence with capital preservation | Every five sessions, allocate one fifth to each of SPY, VTV, QQQ, SMH and XLP above its own 200-session moving average. Keep unused slots in zero-yield cash. |
| T5 | Relative leadership with a turnover buffer | Every five sessions, rank the eight distinct funds in the tactical core and pairs by 63-session return. Retain held names through rank six, fill to five in descending order (symbol tiebreak), equal weights. |
| T6 | Offensive/defensive pairs with hysteresis | Every five sessions, 20% each SPY and VTV, plus 20% in one fund from each of SMH/XLP, QQQ/XLV and XLK/XLU. Switch only on agreement of both 20- and 63-session relative returns. Otherwise keep the incumbent, initially the second fund. |
| L3 | Focused capital investment tilt | Every 63 sessions, replace 10 percentage points of L2's QQQ with SMH. Keep SPY 30%, QQQ 20%, SMH 10%, VTV 20%, XLP 20%. |
| L4 | Growth plus diversified defensive sectors | Every 63 sessions, target SPY 25%, QQQ 20%, SMH 15%, VTV 20%, XLP 10% and XLV 10%. |

Tactical controls: prior T3 and a same-cadence passive equal-weight basket of SPY, VTV, QQQ, SMH and XLP. Ownership control: prior L2. For exposure attribution substitute SPY's entire price path for the SMH sleeve, preserving its original identifier for ties. This is an analytical substitution only; duplicate SPY exposure can exceed the per-symbol target cap, so the attribution control is not a tradable candidate. Compare every possible phase of each rebalance calendar after the common initial trade, retaining the identical date range and final liquidation. Count all phases, never select the best one. Repeat with one extra session of information lag. The stability checks are not extra candidates.

## Limits on inference

Only historical return is at issue. Do not change the independent promotion rule. Record turnover, cost stress, drawdown versus prior controls, the post-selection confound and block sign tests (five-session tactical and 21-session ownership blocks). Treat sign tests as descriptive only; at least twelve rules have been considered over already inspected history. No optimization against the weakest interval. A candidate with high raw return but poor controls is a research observation, not a deployment recommendation. This study deliberately has no authority to place trades, change the active mandates or write qualifying results into the trader ledger.

### Pre-calculation conventions

Use 201 warm-up observations (200 plus one for delayed information). On day `d` the cutoff is `d−1`, or `d−2` for the additional lag. T4 uses strict `close > mean`; T6 requires both relative returns strictly positive or both strictly negative, otherwise retaining the previous leg, initially defensive. The phase sweep always invests at the first open and reviews at subsequent offsets congruent to the phase modulo the cadence. SMH substitution recomputes **both** signals and returns. The benchmark and the same-asset passive control are different hurdles. Only T4 has exactly the same universe as the five-fund control. Also show a passive equal-weight comparator for the entire T5/T6 opportunity set. A timing claim needs to beat its same-universe passive alternative. For risk, show whether the candidate drawdown worsened versus SPY and its earlier rule. Consider rolling 5/21/63 sessions for tactical and 63/252/756 for ownership. Nominally distinct ETFs can hold the same large companies. Fees are simplified; zero cash yield is conservative for T4. No result from this screen can, by itself, qualify for promotion.
