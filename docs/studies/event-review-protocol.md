# Forward comparison of scheduled and event-driven decisions

**Research only, recorded 2026-12-22 UTC.** This protocol precedes economic evaluation. It follows implementation and software tests. It cannot establish a registration before development. No paired observations or independent approvals are claimed. The first published commit containing this file is the timestamped reference. Retain that commit and the private input manifests independently. Record any amendment as a new attempt with an untouched window.

## What would justify a change?

For tactical decisions, timely material information could offset missed opportunities between scheduled reviews. For ownership decisions, the thesis could change after a material disclosure. Extra turnover, attention to noise and missed intraperiod moves could instead reduce returns. Evaluate the complete schedule change on each desk separately. No individual headline motivated the proposal. Measure model calls, input and output tokens, retries, timeouts, skipped events, trigger latency and cost per session alongside performance. Do not substitute usage savings for investment returns.

| Ledger entry | First session | Last session | Expected sessions | Scheduled seconds before / after |
| --- | --- | --- | ---: | ---: |
| tactical-004 | 2027-01-11 | 2027-04-30 | 77 | 300 / 1800 |
| ownership-004 | 2027-01-11 | 2028-02-29 | 286 | 3600 / 3600 |

Use every completed New York session within these inclusive dates, including early closes and cash days. Expectations use the [exchange calendar](https://www.nyse.com/trade/hours-calendars) as of registration. Reconcile unexpected closures independently. Require at least 63 sessions spanning 84 calendar days and 252 spanning 350 respectively. Never extend the window after inspecting performance.

## Frozen treatments

| Input | Reference |
| --- | --- |
| Control commit | `ff17db3a357220541cdf32e1bc0f9adab453a3b2` |
| Candidate commit | `7488426ba8d83d7af285d8774e3067a07052262e` |
| Control strategy fingerprint | `fb0993b90a0aa70a7a10fc937068d34c41ab9ff928f9b21c3c8d3d19d5d5a9bb` |
| Candidate strategy fingerprint | `0287bc4412ad060360a443f140211c1b31d487d7ba8f126749485952c7d07810` |
| Common dependency lock SHA-256 | `c29ecaf365448ce0a8d66a5dd17b7f926132c24aa68e0f9801885cd578fb86a0` |
| Tactical control configuration SHA-256 | `6d7e456008689c914e7109bd080121650008bb7058a891d2f0e72f342fc1e792` |
| Tactical candidate configuration SHA-256 | `3b6f0108643e0e958a8150ba4a62f97678fa56aeb9cfefcbd5ebd67cde5e2de7` |
| Ownership control configuration SHA-256 | `b93d431deccbbcd6beb8bd102eef29257c6fce4daab38e85e18728ac2f40de34` |
| Ownership candidate configuration SHA-256 | `6bae511c0937c4c217934c7c1a7b3ccdfab92a63284b51c50197949356981507` |

Configuration hashes cover the exact UTF-8 bytes of each rendered paper configuration before isolation of credentials, account identifiers and endpoints. Privately record the permitted substitutions and hash the resulting runtime files. Only the candidate enables 30-second material news and quote checks, directional watchlist levels and a 300-basis-point move trigger. Keep both 60-second exit monitors and all broker, sizing, risk and session rules unchanged. Compare against the pinned control. A different running version or personal account requires separate validation before extrapolating.

## Data and execution

Before the window, an independent custodian must seal the model revision, prompt and tool versions, random-state settings, build and lock, runtime files, point-in-time security master, account snapshots, permissions, watchlists, calendar, cost sources and trial identifiers in approved private storage. Use the same initial paper state per desk and equal isolated access to the same timestamped inputs. The eligible universe is the intersection of each desk's existing instrument permissions and the instruments actually available at each cutoff. Preserve delistings, corporate actions, historical memberships and all subsequent watchlist changes with their first availability times. No current constituents substituted for historical membership.

Use no labels maturing into the test period. Leave the five full preceding sessions embargoed. If prerequisites are missing before the embargo, mark the attempt incomplete. Do not backfill a missed start. Preserve each original data vintage, published time, retrieval time, tool response, model output and decision including each abstention. For every news event retain the primary public source, expectation known beforehand, measurable surprise or documented absence, rule, expiry and first actionable session. Keep only information already available when the decision began. Use the first executable opportunity after a decision and the next session open at earliest for closing signals. Record actual fills, rejected orders and partial fills. No invented prices or execution.

## Cost and acceptance rules

Use daily portfolio returns adjusted for flows and distributions against the identical SPY total-return series. Reconcile gross returns to the ledger. Measure implementation shortfall from the contemporaneous executable market and decision midpoint, separating spread from residual slippage. Include fees, borrow and financing exactly once. Reconcile fills to avoid deducting costs already in net returns. Repeat with twice the same costs and fixed trades. Retain individual losing periods, missing evidence, turnover, leverage, avoided losses and forgone gains through each vetoed position's original exit.

Predeclare three independent fresh inference trials per treatment and desk, with trial one primary. Preserve all failures and report dispersion without selecting a winner. Count at least three attempts in the family correction and include any additional variants previously inspected. Keep verification replays distinct from fresh trials. Report every trial against both the control and SPY at each cost. Withhold promotion on a worsening outcome in any trial.

Apply the [research protocol](../trader-research.md) and [benchmark](../benchmark.md) unchanged. Require positive compounded net growth and positive excess over both comparators at both costs, no greater drawdown than the control, and drawdown below 50% and no more than five percentage points above SPY. Apply the exact one-sided block test with five-session or 21-session widths and the family threshold of 0.05 divided by eight times the number of attempts. At the expected counts with three attempts this requires at least 14 of 15 tactical and 12 of 13 ownership blocks in **each** comparison. Audit serial dependence, exposure, data quality and calendar completeness before accepting the result.

Require two independent clean reproductions of both arms per desk under the [replay contract](../reproducibility.md), five reviews and independent approval of the final digest. Preserve negative results. Missing or irreproducible evidence keeps the candidate unproven. This record authorizes no spending, order placement, deployment or release.
