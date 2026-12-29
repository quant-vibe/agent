# Model service outage study

Research only. The original protocol recorded on 2026-12-28 UTC used commit
`88a316d34a03d08a35e1f70a5ff925ba8fc12278`. The integrated retry study must be
registered afresh against the order recovery control in the ledger before
collecting new observations. The candidate changes the daemon
timer after a model adapter reports HTTP 503. No other treatment is planned.
Earlier access to a recovered provider may reduce missed opportunities and may
also increase inference costs, turnover and missed gains from rejected trades.

Keep the tactical and ownership comparisons separate. Use the existing tactical
30-minute and ownership 60-minute paper schedules. Freeze the same universe,
capital, positions, account events, model, tools, prompts, input vintages,
provider availability trace and quote timestamps in each pair. Seal configuration,
source and jitter draws with an independent custodian before the embargo.
Require five preceding sessions without overlapping labels. Use the first run
as primary and retain two additional runs per arm for variability. Preserve
all unsuccessful runs. Do not deploy this candidate to collect evidence.

Use every completed session from 2027-02-01 through 2027-05-31 for tactical
and 2027-02-01 through 2028-03-31 for ownership. If inputs cannot be sealed
in time or observations are missing, mark the attempt incomplete. Keep real
receipt and decision times, require fresh inputs on each attempt and apply
the same execution and next-open rules in both arms. No interpolation of
outages. Compare attempts per outage, recovery delay, missed signals, stale
inputs and duplicate submissions. Any duplicate order, unprotected exit or
stale decision blocks promotion.

Follow the [research protocol](../trader-research.md) for normal and doubled
trading costs, paired net return versus the control and SPY total return,
drawdown limits, minimum coverage, block tests, independent regeneration
and review. Record model expenses separately. A passing timer test provides
no evidence of investment performance.

## Operational behavior

Each 503 ends the current cycle. Use a new cycle with the usual account,
order, quote and policy checks. Never retry the failed order submission.
Direct model HTTP statuses and recognized terminal task errors from both
remote adapters qualify. Broker errors, parse errors and unrelated statuses
retain ordinary error handling. Each daemon counts only consecutive failures
in memory. Restart, pause, configuration changes, a skipped locked cycle,
a successful cycle or a different error breaks the streak.

| Consecutive unavailable cycles | Wait range |
| --- | --- |
| 1 | 4 min 30 s to 5 min 30 s |
| 2 | 9 to 11 min |
| 3 | 18 to 22 min |
| 4 and later | 27 to 30 min |

The upper limit applies to each wait, including jitter. There is no expiry
for the outage. An earlier scheduled cycle or session open takes precedence.
Very short intervals retain the usual 10 to 300 second error backoff floor.
Manual and priority requests may wake the daemon earlier. Timing starts after
cycle cleanup and excludes decision runtime. Record the sampled and effective
wait in seconds with the original cycle evidence for replay.

Run the following offline regression with Traefik on PATH. It takes about
five minutes. The adapter makes two pool status requests to a loopback proxy
with an empty backend pool. The first real timer must expire before the second
request. No trading account or inference key is used.

```sh
cargo test --locked --offline --lib cycle_retry
cargo run --locked --offline --example provider_retry
```
