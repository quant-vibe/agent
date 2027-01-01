# Provider quota cooldown study

Registered on 2027-01-01 UTC against control d1bdeb6a before implementation.
Research only. Test one change to the ordinary daemon retry timer. When a
terminal model task explicitly reports quota exhaustion and a positive
millisecond retry delay of at most one day, wait at least that long for the next timer-driven model call.
Keep ordinary broker maintenance, stale entry checks and exit reconciliation
on schedule. Rebuild eligible monitoring scopes after maintenance. A failed
cycle supplies no new price levels. No decision is replayed.
Leave normal schedules, emergency, operator and event wakes, and the
independent exit monitor unchanged. Never resubmit an order. The hypothesis
is fewer rejected timer requests. Measure missed or delayed reviews and
missed exits as adverse effects alongside avoided calls and inference costs.

Apply the [outage protocol](provider-retry.md) without changing its paired
inputs, five-session embargo, universe, timestamps, three trials per arm,
execution rules, cost schedule, drawdown limits or rejection criteria.
Freeze each provider response and its receipt time along with both builds
and locked inputs. Compare the incumbent and SPY total return at normal
and doubled costs. Preserve all attempts. Keep tactical sessions from
2027-02-01 through 2027-05-31 separate from ownership sessions from
2027-02-01 through 2028-03-31. No holdout observations, independent
receipts or reviewer approvals are available. Require two independent
replays and five reviews before considering promotion.

The regression command is `cargo test --locked --offline --lib cycle_retry`.
Timer arithmetic cannot establish financial improvement.
