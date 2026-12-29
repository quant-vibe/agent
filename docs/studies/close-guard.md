# Duplicate exit prevention study

Frozen on 2026-12-28 UTC before implementation. The incumbent is 9e287ec0
(order recovery plus provider retry). Test one candidate that checks durable
same-side intent under the journal lock on manual and automatic submissions,
including protective exits. Preserve opposite-side risk reduction. An unresolved
request or approval ticket must prevent a duplicate without counting as
confirmed protection. The hypothesis is lower unintended turnover and fewer
oversells. Measure delayed protection and missed exits as adverse effects.

Apply the [provider outage study](provider-retry.md) setup, timing, untouched
dates, cost schedule, fixed inputs, trial budget and failure criteria without
modification to both arms. Register separately for tactical and ownership.
Use the same immutable order event streams including delayed acknowledgments
and concurrent approvals. Compare each arm against SPY total return and the
incumbent at ordinary and doubled costs, with all drawdown and significance
limits in the [research protocol](../trader-research.md). Reject duplicate
submissions, inaccurate protection claims or unexplained ledger divergence.
Retain every attempt and require independent regeneration and review.
No paired results are available. Research only.

## Operational limits

A local reservation, missing open order or gateway approval ticket does not
prove an exit is working. If an acknowledgment is lost, check order history,
fills, position and ticket status at the broker. A crash between reservation
and submission may require manual reconciliation. Never delete the journal to
force a retry. Cancellation and submission are separate broker operations.
A rejected replacement can leave a position without a working exit.

The visibility check covers records retained by the local journal. The first
fill is an accounting event and cannot prove that a partial order has stopped
working. Eviction and broker identifier changes can prevent reconstruction.
A resize timeout stops the immediate fallback submission. It does not provide
a durable identity for an unacknowledged replacement across restarts. Record
any such event as a study failure pending independent reconciliation.

Run the recovery and exit regressions with a freshly compiled gateway binary
available through `QUANTVIBE_TRADE_GATEWAY_BIN`. Keep the state directory
isolated from every trading account.

```sh
cargo test --locked --offline --lib engine::recovery_tests
cargo test --locked --offline --lib exit_manager::journal
cargo test --locked --offline --lib broker::gateway::close_ack
cargo test --locked --offline --test wash_sale_and_two_binary_e2e
```

## Engineering trials

The initial combined revision `13653621e262` retained the new client ID
after a resize, yet a cycle that started before the callback could restore
the old reference on a later save. It also lacked the requested quantity
during acknowledgment recovery. Exclude this revision from promotion.
The revised candidate must retain the replacement across a stale save and
restart, attribute late fills, and reject a smaller acknowledgment or a
partial status without an executed quantity. Both revisions remain part
of the same research family. No financial trial was run.
