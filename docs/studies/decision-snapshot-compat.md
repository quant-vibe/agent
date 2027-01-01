# Snapshot compatibility experiment

Registered 2027-01-01 at 09:04 UTC against source a5fe82b3f98afb35d416947439649441b27e4c6a0f4b644ac13bb2c12a8ed415. Research only. The deployed revision passed 492 of 497 selected offline checks. Five failures involved premature writes, repeated persistence after a service failure, and missing observations on read-only routes.

## Single candidate

For each of the tactical and ownership desks, check once per eligible cycle whether the snapshot resource advertises POST. Use no credentials for that capability check. Keep decision-time persistence for supporting servers. Otherwise request read-only inputs and retain the existing bounded persistence after output checks. No decision, risk, execution, exit, timing or cost rule changes are intended.

A failure in any original test, an early write to an unadvertised route, a missing decision snapshot on a supporting route, a repeated write after a method or service rejection in the same cycle, a probe on a disabled cycle, or a change to any existing risk or privacy assertion rejects the candidate. Record every attempt. Added network latency and proxies that strip method declarations could reduce freshness or cross-replica coverage.

## Limits

Only the locked runtime and its existing offline test inputs are in scope. The tests cover both desk policies, with no new market data, live account, model calls or orders. No financial holdout is opened and no investment result is inferred. Any financial evaluation would require a separate frozen universe, vintages, cost schedule, trigger and execution times, drawdown limits and untouched sessions for each desk. It would compare against the incumbent and total-return SPY at normal and doubled costs. Without those records, independent replay receipts and five independent reviews this candidate is ineligible for promotion.

## First offline run

All 497 unchanged checks and two new method parsing regressions passed locally. The service may answer OPTIONS with a non-success status and still advertise supported resource methods through Allow. The client checks that declaration independently of the response body and withholds early persistence during an advertised retry delay. Discovery itself sends no authentication or holdings. Output validation and post-validation telemetry retain their original checks.

The two original privacy failures detected empty snapshot requests before model output validation. The blocked model output was never the request body in those cases. The results do not establish that a production order was lost, or that a new order can execute successfully at a live broker.

An isolated loopback check used a freshly built Terminal server, a temporary local agent key and an archived price. The client detected write support and received a snapshot whose ID matched exactly one stored row. An unauthenticated client declined early persistence. A separate API test retrieved the model list and polled the agent queue. No external broker or paid model was used.

## Cycle-wide write suppression and loopback regression

Discovery sends one unauthenticated OPTIONS request per eligible cycle with a two-second deadline. A supported route can return 204 or 405 with POST listed in Allow. A 429, 503 or Retry-After header makes the cycle read-only. A timeout or missing declaration defers persistence until after output checks. Once a write returns 403, 405, 429, 501 or 503, every later lookup uses GET and the final write pass is disabled for that cycle. A missing symbol alone leaves other symbols eligible.

The first isolated server launch lacked the required ephemeral signing configuration. The next launch exposed a compatibility issue. An older server answered OPTIONS with 503 and an Allow header even though its authenticated POST worked. Deploy a server with the explicit OPTIONS route before relying on immediate pinning.

Run the loopback regression with Node.js 24, a freshly built Terminal executable, cached locked Rust dependencies and an archive containing `SPY.parquet`, `MSFT.parquet` and `live_quotes/snapshot.json`. Supply absolute paths and use a private disk-backed scratch directory. The runner creates temporary agent credentials and signing material. No live account, broker credentials or model calls are needed.

```sh
QUANT_TERMINAL_API_BIN="$terminal_binary" \
QUANT_E2E_MARKET_ARCHIVE="$archive_directory" \
TMPDIR="$scratch_directory" \
node scripts/check-decision-snapshots.mjs
```

The runner launches the server on loopback, runs the snapshot tests with the existing live harness feature and compares the returned SPY snapshot ID to the sole row in the temporary SQLite database. A read-only key must cause a write refusal followed by a successful read. A subsequent MSFT lookup in the same cycle must leave the database unchanged even with a write-capable key.
