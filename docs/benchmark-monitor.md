# Standing paper benchmark and study intake

Keep this process running between research sessions. Start a handoff by checking the timer, the latest report, the read-only registration and the [evidence ledger](studies/ledger.json). Use the recorded choices without requesting them again. Missing evidence stays missing. A registration change starts a new attempt in a separate directory with fresh dates. Preserve earlier attempts and failures.

## What runs automatically

The user timer starts a Rust process at 06:15, 12:15, 17:15 and 21:15 New York time daily, with up to a minute of random delay and one minute of timer precision. It catches up after downtime. Runs are mutually exclusive. The job verifies the runtime checksums, registration manifest and files, then reads two anonymous system paper exports and adjusted SPY bars. It has no model, account, broker, trading, publication or approval step.

Each attempt that reaches the recorder writes a content-addressed JSON report and atomically refreshes `latest.json`. Successful service runs also check the history hashes. Failed feeds produce a failed report and nonzero exit. Startup failures appear in the service journal. Inspect both the finish time and the service result. Treat reports older than ten hours as stale. The next timer event retries automatically. Keep history private. Local hashes detect accidental changes and do not establish independent custody or detect deletion of every older report.

Use `observations.order` for array labels. The last 45 calendar days of observations include the first paper mark from the exchange close through 65 minutes later, with daylight time and early closes respected. Require consistent endpoint accounting, positive NAV and capital, no intervening flows or capital changes, and adjusted SPY prices captured after the close. Require adjacent sessions on all three series. Compute compounded returns, percentage point differences after multiplying by 100, and peak-to-trough drawdowns over one, five and 21 sessions. A gap leaves affected windows empty. `last_complete` includes its own end date. A later feed correction leaves earlier snapshots intact.

These are descriptive paper observations. Post-close mark times can differ, version labels can be mixed, adjustments can change, and the personal live account is outside this sample. Report token coverage separately for each recent sample. Overlapping samples cannot be added. An unknown count never implies free usage. Keep `approval` at `unproven` for every diagnostic outcome.

## Registered comparison

The [research guide](trader-research.md), [replay contract](reproducibility.md), [benchmark rules](benchmark.md) and exact archived protocol govern each run. For the event review study use the following plan recorded on 2026-12-22, after engineering tests and before economic evaluation.

| Desk | Control | Candidate | Inclusive window | Sessions | Block width |
|---|---|---|---|---:|---:|
| Tactical | 5 min | 30 min plus events | 2027-01-11 through 2027-04-30 | 77 | 5 |
| Ownership | 60 min | 60 min plus events | 2027-01-11 through 2028-02-29 | 286 | 21 |

1. **Freeze the inputs.** Before 2027-01-04 UTC require independent custody of the source, builds, lock, runtime settings, model, tools, prompts, trial IDs, account snapshots, permissions, point-in-time universe, calendar, data vintages and common cost model. Keep the preceding five sessions embargoed. Track eligibility, delistings, corporate actions and historical watchlist membership. Exclude labels maturing into the window. Any deployment image or personal account that differs needs its own assessment.
2. **Record every trigger.** In isolated paired paper accounts, start each arm from the same state. Use identical information cutoffs. Preserve timestamps for first publication, first receipt, eligibility, decision and execution. Audit material news, critical moves, directional level crossings, scheduled fallback and simultaneous triggers. Reconcile deduplication, stale quotes, expiry, restarts, cooldowns, quiet days, rejections, partial fills and missed events. Keep independent exit protection and order rules unchanged. Use the next executable opportunity, with close signals delayed through the next open. Preserve both avoided losses and missed gains through the original exit.
3. **Keep the full sample.** Require three fresh inference trials per arm per desk. Trial one is primary. Retain all failures, dispersion and additional inspected variants. Do not optimize against the window. Independent execution, original data collection and any spending require their own authorized process. The timer only accepts completed comparisons.
4. **Score after maturity.** Use the repository comparator against both the pinned control and identical SPY total returns at normal and doubled friction. Reconcile flows, dividends, gross return, spreads, slippage, fees, borrowing and financing exactly once. Hold fills fixed for the stress. Report losing periods, turnover, leverage and drawdown. Require positive net growth, positive excess on all four comparisons, drawdown no worse than control, below 50% and within five percentage points above SPY. Apply the one-sided block test with family threshold `0.05 / (8 × attempts)`. At three attempts require at least 14 of 15 tactical or 12 of 13 ownership wins for each comparison. Any worsening trial withholds promotion.
5. **Measure workload independently.** Per desk, arm and trigger report calls per session, input and output tokens, retries, errors, timeouts, skipped triggers and median and 95th percentile alert latency. Use total billed usage per unique request including retries. Reconcile a complete reset period across all paper and personal usage with actual account quota debits, reset times and other workloads. Report peak rolling seven-day consumption and remaining headroom. With missing metering or reset data leave capacity unknown. Lower consumption cannot compensate for failed investment criteria.
6. **Require independent verification.** Two independent verifiers must reproduce both arms in separate clean workspaces, matching every dated decision, outcome and input manifest. Keep two receipts per desk and five independent reviews of the final revision. Preserve the signed-off digest separately. Append reviewed evidence to the ledger, regenerate the README and rerun the release gate. This tool cannot self-approve, merge, publish or deploy a strategy.

## Persistent files and recovery

Use a private state directory under `$HOME/.local/share/quant/trader-events/monitor` with mode 0700. The supplied user units expect this layout.

- `registration/SHA256SUMS` lists the exact protocol, source archives, tree listings, lock, commit and `revisions.txt` with control then candidate, each with commit and strategy fingerprint. Keep the original manifest digest independently. Verify each archive against the frozen version before installation.
- `plan.json` contains `manifest_sha256`, `comparator_sha256`, `registered`, `start`, `ends` in tactical then ownership order, and `trials`. Dates are ISO calendar dates. Pin the installed comparator bytes after any stripping.
- For each of `inbox/short-term-alpha` and `inbox/long-term-player`, deliver only the SHA-256 of the independently sealed private input registration as `custody.sha256` before the embargo. Use an atomic rename and ensure a run records it before cutoff. This pointer is unverified. If absent at the deadline the monitor marks the attempt incomplete. Never backdate a missed start.
- After each final session, atomically deliver `trial-1.json` through `trial-3.json` in that desk's inbox. Use the paired study schema in the research guide. Use non-identifying data only. Preserve the original bytes separately. The monitor pins the first bytes it sees after maturity, rejects replacements, checks source, date coverage and trial budget, then runs `trader_evidence compare`. Identical files count once. Distinct hashes alone cannot prove independence. Inspect per-trial blockers and assessment separately from feed status.
- Retain `history/`, `latest.json`, pins, registration, plan, installed binaries, unit files and `runtime.sha256` together. Back up independently under the applicable custody rules. On corruption, preserve the incident and recover verified files from an independent copy. Never reset the pins to make a failing run pass.

For a fresh installation, build both examples with locked dependencies. Create private `bin`, `work`, `history` and inbox directories, install the two executables side by side and populate the verified registration and plan. From the state directory run `sha256sum bin/benchmark_monitor bin/trader_evidence plan.json > runtime.sha256`. Install both user units from `examples/benchmark_monitor` into the user manager configuration directory. Reload the manager, enable the timer with `--now` and start the service once. Verify that the user manager runs after logout.

```sh
systemctl --user list-timers quant-paper-benchmark.timer
systemctl --user show quant-paper-benchmark.service -p Result -p ExecMainStatus
journalctl --user -u quant-paper-benchmark.service -n 12 --no-pager
cd "$HOME/.local/share/quant/trader-events/monitor"
sha256sum --check runtime.sha256
./bin/benchmark_monitor --state . --verify
jq '{finished_at,status,approval,registered_studies,observations:(.observations|del(.sessions))}' latest.json
```

For a manual refresh use `systemctl --user start quant-paper-benchmark.service`. To pause recurring local observations use `systemctl --user disable --now quant-paper-benchmark.timer`. Neither command affects a trader.
