# AI trader research protocol

**Mandatory companion:** [Reproducibility and independent replay](reproducibility.md). Every strategy change must preserve immutable inputs and outputs. A qualifying paired report also needs matching independent receipts; a single comparison is diagnostic only.

A rule test proves a property of the code. A paired experiment estimates an economic effect. Neither promises future returns. Do not substitute an attractive chart, source accuracy check, high win rate, or an existing gross replay for the experiment.

## Before changing any decision

1. Identify the desk, incumbent version, mechanism, costs, candidate, and a falsifiable prediction. A tactical setup expires in sessions; an ownership thesis is tested over quarters. Do not pool their outcomes or use one to justify the other.
2. Timestamp the registration outside the evaluation run. Freeze the investable universe including delisted instruments, funds, risk limits, agent version and settings, information cutoff, session calendar, costs, control, trial count and future test window. Include all inspected variants and failed attempts. No picking dates or retuning on holdout results. New parameters require a new untouched window.
3. Identify data actually available at each decision. Use original publication times, point-in-time filing vintages and corporate actions. A close signal can first trade at the next executable open. Training labels must finish before the cutoff. Purge overlapping labels and embargo at least five sessions. Replaying an event that inspired a rule is retrospective, not independent validation.
4. State what would disprove the thesis. For each news-derived rule record the primary public source, original publication timestamp in UTC, first actionable session, measured surprise relative to the previously available expectation, deterministic rule and expiry. Separate a headline that **motivated** a change from an input the code **uses**. If no event was used, say so. No invented news or retrospective tagging.
5. For traps, follow every vetoed opportunity under the incumbent rules through the same exit, including profitable opportunities rejected. Record affected dates, counts, avoided losses, forgone gains, costs, turnover, changes in leverage and portfolio interaction. Compare the resulting portfolios, not just the best avoided loss. Never add selected anecdotal P&L to the measured portfolio delta.

## Register and test a revision

Run from a repository checkout. Keep private records outside the repository. The tool reads files and outputs text only; it never trades, fetches quotes or promotes a strategy.

```sh
cargo test --locked --lib mandate::tests
cargo test --locked --example trader_evidence
cargo run --locked --example trader_evidence -- fingerprint --base "$(git rev-parse origin/main)"
# Stage the intended changes to strategy inputs first, then calculate the candidate fingerprint.
cargo run --locked --example trader_evidence -- fingerprint
cargo run --locked --example trader_evidence -- render
cargo run --locked --example trader_evidence -- check --base "$(git rev-parse origin/main)"
```

For routine runs of the offline regression, benchmark, frozen baseline, and ledger checks, reuse `./scripts/verify-trader-benchmarks.sh` (add `--paired-study <file> --trader <slug>` to run `compare`, `--benchmark-input <file>` to run `quant-agent benchmark`, or `--verify-baseline <file>` to check a specific frozen baseline). For read-only actual paper trader diagnostics vs SPY and descriptive drift comparison against the frozen incumbent baseline ([`docs/studies/baselines/baseline-2026-12-23.json`](studies/baselines/baseline-2026-12-23.json), [`docs/studies/baselines/README.md`](studies/baselines/README.md)), reuse `./scripts/verify-trader-performance.sh --compare-baseline docs/studies/baselines/baseline-2026-12-23.json` (descriptive only; always `approval=unproven`). For real-AI-API benchmarking over frozen, strictly causal historical data constrained exclusively to our mandate-scoped Controlled Historical MCP server, use `./scripts/run-controlled-ai-benchmark.sh` ([controlled MCP benchmark guide](controlled-ai-benchmark.md)).

Append one record per desk to [the ledger](studies/ledger.json) for a new source revision. Preserve all prior records and failures. Name a distinct regression per revision. Published result files are immutable. The source fingerprint covers tracked file modes, object IDs and paths in the Rust source, templates, wire definitions, manifest, lock and example agent configuration. It deliberately excludes the ledger and README to avoid a self-referencing commit. Shared source changes require both desks to re-establish their results. When only one desk changes, document the other as a control, not as an improvement. The named regression is an exact library test: zero matches and ignored tests fail. Add an analytical before/after assertion, not a snapshot of a preferred outcome. Replace the entire marked section of the README with `render` output. An absent study renders **Unproven**. Record all five independent reviews and resolve objections before promotion.

## Paired performance evidence

Each desk gets a separate JSON file. For a private local comparison use `cargo run --locked --example trader_evidence -- compare --trader short-term-alpha --input <file>` (or `long-term-player`). A non-qualifying comparison prints its metrics and exits nonzero; malformed inputs are errors. A file for the public ledger belongs at `docs/studies/<id>.json` and must contain **only owner-approved, redistributable, non-identifying return data**, never account identifiers, orders, credentials or private feeds. If data cannot be published, keep it outside this repository and leave public performance unproven.

| Required field | Meaning |
|---|---|
| `before_source`, `after_source` | Exact source fingerprints in the ledger, not the names of the traders. |
| `registration_ref`, `cost_model_ref` | Independently retrievable frozen protocol and common cost schedule. |
| `first_session`, `last_session` | Inclusive held-out dates in `YYYY-MM-DD`; only completed sessions. |
| `attempted_variants` | Positive count of all tried candidates in the research family, including discarded runs. |
| `news` | Array of public `source_ref`, RFC 3339 `available_at` and `decided_at` timestamps, and the actual `rule`. A decision must fall on an observed New York session date, strictly after the source became available. Use `[]` for no events. |
| `vetoes` | Array of unique anonymous `observation_id`, `decision_session`, later `exit_session` and signed `incumbent_net_bp` (contribution relative to initial NAV, **not** trade return). Include every resolved veto, including missed winners. Use `[]` if none. Audit omissions and outstanding vetoes before sign-off. |
| `before`, `after` | Two complete [benchmark inputs](benchmark.md), each with exactly **one** trader of the same mandate, and the identical SPY total-return observations, registration date and evaluation mode. |

Include quiet days and cash drag. Use returns adjusted for external flows and distributions. Charge actual spreads, fees, slippage, borrowing and financing once; repeat with twice the friction using the same trades. That stress does not model changing fills. Gross historical replay is not a cost ledger. Audit session completeness independently: identical omissions in both series cannot always be detected. A reference string alone does not authenticate any observation.

### Acceptance rule

- Compound each series geometrically. Report the candidate minus incumbent and candidate minus SPY in percentage points. Both differences and candidate net growth must be positive under both cost schedules, beyond the numerical tie tolerance. Preserve the [benchmark minimums and drawdown guard](benchmark.md). Candidate maximum drawdown may not worsen versus the incumbent at either cost level.
- Compare **paired log growth** for the same dates. For `n` sessions, use `floor(n / width)` contiguous non-overlapping blocks: width 5 for tactical and 21 for ownership, at least 12 blocks. Boundaries are `floor(j × n / blocks)`, distributing all remainder sessions. A block wins if its cumulative log-growth difference exceeds `1e-9`; a tie is not a win.
- Use the exact upper binomial tail under the null that independent blocks win with probability at most one half. Each of the four tests per desk must clear `0.05 / (8 × attempted_variants)`. For example, 11 wins in 12 blocks gives `13 / 4096`, sufficient for one variant but not two. Too little power means collect more fresh observations, not loosen the rule.
- The sign test examines **consistency**, not average profit. It may reject profitable but infrequent large wins. Non-overlap does not guarantee independence: persistent holdings or common regimes can correlate blocks. Check dependence, exposure, turnover, calendar, equity reconciliation, news timing and source integrity outside the tool. Withhold approval if the assumptions fail. The screen is conditional, not causal proof.

## Release discipline

A PR can document an unproven research change, not claim alpha. The image publishing workflow additionally runs `cargo run --locked --example trader_evidence -- release`. It must fail unless both current desks qualify and the independent reviewer's approved evidence digest matches `APPROVED_TRADER_EVIDENCE` in protected repository configuration. Only an authorized maintainer should set that value after reconciling the entire evidence bundle with the original records and five reviews. Never use the checker to self-approve. This controls that workflow; it does not configure branch protection or control other deployment paths. The approval digest covers the research code, publication workflow, ledger and identified result files. The PR uses the target commit to enforce history and baseline consistency. Push and manual builds check the current source and digest; publishing is gated separately from ordinary CI. New evidence does not authorize trading or deployment.
