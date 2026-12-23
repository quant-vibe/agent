# Reproducing and evaluating trader changes

**Never treat a repeated calculation as another independent market sample.** A strategy needs both reproducibility and separate evidence of improvement under the [research protocol](trader-research.md). These procedures neither submit orders nor authorize production changes.

## Replay the archived studies

The [2026-12-21 archive](evidence/2026-12-21/README.md) preserves successful and rejected trials together. The Rust verifier checks the archived bytes, all source and input hashes, and the original historical outputs. The public checkout intentionally cannot reconstruct private inputs from hashes. Retain the private package `trader-replay-2026-12-21.zip` and its separately supplied checksum in approved, backed-up storage. Never commit the package or point the replay at refreshed prices. The portable package is a research snapshot, not a full development checkout.

1. Verify the package checksum, then extract into an empty directory **outside any repository**. Use its root as the working directory. Preserve the supplied source, lockfile and exact input bytes. The original build used Linux x86-64 and Rust/Cargo 1.100.0. If dependencies are absent, run `cargo fetch --locked` on an authorized machine first. This fetches build dependencies, not financial data. No broker or model credentials are needed.
2. Run the following. Use a persistent build cache, not a memory-backed temporary mount. The same command works from the pinned development checkout with `--inputs` pointing to the extracted `inputs` directory.

```sh
export CARGO_BUILD_JOBS=3
export CARGO_PROFILE_DEV_DEBUG=0
cargo run --offline --locked --example trader_evidence -- reproduce --inputs ./inputs
```

3. Expect two passes, each matching both original JSON reports byte for byte. The driver starts the historical calculator in separate processes for the paper + original screen and the challenge. For manual inspection the commands are `cargo run --offline --locked --example historical_screen -- --bars ./inputs --paper ./inputs` and `cargo run --offline --locked --example historical_screen -- --bars ./inputs --challenge`. The result tables are checksummed exports, not four more trials. To check the public files alone from inside the archive directory use `sha256sum -c manifest.sha256`.
4. Any difference is a failed reproduction, not permission to replace the baseline. Platform math libraries, toolchain versions, source changes, download revisions and newline conversion can change the bytes. Restore the pinned environment. If that is impossible, report the discrepancy and make any deliberate rebaseline a **new** study. Keep the prior evidence intact.

Public CI runs `cargo test --locked --example trader_evidence --example historical_screen --example benchmark_monitor`, syntax-checks every script in `scripts/*.sh` (`for s in scripts/*.sh; do bash -n -- "$s"; done`), runs `cargo run --locked --example trader_evidence -- check --base "$(git rev-parse origin/main)"`, and validates every committed frozen baseline under [`docs/studies/baselines/`](studies/baselines/README.md) with `cargo run --locked --example benchmark_monitor -- --verify-baseline <file> --repo-root .` from a development checkout (wrapped locally by `./scripts/verify-trader-benchmarks.sh`). These verify the archive, the 5,244 receipt rows against their JSON, immutable history (including every committed `docs/studies/baselines/baseline-*.json`), the versioned ledger, README, paper verifier tests, and named mathematical tests. **Passing public CI is not the private input replay.** Because the archived `2026-12-21` replay verifies `docs/evidence/2026-12-21/source.sha256`, invoke the reusable script with the extracted pinned checkout: `./scripts/verify-trader-benchmarks.sh --skip-default-checks --replay-checkout /path/to/pinned-2026-12-21 --reproduce-inputs /path/to/pinned-2026-12-21/inputs`. For standalone public paper performance snapshots, deterministic offline snapshot replay, and descriptive baseline comparisons, use `./scripts/verify-trader-performance.sh`. The source check is performed only during the full historical replay, so future development does not require pretending the old source is current.

## Every new strategy revision

1. **Register before experimentation.** Record the control and candidate source fingerprints, locked build and runtime configuration, benchmark, trial budget, universe, cutoffs, execution and cost conventions, hypothesis, news availability, rejection criteria, holdout dates and reviewer assignments. Keep the short-term and long-term dossiers separate. Retain the economic explanations, all trials, negative results, limitations and two-sided veto attribution. Do not tune on evaluation dates.
2. **Freeze the raw evidence privately.** Keep sources, original vintages, calendars, prices, corporate actions, events, commands, toolchain and dependencies. Include a nonempty `inputs.sha256` under the private input directory. Use sorted lines of `sha256sum` output: 64 lowercase hex characters, two spaces and a relative filename. List every frozen input except the manifest itself. Do not use absolute paths, parent components or symlinks. Hash this manifest as well. Never store identifiable records or restricted data in Git.
3. **Regenerate the control and candidate independently.** Two distinct verifiers run both versions from clean workspaces using the identical frozen input manifest. Verify source, costs and data before execution. Preserve every run, not just the two most favorable ones. Produce these four private files in each run directory:

| File | Exact content |
|---|---|
| `study.json` | The complete [paired study](trader-research.md#paired-performance-evidence), one mandate only. Both independently generated copies must match the public study exactly. Keep run-specific metadata out of this file. |
| `before.json`, `after.json` | Each is a JSON array in session order. Each object contains `session` (the corresponding full trader session object in the study) and `decision_sha256` (digest of the canonical dated decision and execution record including no-trade days). Preserve the original decision and fill logs privately. |
| `execution.json` | Object with `mandate` (`short_term` or `long_term`), `run_id`, `verifier_id`, `workspace_id`, exact non-secret `command` and `toolchain`, `before_source` and `after_source` matching the study, `inputs_sha256` for the input manifest and `study_sha256` for the study bytes. IDs must be opaque, non-identifying ASCII letters, digits, hyphen, period or underscore. Case and outer whitespace are normalized. |

4. **Issue one receipt per independent run.** From the development checkout, run the following on each verifier's own files. Do not copy a previous result and change an identifier. Record the exact commands and execution logs separately.

```sh
cargo run --offline --locked --example trader_evidence -- receipt \
  --run-dir "$RUN_DIRECTORY" --inputs "$FROZEN_INPUT_DIRECTORY" > "$RECEIPT_FILE"
```

5. **Publish only reviewed non-identifying evidence.** Put the approved paired return file at `docs/studies/<id>.json` and an array of the two receipt objects at `docs/studies/reproductions/<id>.json`. For example, `jq -s '.' "$FIRST_RECEIPT" "$SECOND_RECEIPT"` creates the array. Never publish raw inputs here. The receipt hashes bind the desk, entire study, both decision traces, input manifest, result and execution record. Runs, verifiers and workspaces must differ. The computed outputs and manifests must agree. Receipts are evidence of consistency, **not signatures**: independent reviewers still need to check the original records, verifier independence, omissions and identities before the owner approves the release digest.
6. **Verify and review.** Append the ledger, run `render`, update the README, then run `check` and the tests above. `compare` is diagnostic, not an approval. An absent study stays **Unproven**. A study with no independent replication cannot qualify; incomplete, duplicate, stale or mismatched receipts fail validation. Include the five independent reviewer decisions and any objections in the review record. Changes to retained receipts invalidate approval. A release requires the separate external authorization described in the research protocol.

### Stochastic agents and historical integrity

Freeze the model and prompt versions, tool responses, retrieval timestamps, random-state controls where supported, original outputs and full decision traces. Replaying immutable decisions checks downstream execution and accounting, **not** that a model can generate those decisions again. Separately predeclare and run multiple fresh inference trials, retain failures, and report the dispersion of performance. Never present identical rescoring as independent strategy replication. If fresh regeneration cannot meet the deterministic contract, keep it research-only. Historical screens, approval hashes and model confidence do not guarantee a future profit.
