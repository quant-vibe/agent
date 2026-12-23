# AI trader contributor instructions

Read and follow [AGENTS.md](AGENTS.md#required-before-every-ai-trader-change) before making changes. It is the authoritative policy. Every AI trader strategy change must meet the [research](docs/trader-research.md), [independent reproduction](docs/reproducibility.md), [offline benchmark](docs/benchmark.md), and [paper monitor](docs/benchmark-monitor.md) requirements. One run is not evidence of a verified improvement.

Use the frozen incumbent baseline ([`docs/studies/baselines/baseline-2026-12-23.json`](docs/studies/baselines/baseline-2026-12-23.json), [`docs/studies/baselines/README.md`](docs/studies/baselines/README.md)) and reusable verification scripts instead of ad-hoc commands:

- `./scripts/verify-trader-performance.sh` — read-only observed paper trader performance vs split/dividend-adjusted SPY and frozen baseline checks (supports `--compare-baseline <FILE>`, `--verify-baseline <FILE>`, `--write-baseline <FILE> --baseline-id <ID>` with `--from-snapshot`/`--save-snapshot`, `--days`, `--save-snapshot <DIR_OUTSIDE_REPO>`, `--from-snapshot <DIR>`, `--json`, `--state <DIR> [--verify]`). Descriptive diagnostics stay `approval=unproven` (`eligible_for_promotion: false`).
- `./scripts/verify-trader-benchmarks.sh` — offline mathematical regressions, ledger & README checks, frozen baseline validation (`docs/studies/baselines/baseline-*.json`, `--verify-baseline <FILE>`), `quant-agent benchmark` (`--benchmark-input`), paired `trader_evidence compare` (`--paired-study --trader`), and frozen archive replay (`--replay-checkout <PINNED_DIR> --reproduce-inputs <DIR>`).

