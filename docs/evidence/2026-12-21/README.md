# Evidence archive · 2026-12-21 UTC

**Retrospective, not eligible for promotion.** The only observed trader returns here belong to earlier paper versions. The fund screens test separate rules and controls. A repeatable calculation does not prove future returns.

| Frozen record | Contents |
|---|---|
| [historical-results.json](historical-results.json) | Original seven rules at two costs, earlier public paper portfolios, quality caveats, benchmarks and feasibility bounds. |
| [spy-challenge.json](spy-challenge.json) | Full follow-up including the original trials, five additional rules, comparison portfolios, stresses, lost windows, fresh-start outcomes and input fingerprints. |
| [etf-experiments.csv](etf-experiments.csv) · [paper-observations.csv](paper-observations.csv) | Fourteen rule/cost summaries and nine common paper marks (eight returns). |
| [spy-strategy-comparison.csv](spy-strategy-comparison.csv) · [spy-fresh-starts.csv](spy-fresh-starts.csv) | Twenty-seven challenger/control rows and all 5,244 dated fresh-start comparisons. The 756-session windows overlap and are not independent samples. |
| [manifest.sha256](manifest.sha256) | Exact six output hashes plus the two manifests below. CSV exports are preserved views, not additional trials. |
| [inputs.sha256](inputs.sha256) · [source.sha256](source.sha256) | Fifteen frozen private input digests and 73 source, specification, template and dependency file digests. |

The first screen was saved at source revision `ada5bf691e559bddab72b178a4c944ea51342f06`. The common replay source is `6722556a687efa9a014899da75a71a9b42055449`. Use the file digests as the durable identifiers even if commits were later squashed. The portable snapshot contains that historical calculation source plus the verification driver. Use Linux x86-64, Rust and Cargo 1.100.0, the locked dependencies, unmodified files and LF endings. The frozen data include 13 public daily bar exports and two field-limited public system paper exports; no new data requests are needed. Do not post the private inputs in the repository.

[Replay instructions and retention policy](../../reproducibility.md) · [Original findings](../../historical-findings.md) · [Follow-up findings](../../historical-challenge-results.md) · [Research protocol](../../trader-research.md)
