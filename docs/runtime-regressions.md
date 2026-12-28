# Trader runtime comparison

This is a retrospective engineering benchmark. It does not measure returns or authorize a release. Keep the installed images pinned until the [paired study and replay requirements](trader-research.md) pass.

## Run locally

Use a full checkout with the locked dependencies cached and a compiled gateway. Set `QUANTVIBE_TRADE_GATEWAY_BIN` to its absolute path if it is outside the Cargo target's debug directory. No production account or model credential is required. The gateway journey starts its own temporary paper instance on loopback.

```sh
./scripts/verify-runtime-regressions.sh
./scripts/verify-runtime-regressions.sh --history
./scripts/verify-trader-benchmarks.sh --base "$(git rev-parse origin/main)" --full
```

Use the first command during development. The second also checks the historical fingerprints of failures using Git, jq, Bash and GNU sed. The third runs the repository verification suite. Run these sequentially with exclusive use of the build directory.

Every issue should have a regression at the boundary where the failure was visible. Add the end-to-end journey to the named checks and preserve old observations, including failed runs. Keep the historical denominator fixed. If a new journey cannot run on an older release, report it separately. Missing tests, changed outcomes, skips and a reused library test binary fail this comparison.

## Frozen comparison on 2026-12-28

The common panel was selected before editing. Each desk contributes studies 010 through 015 and prefix-001. The harness imports only test bodies and test-scope compatibility declarations into isolated copies of older source trees. The original live interface lacks the quote refresh functions needed by tactical-010.

| Source | Tactical | Ownership | Total |
| --- | --- | --- | --- |
| Live reference `5477f00` | 1/6, one incompatible | 1/7 | 2/13 |
| Paper reference `41b2502` | 4/7 | 4/7 | 8/14 |
| Main reference `fbe943b` | 7/7 | 7/7 | 14/14 |
| Research candidate `37e54eae4524` | 7/7 | 7/7 | 14/14 |

Both proxy checks already passed on the live reference. The paper reference also passed the configuration, quote, mandate and deterministic selection checks. Its six failures concern prompt structure, closed-session reporting and grounding. The eight checks covering studies 010 through 013 and the six later checks remain part of the candidate suite.

The candidate also runs 28 checks spanning the real gateway process, approval queue, order journal and capacity races, broker outages, delayed fills, callbacks, partial exits, option metadata, account validation and local routing. These include focused mathematical and persistence tests as well as end-to-end tests. They are additional guardrails, with no historical score assigned.

Early runs exposed missing test imports on old source, incompatible quote interfaces, incomplete timestamp inputs, an empty approval client ID and reuse of the paper test binary for the main reference. The harness checks Cargo's fresh-build metadata and exact named results. Raw failure logs and account snapshots stay private.

## Interpreting failures

- A ticket from the approval queue is separate from an acknowledged broker order. A missing response, lookup failure or elapsed timeout is insufficient evidence to resubmit. Verify the client order ID, order history, fills and gateway approval state before resolving an ambiguous submission. The trader can remain blocked on that symbol until the broker confirms the order or the gateway confirms ticket rejection.
- A manual exit can reserve all available shares. A new lot must wait for confirmed coverage without inheriting another order's price or changing its quantity.
- A feed without individual quote timestamps cannot supply a new option entry through the chain fallback. Held contracts remain available for review. Increasing exposure requires current inputs. Risk-reducing orders retain their separate checks.

## Financial evaluation

The frozen paper capture has ten matched intervals with eight consecutive intervals in the longest run. Offline replay reproduced the observations. This capture spans older code, has no simultaneous candidate arm and has no doubled-cost stress run. It cannot establish financial non-regression.

A code comparison needs distinct builds of the incumbent and candidate with the same frozen information at every decision time. Changing a template in a single binary cannot measure changes to order submission or exit management. Register the two desks separately, preserve the original data vintages and compare against both the incumbent and total-return SPY. Apply next-open execution, normal and doubled costs, drawdown limits and the existing statistical tests. Retain losing periods, missed opportunities and independent regeneration receipts. The [release rule](trader-research.md) remains unchanged.
