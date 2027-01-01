# Gateway exit ownership

Recorded on 2027-01-01 before changing the ownership rule. Control source
a5fe82b3f98afb35d416947439649441b27e4c6a0f4b644ac13bb2c12a8ed415.
The preliminary integration at
654c4922b2837b60656fc8744f089c8e0074d594a77254b6281a384e88829baa
failed the unchanged full-flow exit adjustment regression on its first
suite run and all twelve isolated repeats. Two requests were sent for one
permitted adjustment. A later response mismatch cannot undo a request.

For both desks require evidence in an active plan linking a protective
gateway order or its parent to the same instrument and closing direction.
Reject the change if it accepts an unrelated same-symbol order, an expired
plan or a mismatched instrument, or loses a valid linked order. Keep the
existing multi-cycle and gateway tests intact. Missing linkage may delay
an otherwise useful adjustment. No claim about actual broker activity or
financial improvement follows from these software checks.

For financial evaluation retain the paired inputs, frozen timestamps,
universe, execution, costs, drawdown limits, trial budget, embargo and
failure conditions of the [outage study](provider-retry.md) and
[quota protocol](quota-retry.md). Count both avoided changes to unrelated
orders and missed protective adjustments. No paired sessions were opened.
The two reproduction receipts and independent approvals remain outstanding.

The initial linkage fix at a7db52bf passed the original multi-cycle
regression after the shared-symbol fallback was removed. Follow-up review
found that successful updates could still link unrelated lots. Require a
single active plan match for each update and an originating agent prefix
for a gateway leg, including after a callback broadcast.

The first compiled two-lot paper run denied foreign adjustments but failed
to confirm a permitted replacement. The paper gateway marks a new
replacement as submitted with raw status accepted. The client mapped this
pair to unknown. Check this exact pair, retain rejection of conflicting or
unknown statuses, and verify that the second lot survives a state reload.

Revision f13da8a4 passed the two-lot test. A journal written by an earlier
version can already have duplicate order IDs or conflicting parent links.
Require an unambiguous plan before dispatch, use that key for the journal
and both replacement paths, and reject the operation without broker or
journal writes if two active plans claim the same order. No new market
sessions or financial results were used.

The duplicate-ID guard resolves local state at dispatch. Recheck the
selected plan under the journal lock before treating the acknowledgement
as confirmed. Exercise withdrawal, closure and duplication between the
read and the update. Reject mismatches without moving the pending entry.
A mismatch detected after dispatch cannot reverse a broker operation.

Revision 0fb9d35f tested immediate disk updates. Extend the same scenarios
through the end-of-cycle save and reload. Refresh the selected in-memory
plan from the locked snapshot, including withdrawal and sibling additions.
A stale cycle must not restore a withdrawn plan or discard a sibling.
