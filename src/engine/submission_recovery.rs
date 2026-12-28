use super::*;
use crate::broker::OrderStatusSnapshot;
use crate::symbols::symbols_equal;

// Only a successful broker lookup can turn a pre-submit client key into a
// broker order reference. Never submit another order from the recovery path.
pub(super) async fn recover(
    broker: &dyn Broker,
    store: &RuntimeStateStore,
    state: &mut AgentRuntimeState,
    ledger: &VelocityLedger,
) -> std::io::Result<()> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    if !state.can_journal_order()
        || state.pending_exit_plans.len() >= crate::state::MAX_PENDING_ORDER_RECORDS
    {
        let ids: Vec<_> = state
            .pending_orders
            .iter()
            .filter(|(k, r)| !r.completed && **k != r.client_order_id)
            .map(|(k, _)| k.clone())
            .collect();
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let start = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % ids.len().max(1);
        for key in ids.iter().cycle().skip(start).take(ids.len().min(4)) {
            let Ok(result) = tokio::time::timeout_at(deadline, broker.get_order_status(key)).await
            else {
                break;
            };
            if let Ok(status) = result {
                let mut cleared = false;
                store.update(|disk| cleared = retire_unfilled(disk, key, &status))?;
                if cleared {
                    retire_unfilled(state, key, &status);
                    break;
                }
            }
        }
    }
    let pending: Vec<_> = state
        .pending_orders
        .iter()
        .filter(|(k, r)| !r.completed && **k == r.client_order_id)
        .map(|(k, _)| k.clone())
        .collect();
    if pending.is_empty() {
        return Ok(());
    }
    // Rotate the first lookup so an unreachable order cannot starve the tail.
    static CURSOR: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let start = CURSOR.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % pending.len();
    for cid in pending
        .iter()
        .cycle()
        .skip(start)
        .take(pending.len().min(8))
    {
        let result = tokio::time::timeout_at(deadline, broker.lookup_submission(cid)).await;
        let Ok(result) = result else { break };
        let Ok((snapshot, side)) = result else {
            if let Some(ticket) = state.pending_gateway_tickets.get(cid).cloned() {
                let check = broker.approval_rejected(&ticket, &state.pending_orders[cid].symbol);
                if matches!(tokio::time::timeout_at(deadline, check).await, Ok(true)) {
                    let mut cleared = false;
                    store.update(|disk| cleared = clear_rejected(disk, cid, &ticket))?;
                    if cleared {
                        clear_rejected(state, cid, &ticket);
                        ledger.remove_entry(cid)?;
                        continue;
                    }
                }
            }
            tracing::warn!("submission acknowledgment still unresolved");
            continue;
        };
        let mut bound = false;
        let disk = store.update(|disk| {
            bound = bind(disk, cid, &snapshot, side);
        })?;
        if bound {
            let oid = snapshot.broker_order_ref.trim();
            state.pending_gateway_tickets.remove(cid);
            state.pending_orders.remove(cid);
            state.pending_exit_plans.remove(cid);
            if let Some(saved) = disk.pending_orders.get(oid) {
                state.record_pending_order(oid, saved.clone());
            }
            if let Some(saved) = disk.pending_exit_plans.get(oid) {
                state.record_pending_exit_plan(saved.clone());
            }
        }
    }
    Ok(())
}

pub(super) fn retire_unfilled(
    state: &mut AgentRuntimeState,
    key: &str,
    status: &OrderStatusSnapshot,
) -> bool {
    let Some(order) = state.pending_orders.get(key) else {
        return false;
    };
    if order.completed
        || order.streak_applied
        || order.client_order_id.is_empty()
        || key == order.client_order_id
        || status.broker_order_ref != key
        || order.client_order_id != status.client_order_id
        || !symbols_equal(&status.symbol, &order.symbol)
        || !status.quantity.is_positive()
        || !status.filled_quantity.is_zero()
        || status.filled_avg_price.is_some()
        || status.filled_at_utc.is_some()
        || !crate::broker::is_final_cancellation(&status.status)
        || state.pending_exit_plans.get(key).is_some_and(|p| {
            p.client_order_id != order.client_order_id
                || !matches!(
                    p.status,
                    PendingExitPlanStatus::AwaitingEntryFill | PendingExitPlanStatus::Canceled
                )
                || !p.exit_order_ids.is_empty()
        })
    {
        return false;
    }
    state.complete_pending_order(key);
    if let Some(plan) = state.pending_exit_plans.get_mut(key) {
        plan.status = PendingExitPlanStatus::Canceled;
        plan.updated_at_utc = Utc::now().to_rfc3339();
    }
    true
}

fn clear_rejected(state: &mut AgentRuntimeState, cid: &str, ticket: &str) -> bool {
    if ticket.is_empty()
        || state
            .pending_gateway_tickets
            .get(cid)
            .is_none_or(|v| v != ticket)
        || !state
            .pending_orders
            .get(cid)
            .is_some_and(|r| !r.completed && r.client_order_id == cid)
        || state.pending_exit_plans.values().any(|p| {
            p.client_order_id == cid
                && (!p.entry_order_id.is_empty() || !p.exit_order_ids.is_empty())
        })
    {
        return false;
    }
    state.pending_gateway_tickets.remove(cid);
    state.pending_orders.remove(cid);
    state.pending_exit_plans.remove(cid);
    true
}

pub(crate) fn unresolved(state: &AgentRuntimeState, symbol: &str, side: Option<OrderSide>) -> bool {
    state.pending_orders.iter().any(|(key, r)| {
        !r.completed
            && key == &r.client_order_id
            && symbols_equal(&r.symbol, symbol)
            && side.is_none_or(|s| s == r.side)
    })
}

pub(super) fn independent_fill(
    state: &AgentRuntimeState,
    status: &OrderStatusSnapshot,
    order_id: &str,
    symbol: &str,
) -> bool {
    !order_id.trim().is_empty()
        && status.broker_order_ref == order_id
        && symbols_equal(&status.symbol, symbol)
        && !status.client_order_id.trim().is_empty()
        && !state
            .pending_orders
            .values()
            .any(|r| r.client_order_id == status.client_order_id)
}

pub(super) async fn journal_then_submit(
    store: &RuntimeStateStore,
    state: &mut AgentRuntimeState,
    completed: &BTreeSet<String>,
    removed: &BTreeSet<String>,
    cid: &str,
    ledger: Option<&VelocityLedger>,
    submit: impl std::future::Future<Output = Result<OrderSubmission, BrokerError>>,
) -> std::io::Result<Result<OrderSubmission, BrokerError>> {
    let persisted = if state
        .pending_orders
        .get(cid)
        .is_some_and(|r| r.client_order_id == cid && !r.completed)
    {
        write_runtime_state(store, state, completed, removed)
    } else {
        Err(std::io::Error::other("pending order missing from journal"))
    };
    if let Err(err) = persisted {
        state.pending_orders.remove(cid);
        state.pending_exit_plans.remove(cid);
        if let Some(ledger) = ledger {
            if let Err(error) = ledger.remove_entry(cid) {
                tracing::error!(%error, "failed to release unsent order reservation");
            }
        }
        return Err(err);
    }
    Ok(submit.await)
}

fn bind(
    state: &mut AgentRuntimeState,
    cid: &str,
    snapshot: &OrderStatusSnapshot,
    side: OrderSide,
) -> bool {
    let oid = snapshot.broker_order_ref.trim();
    let Some(pending) = state.pending_orders.get(cid) else {
        return false;
    };
    if cid.is_empty()
        || oid.is_empty()
        || oid == cid
        || pending.completed
        || snapshot.client_order_id != cid
        || pending.client_order_id != cid
        || snapshot.symbol.is_empty()
        || !symbols_equal(&snapshot.symbol, &pending.symbol)
        || side != pending.side
        || state.pending_orders.contains_key(oid)
        || state.pending_exit_plans.get(oid).is_some_and(|plan| {
            plan.client_order_id != cid
                || plan.entry_order_id != oid
                || plan.side != side
                || !symbols_equal(&plan.symbol, &snapshot.symbol)
        })
    {
        return false;
    }
    if let Some(plan) = state.pending_exit_plans.get(cid) {
        if !plan.entry_order_id.is_empty()
            || plan.client_order_id != cid
            || plan.side != side
            || !symbols_equal(&plan.symbol, &snapshot.symbol)
        {
            return false;
        }
    }
    state.pending_gateway_tickets.remove(cid);
    if let Some(mut plan) = state.pending_exit_plans.remove(cid) {
        if !state.pending_exit_plans.contains_key(oid) {
            plan.entry_order_id = oid.to_owned();
            state.record_pending_exit_plan(plan);
        }
    }
    if let Some(record) = state.pending_orders.remove(cid) {
        state.record_pending_order(oid, record);
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn orphaned_submission_rebinds_exact_order_and_exit_together() {
        let tmp = tempfile::tempdir().unwrap();
        let store = RuntimeStateStore::new(tmp.path().join("recovery.json"));
        let mut state = AgentRuntimeState::default();
        let now = Utc::now().to_rfc3339();
        let record = serde_json::json!({
            "client_order_id":"ag_entry", "symbol":"SPY","side":OrderSide::Buy,
            "created_at_utc":now,"rationale":"retained"
        });
        state.record_pending_order("ag_entry", serde_json::from_value(record.clone()).unwrap());
        let mut plan = record;
        plan["entry_order_id"] = "".into();
        plan["asset_type"] = serde_json::json!(crate::risk::AssetType::Equity);
        plan["qty"] = serde_json::json!(FixedDecimal::from_i64(1).unwrap());
        state.record_pending_exit_plan(serde_json::from_value(plan).unwrap());
        store.save(&state).unwrap();
        let mut status = OrderStatusSnapshot {
            broker_order_ref: "oid".into(),
            client_order_id: "ag_entry".into(),
            symbol: "SPY".into(),
            status: "new".into(),
            quantity: FixedDecimal::from_i64(1).unwrap(),
            filled_quantity: FixedDecimal::ZERO,
            filled_avg_price: None,
            filled_at_utc: None,
        };
        let mut queued = store.load().unwrap();
        queued
            .pending_gateway_tickets
            .insert("ag_entry".into(), "ticket".into());
        assert!(!clear_rejected(&mut queued, "ag_entry", "other"));
        assert!(clear_rejected(&mut queued, "ag_entry", "ticket"));
        assert!(!unresolved(&queued, "SPY", None));
        assert!(queued.pending_exit_plans.is_empty());
        let mut disk = store.load().unwrap();
        assert!(unresolved(&disk, "SPY", None));
        assert!(unresolved(&disk, "SPY", Some(OrderSide::Buy)));
        assert!(!unresolved(&disk, "SPY", Some(OrderSide::Sell)));
        assert!(!unresolved(&disk, "QQQ", None));
        assert!(!bind(&mut disk, "ag_entry", &status, OrderSide::Sell));
        status.symbol = "QQQ".into();
        assert!(!bind(&mut disk, "ag_entry", &status, OrderSide::Buy));
        status.symbol = "SPY".into();
        assert!(!independent_fill(&disk, &status, "oid", "SPY"));
        status.client_order_id = "other".into();
        assert!(independent_fill(&disk, &status, "oid", "SPY"));
        assert!(!independent_fill(&disk, &status, "different", "SPY"));
        assert!(!bind(&mut disk, "ag_entry", &status, OrderSide::Buy));
        status.client_order_id = "ag_entry".into();
        store
            .update(|s| assert!(bind(s, "ag_entry", &status, OrderSide::Buy)))
            .unwrap();
        let mut after = store.load().unwrap();
        assert!(!unresolved(&after, "SPY", None));
        assert_eq!(after.pending_orders["oid"].rationale, "retained");
        assert_eq!(after.pending_exit_plans["oid"].entry_order_id, "oid");
        assert!(!after.pending_exit_plans.contains_key("ag_entry"));
        assert!(!after.pending_orders.contains_key("ag_entry"));
        assert!(!bind(&mut after, "ag_entry", &status, OrderSide::Buy));
    }
}
