//! Protective exits share the entry/approval journal. Never consider a queue ticket
//! evidence of a resting order, and never release a reservation on a lost response.
use super::*;
use crate::broker::OrderStatusSnapshot;
use crate::engine::submission_recovery::ObservedOrders;
use crate::state::{PendingExitOwner, PendingOrderRecord};

fn matching_fill(
    order: &OrderIntent,
    fill: &crate::broker::BrokerFill,
    snap: &OrderStatusSnapshot,
    side: OrderSide,
) -> bool {
    fill.side == order.side
        && symbols_equal(&fill.symbol, &order.symbol)
        && fill.asset_type == order.asset_type
        && fill.quantity == order.quantity
        && fill.fill_price.is_positive()
        && side == order.side
        && snap.client_order_id == order.client_order_id
        && !snap.broker_order_ref.trim().is_empty()
        && snap.broker_order_ref == fill.broker_order_ref
        && symbols_equal(&snap.symbol, &order.symbol)
        && snap.status.eq_ignore_ascii_case("filled")
        && snap.quantity == order.quantity
        && snap.filled_quantity == order.quantity
        && snap.filled_avg_price == Some(fill.fill_price)
}

pub(crate) fn resting(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "accepted" | "new" | "submitted" | "partially_filled" | "open" | "working"
    )
}

pub(crate) fn outstanding(snap: &OrderStatusSnapshot) -> bool {
    resting(&snap.status)
        && snap.quantity.is_positive()
        && !snap.filled_quantity.is_negative()
        && snap.filled_quantity < snap.quantity
        && (snap.status.trim().eq_ignore_ascii_case("partially_filled")
            == snap.filled_quantity.is_positive())
}

pub(crate) fn valid_resize(
    old: &OpenOrder,
    snapshot: &OrderStatusSnapshot,
    remaining: FixedDecimal,
) -> bool {
    !snapshot.broker_order_ref.trim().is_empty()
        && !snapshot.client_order_id.trim().is_empty()
        && snapshot.broker_order_ref != snapshot.client_order_id
        && symbols_equal(&old.symbol, &snapshot.symbol)
        && outstanding(snapshot)
        && snapshot.filled_quantity == old.filled_quantity
        && snapshot.quantity.checked_sub(snapshot.filled_quantity) == Ok(remaining)
}

pub(super) async fn resize(
    broker: &dyn Broker,
    old: &OpenOrder,
    req: &crate::broker::ReplaceOrderRequest,
    remaining: FixedDecimal,
) -> Result<OrderStatusSnapshot, String> {
    let snapshot = broker
        .replace_order(&old.broker_order_ref, req)
        .await
        .map_err(|err| format!("protective exit resize unconfirmed: {err}"))?;
    if !valid_resize(old, &snapshot, remaining) {
        return Err("protective exit resize confirmation mismatch".into());
    }
    Ok(snapshot)
}

pub(crate) fn rekey_replacement(
    state: &mut AgentRuntimeState,
    old: &OpenOrder,
    new: &OrderStatusSnapshot,
) -> bool {
    if old.broker_order_ref != new.broker_order_ref
        && state.pending_orders.contains_key(&new.broker_order_ref)
    {
        return false;
    }
    let Some(prior) = state.pending_orders.get(&old.broker_order_ref) else {
        // Legacy resting exits may predate the journal.
        return true;
    };
    if prior.client_order_id != old.client_order_id
        || prior.side != old.side
        || !symbols_equal(&prior.symbol, &old.symbol)
        || state.pending_orders.iter().any(|(key, other)| {
            key != &old.broker_order_ref && other.client_order_id == new.client_order_id
        })
    {
        return false;
    }
    let mut record = prior.clone();
    record.client_order_id = new.client_order_id.clone();
    if old.broker_order_ref != new.broker_order_ref {
        if state.replaced_exit_refs.len() >= crate::state::MAX_PENDING_ORDER_RECORDS
            || state.replaced_exit_refs.contains_key(&new.broker_order_ref)
        {
            return false;
        }
        for active in state.replaced_exit_refs.values_mut() {
            if *active == old.broker_order_ref {
                active.clone_from(&new.broker_order_ref);
            }
        }
        state
            .replaced_exit_refs
            .insert(old.broker_order_ref.clone(), new.broker_order_ref.clone());
        record.completed = false;
    }
    state.pending_orders.remove(&old.broker_order_ref);
    state.record_pending_order(&new.broker_order_ref, record);
    true
}

pub(crate) fn confirmed_cancel(snap: &OrderStatusSnapshot) -> bool {
    crate::broker::is_final_cancellation(&snap.status)
        && snap.quantity.is_positive()
        && snap.filled_quantity.is_zero()
        && snap.filled_avg_price.is_none()
        && snap.filled_at_utc.is_none()
}

fn settled(snap: &OrderStatusSnapshot, fill_seen: bool) -> bool {
    confirmed_cancel(snap)
        || (fill_seen
            && snap.filled_avg_price.is_some_and(|px| px.is_positive())
            && snap.filled_quantity.is_positive()
            && snap.filled_quantity <= snap.quantity
            && (crate::broker::is_final_cancellation(&snap.status)
                || (snap.status.eq_ignore_ascii_case("filled")
                    && snap.filled_quantity == snap.quantity)))
}

// Absence from an open-order list is not proof that a prior close was canceled.
pub(crate) async fn verify_visibility(
    before: &AgentRuntimeState,
    broker: &dyn Broker,
    symbol: &str,
    side: OrderSide,
    open: &[OpenOrder],
) -> Result<(), String> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    for (oid, prior) in &before.pending_orders {
        // completed means a first fill was accounted, not that no remainder can execute.
        if prior.side != side
            || !symbols_equal(&prior.symbol, symbol)
            || oid == &prior.client_order_id
        {
            continue;
        }
        if open.iter().any(|o| {
            o.broker_order_ref == *oid
                && o.client_order_id == prior.client_order_id
                && symbols_equal(&o.symbol, symbol)
                && o.side == side
                && o.remaining_quantity.is_positive()
        }) {
            continue;
        }
        let result = tokio::time::timeout_at(deadline, broker.get_order_status(oid)).await;
        if !matches!(result, Ok(Ok(ref snap))
            if snap.broker_order_ref == *oid && snap.client_order_id == prior.client_order_id
                && symbols_equal(&snap.symbol, symbol)
                && settled(snap, prior.completed))
        {
            return Err("prior close absent from open orders without confirmed settlement".into());
        }
    }
    Ok(())
}

impl AgentRuntimeState {
    pub(crate) fn reject_exit(&mut self, cid: &str) {
        self.pending_exit_owners.remove(cid);
    }

    // Called only after recovery matches client ID, broker ID, side and symbol.
    pub(crate) fn matches_exit(&self, cid: &str, snapshot: &OrderStatusSnapshot) -> bool {
        self.pending_exit_owners
            .get(cid)
            .is_none_or(|PendingExitOwner(_, _, expected)| {
                expected.is_positive()
                    && snapshot.quantity == *expected
                    && (outstanding(snapshot)
                        || (snapshot.is_terminal()
                            && (crate::broker::is_final_cancellation(&snapshot.status)
                                || (snapshot.status.eq_ignore_ascii_case("filled")
                                    && snapshot.filled_quantity == *expected))
                            && !snapshot.filled_quantity.is_negative()
                            && snapshot.filled_quantity <= *expected))
            })
    }

    pub(crate) fn bind_exit(&mut self, cid: &str, snapshot: &OrderStatusSnapshot) {
        if !self.matches_exit(cid, snapshot) {
            return;
        }
        if snapshot.is_terminal() {
            self.reject_exit(cid);
        } else if outstanding(snapshot) {
            self.attach_exit(cid, &snapshot.broker_order_ref);
        }
    }

    fn attach_exit(&mut self, cid: &str, oid: &str) {
        let Some(PendingExitOwner(key, partial, _)) = self.pending_exit_owners.remove(cid) else {
            return;
        };
        let Some(plan) = self.pending_exit_plans.get_mut(&key) else {
            return;
        };
        if plan.status.is_terminal() || oid.trim().is_empty() {
            return;
        }
        if !plan.exit_order_ids.iter().any(|id| id == oid) {
            plan.exit_order_ids.push(oid.to_owned());
        }
        if let Some(qty) = partial {
            plan.qty = qty;
            plan.status = PendingExitPlanStatus::PartiallyProtected;
        } else if plan.status != PendingExitPlanStatus::PartiallyProtected {
            plan.status = PendingExitPlanStatus::ExitOrderPlaced;
        }
        plan.updated_at_utc = Utc::now().to_rfc3339();
    }
}

// Reserve before canceling a TP for replacement. Dropping a preflight that never
// reached the POST releases only its own unsent order.
pub(crate) struct Reservation<'a> {
    store: &'a RuntimeStateStore,
    cid: String,
    unsent: bool,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if self.unsent {
            if let Err(err) = self.release() {
                tracing::error!(error = %err, "failed releasing unsent protective exit");
            }
        }
    }
}

impl<'a> Reservation<'a> {
    pub(crate) fn reserve(
        store: &'a RuntimeStateStore,
        before: &AgentRuntimeState,
        plan: Option<&PendingExitPlan>,
        order: &OrderIntent,
        basis: FixedDecimal,
        partial: Option<FixedDecimal>,
    ) -> Result<Self, String> {
        let cid = order.client_order_id.as_str();
        let record = PendingOrderRecord {
            client_order_id: cid.to_owned(),
            symbol: order.symbol.clone(),
            side: order.side,
            intent_commit_id: String::new(),
            intent_reveal_nonce: String::new(),
            close_avg_cost: basis.is_positive().then_some(basis),
            created_at_utc: Utc::now().to_rfc3339(),
            streak_applied: false,
            rationale: order.rationale.clone(),
            run_id: String::new(),
            completed: false,
        };
        ObservedOrders::capture(before)
            .reserve(store, &record, true, |disk| {
                let key = if let Some(plan) = plan {
                    let Some(key) =
                        disk.find_exit_plan_key(&plan.entry_order_id, &plan.client_order_id)
                    else {
                        return;
                    };
                    if disk.pending_exit_plans.get(&key) != Some(plan)
                        || plan.status.is_terminal()
                        || order.side == plan.side
                        || !symbols_equal(&order.symbol, &plan.symbol)
                    {
                        return;
                    }
                    key
                } else {
                    String::new()
                };
                disk.record_pending_order(cid, record.clone());
                disk.pending_exit_owners.insert(
                    cid.to_owned(),
                    PendingExitOwner(key, partial, order.quantity),
                );
            })
            .map_err(|err| format!("protective exit reservation refused: {err}"))?;
        Ok(Self {
            store,
            cid: cid.to_owned(),
            unsent: true,
        })
    }

    fn release(&self) -> std::io::Result<()> {
        self.store.update(|state| {
            if state.pending_exit_owners.contains_key(&self.cid)
                && state
                    .pending_orders
                    .get(&self.cid)
                    .is_some_and(|r| r.client_order_id == self.cid)
            {
                state.reject_exit(&self.cid);
                state.pending_orders.remove(&self.cid);
                state.pending_gateway_tickets.remove(&self.cid);
            }
        })?;
        Ok(())
    }

    pub(crate) async fn submit(
        mut self,
        broker: &dyn Broker,
        order: &OrderIntent,
        basis: FixedDecimal,
    ) -> Result<OrderSubmission, String> {
        let cid = self.cid.as_str();
        if cid != order.client_order_id {
            return Err("protective client ID changed after preflight".into());
        }
        // Reconciliation can change the available quantity between preview
        // and cancellation. Bind recovery to the actual outbound order.
        let mut confirmed = false;
        self.store
            .update(|state| {
                if !order.quantity.is_positive()
                    || !state.pending_orders.get(cid).is_some_and(|record| {
                        !record.completed
                            && record.client_order_id == cid
                            && record.side == order.side
                            && symbols_equal(&record.symbol, &order.symbol)
                    })
                {
                    return;
                }
                if let Some(owner) = state.pending_exit_owners.get_mut(cid) {
                    owner.2 = order.quantity;
                    confirmed = true;
                }
            })
            .map_err(|err| err.to_string())?;
        if !confirmed {
            return Err("protective order reservation changed".into());
        }
        self.unsent = false;
        let submission = match broker.submit_order(order, Some(basis)).await {
            Ok(submission) => submission,
            Err(err) => {
                if crate::approvals::is_definitive_broker_rejection(&err) {
                    self.release().map_err(|e| e.to_string())?;
                }
                return Err(err.to_string());
            }
        };
        let (oid, resting) = match &submission {
            OrderSubmission::Pending {
                client_order_id,
                broker_order_ref,
                status,
            } => {
                if client_order_id != cid {
                    return Err("protective client ID mismatch".into());
                }
                if status.trim().eq_ignore_ascii_case("pending_approval") {
                    self.store
                        .update(|state| {
                            if state.pending_exit_owners.contains_key(cid)
                                && !broker_order_ref.trim().is_empty()
                                && broker_order_ref != cid
                            {
                                state
                                    .pending_gateway_tickets
                                    .insert(cid.to_owned(), broker_order_ref.clone());
                            }
                        })
                        .map_err(|err| err.to_string())?;
                    return Err("gateway approval pending; exit protection unconfirmed".into());
                }
                if !resting(status) {
                    return Err("unconfirmed protective order status".into());
                }
                (broker_order_ref.trim(), true)
            }
            OrderSubmission::Filled(fill) => {
                let Ok(Ok((snap, side))) =
                    tokio::time::timeout(Duration::from_secs(3), broker.lookup_submission(cid))
                        .await
                else {
                    return Err("protective fill identity unavailable".into());
                };
                if !matching_fill(order, fill, &snap, side) {
                    return Err("protective fill confirmation mismatch".into());
                }
                (fill.broker_order_ref.trim(), false)
            }
        };
        if oid.is_empty() || oid == cid {
            return Err("protective order missing a distinct broker reference".into());
        }
        let mut bound = false;
        self.store
            .update(|state| {
                if !state.pending_exit_owners.contains_key(cid)
                    || state.pending_orders.contains_key(oid)
                {
                    return;
                }
                let Some(record) = state.pending_orders.remove(cid) else {
                    return;
                };
                if resting {
                    state.attach_exit(cid, oid);
                } else {
                    state.reject_exit(cid);
                }
                state.pending_gateway_tickets.remove(cid);
                state.record_pending_order(oid, record);
                bound = true;
            })
            .map_err(|err| err.to_string())?;
        if !bound {
            return Err("protective order needs broker reconciliation".into());
        }
        Ok(submission)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::{gateway::TradeGatewayBroker, BrokerFill};
    use crate::config::ExecutionEnv;

    fn order() -> OrderIntent {
        serde_json::from_value(json!({
            "client_order_id":"exit_ag_entry_auto","symbol":"SPY","asset_type":AssetType::Equity,
            "side":OrderSide::Sell,"order_type":OrderType::Limit,"quantity":FixedDecimal::ONE,
            "limit_price":FixedDecimal::from_i64(105).unwrap(),"rationale":"protective close"
        }))
        .unwrap()
    }

    fn plan() -> PendingExitPlan {
        let now = Utc::now().to_rfc3339();
        serde_json::from_value(json!({
            "client_order_id":"ag_entry","entry_order_id":"entry","symbol":"SPY",
            "asset_type":AssetType::Equity,"side":OrderSide::Buy,"qty":FixedDecimal::ONE,
            "take_profit_price":FixedDecimal::from_i64(105).unwrap(),
            "created_at_utc":now, "updated_at_utc":now
        }))
        .unwrap()
    }

    fn status() -> OrderStatusSnapshot {
        OrderStatusSnapshot {
            broker_order_ref: "broker-close".into(),
            client_order_id: order().client_order_id,
            symbol: "SPY".into(),
            status: "accepted".into(),
            quantity: FixedDecimal::ONE,
            filled_quantity: FixedDecimal::ZERO,
            filled_avg_price: None,
            filled_at_utc: None,
        }
    }

    #[test]
    fn protective_status_and_fill_need_affirmative_broker_evidence() {
        let mut snap = status();
        let order = order();
        for status in [
            "",
            "unknown",
            "rejected",
            "pending_approval",
            "pending_cancel",
            "filled",
        ] {
            assert!(!resting(status));
        }
        for status in ["new", "accepted", "submitted", "partially_filled"] {
            assert!(resting(status));
        }
        let px = order.limit_price.unwrap();
        let fill = BrokerFill {
            client_fill_id: "close-fill".into(),
            broker_order_ref: snap.broker_order_ref.clone(),
            symbol: order.symbol.clone(),
            asset_type: order.asset_type,
            side: order.side,
            order_type: order.order_type,
            quantity: order.quantity,
            fill_price: px,
            notional: px,
            fee: FixedDecimal::ZERO,
            realized_pnl: FixedDecimal::ZERO,
            option_type: None,
            strike: None,
            expiration: None,
            executed_at_utc: Utc::now().to_rfc3339(),
            rationale: order.rationale.clone(),
        };
        snap.filled_quantity = order.quantity;
        snap.filled_avg_price = Some(px);
        assert!(!matching_fill(&order, &fill, &snap, order.side));
        snap.status = "filled".into();
        assert!(matching_fill(&order, &fill, &snap, order.side));
        assert!(!matching_fill(&order, &fill, &snap, OrderSide::Buy));
        let mut wrong = snap.clone();
        wrong.client_order_id = "other".into();
        assert!(!matching_fill(&order, &fill, &wrong, order.side));
        wrong = snap.clone();
        wrong.broker_order_ref = "other".into();
        assert!(!matching_fill(&order, &fill, &wrong, order.side));
        wrong = snap.clone();
        wrong.symbol = "QQQ".into();
        assert!(!matching_fill(&order, &fill, &wrong, order.side));
        snap.filled_quantity = FixedDecimal::ZERO;
        assert!(!matching_fill(&order, &fill, &snap, order.side));
    }

    fn open_exit() -> OpenOrder {
        let order = order();
        let mut raw = serde_json::to_value(&order).unwrap();
        raw["broker_order_ref"] = "broker-close".into();
        raw["remaining_quantity"] = json!(order.quantity);
        raw["filled_quantity"] = json!(FixedDecimal::ZERO);
        raw["status"] = "accepted".into();
        serde_json::from_value(raw).unwrap()
    }

    #[test]
    fn oco_cancel_requires_same_order_final_zero_and_resize_requires_positive_remainder() {
        use crate::exit_oco_upgrade::matches_cancellation;
        let old = open_exit();
        let mut snap = status();
        snap.status = "canceled".into();
        assert!(matches_cancellation(&old, &snap));
        for field in ["client_order_id", "broker_order_ref", "symbol"] {
            let mut raw = serde_json::to_value(&snap).unwrap();
            raw[field] = "different".into();
            assert!(!matches_cancellation(
                &old,
                &serde_json::from_value(raw).unwrap()
            ));
        }
        snap.status = "done_for_day".into();
        assert!(!matches_cancellation(&old, &snap));
        snap.status = "canceled".into();
        snap.quantity = FixedDecimal::from_i64(2).unwrap();
        assert!(!matches_cancellation(&old, &snap));
        snap.quantity = old.quantity;
        snap.filled_quantity = old.quantity;
        assert!(!matches_cancellation(&old, &snap));
        snap.filled_quantity = FixedDecimal::ZERO;
        snap.filled_at_utc = Some(Utc::now().to_rfc3339());
        assert!(!matches_cancellation(&old, &snap));
        snap = status();
        let remaining = FixedDecimal::from_i64(2).unwrap();
        assert!(!valid_resize(&old, &snap, remaining));
        snap.quantity = remaining;
        snap.broker_order_ref = "replacement".into();
        assert!(valid_resize(&old, &snap, remaining));
        snap.status = "pending_replace".into();
        assert!(!valid_resize(&old, &snap, remaining));
        snap.status = "accepted".into();
        snap.broker_order_ref.clear();
        assert!(!valid_resize(&old, &snap, remaining));
        snap.broker_order_ref = "replacement".into();
        snap.filled_quantity = remaining;
        assert!(!valid_resize(&old, &snap, remaining));
        snap.filled_quantity = FixedDecimal::ONE;
        assert!(!settled(&snap, true));
        snap.status = "filled".into();
        snap.filled_avg_price = Some(FixedDecimal::from_i64(105).unwrap());
        assert!(!settled(&snap, true));
        snap.filled_quantity = remaining;
        assert!(settled(&snap, true));
    }

    #[test]
    fn recovered_partial_exit_stays_monitored_after_rearm() {
        let mut st = AgentRuntimeState::default();
        let mut plan = plan();
        plan.status = PendingExitPlanStatus::PartiallyProtected;
        st.record_pending_exit_plan(plan);
        let snap = status();
        st.pending_exit_owners.insert(
            snap.client_order_id.clone(),
            PendingExitOwner("entry".into(), None, snap.quantity),
        );
        st.bind_exit(&snap.client_order_id, &snap);
        let saved = &st.pending_exit_plans["entry"];
        assert_eq!(saved.status, PendingExitPlanStatus::PartiallyProtected);
        assert_eq!(saved.exit_order_ids, [snap.broker_order_ref]);
    }

    #[tokio::test]
    async fn uncertain_exit_survives_restart_and_blocks_a_second_client_id_e2e() {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let broker = TradeGatewayBroker::new(
            format!("http://{}", socket.local_addr().unwrap()),
            None,
            ExecutionEnv::Paper,
            true,
            false,
            false,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.json");
        let store = RuntimeStateStore::new(path.clone());
        let plan = plan();
        let before = store
            .update(|s| s.record_pending_exit_plan(plan.clone()))
            .unwrap();
        let mut order = order();
        let px = FixedDecimal::from_i64(100).unwrap();
        let reserve =
            || Reservation::reserve(&store, &before, Some(&plan), &order, px, None).unwrap();
        // Cancel/replace aborted before dispatch. No stuck reservation, even on stale merge.
        let unsent = reserve();
        let mut during = store.load().unwrap();
        assert_eq!(during.pending_exit_owners.len(), 1);
        drop(unsent);
        during.merge_external_pending_orders(&store.load().unwrap(), &Default::default());
        assert!(during.pending_exit_owners.is_empty());
        assert!(during.pending_orders.is_empty());
        let mut preview = order.clone();
        preview.quantity = FixedDecimal::from_i64(2).unwrap();
        let resized =
            Reservation::reserve(&store, &before, Some(&plan), &preview, px, None).unwrap();
        assert!(resized.submit(&broker, &order, px).await.is_err());
        let restarted = RuntimeStateStore::new(path);
        let saved = restarted.load().unwrap();
        let cid = order.client_order_id.clone();
        assert_eq!(saved.pending_exit_owners[&cid].0, plan.entry_order_id);
        assert_eq!(saved.pending_exit_owners[&cid].2, order.quantity);
        let mut legacy = serde_json::to_value(&saved).unwrap();
        legacy["pending_exit_owners"][&cid]
            .as_array_mut()
            .unwrap()
            .pop();
        let prior: AgentRuntimeState = serde_json::from_value(legacy).unwrap();
        assert!(prior.pending_orders.contains_key(&cid));
        assert!(!prior.matches_exit(&cid, &status()));
        assert_eq!(saved.pending_exit_plans["entry"], plan);
        assert!(!saved.pending_orders[&cid].completed);
        order.client_order_id = "exit_ag_entry_reconcile".into();
        assert!(Reservation::reserve(&restarted, &saved, Some(&plan), &order, px, None).is_err());
        assert_eq!(
            restarted.load().unwrap().pending_orders,
            saved.pending_orders
        );

        let mut snap = status();
        snap.status = "unknown".into();
        let unresolved = restarted.update(|s| s.bind_exit(&cid, &snap)).unwrap();
        assert!(unresolved.pending_exit_plans["entry"]
            .exit_order_ids
            .is_empty());
        assert!(unresolved.pending_exit_owners.contains_key(&cid));
        snap.status = "accepted".into();
        let mut mismatch = snap.clone();
        mismatch.quantity = FixedDecimal::from_scaled_nanos(500_000_000);
        assert!(!restarted.load().unwrap().matches_exit(&cid, &mismatch));
        let blocked = restarted.update(|s| s.bind_exit(&cid, &mismatch)).unwrap();
        assert!(blocked.pending_exit_owners.contains_key(&cid));
        assert!(blocked.pending_exit_plans["entry"]
            .exit_order_ids
            .is_empty());
        mismatch.quantity = snap.quantity;
        mismatch.status = "partially_filled".into();
        assert!(!restarted.load().unwrap().matches_exit(&cid, &mismatch));
        let rebound = restarted
            .update(|s| {
                s.bind_exit(&cid, &snap);
                let record = s.pending_orders.remove(&cid).unwrap();
                s.record_pending_order(&snap.broker_order_ref, record);
            })
            .unwrap();
        assert!(rebound.pending_exit_owners.is_empty());
        assert_eq!(
            rebound.pending_exit_plans["entry"].exit_order_ids,
            [snap.broker_order_ref.clone()]
        );
        assert!(
            verify_visibility(&rebound, &broker, "SPY", OrderSide::Sell, &[])
                .await
                .is_err()
        );
        assert!(
            verify_visibility(&rebound, &broker, "QQQ", OrderSide::Sell, &[])
                .await
                .is_ok()
        );
        let mut partial = rebound;
        partial.complete_pending_order(&snap.broker_order_ref);
        assert!(partial.pending_orders[&snap.broker_order_ref].completed);
        assert!(
            verify_visibility(&partial, &broker, "SPY", OrderSide::Sell, &[])
                .await
                .is_err()
        );
        let open = open_exit();
        let qty = FixedDecimal::from_i64(2).unwrap();
        let patch =
            crate::cycle_guards::build_replace_order_request(&open, Some(qty), None, None, None);
        assert!(resize(&broker, &open, &patch, qty).await.is_err());
        let mut replacement = snap.clone();
        replacement.broker_order_ref = "replacement".into();
        replacement.client_order_id = "new-client".into();
        replacement.quantity = qty;
        assert!(rekey_replacement(&mut partial, &open, &replacement));
        assert!(!partial.pending_orders.contains_key(&snap.broker_order_ref));
        assert_eq!(
            partial.pending_orders["replacement"].client_order_id,
            "new-client"
        );
        assert_eq!(
            partial.pending_orders["replacement"].close_avg_cost,
            Some(px)
        );
    }
}
