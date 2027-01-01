//! Share the ownership and conflict rules between the prompt and final reconciliation.
use super::{
    is_candidate_ticker, AgentRuntimeState, BTreeSet, CycleContext, HashSet, OpenOrder, OrderSide,
};
use std::borrow::Cow;

pub(super) fn tracked(runtime_state: &AgentRuntimeState) -> (HashSet<String>, HashSet<String>) {
    let mut tracked_exit_order_ids: HashSet<String> = HashSet::new();
    let mut tracked_entry_order_ids: HashSet<String> = HashSet::new();
    for plan in runtime_state.pending_exit_plans.values() {
        if !plan.entry_order_id.trim().is_empty() {
            tracked_entry_order_ids.insert(plan.entry_order_id.clone());
        }
        for eid in &plan.exit_order_ids {
            if !eid.trim().is_empty() {
                tracked_exit_order_ids.insert(eid.clone());
            }
        }
    }
    (tracked_exit_order_ids, tracked_entry_order_ids)
}

fn is_gateway_owned_exit(open: &OpenOrder) -> bool {
    let cid = open.client_order_id.trim();
    cid.starts_with("exit_tp_") || cid.starts_with("exit_sl_")
}

/// Returns `true` when `open` is a gateway-placed protective exit leg (`exit_tp_*` / `exit_sl_*`)
/// that belongs to one of THIS agent's own tracked `pending_exit_plans` or OCO groups.
/// Unlike truly external/manual orders, these legs must NOT lock the holding out of AI profit
/// ratchets (`order_adjustments`) or verified thesis exits, while still remaining distinct from
/// direct agent-prefixed orders during cancel-before-close reconciliation.
pub(super) fn is_agent_tracked_gateway_exit(
    open: &OpenOrder,
    state: &AgentRuntimeState,
    prefix: &str,
) -> bool {
    is_gateway_owned_exit(open)
        && adjustment_plan(open, state, prefix).is_ok_and(|key| key.is_some())
}

/// Resolve the original reference once before contacting the broker. Older
/// journals can contain a duplicated exit ID across lots. A parent and a
/// child reference pointing to different lots are equally ambiguous.
pub(super) fn adjustment_plan(
    open: &OpenOrder,
    state: &AgentRuntimeState,
    prefix: &str,
) -> Result<Option<String>, &'static str> {
    let group = crate::risk::oco_group_id(open);
    let mut matches = state.pending_exit_plans.iter().filter(|(_, plan)| {
        !plan.status.is_terminal()
            && (plan.exit_order_ids.contains(&open.broker_order_ref)
                || group.is_some_and(|id| {
                    id == plan.entry_order_id || plan.exit_order_ids.iter().any(|exit| exit == id)
                }))
    });
    let Some((key, plan)) = matches.next() else {
        return Ok(None);
    };
    if matches.next().is_some() {
        return Err("conflicting protective order references");
    }
    if open.broker_order_ref.trim().is_empty()
        || crate::symbols::canonicalize_symbol(&open.symbol).is_empty()
        || plan.asset_type != open.asset_type
        || plan.side == open.side
        || !crate::symbols::symbols_equal(&plan.symbol, &open.symbol)
        || (is_gateway_owned_exit(open)
            && (prefix.is_empty() || !plan.client_order_id.starts_with(prefix)))
    {
        return Err("protective order does not belong to this plan");
    }
    Ok(Some(key.clone()))
}

pub(super) fn ownership<'a>(
    open_orders: &'a [OpenOrder],
    agent_order_prefix: &'a str,
    tracked_exit_order_ids: &'a HashSet<String>,
    tracked_entry_order_ids: &'a HashSet<String>,
) -> impl Fn(&OpenOrder) -> bool + 'a {
    let mut agent_oco_groups: HashSet<&str> = HashSet::new();
    let is_direct_agent_owned = move |open: &OpenOrder| -> bool {
        if is_gateway_owned_exit(open) {
            return false;
        }
        let cid = open.client_order_id.as_str();
        (!agent_order_prefix.is_empty() && cid.starts_with(agent_order_prefix))
            || cid.starts_with("exit_ag_")
            || tracked_exit_order_ids.contains(&open.broker_order_ref)
            || crate::risk::oco_group_id(open).is_some_and(|gid| {
                tracked_exit_order_ids.contains(gid) || tracked_entry_order_ids.contains(gid)
            })
    };
    for open in open_orders {
        if is_direct_agent_owned(open) {
            if let Some(gid) = crate::risk::oco_group_id(open) {
                agent_oco_groups.insert(gid);
            }
        }
    }

    move |open| {
        if is_gateway_owned_exit(open) {
            return false;
        }
        is_direct_agent_owned(open)
            || crate::risk::oco_group_id(open).is_some_and(|gid| agent_oco_groups.contains(gid))
    }
}

pub(super) fn blocks_side(foreign: &OpenOrder, side: OrderSide) -> bool {
    if foreign.side != side || side == OrderSide::Sell || foreign.side == OrderSide::Sell {
        return true;
    }
    if matches!(
        foreign.order_type,
        crate::risk::OrderType::Stop | crate::risk::OrderType::StopLimit
    ) {
        return true;
    }
    if foreign.order_class.as_deref().is_some_and(|cls| {
        matches!(
            cls.trim().to_ascii_lowercase().as_str(),
            "bracket" | "oco" | "oto"
        )
    }) {
        return true;
    }

    false
}

/// Recompute from each snapshot. Never carry the previous turn's restrictions
/// into the retry or grant authority based on a prompt.
pub(crate) fn decision_input<'a>(
    ctx: &'a CycleContext,
    state: &AgentRuntimeState,
    prefix: &str,
) -> Cow<'a, CycleContext> {
    let mut view = crate::mandate::decision_view(ctx);
    if ctx.open_orders.is_empty() {
        return view;
    }
    let (exits, entries) = tracked(state);
    let owned = ownership(&ctx.open_orders, prefix, &exits, &entries);
    let mut reserved = BTreeSet::new();
    let mut sell_only = BTreeSet::new();
    let mut gateway_managed = BTreeSet::new();
    for order in ctx.open_orders.iter().filter(|o| !owned(o)) {
        if let Some(symbol) = is_candidate_ticker(&order.symbol) {
            if is_agent_tracked_gateway_exit(order, state, prefix) {
                gateway_managed.insert(symbol);
                continue;
            }
            if blocks_side(order, OrderSide::Buy) {
                reserved.insert(symbol);
            } else {
                sell_only.insert(symbol);
            }
        }
    }
    sell_only.retain(|s| !reserved.contains(s));
    gateway_managed.retain(|s| !reserved.contains(s));
    if reserved.is_empty() && sell_only.is_empty() && gateway_managed.is_empty() {
        return view;
    }
    if !reserved.is_empty() || !sell_only.is_empty() {
        tracing::info!(
            blocked = reserved.len(),
            sell_blocked = sell_only.len(),
            "review_reservations"
        );
    }
    if let Some(summary) = view.to_mut().permission_summary.as_mut() {
        let msg = &mut summary.summary_text;
        if !reserved.is_empty() || !sell_only.is_empty() {
            msg.push_str("\nPreserve existing external orders. Never cancel or replace them. ");
        }
        if !reserved.is_empty() {
            msg.push_str(&format!(
                "Do not propose any order or adjustment for {}. Review risk and report HOLD while reserved. ",
                reserved.into_iter().collect::<Vec<_>>().join(", ")
            ));
        }
        if !sell_only.is_empty() {
            msg.push_str(&format!(
                "Do not propose SELL orders for {} while external buys are working.",
                sell_only.into_iter().collect::<Vec<_>>().join(", ")
            ));
        }
        if !gateway_managed.is_empty() {
            msg.push_str(&format!(
                "\nGateway-protected exits active for {}: replaceable (non-held) legs may be ratcheted via order_adjustments (breakeven+/trailing stops), and verified thesis exits remain allowed without duplicating working closes.",
                gateway_managed.into_iter().collect::<Vec<_>>().join(", ")
            ));
        }
    }
    view
}

#[cfg(test)]
mod gateway_tests {
    use super::*;
    use crate::state::{PendingExitPlan, PendingExitPlanStatus, RuntimeStateStore};

    fn leg_and_state() -> (OpenOrder, AgentRuntimeState) {
        let order: OpenOrder = serde_json::from_value(serde_json::json!({
            "broker_order_ref": "unrelated", "client_order_id": "exit_tp_gateway",
            "symbol": "BRK-B", "asset_type": "EQUITY", "side": "SELL",
            "order_type": "LIMIT", "quantity": "1", "filled_quantity": "0",
            "remaining_quantity": "1", "status": "new"
        }))
        .unwrap();
        let plan = PendingExitPlan {
            entry_order_id: "entry".into(),
            client_order_id: "local-entry".into(),
            symbol: "BRK.B".into(),
            asset_type: order.asset_type,
            side: OrderSide::Buy,
            qty: order.quantity,
            entry_price: None,
            take_profit_price: None,
            stop_loss_price: None,
            stop_loss_limit_price: None,
            bracket_attached_natively: true,
            exit_order_ids: vec!["owned".into()],
            status: PendingExitPlanStatus::ExitOrderPlaced,
            created_at_utc: chrono::Utc::now().to_rfc3339(),
            updated_at_utc: chrono::Utc::now().to_rfc3339(),
        };
        let mut state = AgentRuntimeState::default();
        state.pending_exit_plans.insert("entry".into(), plan);
        let tmp = tempfile::tempdir().unwrap();
        let store = RuntimeStateStore::new(tmp.path().join("orders.json"));
        store.save(&state).unwrap();
        (order, store.load().unwrap())
    }

    #[test]
    fn tactical_gateway_adjustments_require_an_explicit_reference() {
        let (mut order, state) = leg_and_state();
        for prefix in ["exit_tp_", "exit_sl_"] {
            order.client_order_id = format!("{prefix}gateway");
            order.broker_order_ref = "unrelated".into();
            order.parent_order_id = None;
            assert!(!is_agent_tracked_gateway_exit(&order, &state, "local-"));
            for (parent, allowed) in [("other", false), ("entry", true), ("owned", true)] {
                order.parent_order_id = Some(parent.into());
                assert_eq!(
                    is_agent_tracked_gateway_exit(&order, &state, "local-"),
                    allowed
                );
            }
            order.broker_order_ref = " ".into();
            assert!(!is_agent_tracked_gateway_exit(&order, &state, "local-"));
            order.broker_order_ref = "owned".into();
            order.parent_order_id = None;
            assert!(is_agent_tracked_gateway_exit(&order, &state, "local-"));
        }
    }

    #[test]
    fn ownership_observing_a_gateway_fill_never_transfers_adjustment_authority() {
        let (mut order, mut state) = leg_and_state();
        order.parent_order_id = Some("entry".into());
        let prefix = super::super::agent_order_id_prefix("owner");
        state
            .pending_exit_plans
            .get_mut("entry")
            .unwrap()
            .client_order_id = format!("{prefix}entry");
        let observer = super::super::agent_order_id_prefix("observer");
        assert!(!is_agent_tracked_gateway_exit(&order, &state, &observer));
        assert!(is_agent_tracked_gateway_exit(&order, &state, &prefix));
        let mut other = state.pending_exit_plans["entry"].clone();
        other.entry_order_id = "second".into();
        other.exit_order_ids.clear();
        state.pending_exit_plans.insert("second".into(), other);
        state.pending_exit_plans.get_mut("entry").unwrap().status = PendingExitPlanStatus::Closed;
        assert!(!is_agent_tracked_gateway_exit(&order, &state, &prefix));
    }

    #[test]
    fn tactical_duplicate_exit_ids_cannot_authorize_replacement() {
        let (mut order, mut state) = leg_and_state();
        order.broker_order_ref = "owned".into();
        let mut other = state.pending_exit_plans["entry"].clone();
        other.entry_order_id = "other".into();
        state.pending_exit_plans.insert("other".into(), other);
        let tmp = tempfile::tempdir().unwrap();
        let store = RuntimeStateStore::new(tmp.path().join("orders.json"));
        store.save(&state).unwrap();
        let restored = store.load().unwrap();
        assert!(adjustment_plan(&order, &restored, "local-").is_err());
        assert!(!is_agent_tracked_gateway_exit(&order, &restored, "local-"));
    }

    #[test]
    fn ownership_conflicting_parent_and_child_fail_closed() {
        let (mut order, mut state) = leg_and_state();
        order.broker_order_ref = "owned".into();
        order.parent_order_id = Some("other".into());
        let mut other = state.pending_exit_plans["entry"].clone();
        other.entry_order_id = "other".into();
        other.exit_order_ids.clear();
        state.pending_exit_plans.insert("other".into(), other);
        assert!(adjustment_plan(&order, &state, "local-").is_err());
        state.pending_exit_plans.get_mut("other").unwrap().status = PendingExitPlanStatus::Canceled;
        assert_eq!(
            adjustment_plan(&order, &state, "local-"),
            Ok(Some("entry".into()))
        );
    }

    #[test]
    fn ownership_gateway_reference_must_match_one_active_plan() {
        let (mut order, mut state) = leg_and_state();
        order.broker_order_ref = "owned".into();
        assert!(is_agent_tracked_gateway_exit(&order, &state, "local-"));
        assert!(!is_agent_tracked_gateway_exit(&order, &state, "neighbor-"));
        assert!(!is_agent_tracked_gateway_exit(&order, &state, ""));
        order.asset_type = crate::risk::AssetType::Option;
        assert!(!is_agent_tracked_gateway_exit(&order, &state, "local-"));
        order.asset_type = crate::risk::AssetType::Equity;
        order.side = OrderSide::Buy;
        assert!(!is_agent_tracked_gateway_exit(&order, &state, "local-"));
        order.side = OrderSide::Sell;
        let mut other = state.pending_exit_plans["entry"].clone();
        other.entry_order_id = "second".into();
        other.exit_order_ids.clear();
        state.pending_exit_plans.insert("second".into(), other);
        state.pending_exit_plans.get_mut("entry").unwrap().symbol = "SPY".into();
        assert!(!is_agent_tracked_gateway_exit(&order, &state, "local-"));
        state.pending_exit_plans.get_mut("entry").unwrap().symbol = "BRK.B".into();
        for status in [
            PendingExitPlanStatus::Canceled,
            PendingExitPlanStatus::Closed,
        ] {
            state.pending_exit_plans.get_mut("entry").unwrap().status = status;
            assert!(!is_agent_tracked_gateway_exit(&order, &state, "local-"));
        }
    }

    fn journal_replacement(change: &str) {
        use crate::decimal::FixedDecimal;
        let (mut order, mut state) = leg_and_state();
        order.broker_order_ref = "owned".into();
        let pending = serde_json::from_value(serde_json::json!({
            "client_order_id":order.client_order_id, "symbol":order.symbol,
            "side":order.side, "created_at_utc":chrono::Utc::now().to_rfc3339(),
        }))
        .unwrap();
        state.record_pending_order("owned", pending);
        let ack = crate::broker::OrderStatusSnapshot {
            broker_order_ref: "replacement".into(),
            client_order_id: order.client_order_id.clone(),
            symbol: order.symbol.clone(),
            status: "accepted".into(),
            quantity: FixedDecimal::ONE,
            filled_quantity: FixedDecimal::ZERO,
            filled_avg_price: None,
            filled_at_utc: None,
        };
        let tmp = tempfile::tempdir().unwrap();
        let store = RuntimeStateStore::new(tmp.path().join("orders.json"));
        store.save(&state).unwrap();
        store
            .update(|current| match change {
                "removed" => {
                    current.pending_exit_plans.clear();
                }
                "closed" => {
                    current.pending_exit_plans.get_mut("entry").unwrap().status =
                        PendingExitPlanStatus::Closed;
                }
                "duplicate" => {
                    let mut plan = current.pending_exit_plans["entry"].clone();
                    plan.entry_order_id = "another".into();
                    current.pending_exit_plans.insert("another".into(), plan);
                }
                "sibling" => {
                    current
                        .pending_exit_plans
                        .get_mut("entry")
                        .unwrap()
                        .exit_order_ids
                        .push("sibling".into());
                }
                "unchanged" => {}
                _ => unreachable!(),
            })
            .unwrap();
        let before = store.load().unwrap();
        let saved = super::super::submission_recovery::track_patch(
            &store,
            &mut state,
            &order,
            &ack,
            FixedDecimal::ONE,
            Some(("entry", "local-")),
        );
        let after = store.load().unwrap();
        if change == "sibling" {
            assert!(saved);
            assert_eq!(
                state.pending_exit_plans["entry"].exit_order_ids,
                ["replacement", "sibling"]
            );
        } else if change == "unchanged" {
            assert!(saved);
            assert_eq!(
                after.pending_exit_plans["entry"].exit_order_ids,
                ["replacement"]
            );
            assert!(after.pending_orders.contains_key("replacement"));
            assert!(!after.pending_orders.contains_key("owned"));
        } else {
            assert!(!saved);
            assert_eq!(after.pending_exit_plans, before.pending_exit_plans);
            assert_eq!(after.pending_orders, before.pending_orders);
            assert!(state.pending_orders.contains_key("owned"));
        }
        super::super::write_runtime_state(&store, &state, &BTreeSet::new(), &BTreeSet::new())
            .unwrap();
        let reloaded = store.load().unwrap();
        assert_eq!(reloaded.pending_exit_plans, after.pending_exit_plans);
        assert_eq!(reloaded.pending_orders, after.pending_orders);
    }

    #[test]
    fn tactical_cycle_save_preserves_withdrawal() {
        journal_replacement("removed");
    }

    #[test]
    fn ownership_cycle_save_retains_concurrent_sibling() {
        journal_replacement("sibling");
    }

    #[test]
    fn tactical_recheck_rejects_stale_or_ambiguous_disk_claims() {
        for change in ["closed", "duplicate"] {
            journal_replacement(change);
        }
    }

    #[test]
    fn ownership_rekeys_the_plan_and_pending_order_together() {
        journal_replacement("unchanged");
    }
}
