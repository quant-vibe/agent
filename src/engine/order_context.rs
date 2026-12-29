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
    tracked_exit_order_ids: &HashSet<String>,
    tracked_entry_order_ids: &HashSet<String>,
) -> bool {
    if !is_gateway_owned_exit(open) {
        return false;
    }
    if tracked_exit_order_ids.contains(&open.broker_order_ref) {
        return true;
    }
    if crate::risk::oco_group_id(open).is_some_and(|gid| {
        tracked_exit_order_ids.contains(gid) || tracked_entry_order_ids.contains(gid)
    }) {
        return true;
    }
    state.pending_exit_plans.values().any(|plan| {
        !plan.status.is_terminal() && crate::symbols::symbols_equal(&plan.symbol, &open.symbol)
    })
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
            if is_agent_tracked_gateway_exit(order, state, &exits, &entries) {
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
