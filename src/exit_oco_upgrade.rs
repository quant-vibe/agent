//! Preserves atomic GTC OCO exits (`TP + SL`) across extended-hours sessions and safely
//! upgrades agent-owned TP-only `Simple` `Limit` exits back to atomic GTC OCO (`TP + SL`).

use crate::adapters::MarketSessionContext;
use crate::broker::{Broker, BrokerCapabilities, OpenOrder, OrderSubmission};
use crate::decimal::FixedDecimal;
use crate::exit_manager::{
    build_exit_order_intent_for_side, covered_exit_qty_deduped, deterministic_exit_client_order_id,
    ReconcileExitsOutcome, UnprotectedHolding,
};
use crate::permission::MarketSession;
use crate::risk::{
    oco_group_id, AssetType, OrderClass, OrderIntent, OrderSide, OrderType, PositionSnapshot,
    RiskPolicy,
};
use crate::state::{AgentRuntimeState, PendingExitPlan, PendingExitPlanStatus, RuntimeStateStore};
use crate::symbols::symbols_equal;
use chrono::Utc;
use std::time::Duration;

const CANCEL_POLL_MAX_ATTEMPTS: usize = 10;
const CANCEL_POLL_INTERVAL: Duration = Duration::from_millis(250);
const OPEN_ORDERS_CLEAR_MAX_ATTEMPTS: usize = 8;

/// Outcome of inspecting a covered holding for TP-only -> GTC OCO upgrade.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UpgradeOutcome {
    NotApplicable,
    Upgraded,
    AbortedFailClosed,
}

pub(crate) fn is_compound_exit_order_class(order_class: Option<&str>) -> bool {
    order_class
        .map(str::trim)
        .is_some_and(|c| c.eq_ignore_ascii_case("oco") || c.eq_ignore_ascii_case("bracket"))
}

pub(crate) fn is_eligible_gtc_oco_exit(intent: &OrderIntent) -> bool {
    intent.order_class == Some(OrderClass::Oco)
        && !intent.extended_hours
        && intent.take_profit_price.is_some()
        && intent.stop_loss_price.is_some()
}

pub(crate) fn should_defer_exit_for_session(
    intent: &OrderIntent,
    market_closed: bool,
    is_extended_hours: bool,
    allow_extended_hours: bool,
    overnight_blocked: bool,
) -> bool {
    if market_closed {
        return true;
    }
    if !is_extended_hours {
        return false;
    }
    if !allow_extended_hours {
        return true;
    }
    if is_eligible_gtc_oco_exit(intent) {
        return false;
    }
    !intent.extended_hours || intent.order_type != OrderType::Limit || overnight_blocked
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn is_reconcile_plan_ext_hours_ineligible(
    is_extended_hours: bool,
    allow_extended_hours: bool,
    caps: Option<&BrokerCapabilities>,
    asset_type: AssetType,
    uncovered_qty: FixedDecimal,
    plan: &PendingExitPlan,
    market_session: Option<&MarketSessionContext>,
    sym: &str,
) -> bool {
    if !is_extended_hours {
        return false;
    }
    if !allow_extended_hours {
        return true;
    }
    let oco_eligible_plan = caps.is_some_and(|c| c.supports_oco_orders)
        && uncovered_qty.is_whole_integer()
        && uncovered_qty >= FixedDecimal::ONE
        && asset_type != AssetType::Option
        && plan.take_profit_price.is_some()
        && plan.stop_loss_price.is_some();
    if oco_eligible_plan {
        return false;
    }
    let overnight_blocked = market_session.is_some_and(|ms| ms.session == MarketSession::Overnight)
        && market_session.is_some_and(|ms| {
            ms.overnight_tradable_by_symbol.get(sym) == Some(&false)
                || crate::symbols::to_dash_alias(sym)
                    .is_some_and(|dash| ms.overnight_tradable_by_symbol.get(&dash) == Some(&false))
        });
    !caps.is_some_and(|c| c.supports_extended_hours)
        || asset_type == AssetType::Option
        || plan.take_profit_price.is_none()
        || !uncovered_qty.is_whole_integer()
        || overnight_blocked
}

pub(crate) fn has_resting_stop_loss(
    open_orders: &[OpenOrder],
    sym: &str,
    close_side: OrderSide,
) -> bool {
    open_orders.iter().any(|o| {
        symbols_equal(&o.symbol, sym)
            && o.side == close_side
            && o.remaining_quantity.is_positive()
            && (matches!(o.order_type, OrderType::Stop | OrderType::StopLimit)
                || o.stop_price.is_some())
    })
}

fn is_agent_owned_tp_only_simple_limit(o: &OpenOrder, plan: &PendingExitPlan) -> bool {
    !o.broker_order_ref.trim().is_empty()
        && !crate::exit_manager::is_gateway_owned_exit_cid(&o.client_order_id)
        && o.order_type == OrderType::Limit
        && !is_compound_exit_order_class(o.order_class.as_deref())
        && oco_group_id(o).is_none()
        && o.stop_price.is_none()
        && (o.client_order_id.trim().starts_with("exit_")
            || plan
                .exit_order_ids
                .iter()
                .any(|id| id.trim() == o.broker_order_ref.trim()))
}

fn collect_upgradeable_tp_orders<'a>(
    open_orders: &'a [OpenOrder],
    sym: &str,
    close_side: OrderSide,
    plan: &PendingExitPlan,
) -> Option<Vec<&'a OpenOrder>> {
    if has_resting_stop_loss(open_orders, sym, close_side) {
        return None;
    }
    let active: Vec<&OpenOrder> = open_orders
        .iter()
        .filter(|o| {
            symbols_equal(&o.symbol, sym)
                && o.side == close_side
                && o.remaining_quantity.is_positive()
        })
        .collect();
    if active.is_empty()
        || active.iter().any(|o| o.filled_quantity.is_positive())
        || !active
            .iter()
            .all(|o| is_agent_owned_tp_only_simple_limit(o, plan))
    {
        return None;
    }
    Some(active)
}

fn update_plan_exit_ids(
    state_store: &RuntimeStateStore,
    plan_key: &str,
    cancelled_ids: &[String],
    oco_order_id: Option<&str>,
) {
    let now = Utc::now().to_rfc3339();
    if let Err(err) = state_store.update(|st| {
        let Some(p) = st.pending_exit_plans.get_mut(plan_key) else {
            return;
        };
        if !cancelled_ids.is_empty() {
            p.exit_order_ids
                .retain(|id| !cancelled_ids.iter().any(|c| c.trim() == id.trim()));
        }
        if let Some(new_id) = oco_order_id.filter(|s| !s.is_empty()) {
            if !p.exit_order_ids.iter().any(|id| id.trim() == new_id.trim()) {
                p.exit_order_ids.push(new_id.to_string());
            }
            if p.status != PendingExitPlanStatus::PartiallyProtected {
                p.status = PendingExitPlanStatus::ExitOrderPlaced;
            }
        }
        p.updated_at_utc = now;
    }) {
        tracing::error!(
            plan_key = %plan_key,
            error = %err,
            "failed updating pending exit plan after TP-only -> OCO upgrade transition"
        );
    }
}

fn latest_plan_for_position(
    state: &AgentRuntimeState,
    sym: &str,
    entry_side: OrderSide,
) -> Option<(String, PendingExitPlan)> {
    state
        .pending_exit_plans
        .iter()
        .filter(|(_, p)| {
            state.can_reconcile_plan(p)
                && symbols_equal(&p.symbol, sym)
                && p.side == entry_side
                && (p.take_profit_price.is_some() || p.stop_loss_price.is_some())
        })
        .max_by(|(_, a), (_, b)| {
            crate::state::cmp_rfc3339_opt(&a.updated_at_utc, &b.updated_at_utc)
        })
        .filter(|(_, p)| p.take_profit_price.is_some() && p.stop_loss_price.is_some())
        .map(|(k, p)| (k.clone(), p.clone()))
}

fn reference_price_for_oco(pos: &PositionSnapshot) -> Option<FixedDecimal> {
    if pos.mark_price.is_positive() {
        Some(pos.mark_price)
    } else if pos.avg_cost.is_positive() {
        Some(pos.avg_cost)
    } else {
        None
    }
}

fn oco_geometry_valid_for_ref(
    intent: &OrderIntent,
    is_short: bool,
    ref_price: FixedDecimal,
) -> bool {
    if !ref_price.is_positive() {
        return false;
    }
    let (Some(tp), Some(sl)) = (intent.take_profit_price, intent.stop_loss_price) else {
        return false;
    };
    if is_short {
        tp < ref_price && ref_price < sl
    } else {
        sl < ref_price && ref_price < tp
    }
}

fn push_unprotected(
    outcome: &mut ReconcileExitsOutcome,
    sym: &str,
    pos: &PositionSnapshot,
    uncovered_quantity: FixedDecimal,
    is_short: bool,
    reason: String,
) {
    let pnl_pct = if pos.avg_cost.is_positive() && pos.mark_price.is_positive() {
        let raw = if is_short {
            (pos.avg_cost.to_f64() - pos.mark_price.to_f64()) / pos.avg_cost.to_f64()
        } else {
            (pos.mark_price.to_f64() - pos.avg_cost.to_f64()) / pos.avg_cost.to_f64()
        };
        format!("{:+.2}%", raw * 100.0)
    } else {
        "0.00%".to_string()
    };
    outcome.unprotected_holdings.push(UnprotectedHolding {
        symbol: sym.to_string(),
        asset_type: pos.asset_type,
        quantity: pos.quantity,
        uncovered_quantity,
        avg_cost: pos.avg_cost,
        mark_price: pos.mark_price,
        unrealized_pnl_pct: pnl_pct,
        reason,
    });
}

/// Polls `list_open_orders` briefly after verified order cancellation so eventually-consistent
/// broker open-order indices (e.g. Alpaca `/v2/orders?status=open`) drop `cancelled_ids` and
/// release held share reservations. Returns immediately if clear or if any non-cancelled closing
/// order is present (so the caller fails closed without waiting).
async fn wait_for_open_orders_clear_after_cancel(
    broker: &dyn Broker,
    sym: &str,
    close_side: OrderSide,
    cancelled_ids: &[String],
) -> Result<Vec<OpenOrder>, String> {
    for attempt in 0..OPEN_ORDERS_CLEAR_MAX_ATTEMPTS {
        let latest_open = broker
            .list_open_orders()
            .await
            .map_err(|e| format!("list_open_orders failed: {e}"))?;
        let active_closing: Vec<&OpenOrder> = latest_open
            .iter()
            .filter(|o| {
                symbols_equal(&o.symbol, sym)
                    && o.side == close_side
                    && o.remaining_quantity.is_positive()
            })
            .collect();
        if active_closing.is_empty() {
            return Ok(latest_open);
        }
        let only_cancelled_stale = active_closing.iter().all(|o| {
            let r = o.broker_order_ref.trim();
            !r.is_empty() && cancelled_ids.iter().any(|c| c.trim() == r)
        });
        if !only_cancelled_stale || attempt + 1 >= OPEN_ORDERS_CLEAR_MAX_ATTEMPTS {
            return Ok(latest_open);
        }
        tokio::time::sleep(CANCEL_POLL_INTERVAL).await;
    }
    broker
        .list_open_orders()
        .await
        .map_err(|e| format!("list_open_orders failed: {e}"))
}

pub(crate) fn matches_cancellation(order: &OpenOrder, snap: &crate::broker::OrderStatusSnapshot) -> bool {
    crate::exit_manager::journal::confirmed_cancel(snap)
        && !order.client_order_id.trim().is_empty()
        && order.broker_order_ref == snap.broker_order_ref
        && order.client_order_id == snap.client_order_id
        && symbols_equal(&order.symbol, &snap.symbol)
        && order.quantity == snap.quantity && order.filled_quantity.is_zero()
}

async fn cancel_and_confirm_non_fill(broker: &dyn Broker, order: &OpenOrder) -> bool {
    let sym = &order.symbol;
    let order_ref = &order.broker_order_ref;
    if order.client_order_id.trim().is_empty() || !order.quantity.is_positive()
        || !order.filled_quantity.is_zero() {
        return false;
    }
    if let Err(err) = broker.cancel_order(order_ref).await {
        tracing::warn!(symbol = %sym, order_id = %order_ref, error = %err, "TP-only -> OCO upgrade aborted fail-closed on cancel_order error");
        return false;
    }
    for attempt in 0..CANCEL_POLL_MAX_ATTEMPTS {
        match broker.get_order_status(order_ref).await {
            Ok(snap) => {
                let st = snap.status.trim().to_ascii_lowercase();
                if matches!(st.as_str(), "filled" | "partially_filled")
                    || snap.filled_quantity.is_positive()
                {
                    tracing::warn!(symbol = %sym, order_id = %order_ref, status = %snap.status, filled_qty = %snap.filled_quantity, "TP-only -> OCO upgrade aborted fail-closed: order filled during cancel");
                    return false;
                }
                if snap.is_terminal() {
                    return matches_cancellation(order, &snap);
                }
            }
            Err(err) => {
                tracing::warn!(symbol = %sym, order_id = %order_ref, error = %err, "TP-only -> OCO upgrade aborted fail-closed: cancel status poll failed");
                return false;
            }
        }
        if attempt + 1 < CANCEL_POLL_MAX_ATTEMPTS {
            tokio::time::sleep(CANCEL_POLL_INTERVAL).await;
        }
    }
    tracing::warn!(symbol = %sym, order_id = %order_ref, "TP-only -> OCO upgrade aborted fail-closed: cancel confirmation timed out");
    false
}

/// Cancels agent-owned TP-only `Simple` `Limit` exit(s) and replaces them with an atomic GTC OCO
/// (`TP + SL`) when `PendingExitPlan` carries both prices and no resting stop-loss exists.
/// Caller MUST hold `EXIT_FILL_MUTEX`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn try_upgrade_tp_only_exit_to_oco(
    broker: &dyn Broker,
    state_store: &RuntimeStateStore,
    fresh_state: &AgentRuntimeState,
    policy: &RiskPolicy,
    caps: Option<&BrokerCapabilities>,
    pos: &PositionSnapshot,
    sym: &str,
    entry_side: OrderSide,
    close_side: OrderSide,
    abs_qty: FixedDecimal,
    covered_exit_qty: FixedDecimal,
    open_orders: &[OpenOrder],
    market_closed: bool,
    is_extended_hours: bool,
    dry_run: bool,
    outcome: &mut ReconcileExitsOutcome,
) -> UpgradeOutcome {
    if market_closed
        || !policy.auto_place_exit_orders
        || dry_run
        || (is_extended_hours && !policy.allow_extended_hours)
    {
        return UpgradeOutcome::NotApplicable;
    }
    let Some(caps_ref) = caps else {
        return UpgradeOutcome::NotApplicable;
    };
    if !caps_ref.supports_oco_orders
        || pos.asset_type == AssetType::Option
        || !abs_qty.is_whole_integer()
        || abs_qty < FixedDecimal::ONE
        || !covered_exit_qty.is_positive()
        || has_resting_stop_loss(open_orders, sym, close_side)
    {
        return UpgradeOutcome::NotApplicable;
    }
    let Some((plan_key, plan)) = latest_plan_for_position(fresh_state, sym, entry_side) else {
        return UpgradeOutcome::NotApplicable;
    };
    if collect_upgradeable_tp_orders(open_orders, sym, close_side, &plan).is_none() {
        return UpgradeOutcome::NotApplicable;
    }

    let is_short = entry_side == OrderSide::Sell;
    let Some(pre_ref) = reference_price_for_oco(pos) else {
        tracing::warn!(symbol = %sym, "TP-only -> OCO upgrade skipped before cancel: missing positive mark/avg_cost");
        return UpgradeOutcome::NotApplicable;
    };
    let exit_coid = deterministic_exit_client_order_id(
        &plan.entry_order_id,
        &format!("oco-up-{sym}-{abs_qty}-{}", Utc::now().timestamp_millis()),
        caps_ref.max_client_order_id_len,
    );
    let Ok(pre_intent) = build_exit_order_intent_for_side(
        sym,
        pos.asset_type,
        entry_side,
        abs_qty,
        plan.take_profit_price,
        plan.stop_loss_price,
        plan.stop_loss_limit_price,
        caps_ref,
        is_extended_hours,
        exit_coid.clone(),
        format!("Cycle-start OCO upgrade replacing TP-only simple exit for {sym}"),
    ) else {
        tracing::warn!(symbol = %sym, "TP-only -> OCO upgrade skipped before cancel: exit intent invalid");
        return UpgradeOutcome::NotApplicable;
    };
    if !is_eligible_gtc_oco_exit(&pre_intent)
        || !oco_geometry_valid_for_ref(&pre_intent, is_short, pre_ref)
    {
        tracing::warn!(
            symbol = %sym,
            ref_price = %pre_ref,
            tp = ?pre_intent.take_profit_price,
            sl = ?pre_intent.stop_loss_price,
            "TP-only -> OCO upgrade skipped before cancel: OCO ineligible or price crosses reference"
        );
        return UpgradeOutcome::NotApplicable;
    }

    let Ok(fresh_open) = broker.list_open_orders().await else {
        tracing::warn!(symbol = %sym, "TP-only -> OCO upgrade skipped: failed refreshing open orders");
        return UpgradeOutcome::NotApplicable;
    };
    let Some(tp_orders) = collect_upgradeable_tp_orders(&fresh_open, sym, close_side, &plan) else {
        return UpgradeOutcome::NotApplicable;
    };
    if !pos.avg_cost.is_positive() {
        return UpgradeOutcome::NotApplicable;
    }

    if let Err(err) = crate::exit_manager::journal::verify_visibility(
        fresh_state, broker, sym, close_side, &fresh_open,
    ).await {
        tracing::warn!(symbol = %sym, error = %err, "prior close unresolved before OCO replacement");
        return UpgradeOutcome::AbortedFailClosed;
    }
    let reservation = match crate::exit_manager::journal::Reservation::reserve(
        state_store, fresh_state, Some(&plan), &pre_intent, pos.avg_cost, None,
    ) {
        Ok(reservation) => reservation,
        Err(err) => {
            tracing::warn!(symbol = %sym, error = %err, "skipping OCO replacement before cancellation");
            return UpgradeOutcome::AbortedFailClosed;
        }
    };
    let mut cancelled_ids: Vec<String> = Vec::new();
    for order in tp_orders {
        let order_ref = &order.broker_order_ref;
        if !cancel_and_confirm_non_fill(broker, order).await {
            update_plan_exit_ids(state_store, &plan_key, &cancelled_ids, None);
            push_unprotected(
                outcome,
                sym,
                pos,
                abs_qty,
                is_short,
                format!(
                    "TP-only -> OCO upgrade aborted fail-closed while cancelling `{order_ref}`; AI trader MUST verify remaining position and attach target/stop or close."
                ),
            );
            return UpgradeOutcome::AbortedFailClosed;
        }
        cancelled_ids.push(order_ref.clone());
    }

    let Ok(latest_open) =
        wait_for_open_orders_clear_after_cancel(broker, sym, close_side, &cancelled_ids).await
    else {
        tracing::warn!(symbol = %sym, "TP-only -> OCO upgrade aborted fail-closed: post-cancel open-order poll failed");
        update_plan_exit_ids(state_store, &plan_key, &cancelled_ids, None);
        push_unprotected(
            outcome,
            sym,
            pos,
            abs_qty,
            is_short,
            "TP-only -> OCO upgrade cancelled simple TP but post-cancel open-order poll failed; AI trader MUST review and attach target/stop or close.".to_string(),
        );
        return UpgradeOutcome::AbortedFailClosed;
    };
    let Ok(latest_snap) = broker.get_account_snapshot().await else {
        tracing::warn!(symbol = %sym, "TP-only -> OCO upgrade aborted fail-closed: post-cancel snapshot re-query failed");
        update_plan_exit_ids(state_store, &plan_key, &cancelled_ids, None);
        push_unprotected(
            outcome,
            sym,
            pos,
            abs_qty,
            is_short,
            "TP-only -> OCO upgrade cancelled simple TP but post-cancel account snapshot failed; AI trader MUST review and attach target/stop or close.".to_string(),
        );
        return UpgradeOutcome::AbortedFailClosed;
    };
    let Some(live_pos) = latest_snap.positions.iter().find(|p| {
        symbols_equal(&p.symbol, sym)
            && !p.quantity.is_zero()
            && p.quantity.is_negative() == is_short
    }) else {
        tracing::warn!(symbol = %sym, "TP-only -> OCO upgrade aborted fail-closed: position closed during upgrade");
        update_plan_exit_ids(state_store, &plan_key, &cancelled_ids, None);
        return UpgradeOutcome::AbortedFailClosed;
    };
    let live_abs_qty = live_pos.quantity.abs().unwrap_or(FixedDecimal::ZERO);
    let live_cov = covered_exit_qty_deduped(&latest_open, sym, close_side);
    let live_uncovered = live_abs_qty
        .checked_sub(live_cov)
        .unwrap_or(FixedDecimal::ZERO);
    if !live_abs_qty.is_whole_integer()
        || live_abs_qty < FixedDecimal::ONE
        || !live_cov.is_zero()
        || live_uncovered != live_abs_qty
    {
        tracing::warn!(symbol = %sym, live_abs_qty = %live_abs_qty, live_cov = %live_cov, "TP-only -> OCO upgrade aborted fail-closed: unexpected live coverage after cancel");
        update_plan_exit_ids(state_store, &plan_key, &cancelled_ids, None);
        let reported_uncovered = if live_uncovered.is_positive() {
            live_uncovered
        } else {
            live_abs_qty
        };
        push_unprotected(
            outcome,
            sym,
            live_pos,
            reported_uncovered,
            is_short,
            format!(
                "TP-only -> OCO upgrade aborted fail-closed due to unexpected live coverage after cancel (qty={live_abs_qty}, covered={live_cov}); AI trader MUST review."
            ),
        );
        return UpgradeOutcome::AbortedFailClosed;
    }

    let rationale = format!(
        "Cycle-start OCO upgrade replacing TP-only simple exit for {sym} ({live_abs_qty} uncovered)"
    );
    let exit_intent = match build_exit_order_intent_for_side(
        sym,
        live_pos.asset_type,
        entry_side,
        live_abs_qty,
        plan.take_profit_price,
        plan.stop_loss_price,
        plan.stop_loss_limit_price,
        caps_ref,
        is_extended_hours,
        exit_coid,
        rationale,
    ) {
        Ok(intent) => intent,
        Err(err) => {
            update_plan_exit_ids(state_store, &plan_key, &cancelled_ids, None);
            push_unprotected(
                outcome,
                sym,
                live_pos,
                live_abs_qty,
                is_short,
                format!(
                    "TP-only -> OCO upgrade cancelled simple TP but could not build OCO intent ({err}); AI trader MUST review and attach target/stop or close."
                ),
            );
            return UpgradeOutcome::AbortedFailClosed;
        }
    };
    let Some(entry_basis) = reference_price_for_oco(live_pos) else {
        update_plan_exit_ids(state_store, &plan_key, &cancelled_ids, None);
        push_unprotected(
            outcome,
            sym,
            live_pos,
            live_abs_qty,
            is_short,
            "TP-only -> OCO upgrade cancelled simple TP but live mark/avg_cost is non-positive; AI trader MUST review and attach target/stop or close.".to_string(),
        );
        return UpgradeOutcome::AbortedFailClosed;
    };
    if !is_eligible_gtc_oco_exit(&exit_intent)
        || !oco_geometry_valid_for_ref(&exit_intent, is_short, entry_basis)
    {
        update_plan_exit_ids(state_store, &plan_key, &cancelled_ids, None);
        push_unprotected(
            outcome,
            sym,
            live_pos,
            live_abs_qty,
            is_short,
            format!(
                "TP-only -> OCO upgrade cancelled simple TP but OCO intent became ineligible against live ref {entry_basis}; AI trader MUST review and attach target/stop or close."
            ),
        );
        return UpgradeOutcome::AbortedFailClosed;
    }

    if let Err(err) = crate::cedar_guard::authorize_protective_exit(
        broker.is_live(),
        broker.is_live(),
        &exit_intent,
        Some(entry_basis),
    ) {
        tracing::warn!(symbol = %sym, error = %err, "TP-only -> OCO upgrade denied by omni-policy; surfacing to AI");
        update_plan_exit_ids(state_store, &plan_key, &cancelled_ids, None);
        push_unprotected(
            outcome,
            sym,
            live_pos,
            live_abs_qty,
            is_short,
            format!(
                "TP-only -> OCO upgrade denied by policy ({err}); AI trader MUST review and attach target/stop or close."
            ),
        );
        return UpgradeOutcome::AbortedFailClosed;
    }

    match reservation.submit(broker, &exit_intent, entry_basis).await {
        Ok(OrderSubmission::Filled(fill)) => {
            update_plan_exit_ids(state_store, &plan_key, &cancelled_ids, None);
            tracing::info!(symbol = %sym, order_id = %fill.broker_order_ref, "OCO replacement filled immediately");
            // Trigger the caller's position/open-order refresh without claiming a resting exit.
            outcome.immediate_fill = true;
            UpgradeOutcome::Upgraded
        }
        Ok(OrderSubmission::Pending { broker_order_ref, .. }) => {
            tracing::info!(
                symbol = %sym,
                cancelled_tp_ids = ?cancelled_ids,
                oco_order_id = %broker_order_ref,
                qty = %live_abs_qty,
                "upgraded TP-only simple exit to atomic GTC OCO with stop-loss"
            );
            update_plan_exit_ids(
                state_store,
                &plan_key,
                &cancelled_ids,
                Some(&broker_order_ref),
            );
            outcome.auto_armed_refs.push(broker_order_ref);
            UpgradeOutcome::Upgraded
        }
        Err(err) => {
            tracing::warn!(symbol = %sym, cancelled_tp_ids = ?cancelled_ids, error = %err, "TP-only -> OCO upgrade cancelled simple TP but OCO submit failed; surfacing to AI");
            update_plan_exit_ids(state_store, &plan_key, &cancelled_ids, None);
            push_unprotected(
                outcome,
                sym,
                live_pos,
                live_abs_qty,
                is_short,
                format!(
                    "TP-only -> OCO upgrade failed submitting atomic GTC OCO ({err}); AI trader MUST review and attach target/stop or close."
                ),
            );
            UpgradeOutcome::AbortedFailClosed
        }
    }
}
