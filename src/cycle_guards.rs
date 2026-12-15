//! Deterministic cycle-level safety guards for closed-session LLM gating,
//! protective exit order adjustments (no stop widening / no R:R degradation),
//! and protective leg preservation during open-order reconciliation.

use crate::adapters::{AdapterDecision, OrderAdjustment};
use crate::broker::OpenOrder;
use crate::decimal::FixedDecimal;
use crate::permission::MarketSession;
use crate::risk::{OrderIntent, OrderSide, OrderType, PositionIntentKind, PositionSnapshot};
use crate::state::AgentRuntimeState;
use crate::symbols::symbols_equal;
use crate::wire::AutoTradeRunAnalysisProto;
use std::collections::{BTreeMap, HashSet};

/// Returns `true` when LLM cycle polling should be skipped because equities/options
/// cannot trade in the active session and off-hours paper orders are disabled.
pub fn should_skip_closed_session_llm(
    session: MarketSession,
    allow_off_hours_paper_orders: bool,
) -> bool {
    !session.can_trade_equities() && !allow_off_hours_paper_orders
}

/// Builds a deterministic stand-pat `AdapterDecision` without calling an LLM.
pub fn closed_session_stand_pat_decision(session: MarketSession) -> AdapterDecision {
    let _ = session;
    AdapterDecision {
        orders: Vec::new(),
        order_adjustments: Vec::new(),
        run_analysis: AutoTradeRunAnalysisProto {
            schema_version: 1,
            decision_mode: "stand_pat".to_string(),
            ..Default::default()
        },
        cited_metrics: BTreeMap::new(),
        ground_truth_snapshot_id: String::new(),
        tool_calls_count: 0,
        tool_names: Vec::new(),
        web_searches_count: 0,
        task_id: None,
        trajectory: Vec::new(),
    }
}

fn compute_rr_ratio(
    is_short: bool,
    entry: FixedDecimal,
    tp: FixedDecimal,
    sl: FixedDecimal,
) -> Option<FixedDecimal> {
    let risk = if is_short {
        sl.checked_sub(entry).ok()?
    } else {
        entry.checked_sub(sl).ok()?
    };
    if !risk.is_positive() {
        // Breakeven+ profit ratcheting (stop already locked at/past entry) has zero/negative
        // remaining risk and must never be rejected by minimum R:R gates.
        return None;
    }
    let reward = if is_short {
        entry.checked_sub(tp).ok()?
    } else {
        tp.checked_sub(entry).ok()?
    };
    if !reward.is_positive() {
        return Some(FixedDecimal::ZERO);
    }
    FixedDecimal::pct_ratio(reward, risk).ok()
}

/// Validates an `OrderAdjustment` against stop-widening, TP/SL crossing, and
/// `min_reward_risk_ratio` degradation (allowing strict R:R improvements).
pub fn validate_order_adjustment_risk_bounds(
    sym: &str,
    pos: &PositionSnapshot,
    adj: &OrderAdjustment,
    existing: Option<&OpenOrder>,
    open_orders: &[OpenOrder],
    runtime_state: &AgentRuntimeState,
    min_reward_risk_ratio: FixedDecimal,
) -> Result<(), &'static str> {
    let is_short = pos.quantity.is_negative();
    let close_side = if is_short {
        OrderSide::Buy
    } else {
        OrderSide::Sell
    };

    if let (Some(sp), Some(slp)) = (adj.new_stop_price, adj.new_stop_limit_price) {
        if (!is_short && slp > sp) || (is_short && slp < sp) {
            return Err("stop_limit_price conflicts with stop_price trigger direction");
        }
    }

    let active_plan = runtime_state
        .pending_exit_plans
        .values()
        .filter(|p| symbols_equal(&p.symbol, sym) && !p.status.is_terminal())
        .max_by(|a, b| a.updated_at_utc.cmp(&b.updated_at_utc));

    let is_stop_order =
        existing.is_some_and(|o| matches!(o.order_type, OrderType::Stop | OrderType::StopLimit));
    let existing_group = existing.and_then(crate::risk::oco_group_id);

    let sibling_matching = |want_stop: bool| -> Option<&OpenOrder> {
        open_orders
            .iter()
            .filter(|o| {
                symbols_equal(&o.symbol, sym)
                    && o.side == close_side
                    && existing.is_none_or(|e| o.broker_order_ref != e.broker_order_ref)
                    && (matches!(o.order_type, OrderType::Stop | OrderType::StopLimit)
                        || o.stop_price.is_some())
                        == want_stop
            })
            .max_by_key(|o| {
                let same_group =
                    existing_group.is_some() && crate::risk::oco_group_id(o) == existing_group;
                u8::from(same_group)
            })
    };

    let old_sl = existing
        .and_then(|o| o.stop_price)
        .or_else(|| sibling_matching(true).and_then(|o| o.stop_price))
        .or_else(|| active_plan.and_then(|p| p.stop_loss_price));

    let old_tp = existing
        .filter(|_| !is_stop_order)
        .and_then(|o| o.limit_price)
        .or_else(|| sibling_matching(false).and_then(|o| o.limit_price))
        .or_else(|| active_plan.and_then(|p| p.take_profit_price));

    if let Some(new_sl) = adj.new_stop_price {
        if let Some(prev_sl) = existing.and_then(|o| o.stop_price).or(old_sl) {
            if (!is_short && new_sl < prev_sl) || (is_short && new_sl > prev_sl) {
                return Err("new_stop_price widens existing stop loss");
            }
        }
    }

    if is_stop_order {
        let new_sl_lim = adj.new_stop_limit_price.or(adj.new_limit_price);
        if let (Some(new_slp), Some(prev_slp)) = (new_sl_lim, existing.and_then(|o| o.limit_price))
        {
            if (!is_short && new_slp < prev_slp) || (is_short && new_slp > prev_slp) {
                return Err("stop_limit_price widens existing stop limit");
            }
        }
    } else if let (Some(new_slp), Some(prev_slp)) = (
        adj.new_stop_limit_price,
        active_plan.and_then(|p| p.stop_loss_limit_price),
    ) {
        if (!is_short && new_slp < prev_slp) || (is_short && new_slp > prev_slp) {
            return Err("stop_limit_price widens active plan stop limit");
        }
    }

    let eff_sl = adj.new_stop_price.or(old_sl);
    let is_stop_limit_order = existing.is_some_and(|o| o.order_type == OrderType::StopLimit);
    let existing_stop_limit = if is_stop_limit_order {
        existing.and_then(|o| o.limit_price)
    } else {
        active_plan.and_then(|p| p.stop_loss_limit_price)
    };
    let eff_sl_lim = adj
        .new_stop_limit_price
        .or(if is_stop_limit_order {
            adj.new_limit_price
        } else {
            None
        })
        .or(existing_stop_limit);
    if adj.new_stop_price.is_some()
        || adj.new_stop_limit_price.is_some()
        || (is_stop_limit_order && adj.new_limit_price.is_some())
    {
        if let (Some(sp), Some(slp)) = (eff_sl, eff_sl_lim) {
            if (!is_short && slp > sp) || (is_short && slp < sp) {
                return Err("stop_limit_price conflicts with stop_price trigger direction");
            }
        }
    }
    let eff_tp = if existing.is_some() && is_stop_order {
        old_tp
    } else {
        adj.new_limit_price.or(old_tp)
    };

    if let (Some(tp), Some(sl)) = (eff_tp, eff_sl) {
        if (!is_short && tp <= sl) || (is_short && tp >= sl) {
            return Err("take_profit crosses or equals active stop_loss");
        }

        let has_existing_protection = existing.is_some() || old_sl.is_some() || old_tp.is_some();
        let modifies_tp_or_sl = existing.is_none()
            || adj.new_stop_price.is_some()
            || (!is_stop_order && adj.new_limit_price.is_some());
        if modifies_tp_or_sl && has_existing_protection && min_reward_risk_ratio.is_positive() {
            let entry_px = active_plan
                .and_then(|p| p.entry_price)
                .filter(|p| p.is_positive())
                .or_else(|| pos.avg_cost.is_positive().then_some(pos.avg_cost));
            if let Some(entry) = entry_px {
                if let Some(new_rr) = compute_rr_ratio(is_short, entry, tp, sl) {
                    if new_rr < min_reward_risk_ratio {
                        let old_rr = match (existing, old_tp, old_sl) {
                            (Some(_), Some(otp), Some(osl)) => {
                                compute_rr_ratio(is_short, entry, otp, osl)
                            }
                            _ => None,
                        };
                        if old_rr.is_none_or(|prev| new_rr <= prev) {
                            return Err(
                                "adjustment degrades or holds reward-to-risk ratio below min_reward_risk_ratio",
                            );
                        }
                    }
                }
            }
        }
    }

    Ok(())
}

fn open_crosses_opposite_intent(open: &OpenOrder, intent: &OrderIntent) -> bool {
    let Some(intent_lim) = intent.limit_price else {
        return false;
    };
    let is_stop = matches!(open.order_type, OrderType::Stop | OrderType::StopLimit);
    match (open.side, intent.side) {
        (OrderSide::Sell, OrderSide::Buy) => {
            if is_stop {
                open.stop_price.is_some_and(|sl| intent_lim <= sl)
            } else {
                open.limit_price
                    .is_some_and(|sell_lim| intent_lim >= sell_lim)
            }
        }
        (OrderSide::Buy, OrderSide::Sell) => {
            if is_stop {
                open.stop_price.is_some_and(|sl| intent_lim >= sl)
            } else {
                open.limit_price
                    .is_some_and(|buy_lim| intent_lim <= buy_lim)
            }
        }
        _ => true,
    }
}

/// Returns `true` if `open` should be preserved (NOT cancelled) when reconciling
/// `sym_intents` on a symbol: preserves protective exit legs (`exit_*`, tracked exit IDs,
/// `parent_order_id`-matched child legs, `Stop`/`StopLimit`/`Oco`) when placing non-crossing
/// opening/add-on orders, and preserves resting RTH brackets during closed/extended hours
/// unless an approved order explicitly closes/reduces that position.
pub fn should_preserve_agent_open_order(
    open: &OpenOrder,
    sym_intents: &[&OrderIntent],
    pos_qty: FixedDecimal,
    tracked_exit_order_ids: &HashSet<String>,
    tracked_entry_order_ids: &HashSet<String>,
    is_closed_or_ext: bool,
) -> bool {
    let closes_pos = sym_intents.iter().any(|intent| {
        (pos_qty.is_positive()
            && intent.side == OrderSide::Sell
            && intent.position_intent != Some(PositionIntentKind::SellToOpen))
            || (pos_qty.is_negative()
                && intent.side == OrderSide::Buy
                && intent.position_intent != Some(PositionIntentKind::BuyToOpen))
    });
    if closes_pos {
        return false;
    }

    let is_protective = open.client_order_id.starts_with("exit_")
        || tracked_exit_order_ids.contains(&open.broker_order_ref)
        || crate::risk::oco_group_id(open).is_some_and(|gid| {
            tracked_exit_order_ids.contains(gid) || tracked_entry_order_ids.contains(gid)
        })
        || matches!(open.order_type, OrderType::Stop | OrderType::StopLimit)
        || open
            .order_class
            .as_deref()
            .is_some_and(|c| c.trim().eq_ignore_ascii_case("oco"));
    let is_rth_bracket = crate::risk::oco_group_id(open).is_some()
        || open.order_class.as_deref().is_some_and(|c| {
            matches!(
                c.trim().to_ascii_lowercase().as_str(),
                "bracket" | "oco" | "oto"
            )
        })
        || (is_protective
            && open
                .time_in_force
                .as_deref()
                .is_some_and(|t| t.eq_ignore_ascii_case("gtc")));

    if is_closed_or_ext && (is_protective || is_rth_bracket) {
        return true;
    }

    is_protective
        && !sym_intents.is_empty()
        && sym_intents
            .iter()
            .all(|intent| open.side != intent.side && !open_crosses_opposite_intent(open, intent))
}

/// Builds a `ReplaceOrderRequest` that omits `quantity` (`None`) on `oco` / `bracket` orders
/// (or parent-linked OCO/bracket child legs) when `new_quantity` matches the existing order's
/// quantity, avoiding Alpaca `42210000 "qty cannot be changed for advanced orders"`.
pub fn build_replace_order_request(
    existing: &OpenOrder,
    new_quantity: Option<FixedDecimal>,
    limit_price: Option<FixedDecimal>,
    stop_price: Option<FixedDecimal>,
    stop_limit_price: Option<FixedDecimal>,
) -> crate::broker::ReplaceOrderRequest {
    let is_advanced_order = existing.order_class.as_deref().is_some_and(|c| {
        let trimmed = c.trim();
        trimmed.eq_ignore_ascii_case("oco") || trimmed.eq_ignore_ascii_case("bracket")
    }) || crate::risk::oco_group_id(existing).is_some();
    let effective_quantity = match new_quantity {
        Some(qty)
            if is_advanced_order
                && (qty == existing.quantity
                    || (existing.filled_quantity.is_zero()
                        && qty == existing.remaining_quantity)) =>
        {
            None
        }
        other => other,
    };
    crate::broker::ReplaceOrderRequest {
        quantity: effective_quantity,
        limit_price,
        stop_price,
        stop_limit_price,
        ..Default::default()
    }
}

/// Returns `true` when every optional field of `req` is `None` (no-op replace).
pub fn replace_request_is_empty(req: &crate::broker::ReplaceOrderRequest) -> bool {
    req.plugin_id.is_none()
        && req.quantity.is_none()
        && req.limit_price.is_none()
        && req.stop_price.is_none()
        && req.stop_limit_price.is_none()
        && req.trail.is_none()
        && req.time_in_force.is_none()
        && req.client_order_id.is_none()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fd(s: &str) -> FixedDecimal {
        FixedDecimal::from_str_exact(s).unwrap()
    }

    #[test]
    fn build_replace_order_request_omits_unchanged_qty_on_oco_and_bracket() {
        let base = OpenOrder {
            broker_order_ref: "bb-oco-P".into(),
            client_order_id: "exit_bb_tp".into(),
            symbol: "BB".into(),
            asset_type: crate::risk::AssetType::Equity,
            side: OrderSide::Sell,
            order_type: OrderType::Limit,
            quantity: fd("10"),
            filled_quantity: FixedDecimal::ZERO,
            remaining_quantity: fd("10"),
            notional: None,
            limit_price: Some(fd("130")),
            stop_price: None,
            status: "new".into(),
            order_class: Some("oco".into()),
            time_in_force: Some("gtc".into()),
            submitted_at_utc: None,
            parent_order_id: None,
        };
        let oco_parent =
            build_replace_order_request(&base, Some(fd("10")), Some(fd("135")), None, None);
        assert_eq!(oco_parent.quantity, None);
        assert_eq!(oco_parent.limit_price, Some(fd("135")));

        let oco_child = OpenOrder {
            broker_order_ref: "bb-oco-C".into(),
            order_type: OrderType::Stop,
            limit_price: None,
            stop_price: Some(fd("80")),
            status: "held".into(),
            order_class: None,
            parent_order_id: Some("bb-oco-P".into()),
            ..base.clone()
        };
        assert_eq!(
            build_replace_order_request(&oco_child, Some(fd("10")), None, Some(fd("95")), None)
                .quantity,
            None
        );

        let bracket = OpenOrder {
            order_class: Some("bracket".into()),
            parent_order_id: Some("ent-1".into()),
            ..base.clone()
        };
        assert_eq!(
            build_replace_order_request(&bracket, Some(fd("10")), Some(fd("140")), None, None)
                .quantity,
            None
        );
        assert_eq!(
            build_replace_order_request(&bracket, Some(fd("8")), Some(fd("140")), None, None)
                .quantity,
            Some(fd("8"))
        );

        let simple = OpenOrder {
            order_class: Some("simple".into()),
            parent_order_id: None,
            ..base.clone()
        };
        assert_eq!(
            build_replace_order_request(&simple, Some(fd("10")), Some(fd("140")), None, None)
                .quantity,
            Some(fd("10"))
        );

        let partial_oco = OpenOrder {
            quantity: fd("10"),
            filled_quantity: fd("4"),
            remaining_quantity: fd("6"),
            ..base.clone()
        };
        assert_eq!(
            build_replace_order_request(&partial_oco, Some(fd("6")), None, None, None).quantity,
            Some(fd("6"))
        );

        let empty_req = build_replace_order_request(&base, Some(fd("10")), None, None, None);
        assert!(replace_request_is_empty(&empty_req));
        assert!(!replace_request_is_empty(&oco_parent));
    }

    #[test]
    fn validate_order_adjustment_checks_single_field_stop_limit_direction() {
        let pos = PositionSnapshot {
            symbol: "AAPL".into(),
            asset_type: crate::risk::AssetType::Equity,
            quantity: fd("10"),
            avg_cost: fd("100"),
            mark_price: fd("102"),
            market_value: fd("1020"),
            unrealized_pnl: fd("20"),
            option_type: None,
            strike: None,
            expiration: None,
        };
        let stop_lim_sl = OpenOrder {
            broker_order_ref: "sl-1".into(),
            client_order_id: "exit_sl".into(),
            symbol: "AAPL".into(),
            asset_type: crate::risk::AssetType::Equity,
            side: OrderSide::Sell,
            order_type: OrderType::StopLimit,
            quantity: fd("10"),
            filled_quantity: FixedDecimal::ZERO,
            remaining_quantity: fd("10"),
            notional: None,
            limit_price: Some(fd("94")),
            stop_price: Some(fd("95")),
            status: "new".into(),
            order_class: Some("oco".into()),
            time_in_force: Some("gtc".into()),
            submitted_at_utc: None,
            parent_order_id: None,
        };
        let rt = AgentRuntimeState::default();
        let bad_single_slp = OrderAdjustment {
            symbol: "AAPL".into(),
            order_id: Some("sl-1".into()),
            new_quantity: None,
            new_limit_price: None,
            new_stop_price: None,
            new_stop_limit_price: Some(fd("96")),
            rationale: "Raise stop_limit above resting stop".into(),
        };
        let orders = vec![stop_lim_sl.clone()];
        assert!(validate_order_adjustment_risk_bounds(
            "AAPL",
            &pos,
            &bad_single_slp,
            Some(&stop_lim_sl),
            &orders,
            &rt,
            fd("1.5"),
        )
        .is_err());
    }
}
