//! Deterministic cycle-level safety guards for closed-session LLM gating,
//! protective exit order adjustments (no stop widening / no R:R degradation),
//! and protective leg preservation during open-order reconciliation.

use crate::adapters::{AdapterDecision, OrderAdjustment};
use crate::broker::OpenOrder;
use crate::config::AgentConfig;
use crate::decimal::FixedDecimal;
use crate::permission::{
    infer_us_market_session_with_mode, is_xnys_trading_day, MarketSession, ScheduleMode,
};
use crate::risk::{
    AccountSnapshot, OrderIntent, OrderSide, OrderType, PositionIntentKind, PositionSnapshot,
};
use crate::state::{AgentRuntimeState, PendingExitPlan};
use crate::symbols::symbols_equal;
use crate::wire::AutoTradeRunAnalysisProto;
use chrono::{DateTime, Datelike, Days, NaiveTime, TimeZone, Utc, Weekday};
use chrono_tz::America::New_York;
use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

/// Returns `true` when LLM cycle polling should be skipped because equities/options
/// cannot trade in the active session and off-hours paper orders are disabled.
pub fn should_skip_closed_session_llm(
    session: MarketSession,
    allow_off_hours_paper_orders: bool,
) -> bool {
    !session.can_trade_equities() && !allow_off_hours_paper_orders
}

/// Returns `true` when LLM cycle polling should be skipped because either equities/options
/// cannot trade in the active session (`Closed` / `MaintenanceBreak`) OR the session is
/// extended-hours (`PreMarket` / `AfterHours` / `Overnight`) while `allow_extended_hours` is
/// `false` (and off-hours paper orders are disabled).
pub fn should_skip_non_tradeable_session_llm(
    session: MarketSession,
    allow_extended_hours: bool,
    allow_off_hours_paper_orders: bool,
) -> bool {
    if should_skip_closed_session_llm(session, allow_off_hours_paper_orders) {
        return true;
    }
    !allow_extended_hours && session.is_extended_hours() && !allow_off_hours_paper_orders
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

fn parse_plan_timestamp(raw: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw.trim())
        .ok()
        .map(|dt| dt.with_timezone(&Utc))
}

fn latest_active_plan_for_position<'a>(
    plans: &'a BTreeMap<String, PendingExitPlan>,
    sym: &str,
    is_short: bool,
) -> Option<&'a PendingExitPlan> {
    let entry_side = if is_short {
        OrderSide::Sell
    } else {
        OrderSide::Buy
    };
    plans
        .values()
        .filter(|p| {
            symbols_equal(&p.symbol, sym) && !p.status.is_terminal() && p.side == entry_side
        })
        .max_by(|a, b| {
            let ta = parse_plan_timestamp(&a.updated_at_utc)
                .or_else(|| parse_plan_timestamp(&a.created_at_utc));
            let tb = parse_plan_timestamp(&b.updated_at_utc)
                .or_else(|| parse_plan_timestamp(&b.created_at_utc));
            ta.cmp(&tb)
                .then_with(|| a.updated_at_utc.cmp(&b.updated_at_utc))
                .then_with(|| a.entry_order_id.cmp(&b.entry_order_id))
        })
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
    if adj.new_quantity.is_some_and(|q| !q.is_positive()) {
        return Err("new_quantity must be strictly positive");
    }
    if adj.new_stop_price.is_some_and(|p| !p.is_positive()) {
        return Err("new_stop_price must be strictly positive");
    }
    if adj.new_limit_price.is_some_and(|p| !p.is_positive()) {
        return Err("new_limit_price must be strictly positive");
    }
    if adj.new_stop_limit_price.is_some_and(|p| !p.is_positive()) {
        return Err("new_stop_limit_price must be strictly positive");
    }

    let is_short = pos.quantity.is_negative();
    let pos_abs = pos.quantity.abs().unwrap_or(FixedDecimal::ZERO);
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

    let active_plan = latest_active_plan_for_position(&runtime_state.pending_exit_plans, sym, is_short);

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

    if let Some(new_qty) = adj.new_quantity {
        if pos_abs.is_positive() {
            let order_effective_qty = |o: &OpenOrder| {
                if o.remaining_quantity.is_positive() {
                    o.remaining_quantity
                } else {
                    o.quantity
                }
            };
            let existing_stop_qty = match existing {
                Some(e) if is_stop_order || e.stop_price.is_some() => Some(order_effective_qty(e)),
                Some(e)
                    if existing_group.is_some()
                        || e.order_class.as_deref().is_some_and(|c| {
                            let t = c.trim();
                            t.eq_ignore_ascii_case("oco") || t.eq_ignore_ascii_case("bracket")
                        }) =>
                {
                    sibling_matching(true).map(order_effective_qty)
                }
                None if adj.new_stop_price.is_some() => {
                    sibling_matching(true).map(order_effective_qty)
                }
                _ => None,
            };
            if let Some(prev_stop_qty) = existing_stop_qty {
                // Allow shrinking down to `pos_abs` after a partial close, but never leave
                // previously protected shares uncovered.
                let required_floor = prev_stop_qty.min(pos_abs);
                if new_qty < required_floor {
                    return Err("new_quantity cannot shrink below existing protective stop quantity");
                }
            }
        }
    }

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
                            (None, _, _) => active_plan.and_then(|p| {
                                let otp = p.take_profit_price.or(old_tp)?;
                                let osl = p.stop_loss_price.or(old_sl)?;
                                compute_rr_ratio(is_short, entry, otp, osl)
                            }),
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
        return true;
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

    let is_closing_side_for_pos = (pos_qty.is_positive() && open.side == OrderSide::Sell)
        || (pos_qty.is_negative() && open.side == OrderSide::Buy);
    let is_protective = open.client_order_id.starts_with("exit_")
        || tracked_exit_order_ids.contains(&open.broker_order_ref)
        || crate::risk::oco_group_id(open).is_some_and(|gid| {
            tracked_exit_order_ids.contains(gid) || tracked_entry_order_ids.contains(gid)
        })
        || (is_closing_side_for_pos
            && matches!(open.order_type, OrderType::Stop | OrderType::StopLimit))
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

/// Deterministic micro-profit `sell_to_close` / closing payoff guard.
///
/// When `min_discretionary_close_rr > 0` and an existing position has an active resting
/// stop-loss (`1R = |entry - sl| > 0`) AND strictly positive unrealized profit below
/// `min_discretionary_close_rr * R`, rejects a discretionary close unless the order supplies a
/// non-empty `invalidation_reason` or `reduce_only: true` (or is a stop/bracket/kill-switch/
/// forced cap exit or non-positive unrealized PnL cut).
#[allow(clippy::too_many_arguments)]
pub fn validate_discretionary_close_payoff(
    order: &OrderIntent,
    snapshot: &AccountSnapshot,
    spot_price: Option<FixedDecimal>,
    open_orders: &[OpenOrder],
    pending_exit_plans: &BTreeMap<String, PendingExitPlan>,
    min_discretionary_close_rr: FixedDecimal,
    kill_switch_active: bool,
    force_exit_to_target: bool,
) -> Result<(), String> {
    if !min_discretionary_close_rr.is_positive()
        || kill_switch_active
        || force_exit_to_target
        || order.reduce_only
    {
        return Ok(());
    }
    const MIN_INVALIDATION_REASON_CHARS: usize = 12;
    if order.invalidation_reason.as_deref().is_some_and(|s| {
        s.chars().filter(|c| !c.is_whitespace()).count() >= MIN_INVALIDATION_REASON_CHARS
    }) {
        return Ok(());
    }
    if matches!(order.order_type, OrderType::Stop | OrderType::StopLimit)
        || matches!(
            order.order_class,
            Some(
                crate::risk::OrderClass::Bracket
                    | crate::risk::OrderClass::Oco
                    | crate::risk::OrderClass::Oto
            )
        )
    {
        return Ok(());
    }

    let Some(pos) = snapshot
        .positions
        .iter()
        .find(|p| symbols_equal(&p.symbol, &order.symbol) && !p.quantity.is_zero())
    else {
        return Ok(());
    };

    let is_short = pos.quantity.is_negative();
    let abs_qty = pos.quantity.abs().unwrap_or(FixedDecimal::ZERO);
    let is_closing = match order.side {
        OrderSide::Sell => {
            !is_short
                && order.quantity <= abs_qty
                && order.position_intent != Some(PositionIntentKind::SellToOpen)
        }
        OrderSide::Buy => {
            is_short
                && order.quantity <= abs_qty
                && order.position_intent != Some(PositionIntentKind::BuyToOpen)
        }
    };
    if !is_closing {
        return Ok(());
    }

    if pos.unrealized_pnl.is_negative() {
        return Ok(());
    }

    let close_side = if is_short {
        OrderSide::Buy
    } else {
        OrderSide::Sell
    };
    let active_plan = latest_active_plan_for_position(pending_exit_plans, &order.symbol, is_short);

    let active_sl = open_orders
        .iter()
        .filter(|o| {
            symbols_equal(&o.symbol, &order.symbol)
                && o.side == close_side
                && (matches!(o.order_type, OrderType::Stop | OrderType::StopLimit)
                    || o.stop_price.is_some())
        })
        .find_map(|o| o.stop_price.filter(|p| p.is_positive()))
        .or_else(|| active_plan.and_then(|p| p.stop_loss_price.filter(|s| s.is_positive())));

    let Some(sl) = active_sl else {
        return Ok(());
    };

    let Some(entry) = pos
        .avg_cost
        .is_positive()
        .then_some(pos.avg_cost)
        .or_else(|| active_plan.and_then(|p| p.entry_price.filter(|e| e.is_positive())))
    else {
        return Ok(());
    };

    let one_r = if is_short {
        sl.checked_sub(entry).ok()
    } else {
        entry.checked_sub(sl).ok()
    }
    .filter(|r| r.is_positive());
    let Some(one_r) = one_r else {
        return Ok(());
    };

    let exit_px = order
        .limit_price
        .or(spot_price)
        .unwrap_or(pos.mark_price);
    if !exit_px.is_positive() {
        return Ok(());
    }

    // If mark price already shows a loss (even when unrealized_pnl was left 0 in synthetic
    // snapshots), never block an invalidation cut.
    if pos.unrealized_pnl.is_zero() && pos.mark_price.is_positive() {
        let mark_gain = if is_short {
            entry.checked_sub(pos.mark_price).ok()
        } else {
            pos.mark_price.checked_sub(entry).ok()
        };
        if mark_gain.is_some_and(|g| !g.is_positive()) {
            return Ok(());
        }
    }

    let profit_per_unit = if is_short {
        entry.checked_sub(exit_px).ok()
    } else {
        exit_px.checked_sub(entry).ok()
    };
    let Some(profit_per_unit) = profit_per_unit.filter(|g| g.is_positive()) else {
        return Ok(());
    };

    if let Ok(realized_rr) = FixedDecimal::pct_ratio(profit_per_unit, one_r) {
        if realized_rr < min_discretionary_close_rr {
            return Err(format!(
                "discretionary close on {} blocked: unrealized profit {profit_per_unit} ({realized_rr}R vs active stop {sl}, 1R={one_r}) is below min_discretionary_close_rr {min_discretionary_close_rr}",
                order.symbol
            ));
        }
    }

    Ok(())
}

pub(crate) fn is_tradeable_session_for_cycle(
    session: MarketSession,
    allow_extended_hours: bool,
) -> bool {
    session.can_trade_equities() && (allow_extended_hours || session == MarketSession::Regular)
}

/// Computes the next US tradeable session open strictly after `now_utc` for `schedule_mode`.
///
/// Targets `09:30 ET` on trading days when `!allow_extended_hours`, `04:00 ET` in `Legacy16h`,
/// and additionally overnight opens (`21:00 ET` for `Hours23_5`, `20:00 ET` for `Ats24_5` on
/// days preceding a trading day, including Sunday evenings) when extended hours are allowed.
pub fn next_session_open_utc(
    now_utc: DateTime<Utc>,
    schedule_mode: ScheduleMode,
    allow_extended_hours: bool,
) -> Option<DateTime<Utc>> {
    let et = now_utc.with_timezone(&New_York);
    for offset in 0..=10u64 {
        let day = et.date_naive().checked_add_days(Days::new(offset))?;
        let mut candidate_times = Vec::new();
        if !allow_extended_hours {
            if is_xnys_trading_day(day) {
                candidate_times.push(NaiveTime::from_hms_opt(9, 30, 0)?);
            }
        } else {
            if is_xnys_trading_day(day) {
                candidate_times.push(NaiveTime::from_hms_opt(4, 0, 0)?);
            }
            if day.succ_opt().is_some_and(is_xnys_trading_day) {
                match schedule_mode {
                    ScheduleMode::Hours23_5 => {
                        candidate_times.push(NaiveTime::from_hms_opt(21, 0, 0)?);
                    }
                    ScheduleMode::Ats24_5 => {
                        candidate_times.push(NaiveTime::from_hms_opt(20, 0, 0)?);
                    }
                    ScheduleMode::Legacy16h => {}
                }
            }
        }
        candidate_times.sort_unstable();
        for open_time in candidate_times {
            let local_dt = day.and_time(open_time);
            let open_et = New_York.from_local_datetime(&local_dt).earliest()?;
            let open_utc = open_et.with_timezone(&Utc);
            if open_utc > now_utc {
                let open_session =
                    infer_us_market_session_with_mode(open_utc, None, schedule_mode);
                if is_tradeable_session_for_cycle(open_session, allow_extended_hours) {
                    return Some(open_utc);
                }
            }
        }
    }
    None
}

/// Pure session-aware cycle sleep duration calculation.
///
/// - During tradeable equity sessions under `schedule_mode` (`session.can_trade_equities()` and
///   either `allow_extended_hours` or `MarketSession::Regular`), returns `interval_seconds.max(10)`.
/// - Outside tradeable sessions (`MaintenanceBreak`, `Closed`, or non-RTH when
///   `!allow_extended_hours`), applies `weekend_interval_seconds` on closed Sat/Sun sessions or
///   `closed_interval_seconds` on breaks/holidays/legacy off-hours (`0` = disabled), and clamps
///   the sleep at `next_session_open_utc` (`>= 1s`, zero tight spin loop).
pub fn compute_session_aware_sleep_duration_at(
    interval_seconds: u64,
    closed_interval_seconds: u64,
    weekend_interval_seconds: u64,
    schedule_mode: ScheduleMode,
    allow_extended_hours: bool,
    now_utc: DateTime<Utc>,
) -> Duration {
    let base_secs = interval_seconds.max(10);
    let session = infer_us_market_session_with_mode(now_utc, None, schedule_mode);
    if is_tradeable_session_for_cycle(session, allow_extended_hours) {
        return Duration::from_secs(base_secs);
    }

    let et = now_utc.with_timezone(&New_York);
    let is_weekend =
        session == MarketSession::Closed && matches!(et.weekday(), Weekday::Sat | Weekday::Sun);
    let raw_secs = if is_weekend {
        if weekend_interval_seconds > 0 {
            weekend_interval_seconds
        } else if closed_interval_seconds > 0 {
            closed_interval_seconds
        } else {
            interval_seconds
        }
    } else if closed_interval_seconds > 0 {
        closed_interval_seconds
    } else {
        interval_seconds
    };

    let mut sleep_secs = raw_secs.max(10);
    if let Some(next_open) = next_session_open_utc(now_utc, schedule_mode, allow_extended_hours) {
        let diff_ms = (next_open - now_utc).num_milliseconds().max(1) as u64;
        let until_open = diff_ms.div_ceil(1000).max(1);
        sleep_secs = sleep_secs.min(until_open);
    }
    Duration::from_secs(sleep_secs)
}

/// Resolves session-aware daemon sleep duration from an `AgentConfig` at `now_utc`.
pub fn compute_session_aware_sleep_duration(
    cfg: &AgentConfig,
    now_utc: DateTime<Utc>,
) -> Duration {
    let allow_ext = cfg.risk_overrides.allow_extended_hours.unwrap_or(true);
    compute_session_aware_sleep_duration_at(
        cfg.interval_seconds,
        cfg.closed_interval_seconds,
        cfg.weekend_interval_seconds,
        cfg.effective_schedule_mode(),
        allow_ext,
        now_utc,
    )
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
