//! Zero-mock regression tests for risk, regime policy, fixed-point decimal,
//! share-class symbol normalization, and wash-sale audit fixes.

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{NaiveDate, TimeZone, Utc};
use http::{header, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use prost::Message;
use quant_agent::adapters::{AdapterDecision, AdapterError, CycleContext, DecisionAdapter};
use quant_agent::broker::gateway::{pb, TradeGatewayBroker};
use quant_agent::broker::{AssetSpec, BrokerFill, LiveQuote, MarketClock, OpenOrder};
use quant_agent::config::{AgentConfig, BrokerKind, ExecutionEnv, RiskOverrides, UploadPolicy};
use quant_agent::decimal::{DecimalValue, FixedDecimal};
use quant_agent::engine::{agent_order_id_prefix, run_once_cycle, CycleOptions};
use quant_agent::permission::{MarketCyclePhase, MarketSession, ScheduleMode};
use quant_agent::quantvibe_client::QuantVibeClient;
use quant_agent::regime_policy::{
    evaluate_regime_guidance, is_inverse_etf_instrument, BearShortInstrumentMode,
    MarketCycleSnapshot, RegimePolicy, RegimePolicyOverrides,
};
use quant_agent::risk::{
    compute_current_invested_usd, compute_daily_drawdown_status, compute_order_exposure_notional,
    evaluate_order_batch, evaluate_order_batch_with_context,
    reconstruct_same_session_closed_symbols, AccountSnapshot, AssetType, OrderClass, OrderIntent,
    OrderSide, OrderType, PositionIntentKind, PositionSnapshot, RiskEvalContext, RiskPolicy,
};
use quant_agent::wash_sale::{
    extract_realized_loss_records_from_fills, find_preceding_30d_replacement_lots,
    has_preceding_30d_replacement_lot, reconstruct_wash_sale_cooldowns, wash_sale_matches_order,
    WashSaleLossRecord,
};
use quant_agent::wire::{
    AutoTradeReviewedInvestmentProto, AutoTradeRunAnalysisProto, HydratedOptionContract,
};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

fn fd(s: &str) -> FixedDecimal {
    FixedDecimal::from_str_exact(s).unwrap()
}

fn rth_now() -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, 1, 15, 0, 0).unwrap()
}

fn rth_clock() -> MarketClock {
    let now = rth_now();
    MarketClock::from_session(
        now.to_rfc3339(),
        MarketSession::Regular,
        ScheduleMode::Hours23_5,
        "2026-06-02T13:30:00Z".into(),
        "2026-06-01T20:00:00Z".into(),
    )
}

fn eq_order(cid: &str, sym: &str, side: OrderSide, qty: &str, px: &str) -> OrderIntent {
    OrderIntent {
        client_order_id: cid.into(),
        symbol: sym.into(),
        asset_type: AssetType::Equity,
        side,
        order_type: OrderType::Limit,
        quantity: fd(qty),
        limit_price: Some(fd(px)),
        stop_price: None,
        option_type: None,
        strike: None,
        expiration: None,
        position_intent: None,
        extended_hours: false,
        time_in_force: Some("day".into()),
        order_class: Some(OrderClass::Simple),
        take_profit_price: None,
        stop_loss_price: None,
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "audit regression test".into(),
    }
}

#[allow(clippy::too_many_arguments)]
fn opt_order(
    cid: &str,
    occ: &str,
    opt_type: &str,
    strike: &str,
    exp: &str,
    side: OrderSide,
    qty: &str,
    px: &str,
) -> OrderIntent {
    OrderIntent {
        client_order_id: cid.into(),
        symbol: occ.into(),
        asset_type: AssetType::Option,
        side,
        order_type: OrderType::Limit,
        quantity: fd(qty),
        limit_price: Some(fd(px)),
        stop_price: None,
        option_type: Some(opt_type.into()),
        strike: Some(fd(strike)),
        expiration: Some(exp.into()),
        position_intent: None,
        extended_hours: false,
        time_in_force: Some("day".into()),
        order_class: Some(OrderClass::Simple),
        take_profit_price: (side == OrderSide::Buy).then(|| fd("50")),
        stop_loss_price: None,
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "audit option test".into(),
    }
}

fn eq_pos(sym: &str, qty: &str, mark: &str) -> PositionSnapshot {
    let q = fd(qty);
    let m = fd(mark);
    PositionSnapshot {
        symbol: sym.into(),
        asset_type: AssetType::Equity,
        quantity: q,
        avg_cost: m,
        mark_price: m,
        market_value: q.checked_mul(m).unwrap(),
        unrealized_pnl: FixedDecimal::ZERO,
        option_type: None,
        strike: None,
        expiration: None,
    }
}

fn opt_pos(
    occ: &str,
    opt_type: &str,
    strike: &str,
    exp: &str,
    qty: &str,
    mark: &str,
) -> PositionSnapshot {
    let q = fd(qty);
    let m = fd(mark);
    let mv = q
        .checked_mul(m)
        .unwrap()
        .checked_mul(FixedDecimal::HUNDRED)
        .unwrap();
    PositionSnapshot {
        symbol: occ.into(),
        asset_type: AssetType::Option,
        quantity: q,
        avg_cost: m,
        mark_price: m,
        market_value: mv,
        unrealized_pnl: FixedDecimal::ZERO,
        option_type: Some(opt_type.into()),
        strike: Some(fd(strike)),
        expiration: Some(exp.into()),
    }
}

#[allow(clippy::too_many_arguments)]
fn open_ord(
    id: &str,
    cid: &str,
    sym: &str,
    asset_type: AssetType,
    side: OrderSide,
    qty: &str,
    rem: &str,
    px: Option<&str>,
    status: &str,
    order_class: Option<&str>,
    parent: Option<&str>,
) -> OpenOrder {
    OpenOrder {
        broker_order_ref: id.into(),
        client_order_id: cid.into(),
        symbol: sym.into(),
        asset_type,
        side,
        order_type: OrderType::Limit,
        quantity: fd(qty),
        filled_quantity: fd(qty).checked_sub(fd(rem)).unwrap(),
        remaining_quantity: fd(rem),
        notional: None,
        limit_price: px.map(fd),
        stop_price: None,
        status: status.into(),
        order_class: order_class.map(str::to_string),
        time_in_force: Some("day".into()),
        submitted_at_utc: None,
        parent_order_id: parent.map(str::to_string),
    }
}

fn snap(equity: &str, cash: &str, bp: &str, positions: Vec<PositionSnapshot>) -> AccountSnapshot {
    AccountSnapshot {
        as_of_utc: rth_now().to_rfc3339(),
        equity_nav: fd(equity),
        last_equity: fd(equity),
        cash: fd(cash),
        buying_power: fd(bp),
        non_marginable_buying_power: Some(fd(cash)),
        shorting_enabled: true,
        options_trading_level: Some(3),
        account_status: "ACTIVE".into(),
        positions,
        ..Default::default()
    }
}

fn fill(id: &str, sym: &str, asset_type: AssetType, side: OrderSide, qty: &str, px: &str, ts: &str) -> BrokerFill {
    BrokerFill {
        client_fill_id: id.into(),
        broker_order_ref: format!("ref-{id}"),
        symbol: sym.into(),
        asset_type,
        side,
        order_type: OrderType::Limit,
        quantity: fd(qty),
        fill_price: fd(px),
        notional: fd(qty)
            .checked_mul(fd(px))
            .unwrap()
            .checked_mul(asset_type.contract_multiplier())
            .unwrap(),
        fee: FixedDecimal::ZERO,
        realized_pnl: FixedDecimal::ZERO,
        option_type: None,
        strike: None,
        expiration: None,
        executed_at_utc: ts.into(),
        rationale: String::new(),
    }
}

#[test]
fn short_equity_respects_allow_margin_open_order_bp_and_prevents_short_plus_buy_double_spend() {
    let spots = BTreeMap::from([("AAPL".into(), fd("100")), ("MSFT".into(), fd("100"))]);
    let mut policy = RiskPolicy {
        allow_short: true,
        allow_margin: false,
        max_single_position_pct: fd("0.80"),
        max_gross_leverage: fd("2.0"),
        require_bracket_on_entry: false,
        enforce_pdt_guard: false,
        ..Default::default()
    };

    // 1. allow_margin=false: cash=$500, buying_power=$20k -> $1k short must reject.
    let acct_margin_only = snap("20000", "500", "20000", vec![]);
    let ev1 = evaluate_order_batch(
        &policy,
        &acct_margin_only,
        &spots,
        vec![eq_order("s1", "AAPL", OrderSide::Sell, "10", "100")],
    );
    assert_eq!(ev1.rejected[0].code, "INSUFFICIENT_CASH");

    // 2. Short + Buy in one cycle cannot double-spend buying power ($10k cash/bp, two $6k orders).
    policy.allow_margin = true;
    let acct_10k = snap("20000", "10000", "10000", vec![]);
    let ev2 = evaluate_order_batch(
        &policy,
        &acct_10k,
        &spots,
        vec![
            eq_order("s-6k", "AAPL", OrderSide::Sell, "60", "100"),
            eq_order("b-6k", "MSFT", OrderSide::Buy, "60", "100"),
        ],
    );
    assert_eq!(ev2.approved.len(), 1);
    assert_eq!(ev2.approved[0].client_order_id, "s-6k");
    assert_eq!(ev2.rejected.len(), 1);
    assert!(
        matches!(
            ev2.rejected[0].code.as_str(),
            "INSUFFICIENT_CASH" | "INSUFFICIENT_BUYING_POWER"
        ),
        "unexpected code: {}",
        ev2.rejected[0].code
    );

    // 3. Resting foreign open buy ($6k) subtracted from remaining_buying_power on short equity.
    let resting_buy = open_ord(
        "o-buy",
        "foreign-b",
        "MSFT",
        AssetType::Equity,
        OrderSide::Buy,
        "60",
        "60",
        Some("100"),
        "new",
        None,
        None,
    );
    let ctx_buy = RiskEvalContext {
        now_utc: rth_now(),
        open_orders: std::slice::from_ref(&resting_buy),
        ..Default::default()
    };
    let ev3 = evaluate_order_batch_with_context(
        &policy,
        &acct_10k,
        &spots,
        vec![eq_order("s-6k", "AAPL", OrderSide::Sell, "60", "100")],
        &ctx_buy,
    );
    assert_eq!(ev3.rejected[0].code, "INSUFFICIENT_BUYING_POWER");

    // 4. Resting foreign open short ($6k) subtracted from remaining_buying_power on buy equity.
    let resting_short = open_ord(
        "o-short",
        "foreign-s",
        "AAPL",
        AssetType::Equity,
        OrderSide::Sell,
        "60",
        "60",
        Some("100"),
        "new",
        None,
        None,
    );
    let ctx_short = RiskEvalContext {
        now_utc: rth_now(),
        open_orders: std::slice::from_ref(&resting_short),
        ..Default::default()
    };
    let ev4 = evaluate_order_batch_with_context(
        &policy,
        &acct_10k,
        &spots,
        vec![eq_order("b-6k", "MSFT", OrderSide::Buy, "60", "100")],
        &ctx_short,
    );
    assert!(matches!(
        ev4.rejected[0].code.as_str(),
        "INSUFFICIENT_CASH" | "INSUFFICIENT_BUYING_POWER"
    ));
}

#[test]
fn existing_short_options_valued_at_collateral_and_short_option_checks_gross_leverage() {
    let put_occ = "AAPL260619P00100000";
    let call_occ = "MSFT260619C00100000";
    let new_put_occ = "NVDA260619P00100000";
    let spots = BTreeMap::from([
        ("AAPL".into(), fd("100")),
        ("MSFT".into(), fd("200")), // spot > strike to verify 0.20 * spot * 100 + prem
        ("NVDA".into(), fd("100")),
        (put_occ.into(), fd("1")),
        (call_occ.into(), fd("2")),
        (new_put_occ.into(), fd("1")),
    ]);
    let policy = RiskPolicy {
        allow_options: true,
        allow_short_options: true,
        allow_margin: true,
        max_single_position_pct: fd("1.0"),
        max_options_allocation_pct: fd("0.40"),
        max_gross_leverage: fd("1.0"),
        require_bracket_on_entry: false,
        enforce_pdt_guard: false,
        ..Default::default()
    };

    // 1. Existing short put (-1 @ $1 prem, $100 strike -> $10,000 collateral) + existing short call
    //    (-1 @ $2 prem, $100 strike, spot $200 -> 0.20*200*100 + 200 = $4,200 collateral) = $14,200
    //    on $30k equity (options cap = $12,000) -> adding another short put must reject!
    let acct = snap(
        "30000",
        "30000",
        "30000",
        vec![
            opt_pos(put_occ, "PUT", "100", "2026-06-19", "-1", "1"),
            opt_pos(call_occ, "CALL", "100", "2026-06-19", "-1", "2"),
        ],
    );
    let ev = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![opt_order(
            "sp-new",
            new_put_occ,
            "PUT",
            "100",
            "2026-06-19",
            OrderSide::Sell,
            "1",
            "1",
        )],
        &RiskEvalContext {
            now_utc: rth_now(),
            ..Default::default()
        },
    );
    assert_eq!(ev.rejected[0].code, "MAX_OPTIONS_ALLOCATION_EXCEEDED");

    // 2. Opening short put must hit MAX_GROSS_LEVERAGE_EXCEEDED before mutating gross_exposure.
    let lev_policy = RiskPolicy {
        max_options_allocation_pct: fd("1.0"),
        max_gross_leverage: fd("0.50"), // $15k cap on $30k equity
        ..policy.clone()
    };
    let acct_eq = snap(
        "30000",
        "30000",
        "30000",
        vec![eq_pos("AAPL", "100", "100")], // $10k gross
    );
    let ev_lev = evaluate_order_batch_with_context(
        &lev_policy,
        &acct_eq,
        &spots,
        vec![opt_order(
            "sp-lev",
            new_put_occ,
            "PUT",
            "100",
            "2026-06-19",
            OrderSide::Sell,
            "1", // $10k collateral -> $20k gross > $15k
            "1",
        )],
        &RiskEvalContext {
            now_utc: rth_now(),
            ..Default::default()
        },
    );
    assert_eq!(ev_lev.rejected[0].code, "MAX_GROSS_LEVERAGE_EXCEEDED");

    // 3. Existing short call uses spot ($200) -> $4,200 (not strike $100 -> $2,200):
    //    on $10k equity with 0.30 options cap ($3k), $4,200 already breaches, blocking a $100 call buy.
    let acct_call = snap(
        "10000",
        "10000",
        "10000",
        vec![opt_pos(call_occ, "CALL", "100", "2026-06-19", "-1", "2")],
    );
    let call_cap_pol = RiskPolicy {
        max_options_allocation_pct: fd("0.30"),
        ..policy
    };
    let ev_call = evaluate_order_batch_with_context(
        &call_cap_pol,
        &acct_call,
        &spots,
        vec![opt_order(
            "b-opt",
            new_put_occ,
            "PUT",
            "100",
            "2026-06-19",
            OrderSide::Buy,
            "1",
            "1",
        )],
        &RiskEvalContext {
            now_utc: rth_now(),
            ..Default::default()
        },
    );
    assert_eq!(ev_call.rejected[0].code, "MAX_OPTIONS_ALLOCATION_EXCEEDED");
}

#[test]
fn resting_open_orders_count_toward_gross_and_options_mv_and_skip_held_bracket_children() {
    let opt_a = "AAPL260619C00100000";
    let opt_b = "MSFT260619C00100000";
    let spots = BTreeMap::from([
        ("AAPL".into(), fd("100")),
        ("MSFT".into(), fd("100")),
        (opt_a.into(), fd("10")),
        (opt_b.into(), fd("10")),
    ]);
    let policy = RiskPolicy {
        allow_options: true,
        allow_margin: true,
        max_single_position_pct: fd("1.0"),
        max_options_allocation_pct: fd("0.25"), // $2,500
        max_gross_leverage: fd("1.0"),          // $10,000
        require_bracket_on_entry: false,
        enforce_pdt_guard: false,
        ..Default::default()
    };
    let acct = snap("10000", "20000", "20000", vec![]);

    // 1. Resting foreign open BUY $8k + new BUY $3k -> $11k > $10k MAX_GROSS_LEVERAGE_EXCEEDED.
    let rest_eq = open_ord(
        "r1",
        "foreign-1",
        "AAPL",
        AssetType::Equity,
        OrderSide::Buy,
        "80",
        "80",
        Some("100"),
        "new",
        None,
        None,
    );
    let ev_g = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![eq_order("b-msft", "MSFT", OrderSide::Buy, "30", "100")],
        &RiskEvalContext {
            now_utc: rth_now(),
            open_orders: std::slice::from_ref(&rest_eq),
            ..Default::default()
        },
    );
    assert_eq!(ev_g.rejected[0].code, "MAX_GROSS_LEVERAGE_EXCEEDED");

    // 2. Resting foreign open option BUY $2k + new option BUY $1k -> $3k > $2.5k options cap.
    let rest_opt = open_ord(
        "ro1",
        "foreign-o1",
        opt_a,
        AssetType::Option,
        OrderSide::Buy,
        "2",
        "2",
        Some("10"),
        "new",
        None,
        None,
    );
    let ev_o = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![opt_order(
            "bo2",
            opt_b,
            "CALL",
            "100",
            "2026-06-19",
            OrderSide::Buy,
            "1",
            "10",
        )],
        &RiskEvalContext {
            now_utc: rth_now(),
            open_orders: std::slice::from_ref(&rest_opt),
            ..Default::default()
        },
    );
    assert_eq!(ev_o.rejected[0].code, "MAX_OPTIONS_ALLOCATION_EXCEEDED");

    // 3. Unfilled bracket parent BUY 10 @ $100 + held TP/SL child SELL 10:
    //    held children MUST NOT inflate invested USD, trigger wash-trade cross conflict,
    //    or block a new BUY on the other symbol.
    let bracket_parent = open_ord(
        "brk-p",
        "ag-brk-p",
        "AAPL",
        AssetType::Equity,
        OrderSide::Buy,
        "10",
        "10",
        Some("100"),
        "new",
        Some("bracket"),
        None,
    );
    let held_tp = open_ord(
        "brk-tp",
        "ag-brk-tp",
        "AAPL",
        AssetType::Equity,
        OrderSide::Sell,
        "10",
        "10",
        Some("100"),
        "held",
        Some("bracket"),
        Some("brk-p"),
    );
    let held_sl = open_ord(
        "brk-sl",
        "ag-brk-sl",
        "AAPL",
        AssetType::Equity,
        OrderSide::Sell,
        "10",
        "10",
        Some("95"),
        "held",
        Some("bracket"),
        Some("brk-p"),
    );
    let brk_orders = vec![bracket_parent, held_tp, held_sl];
    assert_eq!(
        compute_current_invested_usd(&acct, &brk_orders, &spots).unwrap(),
        fd("1000"),
        "held bracket children must not inflate invested USD"
    );
    let ev_brk = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![eq_order("b-aapl", "AAPL", OrderSide::Buy, "5", "100")],
        &RiskEvalContext {
            now_utc: rth_now(),
            open_orders: &brk_orders,
            agent_order_prefix: Some("ag-"),
            ..Default::default()
        },
    );
    assert_eq!(
        ev_brk.approved.len(),
        1,
        "held bracket child legs must not cause WASH_TRADE_OPPOSITE_ORDER_CONFLICT: {:?}",
        ev_brk.rejected
    );

    // 4. OCO buy-to-cover pair (2x 50 shares) covering short -50 must NOT drain buy funds.
    let short_acct = snap("10000", "5000", "5000", vec![eq_pos("AAPL", "-50", "100")]);
    let oco_buy_1 = open_ord(
        "ob1",
        "foreign-ob1",
        "AAPL",
        AssetType::Equity,
        OrderSide::Buy,
        "50",
        "50",
        Some("90"),
        "new",
        Some("oco"),
        None,
    );
    let oco_buy_2 = open_ord(
        "ob2",
        "foreign-ob2",
        "AAPL",
        AssetType::Equity,
        OrderSide::Buy,
        "50",
        "50",
        Some("110"),
        "held",
        Some("oco"),
        Some("ob1"),
    );
    let ev_oco_cov = evaluate_order_batch_with_context(
        &policy,
        &short_acct,
        &spots,
        vec![eq_order("b-msft-ok", "MSFT", OrderSide::Buy, "40", "100")],
        &RiskEvalContext {
            now_utc: rth_now(),
            open_orders: &[oco_buy_1, oco_buy_2],
            ..Default::default()
        },
    );
    assert_eq!(
        ev_oco_cov.approved.len(),
        1,
        "OCO buy-to-cover must net against short before reserving buy funds: {:?}",
        ev_oco_cov.rejected
    );

    // 5. Partially filled resting buy (qty=100, remaining=20, notional=$10,000 original):
    //    must reserve only remaining 20 * $100 = $2,000 (not full $10,000).
    let mut partial = open_ord(
        "part-1",
        "foreign-part",
        "AAPL",
        AssetType::Equity,
        OrderSide::Buy,
        "100",
        "20",
        Some("100"),
        "partially_filled",
        None,
        None,
    );
    partial.notional = Some(fd("10000"));
    assert_eq!(
        compute_current_invested_usd(&acct, std::slice::from_ref(&partial), &spots).unwrap(),
        fd("2000")
    );
    let acct_5k = snap("10000", "5000", "5000", vec![]);
    let ev_part = evaluate_order_batch_with_context(
        &policy,
        &acct_5k,
        &spots,
        vec![eq_order("b-3k", "MSFT", OrderSide::Buy, "30", "100")],
        &RiskEvalContext {
            now_utc: rth_now(),
            open_orders: std::slice::from_ref(&partial),
            ..Default::default()
        },
    );
    assert_eq!(ev_part.approved.len(), 1, "rejected: {:?}", ev_part.rejected);
}

#[test]
fn is_risk_reducing_subtracts_resting_closing_orders_and_enforces_reduce_only() {
    let spots = BTreeMap::from([("AAPL".into(), fd("100"))]);
    let policy = RiskPolicy {
        allow_short: true,
        require_bracket_on_entry: false,
        enforce_pdt_guard: false,
        max_single_position_pct: fd("1.0"),
        ..Default::default()
    };
    let acct = snap("10000", "10000", "10000", vec![eq_pos("AAPL", "10", "100")]);
    let foreign_sell = open_ord(
        "fs-1",
        "manual-sell",
        "AAPL",
        AssetType::Equity,
        OrderSide::Sell,
        "10",
        "10",
        Some("100"),
        "new",
        None,
        None,
    );

    // 1. reduce_only=true with resting foreign sell covering all 10 shares -> REDUCE_ONLY_VIOLATION.
    let mut ro_sell = eq_order("ro-1", "AAPL", OrderSide::Sell, "5", "100");
    ro_sell.reduce_only = true;
    let ev = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![ro_sell.clone()],
        &RiskEvalContext {
            now_utc: rth_now(),
            open_orders: std::slice::from_ref(&foreign_sell),
            ..Default::default()
        },
    );
    assert_eq!(ev.rejected[0].code, "REDUCE_ONLY_VIOLATION");

    // 2. Kill switch active + resting foreign sell covering all 10 shares -> NOT risk-reducing -> blocked.
    let ev_ks = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![eq_order("s-ks", "AAPL", OrderSide::Sell, "5", "100")],
        &RiskEvalContext {
            now_utc: rth_now(),
            open_orders: std::slice::from_ref(&foreign_sell),
            kill_switch_active: true,
            kill_switch_allow_risk_reducing: true,
            ..Default::default()
        },
    );
    assert_eq!(ev_ks.rejected[0].code, "KILL_SWITCH_ACTIVE");

    // 3. Same-symbol agent-owned resting sell is deferred when agent_order_prefix matches -> allowed!
    let agent_sell = open_ord(
        "as-1",
        "qv-ag1-sell",
        "AAPL",
        AssetType::Equity,
        OrderSide::Sell,
        "10",
        "10",
        Some("100"),
        "new",
        None,
        None,
    );
    let ev_ag = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![ro_sell.clone()],
        &RiskEvalContext {
            now_utc: rth_now(),
            open_orders: std::slice::from_ref(&agent_sell),
            agent_order_prefix: Some("qv-ag1-"),
            ..Default::default()
        },
    );
    assert_eq!(ev_ag.approved.len(), 1, "rejected: {:?}", ev_ag.rejected);

    // 3b. Agent-managed protective exit (`exit_ag_*`) is recognized as agent-owned when
    //     agent_order_prefix is Some(non_empty) (allowing early close before reconciler cancels),
    //     but counted fail-closed when agent_order_prefix is None (post-reconcile/approvals);
    //     gateway-owned `exit_tp_*` is NEVER treated as agent-owned.
    let exit_ag_sell = open_ord(
        "ex-ag-1",
        "exit_ag_nvda_oco_1",
        "AAPL",
        AssetType::Equity,
        OrderSide::Sell,
        "10",
        "10",
        Some("100"),
        "new",
        Some("oco"),
        None,
    );
    let ev_exit_ag = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![ro_sell.clone()],
        &RiskEvalContext {
            now_utc: rth_now(),
            open_orders: std::slice::from_ref(&exit_ag_sell),
            agent_order_prefix: Some("qv-ag1-"),
            ..Default::default()
        },
    );
    assert_eq!(ev_exit_ag.approved.len(), 1, "rejected: {:?}", ev_exit_ag.rejected);

    let ev_exit_ag_none = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![ro_sell.clone()],
        &RiskEvalContext {
            now_utc: rth_now(),
            open_orders: std::slice::from_ref(&exit_ag_sell),
            agent_order_prefix: None,
            ..Default::default()
        },
    );
    assert_eq!(ev_exit_ag_none.rejected[0].code, "REDUCE_ONLY_VIOLATION");

    let exit_tp_sell = open_ord(
        "ex-tp-1",
        "exit_tp_gw_1",
        "AAPL",
        AssetType::Equity,
        OrderSide::Sell,
        "10",
        "10",
        Some("100"),
        "new",
        Some("oco"),
        None,
    );
    let ev_exit_tp = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![ro_sell.clone()],
        &RiskEvalContext {
            now_utc: rth_now(),
            open_orders: std::slice::from_ref(&exit_tp_sell),
            agent_order_prefix: Some("qv-ag1-"),
            ..Default::default()
        },
    );
    assert_eq!(ev_exit_tp.rejected[0].code, "REDUCE_ONLY_VIOLATION");

    // 4. Resting OCO pair of 6 shares each leaves 4 unreserved -> reduce_only 4 passes, 5 fails.
    let oco1 = open_ord(
        "o1",
        "manual-o1",
        "AAPL",
        AssetType::Equity,
        OrderSide::Sell,
        "6",
        "6",
        Some("120"),
        "new",
        Some("oco"),
        None,
    );
    let oco2 = open_ord(
        "o2",
        "manual-o2",
        "AAPL",
        AssetType::Equity,
        OrderSide::Sell,
        "6",
        "6",
        Some("90"),
        "held",
        Some("oco"),
        Some("o1"),
    );
    let mut ro_4 = eq_order("ro-4", "AAPL", OrderSide::Sell, "4", "100");
    ro_4.reduce_only = true;
    let ev_4 = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![ro_4],
        &RiskEvalContext {
            now_utc: rth_now(),
            open_orders: &[oco1.clone(), oco2.clone()],
            ..Default::default()
        },
    );
    assert_eq!(ev_4.approved.len(), 1, "rejected: {:?}", ev_4.rejected);
    let ev_5 = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![ro_sell],
        &RiskEvalContext {
            now_utc: rth_now(),
            open_orders: &[oco1, oco2],
            ..Default::default()
        },
    );
    assert_eq!(ev_5.rejected[0].code, "REDUCE_ONLY_VIOLATION");
}

#[test]
fn exits_sorted_first_and_exempt_from_max_orders_per_cycle() {
    let spots = BTreeMap::from([
        ("AAPL".into(), fd("100")),
        ("MSFT".into(), fd("100")),
        ("NVDA".into(), fd("100")),
        ("AMZN".into(), fd("100")),
    ]);
    let policy = RiskPolicy {
        max_orders_per_cycle: 1,
        max_single_position_pct: fd("0.50"),
        require_bracket_on_entry: false,
        enforce_pdt_guard: false,
        ..Default::default()
    };
    let acct = snap(
        "10000",
        "10000",
        "10000",
        vec![eq_pos("AAPL", "10", "100"), eq_pos("MSFT", "10", "100")],
    );

    // Put two opens BEFORE two exits with max_orders_per_cycle=1:
    // Both exits must execute first (stably), then first open NVDA, then AMZN rejected.
    let ev = evaluate_order_batch(
        &policy,
        &acct,
        &spots,
        vec![
            eq_order("open-nvda", "NVDA", OrderSide::Buy, "5", "100"),
            eq_order("open-amzn", "AMZN", OrderSide::Buy, "5", "100"),
            eq_order("exit-aapl", "AAPL", OrderSide::Sell, "10", "100"),
            eq_order("exit-msft", "MSFT", OrderSide::Sell, "10", "100"),
        ],
    );
    let ids: Vec<&str> = ev
        .approved
        .iter()
        .map(|o| o.client_order_id.as_str())
        .collect();
    assert_eq!(ids, vec!["exit-aapl", "exit-msft", "open-nvda"]);
    assert_eq!(ev.rejected.len(), 1);
    assert_eq!(ev.rejected[0].client_order_id(), "open-amzn");
    assert_eq!(ev.rejected[0].code, "MAX_ORDERS_PER_CYCLE");
}

trait RejectedCid {
    fn client_order_id(&self) -> &str;
}
impl RejectedCid for quant_agent::risk::RejectedOrder {
    fn client_order_id(&self) -> &str {
        &self.order.client_order_id
    }
}

#[test]
fn drawdown_fails_closed_on_overflow_and_negative_baseline() {
    let policy = RiskPolicy {
        max_daily_drawdown_pct: fd("0.05"),
        ..Default::default()
    };
    let mut neg_base = snap("10000", "10000", "10000", vec![]);
    neg_base.last_equity = fd("-100");
    assert!(compute_daily_drawdown_status(&neg_base, &policy).tripped);

    let mut zero_base_neg_eq = snap("-50", "0", "0", vec![]);
    zero_base_neg_eq.last_equity = FixedDecimal::ZERO;
    assert!(compute_daily_drawdown_status(&zero_base_neg_eq, &policy).tripped);

    let mut overflow_snap = snap("1", "0", "0", vec![]);
    overflow_snap.last_equity = FixedDecimal::MAX;
    overflow_snap.equity_nav = FixedDecimal::MIN;
    assert!(compute_daily_drawdown_status(&overflow_snap, &policy).tripped);
}

#[test]
fn share_class_brk_b_matches_brkb_occ_for_encumbrance_stacking_delta_and_allowlist() {
    let brkb_call = "BRKB260619C00450000";
    let spots = BTreeMap::from([("BRK.B".into(), fd("450")), (brkb_call.into(), fd("10"))]);
    let acct = snap(
        "100000",
        "100000",
        "100000",
        vec![
            eq_pos("BRK.B", "100", "450"),
            opt_pos(brkb_call, "CALL", "450", "2026-06-19", "-1", "10"),
        ],
    );
    let policy = RiskPolicy {
        allow_options: true,
        allow_short_options: true,
        max_single_position_pct: fd("0.50"),
        max_options_allocation_pct: fd("0.50"),
        require_bracket_on_entry: false,
        enforce_pdt_guard: false,
        ..Default::default()
    };

    // 1. Covered-call leg-lifting: cannot sell BRK.B while short BRKB260619C00450000 is open.
    let ev_lift = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![eq_order("sell-brk", "BRK.B", OrderSide::Sell, "10", "450")],
        &RiskEvalContext {
            now_utc: rth_now(),
            ..Default::default()
        },
    );
    assert_eq!(ev_lift.rejected[0].code, "COVERED_CALL_SHARES_ENCUMBERED");

    // 2. Managed allowlist containing "BRK.B" admits BRKB260619C00450000 (not SYMBOL_NOT_MANAGED).
    let allowlist = BTreeSet::from(["BRK.B".to_string()]);
    let ev_allow = evaluate_order_batch_with_context(
        &policy,
        &snap("100000", "100000", "100000", vec![]),
        &spots,
        vec![opt_order(
            "buy-brkb",
            brkb_call,
            "CALL",
            "450",
            "2026-06-19",
            OrderSide::Buy,
            "1",
            "10",
        )],
        &RiskEvalContext {
            now_utc: rth_now(),
            managed_symbols_allowlist: Some(&allowlist),
            ..Default::default()
        },
    );
    assert_eq!(ev_allow.approved.len(), 1, "rejected: {:?}", ev_allow.rejected);

    // 3. Combined underlying stacking: BRK.B $45k + BRKB call $10k = $55k > $50k.
    let ev_stack = evaluate_order_batch_with_context(
        &policy,
        &snap("100000", "100000", "100000", vec![eq_pos("BRK.B", "100", "450")]),
        &spots,
        vec![opt_order(
            "stack-brkb",
            brkb_call,
            "CALL",
            "450",
            "2026-06-19",
            OrderSide::Buy,
            "10",
            "10",
        )],
        &RiskEvalContext {
            now_utc: rth_now(),
            ..Default::default()
        },
    );
    assert_eq!(ev_stack.rejected[0].code, "MAX_SINGLE_POSITION_EXCEEDED");

    // 4. Signed net delta cap matches BRK.B equity with BRKB call.
    let mut delta_policy = policy.clone();
    delta_policy.max_single_position_pct = fd("1.0");
    delta_policy.max_single_underlying_delta_pct = Some(fd("0.50")); // $50k
    let contracts = BTreeMap::from([(
        brkb_call.to_string(),
        HydratedOptionContract {
            occ_symbol: brkb_call.into(),
            option_type: "CALL".into(),
            strike: 450.0,
            expiration: "2026-06-19".into(),
            dte: 18,
            delta: Some(0.50),
            ..Default::default()
        },
    )]);
    let ev_delta = evaluate_order_batch_with_context(
        &delta_policy,
        &snap("100000", "100000", "100000", vec![eq_pos("BRK.B", "100", "450")]),
        &spots,
        vec![opt_order(
            "delta-brkb",
            brkb_call,
            "CALL",
            "450",
            "2026-06-19",
            OrderSide::Buy,
            "1", // +$22.5k delta -> $67.5k > $50k
            "10",
        )],
        &RiskEvalContext {
            now_utc: rth_now(),
            option_contracts: &contracts,
            ..Default::default()
        },
    );
    assert_eq!(ev_delta.rejected[0].code, "MAX_SINGLE_UNDERLYING_DELTA_EXCEEDED");
}

#[test]
fn quote_gates_collar_stop_order_single_option_zero_and_exposure_notional() {
    let now = rth_now();
    let occ = "AAPL260619C00100000";
    let spots = BTreeMap::from([("BRK-B".into(), fd("450")), ("AAPL".into(), fd("100"))]);
    let acct = snap(
        "100000",
        "100000",
        "100000",
        vec![
            eq_pos("AAPL", "10", "100"),
            opt_pos(occ, "CALL", "100", "2026-06-19", "1", "0"),
        ],
    );
    let policy = RiskPolicy {
        allow_options: true,
        allow_short_options: true,
        allow_stop_market_orders: true,
        max_single_position_pct: fd("0.50"),
        max_options_allocation_pct: fd("0.50"),
        max_single_option_position_pct: Some(FixedDecimal::ZERO),
        max_limit_collar_pct: fd("0.05"),
        max_quote_age_seconds: 60,
        require_bracket_on_entry: false,
        enforce_pdt_guard: false,
        ..Default::default()
    };

    // 1. Crossed quote must NOT block strictly risk-reducing closing exit.
    let crossed = BTreeMap::from([(
        "AAPL".into(),
        LiveQuote {
            symbol: "AAPL".into(),
            bid_price: Some(fd("101")),
            ask_price: Some(fd("99")),
            last_price: Some(fd("100")),
            timestamp_utc: Some(now.to_rfc3339()),
        },
    )]);
    let ev_cross_exit = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![eq_order("exit-cross", "AAPL", OrderSide::Sell, "5", "100")],
        &RiskEvalContext {
            now_utc: now,
            live_quotes: &crossed,
            ..Default::default()
        },
    );
    assert_eq!(ev_cross_exit.approved.len(), 1, "rejected: {:?}", ev_cross_exit.rejected);

    // 2. is_zero_bid_option_exit requires bid_price == Some(0), NOT None when ask & spot missing.
    let none_quote = BTreeMap::from([(
        occ.into(),
        LiveQuote {
            symbol: occ.into(),
            bid_price: None,
            ask_price: None,
            last_price: None,
            timestamp_utc: Some(now.to_rfc3339()),
        },
    )]);
    let ev_none_bid = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![opt_order(
            "exit-none",
            occ,
            "CALL",
            "100",
            "2026-06-19",
            OrderSide::Sell,
            "1",
            "0.05",
        )],
        &RiskEvalContext {
            now_utc: now,
            live_quotes: &none_quote,
            ..Default::default()
        },
    );
    assert_eq!(ev_none_bid.rejected[0].code, "MISSING_SPOT_PRICE");

    // 3. Stale quote MUST NOT allow inside_nbbo_exit to bypass collar.
    let stale_wide = BTreeMap::from([(
        "AAPL".into(),
        LiveQuote {
            symbol: "AAPL".into(),
            bid_price: Some(fd("50")),
            ask_price: Some(fd("150")),
            last_price: Some(fd("100")),
            timestamp_utc: Some("2020-01-01T00:00:00Z".into()),
        },
    )]);
    let ev_stale_nbbo = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![eq_order("exit-stale", "AAPL", OrderSide::Sell, "5", "80")], // 20% from spot 100
        &RiskEvalContext {
            now_utc: now,
            live_quotes: &stale_wide,
            ..Default::default()
        },
    );
    assert_eq!(ev_stale_nbbo.rejected[0].code, "LIMIT_COLLAR_EXCEEDED");

    // 4. OrderType::Stop uses stop_price for collar check.
    let mut stop_ord = eq_order("stop-far", "AAPL", OrderSide::Buy, "1", "100");
    stop_ord.order_type = OrderType::Stop;
    stop_ord.limit_price = None;
    stop_ord.stop_price = Some(fd("120")); // 20% above spot 100
    let ev_stop = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![stop_ord],
        &RiskEvalContext {
            now_utc: now,
            ..Default::default()
        },
    );
    assert_eq!(ev_stop.rejected[0].code, "LIMIT_COLLAR_EXCEEDED");

    // 5. spot_opt tries to_dash_alias ("BRK-B" serves "BRK.B").
    let ev_dash = evaluate_order_batch_with_context(
        &policy,
        &acct,
        &spots,
        vec![eq_order("buy-brk-dot", "BRK.B", OrderSide::Buy, "1", "450")],
        &RiskEvalContext {
            now_utc: now,
            ..Default::default()
        },
    );
    assert_eq!(ev_dash.approved.len(), 1, "rejected: {:?}", ev_dash.rejected);

    // 6. max_single_option_position_pct = Some(0) enforces $0 cap.
    let spots_opt = BTreeMap::from([("AAPL".into(), fd("100")), (occ.into(), fd("1"))]);
    let ev_zero_opt = evaluate_order_batch_with_context(
        &policy,
        &snap("100000", "100000", "100000", vec![]),
        &spots_opt,
        vec![opt_order(
            "opt-zero-cap",
            occ,
            "CALL",
            "100",
            "2026-06-19",
            OrderSide::Buy,
            "1",
            "1",
        )],
        &RiskEvalContext {
            now_utc: now,
            ..Default::default()
        },
    );
    assert_eq!(ev_zero_opt.rejected[0].code, "MAX_SINGLE_OPTION_POSITION_EXCEEDED");

    // 7. options_trading_level == Some(0) allows strictly risk-reducing option close.
    let mut lvl0_acct = snap(
        "100000",
        "100000",
        "100000",
        vec![opt_pos(occ, "CALL", "100", "2026-06-19", "1", "1")],
    );
    lvl0_acct.options_trading_level = Some(0);
    let ev_lvl0 = evaluate_order_batch_with_context(
        &policy,
        &lvl0_acct,
        &spots_opt,
        vec![opt_order(
            "close-lvl0",
            occ,
            "CALL",
            "100",
            "2026-06-19",
            OrderSide::Sell,
            "1",
            "1",
        )],
        &RiskEvalContext {
            now_utc: now,
            ..Default::default()
        },
    );
    assert_eq!(ev_lvl0.approved.len(), 1, "rejected: {:?}", ev_lvl0.rejected);

    // 8. Short option directional TP/SL validation (must satisfy tp < entry < sl).
    let put_occ = "AAPL260619P00100000";
    let mut bad_short_tp = opt_order(
        "bad-stp",
        put_occ,
        "PUT",
        "100",
        "2026-06-19",
        OrderSide::Sell,
        "1",
        "3",
    );
    bad_short_tp.take_profit_price = Some(fd("4")); // >= entry 3
    let ev_bad_stp = evaluate_order_batch_with_context(
        &policy,
        &snap("100000", "100000", "100000", vec![]),
        &BTreeMap::from([(put_occ.into(), fd("3"))]),
        vec![bad_short_tp],
        &RiskEvalContext {
            now_utc: now,
            ..Default::default()
        },
    );
    assert_eq!(ev_bad_stp.rejected[0].code, "INVALID_BRACKET_GEOMETRY");

    // 9. compute_order_exposure_notional: overflow -> MAX, OCC strike fallback, SellToClose -> premium.
    let mut big_ord = eq_order("big", "AAPL", OrderSide::Buy, "1", "100");
    big_ord.quantity = FixedDecimal::MAX;
    assert_eq!(
        compute_order_exposure_notional(&big_ord, fd("100")),
        FixedDecimal::MAX
    );

    let mut short_no_strike = opt_order(
        "s-nostrike",
        put_occ,
        "PUT",
        "100",
        "2026-06-19",
        OrderSide::Sell,
        "1",
        "2",
    );
    short_no_strike.strike = None;
    assert_eq!(
        compute_order_exposure_notional(&short_no_strike, fd("2")),
        fd("10000")
    );
    short_no_strike.position_intent = Some(PositionIntentKind::SellToClose);
    assert_eq!(
        compute_order_exposure_notional(&short_no_strike, fd("2")),
        fd("200")
    );

    // 10. max_trade_risk_pct_nav: wrong-side stop_loss_price rejected; exact qty * d * mult.
    let risk_pol = RiskPolicy {
        max_trade_risk_pct_nav: Some(fd("0.01")), // $100 on $10k
        max_single_position_pct: fd("0.50"),
        require_bracket_on_entry: false,
        enforce_pdt_guard: false,
        ..Default::default()
    };
    let mut wrong_sl = eq_order("wsl", "AAPL", OrderSide::Buy, "10", "100");
    wrong_sl.stop_loss_price = Some(fd("105"));
    let ev_wsl = evaluate_order_batch(
        &risk_pol,
        &snap("10000", "10000", "10000", vec![]),
        &spots,
        vec![wrong_sl],
    );
    assert_eq!(ev_wsl.rejected[0].code, "INVALID_BRACKET_GEOMETRY");

    let mut exact_risk = eq_order("er", "THREE", OrderSide::Buy, "100", "3.00");
    exact_risk.stop_loss_price = Some(fd("2.00"));
    let ev_er = evaluate_order_batch(
        &RiskPolicy {
            max_trade_risk_pct_nav: Some(fd("0.009999999")),
            ..risk_pol
        },
        &snap("10000", "10000", "10000", vec![]),
        &BTreeMap::from([("THREE".into(), fd("3.00"))]),
        vec![exact_risk],
    );
    // Exact risk is 100 * 1 = $100 > $99.99999 (old double-rounded qty*px*(d/px) gave $99.99999).
    assert_eq!(ev_er.rejected[0].code, "MAX_TRADE_RISK_EXCEEDED");

    // 11. Worthless $0 long option does not fail compute_current_invested_usd when no positive spot.
    let worthless_snap = snap(
        "10000",
        "10000",
        "10000",
        vec![opt_pos(occ, "CALL", "100", "2026-06-19", "1", "0")],
    );
    assert_eq!(
        compute_current_invested_usd(&worthless_snap, &[], &spots).unwrap(),
        FixedDecimal::ZERO
    );
}

#[test]
fn regime_policy_fail_closed_and_same_cycle_short_cover_updates_net_long() {
    // 1. from_json defaults missing/non-bool `available` to false.
    let omitted = MarketCycleSnapshot::from_json(&json!({"phase": "BULL_EXPANSION"})).unwrap();
    assert!(!omitted.available);
    let non_bool =
        MarketCycleSnapshot::from_json(&json!({"available": "yes", "phase": "BULL_EXPANSION"}))
            .unwrap();
    assert!(!non_bool.available);

    // 2. check_inverse_flag_in_json ignores bare `leverage` (e.g. negative-equity corporate MCD).
    let mcd = json!({"price": 300.0, "leverage": -2.5});
    assert_eq!(is_inverse_etf_instrument(Some(&mcd), None, None, None), None);
    let inv = json!({"price": 20.0, "signed_leverage": -2.0});
    assert_eq!(
        is_inverse_etf_instrument(Some(&inv), None, None, None),
        Some(true)
    );

    // 3. clamp_against_with_env does not return unclamped fields when baseline is None & enabled=false.
    let loose = RegimePolicyOverrides {
        enabled: Some(false),
        bear_trend_max_net_long_fraction: Some(Some(fd("0.95"))),
        ..Default::default()
    };
    let clamped = RegimePolicyOverrides::clamp_against_with_env(Some(&loose), None, true).unwrap();
    assert_eq!(clamped.enabled, Some(false));
    assert_eq!(clamped.bear_trend_max_net_long_fraction, Some(Some(fd("0.25"))));

    // 4. evaluate_regime_guidance fails closed on missing snapshot, missing phase, missing/<=0 vix_ratio,
    //    and preserves bear_short_instrument_mode outside BearTrend.
    let rp = RegimePolicy {
        enabled: true,
        bear_short_instrument_mode: BearShortInstrumentMode::InverseEtfOnly,
        max_short_vix_ratio: Some(fd("1.05")),
        ..Default::default()
    };
    let g_none = evaluate_regime_guidance(&rp, None);
    assert!(g_none.active && !g_none.allow_new_shorts);
    assert_eq!(
        g_none.bear_short_instrument_mode,
        BearShortInstrumentMode::InverseEtfOnly
    );

    let g_no_phase = evaluate_regime_guidance(
        &rp,
        Some(&MarketCycleSnapshot {
            available: true,
            phase: None,
            ..Default::default()
        }),
    );
    assert!(g_no_phase.active && !g_no_phase.allow_new_shorts);

    for bad_vix in [None, Some(FixedDecimal::ZERO), Some(fd("-0.5"))] {
        let g = evaluate_regime_guidance(
            &rp,
            Some(&MarketCycleSnapshot {
                available: true,
                phase: Some(MarketCyclePhase::BullExpansion),
                vix_ratio: bad_vix,
                ..Default::default()
            }),
        );
        assert!(!g.allow_new_shorts, "vix_ratio={bad_vix:?} must block shorts");
        assert_eq!(
            g.bear_short_instrument_mode,
            BearShortInstrumentMode::InverseEtfOnly
        );
    }

    // 5. Same-cycle short cover raises net_long_usd so subsequent opening buy respects cap.
    let mut pol = RiskPolicy {
        max_single_position_pct: fd("0.80"),
        max_gross_leverage: fd("2.0"),
        require_bracket_on_entry: false,
        enforce_pdt_guard: false,
        regime_policy: RegimePolicy {
            enabled: true,
            correction_watch_max_net_long_fraction: Some(fd("0.60")), // $60k
            bear_short_instrument_mode: BearShortInstrumentMode::AnyPermitted,
            ..Default::default()
        },
        ..Default::default()
    };
    let acct = snap(
        "100000",
        "100000",
        "100000",
        vec![eq_pos("AAPL", "600", "100"), eq_pos("NVDA", "-200", "100")], // net_long = $40k
    );
    let spots = BTreeMap::from([
        ("AAPL".into(), fd("100")),
        ("NVDA".into(), fd("100")),
        ("MSFT".into(), fd("100")),
    ]);
    let quotes = BTreeMap::from([
        ("AAPL".into(), json!({"is_inverse_etf": false})),
        ("NVDA".into(), json!({"is_inverse_etf": false})),
        ("MSFT".into(), json!({"is_inverse_etf": false})),
    ]);
    let corr_snap = MarketCycleSnapshot {
        available: true,
        phase: Some(MarketCyclePhase::CorrectionWatch),
        vix_ratio: Some(fd("0.95")),
        ..Default::default()
    };
    let ev = evaluate_order_batch_with_context(
        &pol,
        &acct,
        &spots,
        vec![
            eq_order("cover-nvda", "NVDA", OrderSide::Buy, "200", "100"), // net_long 40k -> 60k
            eq_order("open-msft", "MSFT", OrderSide::Buy, "100", "100"),  // 60k + 10k = 70k > 60k
        ],
        &RiskEvalContext {
            now_utc: rth_now(),
            market_cycle: Some(&corr_snap),
            quotes: Some(&quotes),
            ..Default::default()
        },
    );
    assert_eq!(ev.approved.len(), 1);
    assert_eq!(ev.approved[0].client_order_id, "cover-nvda");
    assert_eq!(ev.rejected[0].code, "REGIME_NET_LONG_CAP_EXCEEDED");

    // 6. Missing inverse-ETF metadata fails closed when !allow_new_shorts and market_cycle is present.
    pol.regime_policy.block_new_shorts_in_capitulation_or_bottom = true;
    let cap_snap = MarketCycleSnapshot {
        available: true,
        phase: Some(MarketCyclePhase::CapitulationNearBottom),
        vix_ratio: Some(fd("1.00")),
        ..Default::default()
    };
    let ev_unk = evaluate_order_batch_with_context(
        &pol,
        &snap("100000", "100000", "100000", vec![]),
        &BTreeMap::from([("SQQQ".into(), fd("20"))]),
        vec![eq_order("buy-unk", "SQQQ", OrderSide::Buy, "10", "20")],
        &RiskEvalContext {
            now_utc: rth_now(),
            market_cycle: Some(&cap_snap),
            ..Default::default()
        },
    );
    assert_eq!(ev_unk.rejected[0].code, "REGIME_BEAR_SHORT_METADATA_MISSING");
}

#[test]
fn decimal_pct_points_leading_zero_guard_exponents_and_empty_object() {
    // 1. pct_points scales before dividing (no double rounding / 2-digit precision loss).
    assert_eq!(
        FixedDecimal::pct_points(fd("1"), fd("3")).unwrap(),
        fd("33.333333333")
    );
    assert_eq!(
        FixedDecimal::pct_points(fd("2"), fd("3")).unwrap(),
        fd("66.666666667")
    );
    assert_eq!(
        FixedDecimal::pct_points(fd("-1"), fd("6")).unwrap(),
        fd("-16.666666667")
    );
    assert_eq!(
        FixedDecimal::pct_points(FixedDecimal::MAX, FixedDecimal::MAX).unwrap(),
        fd("100")
    );

    // 2. Leading-zero length cap and bounded zero-padded parsing.
    let huge = format!("{}1", "0".repeat(2048));
    assert!(FixedDecimal::from_str_exact(&huge).is_err());
    let padded = format!("{}12.5", "0".repeat(400));
    assert_eq!(FixedDecimal::from_str_exact(&padded).unwrap(), fd("12.5"));

    // 3. Scientific notation: 0e31 -> 0; 1e-31 -> 0 in rounded mode, Err in exact mode.
    assert_eq!(
        FixedDecimal::from_str_exact("0e31").unwrap(),
        FixedDecimal::ZERO
    );
    assert_eq!(
        FixedDecimal::from_str_rounded("0e31").unwrap(),
        FixedDecimal::ZERO
    );
    assert_eq!(
        FixedDecimal::from_str_rounded("1e-31").unwrap(),
        FixedDecimal::ZERO
    );
    assert!(FixedDecimal::from_str_exact("1e-31").is_err());
    assert!(FixedDecimal::from_str_rounded("1e999").is_err());

    // 4. DecimalValue rejects empty {} and unknown keys.
    assert!(serde_json::from_str::<DecimalValue>("{}").is_err());
    assert!(serde_json::from_str::<DecimalValue>(r#"{"bogus":true}"#).is_err());
}

#[test]
fn wash_sale_short_lots_dedup_date_only_persisted_meta_and_preceding_30d() {
    // 1. Short open + short cover MUST NOT leak into long_lots and fabricate phantom losses.
    let short_fills = vec![
        fill("s1", "TSLA", AssetType::Equity, OrderSide::Sell, "10", "200", "2026-06-01T14:00:00Z"),
        fill("b1", "TSLA", AssetType::Equity, OrderSide::Buy, "10", "180", "2026-06-02T14:00:00Z"), // +$200 profit
        fill("s2", "TSLA", AssetType::Equity, OrderSide::Sell, "10", "170", "2026-06-03T14:00:00Z"), // new short, NOT -$100 loss!
    ];
    assert!(extract_realized_loss_records_from_fills(&short_fills).is_empty());

    // 2. Deduplicate fills by client_fill_id.
    let dup_fills = vec![
        fill("d1", "NVDA", AssetType::Equity, OrderSide::Buy, "10", "100", "2026-06-01T14:00:00Z"),
        fill("d2", "NVDA", AssetType::Equity, OrderSide::Sell, "10", "90", "2026-06-02T14:00:00Z"),
        fill("d2", "NVDA", AssetType::Equity, OrderSide::Sell, "10", "90", "2026-06-02T14:00:00Z"),
    ];
    let losses = extract_realized_loss_records_from_fills(&dup_fills);
    assert_eq!(losses.len(), 1);
    assert_eq!(losses[0].realized_pnl, fd("-100"));

    // 3. Date-only YYYY-MM-DD loss on same ET day BEFORE 16:00 UTC is preserved (not dropped as future).
    let morning_utc = Utc.with_ymd_and_hms(2026, 6, 1, 14, 0, 0).unwrap();
    let date_only_rec = WashSaleLossRecord {
        symbol: "NVDA".into(),
        underlying: "NVDA".into(),
        is_call_option: false,
        is_put_option: false,
        fill_id: "f-date-only".into(),
        loss_executed_at_utc: "2026-06-01".into(),
        realized_pnl: fd("-50"),
    };
    let cds = reconstruct_wash_sale_cooldowns(&[], &[date_only_rec], morning_utc);
    assert_eq!(cds.len(), 1);
    assert_eq!(cds[0].loss_date_et, "2026-06-01");

    // 4. Persisted underlying / is_call_option / is_put_option are honored for non-OCC symbols.
    let persisted_call = WashSaleLossRecord {
        symbol: "CUSTOM-OPT-XYZ".into(),
        underlying: "BRKB".into(),
        is_call_option: true,
        is_put_option: false,
        fill_id: "f-custom".into(),
        loss_executed_at_utc: "2026-06-01T15:00:00Z".into(),
        realized_pnl: fd("-75"),
    };
    let cds_meta = reconstruct_wash_sale_cooldowns(
        &[],
        &[persisted_call],
        Utc.with_ymd_and_hms(2026, 6, 2, 15, 0, 0).unwrap(),
    );
    assert_eq!(cds_meta.len(), 1);
    assert!(cds_meta[0].is_call_option);
    assert!(!cds_meta[0].is_put_option);
    assert_eq!(cds_meta[0].underlying, "BRK.B");
    assert!(wash_sale_matches_order("BRK.B", AssetType::Equity, &cds_meta[0]));

    // 5. Preceding 30-day replacement-lot check (IRC §1091(a)).
    let d_loss = NaiveDate::from_ymd_opt(2026, 6, 15).unwrap();
    // Single lot bought and closed -> no remaining replacement lot.
    let single = vec![
        fill("b1", "NVDA", AssetType::Equity, OrderSide::Buy, "10", "120", "2026-06-01T14:00:00Z"),
        fill("s1", "NVDA", AssetType::Equity, OrderSide::Sell, "10", "100", "2026-06-15T14:00:00Z"),
    ];
    assert!(!has_preceding_30d_replacement_lot(
        &single,
        "NVDA",
        AssetType::Equity,
        d_loss
    ));
    // Old lot + second replacement lot 5 days before loss sale -> detected.
    let with_repl = vec![
        fill("b0", "NVDA", AssetType::Equity, OrderSide::Buy, "10", "120", "2026-04-01T14:00:00Z"),
        fill("b1", "NVDA", AssetType::Equity, OrderSide::Buy, "10", "110", "2026-06-10T14:00:00Z"),
        fill("s1", "NVDA", AssetType::Equity, OrderSide::Sell, "10", "100", "2026-06-15T14:00:00Z"),
    ];
    let repls = find_preceding_30d_replacement_lots(
        &with_repl,
        "NVDA",
        AssetType::Equity,
        d_loss,
        FixedDecimal::ZERO,
    );
    assert_eq!(repls.len(), 1);
    assert_eq!(repls[0].acquired_date_et, NaiveDate::from_ymd_opt(2026, 6, 10).unwrap());
}

#[test]
fn same_session_cooldown_handles_huge_duration_and_explicit_prewindow_close_marker() {
    let now = rth_now();
    let f = fill(
        "exit_tp_prewindow",
        "MSFT",
        AssetType::Equity,
        OrderSide::Sell,
        "10",
        "400",
        "2026-06-01T14:30:00Z",
    );
    // Must not panic on u64::MAX cooldown_mins and must detect exit_ prefix when realized_pnl == 0.
    let cds = reconstruct_same_session_closed_symbols(&[f], now, u64::MAX);
    assert_eq!(cds.len(), 1);
    assert_eq!(cds[0].underlying, "MSFT");

    // Verify clock helper keeps compiling cleanly for any future RTH checks.
    assert!(rth_clock().is_open);
    let _ = AssetSpec::default();
}

fn pb_dec(units: i64, nanos: i32) -> Option<pb::DecimalValue> {
    Some(pb::DecimalValue { units, nanos })
}

async fn spawn_loopback_http<F>(handler: F) -> String
where
    F: Fn(&str, &str, Vec<u8>) -> (u16, &'static str, Vec<u8>) + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let _ = http1::Builder::new()
                    .serve_connection(
                        io,
                        service_fn(move |req: Request<Incoming>| {
                            let h = Arc::clone(&h);
                            async move {
                                let method = req.method().as_str().to_string();
                                let pq = req
                                    .uri()
                                    .path_and_query()
                                    .map(|p| p.as_str().to_string())
                                    .unwrap_or_else(|| "/".to_string());
                                let body = req
                                    .into_body()
                                    .collect()
                                    .await
                                    .map(|c| c.to_bytes().to_vec())
                                    .unwrap_or_default();
                                let (code, ct, out) = h(&method, &pq, body);
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::from_u16(code).unwrap())
                                        .header(header::CONTENT_TYPE, ct)
                                        .body(Full::new(Bytes::from(out)))
                                        .unwrap(),
                                )
                            }
                        }),
                    )
                    .await;
            });
        }
    });
    format!("http://{addr}")
}

struct BatchProposalAdapter {
    orders: Vec<OrderIntent>,
    cited_metrics: BTreeMap<String, f64>,
}

#[async_trait]
impl DecisionAdapter for BatchProposalAdapter {
    async fn decide(&self, ctx: &CycleContext) -> Result<AdapterDecision, AdapterError> {
        let reviewed = self
            .orders
            .iter()
            .map(|o| AutoTradeReviewedInvestmentProto {
                symbol: o.symbol.clone(),
                asset_type: "equity".into(),
                spot_price: o.limit_price.map(|p| p.to_f64()),
                conviction: 85,
                ..Default::default()
            })
            .collect();
        Ok(AdapterDecision {
            orders: self.orders.clone(),
            order_adjustments: Vec::new(),
            run_analysis: AutoTradeRunAnalysisProto {
                reviewed_investments: reviewed,
                ..Default::default()
            },
            cited_metrics: self.cited_metrics.clone(),
            ground_truth_snapshot_id: ctx.primary_ground_truth_snapshot_id(),
            tool_calls_count: 0,
            tool_names: Vec::new(),
            web_searches_count: 0,
            task_id: None,
            trajectory: Vec::new(),
        })
    }

    fn name(&self) -> &'static str {
        "batch_proposal_e2e"
    }
}

#[tokio::test]
async fn full_flow_cycle_enforces_fail_closed_regime_exits_first_held_children_and_share_class_encumbrance()
{
    let now = rth_now();
    let now_rfc = now.to_rfc3339();
    let exp_rfc = (now + chrono::Duration::minutes(30)).to_rfc3339();
    let agent_id = "ag-audit-risk-e2e";
    let prefix = agent_order_id_prefix(agent_id);

    // 1. Real loopback QuantVibe Platform HTTP server:
    //    - `/api/v1/market-cycle` omits `available` (must fail closed to available=false -> block new shorts)
    //    - `/api/v1/platform/quotes` uses dash alias `BRK-B` and explicit `is_inverse_etf: false`
    //    - `/api/v1/platform/ground-truth/*` provides grounded spots for Dexter
    let platform_now = now_rfc.clone();
    let platform_exp = exp_rfc.clone();
    let platform_url = spawn_loopback_http(move |_method, raw_path, _body| {
        let path = raw_path.split('?').next().unwrap_or(raw_path);
        match path {
            "/api/v1/market-cycle" => (
                200,
                "application/json",
                json!({
                    "as_of_date": "2026-06-01",
                    "conclusion": {
                        "phase": "BULL_EXPANSION",
                        "vix_ratio": 0.95
                    }
                })
                .to_string()
                .into_bytes(),
            ),
            "/api/v1/platform/quotes" => (
                200,
                "application/json",
                json!({
                    "quotes": {
                        "AAPL": { "price": 100.0, "bid": 99.95, "ask": 100.05, "as_of_utc": platform_now, "is_inverse_etf": false },
                        "MSFT": { "price": 100.0, "bid": 99.95, "ask": 100.05, "as_of_utc": platform_now, "is_inverse_etf": false },
                        "AMZN": { "price": 100.0, "bid": 99.95, "ask": 100.05, "as_of_utc": platform_now, "is_inverse_etf": false },
                        "NVDA": { "price": 100.0, "bid": 99.95, "ask": 100.05, "as_of_utc": platform_now, "is_inverse_etf": false },
                        "BRK-B": { "price": 450.0, "bid": 449.90, "ask": 450.10, "as_of_utc": platform_now, "is_inverse_etf": false }
                    }
                })
                .to_string()
                .into_bytes(),
            ),
            p if p.starts_with("/api/v1/platform/ground-truth/") => {
                let sym = p.rsplit('/').next().unwrap_or("");
                let spot = if sym == "BRK.B" || sym == "BRK-B" {
                    450.0
                } else {
                    100.0
                };
                (
                    200,
                    "application/json",
                    json!({
                        "snapshot_id": format!("gt-{sym}"),
                        "symbol": sym,
                        "as_of_utc": platform_now,
                        "spot_price": spot,
                        "numeric_ground_truth": { "spot_price": spot, "is_inverse_etf": 0.0 },
                        "expires_at_utc": platform_exp
                    })
                    .to_string()
                    .into_bytes(),
                )
            }
            _ => (404, "application/json", b"{\"error\":\"not_found\"}".to_vec()),
        }
    })
    .await;

    // 2. Real loopback Trade Gateway Protobuf HTTP server:
    //    - Positions: AAPL (+10), BRK.B (+100), BRKB260619C00450000 (-1 short covered call)
    //    - Open orders: unfilled agent-owned bracket parent BUY on MSFT + contingent `held` TP SELL @ 100
    let captured_orders: Arc<Mutex<Vec<pb::SubmitOrderRequest>>> =
        Arc::new(Mutex::new(Vec::new()));
    let captured_srv = Arc::clone(&captured_orders);
    let gw_now = now_rfc.clone();
    let gw_prefix = prefix.clone();
    let gw_open_orders: Arc<Mutex<Vec<pb::Order>>> = Arc::new(Mutex::new(vec![
        pb::Order {
            id: "gw-brk-msft".into(),
            client_order_id: format!("{gw_prefix}prev-msft-entry"),
            plugin_id: "alpaca".into(),
            symbol: "MSFT".into(),
            broker_symbol: "MSFT".into(),
            asset_class: pb::AssetClass::UsEquity as i32,
            side: pb::OrderSide::Buy as i32,
            order_type: pb::OrderType::Limit as i32,
            order_class: pb::OrderClass::Bracket as i32,
            time_in_force: pb::TimeInForce::Gtc as i32,
            qty: pb_dec(5, 0),
            filled_qty: pb_dec(0, 0),
            limit_price: pb_dec(98, 0),
            status: pb::OrderStatus::New as i32,
            raw_status: "new".into(),
            submitted_at_utc: gw_now.clone(),
            ..Default::default()
        },
        pb::Order {
            id: "gw-brk-msft-tp".into(),
            client_order_id: format!("{gw_prefix}child-tp"),
            plugin_id: "alpaca".into(),
            symbol: "MSFT".into(),
            broker_symbol: "MSFT".into(),
            asset_class: pb::AssetClass::UsEquity as i32,
            side: pb::OrderSide::Sell as i32,
            order_type: pb::OrderType::Limit as i32,
            order_class: pb::OrderClass::Bracket as i32,
            time_in_force: pb::TimeInForce::Gtc as i32,
            qty: pb_dec(5, 0),
            filled_qty: pb_dec(0, 0),
            limit_price: pb_dec(100, 0),
            status: pb::OrderStatus::Submitted as i32,
            raw_status: "held".into(),
            parent_order_id: "gw-brk-msft".into(),
            submitted_at_utc: gw_now.clone(),
            ..Default::default()
        },
    ]));
    let gw_open_srv = Arc::clone(&gw_open_orders);
    let gw_canceled: Arc<Mutex<BTreeMap<String, pb::Order>>> =
        Arc::new(Mutex::new(BTreeMap::new()));
    let gw_canceled_srv = Arc::clone(&gw_canceled);
    let gw_url = spawn_loopback_http(move |method, raw_path, body| {
        let path = raw_path.split('?').next().unwrap_or(raw_path);
        match (method, path) {
            ("GET", "/v1/account") => {
                let msg = pb::Account {
                    plugin_id: "alpaca".into(),
                    environment: pb::ExecutionEnvironment::Paper as i32,
                    account_id: "PA-AUDIT-E2E".into(),
                    account_label: "Audit E2E Paper".into(),
                    status: "ACTIVE".into(),
                    currency: "USD".into(),
                    cash: pb_dec(100_000, 0),
                    buying_power: pb_dec(100_000, 0),
                    equity: pb_dec(100_000, 0),
                    non_marginable_buying_power: pb_dec(100_000, 0),
                    last_equity: pb_dec(100_000, 0),
                    options_trading_level: 3,
                    shorting_enabled: true,
                    ..Default::default()
                };
                (200, "application/x-protobuf", msg.encode_to_vec())
            }
            ("GET", "/v1/positions") => {
                let resp = pb::ListPositionsResponse {
                    positions: vec![
                        pb::Position {
                            symbol: "AAPL".into(),
                            broker_symbol: "AAPL".into(),
                            asset_class: pb::AssetClass::UsEquity as i32,
                            qty: pb_dec(10, 0),
                            avg_entry_price: pb_dec(100, 0),
                            current_price: pb_dec(100, 0),
                            market_value: pb_dec(1_000, 0),
                            unrealized_pl: pb_dec(0, 0),
                            ..Default::default()
                        },
                        pb::Position {
                            symbol: "BRK.B".into(),
                            broker_symbol: "BRK.B".into(),
                            asset_class: pb::AssetClass::UsEquity as i32,
                            qty: pb_dec(100, 0),
                            avg_entry_price: pb_dec(450, 0),
                            current_price: pb_dec(450, 0),
                            market_value: pb_dec(45_000, 0),
                            unrealized_pl: pb_dec(0, 0),
                            ..Default::default()
                        },
                        pb::Position {
                            symbol: "BRKB260619C00450000".into(),
                            broker_symbol: "BRKB260619C00450000".into(),
                            asset_class: pb::AssetClass::UsOption as i32,
                            qty: pb_dec(-1, 0),
                            avg_entry_price: pb_dec(10, 0),
                            current_price: pb_dec(10, 0),
                            market_value: pb_dec(-1_000, 0),
                            unrealized_pl: pb_dec(0, 0),
                            ..Default::default()
                        },
                    ],
                };
                (200, "application/x-protobuf", resp.encode_to_vec())
            }
            ("GET", "/v1/orders") => {
                let orders = gw_open_srv.lock().unwrap().clone();
                let resp = pb::ListOrdersResponse { orders };
                (200, "application/x-protobuf", resp.encode_to_vec())
            }
            ("GET", p) if p.starts_with("/v1/orders/") => {
                let id = p.trim_start_matches("/v1/orders/");
                if let Some(ord) = gw_open_srv.lock().unwrap().iter().find(|o| o.id == id) {
                    (200, "application/x-protobuf", ord.encode_to_vec())
                } else if let Some(ord) = gw_canceled_srv.lock().unwrap().get(id) {
                    (200, "application/x-protobuf", ord.encode_to_vec())
                } else {
                    (404, "application/x-protobuf", Vec::new())
                }
            }
            ("DELETE", p) if p.starts_with("/v1/orders/") => {
                let id = p.trim_start_matches("/v1/orders/");
                let mut open_guard = gw_open_srv.lock().unwrap();
                let mut canceled_guard = gw_canceled_srv.lock().unwrap();
                open_guard.retain(|o| {
                    if o.id == id || o.parent_order_id == id {
                        let mut c = o.clone();
                        c.status = pb::OrderStatus::Canceled as i32;
                        c.raw_status = "canceled".into();
                        canceled_guard.insert(c.id.clone(), c);
                        false
                    } else {
                        true
                    }
                });
                (200, "application/x-protobuf", Vec::new())
            }
            ("GET", "/v1/fills") => (
                200,
                "application/x-protobuf",
                pb::ListFillsResponse { fills: vec![] }.encode_to_vec(),
            ),
            ("GET", "/v1/clock") => {
                let clock = pb::MarketClockProto {
                    timestamp_utc: gw_now.clone(),
                    is_open: true,
                    next_open_utc: "2026-06-02T13:30:00Z".into(),
                    next_close_utc: "2026-06-01T20:00:00Z".into(),
                    session_phase: "regular".into(),
                    can_trade_equities: true,
                    can_trade_options: true,
                    is_extended_hours: false,
                    schedule_mode: "23_5".into(),
                };
                (200, "application/x-protobuf", clock.encode_to_vec())
            }
            ("GET", "/v1/preferences") => {
                let prefs = pb::UserTradingPreferences {
                    allow_equities: true,
                    allow_options: true,
                    allow_short_equity: true,
                    allow_extended_hours: true,
                    allow_fractional_shares: true,
                    allow_naked_short_calls: false,
                    max_order_notional: pb_dec(50_000, 0),
                    max_single_position_pct: pb_dec(0, 500_000_000),
                    max_daily_loss: pb_dec(10_000, 0),
                    max_drawdown_pct: pb_dec(0, 150_000_000),
                    max_orders_per_day: 100,
                    require_approval: false,
                    require_bracket_on_entry: Some(true),
                    ..Default::default()
                };
                (200, "application/x-protobuf", prefs.encode_to_vec())
            }
            ("GET", p) if p.starts_with("/v1/assets/") => {
                let sym = p.trim_start_matches("/v1/assets/").to_ascii_uppercase();
                let asset = pb::Asset {
                    symbol: sym.clone(),
                    broker_symbol: sym,
                    asset_class: pb::AssetClass::UsEquity as i32,
                    asset_class_other: String::new(),
                    name: "Test Equity".into(),
                    exchange: "NASDAQ".into(),
                    status: "active".into(),
                    tradable: true,
                    marginable: true,
                    shortable: true,
                    easy_to_borrow: true,
                    fractionable: true,
                    overnight_tradable: true,
                };
                (200, "application/x-protobuf", asset.encode_to_vec())
            }
            ("GET", "/v1/quotes/latest") => {
                let mk_q = |sym: &str, bid_u: i64, bid_n: i32, ask_u: i64, ask_n: i32, last_u: i64| {
                    pb::QuoteProto {
                        symbol: sym.into(),
                        bid_price: pb_dec(bid_u, bid_n),
                        ask_price: pb_dec(ask_u, ask_n),
                        last_price: pb_dec(last_u, 0),
                        timestamp_utc: gw_now.clone(),
                    }
                };
                let resp = pb::QuotesResponse {
                    quotes: vec![
                        mk_q("AAPL", 99, 950_000_000, 100, 50_000_000, 100),
                        mk_q("MSFT", 99, 950_000_000, 100, 50_000_000, 100),
                        mk_q("AMZN", 99, 950_000_000, 100, 50_000_000, 100),
                        mk_q("NVDA", 99, 950_000_000, 100, 50_000_000, 100),
                        mk_q("BRK-B", 449, 900_000_000, 450, 100_000_000, 450),
                    ],
                };
                (200, "application/x-protobuf", resp.encode_to_vec())
            }
            ("POST", "/v1/orders") => {
                let req = pb::SubmitOrderRequest::decode(body.as_slice()).unwrap();
                captured_srv.lock().unwrap().push(req.clone());
                let resp = pb::Order {
                    id: format!("gw-ord-{}", req.symbol),
                    client_order_id: req.client_order_id,
                    plugin_id: "alpaca".into(),
                    symbol: req.symbol.clone(),
                    broker_symbol: req.symbol,
                    asset_class: req.asset_class,
                    side: req.side,
                    order_type: req.order_type,
                    order_class: req.order_class,
                    time_in_force: req.time_in_force,
                    qty: req.qty,
                    filled_qty: req.qty,
                    filled_avg_price: req.limit_price,
                    limit_price: req.limit_price,
                    extended_hours: req.extended_hours,
                    status: pb::OrderStatus::Filled as i32,
                    raw_status: "filled".into(),
                    submitted_at_utc: gw_now.clone(),
                    filled_at_utc: gw_now.clone(),
                    ..Default::default()
                };
                (200, "application/x-protobuf", resp.encode_to_vec())
            }
            _ => (404, "application/x-protobuf", Vec::new()),
        }
    })
    .await;

    let dir = tempfile::tempdir().unwrap();
    let cfg = AgentConfig {
        agent_id: agent_id.into(),
        template_slug: "system-short-term-alpha".into(),
        api_base_url: platform_url.clone(),
        mcp_base_url: platform_url.clone(),
        upload_policy: UploadPolicy::LocalOnly,
        broker: Some(BrokerKind::TradeGateway),
        trade_gateway_url: Some(gw_url.clone()),
        execution_env: ExecutionEnv::Paper,
        symbols: vec![
            "AAPL".into(),
            "BRK.B".into(),
            "MSFT".into(),
            "AMZN".into(),
            "NVDA".into(),
        ],
        push_telemetry: false,
        commit_intents: false,
        approval_queue_path: Some(dir.path().join("approvals.json").to_string_lossy().into()),
        velocity_ledger_path: Some(dir.path().join("velocity.json").to_string_lossy().into()),
        risk_overrides: RiskOverrides {
            max_orders_per_cycle: Some(1),
            max_single_position_pct: Some(0.50),
            max_single_underlying_delta_pct: None,
            auto_place_exit_orders: Some(false),
            ..Default::default()
        },
        ..Default::default()
    };

    let client = QuantVibeClient::new_with_policy(
        &platform_url,
        Some("qv_e2e_audit_risk_token".into()),
        UploadPolicy::LocalOnly,
        &[],
    )
    .unwrap();
    let broker = TradeGatewayBroker::new(
        gw_url,
        Some("gw_e2e_audit_risk_token".into()),
        ExecutionEnv::Paper,
        true,
        false,
        false,
    )
    .unwrap();

    // Put opening orders BEFORE the closing exit in the batch to verify exits-first sorting
    // and exemption from max_orders_per_cycle=1, plus fail-closed regime short blocking,
    // held bracket child non-interference on MSFT, and BRK.B/BRKB covered-call encumbrance.
    let mut nvda_short = eq_order("p-nvda-short", "NVDA", OrderSide::Sell, "10", "100");
    nvda_short.order_class = Some(OrderClass::Bracket);
    nvda_short.time_in_force = Some("gtc".into());
    nvda_short.position_intent = Some(PositionIntentKind::SellToOpen);
    nvda_short.take_profit_price = Some(fd("90"));
    nvda_short.stop_loss_price = Some(fd("105"));

    let mut msft_buy = eq_order("p-msft-buy", "MSFT", OrderSide::Buy, "10", "100");
    msft_buy.order_class = Some(OrderClass::Bracket);
    msft_buy.time_in_force = Some("gtc".into());
    msft_buy.take_profit_price = Some(fd("110"));
    msft_buy.stop_loss_price = Some(fd("95"));

    let mut amzn_buy = eq_order("p-amzn-buy", "AMZN", OrderSide::Buy, "10", "100");
    amzn_buy.order_class = Some(OrderClass::Bracket);
    amzn_buy.time_in_force = Some("gtc".into());
    amzn_buy.take_profit_price = Some(fd("110"));
    amzn_buy.stop_loss_price = Some(fd("95"));

    let mut aapl_exit = eq_order("p-aapl-exit", "AAPL", OrderSide::Sell, "10", "100");
    aapl_exit.position_intent = Some(PositionIntentKind::SellToClose);

    let mut brk_lift = eq_order("p-brk-lift", "BRK.B", OrderSide::Sell, "10", "450");
    brk_lift.position_intent = Some(PositionIntentKind::SellToClose);

    let adapter = BatchProposalAdapter {
        orders: vec![nvda_short, msft_buy, amzn_buy, aapl_exit, brk_lift],
        cited_metrics: BTreeMap::from([
            ("AAPL.spot_price".into(), 100.0),
            ("MSFT.spot_price".into(), 100.0),
            ("AMZN.spot_price".into(), 100.0),
            ("NVDA.spot_price".into(), 100.0),
            ("BRK.B.spot_price".into(), 450.0),
        ]),
    };

    let summary = run_once_cycle(
        &cfg,
        &client,
        &broker,
        &adapter,
        CycleOptions {
            dry_run: false,
            no_telemetry: true,
            allow_live: false,
            now_override: Some(now),
        },
    )
    .await
    .expect("full-flow loopback E2E cycle must complete");

    assert!(
        summary.dexter_report.passed,
        "Dexter grounding failed: {:?}",
        summary.dexter_report.mismatches
    );

    let rej_by_sym: BTreeMap<String, String> = summary
        .orders_rejected
        .iter()
        .map(|r| (r.order.symbol.clone(), r.code.clone()))
        .collect();
    assert_eq!(
        rej_by_sym.get("NVDA").map(String::as_str),
        Some("REGIME_NEW_SHORTS_BLOCKED"),
        "omitted `available` in /api/v1/market-cycle must fail closed on opening shorts; rej={rej_by_sym:?}"
    );
    assert_eq!(
        rej_by_sym.get("AMZN").map(String::as_str),
        Some("MAX_ORDERS_PER_CYCLE"),
        "second opening order must hit max_orders_per_cycle=1; rej={rej_by_sym:?}"
    );
    assert_eq!(
        rej_by_sym.get("BRK.B").map(String::as_str),
        Some("COVERED_CALL_SHARES_ENCUMBERED"),
        "short BRKB call must encumber BRK.B equity end-to-end; rej={rej_by_sym:?}"
    );

    // Exactly 2 orders approved and transmitted over Protobuf HTTP: AAPL exit FIRST, then MSFT open!
    assert_eq!(
        summary.orders_approved, 2,
        "expected AAPL exit + MSFT open approved; rejected={:?}",
        summary.orders_rejected
    );
    let sent = captured_orders.lock().unwrap();
    let sent_syms: Vec<&str> = sent.iter().map(|r| r.symbol.as_str()).collect();
    assert_eq!(
        sent_syms,
        vec!["AAPL", "MSFT"],
        "risk-reducing AAPL exit must run before opening MSFT entry and held MSFT child must not block MSFT"
    );
}
