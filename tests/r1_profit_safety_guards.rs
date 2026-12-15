//! Zero-mock regression tests for Round 1+2 profit-safety, leverage, OCO dedup,
//! stale-quote, and options-level risk guards.

use chrono::{TimeZone, Utc};
use quant_agent::broker::{AssetSpec, LiveQuote, MarketClock, OpenOrder};
use quant_agent::config::{AgentConfig, RiskOverrides};
use quant_agent::decimal::FixedDecimal;
use quant_agent::permission::{MarketSession, ScheduleMode};
use quant_agent::risk::{
    compute_current_invested_usd, evaluate_order_batch_with_context, oco_group_id, AccountSnapshot,
    AssetType, OrderClass, OrderIntent, OrderSide, OrderType, PositionIntentKind, PositionSnapshot,
    RiskEvalContext, RiskPolicy,
};
use quant_agent::templates::{get_bundled_template, TemplateRiskProfile};
use std::collections::BTreeMap;

fn fd(s: &str) -> FixedDecimal {
    FixedDecimal::from_str_exact(s).unwrap()
}

fn sample_pos(symbol: &str, qty: &str, avg_cost: &str, mark: &str) -> PositionSnapshot {
    let q = fd(qty);
    let m = fd(mark);
    PositionSnapshot {
        symbol: symbol.into(),
        asset_type: AssetType::Equity,
        quantity: q,
        avg_cost: fd(avg_cost),
        mark_price: m,
        market_value: q.checked_mul(m).unwrap(),
        unrealized_pnl: FixedDecimal::ZERO,
        option_type: None,
        strike: None,
        expiration: None,
    }
}

fn active_account(
    cash: &str,
    bp: &str,
    equity: &str,
    positions: Vec<PositionSnapshot>,
) -> AccountSnapshot {
    AccountSnapshot {
        equity_nav: fd(equity),
        cash: fd(cash),
        buying_power: fd(bp),
        last_equity: fd(equity),
        as_of_utc: Utc::now().to_rfc3339(),
        positions,
        ..Default::default()
    }
}

fn active_spec(symbol: &str) -> AssetSpec {
    AssetSpec {
        symbol: symbol.into(),
        status: "active".into(),
        tradable: true,
        marginable: true,
        shortable: true,
        easy_to_borrow: true,
        fractionable: true,
        asset_class: "us_equity".into(),
        name: symbol.into(),
        overnight_tradable: true,
    }
}

fn rth_clock() -> (chrono::DateTime<Utc>, MarketClock) {
    let now = Utc.with_ymd_and_hms(2026, 6, 1, 15, 0, 0).unwrap();
    let clock = MarketClock::from_session(
        now.to_rfc3339(),
        MarketSession::Regular,
        ScheduleMode::Hours23_5,
        "2026-06-01T20:00:00Z".into(),
        "2026-06-01T13:30:00Z".into(),
    );
    (now, clock)
}

fn fresh_quote(symbol: &str, bid: &str, ask: &str, ts: chrono::DateTime<Utc>) -> LiveQuote {
    let b = fd(bid);
    let a = fd(ask);
    let mid = b.checked_add(a).unwrap().checked_div(fd("2")).unwrap();
    LiveQuote {
        symbol: symbol.into(),
        bid_price: Some(b),
        ask_price: Some(a),
        last_price: Some(mid),
        timestamp_utc: Some(ts.to_rfc3339()),
    }
}

fn bracket_buy(cid: &str, sym: &str, qty: &str, limit: &str, tp: &str, sl: &str) -> OrderIntent {
    OrderIntent {
        client_order_id: cid.into(),
        symbol: sym.into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        quantity: fd(qty),
        limit_price: Some(fd(limit)),
        stop_price: None,
        option_type: None,
        strike: None,
        expiration: None,
        position_intent: None,
        extended_hours: false,
        time_in_force: Some("gtc".into()),
        order_class: Some(OrderClass::Bracket),
        take_profit_price: Some(fd(tp)),
        stop_loss_price: Some(fd(sl)),
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "R1 test bracket".into(),
    }
}

#[test]
fn template_expectancy_rr_and_max_trade_risk_pct_nav_enforced() {
    let tpl = get_bundled_template("system-short-term-alpha").unwrap();
    assert!(!tpl.body_markdown.contains("100% realized win rate"));
    assert!(!tpl.summary.contains("100%"));
    assert!(!tpl.body_markdown.contains("100% Win-Rate"));
    assert_eq!(tpl.risk_profile.min_reward_risk_ratio, Some(1.50));
    assert_eq!(tpl.risk_profile.max_trade_risk_pct_nav, Some(0.015));

    let legacy_json = serde_json::to_value(TemplateRiskProfile::default()).unwrap();
    let decoded: TemplateRiskProfile = serde_json::from_value(legacy_json).unwrap();
    assert_eq!(decoded.min_reward_risk_ratio, None);
    assert_eq!(decoded.max_trade_risk_pct_nav, None);

    let mut policy = RiskPolicy::from_template_and_overrides_with_env(
        &tpl.risk_profile,
        &RiskOverrides::default(),
        false,
    )
    .unwrap();
    policy.enforce_pdt_guard = false;
    policy.block_entries_on_ground_truth_unavailable = Some(false);
    policy.regime_policy.enabled = false;

    let (now, clock) = rth_clock();
    let snap = active_account("100000", "100000", "100000", vec![]);
    let specs = BTreeMap::from([("NVDA".into(), active_spec("NVDA"))]);
    let spots = BTreeMap::from([("NVDA".into(), fd("100"))]);
    let quotes = BTreeMap::from([("NVDA".into(), fresh_quote("NVDA", "99.95", "100.05", now))]);
    let ctx = RiskEvalContext {
        now_utc: now,
        market_clock: Some(&clock),
        asset_specs: &specs,
        live_quotes: &quotes,
        ..Default::default()
    };

    let low_rr = bracket_buy("b-low-rr", "NVDA", "100", "100", "105", "95");
    assert_eq!(
        evaluate_order_batch_with_context(&policy, &snap, &spots, vec![low_rr], &ctx).rejected[0]
            .code,
        "BRACKET_RISK_REWARD_TOO_LOW"
    );

    let high_risk = bracket_buy("b-hi-risk", "NVDA", "200", "100", "120", "90");
    assert_eq!(
        evaluate_order_batch_with_context(&policy, &snap, &spots, vec![high_risk], &ctx).rejected
            [0]
        .code,
        "MAX_TRADE_RISK_EXCEEDED"
    );

    let ok_ord = bracket_buy("b-ok", "NVDA", "200", "100", "107.50", "95");
    let eval_ok = evaluate_order_batch_with_context(&policy, &snap, &spots, vec![ok_ord], &ctx);
    assert_eq!(
        eval_ok.approved.len(),
        1,
        "rejected: {:?}",
        eval_ok.rejected
    );
}

#[test]
fn oco_sibling_dedup_prevents_phantom_short_and_call_encumbrance() {
    let policy = RiskPolicy {
        allow_options: true,
        max_options_allocation_pct: fd("0.50"),
        max_single_position_pct: fd("0.50"),
        enforce_pdt_guard: false,
        require_bracket_on_entry: false,
        ..Default::default()
    };
    let (now, clock) = rth_clock();
    let occ = "AAPL260619C00200000";
    let mut opt_pos = sample_pos(occ, "10", "5", "5");
    opt_pos.asset_type = AssetType::Option;
    opt_pos.market_value = fd("5000");
    let snap = active_account(
        "50000",
        "50000",
        "100000",
        vec![sample_pos("AAPL", "100", "190", "200"), opt_pos],
    );

    let make_oco = |id: &str,
                    cid: &str,
                    sym: &str,
                    at: AssetType,
                    ot: OrderType,
                    qty: &str,
                    lim: Option<&str>,
                    stop: Option<&str>,
                    pid: &str| OpenOrder {
        broker_order_ref: id.into(),
        client_order_id: cid.into(),
        symbol: sym.into(),
        asset_type: at,
        side: OrderSide::Sell,
        order_type: ot,
        quantity: fd(qty),
        filled_quantity: FixedDecimal::ZERO,
        remaining_quantity: fd(qty),
        notional: None,
        limit_price: lim.map(fd),
        stop_price: stop.map(fd),
        status: "new".into(),
        order_class: Some("oco".into()),
        time_in_force: Some("gtc".into()),
        submitted_at_utc: Some(now.to_rfc3339()),
        parent_order_id: Some(pid.into()),
    };
    let oco_orders = vec![
        make_oco(
            "tp-eq",
            "exit_tp_eq",
            "AAPL",
            AssetType::Equity,
            OrderType::Limit,
            "100",
            Some("220"),
            None,
            "p-eq",
        ),
        make_oco(
            "sl-eq",
            "exit_sl_eq",
            "AAPL",
            AssetType::Equity,
            OrderType::Stop,
            "100",
            None,
            Some("180"),
            "p-eq",
        ),
        make_oco(
            "tp-opt",
            "exit_tp_opt",
            occ,
            AssetType::Option,
            OrderType::Limit,
            "10",
            Some("8"),
            None,
            "p-opt",
        ),
        make_oco(
            "sl-opt",
            "exit_sl_opt",
            occ,
            AssetType::Option,
            OrderType::Stop,
            "10",
            None,
            Some("3"),
            "p-opt",
        ),
    ];

    let specs = BTreeMap::from([("AAPL".into(), active_spec("AAPL"))]);
    let spots = BTreeMap::from([("AAPL".into(), fd("200")), (occ.into(), fd("5"))]);
    let quotes = BTreeMap::from([("AAPL".into(), fresh_quote("AAPL", "199.95", "200.05", now))]);
    let ctx = RiskEvalContext {
        now_utc: now,
        open_orders: &oco_orders,
        market_clock: Some(&clock),
        asset_specs: &specs,
        live_quotes: &quotes,
        ..Default::default()
    };

    let sell_eq = OrderIntent {
        client_order_id: "sell-aapl".into(),
        symbol: "AAPL".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Sell,
        order_type: OrderType::Limit,
        quantity: fd("100"),
        limit_price: Some(fd("200")),
        stop_price: None,
        option_type: None,
        strike: None,
        expiration: None,
        position_intent: Some(PositionIntentKind::SellToClose),
        extended_hours: false,
        time_in_force: Some("day".into()),
        order_class: Some(OrderClass::Simple),
        take_profit_price: None,
        stop_loss_price: None,
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "Close AAPL".into(),
    };
    let eval = evaluate_order_batch_with_context(&policy, &snap, &spots, vec![sell_eq], &ctx);
    assert_eq!(eval.approved.len(), 1, "rejected: {:?}", eval.rejected);
}

#[test]
fn buy_gross_leverage_stale_quote_future_skew_and_option_level_enforced() {
    let policy = RiskPolicy {
        allow_margin: true,
        max_gross_leverage: fd("1.25"),
        max_single_position_pct: fd("1.00"),
        allow_options: true,
        max_options_allocation_pct: fd("1.00"),
        enforce_pdt_guard: false,
        require_bracket_on_entry: false,
        ..Default::default()
    };
    let (now, clock) = rth_clock();
    let occ = "AAPL260619C00100000";
    let specs = BTreeMap::from([
        ("AAPL".into(), active_spec("AAPL")),
        ("TSLA".into(), active_spec("TSLA")),
    ]);
    let spots = BTreeMap::from([
        ("AAPL".into(), fd("100")),
        ("TSLA".into(), fd("100")),
        (occ.into(), fd("5")),
    ]);
    let quotes = BTreeMap::from([
        ("AAPL".into(), fresh_quote("AAPL", "99.95", "100.05", now)),
        ("TSLA".into(), fresh_quote("TSLA", "99.95", "100.05", now)),
        (occ.into(), fresh_quote(occ, "4.95", "5.05", now)),
    ]);

    let snap = active_account("10000", "25000", "10000", vec![]);
    let ctx = RiskEvalContext {
        now_utc: now,
        market_clock: Some(&clock),
        asset_specs: &specs,
        live_quotes: &quotes,
        ..Default::default()
    };

    let over_lev = OrderIntent {
        client_order_id: "buy-lev".into(),
        symbol: "AAPL".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        quantity: fd("150"),
        limit_price: Some(fd("100")),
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
        rationale: "lev".into(),
    };
    assert_eq!(
        evaluate_order_batch_with_context(&policy, &snap, &spots, vec![over_lev], &ctx).rejected[0]
            .code,
        "MAX_GROSS_LEVERAGE_EXCEEDED"
    );

    let short_snap = active_account(
        "12000",
        "25000",
        "10000",
        vec![sample_pos("TSLA", "-20", "100", "100")],
    );
    let flip_ord = bracket_buy("flip-lev", "TSLA", "150", "100", "120", "95");
    assert_eq!(
        evaluate_order_batch_with_context(&policy, &short_snap, &spots, vec![flip_ord], &ctx)
            .rejected[0]
            .code,
        "MAX_GROSS_LEVERAGE_EXCEEDED"
    );

    let small_buy = bracket_buy("q-check", "AAPL", "10", "100", "120", "95");
    for bad_ts in [
        Some((now + chrono::Duration::seconds(10)).to_rfc3339()),
        None,
        Some("not-a-timestamp".into()),
    ] {
        let mut bad_q = quotes.clone();
        bad_q.get_mut("AAPL").unwrap().timestamp_utc = bad_ts;
        let q_ctx = RiskEvalContext {
            live_quotes: &bad_q,
            ..ctx.clone()
        };
        assert_eq!(
            evaluate_order_batch_with_context(
                &policy,
                &snap,
                &spots,
                vec![small_buy.clone()],
                &q_ctx
            )
            .rejected[0]
                .code,
            "STALE_QUOTE"
        );
    }

    let empty_q = BTreeMap::new();
    let live_ctx = RiskEvalContext {
        is_live: true,
        live_quotes: &empty_q,
        ..ctx.clone()
    };
    assert_eq!(
        evaluate_order_batch_with_context(&policy, &snap, &spots, vec![small_buy], &live_ctx)
            .rejected[0]
            .code,
        "MISSING_LIVE_QUOTE"
    );

    let mut lvl1_snap = snap.clone();
    lvl1_snap.options_trading_level = Some(1);
    let buy_opt = OrderIntent {
        client_order_id: "buy-opt-l1".into(),
        symbol: occ.into(),
        asset_type: AssetType::Option,
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        quantity: fd("1"),
        limit_price: Some(fd("5")),
        stop_price: None,
        option_type: Some("CALL".into()),
        strike: Some(fd("100")),
        expiration: Some("2026-06-19".into()),
        position_intent: Some(PositionIntentKind::BuyToOpen),
        extended_hours: false,
        time_in_force: Some("day".into()),
        order_class: Some(OrderClass::Simple),
        take_profit_price: Some(fd("8")),
        stop_loss_price: None,
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "L1".into(),
    };
    assert_eq!(
        evaluate_order_batch_with_context(&policy, &lvl1_snap, &spots, vec![buy_opt.clone()], &ctx)
            .rejected[0]
            .code,
        "OPTIONS_LEVEL_INSUFFICIENT"
    );

    let mut short_opt_pos = sample_pos(occ, "-1", "5", "5");
    short_opt_pos.asset_type = AssetType::Option;
    lvl1_snap.positions.push(short_opt_pos);
    let close_opt = OrderIntent {
        position_intent: Some(PositionIntentKind::BuyToClose),
        take_profit_price: None,
        ..buy_opt
    };
    assert_eq!(
        evaluate_order_batch_with_context(&policy, &lvl1_snap, &spots, vec![close_opt], &ctx)
            .approved
            .len(),
        1
    );
}

#[test]
fn alpaca_oco_parent_none_and_oco_seen_max_prevent_phantom_invested_inflation() {
    let (now, clock) = rth_clock();
    let mut snap = AccountSnapshot {
        equity_nav: fd("10000"),
        cash: fd("9000"),
        buying_power: fd("9000"),
        non_marginable_buying_power: Some(fd("9000")),
        positions: vec![sample_pos("AAPL", "10", "100", "100")],
        ..Default::default()
    };
    snap.positions[0].market_value = fd("1000");

    let parent_tp = OpenOrder {
        broker_order_ref: "oco-P".into(),
        client_order_id: "exit_tp_P".into(),
        symbol: "AAPL".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Sell,
        order_type: OrderType::Limit,
        quantity: fd("10"),
        filled_quantity: FixedDecimal::ZERO,
        remaining_quantity: fd("10"),
        notional: None,
        limit_price: Some(fd("120")),
        stop_price: None,
        status: "new".into(),
        order_class: Some("oco".into()),
        time_in_force: Some("gtc".into()),
        submitted_at_utc: None,
        parent_order_id: None,
    };
    let held_child_sl = OpenOrder {
        broker_order_ref: "oco-C".into(),
        client_order_id: "exit_sl_C".into(),
        symbol: "AAPL".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Sell,
        order_type: OrderType::Stop,
        quantity: fd("10"),
        filled_quantity: FixedDecimal::ZERO,
        remaining_quantity: fd("10"),
        notional: None,
        limit_price: None,
        stop_price: Some(fd("90")),
        status: "held".into(),
        order_class: Some("oco".into()),
        time_in_force: Some("gtc".into()),
        submitted_at_utc: None,
        parent_order_id: Some("oco-P".into()),
    };
    let bracket_entry = OpenOrder {
        broker_order_ref: "brk-E".into(),
        client_order_id: "ent-brk".into(),
        symbol: "AAPL".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        quantity: fd("5"),
        filled_quantity: FixedDecimal::ZERO,
        remaining_quantity: fd("5"),
        notional: None,
        limit_price: Some(fd("100")),
        stop_price: None,
        status: "new".into(),
        order_class: Some("bracket".into()),
        time_in_force: Some("gtc".into()),
        submitted_at_utc: None,
        parent_order_id: None,
    };
    assert_eq!(oco_group_id(&parent_tp), Some("oco-P"));
    assert_eq!(oco_group_id(&held_child_sl), Some("oco-P"));
    assert_eq!(oco_group_id(&bracket_entry), None);

    let spots = BTreeMap::from([("AAPL".into(), fd("100")), ("NVDA".into(), fd("50"))]);
    let quotes = BTreeMap::from([
        ("AAPL".into(), fresh_quote("AAPL", "99.95", "100.05", now)),
        ("NVDA".into(), fresh_quote("NVDA", "49.95", "50.05", now)),
    ]);
    let specs = BTreeMap::from([
        ("AAPL".into(), active_spec("AAPL")),
        ("NVDA".into(), active_spec("NVDA")),
    ]);

    for pair in [
        vec![parent_tp.clone(), held_child_sl.clone()],
        vec![held_child_sl.clone(), parent_tp.clone()],
    ] {
        assert_eq!(
            compute_current_invested_usd(&snap, &pair, &spots).unwrap(),
            fd("1000"),
            "Alpaca OCO parent+held child must not inflate invested USD"
        );
    }

    // [Simple SELL 5, Oco TP SELL 10, Oco SL SELL 10] on Long 10:
    // total closing = 10, net opening short = 5 ($500), total invested = $1500 (never $2000!).
    let simple_sell_5 = OpenOrder {
        broker_order_ref: "simple-5".into(),
        client_order_id: "sell-5".into(),
        symbol: "AAPL".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Sell,
        order_type: OrderType::Limit,
        quantity: fd("5"),
        filled_quantity: FixedDecimal::ZERO,
        remaining_quantity: fd("5"),
        notional: None,
        limit_price: Some(fd("100")),
        stop_price: None,
        status: "new".into(),
        order_class: Some("simple".into()),
        time_in_force: Some("day".into()),
        submitted_at_utc: None,
        parent_order_id: None,
    };
    let tp_100 = OpenOrder {
        limit_price: Some(fd("100")),
        ..parent_tp.clone()
    };
    let sl_100 = OpenOrder {
        stop_price: Some(fd("100")),
        ..held_child_sl.clone()
    };

    let policy = RiskPolicy {
        require_bracket_on_entry: false,
        target_invested_cap_usd: Some(fd("1600")),
        max_single_position_pct: fd("0.25"),
        allow_short: true,
        ..Default::default()
    };

    let buy_nvda_50 = OrderIntent {
        client_order_id: "buy-nvda-1".into(),
        symbol: "NVDA".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        quantity: fd("1"),
        limit_price: Some(fd("50")),
        stop_price: None,
        option_type: None,
        strike: None,
        expiration: None,
        position_intent: Some(PositionIntentKind::BuyToOpen),
        extended_hours: false,
        time_in_force: Some("day".into()),
        order_class: Some(OrderClass::Simple),
        take_profit_price: Some(fd("60")),
        stop_loss_price: Some(fd("45")),
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "Buy NVDA inside cap".into(),
    };

    for orders in [
        vec![simple_sell_5.clone(), tp_100.clone(), sl_100.clone()],
        vec![tp_100.clone(), sl_100.clone(), simple_sell_5.clone()],
        vec![sl_100.clone(), simple_sell_5.clone(), tp_100.clone()],
    ] {
        assert_eq!(
            compute_current_invested_usd(&snap, &orders, &spots).unwrap(),
            fd("1500"),
            "Simple 5 + OCO 10 pair on Long 10 must yield $1500 regardless of order"
        );
        let ctx = RiskEvalContext {
            now_utc: now,
            open_orders: &orders,
            market_clock: Some(&clock),
            asset_specs: &specs,
            live_quotes: &quotes,
            ..Default::default()
        };
        let eval = evaluate_order_batch_with_context(
            &policy,
            &snap,
            &spots,
            vec![buy_nvda_50.clone()],
            &ctx,
        );
        assert_eq!(eval.approved.len(), 1, "rejected: {:?}", eval.rejected);
    }
}

#[test]
fn risk_overrides_and_policy_fail_closed_on_zero_negative_and_nan() {
    let tpl = TemplateRiskProfile::default();
    for bad in [0.0_f64, -0.1, f64::NAN, f64::INFINITY] {
        let cfg_rr = AgentConfig {
            risk_overrides: RiskOverrides {
                min_reward_risk_ratio: Some(bad),
                ..Default::default()
            },
            ..AgentConfig::default()
        };
        assert!(
            cfg_rr.validate().is_err(),
            "AgentConfig::validate must reject min_reward_risk_ratio={bad}"
        );
        let cfg_risk = AgentConfig {
            risk_overrides: RiskOverrides {
                max_trade_risk_pct_nav: Some(bad),
                ..Default::default()
            },
            ..AgentConfig::default()
        };
        assert!(
            cfg_risk.validate().is_err(),
            "AgentConfig::validate must reject max_trade_risk_pct_nav={bad}"
        );
        assert!(RiskPolicy::from_template_and_overrides_with_env(
            &tpl,
            &RiskOverrides {
                min_reward_risk_ratio: Some(bad),
                ..Default::default()
            },
            false,
        )
        .is_err());
        assert!(RiskPolicy::from_template_and_overrides_with_env(
            &tpl,
            &RiskOverrides {
                max_trade_risk_pct_nav: Some(bad),
                ..Default::default()
            },
            false,
        )
        .is_err());
    }

    let (now, clock) = rth_clock();
    let snap = active_account("100000", "100000", "100000", vec![]);
    let specs = BTreeMap::from([("NVDA".into(), active_spec("NVDA"))]);
    let spots = BTreeMap::from([("NVDA".into(), fd("100"))]);
    let quotes = BTreeMap::from([("NVDA".into(), fresh_quote("NVDA", "99.95", "100.05", now))]);
    let ctx = RiskEvalContext {
        now_utc: now,
        market_clock: Some(&clock),
        asset_specs: &specs,
        live_quotes: &quotes,
        ..Default::default()
    };
    let buy = OrderIntent {
        client_order_id: "b-1".into(),
        symbol: "NVDA".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        quantity: fd("10"),
        limit_price: Some(fd("100")),
        stop_price: None,
        option_type: None,
        strike: None,
        expiration: None,
        position_intent: Some(PositionIntentKind::BuyToOpen),
        extended_hours: false,
        time_in_force: Some("gtc".into()),
        order_class: Some(OrderClass::Bracket),
        take_profit_price: Some(fd("120")),
        stop_loss_price: Some(fd("95")),
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "test".into(),
    };

    let bad_risk_policy = RiskPolicy {
        max_trade_risk_pct_nav: Some(FixedDecimal::ZERO),
        ..Default::default()
    };
    let eval_bad_risk =
        evaluate_order_batch_with_context(&bad_risk_policy, &snap, &spots, vec![buy.clone()], &ctx);
    assert_eq!(eval_bad_risk.rejected.len(), 1);
    assert_eq!(eval_bad_risk.rejected[0].code, "MAX_TRADE_RISK_EXCEEDED");

    let bad_rr_policy = RiskPolicy {
        min_reward_risk_ratio: FixedDecimal::ZERO,
        ..Default::default()
    };
    let eval_bad_rr =
        evaluate_order_batch_with_context(&bad_rr_policy, &snap, &spots, vec![buy], &ctx);
    assert_eq!(eval_bad_rr.rejected.len(), 1);
    assert_eq!(eval_bad_rr.rejected[0].code, "BRACKET_RISK_REWARD_TOO_LOW");
}
