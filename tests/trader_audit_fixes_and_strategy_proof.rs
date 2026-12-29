use chrono::{Duration, Utc};
use quant_agent::decimal::FixedDecimal;
use quant_agent::permission::MarketCyclePhase;
use quant_agent::regime_policy::MarketCycleSnapshot;
use quant_agent::risk::{
    evaluate_order_batch_with_context, AccountSnapshot, AssetType, OrderIntent, OrderSide,
    OrderType, PositionIntentKind, PositionSnapshot, RiskEvalContext, RiskPolicy,
};
use quant_agent::state::{AgentRuntimeState, FillOutcome};
use quant_agent::templates::get_bundled_template;
use serde_json::json;
use std::collections::BTreeMap;

fn fd(s: &str) -> FixedDecimal {
    FixedDecimal::from_str_exact(s).expect("valid decimal")
}

fn equity_buy(sym: &str, qty: &str, px: &str, tp: &str, sl: &str) -> OrderIntent {
    OrderIntent {
        client_order_id: format!("qv-test-{sym}"),
        symbol: sym.to_string(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        quantity: fd(qty),
        limit_price: Some(fd(px)),
        stop_price: None,
        option_type: None,
        strike: None,
        expiration: None,
        position_intent: Some(PositionIntentKind::BuyToOpen),
        extended_hours: false,
        time_in_force: Some("gtc".to_string()),
        order_class: Some(quant_agent::risk::OrderClass::Bracket),
        take_profit_price: Some(fd(tp)),
        stop_loss_price: Some(fd(sl)),
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: format!("test buy {sym}"),
    }
}

#[test]
fn regime_bottom_confirmation_allows_equities_with_metadata_blocks_inverse_etf_and_fails_closed_on_unknown() {
    let tpl = get_bundled_template("system-short-term-alpha").expect("bundled template");
    let policy = RiskPolicy::from_template_and_overrides_with_env(
        &tpl.risk_profile,
        &Default::default(),
        false,
    )
    .expect("policy");
    let now = Utc::now();
    let snap = AccountSnapshot {
        equity_nav: fd("100000"),
        last_equity: fd("100000"),
        cash: fd("80000"),
        buying_power: fd("80000"),
        non_marginable_buying_power: Some(fd("80000")),
        account_status: "ACTIVE".into(),
        ..Default::default()
    };
    let mc = MarketCycleSnapshot {
        available: true,
        as_of_date: Some("2026-12-29".into()),
        phase: Some(MarketCyclePhase::BottomConfirmation),
        weighted_regime_score: Some(fd("62")),
        bull_prob_pct: Some(fd("55")),
        bear_prob_pct: Some(fd("10")),
        bear_continuation_prob_pct: Some(fd("10")),
        bottom_20d_prob_pct: Some(fd("70")),
        vix_ratio: Some(fd("0.85")),
    };

    let mut spots = BTreeMap::new();
    spots.insert("TENB".into(), fd("59.50"));
    spots.insert("DHT".into(), fd("25.40"));
    spots.insert("SQQQ".into(), fd("39.25"));
    spots.insert("MYSTERY".into(), fd("50.00"));

    let mut quotes = BTreeMap::new();
    quotes.insert(
        "TENB".into(),
        json!({"price": 59.50, "is_inverse_etf": false, "source": "yahoo_v8_live"}),
    );
    quotes.insert(
        "DHT".into(),
        json!({"price": 25.40, "asset_class": "us_equity", "source": "finnhub_live"}),
    );
    quotes.insert(
        "SQQQ".into(),
        json!({"price": 39.25, "is_inverse_etf": true, "source": "yahoo_v8_live"}),
    );
    quotes.insert(
        "MYSTERY".into(),
        json!({"price": 50.00, "source": "yahoo_v8_live"}),
    );

    let ctx = RiskEvalContext {
        now_utc: now,
        market_cycle: Some(&mc),
        quotes: Some(&quotes),
        ..Default::default()
    };

    // 1. Ordinary stocks with metadata (`is_inverse_etf: false` or `asset_class: "us_equity"`) MUST pass!
    let res_ok = evaluate_order_batch_with_context(
        &policy,
        &snap,
        &spots,
        vec![
            equity_buy("TENB", "100", "59.50", "68.00", "55.00"),
            equity_buy("DHT", "200", "25.40", "29.00", "23.50"),
        ],
        &ctx,
    );
    assert_eq!(res_ok.approved.len(), 2, "rejected: {:?}", res_ok.rejected);

    // 2. Inverse ETF SQQQ MUST still be blocked in BottomConfirmation (`allow_new_shorts=false`).
    let res_inv = evaluate_order_batch_with_context(
        &policy,
        &snap,
        &spots,
        vec![equity_buy("SQQQ", "100", "39.25", "45.00", "36.00")],
        &ctx,
    );
    assert_eq!(res_inv.rejected.len(), 1);
    assert_eq!(res_inv.rejected[0].code, "REGIME_NEW_SHORTS_BLOCKED");

    // 3. Completely unlabelled instrument MUST still fail closed.
    let res_unk = evaluate_order_batch_with_context(
        &policy,
        &snap,
        &spots,
        vec![equity_buy("MYSTERY", "100", "50.00", "58.00", "46.00")],
        &ctx,
    );
    assert_eq!(res_unk.rejected.len(), 1);
    assert_eq!(
        res_unk.rejected[0].code,
        "REGIME_BEAR_SHORT_METADATA_MISSING"
    );
}

#[test]
fn option_tail_risk_cap_blocks_unstopped_oversized_call_and_enforces_2pct_single_option_limit() {
    let tpl = get_bundled_template("system-short-term-alpha").expect("bundled template");
    assert_eq!(tpl.version, "1.7.0");
    assert_eq!(tpl.risk_profile.max_single_option_position_pct, Some(0.02));
    assert_eq!(tpl.risk_profile.max_trade_risk_pct_nav, Some(0.015));

    let mut policy = RiskPolicy::from_template_and_overrides_with_env(
        &tpl.risk_profile,
        &Default::default(),
        false,
    )
    .expect("policy");
    policy.require_bracket_on_entry = false;

    let now = Utc::now();
    let exp = (now.date_naive() + Duration::days(30))
        .format("%Y-%m-%d")
        .to_string();
    let app_occ = quant_agent::wire::format_occ_option_symbol("APP", &exp, "CALL", 435.0).unwrap();

    let snap = AccountSnapshot {
        equity_nav: fd("100000"),
        last_equity: fd("100000"),
        cash: fd("80000"),
        buying_power: fd("80000"),
        non_marginable_buying_power: Some(fd("80000")),
        options_trading_level: Some(2),
        account_status: "ACTIVE".into(),
        ..Default::default()
    };
    let mut spots = BTreeMap::new();
    spots.insert("APP".into(), fd("435.00"));
    spots.insert(app_occ.clone(), fd("48.60"));

    // Exact reproduction of the -$4,860 APP call blowout (1 contract @ $48.60 = $4,860, no stop):
    // MUST be rejected by MAX_TRADE_RISK_EXCEEDED ($4,860 > 1.5% NAV = $1,500)!
    let unstopped_blowout = OrderIntent {
        client_order_id: "qv-app-call".into(),
        symbol: app_occ.clone(),
        asset_type: AssetType::Option,
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        quantity: fd("1"),
        limit_price: Some(fd("48.60")),
        stop_price: None,
        option_type: Some("CALL".into()),
        strike: Some(fd("435")),
        expiration: Some(exp.clone()),
        position_intent: Some(PositionIntentKind::BuyToOpen),
        extended_hours: false,
        time_in_force: Some("day".into()),
        order_class: Some(quant_agent::risk::OrderClass::Simple),
        take_profit_price: Some(fd("75.00")),
        stop_loss_price: None,
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "unstopped call blowout regression".into(),
    };
    let res = evaluate_order_batch_with_context(
        &policy,
        &snap,
        &spots,
        vec![unstopped_blowout],
        &RiskEvalContext {
            now_utc: now,
            ..Default::default()
        },
    );
    assert_eq!(res.rejected.len(), 1);
    assert_eq!(res.rejected[0].code, "MAX_TRADE_RISK_EXCEEDED");

    // Even with a stop, a $2,500 single option exceeds tightened 2% NAV cap ($2,000)!
    spots.insert(app_occ.clone(), fd("25.00"));
    let oversized_stopped = OrderIntent {
        client_order_id: "qv-app-call-2".into(),
        symbol: app_occ,
        asset_type: AssetType::Option,
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        quantity: fd("1"),
        limit_price: Some(fd("25.00")),
        stop_price: None,
        option_type: Some("CALL".into()),
        strike: Some(fd("435")),
        expiration: Some(exp),
        position_intent: Some(PositionIntentKind::BuyToOpen),
        extended_hours: false,
        time_in_force: Some("day".into()),
        order_class: Some(quant_agent::risk::OrderClass::Simple),
        take_profit_price: Some(fd("45.00")),
        stop_loss_price: Some(fd("18.00")),
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "oversized 2.5% NAV option".into(),
    };
    let res2 = evaluate_order_batch_with_context(
        &policy,
        &snap,
        &spots,
        vec![oversized_stopped],
        &RiskEvalContext {
            now_utc: now,
            ..Default::default()
        },
    );
    assert_eq!(res2.rejected.len(), 1);
    assert_eq!(res2.rejected[0].code, "MAX_SINGLE_OPTION_POSITION_EXCEEDED");
}

#[test]
fn symbol_rejection_and_consecutive_loss_cooldowns_block_reentry_but_allow_risk_reducing_exits() {
    let now = Utc::now();
    let mut state = AgentRuntimeState::default();
    state.record_symbol_rejection_cooldown("TENB", "EXCESSIVE_QUOTE_SPREAD", now);
    state.record_symbol_fill_outcome("U", FillOutcome::Loss, now);
    assert!(
        !state.active_symbol_cooldowns(now).contains_key("U"),
        "1 loss should not trigger 2-loss cooldown"
    );
    state.record_symbol_fill_outcome("U", FillOutcome::Loss, now);
    let cooldowns = state.active_symbol_cooldowns(now);
    assert_eq!(
        cooldowns.get("TENB").map(|(c, _)| c.as_str()),
        Some("SYMBOL_REJECTION_COOLDOWN")
    );
    assert_eq!(
        cooldowns.get("U").map(|(c, _)| c.as_str()),
        Some("SYMBOL_CONSECUTIVE_LOSS_COOLDOWN")
    );

    let policy = RiskPolicy {
        max_single_position_pct: fd("0.20"),
        require_bracket_on_entry: false,
        ..Default::default()
    };
    let snap = AccountSnapshot {
        equity_nav: fd("100000"),
        last_equity: fd("100000"),
        cash: fd("80000"),
        buying_power: fd("80000"),
        non_marginable_buying_power: Some(fd("80000")),
        account_status: "ACTIVE".into(),
        positions: vec![PositionSnapshot {
            symbol: "U".into(),
            asset_type: AssetType::Equity,
            quantity: fd("100"),
            avg_cost: fd("30.00"),
            mark_price: fd("28.00"),
            market_value: fd("2800.00"),
            unrealized_pnl: fd("-200.00"),
            option_type: None,
            strike: None,
            expiration: None,
        }],
        ..Default::default()
    };
    let mut spots = BTreeMap::new();
    spots.insert("TENB".into(), fd("59.50"));
    spots.insert("U".into(), fd("28.00"));
    let ctx = RiskEvalContext {
        now_utc: now,
        symbol_cooldowns: &cooldowns,
        ..Default::default()
    };

    let sell_u = OrderIntent {
        client_order_id: "qv-close-u".into(),
        symbol: "U".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Sell,
        order_type: OrderType::Limit,
        quantity: fd("100"),
        limit_price: Some(fd("28.00")),
        stop_price: None,
        option_type: None,
        strike: None,
        expiration: None,
        position_intent: Some(PositionIntentKind::SellToClose),
        extended_hours: false,
        time_in_force: Some("day".into()),
        order_class: None,
        take_profit_price: None,
        stop_loss_price: None,
        stop_loss_limit_price: None,
        invalidation_reason: Some("STOP_OUT".into()),
        reduce_only: true,
        rationale: "exit loser".into(),
    };
    // Batch 1: opening BUYs on cooled-down symbols are rejected with exact codes.
    let eval_buys = evaluate_order_batch_with_context(
        &policy,
        &snap,
        &spots,
        vec![
            equity_buy("TENB", "50", "59.50", "68.00", "55.00"),
            equity_buy("U", "50", "28.00", "33.00", "26.00"),
        ],
        &ctx,
    );
    assert!(eval_buys.approved.is_empty());
    assert_eq!(eval_buys.rejected.len(), 2);
    assert_eq!(eval_buys.rejected[0].code, "SYMBOL_REJECTION_COOLDOWN");
    assert_eq!(eval_buys.rejected[1].code, "SYMBOL_CONSECUTIVE_LOSS_COOLDOWN");

    // Batch 2: risk-reducing SELL on a cooled-down symbol is still permitted.
    let eval_close = evaluate_order_batch_with_context(
        &policy,
        &snap,
        &spots,
        vec![sell_u],
        &ctx,
    );
    assert_eq!(eval_close.approved.len(), 1);
    assert_eq!(eval_close.approved[0].symbol, "U");
    assert_eq!(eval_close.approved[0].side, OrderSide::Sell);
    assert!(eval_close.rejected.is_empty());

    state.record_symbol_fill_outcome("U", FillOutcome::NonLoss, now);
    assert!(!state.active_symbol_cooldowns(now).contains_key("U"));
}

#[tokio::test]
async fn fetch_and_persist_ground_truth_pins_at_t0_and_falls_back_on_405() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let mut seen = Vec::new();
        for _ in 0..3 {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            let req_line = String::from_utf8_lossy(&buf[..n])
                .lines()
                .next()
                .unwrap_or("")
                .to_string();
            seen.push(req_line.clone());
            let (status, body) = if req_line.starts_with("POST /api/v1/platform/ground-truth/QQQ ") {
                (
                    "200 OK",
                    r#"{"snapshot_id":"gt_qqq_t0pinned","symbol":"QQQ","spot_price":680.5,"numeric_ground_truth":{"spot_price":680.5}}"#,
                )
            } else if req_line.starts_with("POST /api/v1/platform/ground-truth/SPY ") {
                ("405 Method Not Allowed", r#"{"error":"method_not_allowed"}"#)
            } else {
                (
                    "200 OK",
                    r#"{"snapshot_id":"gt_spy_getfallback","symbol":"SPY","spot_price":735.0,"numeric_ground_truth":{"spot_price":735.0}}"#,
                )
            };
            let resp = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
        seen
    });

    let client = quant_agent::quantvibe_client::QuantVibeClient::new(
        format!("http://{addr}"),
        Some("qv_agent_test_key".to_string()),
    )
    .expect("client");

    let qqq = client
        .fetch_and_persist_ground_truth("QQQ")
        .await
        .expect("POST T0 pin");
    assert_eq!(qqq.snapshot_id, "gt_qqq_t0pinned");

    let spy = client
        .fetch_and_persist_ground_truth("SPY")
        .await
        .expect("405 -> GET fallback");
    assert_eq!(spy.snapshot_id, "gt_spy_getfallback");

    let seen = srv.await.unwrap();
    assert!(seen[0].starts_with("POST /api/v1/platform/ground-truth/QQQ "));
    assert!(seen[1].starts_with("POST /api/v1/platform/ground-truth/SPY "));
    assert!(seen[2].starts_with("GET /api/v1/platform/ground-truth/SPY "));
}
