use super::tests::sample_cycle_ctx;
use super::*;
use crate::templates::get_bundled_template;
#[tokio::test]
async fn decision_levels_drive_one_review_and_never_create_orders() {
    use crate::price_review::{Baseline, Reason, Request};
    let mut ctx = sample_cycle_ctx();
    let cfg = crate::config::AgentConfig::parse_txtpb(
        "adapter: \"agent_acp\"\nprice_review_poll_seconds: 30",
    )
    .unwrap();
    let now = "2026-12-21T15:00:00Z"
        .parse::<chrono::DateTime<chrono::Utc>>()
        .unwrap();
    let later = now + chrono::Duration::seconds(30);
    ctx.watched_symbols = vec!["BRK.B".into()];
    ctx.price_review = Request::new(&cfg, &ctx.watched_symbols, vec![], true, now);
    ctx.quotes.insert(
        "BRK.B".into(),
        serde_json::json!({"source":"broker","price":"100","as_of_utc": now}),
    );
    let raw = r#"{"orders":[],"run_analysis":{"reviewed_investments":[
            {"symbol":"BRK-B","verdict":"WATCH","asset_type":"equity","key_metrics":[
                {"label":"review_above","value":"102.50"},{"label":"review_below","value":"98.75"}]},
            {"symbol":"MSFT","asset_type":"equity","key_metrics":[{"label":"review_above","value":"102.50"}]}
        ]}}"#;
    let decision = parse_adapter_decision_json(raw, &ctx, "agent_acp").unwrap();
    assert!(decision.orders.is_empty() && decision.order_adjustments.is_empty());
    let rows = decision.run_analysis.reviewed_investments;
    let plan = Baseline::capture(
        &cfg,
        &ctx,
        now,
        crate::price_review::market_samples(
            &ctx.quotes,
            now,
            ctx.risk_policy.max_quote_age_seconds,
        ),
    )
    .unwrap();
    let mode = crate::permission::ScheduleMode::Hours23_5;
    assert!(plan.clone().arm(&[], mode, false).is_none());
    assert!(plan
        .clone()
        .arm(&[rows[0].clone(), rows[0].clone()], mode, false)
        .is_none());
    let scope = plan.arm(&rows, mode, false).unwrap();
    for (price, reason) in [
        ("102.50", Reason::ReviewAbove),
        ("105", Reason::ReviewAbove),
        ("98.75", Reason::ReviewBelow),
        ("98", Reason::ReviewBelow),
    ] {
        let q = serde_json::json!({"source":"broker","price":price,"as_of_utc":later});
        let quotes = BTreeMap::from([("BRK.B".into(), q.clone()), ("MSFT".into(), q)]);
        let (_tx, mut rx) = tokio::sync::watch::channel(false);
        let wake = crate::cycle_wake::wait(
            std::time::Duration::from_secs(1800),
            &tokio::sync::Notify::new(),
            &mut rx,
            std::future::pending(),
            async { scope.hits(&quotes, later) },
        )
        .await
        .unwrap();
        assert!(wake.news_review.is_empty());
        assert_eq!(wake.wake, crate::review_log::Wake::Price);
        let logs = crate::review_log::tests::capture(|| {
            crate::review_log::Review::start(&wake).finish("completed", Some("run-price"));
        });
        assert!(logs.contains("review_price") && logs.contains(&format!("reason={reason:?}")));
        assert!(logs.contains("symbol=BRK.B") && logs.contains("baseline=100"));
        assert!(logs.contains("run-price"));
        let hits = wake.prices;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].reason, reason);
        assert_eq!(hits[0].symbol, "BRK.B");
        ctx.price_review = Request::new(&cfg, &ctx.watched_symbols, hits, true, later);
    }
    assert!(scope.hits(&ctx.quotes, later).is_empty());
    for prompt in [
        agent_swarm::build_swarm_prompt(&ctx, "review").unwrap(),
        codex::build_codex_prompt(&ctx).unwrap(),
    ] {
        let (instructions, context) = prompt.split_once("Read-only cycle context JSON:").unwrap();
        assert!(instructions.contains("review_above"));
        let data: Value = serde_json::from_str(context).unwrap();
        assert_eq!(data["price_review"]["hits"][0]["level"], "98.75");
        assert_eq!(data["price_review"]["hits"][0]["reason"], "review_below");
    }
    assert!(openai::build_openai_system_prompt(&ctx).contains("review_below"));
}

#[test]
fn ownership_alerts_reach_the_decision_without_expanding_trade_eligibility() {
    use crate::mandate::{decision_view, Mandate};
    use crate::price_review::{Baseline, Reason, Request};
    let mut ctx = sample_cycle_ctx();
    ctx.template = get_bundled_template(Mandate::LongTerm.canonical_slug()).unwrap();
    let cfg = crate::config::AgentConfig::parse_txtpb(
        "adapter: \"agent_acp\"\nprice_review_poll_seconds: 30\nprice_review_move_bps: 300",
    )
    .unwrap();
    let now = "2026-12-21T15:00:00Z"
        .parse::<chrono::DateTime<chrono::Utc>>()
        .unwrap();
    let later = now + chrono::Duration::seconds(30);
    ctx.price_review = Request::new(&cfg, &["MSFT".into()], vec![], true, now);
    ctx.quotes.insert(
        "MSFT".into(),
        serde_json::json!({"source":"broker","price":"100","as_of_utc":now}),
    );
    let plan = Baseline::capture(
        &cfg,
        &ctx,
        now,
        crate::price_review::market_samples(
            &ctx.quotes,
            now,
            ctx.risk_policy.max_quote_age_seconds,
        ),
    )
    .unwrap();
    let scope = plan
        .arm(&[], crate::permission::ScheduleMode::Hours23_5, false)
        .unwrap();
    for units in 9500..=10500 {
        let value = FixedDecimal::from_scaled_nanos(units * 10_000_000);
        let quotes = BTreeMap::from([(
            "MSFT".to_owned(),
            serde_json::json!({"source":"broker","price":value.to_string(),"as_of_utc":later}),
        )]);
        let hits = scope.hits(&quotes, later);
        let should_wake = !(9701..10300).contains(&units);
        assert_eq!(hits.len(), usize::from(should_wake));
        if !should_wake {
            continue;
        }
        assert_eq!(hits[0].reason, Reason::LargeMove);
        ctx.price_review = Request::new(&cfg, &["MSFT".into()], hits, true, later);
        let view = decision_view(&ctx);
        assert!(view.option_chains.is_empty());
        assert_eq!(view.risk_policy, ctx.risk_policy);
        assert_eq!(view.price_review.as_ref().unwrap().hits[0].observed, value);
    }
}

#[test]
fn tactical_relative_moves_use_the_polled_feed_before_broker_hydration() {
    use crate::price_review::{market_samples, Baseline, Reason, Request};
    let cfg = crate::config::AgentConfig::parse_txtpb(
        "adapter: \"agent_acp\"\nprice_review_poll_seconds: 30\nprice_review_move_bps: 300",
    )
    .unwrap();
    let mut ctx = sample_cycle_ctx();
    let now = "2026-12-22T15:00:00Z"
        .parse::<chrono::DateTime<chrono::Utc>>()
        .unwrap();
    let later = now + chrono::Duration::seconds(30);
    ctx.price_review = Request::new(&cfg, &["MSFT".into()], vec![], true, now);
    let batch = |source: &str, price: &str, at: chrono::DateTime<chrono::Utc>| {
        BTreeMap::from([(
            "MSFT".into(),
            serde_json::json!({"source":source,"as_of_utc":at,"price":price}),
        )])
    };
    for broker in ["51.24", "59.16"] {
        let platform = batch("tape", "54.91", now);
        let quotes = market_samples(&platform, now, 30);
        ctx.quotes = batch("broker", broker, now);
        let scope = Baseline::capture(&cfg, &ctx, now, quotes)
            .unwrap()
            .arm(&[], crate::permission::ScheduleMode::Hours23_5, false)
            .unwrap();
        for price in ["54.22", "54.91", "55.385"] {
            assert!(scope.hits(&batch("tape", price, later), later).is_empty());
        }
        let hits = scope.hits(&batch("tape", "56.5573", later), later);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].reason, Reason::LargeMove);
        assert_eq!(hits[0].baseline.to_string(), "54.91");
        assert!(scope.hits(&batch("other", "60", later), later).is_empty());
    }
}

#[test]
fn ownership_foreign_brackets_reserve_only_their_symbol_across_prompt_paths() {
    use crate::{
        config::ExecutionEnv, engine::decision_input, permission::build_permission_prompt_summary,
        state::AgentRuntimeState,
    };
    let mut ctx = sample_cycle_ctx();
    let state = AgentRuntimeState::default();
    ctx.permission_summary = Some(build_permission_prompt_summary(
        None,
        ExecutionEnv::Live,
        ctx.account.equity_nav,
        &Default::default(),
        false,
        chrono::Utc::now(),
    ));
    let mut order:crate::broker::OpenOrder=serde_json::from_value(serde_json::json!({
        "broker_order_ref":"limit-leg","client_order_id":"external","symbol":"BRK-B","asset_type":"EQUITY","side":"SELL",
        "order_type":"LIMIT","quantity":"5","filled_quantity":"0","remaining_quantity":"5","status":"new","order_class":"bracket","parent_order_id":"group"})).unwrap();
    ctx.open_orders = vec![order.clone()];
    order.status = "held".into();
    order.broker_order_ref = "stop-leg".into();
    order.order_type = crate::risk::OrderType::Stop;
    ctx.open_orders.push(order);
    let prefix = "owned-";
    let log = crate::review_log::tests::capture(|| {
        let _ = decision_input(&ctx, &state, prefix);
    });
    assert!(
        log.contains("review_reservations")
            && log.contains("blocked=1")
            && !log.contains("external")
    );
    let input = decision_input(&ctx, &state, prefix);
    let rule = "Do not propose any order or adjustment for BRK.B";
    for prompt in [
        agent_swarm::build_swarm_prompt(&input, "review").unwrap(),
        codex::build_codex_prompt(&input).unwrap(),
        openai::build_openai_system_prompt(&input),
    ] {
        assert!(prompt.contains(rule));
    }
    assert_eq!(input.open_orders, ctx.open_orders);
    assert_eq!(input.risk_policy, ctx.risk_policy);
    assert_eq!(
        input
            .permission_summary
            .as_ref()
            .unwrap()
            .summary_text
            .matches(rule)
            .count(),
        1
    );
    assert!(!ctx
        .permission_summary
        .as_ref()
        .unwrap()
        .summary_text
        .contains(rule));
    let summary = |ctx: &CycleContext| {
        decision_input(ctx, &state, prefix)
            .permission_summary
            .as_ref()
            .unwrap()
            .summary_text
            .clone()
    };
    ctx.open_orders[0].client_order_id = "owned-limit".into();
    assert!(!summary(&ctx).contains(rule));
    ctx.open_orders[0].client_order_id = "external".into();
    ctx.open_orders.truncate(1);
    ctx.open_orders[0].side = crate::risk::OrderSide::Buy;
    ctx.open_orders[0].order_class = None;
    assert!(summary(&ctx).contains("Do not propose SELL orders for BRK.B"));
    ctx.open_orders.clear();
    assert_eq!(
        summary(&ctx),
        ctx.permission_summary.as_ref().unwrap().summary_text
    );
}

#[test]
fn gateway_tracked_exits_do_not_freeze_holdings_in_review_reservations_while_foreign_orders_do() {
    use crate::{
        config::ExecutionEnv,
        decimal::FixedDecimal,
        engine::decision_input,
        permission::build_permission_prompt_summary,
        risk::{AssetType, OrderSide},
        state::{AgentRuntimeState, PendingExitPlan, PendingExitPlanStatus},
    };
    let mut ctx = sample_cycle_ctx();
    ctx.permission_summary = Some(build_permission_prompt_summary(
        None,
        ExecutionEnv::Paper,
        ctx.account.equity_nav,
        &Default::default(),
        false,
        chrono::Utc::now(),
    ));
    let gw_exit: crate::broker::OpenOrder = serde_json::from_value(serde_json::json!({
        "broker_order_ref": "gw-sl-1",
        "client_order_id": "exit_sl_anf_1",
        "symbol": "ANF",
        "asset_type": "EQUITY",
        "side": "SELL",
        "order_type": "STOP",
        "quantity": "40",
        "filled_quantity": "0",
        "remaining_quantity": "40",
        "stop_price": "170.00",
        "status": "new"
    }))
    .unwrap();
    let manual_foreign: crate::broker::OpenOrder = serde_json::from_value(serde_json::json!({
        "broker_order_ref": "manual-1",
        "client_order_id": "human-manual-order",
        "symbol": "NVDA",
        "asset_type": "EQUITY",
        "side": "SELL",
        "order_type": "LIMIT",
        "quantity": "10",
        "filled_quantity": "0",
        "remaining_quantity": "10",
        "limit_price": "200.00",
        "status": "new"
    }))
    .unwrap();
    ctx.open_orders = vec![gw_exit, manual_foreign];

    let mut state = AgentRuntimeState::default();
    state.pending_exit_plans.insert(
        "entry-anf-1".into(),
        PendingExitPlan {
            entry_order_id: "entry-anf-1".into(),
            client_order_id: "qv-ag-anf".into(),
            symbol: "ANF".into(),
            asset_type: AssetType::Equity,
            side: OrderSide::Buy,
            qty: FixedDecimal::from_str_exact("40").unwrap(),
            entry_price: Some(FixedDecimal::from_str_exact("180.00").unwrap()),
            take_profit_price: Some(FixedDecimal::from_str_exact("210.00").unwrap()),
            stop_loss_price: Some(FixedDecimal::from_str_exact("170.00").unwrap()),
            stop_loss_limit_price: None,
            bracket_attached_natively: false,
            exit_order_ids: vec!["gw-sl-1".into()],
            status: PendingExitPlanStatus::ExitOrderPlaced,
            created_at_utc: chrono::Utc::now().to_rfc3339(),
            updated_at_utc: chrono::Utc::now().to_rfc3339(),
        },
    );

    let view = decision_input(&ctx, &state, "qv-ag-");
    let text = &view.permission_summary.as_ref().unwrap().summary_text;
    assert!(
        text.contains("Do not propose any order or adjustment for NVDA"),
        "foreign manual order on NVDA must stay strictly reserved: {text}"
    );
    assert!(
        !text.contains("Do not propose any order or adjustment for ANF"),
        "agent-tracked gateway exit on ANF must NOT freeze ANF: {text}"
    );
    assert!(
        text.contains("Gateway-protected exits active for ANF"),
        "expected gateway-protected note for ANF: {text}"
    );
}
