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
    let plan = Baseline::capture(&cfg, &ctx, now).unwrap();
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
    let plan = Baseline::capture(&cfg, &ctx, now).unwrap();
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
