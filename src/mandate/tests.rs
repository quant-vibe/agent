use super::*;
use crate::approvals::{scoped_intent_sha256, ApprovalMetadata, ApprovalQueue};
use crate::broker::LiveQuote;
use crate::config::ExecutionEnv;
use crate::risk::{OrderClass, OrderType};
use serde_json::json;
use std::collections::BTreeMap;
use Mandate::{LongTerm, ShortTerm};

#[test]
fn exact_profiles_not_substring_guesses() {
    for (slug, desk, discovery) in [
        (" SHORT-TERM-ALPHA ", ShortTerm, "short_term_alpha"),
        ("long-term-player", LongTerm, "value"),
    ] {
        assert_eq!(Mandate::from_slug(slug), Some(desk));
        assert_eq!(Mandate::from_slug(desk.canonical_slug()), Some(desk));
        assert_eq!(desk.discovery(), discovery);
    }
    for custom in ["long-term-player-custom", "alpha", "my-tactical", ""] {
        assert_eq!(Mandate::from_slug(custom), None);
    }
}

#[test]
fn drop_conflicting_cards_nested_probabilities_and_mismatched_instruments() {
    let nested = json!({
        "action":"BUY", "value":{"symbol":"BRK-B", "action":"AVOID", "vetoes":["earnings"]},
        "tactical":{"symbol":"BRK.B", "action":"ENTER", "signals":[
            {"model":"VOS-1", "action":"AVOID"},
            {"value":2, "support":{"value_card":{"action":"BUY"},"goal_hit_probability_pct":0.95}}
        ]}
    });
    let short = ShortTerm.project(&nested, "BRK.B", false).unwrap();
    assert_eq!(short["action"], "ENTER");
    assert_eq!(short["signals"], json!([{"value":2,"support":{}}]));
    let long = LongTerm.project(&nested, "BRK.B", false).unwrap();
    assert_eq!(long["action"], "AVOID");
    assert_eq!(long["vetoes"], json!(["earnings"]));
    assert!(LongTerm.project(&nested, "SPY", true).is_none());
    for payload in [
        json!({"policy_id":"vos_core_v1"}),
        json!({"model":"TOS-1","horizon":"long_term"}),
        json!({"action":"BUY","value":{"action":"BUY"}}),
    ] {
        assert!(ShortTerm.project(&payload, "SPY", true).is_none());
    }
    assert!(LongTerm
        .project(&json!({"strategy":"short_term_alpha"}), "SPY", true)
        .is_none());
    assert!(ShortTerm.embedded("{", "SPY").is_empty());
    assert!(ShortTerm.embedded(r#"{"action":"BUY"}"#, "SPY").is_empty());
}

#[test]
fn replay_retains_dated_observations_but_not_an_unscoped_verdict() {
    let raw = json!({"bars_count":3,"symbol":"SPY","as_of_date":"2025-02-06", "action":"BUY", "metrics":{"return_1d_pct":1.0,"volume":2.0,"tos1.entry":3.0}});
    let parse =
        |m: Mandate| serde_json::from_str::<Value>(&m.embedded(&raw.to_string(), "SPY")).unwrap();
    assert_eq!(parse(ShortTerm)["metrics"]["return_1d_pct"], 1.0);
    assert_eq!(parse(LongTerm)["metrics"], json!({"volume":2.0}));
    assert_eq!(parse(LongTerm)["as_of_date"], "2025-02-06");
    assert!(parse(ShortTerm).get("action").is_none());
    assert!(LongTerm.embedded(&raw.to_string(), "AAPL").is_empty());
}

#[tokio::test]
async fn scoped_mcp_denies_the_other_desk_before_network_access() {
    use crate::mcp_server::handle_scoped_request;
    let client = QuantVibeClient::from_config(&AgentConfig::default(), None).unwrap();
    for (desk, own, other) in [
        (
            ShortTerm,
            "quantvibe_get_tactical_card",
            "quantvibe_get_desk_card",
        ),
        (
            LongTerm,
            "quantvibe_get_desk_card",
            "quantvibe_get_tactical_card",
        ),
    ] {
        let list = handle_scoped_request(
            json!({"jsonrpc":"2.0", "id":1, "method":"tools/list"}),
            &client,
            Some(desk),
        )
        .await
        .unwrap();
        let tools = list["result"]["tools"].as_array().unwrap();
        assert!(tools.iter().any(|t| t["name"] == own));
        assert!(!tools.iter().any(|t| t["name"] == other));
        assert_eq!(
            tools
                .iter()
                .any(|t| t["name"] == "quantvibe_get_options_chain"),
            desk == ShortTerm
        );
        let denied = handle_scoped_request(json!({"jsonrpc":"2.0", "id":2, "method":"tools/call", "params":{"name":other,"arguments":{"symbol":"SPY"}}}), &client, Some(desk)).await.unwrap();
        assert_eq!(denied["error"]["code"], -32601);
        assert!(denied["error"]["message"]
            .as_str()
            .unwrap()
            .contains("mandate"));
    }
}

fn fd(number: &str) -> FixedDecimal {
    FixedDecimal::from_str_exact(number).unwrap()
}
fn entry() -> OrderIntent {
    OrderIntent {
        client_order_id: "mandate-check".into(),
        symbol: "BRK.B".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        quantity: FixedDecimal::ONE,
        limit_price: Some(fd("100")),
        stop_price: None,
        option_type: None,
        strike: None,
        expiration: None,
        position_intent: None,
        extended_hours: false,
        time_in_force: Some("gtc".into()),
        order_class: Some(OrderClass::Bracket),
        take_profit_price: Some(fd("102")),
        stop_loss_price: Some(fd("99")),
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "Payoff boundary".into(),
    }
}

#[test]
fn spread_hurdle_is_directional_and_checked_on_both_sides() {
    let mut order = entry();
    let mut quote = LiveQuote {
        symbol: "BRK-B".into(),
        bid_price: Some(fd("99.9")),
        ask_price: Some(fd("100.1")),
        last_price: None,
        timestamp_utc: None,
    };
    let veto = |order: &OrderIntent, q: &LiveQuote| {
        let quotes = BTreeMap::from([(q.symbol.clone(), q.clone())]);
        let ctx = RiskEvalContext {
            live_quotes: &quotes,
            ..Default::default()
        };
        ShortTerm
            .entry_veto(order, fd("100"), fd("1.5"), &ctx)
            .map(|(code, _)| code)
    };
    // Exactly (2 - .2) / (1 + .2) = 1.5. One cent less fails.
    assert!(veto(&order, &quote).is_none());
    order.take_profit_price = Some(fd("101.99"));
    assert_eq!(veto(&order, &quote), Some("TACTICAL_NET_PAYOFF"));
    order.side = OrderSide::Sell;
    order.take_profit_price = Some(fd("98"));
    order.stop_loss_price = Some(fd("101"));
    assert!(veto(&order, &quote).is_none());
    order.stop_loss_price = Some(fd("99.99"));
    assert_eq!(veto(&order, &quote), Some("TACTICAL_PLAN_INVALID"));
    order.stop_loss_price = None;
    assert_eq!(veto(&order, &quote), Some("TACTICAL_PLAN_REQUIRED"));
    order.stop_loss_price = Some(fd("101"));
    for bid in [None, Some(fd("101")), Some(FixedDecimal::ZERO)] {
        quote.bid_price = bid;
        assert_eq!(veto(&order, &quote), Some("TACTICAL_SPREAD_UNAVAILABLE"));
    }
}

#[test]
fn long_term_underwriting_rejects_vetoes_and_missing_live_coverage() {
    let mut o = entry();
    let check = |order: &OrderIntent, cards: BTreeMap<String, Value>| {
        let ctx = RiskEvalContext {
            is_live: true,
            desk_cards: Some(&cards),
            ..Default::default()
        };
        LongTerm
            .entry_veto(order, fd("100"), fd("1.5"), &ctx)
            .map(|(code, _)| code)
    };
    assert_eq!(check(&o, BTreeMap::new()), Some("LONG_TERM_CARD_CONFLICT"));
    let card = |v: Value| BTreeMap::from([("BRK-B".into(), v)]);
    assert_eq!(
        check(&o, card(json!({"model":"TOS-1","action":"ENTER"}))),
        Some("LONG_TERM_CARD_CONFLICT")
    );
    for margin in [json!(0), json!(-1), json!("missing"), Value::Null] {
        assert_eq!(
            check(
                &o,
                card(json!({"valuation":{"margin_of_safety_pct":margin}}))
            ),
            Some("LONG_TERM_MARGIN_OF_SAFETY")
        );
    }
    assert!(check(
        &o,
        card(json!({"policy_id":"vos_core_v1", "margin_of_safety_pct":1.0}))
    )
    .is_none());
    o.asset_type = AssetType::Etf;
    assert_eq!(
        check(&o, card(json!({"model":"VOS-1"}))),
        Some("LONG_TERM_MARGIN_OF_SAFETY")
    );
    assert!(check(&o, card(json!({"kind":"ETF"}))).is_none());
    let options = BTreeMap::from([(
        "NVDA".into(),
        json!({"model":"VOS-1", "margin_of_safety_pct":5}),
    )]);
    let ctx = RiskEvalContext {
        now_utc: "2026-07-01T14:00:00Z".parse().unwrap(),
        is_live: true,
        desk_cards: Some(&options),
        ..Default::default()
    };
    o.asset_type = AssetType::Option;
    o.symbol = "NVDA260717C00150000".into();
    assert_eq!(
        LongTerm
            .entry_veto(&o, fd("100"), fd("1.5"), &ctx)
            .unwrap()
            .0,
        "LONG_TERM_EXPIRY"
    );
    o.symbol = "NVDA290119C00150000".into();
    assert!(LongTerm
        .entry_veto(&o, fd("100"), fd("1.5"), &ctx)
        .is_none());
    o.asset_type = AssetType::Option;
    let cards = BTreeMap::from([(
        "NVDA".into(),
        json!({"verdict":"AVOID","margin_of_safety_pct":10}),
    )]);
    assert_eq!(check(&o, cards), Some("LONG_TERM_DESK_VETO"));
}

#[test]
fn persisted_review_is_bound_to_the_original_horizon() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.json");
    let queue = ApprovalQueue::new(&path);
    let now = chrono::Utc::now();
    let order = entry();
    let rec = queue
        .enqueue_with_metadata(
            "desk",
            ExecutionEnv::Paper,
            order.clone(),
            fd("100"),
            fd("100"),
            vec![],
            "Review".into(),
            60,
            now,
            ApprovalMetadata {
                mandate: Some(ShortTerm),
                ..Default::default()
            },
        )
        .unwrap();
    let loaded = ApprovalQueue::new(path).list(now).unwrap().pop().unwrap();
    assert_eq!(loaded.mandate, Some(ShortTerm));
    assert_eq!(loaded.intent_sha256, rec.intent_sha256);
    for alternate in [None, Some(LongTerm)] {
        assert_ne!(
            rec.intent_sha256,
            scoped_intent_sha256("desk", ExecutionEnv::Paper, &order, alternate)
        );
    }
}

#[test]
fn research_pack_and_watchlist_match_the_decision_view() {
    let mut pack = GroundTruthPackProto {
        symbol: "SPY".into(),
        hydrated_options: vec![crate::wire::HydratedOptionContract {
            occ_symbol: "SPY270115C00600000".into(),
            dte: 14,
            ..Default::default()
        }],
        ..Default::default()
    };
    ShortTerm.scope_pack("SPY", &mut pack);
    assert_eq!(pack.hydrated_options.len(), 1);
    LongTerm.scope_pack("SPY", &mut pack);
    assert!(pack.hydrated_options.is_empty());
    for desk in [ShortTerm, LongTerm] {
        let mut payload = json!({
            "symbols": ["SPY"], "focus_strategy": "all",
            "strategy_pool_items": [{"score": 1}], "bound_strategies": ["combined"]
        });
        desk.clean(&mut payload);
        assert_eq!(payload, json!({"symbols": ["SPY"]}));
    }
}

// These are algebraic checks in cents, not observations of market returns.
#[test]
fn tactical_spread_hurdle_is_stricter_than_gross_payoff_on_the_exact_grid() {
    let cents = |v: i128| FixedDecimal::from_scaled_nanos(v * 10_000_000);
    let mut o = entry();
    let mut false_accepts = 0;
    for direction in [1_i128, -1] {
        o.side = if direction > 0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        for spread in [0_i128, 1, 5, 20] {
            let quotes = BTreeMap::from([(
                o.symbol.clone(),
                LiveQuote {
                    symbol: o.symbol.clone(),
                    bid_price: Some(cents(10_000 - spread)),
                    ask_price: Some(cents(10_000)),
                    last_price: None,
                    timestamp_utc: None,
                },
            )]);
            let ctx = RiskEvalContext {
                live_quotes: &quotes,
                ..Default::default()
            };
            for risk in [20_i128, 50, 100, 150] {
                o.stop_loss_price = Some(cents(10_000 - direction * risk));
                for reward in 1..=300 {
                    o.take_profit_price = Some(cents(10_000 + direction * reward));
                    let gross_ok = 2 * reward >= 3 * risk;
                    let after = ShortTerm
                        .entry_veto(&o, cents(10_000), fd("1.5"), &ctx)
                        .is_none();
                    // Independent cross-multiplication: R >= 1.5 D + 2.5 S.
                    assert_eq!(after, 2 * reward >= 3 * risk + 5 * spread);
                    assert!(!after || gross_ok);
                    if spread == 0 {
                        assert_eq!(after, gross_ok);
                    }
                    false_accepts += usize::from(gross_ok && !after);
                }
            }
        }
    }
    // Per risk and direction, the gross rule accepts 3 + 13 + 50 sub-hurdle plans.
    assert_eq!(false_accepts, 2 * 4 * (3 + 13 + 50));
}

#[test]
fn ownership_margin_sign_and_independent_veto_dominate_the_entry() {
    let o = entry();
    for i in -100..=100 {
        for veto in [false, true] {
            let card = json!({"symbol":o.symbol,"model":"VOS-1", "margin_of_safety_pct":f64::from(i)/100.0,
                "vetoes":if veto {vec!["accounting"]} else {vec![]}});
            let cards = BTreeMap::from([(o.symbol.clone(), card)]);
            let ctx = RiskEvalContext {
                is_live: true,
                desk_cards: Some(&cards),
                ..Default::default()
            };
            let no_veto = LongTerm
                .entry_veto(&o, fd("100"), fd("1.5"), &ctx)
                .is_none();
            assert_eq!(no_veto, i > 0 && !veto);
        }
    }
}

#[test]
fn tactical_payoff_uses_only_a_fresh_broker_book() {
    use crate::engine::{parse_live_quotes, quote_freshness_tests::apply};
    let mut order = entry();
    order.limit_price = Some(fd("576.42"));
    order.stop_loss_price = Some(fd("566.42"));
    for (stamp, fresh) in [
        ("2026-12-21T15:36:44.424796805Z", true),
        ("2026-12-21T15:36:44.424796804Z", false),
        ("2026-12-21T15:41:44.424796806Z", false),
    ] {
        let (quote, _) = apply(Some(stamp), None);
        let quotes = quote
            .into_iter()
            .map(|q| (order.symbol.clone(), q))
            .collect();
        let book = parse_live_quotes(&quotes);
        let ctx = RiskEvalContext {
            live_quotes: &book,
            ..Default::default()
        };
        // Spread 27.14, risk 10.00: reward must cover 1.5 * 10 + 2.5 * 27.14.
        for (target, expected) in [("659.26", Some("TACTICAL_NET_PAYOFF")), ("659.27", None)] {
            order.take_profit_price = Some(fd(target));
            let veto = ShortTerm.entry_veto(&order, fd("576.42"), fd("1.5"), &ctx);
            assert_eq!(
                veto.map(|v| v.0),
                if fresh {
                    expected
                } else {
                    Some("TACTICAL_SPREAD_UNAVAILABLE")
                }
            );
        }
    }
}

#[test]
fn fresh_broker_quote_cannot_replace_live_ownership_evidence() {
    let order = entry();
    let (_, truth) =
        crate::engine::quote_freshness_tests::apply(Some("2026-12-21T15:36:44.424796805Z"), None);
    let packs = BTreeMap::from([(order.symbol.clone(), truth.unwrap())]);
    for (margin, expected) in [
        (None, Some("LONG_TERM_CARD_CONFLICT")),
        (Some(0.0), Some("LONG_TERM_MARGIN_OF_SAFETY")),
        (Some(0.01), None),
    ] {
        let cards = margin.map(|v| {
            BTreeMap::from([(
                order.symbol.clone(),
                json!({"model":"VOS-1", "margin_of_safety_pct":v}),
            )])
        });
        let ctx = RiskEvalContext {
            is_live: true,
            ground_truth: Some(&packs),
            desk_cards: cards.as_ref(),
            ..Default::default()
        };
        let veto = LongTerm.entry_veto(&order, fd("100"), fd("1.5"), &ctx);
        assert_eq!(veto.map(|v| v.0), expected);
    }
}
