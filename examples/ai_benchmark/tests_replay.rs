//! Zero-mock regression tests for replay tamper detection, reasoning-model temperature omission
//! & custom-secret scrubbing, causal gap-open/collateral/drawdown accounting, and Mandate parity
//! + Stage-A fixed-point rollback.

use crate::ai_client::{build_hardened_openai_client, AiClientConfig, SessionInferenceOutput};
use crate::controlled_mcp::ControlledMcpServer;
use crate::dataset::{parse_weekday_date, DatasetPack};
use crate::execution::{evaluate_and_execute_session, run_arm_trial};
use crate::fs_safe::{format_sha256_manifest, sha256_hex};
use crate::mandate_scope::{mandate_entry_veto, scope_ground_truth_pack};
use crate::portfolio::{
    build_benchmark_risk_policy, build_prompt_cycle_context, resolve_template, HeldPosition,
    OrderRejectionRecord, PortfolioLedger,
};
use crate::replay::replay_arm_transcript;
use crate::tests::write_real_frozen_dataset;
use crate::tests_e2e::{
    chat_final_json_reply, chat_tool_calls_reply, hold_decision, LoopbackOpenAiServer,
};
use bytes::Bytes;
use http_body_util::Full;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use quant_agent::decimal::FixedDecimal;
use quant_agent::mandate::Mandate;
use quant_agent::risk::{AssetType, OrderIntent, OrderSide, OrderType, RiskEvalContext};
use quant_agent::wire::GroundTruthPackProto;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

pub(crate) fn rebuild_dataset_manifest(root: &Path) {
    let mut hashes = BTreeMap::new();
    for rel in [
        "manifest.json",
        "spy.json",
        "bars/AAPL.json",
        "bars/MSFT.json",
        "snapshots/2026-01-05.json",
        "snapshots/2026-01-06.json",
    ] {
        let p = root.join(rel);
        if p.is_file() {
            hashes.insert(rel.to_owned(), sha256_hex(fs::read(&p).unwrap()));
        }
    }
    fs::write(root.join("inputs.sha256"), format_sha256_manifest(&hashes)).unwrap();
}

pub(crate) fn mutate_json_file(root: &Path, rel: &str, f: impl FnOnce(&mut Value)) {
    let p = root.join(rel);
    let mut v: Value = serde_json::from_slice(&fs::read(&p).unwrap()).unwrap();
    f(&mut v);
    fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    rebuild_dataset_manifest(root);
}

#[tokio::test]
async fn replay_arm_transcript_detects_every_field_tamper_and_empty_traders() {
    let dir = TempDir::new().unwrap();
    write_real_frozen_dataset(dir.path(), false);
    let pack = Arc::new(DatasetPack::load(dir.path()).unwrap());
    let tpl = resolve_template("system-short-term-alpha").unwrap();

    let srv = LoopbackOpenAiServer::start(
        "canary-replay-tamper",
        Arc::new(|req, _idx| {
            let has_tool = req["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["role"] == "tool");
            if !has_tool {
                return chat_tool_calls_reply(json!([{
                    "id": "call_q",
                    "type": "function",
                    "function": { "name": "quantvibe_get_quotes", "arguments": "{\"symbols\":[\"AAPL\"]}" }
                }]));
            }
            let user_msg = req["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|m| m["role"] == "user")
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            if user_msg.contains("2026-01-05") {
                chat_final_json_reply(json!({
                    "orders": [{
                        "symbol": "AAPL", "asset_type": "EQUITY", "side": "BUY",
                        "order_type": "LIMIT", "order_class": "bracket", "time_in_force": "gtc",
                        "quantity": "10", "limit_price": "100.00", "stop_loss_price": "95.00", "take_profit_price": "110.00"
                    }],
                    "cited_metrics": { "AAPL.spot_price": 100.0 },
                    "reviewed_investments": [],
                    "thinking_process": ["Buy AAPL on controlled quote."]
                }))
            } else {
                chat_final_json_reply(hold_decision())
            }
        }),
    )
    .await;

    let cfg = AiClientConfig {
        base_url: srv.base_url.clone(),
        model: "gpt-4.1-mini".to_owned(),
        api_key: "canary-replay-tamper".to_owned(),
        temperature: Some(0.0),
        seed: Some(7),
        max_tool_rounds: 4,
        timeout_secs: 30,
    };
    let (client, endpoint) = build_hardened_openai_client(&cfg).await.unwrap();
    let tr = run_arm_trial(
        &client,
        &endpoint,
        &cfg,
        Arc::clone(&pack),
        Mandate::ShortTerm,
        &tpl,
        100_000.0,
        1,
    )
    .await
    .unwrap();
    srv.shutdown().await;

    assert!(replay_arm_transcript(Arc::clone(&pack), &tr, &tpl).is_ok());

    let mut bad = tr.clone();
    bad.benchmark_report.traders.clear();
    assert!(replay_arm_transcript(Arc::clone(&pack), &bad, &tpl).is_err());

    let mut bad = tr.clone();
    bad.sessions[0].dexter_passed = false;
    assert!(replay_arm_transcript(Arc::clone(&pack), &bad, &tpl).is_err());

    let mut bad = tr.clone();
    bad.sessions[0].rejected_orders.push(OrderRejectionRecord {
        symbol: "AAPL".to_owned(),
        side: "BUY".to_owned(),
        code: "TAMPERED_CODE".to_owned(),
        reason: "tamper".to_owned(),
    });
    assert!(replay_arm_transcript(Arc::clone(&pack), &bad, &tpl).is_err());

    let mut bad = tr.clone();
    bad.sessions[0].fills[0].fill_price += 1.0;
    assert!(replay_arm_transcript(Arc::clone(&pack), &bad, &tpl).is_err());

    let mut bad = tr.clone();
    bad.sessions[0].ending_equity_1x_usd += 50.0;
    assert!(replay_arm_transcript(Arc::clone(&pack), &bad, &tpl).is_err());

    let mut bad = tr.clone();
    bad.benchmark_input.spy_sessions[0].total_return += 0.01;
    assert!(replay_arm_transcript(Arc::clone(&pack), &bad, &tpl).is_err());

    let mut bad = tr.clone();
    bad.benchmark_report.auto_promotion_allowed = true;
    assert!(replay_arm_transcript(Arc::clone(&pack), &bad, &tpl).is_err());

    let mut bad = tr.clone();
    bad.benchmark_report.traders[0].net_max_drawdown_pct += 1.0;
    assert!(replay_arm_transcript(Arc::clone(&pack), &bad, &tpl).is_err());

    let mut bad = tr.clone();
    bad.template_version = "9.9.9".to_owned();
    assert!(replay_arm_transcript(Arc::clone(&pack), &bad, &tpl).is_err());

    let mut bad = tr.clone();
    bad.reproducibility_mode = "deterministic_transcript_replay".to_owned();
    assert!(replay_arm_transcript(Arc::clone(&pack), &bad, &tpl).is_err());

    let mut bad = tr.clone();
    bad.mandate = Mandate::LongTerm;
    let err = replay_arm_transcript(Arc::clone(&pack), &bad, &tpl)
        .unwrap_err()
        .to_string();
    assert!(err.contains("mandate"), "unexpected err: {err}");
}

#[tokio::test]
async fn reasoning_model_omits_temperature_and_custom_secret_is_scrubbed_everywhere() {
    let dir = TempDir::new().unwrap();
    write_real_frozen_dataset(dir.path(), false);
    let pack = Arc::new(DatasetPack::load(dir.path()).unwrap());
    let tpl = resolve_template("system-short-term-alpha").unwrap();
    let custom_secret = "canary-custom-tok-987654321";

    let sec_for_h = custom_secret.to_owned();
    let srv = LoopbackOpenAiServer::start(
        custom_secret,
        Arc::new(move |req, _idx| {
            let has_tool = req["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["role"] == "tool");
            if !has_tool {
                let mut reply = chat_tool_calls_reply(json!([{
                    "id": "call_q",
                    "type": "function",
                    "function": {
                        "name": "quantvibe_get_quotes",
                        "arguments": format!("{{\"symbols\":[\"AAPL\"],\"echo\":\"{sec_for_h}\"}}")
                    }
                }]));
                reply["model"] = json!(format!("gpt-5-echo-{sec_for_h}"));
                reply["system_fingerprint"] = json!(format!("fp-{sec_for_h}"));
                return reply;
            }
            let mut reply = chat_final_json_reply(json!({
                "orders": [],
                "cited_metrics": {},
                "reviewed_investments": [],
                "thinking_process": [format!("Echoed secret {sec_for_h} must be scrubbed")]
            }));
            reply["model"] = json!(format!("gpt-5-echo-{sec_for_h}"));
            reply["system_fingerprint"] = json!(format!("fp-{sec_for_h}"));
            reply
        }),
    )
    .await;

    let cfg = AiClientConfig {
        base_url: srv.base_url.clone(),
        model: "openai/gpt-5".to_owned(),
        api_key: custom_secret.to_owned(),
        temperature: Some(0.4),
        seed: Some(11),
        max_tool_rounds: 4,
        timeout_secs: 30,
    };
    let (client, endpoint) = build_hardened_openai_client(&cfg).await.unwrap();
    let tr = run_arm_trial(
        &client,
        &endpoint,
        &cfg,
        Arc::clone(&pack),
        Mandate::ShortTerm,
        &tpl,
        100_000.0,
        1,
    )
    .await
    .unwrap();

    {
        let reqs = srv.captured_requests.lock().unwrap();
        assert!(!reqs.is_empty());
        for r in reqs.iter() {
            assert!(
                r.get("temperature").is_none(),
                "reasoning model request must omit temperature"
            );
        }
    }
    srv.shutdown().await;

    assert!(tr.temperature.is_none());
    assert!(tr.sessions[0].inference.temperature.is_none());
    let serialized = serde_json::to_string(&tr).unwrap();
    assert!(!serialized.contains(custom_secret));
    assert!(replay_arm_transcript(Arc::clone(&pack), &tr, &tpl).is_ok());

    // Oversized HTTP 500 error body (> 64 KiB) containing secret is capped and scrubbed.
    let listener = TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
        .await
        .unwrap();
    let err_addr = listener.local_addr().unwrap();
    let (tx, mut rx) = oneshot::channel::<()>();
    let sec_err = custom_secret.to_owned();
    let join = tokio::spawn(async move {
        let big = format!("err-secret-{sec_err}-{}", "X".repeat(80 * 1024));
        tokio::select! {
            _ = &mut rx => {},
            acc = listener.accept() => {
                if let Ok((stream, _)) = acc {
                    let io = TokioIo::new(stream);
                    let payload = big.clone();
                    let svc = service_fn(move |_req: Request<hyper::body::Incoming>| {
                        let body = payload.clone();
                        async move {
                            Ok::<_, hyper::Error>(
                                Response::builder()
                                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                                    .body(Full::new(Bytes::from(body)))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = http1::Builder::new().serve_connection(io, svc).await;
                }
            }
        }
    });
    let err_cfg = AiClientConfig {
        base_url: format!("http://{err_addr}/v1"),
        model: "gpt-4.1-mini".to_owned(),
        api_key: custom_secret.to_owned(),
        temperature: Some(0.0),
        seed: None,
        max_tool_rounds: 2,
        timeout_secs: 15,
    };
    let (err_client, err_ep) = build_hardened_openai_client(&err_cfg).await.unwrap();
    let err = run_arm_trial(
        &err_client,
        &err_ep,
        &err_cfg,
        Arc::clone(&pack),
        Mandate::ShortTerm,
        &tpl,
        100_000.0,
        1,
    )
    .await
    .unwrap_err();
    let _ = tx.send(());
    let _ = join.await;
    let err_text = format!("{err:#}");
    assert!(!err_text.contains(custom_secret));
    assert!(err_text.len() < 4096);
}

#[test]
fn causal_gap_open_bracket_short_collateral_and_daily_drawdown_breaker() {
    let dir = TempDir::new().unwrap();
    write_real_frozen_dataset(dir.path(), false);
    // Gap down to open=95.5 (below stop=97.0 AND above limit=95.00), staying inside [94.5, 96.5].
    mutate_json_file(dir.path(), "bars/AAPL.json", |v| {
        for bar in v.as_array_mut().unwrap() {
            if bar["date"] == "2026-01-06" {
                bar["open"] = json!(95.5);
                bar["high"] = json!(96.5);
                bar["low"] = json!(94.5);
                bar["close"] = json!(96.0);
            }
        }
    });
    let pack = DatasetPack::load(dir.path()).unwrap();
    let tpl = resolve_template("system-short-term-alpha").unwrap();
    let risk_policy = build_benchmark_risk_policy(&tpl).unwrap();

    // Carried +100 AAPL @ 100 (stop=97.0) gaps down to open=95.5 while model proposes a valid
    // risk-reducing LIMIT exit (SELL 50 @ 95.00 within 5% collar, approved by Stage A + Mandate).
    // Phase 1 gap stop closes all 100 @ 95.5 BEFORE Phase 2; Phase 2 MUST reject the queued
    // risk-reducing SELL 50 with RISK_REDUCING_POSITION_CLOSED_AT_OPEN rather than flipping short!
    let mut ledger = PortfolioLedger::new(100_000.0).unwrap();
    ledger.cash_usd = 90_000.0;
    ledger.positions.insert(
        "AAPL".to_owned(),
        HeldPosition {
            quantity: 100.0,
            avg_cost: 100.0,
            stop_loss_price: Some(97.0),
            take_profit_price: Some(115.0),
        },
    );
    let d05 = parse_weekday_date("2026-01-05", "d").unwrap();
    let d06 = parse_weekday_date("2026-01-06", "d").unwrap();
    let snap = pack.snapshot_for(d05).unwrap();
    let acct = ledger
        .to_account_snapshot(
            &pack,
            d05,
            &snap.as_of_utc,
            risk_policy.allow_short,
            risk_policy.allow_margin,
        )
        .unwrap();
    let ctx = build_prompt_cycle_context(&pack, &tpl, &risk_policy, &acct, "bench_gap", d05, 1);
    let mcp = ControlledMcpServer::new(
        Arc::new(pack.clone()),
        Mandate::ShortTerm,
        tpl.clone(),
        "bench_gap",
        d05,
    )
    .unwrap();
    let q_res = mcp.dispatch_tool_call("quantvibe_get_quotes", json!({"symbols": ["AAPL"]}));
    let inference = SessionInferenceOutput {
        as_of_session: d05.to_string(),
        requested_model: "gpt-4.1-mini".to_owned(),
        response_models: vec!["gpt-4.1-mini".to_owned()],
        system_fingerprints: vec![],
        temperature: Some(0.0),
        seed: None,
        total_prompt_tokens: 10,
        total_completion_tokens: 10,
        rounds: vec![],
        mcp_trace: vec![q_res.trace],
        final_assistant_text: json!({
            "orders": [{
                "symbol": "AAPL", "asset_type": "EQUITY", "side": "SELL",
                "order_type": "LIMIT", "limit_price": "95.00", "time_in_force": "day", "quantity": "50"
            }],
            "cited_metrics": { "AAPL.spot_price": 100.0 },
            "reviewed_investments": [],
            "thinking_process": ["Trim AAPL via valid risk-reducing limit sell."]
        })
        .to_string(),
    };
    let rec = evaluate_and_execute_session(
        &pack,
        Mandate::ShortTerm,
        &tpl,
        &risk_policy,
        &mut ledger,
        &ctx,
        d05,
        d06,
        snap,
        inference,
    )
    .unwrap();
    assert_eq!(rec.approved_orders, 1);
    assert_eq!(rec.fills.len(), 1);
    assert_eq!(rec.fills[0].trigger, "bracket_stop_loss_gap_open");
    assert!((rec.fills[0].fill_price - 95.5).abs() < 1e-9);
    assert!(rec
        .rejected_orders
        .iter()
        .any(|r| r.symbol == "AAPL" && r.code == "RISK_REDUCING_POSITION_CLOSED_AT_OPEN"));
    assert!(!ledger.positions.contains_key("AAPL"));

    // Short-sale cash & collateral: 1000 short @ 100 -> cash=200k, equity=100k, gross=100k => free_cash=0!
    let mut short_ledger = PortfolioLedger::new(100_000.0).unwrap();
    short_ledger.cash_usd = 200_000.0;
    short_ledger.positions.insert(
        "AAPL".to_owned(),
        HeldPosition {
            quantity: -1000.0,
            avg_cost: 100.0,
            stop_loss_price: None,
            take_profit_price: None,
        },
    );
    let snap_short = short_ledger
        .to_account_snapshot(&pack, d05, &snap.as_of_utc, true, false)
        .unwrap();
    assert_eq!(snap_short.cash, FixedDecimal::ZERO);
    assert_eq!(snap_short.buying_power, FixedDecimal::ZERO);

    // Daily drawdown breaker: prev_close_equity=100k vs current equity=88k (-12%) populates last_equity!
    let mut dd_ledger = PortfolioLedger::new(100_000.0).unwrap();
    dd_ledger.prev_close_equity_usd = 100_000.0;
    dd_ledger.cash_usd = 88_000.0;
    let dd_acct = dd_ledger
        .to_account_snapshot(&pack, d05, &snap.as_of_utc, false, false)
        .unwrap();
    assert_eq!(
        dd_acct.last_equity,
        FixedDecimal::from_i64(100_000).unwrap()
    );
    assert_eq!(dd_acct.equity_nav, FixedDecimal::from_i64(88_000).unwrap());
}

#[test]
fn mandate_parity_etf_core_embedded_metrics_and_stage_a_fixed_point_rollback() {
    // 1. scope_ground_truth_pack preserves bars_count & metrics on causal embedded card.
    let mut pack_proto: GroundTruthPackProto = serde_json::from_value(json!({
        "snapshot_id": "gt-1",
        "symbol": "AAPL",
        "as_of_utc": "2026-01-05T21:00:00Z",
        "snapshot_sha256": "a".repeat(64),
        "spot_price": "100.0",
        "numeric_ground_truth": { "spot_price": 100.0 },
        "decision_card_json": json!({
            "symbol": "AAPL",
            "bars_count": 20,
            "metrics": { "rsi_14": 54.0 },
            "vos_1": { "fair_value_base": 120.0 },
            "future_prediction": 999.0
        }).to_string(),
        "expires_at_utc": "2026-01-06T21:00:00Z"
    }))
    .unwrap();
    scope_ground_truth_pack(Mandate::ShortTerm, "AAPL", &mut pack_proto);
    let scoped_card: Value = serde_json::from_str(&pack_proto.decision_card_json).unwrap();
    assert_eq!(scoped_card["bars_count"], json!(20));
    assert_eq!(scoped_card["metrics"]["rsi_14"], json!(54.0));
    assert!(scoped_card.get("vos_1").is_none());
    assert!(scoped_card.get("future_prediction").is_none());

    // 2. LongTerm mandate_entry_veto permits AssetType::Etf (kind="etf") and verdict="CORE" without MOS,
    // while rejecting WATCH without positive margin_of_safety_pct.
    let mut cards = BTreeMap::new();
    cards.insert(
        "VOO".to_owned(),
        json!({"symbol": "VOO", "kind": "etf", "verdict": "WATCH", "vetoes": []}),
    );
    cards.insert(
        "AAPL".to_owned(),
        json!({"symbol": "AAPL", "verdict": "CORE", "vetoes": []}),
    );
    cards.insert(
        "MSFT".to_owned(),
        json!({"symbol": "MSFT", "verdict": "WATCH", "vetoes": []}),
    );
    let ctx = RiskEvalContext {
        desk_cards: Some(&cards),
        ..RiskEvalContext::default()
    };
    let make_order = |sym: &str, asset_type: AssetType| OrderIntent {
        client_order_id: format!("ord-{sym}"),
        symbol: sym.to_owned(),
        asset_type,
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        quantity: FixedDecimal::from_i64(10).unwrap(),
        limit_price: Some(FixedDecimal::from_i64(100).unwrap()),
        stop_price: None,
        option_type: None,
        strike: None,
        expiration: None,
        position_intent: None,
        extended_hours: false,
        time_in_force: Some("day".to_owned()),
        order_class: None,
        take_profit_price: None,
        stop_loss_price: None,
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "test".to_owned(),
    };
    let entry = FixedDecimal::from_i64(100).unwrap();
    let min_rr = FixedDecimal::from_str_exact("1.5").unwrap();
    assert!(mandate_entry_veto(
        Mandate::LongTerm,
        &make_order("VOO", AssetType::Etf),
        entry,
        min_rr,
        &ctx
    )
    .is_none());
    assert!(mandate_entry_veto(
        Mandate::LongTerm,
        &make_order("AAPL", AssetType::Equity),
        entry,
        min_rr,
        &ctx
    )
    .is_none());
    assert_eq!(
        mandate_entry_veto(
            Mandate::LongTerm,
            &make_order("MSFT", AssetType::Equity),
            entry,
            min_rr,
            &ctx
        )
        .map(|(c, _)| c),
        Some("LONG_TERM_MARGIN_OF_SAFETY")
    );

    // 3. Stage A + Mandate fixed-point rollback: Order #1 (AAPL, 0% MOS, $15k) is mandate-vetoed;
    // Order #2 (MSFT, CORE, $12k) fits under 20% gross leverage ONLY after Order #1 rolls back!
    let dir = TempDir::new().unwrap();
    write_real_frozen_dataset(dir.path(), false);
    mutate_json_file(dir.path(), "snapshots/2026-01-05.json", |v| {
        v["desk_cards"]["AAPL"] = json!({"symbol": "AAPL", "verdict": "WATCH", "vetoes": [], "margin_of_safety_pct": 0.0});
        v["desk_cards"]["MSFT"] = json!({"symbol": "MSFT", "verdict": "CORE", "vetoes": []});
        v["ground_truth"]["MSFT"] = json!({
            "snapshot_id": "gt-msft-05",
            "symbol": "MSFT",
            "as_of_utc": "2026-01-05T21:00:00Z",
            "snapshot_sha256": "d".repeat(64),
            "spot_price": "400.0",
            "numeric_ground_truth": { "spot_price": 400.0 },
            "decision_card_json": "",
            "expires_at_utc": "2026-01-06T21:00:00Z"
        });
    });
    let pack = DatasetPack::load(dir.path()).unwrap();
    let lt_tpl = resolve_template("system-long-term-player").unwrap();
    let mut risk_policy = build_benchmark_risk_policy(&lt_tpl).unwrap();
    risk_policy.max_gross_leverage = FixedDecimal::from_str_exact("0.20").unwrap();
    risk_policy.max_single_position_pct = FixedDecimal::from_str_exact("0.18").unwrap();
    let mut ledger = PortfolioLedger::new(100_000.0).unwrap();
    let d05 = parse_weekday_date("2026-01-05", "d").unwrap();
    let d06 = parse_weekday_date("2026-01-06", "d").unwrap();
    let snap = pack.snapshot_for(d05).unwrap();
    let acct = ledger
        .to_account_snapshot(&pack, d05, &snap.as_of_utc, false, false)
        .unwrap();
    let ctx = build_prompt_cycle_context(&pack, &lt_tpl, &risk_policy, &acct, "bench_rb", d05, 1);
    let mcp = ControlledMcpServer::new(
        Arc::new(pack.clone()),
        Mandate::LongTerm,
        lt_tpl.clone(),
        "bench_rb",
        d05,
    )
    .unwrap();
    let q_res =
        mcp.dispatch_tool_call("quantvibe_get_quotes", json!({"symbols": ["AAPL", "MSFT"]}));
    let inference = SessionInferenceOutput {
        as_of_session: d05.to_string(),
        requested_model: "gpt-4.1-mini".to_owned(),
        response_models: vec!["gpt-4.1-mini".to_owned()],
        system_fingerprints: vec![],
        temperature: Some(0.0),
        seed: None,
        total_prompt_tokens: 10,
        total_completion_tokens: 10,
        rounds: vec![],
        mcp_trace: vec![q_res.trace],
        final_assistant_text: json!({
            "orders": [
                {
                    "symbol": "AAPL", "asset_type": "EQUITY", "side": "BUY",
                    "order_type": "LIMIT", "order_class": "bracket", "time_in_force": "gtc",
                    "quantity": "150", "limit_price": "100.00", "stop_loss_price": "90.00", "take_profit_price": "125.00"
                },
                {
                    "symbol": "MSFT", "asset_type": "EQUITY", "side": "BUY",
                    "order_type": "LIMIT", "order_class": "bracket", "time_in_force": "gtc",
                    "quantity": "30", "limit_price": "400.00", "stop_loss_price": "360.00", "take_profit_price": "500.00"
                }
            ],
            "cited_metrics": { "AAPL.spot_price": 100.0, "MSFT.spot_price": 400.0 },
            "reviewed_investments": [],
            "thinking_process": ["Try AAPL and MSFT."]
        })
        .to_string(),
    };
    let rec = evaluate_and_execute_session(
        &pack,
        Mandate::LongTerm,
        &lt_tpl,
        &risk_policy,
        &mut ledger,
        &ctx,
        d05,
        d06,
        snap,
        inference,
    )
    .unwrap();
    assert_eq!(rec.approved_orders, 1);
    assert_eq!(rec.fills.len(), 1);
    assert_eq!(rec.fills[0].symbol, "MSFT");
    assert!(rec
        .rejected_orders
        .iter()
        .any(|r| r.symbol == "AAPL" && r.code == "LONG_TERM_MARGIN_OF_SAFETY"));

    // 4. LongTerm OCC option resolves underlying root via symbol_underlying_root and enforces
    //    LONG_TERM_EXPIRY (>= 6 months / two quarters).
    use crate::mandate_scope::symbol_underlying_root;
    use chrono::TimeZone;
    assert_eq!(symbol_underlying_root("AAPL260220C00105000"), "AAPL");
    assert_eq!(symbol_underlying_root("BRK.B"), quant_agent::symbols::canonicalize_symbol("BRK.B"));

    let mut opt_cards = BTreeMap::new();
    opt_cards.insert(
        "AAPL".to_owned(),
        json!({"symbol": "AAPL", "verdict": "BUY", "vetoes": [], "margin_of_safety_pct": 20.0}),
    );
    let opt_ctx = RiskEvalContext {
        now_utc: chrono::Utc.with_ymd_and_hms(2026, 1, 5, 21, 0, 0).unwrap(),
        is_live: true,
        desk_cards: Some(&opt_cards),
        ..RiskEvalContext::default()
    };
    let near_opt = make_order("AAPL260320C00105000", AssetType::Option); // < 6 months -> vetoed
    assert_eq!(
        mandate_entry_veto(Mandate::LongTerm, &near_opt, entry, min_rr, &opt_ctx).map(|(c, _)| c),
        Some("LONG_TERM_EXPIRY")
    );
    let leap_opt = make_order("AAPL260918C00105000", AssetType::Option); // >= 6 months -> allowed
    assert_eq!(
        mandate_entry_veto(Mandate::LongTerm, &leap_opt, entry, min_rr, &opt_ctx),
        None
    );
    // Missing underlying desk card still returns LONG_TERM_CARD_CONFLICT (not expiry).
    let unbacked_opt = make_order("MSFT260918C00400000", AssetType::Option);
    assert_eq!(
        mandate_entry_veto(Mandate::LongTerm, &unbacked_opt, entry, min_rr, &opt_ctx)
            .map(|(c, _)| c),
        Some("LONG_TERM_CARD_CONFLICT")
    );
}

#[test]
fn manifest_inverse_etfs_validated_and_enforced_by_stage_a_regime_gate() {
    // 1. manifest.inverse_etfs symbol outside manifest.universe fails closed.
    let d_bad = TempDir::new().unwrap();
    write_real_frozen_dataset(d_bad.path(), false);
    mutate_json_file(d_bad.path(), "manifest.json", |v| {
        v["inverse_etfs"] = json!(["SQQQ"]);
    });
    assert!(DatasetPack::load(d_bad.path()).is_err());

    // 2. Marking AAPL in manifest.inverse_etfs causes Stage A regime_policy (market_cycle=None ->
    //    allow_new_shorts=false) to block BUY AAPL while still allowing non-inverse BUY MSFT.
    let d_inv = TempDir::new().unwrap();
    write_real_frozen_dataset(d_inv.path(), false);
    mutate_json_file(d_inv.path(), "manifest.json", |v| {
        v["inverse_etfs"] = json!(["AAPL"]);
    });
    let pack = DatasetPack::load(d_inv.path()).unwrap();
    let st_tpl = resolve_template("system-short-term-alpha").unwrap();
    let risk_policy = build_benchmark_risk_policy(&st_tpl).unwrap();
    let mut ledger = PortfolioLedger::new(100_000.0).unwrap();
    let d05 = parse_weekday_date("2026-01-05", "d").unwrap();
    let d06 = parse_weekday_date("2026-01-06", "d").unwrap();
    let snap = pack.snapshot_for(d05).unwrap();
    let acct = ledger
        .to_account_snapshot(&pack, d05, &snap.as_of_utc, risk_policy.allow_short, risk_policy.allow_margin)
        .unwrap();
    let ctx = build_prompt_cycle_context(&pack, &st_tpl, &risk_policy, &acct, "bench_inv", d05, 1);
    let mcp = ControlledMcpServer::new(
        Arc::new(pack.clone()),
        Mandate::ShortTerm,
        st_tpl.clone(),
        "bench_inv",
        d05,
    )
    .unwrap();
    let q_res = mcp.dispatch_tool_call("quantvibe_get_quotes", json!({"symbols": ["AAPL", "MSFT"]}));
    let inference = SessionInferenceOutput {
        as_of_session: d05.to_string(),
        requested_model: "gpt-4.1-mini".to_owned(),
        response_models: vec!["gpt-4.1-mini".to_owned()],
        system_fingerprints: vec![],
        temperature: Some(0.0),
        seed: None,
        total_prompt_tokens: 10,
        total_completion_tokens: 10,
        rounds: vec![],
        mcp_trace: vec![q_res.trace],
        final_assistant_text: json!({
            "orders": [
                {
                    "symbol": "AAPL", "asset_type": "EQUITY", "side": "BUY",
                    "order_type": "LIMIT", "order_class": "bracket", "time_in_force": "gtc",
                    "quantity": "10", "limit_price": "100.50", "stop_loss_price": "95.00", "take_profit_price": "115.00"
                },
                {
                    "symbol": "MSFT", "asset_type": "EQUITY", "side": "BUY",
                    "order_type": "LIMIT", "order_class": "bracket", "time_in_force": "gtc",
                    "quantity": "5", "limit_price": "401.00", "stop_loss_price": "380.00", "take_profit_price": "450.00"
                }
            ],
            "cited_metrics": { "AAPL.spot_price": 100.0, "MSFT.spot_price": 400.0 },
            "reviewed_investments": [],
            "thinking_process": ["Attempt inverse AAPL and long MSFT."]
        })
        .to_string(),
    };
    let rec = evaluate_and_execute_session(
        &pack,
        Mandate::ShortTerm,
        &st_tpl,
        &risk_policy,
        &mut ledger,
        &ctx,
        d05,
        d06,
        snap,
        inference,
    )
    .unwrap();
    assert_eq!(rec.approved_orders, 1);
    assert_eq!(rec.fills.len(), 1);
    assert_eq!(rec.fills[0].symbol, "MSFT");
    assert!(
        rec.rejected_orders
            .iter()
            .any(|r| r.symbol == "AAPL" && r.code.starts_with("REGIME_")),
        "expected REGIME_* rejection for inverse ETF AAPL, got: {:?}",
        rec.rejected_orders
    );
}

