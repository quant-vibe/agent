//! Zero-mock end-to-end tests exercising a real loopback OpenAI `/v1/chat/completions` HTTP
//! server, multi-turn controlled MCP tool calling, Dexter/Stage-A/Mandate/MCP-provenance gates,
//! exact next-open 1x/2x accounting, offline byte-exact transcript replay + tamper detection,
//! multi-trial stochastic dispersion, and `trader_evidence`-compatible paired artifacts.

use crate::ai_client::{build_hardened_openai_client, AiClientConfig};
use crate::artifacts::{write_paired_run_artifacts, PairedProvenanceMeta};
use crate::dataset::DatasetPack;
use crate::execution::run_arm_trial;
use crate::fs_safe::{sha256_hex, verify_sha256_manifest_dir};
use crate::portfolio::resolve_template;
use crate::replay::replay_arm_transcript;
use crate::tests::write_real_frozen_dataset;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use quant_agent::mandate::Mandate;
use serde_json::{json, Value};
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

pub(crate) type HandlerFn = Arc<dyn Fn(Value, usize) -> Value + Send + Sync>;

pub(crate) struct LoopbackOpenAiServer {
    pub(crate) base_url: String,
    pub(crate) captured_requests: Arc<Mutex<Vec<Value>>>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: tokio::task::JoinHandle<()>,
}

impl LoopbackOpenAiServer {
    pub(crate) async fn start(expected_key: &str, handler: HandlerFn) -> Self {
        let listener = TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let captured_srv = Arc::clone(&captured);
        let expected_auth = Arc::new(format!("Bearer {expected_key}"));
        let (tx, mut rx) = oneshot::channel::<()>();

        let join = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    acc = listener.accept() => {
                        let Ok((stream, _)) = acc else { break };
                        let cap = Arc::clone(&captured_srv);
                        let auth = Arc::clone(&expected_auth);
                        let h = Arc::clone(&handler);
                        tokio::spawn(async move {
                            let io = TokioIo::new(stream);
                            let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                                let cap = Arc::clone(&cap);
                                let auth = Arc::clone(&auth);
                                let h = Arc::clone(&h);
                                async move {
                                    let got_auth = req
                                        .headers()
                                        .get(hyper::header::AUTHORIZATION)
                                        .and_then(|v| v.to_str().ok())
                                        .unwrap_or("")
                                        .to_owned();
                                    if got_auth != *auth {
                                        return Ok::<_, hyper::Error>(
                                            Response::builder()
                                                .status(StatusCode::UNAUTHORIZED)
                                                .body(Full::new(Bytes::from_static(b"{\"error\":\"bad key\"}")))
                                                .unwrap(),
                                        );
                                    }
                                    let raw = req.into_body().collect().await.unwrap().to_bytes();
                                    let body: Value = serde_json::from_slice(&raw).unwrap();
                                    let call_idx = {
                                        let mut guard = cap.lock().unwrap();
                                        let idx = guard.len();
                                        guard.push(body.clone());
                                        idx
                                    };
                                    let reply = h(body, call_idx);
                                    let bytes = serde_json::to_vec(&reply).unwrap();
                                    Ok::<_, hyper::Error>(
                                        Response::builder()
                                            .status(StatusCode::OK)
                                            .header(hyper::header::CONTENT_TYPE, "application/json")
                                            .body(Full::new(Bytes::from(bytes)))
                                            .unwrap(),
                                    )
                                }
                            });
                            let _ = http1::Builder::new().serve_connection(io, svc).await;
                        });
                    }
                }
            }
        });

        Self {
            base_url: format!("http://{addr}/v1"),
            captured_requests: captured,
            shutdown_tx: Some(tx),
            join,
        }
    }

    pub(crate) async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.join.await;
    }
}

pub(crate) fn chat_tool_calls_reply(calls: Value) -> Value {
    json!({
        "id": "chatcmpl-tool-turn",
        "model": "gpt-4.1-mini-2026-01",
        "system_fingerprint": "fp_test_controlled_mcp",
        "choices": [{
            "index": 0,
            "finish_reason": "tool_calls",
            "message": {
                "role": "assistant",
                "content": null,
                "tool_calls": calls
            }
        }],
        "usage": { "prompt_tokens": 200, "completion_tokens": 40, "total_tokens": 240 }
    })
}

pub(crate) fn chat_final_json_reply(decision_json: Value) -> Value {
    json!({
        "id": "chatcmpl-final-turn",
        "model": "gpt-4.1-mini-2026-01",
        "system_fingerprint": "fp_test_controlled_mcp",
        "choices": [{
            "index": 0,
            "finish_reason": "stop",
            "message": {
                "role": "assistant",
                "content": decision_json.to_string()
            }
        }],
        "usage": { "prompt_tokens": 350, "completion_tokens": 90, "total_tokens": 440 }
    })
}

pub(crate) fn hold_decision() -> Value {
    json!({
        "orders": [],
        "cited_metrics": {},
        "reviewed_investments": [],
        "thinking_process": ["Stand pat on controlled historical session."]
    })
}

#[tokio::test]
async fn e2e_real_openai_tool_loop_next_open_fills_1x_2x_and_offline_replay() {
    let dir = TempDir::new().unwrap();
    write_real_frozen_dataset(dir.path(), false);
    let pack = Arc::new(DatasetPack::load(dir.path()).unwrap());
    let tpl = resolve_template("system-short-term-alpha").unwrap();

    // Real loopback OpenAI server exercising multi-turn controlled MCP tool calling:
    // Session 1 (as_of 2026-01-05): queries quotes, ground_truth, candlestick, tactical_card, then
    // buys 50 AAPL with valid bracket & exact Dexter citations -> fills at 2026-01-06 open ($100),
    // closes at $104 (+$200 gross on $100k = +0.20%, friction 1x = 10bps * $5000 = $5 = 0.005%).
    // Session 2 (as_of 2026-01-06): queries quotes then holds -> AAPL rises $104 -> $108 (+$200 gross).
    let handler: HandlerFn = Arc::new(|req: Value, _idx: usize| {
        let tools = req["tools"].as_array().unwrap();
        // Prove ONLY ShortTerm's 9 quantvibe_* MCP tools are exposed (zero web search or desk_card).
        assert_eq!(tools.len(), 9);
        assert!(tools.iter().all(|t| t["function"]["name"]
            .as_str()
            .unwrap()
            .starts_with("quantvibe_")));
        assert!(!tools
            .iter()
            .any(|t| t["function"]["name"] == "quantvibe_get_desk_card"));
        assert_eq!(req["temperature"], json!(0.0));
        assert_eq!(req["seed"], json!(42));

        let messages = req["messages"].as_array().unwrap();
        let user_msg: Value =
            serde_json::from_str(messages[1]["content"].as_str().unwrap()).unwrap();
        let as_of = user_msg["as_of_session"].as_str().unwrap();
        // Verify initial user prompt does NOT pre-stuff quotes/ground_truth/desk_cards.
        assert!(user_msg.get("quotes").is_none());
        assert!(user_msg.get("ground_truth").is_none());

        let has_tool_reply = messages.iter().any(|m| m["role"] == "tool");
        if !has_tool_reply {
            if as_of == "2026-01-05" {
                return chat_tool_calls_reply(json!([
                    {
                        "id": "call_q1",
                        "type": "function",
                        "function": { "name": "quantvibe_get_quotes", "arguments": "{\"symbols\":[\"AAPL\"]}" }
                    },
                    {
                        "id": "call_gt1",
                        "type": "function",
                        "function": { "name": "quantvibe_get_ground_truth", "arguments": "{\"symbol\":\"AAPL\"}" }
                    },
                    {
                        "id": "call_c1",
                        "type": "function",
                        "function": { "name": "quantvibe_get_candlestick", "arguments": "{\"symbol\":\"AAPL\"}" }
                    },
                    {
                        "id": "call_tc1",
                        "type": "function",
                        "function": { "name": "quantvibe_get_tactical_card", "arguments": "{\"symbol\":\"AAPL\"}" }
                    }
                ]));
            }
            return chat_tool_calls_reply(json!([
                {
                    "id": "call_q2",
                    "type": "function",
                    "function": { "name": "quantvibe_get_quotes", "arguments": "{\"symbols\":[\"AAPL\"]}" }
                }
            ]));
        }

        // Verify tool responses received from ControlledMcpServer NEVER leak future prices or news!
        for m in messages.iter().filter(|m| m["role"] == "tool") {
            let txt = m["content"].as_str().unwrap();
            assert!(
                !txt.contains("999.5"),
                "future bar leaked into tool payload!"
            );
            if as_of == "2026-01-05" {
                assert!(
                    !txt.contains("FUTURE_SECRET_NEWS_2026_01_06"),
                    "future news leaked into 2026-01-05 tool payload!"
                );
            }
        }

        if as_of == "2026-01-05" {
            chat_final_json_reply(json!({
                "orders": [{
                    "symbol": "AAPL",
                    "asset_type": "EQUITY",
                    "side": "BUY",
                    "order_type": "LIMIT",
                    "order_class": "bracket",
                    "time_in_force": "gtc",
                    "quantity": "50",
                    "limit_price": "100.50",
                    "stop_loss_price": "95.00",
                    "take_profit_price": "115.00",
                    "rationale": "Controlled MCP breakout entry grounded on 2026-01-05 snapshot"
                }],
                "cited_metrics": {
                    "AAPL.spot_price": 100.0,
                    "AAPL.rsi_14": 54.0
                },
                "reviewed_investments": [{
                    "symbol": "AAPL",
                    "action": "BUY",
                    "spot_price": 100.0,
                    "thesis": "Controlled historical MCP breakout."
                }],
                "thinking_process": ["Queried controlled MCP tools as of 2026-01-05."]
            }))
        } else {
            chat_final_json_reply(hold_decision())
        }
    });

    let srv = LoopbackOpenAiServer::start("canary-test-openai-key", handler).await;
    let cfg = AiClientConfig {
        base_url: srv.base_url.clone(),
        model: "gpt-4.1-mini".to_owned(),
        api_key: "canary-test-openai-key".to_owned(),
        temperature: Some(0.0),
        seed: Some(42),
        max_tool_rounds: 6,
        timeout_secs: 30,
    };
    let (client, endpoint) = build_hardened_openai_client(&cfg).await.unwrap();

    let transcript = run_arm_trial(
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

    assert_eq!(srv.captured_requests.lock().unwrap().len(), 4);
    assert_eq!(transcript.approval, "unproven");
    assert!(!transcript.eligible_for_promotion);
    assert_eq!(transcript.sessions.len(), 2);

    // Day 1 (fill 2026-01-06): filled 50 AAPL at 2026-01-06 open = $100.0 (notional $5,000),
    // 1x friction = 10bps * $5,000 = $5.00 (0.00005 of $100k), close = $104 -> +$200 gross (+0.0020).
    let s0 = &transcript.sessions[0];
    assert_eq!(
        s0.approved_orders, 1,
        "expected 1 approved order, rejected={:?}",
        s0.rejected_orders
    );
    assert_eq!(s0.fills.len(), 1);
    assert_eq!(s0.fills[0].fill_price, 100.0);
    assert_eq!(s0.fills[0].trigger, "next_session_open");
    assert!((s0.session.gross_return - 0.0020).abs() < 1e-12);
    assert!((s0.session.friction_cost - 0.00005).abs() < 1e-12);
    assert!((s0.ending_equity_1x_usd - 100_195.0).abs() < 1e-9);
    assert!(s0.dexter_passed);
    assert_eq!(s0.inference.mcp_trace.len(), 4);

    // Day 2 (fill 2026-01-07): held 50 AAPL from $104 -> $108 (+$200 on $100,195), zero friction.
    let s1 = &transcript.sessions[1];
    assert_eq!(s1.fills.len(), 0);
    assert!((s1.session.gross_return - (200.0 / 100_195.0)).abs() < 1e-12);
    assert_eq!(s1.session.friction_cost, 0.0);

    // Benchmark report computes both 1x and 2x stress returns accurately.
    let rep = &transcript.benchmark_report.traders[0];
    assert!(rep.net_compounded_return_pct > rep.stress_2x_compounded_return_pct);

    // Offline deterministic replay must verify 100% byte-exact MCP responses, decisions, & scores!
    let replay = replay_arm_transcript(Arc::clone(&pack), &transcript, &tpl).unwrap();
    assert!(replay.verified);
    assert_eq!(replay.sessions_verified, 2);
    assert_eq!(replay.mcp_tool_calls_verified, 5);
    assert_eq!(replay.approval, "unproven");
    assert!(!replay.eligible_for_promotion);

    // Tamper 1: alter a recorded MCP response_sha256 -> replay fails closed.
    let mut bad_mcp = transcript.clone();
    bad_mcp.sessions[0].inference.mcp_trace[0].response_sha256 = "f".repeat(64);
    assert!(replay_arm_transcript(Arc::clone(&pack), &bad_mcp, &tpl).is_err());

    // Tamper 2: alter a recorded decision_sha256 -> replay fails closed.
    let mut bad_dec = transcript.clone();
    bad_dec.sessions[0].decision_sha256 = "e".repeat(64);
    assert!(replay_arm_transcript(Arc::clone(&pack), &bad_dec, &tpl).is_err());

    srv.shutdown().await;
}

#[tokio::test]
async fn e2e_rejects_unqueried_symbol_dexter_hallucination_and_mandate_veto() {
    let dir = TempDir::new().unwrap();
    write_real_frozen_dataset(dir.path(), true);
    let pack = Arc::new(DatasetPack::load(dir.path()).unwrap());

    // Case A: AI skips MCP tools completely and proposes AAPL from memory -> MCP_PROVENANCE_REQUIRED.
    let srv_a = LoopbackOpenAiServer::start(
        "canary-key-a",
        Arc::new(|_req, _idx| {
            chat_final_json_reply(json!({
                "orders": [{
                    "symbol": "AAPL", "asset_type": "EQUITY", "side": "BUY",
                    "order_type": "LIMIT", "order_class": "bracket", "time_in_force": "gtc",
                    "quantity": "10", "limit_price": "100.5", "stop_loss_price": "95.0", "take_profit_price": "115.0"
                }],
                "cited_metrics": { "AAPL.spot_price": 100.0 },
                "reviewed_investments": [],
                "thinking_process": ["Skipping MCP."]
            }))
        }),
    )
    .await;
    let cfg_a = AiClientConfig {
        base_url: srv_a.base_url.clone(),
        model: "gpt-4.1-mini".to_owned(),
        api_key: "canary-key-a".to_owned(),
        temperature: Some(0.0),
        seed: None,
        max_tool_rounds: 4,
        timeout_secs: 30,
    };
    let (client_a, ep_a) = build_hardened_openai_client(&cfg_a).await.unwrap();
    let st_tpl = resolve_template("system-short-term-alpha").unwrap();
    let tr_a = run_arm_trial(
        &client_a,
        &ep_a,
        &cfg_a,
        Arc::clone(&pack),
        Mandate::ShortTerm,
        &st_tpl,
        100_000.0,
        1,
    )
    .await
    .unwrap();
    assert_eq!(tr_a.sessions[0].approved_orders, 0);
    assert_eq!(tr_a.sessions[0].fills.len(), 0);
    assert_eq!(
        tr_a.sessions[0].rejected_orders[0].code,
        "MCP_PROVENANCE_REQUIRED"
    );
    srv_a.shutdown().await;

    // Case B: AI queries MCP but cites hallucinated spot_price (150.0 vs 100.0) -> DEXTER_GROUNDING_FAILED.
    let srv_b = LoopbackOpenAiServer::start(
        "canary-key-b",
        Arc::new(|req, _idx| {
            let has_tool = req["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["role"] == "tool");
            if !has_tool {
                return chat_tool_calls_reply(json!([{
                    "id": "call_gt",
                    "type": "function",
                    "function": { "name": "quantvibe_get_ground_truth", "arguments": "{\"symbol\":\"AAPL\"}" }
                }]));
            }
            chat_final_json_reply(json!({
                "orders": [{
                    "symbol": "AAPL", "asset_type": "EQUITY", "side": "BUY",
                    "order_type": "LIMIT", "order_class": "bracket", "time_in_force": "gtc",
                    "quantity": "10", "limit_price": "100.5", "stop_loss_price": "95.0", "take_profit_price": "115.0"
                }],
                "cited_metrics": { "AAPL.spot_price": 150.0 },
                "reviewed_investments": [],
                "thinking_process": ["Hallucinated spot."]
            }))
        }),
    )
    .await;
    let cfg_b = AiClientConfig {
        base_url: srv_b.base_url.clone(),
        model: "gpt-4.1-mini".to_owned(),
        api_key: "canary-key-b".to_owned(),
        temperature: Some(0.0),
        seed: None,
        max_tool_rounds: 4,
        timeout_secs: 30,
    };
    let (client_b, ep_b) = build_hardened_openai_client(&cfg_b).await.unwrap();
    let tr_b = run_arm_trial(
        &client_b,
        &ep_b,
        &cfg_b,
        Arc::clone(&pack),
        Mandate::ShortTerm,
        &st_tpl,
        100_000.0,
        1,
    )
    .await
    .unwrap();
    assert!(!tr_b.sessions[0].dexter_passed);
    assert_eq!(tr_b.sessions[0].approved_orders, 0);
    assert_eq!(
        tr_b.sessions[0].rejected_orders[0].code,
        "DEXTER_GROUNDING_FAILED"
    );
    srv_b.shutdown().await;

    // Case C (LongTerm): desk card has verdict=AVOID + veto -> LONG_TERM_DESK_VETO blocks entry!
    let srv_c = LoopbackOpenAiServer::start(
        "canary-key-c",
        Arc::new(|req, _idx| {
            let has_tool = req["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["role"] == "tool");
            if !has_tool {
                return chat_tool_calls_reply(json!([{
                    "id": "call_dc",
                    "type": "function",
                    "function": { "name": "quantvibe_get_desk_card", "arguments": "{\"symbol\":\"AAPL\"}" }
                }]));
            }
            chat_final_json_reply(json!({
                "orders": [{
                    "symbol": "AAPL", "asset_type": "EQUITY", "side": "BUY",
                    "order_type": "LIMIT", "order_class": "bracket", "time_in_force": "gtc",
                    "quantity": "10", "limit_price": "100.5", "stop_loss_price": "95.0", "take_profit_price": "120.0"
                }],
                "cited_metrics": { "AAPL.spot_price": 100.0 },
                "reviewed_investments": [],
                "thinking_process": ["Ignoring value veto."]
            }))
        }),
    )
    .await;
    let cfg_c = AiClientConfig {
        base_url: srv_c.base_url.clone(),
        model: "gpt-4.1-mini".to_owned(),
        api_key: "canary-key-c".to_owned(),
        temperature: Some(0.0),
        seed: None,
        max_tool_rounds: 4,
        timeout_secs: 30,
    };
    let (client_c, ep_c) = build_hardened_openai_client(&cfg_c).await.unwrap();
    let lt_tpl = resolve_template("system-long-term-player").unwrap();
    let tr_c = run_arm_trial(
        &client_c,
        &ep_c,
        &cfg_c,
        Arc::clone(&pack),
        Mandate::LongTerm,
        &lt_tpl,
        100_000.0,
        1,
    )
    .await
    .unwrap();
    assert_eq!(tr_c.sessions[0].approved_orders, 0);
    assert_eq!(
        tr_c.sessions[0].rejected_orders[0].code,
        "LONG_TERM_DESK_VETO"
    );
    srv_c.shutdown().await;
}

#[tokio::test]
async fn e2e_multi_trial_dispersion_and_paired_trader_evidence_bundle() {
    let dir = TempDir::new().unwrap();
    write_real_frozen_dataset(dir.path(), false);
    let pack = Arc::new(DatasetPack::load(dir.path()).unwrap());
    let tpl = resolve_template("system-short-term-alpha").unwrap();

    // Trial 1 buys 50 AAPL; Trial 2 stands pat -> measures real stochastic dispersion!
    let srv = LoopbackOpenAiServer::start(
        "canary-key-disp",
        Arc::new(|req, _idx| {
            let messages = req["messages"].as_array().unwrap();
            let user_msg: Value =
                serde_json::from_str(messages[1]["content"].as_str().unwrap()).unwrap();
            let run_id = user_msg["run_id"].as_str().unwrap();
            let as_of = user_msg["as_of_session"].as_str().unwrap();
            let has_tool = messages.iter().any(|m| m["role"] == "tool");
            if !has_tool {
                return chat_tool_calls_reply(json!([{
                    "id": "call_q",
                    "type": "function",
                    "function": { "name": "quantvibe_get_quotes", "arguments": "{\"symbols\":[\"AAPL\"]}" }
                }]));
            }
            if run_id.ends_with("-t1") && as_of == "2026-01-05" {
                chat_final_json_reply(json!({
                    "orders": [{
                        "symbol": "AAPL", "asset_type": "EQUITY", "side": "BUY",
                        "order_type": "LIMIT", "order_class": "bracket", "time_in_force": "gtc",
                        "quantity": "50", "limit_price": "100.5", "stop_loss_price": "95.0", "take_profit_price": "115.0"
                    }],
                    "cited_metrics": { "AAPL.spot_price": 100.0 },
                    "reviewed_investments": [],
                    "thinking_process": ["Trial 1 entry."]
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
        api_key: "canary-key-disp".to_owned(),
        temperature: Some(0.2),
        seed: Some(100),
        max_tool_rounds: 4,
        timeout_secs: 30,
    };
    let (client, endpoint) = build_hardened_openai_client(&cfg).await.unwrap();

    let t1 = run_arm_trial(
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
    let t2 = run_arm_trial(
        &client,
        &endpoint,
        &cfg,
        Arc::clone(&pack),
        Mandate::ShortTerm,
        &tpl,
        100_000.0,
        2,
    )
    .await
    .unwrap();

    let out_parent = TempDir::new().unwrap();
    let out_dir = out_parent.path().join("paired-run-01");
    let provenance = PairedProvenanceMeta {
        before_source: "1".repeat(64),
        after_source: "2".repeat(64),
        attempted_variants: 1,
        run_id: "run-controlled-01".to_owned(),
        verifier_id: "verifier-alpha".to_owned(),
        workspace_id: "ws-clean-01".to_owned(),
        toolchain: "quantvibe-agent/0.1.0".to_owned(),
        command: "ai_benchmark run-paired --desk short-term-alpha".to_owned(),
    };
    // Divergent multi-trial runs (exact_match_rate = 0.5 < 1.0) MUST retain all trials
    // and withhold study.json/execution.json/before.json/after.json (zero Trial-1 cherry-picking).
    let summary = write_paired_run_artifacts(
        &out_dir,
        &pack,
        &[t2.clone()],
        &[t1.clone(), t2.clone()],
        None,
        Some(&provenance),
    )
    .unwrap();

    assert_eq!(summary.approval, "unproven");
    assert!(!summary.eligible_for_promotion);
    assert!(!summary.trader_evidence_bundle_emitted);
    assert!(summary.caveat.contains("decision_trace_exact_match_rate"));
    assert_eq!(summary.after.trials_completed, 2);
    assert!((summary.after.decision_trace_exact_match_rate - 0.5).abs() < 1e-12);
    assert!(summary.after.net_1x_return_pct.max > summary.after.net_1x_return_pct.min);
    let (_manifest_hash, div_files) = verify_sha256_manifest_dir(&out_dir, "run.sha256").unwrap();
    for expected_file in [
        "summary.json",
        "transcript-before-trial-2.json",
        "transcript-after-trial-1.json",
        "transcript-after-trial-2.json",
    ] {
        assert!(div_files.contains_key(expected_file));
    }
    assert!(!div_files.contains_key("study.json"));
    assert!(!div_files.contains_key("execution.json"));
    assert!(!div_files.contains_key("before.json"));
    assert!(!div_files.contains_key("after.json"));

    // Agreeing multi-trial runs (exact_match_rate == 1.0) emit the full trader_evidence bundle!
    let mut t1_copy = t1.clone();
    t1_copy.trial_index = 2;
    let agreed_dir = out_parent.path().join("paired-run-agreed");
    let agreed = write_paired_run_artifacts(
        &agreed_dir,
        &pack,
        &[t2.clone()],
        &[t1.clone(), t1_copy],
        None,
        Some(&provenance),
    )
    .unwrap();
    assert!(agreed.trader_evidence_bundle_emitted);
    assert!((agreed.after.decision_trace_exact_match_rate - 1.0).abs() < 1e-12);

    let (_manifest_hash, files) = verify_sha256_manifest_dir(&agreed_dir, "run.sha256").unwrap();
    for expected_file in [
        "before.json",
        "after.json",
        "study.json",
        "execution.json",
        "summary.json",
        "transcript-before-trial-2.json",
        "transcript-after-trial-1.json",
        "transcript-after-trial-2.json",
    ] {
        assert!(
            files.contains_key(expected_file),
            "missing emitted file `{expected_file}` in run.sha256"
        );
    }

    let exec_doc: Value =
        serde_json::from_slice(&fs::read(agreed_dir.join("execution.json")).unwrap()).unwrap();
    let study_bytes = fs::read(agreed_dir.join("study.json")).unwrap();
    assert_eq!(exec_doc["study_sha256"], json!(sha256_hex(&study_bytes)));
    assert_eq!(
        exec_doc["inputs_sha256"],
        json!(pack.dataset_manifest_sha256)
    );

    // Refuses to clobber existing output directory.
    assert!(write_paired_run_artifacts(
        &agreed_dir,
        &pack,
        &[t2.clone()],
        &[t1.clone()],
        None,
        Some(&provenance),
    )
    .is_err());

    srv.shutdown().await;
}

#[tokio::test]
async fn e2e_short_term_spread_payoff_veto() {
    let dir = TempDir::new().unwrap();
    write_real_frozen_dataset(dir.path(), false);
    let pack = Arc::new(DatasetPack::load(dir.path()).unwrap());
    let st_tpl = resolve_template("system-short-term-alpha").unwrap();

    // Case D: ShortTerm entry whose gross RR is 1.505 (limit=100.00, stop=99.80, target=100.301)
    // passes gross 1.5:1 but FAILS after 0.10 quoted spread:
    // net_reward = 0.301 - 0.10 = 0.201 < 1.5 * (0.20 + 0.10) = 0.45 -> TACTICAL_NET_PAYOFF!
    let srv_payoff = LoopbackOpenAiServer::start(
        "canary-key-payoff",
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
            chat_final_json_reply(json!({
                "orders": [{
                    "symbol": "AAPL", "asset_type": "EQUITY", "side": "BUY",
                    "order_type": "LIMIT", "order_class": "bracket", "time_in_force": "gtc",
                    "quantity": "10", "limit_price": "100.00", "stop_loss_price": "99.80", "take_profit_price": "100.31"
                }],
                "cited_metrics": { "AAPL.spot_price": 100.0 },
                "reviewed_investments": [],
                "thinking_process": ["Tight target failing spread-adjusted hurdle."]
            }))
        }),
    )
    .await;
    let cfg_p = AiClientConfig {
        base_url: srv_payoff.base_url.clone(),
        model: "gpt-4.1-mini".to_owned(),
        api_key: "canary-key-payoff".to_owned(),
        temperature: Some(0.0),
        seed: Some(1),
        max_tool_rounds: 4,
        timeout_secs: 30,
    };
    let (client_p, ep_p) = build_hardened_openai_client(&cfg_p).await.unwrap();
    let tr_p = run_arm_trial(
        &client_p,
        &ep_p,
        &cfg_p,
        Arc::clone(&pack),
        Mandate::ShortTerm,
        &st_tpl,
        100_000.0,
        1,
    )
    .await
    .unwrap();
    assert_eq!(tr_p.sessions[0].approved_orders, 0);
    assert_eq!(
        tr_p.sessions[0].rejected_orders[0].code,
        "TACTICAL_NET_PAYOFF"
    );
    srv_payoff.shutdown().await;
}
