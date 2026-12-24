use agent_swarm_proto::pb;
use async_trait::async_trait;
use chrono::{Duration as ChronoDuration, Utc};
use prost::Message;
use quant_agent::adapters::agent_swarm::{AgentSwarmAdapter, SwarmAdapterMode, SwarmHarness};
use quant_agent::adapters::codex::{build_codex_prompt, CodexCliAdapter};
use quant_agent::adapters::deterministic::DeterministicAdapter;
use quant_agent::adapters::mcp_external::McpExternalAdapter;
use quant_agent::adapters::openai::OpenAiCompatibleAdapter;
use quant_agent::adapters::{
    extract_quote_price, parse_adapter_decision_json, AdapterError, CycleContext, DecisionAdapter,
};
use quant_agent::broker::OpenOrder;
use quant_agent::config::{AdapterKind, AgentConfig, UploadPolicy};
use quant_agent::crowdsource_report::{
    request_tlsn_proof_if_configured, run_personalized_portfolio_layer1, Layer1ReportInput,
    LocalHolding, LocalPortfolioSnapshot, TlsNotaryProofRequest,
};
use quant_agent::decimal::{DecimalValue, FixedDecimal};
use quant_agent::deep_analysis_worker::{
    build_executor_from_config, compute_prompt_sha256, process_analysis_task,
    run_deep_analysis_worker_loop, try_build_executor_from_config, AnalysisExecutor,
    DeepAnalysisWorkerConfig, DeterministicAnalysisExecutor, ExecutedAnalysis,
    OpenAiAnalysisExecutor,
};
use quant_agent::dlp::{redact_secrets, redact_telemetry_text, scan_text, DlpScanMode};
use quant_agent::mirror_evaluator::{
    consult_agent_room_if_consented, deterministic_mirror_prescreen,
    evaluate_mirror_order_with_timings, IndependentReviewAssessment, MirrorDecision,
    MirrorIndependentReviewer, MirrorOrderSignal, MirrorPreScreenContext, MirrorPreScreenResult,
    MirrorTimeSensitivity,
};
use quant_agent::quantvibe_client::{
    is_rfc1918_or_ula, AnalysisTaskEnvelope, QuantVibeClient, QuantVibeClientError,
};
use quant_agent::risk::{
    AccountSnapshot, AssetType, OrderClass, OrderSide, OrderType, PositionIntentKind,
    PositionSnapshot, RiskPolicy,
};
use quant_agent::secrets::{SecretKeyName, SecretStore, SecretStoreError};
use quant_agent::templates::get_bundled_template;
use quant_agent::wash_sale::{WashSaleCooldown, WashSalePolicy};
use quant_agent::wire::GroundTruthPackProto;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use url::Url;

fn fd(s: &str) -> FixedDecimal {
    FixedDecimal::from_str_exact(s).unwrap()
}

fn base_cycle_ctx() -> CycleContext {
    let mut quotes = BTreeMap::new();
    quotes.insert("NVDA".into(), json!({ "spot_price": 100.0 }));
    let mut gt = BTreeMap::new();
    gt.insert(
        "NVDA".into(),
        GroundTruthPackProto {
            snapshot_id: "gt_nvda_audit".into(),
            symbol: "NVDA".into(),
            as_of_utc: Utc::now().to_rfc3339(),
            snapshot_sha256: "abc".into(),
            spot_price: Some(DecimalValue::from_str_exact("100.0").unwrap()),
            numeric_ground_truth: BTreeMap::from([("spot_price".into(), 100.0)]),
            decision_card_json: json!({"dup_marker": "SHOULD_DROP_WHEN_CARD_PRESENT"}).to_string(),
            expires_at_utc: (Utc::now() + ChronoDuration::hours(1)).to_rfc3339(),
            hydrated_options: Vec::new(),
        },
    );
    CycleContext {
        run_id: "run_audit_1".into(),
        agent_id: "ag_audit_1".into(),
        template: get_bundled_template("system-value-core-quant").unwrap(),
        benchmark_symbol: "SPY".into(),
        symbols: vec!["NVDA".into()],
        watched_symbols: Vec::new(),
        strategy_pool_items: Vec::new(),
        account: AccountSnapshot {
            as_of_utc: Utc::now().to_rfc3339(),
            equity_nav: fd("100000"),
            cash: fd("100000"),
            buying_power: fd("100000"),
            realized_pnl: fd("0"),
            unrealized_pnl: fd("0"),
            roi_pct: fd("0"),
            drawdown_pct: fd("0"),
            positions: Vec::new(),
            account_number: None,
            account_status: "ACTIVE".into(),
            last_equity: fd("100000"),
            non_marginable_buying_power: Some(fd("100000")),
            trading_blocked: false,
            account_blocked: false,
            transfers_blocked: false,
            trade_suspended_by_user: false,
            shorting_enabled: true,
            pattern_day_trader: false,
            daytrade_count: 0,
            options_trading_level: None,
            multiplier: None,
            currency: "USD".into(),
        },
        risk_policy: RiskPolicy::default(),
        quotes,
        ground_truth: gt,
        option_chains: BTreeMap::new(),
        desk_cards: BTreeMap::new(),
        open_orders: Vec::new(),
        unprotected_holdings: Vec::new(),
        wash_sale_cooldowns: Vec::new(),
        same_session_closed: Vec::new(),
        market_session: None,
        permission_summary: None,
        permission_feedback: Vec::new(),
        news_review: Vec::new(),
        price_review: None,
        market_cycle: None,
        effective_regime_guidance: None,
    }
}

fn make_task(evidence_pack_json: String, expires_at_utc: String) -> AnalysisTaskEnvelope {
    let pv = "deep_stock_v2".to_owned();
    let sp = "System prompt verbatim.".to_owned();
    let up = format!("Analyze NVDA: {evidence_pack_json}");
    let prompt_sha256 = compute_prompt_sha256(&pv, &sp, &up, &evidence_pack_json);
    AnalysisTaskEnvelope {
        job_id: "job_audit_1".into(),
        symbol: "NVDA".into(),
        analysis_date_utc: "2026-12-23".into(),
        analysis_type: "deep_stock".into(),
        prompt_version: pv,
        system_prompt: sp,
        user_prompt: up,
        evidence_pack_json,
        prompt_sha256,
        task_nonce: "0123456789abcdef0123456789abcdef".into(),
        server_task_mac: "mac_audit_1".into(),
        issued_at_utc: (Utc::now() - ChronoDuration::seconds(2)).to_rfc3339(),
        expires_at_utc,
    }
}

// ---------------------------------------------------------------------------
// 1. adapters/mod.rs
// ---------------------------------------------------------------------------

#[test]
fn quote_price_rejects_nanos_overflow() {
    // 4_294_967_296 == 1 << 32 would silently truncate to 0 with `as i32`.
    let bad = json!({ "spot_price": { "units": 100, "nanos": 4_294_967_296_i64 } });
    assert_eq!(extract_quote_price(&bad), None);
    let good = json!({ "spot_price": { "units": 100, "nanos": 250_000_000 } });
    assert_eq!(extract_quote_price(&good), Some(fd("100.25")));
}

#[test]
fn parser_rejects_ambiguous_commas_and_unbalanced_outer_json_and_handles_fenced_backticks() {
    let ctx = base_cycle_ctx();

    // Valid US thousands grouping passes.
    let ok = r#"{"orders":[{"symbol":"NVDA","side":"BUY","order_type":"LIMIT","quantity":"1,000","limit_price":"$1,234.50"}]}"#;
    let parsed = parse_adapter_decision_json(ok, &ctx, "openai").unwrap();
    assert_eq!(parsed.orders[0].quantity, fd("1000"));
    assert_eq!(parsed.orders[0].limit_price, Some(fd("1234.50")));

    // European decimal comma or malformed grouping fails instead of becoming 150.
    for bad_num in ["1,50", "1,2345", ",234", "1234,567", "1,234.5,6"] {
        let raw = format!(
            r#"{{"orders":[{{"symbol":"NVDA","side":"BUY","order_type":"LIMIT","quantity":1,"limit_price":"{bad_num}"}}]}}"#
        );
        assert!(
            parse_adapter_decision_json(&raw, &ctx, "openai").is_err(),
            "expected reject for {bad_num}"
        );
    }

    // Truncated/unbalanced outer object with valid inner object must be rejected.
    let truncated = r#"{"orders": [{"symbol": "NVDA", "side": "BUY", "quantity": 1, "limit_price": 100}], "run_analysis": {"orders": [], "summary": "nested""#;
    assert!(parse_adapter_decision_json(truncated, &ctx, "openai").is_err());

    // Empty / non-decision JSON objects rejected.
    assert!(parse_adapter_decision_json("{}", &ctx, "openai").is_err());
    assert!(parse_adapter_decision_json(r#"{"example": 1}"#, &ctx, "openai").is_err());

    // Fenced JSON containing triple backticks inside a string literal must parse cleanly.
    let fenced = "Here is the decision:\n```json\n{\"orders\": [], \"run_analysis\": {\"thinking_process\": [{\"step\": 1, \"phase\": \"CHECK\", \"title\": \"t\", \"reasoning\": \"quote ```code``` block\", \"conclusion\": \"ok\"}]}}\n```\n";
    let dec = parse_adapter_decision_json(fenced, &ctx, "openai").unwrap();
    assert!(dec.orders.is_empty());
    assert!(dec.run_analysis.thinking_process[0].reasoning.contains("```code```"));
}

#[test]
fn bracket_auto_promotion_skips_options_and_extended_hours() {
    let ctx = base_cycle_ctx();
    let ext = r#"{"orders":[{"symbol":"NVDA","side":"BUY","order_type":"LIMIT","quantity":1,"limit_price":100,"take_profit_price":120,"stop_loss_price":90,"extended_hours":true}]}"#;
    let d_ext = parse_adapter_decision_json(ext, &ctx, "openai").unwrap();
    assert_eq!(d_ext.orders[0].order_class, None);
    assert_eq!(d_ext.orders[0].time_in_force, None);

    let opt = r#"{"orders":[{"symbol":"NVDA270115C00150000","asset_type":"OPTION","side":"BUY_TO_OPEN","order_type":"LIMIT","quantity":1,"limit_price":5,"take_profit_price":8,"stop_loss_price":3}]}"#;
    let d_opt = parse_adapter_decision_json(opt, &ctx, "openai").unwrap();
    assert_eq!(d_opt.orders[0].order_class, None);
    assert_eq!(d_opt.orders[0].time_in_force, None);

    let rth = r#"{"orders":[{"symbol":"NVDA","side":"BUY","order_type":"LIMIT","quantity":1,"limit_price":100,"take_profit_price":120,"stop_loss_price":90}]}"#;
    let d_rth = parse_adapter_decision_json(rth, &ctx, "openai").unwrap();
    assert_eq!(d_rth.orders[0].order_class, Some(OrderClass::Bracket));
    assert_eq!(d_rth.orders[0].time_in_force.as_deref(), Some("gtc"));
}

#[test]
fn prompt_compaction_drops_duplicated_decision_card_json_when_desk_card_present() {
    let mut ctx = base_cycle_ctx();
    let p_without = build_codex_prompt(&ctx).unwrap();
    assert!(p_without.contains("SHOULD_DROP_WHEN_CARD_PRESENT"));

    ctx.desk_cards.insert("NVDA".into(), json!({"action": "HOLD"}));
    let p_with = build_codex_prompt(&ctx).unwrap();
    assert!(!p_with.contains("SHOULD_DROP_WHEN_CARD_PRESENT"));
}

// ---------------------------------------------------------------------------
// 2. adapters/deterministic.rs
// ---------------------------------------------------------------------------

#[tokio::test]
async fn deterministic_adapter_unwrap_weight_units_missing_weight_and_reduce_only() {
    // Card with top-level action + nested `value` metadata must NOT turn into HOLD.
    let mut ctx = base_cycle_ctx();
    ctx.desk_cards.insert(
        "NVDA".into(),
        json!({
            "action": "BUY",
            "target_weight_pct": 10.0,
            "limit_price": 100.0,
            "target_price": 120.0,
            "stop_price": 89.1234,
            "value": { "score": 80 }
        }),
    );
    let d = DeterministicAdapter::new().decide(&ctx).await.unwrap();
    assert_eq!(d.orders.len(), 1);
    assert_eq!(d.orders[0].quantity, fd("100"));
    assert_eq!(d.orders[0].stop_loss_price, Some(fd("89.13")));

    // No 100x discontinuity at 1.0: 0.99% on $100k = $990 -> 9 shares; 1.0% = $1000 -> 10 shares.
    for (pct, expected_qty) in [(0.5, "5"), (0.99, "9"), (1.0, "10")] {
        let mut c = base_cycle_ctx();
        c.desk_cards.insert(
            "NVDA".into(),
            json!({
                "action": "BUY",
                "target_weight_pct": pct,
                "limit_price": 100.0,
                "target_price": 120.0,
                "stop_price": 90.0
            }),
        );
        let dec = DeterministicAdapter::new().decide(&c).await.unwrap();
        assert_eq!(dec.orders.len(), 1, "pct={pct}");
        assert_eq!(dec.orders[0].quantity, fd(expected_qty), "pct={pct}");
    }

    // Out-of-range `*_pct` (> 100), out-of-range `target_weight` (> 1.0), and missing weight stand pat.
    for card in [
        json!({"action": "BUY", "target_weight_pct": 101.0, "limit_price": 100.0, "target_price": 120.0, "stop_price": 90.0}),
        json!({"action": "BUY", "target_weight": 1.5, "limit_price": 100.0, "target_price": 120.0, "stop_price": 90.0}),
        json!({"action": "BUY", "limit_price": 100.0, "target_price": 120.0, "stop_price": 90.0}),
    ] {
        let mut c = base_cycle_ctx();
        c.desk_cards.insert("NVDA".into(), card);
        let dec = DeterministicAdapter::new().decide(&c).await.unwrap();
        assert!(dec.orders.is_empty());
    }

    // Valid fractional `target_weight` (0.06 -> 6% = 60 shares).
    let mut c_frac = base_cycle_ctx();
    c_frac.desk_cards.insert(
        "NVDA".into(),
        json!({"action": "BUY", "target_weight": 0.06, "limit_price": 100.0, "target_price": 120.0, "stop_price": 90.0}),
    );
    let dec_frac = DeterministicAdapter::new().decide(&c_frac).await.unwrap();
    assert_eq!(dec_frac.orders[0].quantity, fd("60"));

    // SELL / TRIM / EXIT / REDUCE all set reduce_only = true.
    for action in ["SELL", "TRIM", "EXIT", "REDUCE"] {
        let mut c = base_cycle_ctx();
        c.account.positions.push(PositionSnapshot {
            symbol: "NVDA".into(),
            asset_type: AssetType::Equity,
            quantity: fd("10"),
            avg_cost: fd("90"),
            mark_price: fd("100"),
            market_value: fd("1000"),
            unrealized_pnl: fd("100"),
            option_type: None,
            strike: None,
            expiration: None,
        });
        c.desk_cards.insert("NVDA".into(), json!({"action": action}));
        let dec = DeterministicAdapter::new().decide(&c).await.unwrap();
        assert_eq!(dec.orders.len(), 1, "action={action}");
        assert!(dec.orders[0].reduce_only, "action={action}");
    }
}

// ---------------------------------------------------------------------------
// 3. adapters/agent_swarm.rs
// ---------------------------------------------------------------------------

async fn spawn_pb_server<F>(handler: F) -> SocketAddr
where
    F: Fn(String, Vec<u8>) -> (u16, String, Vec<u8>, Option<Duration>) + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let header_end = loop {
                    let n = sock.read(&mut tmp).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                };
                let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
                let path = head
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                    .unwrap_or("")
                    .to_string();
                let cl: usize = head
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                while buf.len() < header_end + cl {
                    let n = sock.read(&mut tmp).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                }
                let body = buf[header_end..(header_end + cl).min(buf.len())].to_vec();
                let (status, ct, resp_body, delay) = h(path, body);
                if let Some(d) = delay {
                    tokio::time::sleep(d).await;
                }
                let reason = match status {
                    200 => "OK",
                    401 => "Unauthorized",
                    502 => "Bad Gateway",
                    503 => "Service Unavailable",
                    _ => "Error",
                };
                let resp = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    resp_body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.write_all(&resp_body).await;
            });
        }
    });
    addr
}

#[tokio::test]
async fn agent_swarm_retries_502_503_cancels_on_terminal_err_and_bounds_hanging_poll() {
    let get_calls = Arc::new(AtomicUsize::new(0));
    let cancelled = Arc::new(Mutex::new(Vec::<String>::new()));
    let mode = Arc::new(Mutex::new("retry_502"));

    let gc = Arc::clone(&get_calls);
    let cc = Arc::clone(&cancelled);
    let mc = Arc::clone(&mode);
    let addr = spawn_pb_server(move |path, body| {
        let cur = *mc.lock().unwrap();
        if path.ends_with("/SubmitTask") {
            let r = pb::SubmitTaskResponse {
                task_id: format!("tsk_{cur}"),
                events_url: String::new(),
                status_url: String::new(),
                result: None,
            };
            return (200, "application/protobuf".into(), r.encode_to_vec(), None);
        }
        if path.ends_with("/GetTask") {
            let n = gc.fetch_add(1, Ordering::SeqCst);
            if cur == "retry_502" && n == 0 {
                return (502, "text/plain".into(), b"bad gateway".to_vec(), None);
            }
            if cur == "retry_502" && n == 1 {
                return (503, "text/plain".into(), b"unavailable".to_vec(), None);
            }
            if cur == "retry_502" {
                let r = pb::TaskStatusResponse {
                    task_id: "tsk_retry_502".into(),
                    state: pb::TaskState::Completed as i32,
                    result: Some(pb::TaskResult {
                        task_id: "tsk_retry_502".into(),
                        session_id: "ses_1".into(),
                        slot_id: "slot-0".into(),
                        harness: Some(pb::Harness {
                            kind: pb::HarnessKind::Codex as i32,
                            custom_name: String::new(),
                        }),
                        tier: pb::SandboxTier::Container as i32,
                        status: pb::TaskStatus::Completed as i32,
                        output: r#"{"orders":[]}"#.into(),
                        error: None,
                        fence: 1,
                        usage: None,
                        auth_slot: None,
                        loss_report: None,
                        last_event_seq: 1,
                        tool_calls_count: 0,
                        tool_names: vec![],
                        web_searches_count: 0,
                    }),
                    error: None,
                };
                return (200, "application/protobuf".into(), r.encode_to_vec(), None);
            }
            if cur == "terminal_401" {
                return (401, "text/plain".into(), b"denied".to_vec(), None);
            }
            // hang mode: delay longer than adapter timeout
            return (
                200,
                "application/protobuf".into(),
                pb::TaskStatusResponse::default().encode_to_vec(),
                Some(Duration::from_secs(5)),
            );
        }
        if path.ends_with("/CancelTask") {
            let req = pb::CancelTaskRequest::decode(body.as_slice()).unwrap();
            cc.lock().unwrap().push(req.task_id);
            return (
                200,
                "application/protobuf".into(),
                pb::CancelResponse { cancelled: true }.encode_to_vec(),
                None,
            );
        }
        if path.ends_with("/CloseSession") {
            return (
                200,
                "application/protobuf".into(),
                pb::CloseSessionResponse { closed: true }.encode_to_vec(),
                None,
            );
        }
        (404, "text/plain".into(), b"not found".to_vec(), None)
    })
    .await;

    let adapter = AgentSwarmAdapter::new(
        SwarmAdapterMode::Codex,
        format!("http://{addr}"),
        SwarmHarness::Codex,
        None,
        Some("tok_audit_swarm_123".into()),
    )
    .unwrap()
    .with_agent_ai_api_key(Some("ai_key_audit_123".into()))
    .with_timeout(Duration::from_millis(400))
    .with_poll_interval(Duration::from_millis(10));

    let ctx = base_cycle_ctx();
    let ok = adapter.decide(&ctx).await.unwrap();
    assert!(ok.orders.is_empty());
    assert_eq!(get_calls.load(Ordering::SeqCst), 3);

    *mode.lock().unwrap() = "terminal_401";
    let err_401 = adapter.decide(&ctx).await.unwrap_err();
    assert!(matches!(err_401, AdapterError::HttpStatus { status: 401, .. }));
    assert!(cancelled.lock().unwrap().iter().any(|t| t == "tsk_terminal_401"));

    *mode.lock().unwrap() = "hang";
    let short = AgentSwarmAdapter::new(
        SwarmAdapterMode::Codex,
        format!("http://{addr}"),
        SwarmHarness::Codex,
        None,
        Some("tok_audit_swarm_123".into()),
    )
    .unwrap()
    .with_agent_ai_api_key(Some("ai_key_audit_123".into()))
    .with_timeout(Duration::from_millis(120))
    .with_poll_interval(Duration::from_millis(10));
    let start = Instant::now();
    let err_to = short.decide(&ctx).await.unwrap_err();
    assert!(start.elapsed() < Duration::from_secs(2), "elapsed={:?}", start.elapsed());
    assert!(
        matches!(err_to, AdapterError::Timeout(_) | AdapterError::Transport(_)),
        "got {err_to:?}"
    );
}

// ---------------------------------------------------------------------------
// 4. adapters/codex.rs & 5. adapters/openai.rs
// ---------------------------------------------------------------------------

#[tokio::test]
async fn codex_blocks_secret_prompt_times_out_stdin_and_kills_on_stdout_truncation() {
    let mut dirty_ctx = base_cycle_ctx();
    dirty_ctx.template.body_markdown =
        "leaked sk-proj-AbCdEfGhIjKlMnOpQrStUvWxYz0123456789".into();
    let err = build_codex_prompt(&dirty_ctx).unwrap_err();
    assert!(matches!(err, AdapterError::Configuration(_)));

    let dir = tempfile::tempdir().unwrap();
    // Script that sleeps forever without reading stdin -> must timeout promptly.
    let stall_bin = dir.path().join("codex-stall");
    fs::write(&stall_bin, "#!/bin/sh\nsleep 30\n").unwrap();
    fs::set_permissions(&stall_bin, fs::Permissions::from_mode(0o755)).unwrap();

    let adapter = CodexCliAdapter::new(Some(stall_bin.to_string_lossy().into_owned()), None)
        .without_mcp()
        .with_timeout(Duration::from_millis(150));
    let mut ctx = base_cycle_ctx();
    // Large enough (> 256 KiB) to exceed Linux pipe buffer so write_all would hang outside timeout.
    ctx.template.body_markdown = "x".repeat(300 * 1024);
    let start = Instant::now();
    let to_err = adapter.decide(&ctx).await.unwrap_err();
    assert!(start.elapsed() < Duration::from_secs(3), "elapsed={:?}", start.elapsed());
    assert!(matches!(to_err, AdapterError::Timeout(_)), "got {to_err:?}");

    // Script that floods stdout (> 8 MiB MAX_CODEX_STDOUT_BYTES) while keeping stderr open -> must return Parse quickly.
    let flood_bin = dir.path().join("codex-flood");
    fs::write(
        &flood_bin,
        "#!/bin/sh\ndd if=/dev/zero bs=65536 count=140 2>/dev/null | tr '\\0' 'a'\nsleep 30\n",
    )
    .unwrap();
    fs::set_permissions(&flood_bin, fs::Permissions::from_mode(0o755)).unwrap();
    let flood_adapter = CodexCliAdapter::new(Some(flood_bin.to_string_lossy().into_owned()), None)
        .without_mcp()
        .with_timeout(Duration::from_secs(5));
    let start_f = Instant::now();
    let flood_err = flood_adapter.decide(&base_cycle_ctx()).await.unwrap_err();
    assert!(start_f.elapsed() < Duration::from_secs(3), "elapsed={:?}", start_f.elapsed());
    assert!(matches!(flood_err, AdapterError::Parse(_)), "got {flood_err:?}");
}

#[tokio::test]
async fn openai_blocks_secret_prompt_and_bounds_retry_timeout_budget() {
    let hits = Arc::new(AtomicUsize::new(0));
    let hc = Arc::clone(&hits);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let h = Arc::clone(&hc);
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let n = h.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    tokio::time::sleep(Duration::from_millis(120)).await;
                    let body = r#"{"error":{"message":"unsupported response_format"}}"#;
                    let resp = format!(
                        "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else {
                    tokio::time::sleep(Duration::from_millis(160)).await;
                    let body = r#"{"choices":[{"message":{"content":"{\"orders\":[]}"}}]}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                }
            });
        }
    });

    let adapter = OpenAiCompatibleAdapter::new(
        format!("http://{addr}/v1"),
        "gpt-4.1",
        "local-audit-key-123",
    )
    .unwrap()
    .with_timeout(Duration::from_millis(200));

    let mut dirty = base_cycle_ctx();
    dirty.template.body_markdown = "secret sk-proj-AbCdEfGhIjKlMnOpQrStUvWxYz0123456789".into();
    let dlp_err = adapter.decide(&dirty).await.unwrap_err();
    assert!(matches!(dlp_err, AdapterError::Configuration(_)));
    assert_eq!(hits.load(Ordering::SeqCst), 0);

    // 120ms first call + 160ms retry = 280ms > 200ms single budget -> must fail Timeout (not 2*200ms).
    let start = Instant::now();
    let retry_err = adapter.decide(&base_cycle_ctx()).await.unwrap_err();
    assert!(start.elapsed() < Duration::from_millis(350), "elapsed={:?}", start.elapsed());
    assert!(matches!(retry_err, AdapterError::Timeout(_)), "got {retry_err:?}");
}

// ---------------------------------------------------------------------------
// 6. adapters/mcp_external.rs
// ---------------------------------------------------------------------------

#[tokio::test]
async fn mcp_external_hides_wash_sales_when_off_handles_disconnect_and_chunked_trailers() {
    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);

    let mut ctx = base_cycle_ctx();
    ctx.risk_policy.wash_sale_policy = WashSalePolicy::Off;
    ctx.wash_sale_cooldowns.push(WashSaleCooldown {
        symbol: "NVDA".into(),
        underlying: "NVDA".into(),
        is_call_option: false,
        is_put_option: false,
        last_loss_date_utc: "2026-12-10T15:00:00Z".into(),
        loss_date_et: "2026-12-10".into(),
        safe_reentry_date: "2027-01-10".into(),
        realized_loss: fd("-500"),
    });
    let adapter = McpExternalAdapter::new(addr.to_string(), None)
        .with_timeout(Duration::from_secs(5));
    let token = adapter.auth_token().to_string();
    let server_task = tokio::spawn(async move { adapter.decide(&ctx).await });
    tokio::time::sleep(Duration::from_millis(40)).await;

    // 1. Client connects, sends GET /health, immediately shuts down read side (triggers write error on disconnect).
    {
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        let _ = s.write_all(b"GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").await;
        drop(s);
    }
    tokio::time::sleep(Duration::from_millis(20)).await;

    // 2. GET /context must have empty wash_sale_cooldowns when policy is Off.
    let mut s_ctx = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req_ctx = format!(
        "GET /context HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
    );
    s_ctx.write_all(req_ctx.as_bytes()).await.unwrap();
    let mut raw_ctx = String::new();
    s_ctx.read_to_string(&mut raw_ctx).await.unwrap();
    let (_, body_ctx) = raw_ctx.split_once("\r\n\r\n").unwrap();
    let v_ctx: Value = serde_json::from_str(body_ctx).unwrap();
    assert!(
        v_ctx
            .get("wash_sale_cooldowns")
            .and_then(Value::as_array)
            .is_none_or(Vec::is_empty),
        "wash_sale_cooldowns must be omitted/empty when policy=Off: {v_ctx}"
    );

    // 3. Chunked POST /decision with many small chunks and a trailer header.
    let payload = br#"{"orders":[],"run_analysis":{"thinking_process":[{"step":1,"phase":"CHECK","title":"t","reasoning":"r","conclusion":"chunked ok"}]}}"#;
    let mut s_dec = tokio::net::TcpStream::connect(addr).await.unwrap();
    let hdr = format!(
        "POST /decision HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n"
    );
    s_dec.write_all(hdr.as_bytes()).await.unwrap();
    for piece in payload.chunks(3) {
        let chunk_hdr = format!("{:x}\r\n", piece.len());
        s_dec.write_all(chunk_hdr.as_bytes()).await.unwrap();
        s_dec.write_all(piece).await.unwrap();
        s_dec.write_all(b"\r\n").await.unwrap();
    }
    s_dec.write_all(b"0\r\nX-Trailer: ok\r\n\r\n").await.unwrap();
    let mut raw_dec = String::new();
    s_dec.read_to_string(&mut raw_dec).await.unwrap();
    assert!(raw_dec.contains("200 OK"), "resp={raw_dec}");

    let decision = server_task.await.unwrap().unwrap();
    assert_eq!(decision.run_analysis.thinking_process[0].conclusion, "chunked ok");
}

// ---------------------------------------------------------------------------
// 7. dlp.rs & secrets.rs
// ---------------------------------------------------------------------------

#[test]
fn dlp_covers_pat_ipv6_cgnat_unclosed_pem_base64_padding_and_secrets_rejects_whitespace() {
    assert!(!scan_text("key qv_pat_AbCdEfGh12345678", DlpScanMode::ConfigFile).passed);

    for private in [
        "::1",
        "http://[::1]:8080/x",
        "fc00::1",
        "fd12:3456::1",
        "fe80::1",
        "100.64.0.1",
        "100.127.255.254",
    ] {
        let rep = scan_text(&format!("host={private}"), DlpScanMode::TelemetryPayload);
        assert!(!rep.passed, "expected DLP block for {private}");
        let red = redact_telemetry_text(&format!("host={private}"), &[]);
        assert!(!red.contains(private), "expected redaction for {private} -> {red}");
    }
    for public in ["2001:db8::1", "100.63.0.1", "100.128.0.1", "foo::1"] {
        let rep = scan_text(&format!("val={public}"), DlpScanMode::TelemetryPayload);
        assert!(rep.passed, "unexpected DLP block for {public}: {:?}", rep.violations);
    }

    // Unclosed PEM redacts entire body; closed PEM preserves trailing text.
    let unclosed = "prefix -----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcw";
    let red_unclosed = redact_secrets(unclosed, &[]);
    assert!(!red_unclosed.contains("MIIEvQIBADAN"));
    let closed = "-----BEGIN PRIVATE KEY-----\nSECRETBODY\n-----END PRIVATE KEY-----\nsafe-tail";
    let red_closed = redact_secrets(closed, &[]);
    assert!(!red_closed.contains("SECRETBODY"));
    assert!(red_closed.contains("safe-tail"));

    // Base64-padded high-entropy opaque token (bare and key=val).
    let b64 = "k9XmP2qR7vW4zB8nC1dF5gH0jL3sT6uY==";
    let red_bare = redact_telemetry_text(&format!("tok {b64} end"), &[]);
    assert!(!red_bare.contains("k9XmP2qR7vW4zB8n"), "got {red_bare}");
    let red_kv = redact_telemetry_text(&format!("my_tok={b64} end"), &[]);
    assert!(!red_kv.contains("k9XmP2qR7vW4zB8n"), "got {red_kv}");
    assert!(red_kv.contains("my_tok=[REDACTED]"), "got {red_kv}");

    // SecretStore rejects internal whitespace and handles corrupt JSON without panic.
    let dir = tempfile::tempdir().unwrap();
    let store = SecretStore::new(dir.path().join("secrets.json"));
    assert!(matches!(
        store.save_secret(SecretKeyName::AgentAiApiKey, "sk-abc def"),
        Err(SecretStoreError::InvalidValue)
    ));
    assert!(matches!(
        store.save_secret(SecretKeyName::AgentAiApiKey, "sk-abc\tdef"),
        Err(SecretStoreError::InvalidValue)
    ));
    fs::write(dir.path().join("secrets.json"), "{not-valid-json").unwrap();
    assert!(store.status_all().iter().all(|s| !s.configured || s.source == "env"));
}

// ---------------------------------------------------------------------------
// 8. quantvibe_client.rs
// ---------------------------------------------------------------------------

#[tokio::test]
async fn quantvibe_client_blocks_ipv4_mapped_ipv6_and_oversized_and_truncated_bodies() {
    for raw in [
        "http://[::ffff:192.168.1.1]:8501",
        "http://[::ffff:10.0.0.1]:8501",
        "http://[::ffff:169.254.169.254]:8501",
    ] {
        let u = Url::parse(raw).unwrap();
        assert!(!is_rfc1918_or_ula(&u), "must reject {raw}");
        assert!(QuantVibeClient::new_with_policy(raw, None, UploadPolicy::LocalOnly, &[]).is_err());
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut n = 0usize;
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            n += 1;
            let cur = n;
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                if cur == 1 {
                    let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 99999999\r\nConnection: close\r\n\r\n{}";
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else {
                    // Advertise 100 bytes, send 5, close socket -> truncated body stream.
                    let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{\"a\":";
                    let _ = sock.write_all(resp.as_bytes()).await;
                }
            });
        }
    });

    let client = QuantVibeClient::new_with_policy(
        format!("http://{addr}"),
        None,
        UploadPolicy::LocalOnly,
        &[],
    )
    .unwrap()
    .with_retry_config(0, 0);

    let err_big = client.get_quotes(&["NVDA".into()]).await.unwrap_err();
    assert!(
        matches!(err_big, QuantVibeClientError::ResponseTooLarge(_)),
        "got {err_big:?}"
    );
    let err_trunc = client.get_quotes(&["NVDA".into()]).await.unwrap_err();
    assert!(
        matches!(err_trunc, QuantVibeClientError::Transport(_)),
        "got {err_trunc:?}"
    );
}

// ---------------------------------------------------------------------------
// 9. crowdsource_report_local.rs & TLSNotary loopback outside #[cfg(test)]
// ---------------------------------------------------------------------------

#[tokio::test]
async fn layer1_ignores_nan_market_value_and_scales_option_cost_basis_and_tlsn_blocks_loopback() {
    let dir = tempfile::tempdir().unwrap();
    let res = run_personalized_portfolio_layer1(&Layer1ReportInput {
        agent_id: "ag_l1".into(),
        cadence: "daily".into(),
        report_date: "2026-12-23".into(),
        state_dir: dir.path().to_path_buf(),
        api_base_url: None,
        api_key: None,
        upload_policy: UploadPolicy::LocalOnly,
        allowed_upload_hosts: Vec::new(),
        portfolio: LocalPortfolioSnapshot {
            equity_nav_usd: 10_000.0,
            cash_usd: 9_000.0,
            realized_pnl_usd: 0.0,
            unrealized_pnl_usd: 200.0,
            holdings: vec![
                LocalHolding {
                    symbol: "NVDA270115C00150000".into(),
                    quantity: 2.0,
                    avg_cost_usd: 5.0, // cost basis = 2 * 5 * 100 = $1,000
                    mark_price_usd: 6.0,
                    market_value_usd: 1_200.0,
                    unrealized_pnl_usd: 200.0, // +20.0%, NOT +2000%
                    asset_type: "option".into(),
                },
                LocalHolding {
                    symbol: "BAD".into(),
                    quantity: 1.0,
                    avg_cost_usd: 10.0,
                    mark_price_usd: f64::NAN,
                    market_value_usd: f64::NAN,
                    unrealized_pnl_usd: 0.0,
                    asset_type: "equity".into(),
                },
            ],
            watchlist: Vec::new(),
            recent_fills: Vec::new(),
        },
        ticker_reports: BTreeMap::new(),
    })
    .await
    .unwrap();
    assert_eq!(res.report.portfolio_summary.as_ref().unwrap().invested_usd, 1_200.0);
    assert_eq!(res.report.holding_assessments[0].unrealized_pnl_pct, 20.0);

    // Outside crate unit tests (`cfg!(test)` is false for `quant_agent` lib), loopback TLSNotary is rejected.
    let tlsn_req = TlsNotaryProofRequest {
        agent_id: "ag-1".into(),
        lease_id: "l1".into(),
        provider_host: "api.openai.com".into(),
        model_id: "gpt-5-mini".into(),
        prompt_digest_sha256: "a".repeat(64),
        pack_digest_sha256: "b".repeat(64),
        response_sha256: "c".repeat(64),
        nonce: "n1".into(),
    };
    assert!(request_tlsn_proof_if_configured(Some("http://127.0.0.1:8080"), &tlsn_req).await.is_err());
    assert!(request_tlsn_proof_if_configured(Some("https://127.0.0.1:8080"), &tlsn_req).await.is_err());
}

// ---------------------------------------------------------------------------
// 10. deep_analysis_worker.rs
// ---------------------------------------------------------------------------

struct BoundaryStreamingExecutor {
    chunks: Vec<String>,
    cited: BTreeMap<String, f64>,
}

#[async_trait]
impl AnalysisExecutor for BoundaryStreamingExecutor {
    async fn execute(
        &self,
        _task: &AnalysisTaskEnvelope,
        chunk_tx: mpsc::Sender<String>,
    ) -> anyhow::Result<ExecutedAnalysis> {
        for c in &self.chunks {
            let _ = chunk_tx.send(c.clone()).await;
        }
        Ok(ExecutedAnalysis {
            model_id: "test-model".into(),
            model_provider: "openai_compatible".into(),
            reasoning_effort: "standard".into(),
            verdict: "HOLD".into(),
            conviction: 60.0,
            fair_value_low: 90.0,
            fair_value_base: 100.0,
            fair_value_high: 110.0,
            output_json: json!({}),
            markdown_report: self.chunks.concat(),
            cited_metrics: self.cited.clone(),
            output_tokens: 10,
            input_tokens: Some(20),
            finish_reason: "stop".into(),
            tool_calls: vec!["read_evidence_pack".into()],
        })
    }
}

#[tokio::test]
async fn deep_analysis_worker_framing_expiry_overlap_dlp_grounding_strict_parse_and_swarm() {
    // 1. Domain-separated length-prefixed v2 framing prevents boundary collisions.
    let h1 = compute_prompt_sha256("a", "bc", "d", "e");
    let h2 = compute_prompt_sha256("ab", "c", "d", "e");
    assert_ne!(h1, h2);
    let mut manual = Sha256::new();
    manual.update(b"qv-prompt-v2\0");
    for f in ["a", "bc", "d", "e"] {
        manual.update((f.len() as u64).to_be_bytes());
        manual.update(f.as_bytes());
    }
    assert_eq!(h1, hex::encode(manual.finalize()));

    // 2. Expired task refused before calling executor.
    let streamed = Arc::new(Mutex::new(Vec::<String>::new()));
    let completed = Arc::new(AtomicUsize::new(0));
    let sc = Arc::clone(&streamed);
    let cc = Arc::clone(&completed);
    let platform = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p_addr = platform.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = platform.accept().await else {
                break;
            };
            let sc = Arc::clone(&sc);
            let cc = Arc::clone(&cc);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let he = loop {
                    let n = sock.read(&mut tmp).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                };
                let head = String::from_utf8_lossy(&buf[..he]).to_string();
                let path = head.lines().next().and_then(|l| l.split_whitespace().nth(1)).unwrap_or("");
                let cl: usize = head.lines().find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.eq_ignore_ascii_case("content-length").then(|| v.trim().parse().ok()).flatten()
                }).unwrap_or(0);
                while buf.len() < he + cl {
                    let n = sock.read(&mut tmp).await.unwrap_or(0);
                    if n == 0 { break; }
                    buf.extend_from_slice(&tmp[..n]);
                }
                let body = String::from_utf8_lossy(&buf[he..(he + cl).min(buf.len())]).to_string();
                let resp_json = if path.ends_with("/stream") {
                    let v: Value = serde_json::from_str(&body).unwrap();
                    sc.lock().unwrap().push(v["delta"].as_str().unwrap().to_owned());
                    json!({"ok": true, "accepted_bytes": 1, "total_bytes": 1})
                } else {
                    cc.fetch_add(1, Ordering::SeqCst);
                    json!({
                        "job_id": "job_audit_1", "cache_id": "c1", "canonical_model_id": "m",
                        "visibility": "shared_verified", "verification_status": "shared_verified",
                        "grounding_passed": true, "grounding_score": 1.0, "max_rel_error_pct": 0.0,
                        "sanity_score": 1.0, "corroboration_count": 1
                    })
                };
                let s = resp_json.to_string();
                let r = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{s}", s.len());
                let _ = sock.write_all(r.as_bytes()).await;
            });
        }
    });
    let client = QuantVibeClient::new_with_policy(
        format!("http://{p_addr}"),
        Some("qv_agent_audit_123456".into()),
        UploadPolicy::LocalOnly,
        &[],
    )
    .unwrap();

    let ev = json!({"spot_price": 100.0, "ground_truth": {"spot_price": 100.0}}).to_string();
    let expired = make_task(ev.clone(), (Utc::now() - ChronoDuration::seconds(5)).to_rfc3339());
    let det = DeterministicAnalysisExecutor::default();
    assert!(process_analysis_task(&client, "ag_1", &expired, &det).await.unwrap().is_none());

    // Missing spot_price fails closed (no 100.0 fabrication).
    let no_spot = make_task("{}".into(), (Utc::now() + ChronoDuration::minutes(5)).to_rfc3339());
    let (tx, _rx) = mpsc::channel(4);
    assert!(det.execute(&no_spot, tx).await.is_err());

    // 3. Secret straddling byte 4096 is blocked with ZERO prefix bytes leaked.
    let mut c1 = "a".repeat(4087);
    c1.push_str(" sk-proj-");
    let c2 = "AbCdEfGhIjKlMnOpQrStUvWxYz0123456789 tail".to_owned();
    let task = make_task(ev.clone(), (Utc::now() + ChronoDuration::minutes(5)).to_rfc3339());
    let straddle_exec = BoundaryStreamingExecutor {
        chunks: vec![c1, c2],
        cited: BTreeMap::from([("spot_price".into(), 100.0)]),
    };
    let dlp_err = process_analysis_task(&client, "ag_1", &task, &straddle_exec)
        .await
        .unwrap_err();
    assert!(matches!(
        dlp_err.downcast_ref::<QuantVibeClientError>(),
        Some(QuantVibeClientError::DlpBlocked(_))
    ));
    let sent_all = streamed.lock().unwrap().concat();
    assert!(!sent_all.contains("sk-proj-"), "secret prefix leaked across chunk boundary");
    assert_eq!(completed.load(Ordering::SeqCst), 0);

    // 4. Divergent cited metric fails grounding self-check.
    let bad_ground = BoundaryStreamingExecutor {
        chunks: vec!["clean markdown".into()],
        cited: BTreeMap::from([("spot_price".into(), 250.0)]),
    };
    let g_err = process_analysis_task(&client, "ag_1", &task, &bad_ground)
        .await
        .unwrap_err();
    assert!(g_err.to_string().contains("grounding self-check failed"), "got {g_err}");

    // 5. build_executor_from_config fails closed instead of silent deterministic fallback.
    let codex_cfg = AgentConfig {
        adapter: AdapterKind::CodexCli,
        swarm_endpoint: None,
        ..AgentConfig::default()
    };
    assert!(try_build_executor_from_config(&codex_cfg).is_err());
    let (tx2, _rx2) = mpsc::channel(4);
    assert!(build_executor_from_config(&codex_cfg).execute(&task, tx2).await.is_err());

    // 6. AgentAcp routes cleanly through AgentSwarmAdapter without leaking slot/harness details.
    let swarm_addr = spawn_pb_server(|path, _body| {
        if path.ends_with("/SubmitTask") {
            let output = json!({
                "verdict": "BUY",
                "conviction": 78.0,
                "fair_value_low": 95.0,
                "fair_value_base": 120.0,
                "fair_value_high": 140.0,
                "markdown_report": "## NVDA\nStrong.",
                "cited_metrics": { "spot_price": 100.0 }
            })
            .to_string();
            let r = pb::SubmitTaskResponse {
                task_id: "tsk_da_1".into(),
                events_url: String::new(),
                status_url: String::new(),
                result: Some(pb::TaskResult {
                    task_id: "tsk_da_1".into(),
                    session_id: "ses_da_1".into(),
                    slot_id: "internal-secret-slot-7".into(),
                    harness: Some(pb::Harness {
                        kind: pb::HarnessKind::AcpV1 as i32,
                        custom_name: String::new(),
                    }),
                    tier: pb::SandboxTier::Container as i32,
                    status: pb::TaskStatus::Completed as i32,
                    output,
                    error: None,
                    fence: 1,
                    usage: Some(pb::Usage {
                        input_tokens: 111,
                        output_tokens: 222,
                        cached_input_tokens: 0,
                        cost_micro_usd: 0,
                    }),
                    auth_slot: Some("auth-secret-slot".into()),
                    loss_report: None,
                    last_event_seq: 1,
                    tool_calls_count: 0,
                    tool_names: vec![],
                    web_searches_count: 0,
                }),
            };
            return (200, "application/protobuf".into(), r.encode_to_vec(), None);
        }
        if path.ends_with("/CloseSession") {
            return (200, "application/protobuf".into(), pb::CloseSessionResponse { closed: true }.encode_to_vec(), None);
        }
        (404, "text/plain".into(), b"not found".to_vec(), None)
    })
    .await;
    let acp_cfg = AgentConfig {
        adapter: AdapterKind::AgentAcp,
        swarm_endpoint: Some(format!("http://{swarm_addr}")),
        ..AgentConfig::default()
    };
    let acp_exec = try_build_executor_from_config(&acp_cfg).unwrap();
    let (tx3, _rx3) = mpsc::channel(8);
    let out = acp_exec.execute(&task, tx3).await.unwrap();
    assert_eq!(out.model_provider, "agent_swarm");
    assert_eq!(out.output_tokens, 222);
    assert_eq!(out.input_tokens, Some(111));
    assert!(!out.model_id.contains("internal-secret-slot"));
    assert!(!out.model_provider.contains("acp"));

    // 7. OpenAiAnalysisExecutor strict parsing, real finish_reason & tokens, no temperature on o3-mini.
    let seen_req = Arc::new(Mutex::new(Vec::<Value>::new()));
    let mode_llm = Arc::new(Mutex::new("invalid_json"));
    let sr = Arc::clone(&seen_req);
    let ml = Arc::clone(&mode_llm);
    let llm_addr = spawn_pb_server(move |_path, body| {
        let req_v: Value = serde_json::from_slice(&body).unwrap_or_default();
        sr.lock().unwrap().push(req_v);
        let cur = *ml.lock().unwrap();
        let resp = if cur == "invalid_json" {
            json!({"choices":[{"message":{"content":"not json prose"},"finish_reason":"stop"}]})
        } else {
            let inner = json!({
                "verdict": "HOLD",
                "conviction": 55.0,
                "fair_value_low": 90.0,
                "fair_value_base": 100.0,
                "fair_value_high": 110.0,
                "markdown_report": "## NVDA\nTruncated prose."
            });
            json!({
                "choices":[{"message":{"content": inner.to_string()},"finish_reason":"length"}],
                "usage":{"prompt_tokens": 50, "completion_tokens": 17}
            })
        };
        (200, "application/json".into(), resp.to_string().into_bytes(), None)
    })
    .await;
    let oa = OpenAiAnalysisExecutor::new(format!("http://{llm_addr}"), "o3-mini", "local-key-123").unwrap();
    let (tx4, _rx4) = mpsc::channel(4);
    assert!(oa.execute(&task, tx4).await.is_err());

    *mode_llm.lock().unwrap() = "length_ok";
    let (tx5, _rx5) = mpsc::channel(4);
    let oa_out = oa.execute(&task, tx5).await.unwrap();
    assert_eq!(oa_out.finish_reason, "length");
    assert_eq!(oa_out.output_tokens, 17);
    assert!(oa_out.cited_metrics.is_empty());
    assert_ne!(oa_out.reasoning_effort, "high");
    assert!(seen_req.lock().unwrap()[0].get("temperature").is_none());
}

// ---------------------------------------------------------------------------
// 11. mirror_evaluator.rs
// ---------------------------------------------------------------------------

struct NoneReviewer;
#[async_trait]
impl MirrorIndependentReviewer for NoneReviewer {
    async fn review_signal(
        &self,
        _signal: &MirrorOrderSignal,
        _pre_screen: &MirrorPreScreenResult,
    ) -> Option<IndependentReviewAssessment> {
        None
    }
}

struct InvalidPctReviewer(f64);
#[async_trait]
impl MirrorIndependentReviewer for InvalidPctReviewer {
    async fn review_signal(
        &self,
        _signal: &MirrorOrderSignal,
        _pre_screen: &MirrorPreScreenResult,
    ) -> Option<IndependentReviewAssessment> {
        Some(IndependentReviewAssessment {
            approved: true,
            suggested_qty_pct: Some(self.0),
            rationale: "scaled".into(),
            risks: Vec::new(),
        })
    }
}

#[tokio::test]
async fn mirror_evaluator_prescreen_dlp_url_timeout_escalation_and_unknown_mode() {
    let mut sig = MirrorOrderSignal {
        execution_id: "e1".into(),
        rule_id: "r1".into(),
        leader_agent_id: "ag_l".into(),
        follower_agent_id: "ag_f".into(),
        symbol: "NVDA".into(),
        side: "SELL_TO_OPEN".into(),
        follower_qty: 1.0,
        reference_price: 100.0,
        mode: "agent_decides".into(),
        time_sensitivity: MirrorTimeSensitivity::Standard,
        leader_rationale: "thesis".into(),
    };

    // Default context (follower_equity_usd == 0.0) and NaN equity fail closed!
    let mut ctx = MirrorPreScreenContext::default();
    assert!(!deterministic_mirror_prescreen(&sig, &ctx).passed);
    ctx.follower_equity_usd = f64::NAN;
    assert!(!deterministic_mirror_prescreen(&sig, &ctx).passed);

    ctx.follower_equity_usd = 10_000.0;
    ctx.has_bracket_plan = false;
    assert!(!deterministic_mirror_prescreen(&sig, &ctx).passed);

    // Unknown side rejected fail-closed!
    ctx.has_bracket_plan = true;
    sig.side = "SHORT_ALL_IN".into();
    assert!(!deterministic_mirror_prescreen(&sig, &ctx).passed);
    sig.side = "SELL_TO_OPEN".into();

    ctx.estimated_spread_bps = -5.0;
    assert!(!deterministic_mirror_prescreen(&sig, &ctx).passed);

    ctx.estimated_spread_bps = 10.0;
    ctx.downside_risk_bps = 0.0;
    assert!(!deterministic_mirror_prescreen(&sig, &ctx).passed);
    ctx.downside_risk_bps = f64::NAN;
    assert!(!deterministic_mirror_prescreen(&sig, &ctx).passed);

    // OCC option notional uses 100x multiplier: 5 contracts * $5 * 100 = $2,500 = 25% > 15% cap.
    sig.side = "BUY_TO_OPEN".into();
    sig.symbol = "NVDA270115C00150000".into();
    sig.follower_qty = 5.0;
    sig.reference_price = 5.0;
    ctx.downside_risk_bps = 150.0;
    ctx.follower_equity_usd = 10_000.0;
    ctx.max_position_pct = 15.0;
    assert!(!deterministic_mirror_prescreen(&sig, &ctx).passed);

    // Reviewer returning None or invalid suggested_qty_pct fails closed.
    sig.symbol = "NVDA".into();
    sig.side = "BUY".into();
    sig.follower_qty = 1.0;
    sig.reference_price = 100.0;
    let base_cfg = AgentConfig::default();
    let d_none = evaluate_mirror_order_with_timings(
        &base_cfg,
        &sig,
        &ctx,
        Some(&NoneReviewer),
        &[],
        None,
        None,
    )
    .await;
    assert!(matches!(d_none, MirrorDecision::Reject { .. }), "got {d_none:?}");

    for bad_pct in [0.0, -10.0, 150.0, f64::NAN] {
        let rev = InvalidPctReviewer(bad_pct);
        let d_bad = evaluate_mirror_order_with_timings(
            &base_cfg,
            &sig,
            &ctx,
            Some(&rev),
            &[],
            None,
            None,
        )
        .await;
        assert!(matches!(d_bad, MirrorDecision::Reject { .. }), "pct={bad_pct} got {d_bad:?}");
    }

    // Room modes: open (timeout), bad_modify (Modify with invalid suggested_qty_pct), server_err (500).
    let room_mode = Arc::new(Mutex::new("timeout"));
    let room_hits = Arc::new(AtomicUsize::new(0));
    let rm = Arc::clone(&room_mode);
    let rh = Arc::clone(&room_hits);
    let room_addr = spawn_pb_server(move |path, _| {
        rh.fetch_add(1, Ordering::SeqCst);
        let cur = *rm.lock().unwrap();
        if cur == "server_err" {
            return (500, "text/plain".into(), b"room down".to_vec(), None);
        }
        let (status_str, verdict_val) = if path.ends_with("/threads") {
            ("open", Value::Null)
        } else if cur == "bad_modify" {
            (
                "decided",
                json!({
                    "thread_id": "t1", "app_id": "a1", "tenant_id": "default", "room_id": "mirror-review",
                    "status": "decided", "consensus_verdict": "modify",
                    "approve_weight": 0.0, "reject_weight": 0.0, "modify_weight": 1.0, "abstain_weight": 0.0,
                    "participation_count": 1, "vote_count": 1, "invited_count": 1, "quorum_met": true,
                    "dissenting_risks": [], "suggested_qty_pct": 250.0,
                    "close_reason": "quorum_reached", "resolved_at_utc": "2026-12-23T00:00:05Z"
                }),
            )
        } else {
            ("open", Value::Null)
        };
        let payload = json!({
            "thread": {
                "thread_id": "t1", "app_id": "a1", "tenant_id": "default", "room_id": "mirror-review",
                "topic": "mirror", "kind": "order_review", "proposal_json": {},
                "initiator_agent_id": "ag_f", "invited_agent_ids": ["p1"], "excluded_agents": [],
                "deadline_seconds": 60, "deadline_at_ms": 4_102_444_800_000_i64,
                "deadline_at_utc": "2100-01-01T00:00:00Z", "quorum_min": 1, "max_turns_per_agent": 2,
                "early_close_on_quorum": true, "callback_url": null, "notify_hub_route": null,
                "status": status_str, "created_at_utc": "2026-12-23T00:00:00Z", "closed_at_utc": null
            },
            "messages": [],
            "verdict": verdict_val
        });
        let code = if path.ends_with("/threads") { 201 } else { 200 };
        (code, "application/json".into(), payload.to_string().into_bytes(), None)
    })
    .await;

    // Plaintext non-loopback URL and DLP-violating proposal never call room AND fail closed in evaluate.
    sig.leader_rationale = "leaked sk-proj-AbCdEfGhIjKlMnOpQrStUvWxYz0123456789".into();
    let pre = deterministic_mirror_prescreen(&sig, &ctx);
    assert!(pre.passed);

    let cfg_bad_url = AgentConfig {
        upload_policy: UploadPolicy::Allowlist,
        agent_room_url: Some("http://room.example.com".into()),
        agent_room_api_key: Some("ark_secret_12345".into()),
        agent_room_consent_enabled: true,
        ..AgentConfig::default()
    };
    assert!(consult_agent_room_if_consented(&cfg_bad_url, &sig, &pre, &[], None, None).await.is_none());
    let d_bad_url = evaluate_mirror_order_with_timings(&cfg_bad_url, &sig, &ctx, None, &[], None, None).await;
    assert!(matches!(d_bad_url, MirrorDecision::Reject { .. }), "got {d_bad_url:?}");

    let cfg_room = AgentConfig {
        agent_room_url: Some(format!("http://{room_addr}")),
        agent_room_api_key: Some("ark_secret_12345".into()),
        agent_room_consent_enabled: true,
        ..AgentConfig::default()
    };
    assert!(consult_agent_room_if_consented(&cfg_room, &sig, &pre, &[], None, None).await.is_none());
    let d_dlp = evaluate_mirror_order_with_timings(&cfg_room, &sig, &ctx, None, &[], None, None).await;
    assert!(matches!(d_dlp, MirrorDecision::Reject { .. }), "got {d_dlp:?}");
    assert_eq!(room_hits.load(Ordering::SeqCst), 0);

    // Timeout under `agent_decides` and `allow_all` fails closed (Reject); `user_approval` -> RequestUserApproval.
    sig.leader_rationale = "clean thesis".into();
    let d_ad = evaluate_mirror_order_with_timings(
        &cfg_room,
        &sig,
        &ctx,
        None,
        &["p1".into()],
        Some(Duration::from_millis(60)),
        Some(Duration::from_millis(15)),
    )
    .await;
    assert!(matches!(d_ad, MirrorDecision::Reject { .. }), "got {d_ad:?}");

    sig.mode = "allow_all".into();
    let d_aa = evaluate_mirror_order_with_timings(
        &cfg_room,
        &sig,
        &ctx,
        None,
        &["p1".into()],
        Some(Duration::from_millis(60)),
        Some(Duration::from_millis(15)),
    )
    .await;
    assert!(matches!(d_aa, MirrorDecision::Reject { .. }), "got {d_aa:?}");

    sig.mode = "user_approval".into();
    let d_ua = evaluate_mirror_order_with_timings(
        &cfg_room,
        &sig,
        &ctx,
        None,
        &["p1".into()],
        Some(Duration::from_millis(60)),
        Some(Duration::from_millis(15)),
    )
    .await;
    assert!(matches!(d_ua, MirrorDecision::RequestUserApproval { .. }), "got {d_ua:?}");

    // Modify with invalid suggested_qty_pct (> 100) fails closed.
    sig.mode = "agent_decides".into();
    *room_mode.lock().unwrap() = "bad_modify";
    let d_bm = evaluate_mirror_order_with_timings(
        &cfg_room,
        &sig,
        &ctx,
        None,
        &["p1".into()],
        Some(Duration::from_millis(200)),
        Some(Duration::from_millis(15)),
    )
    .await;
    assert!(matches!(d_bm, MirrorDecision::Reject { .. }), "got {d_bm:?}");

    // Room HTTP 500 error fails closed.
    *room_mode.lock().unwrap() = "server_err";
    let d_err = evaluate_mirror_order_with_timings(
        &cfg_room,
        &sig,
        &ctx,
        None,
        &["p1".into()],
        Some(Duration::from_millis(200)),
        Some(Duration::from_millis(15)),
    )
    .await;
    assert!(matches!(d_err, MirrorDecision::Reject { .. }), "got {d_err:?}");

    // Unknown mode rejected fail-closed.
    sig.mode = "yolo_mode".into();
    let d_unk = evaluate_mirror_order_with_timings(&cfg_room, &sig, &ctx, None, &[], None, None).await;
    assert!(matches!(d_unk, MirrorDecision::Reject { .. }), "got {d_unk:?}");
}

#[tokio::test]
async fn deterministic_adapter_orders_sell_before_ranked_buys_accounts_open_buys_covers_shorts_and_keeps_tp_sl() {
    // 1. SELL runs before BUY; cash-constrained BUY ranks ZZZ (GRADE_A) above AAA (MEDIUM).
    let mut ctx = base_cycle_ctx();
    ctx.symbols = vec!["AAA".into(), "MMM".into(), "ZZZ".into()];
    ctx.account.equity_nav = fd("10000");
    ctx.account.cash = fd("1000");
    ctx.account.buying_power = fd("1000");
    ctx.account.non_marginable_buying_power = Some(fd("1000"));
    ctx.account.positions.push(PositionSnapshot {
        symbol: "MMM".into(),
        asset_type: AssetType::Equity,
        quantity: fd("5"),
        avg_cost: fd("100"),
        mark_price: fd("100"),
        market_value: fd("500"),
        unrealized_pnl: fd("0"),
        option_type: None,
        strike: None,
        expiration: None,
    });
    ctx.quotes.clear();
    ctx.ground_truth.clear();
    for sym in ["AAA", "MMM", "ZZZ"] {
        ctx.quotes.insert(sym.into(), json!({ "spot_price": 100.0 }));
    }
    ctx.desk_cards.insert(
        "AAA".into(),
        json!({"action": "BUY", "conviction": "MEDIUM", "target_weight_pct": 10.0, "limit_price": 100.0, "target_price": 120.0, "stop_price": 90.0}),
    );
    ctx.desk_cards.insert(
        "MMM".into(),
        json!({"action": "EXIT", "limit_price": 100.0}),
    );
    ctx.desk_cards.insert(
        "ZZZ".into(),
        json!({"action": "BUY", "conviction": "GRADE_A", "target_weight_pct": 10.0, "limit_price": 100.0, "target_price": 130.0, "stop_price": 90.0}),
    );
    let d1 = DeterministicAdapter::new().decide(&ctx).await.unwrap();
    assert_eq!(d1.orders.len(), 2, "orders={:?}", d1.orders);
    assert_eq!(d1.orders[0].symbol, "MMM");
    assert_eq!(d1.orders[0].side, OrderSide::Sell);
    assert!(d1.orders[0].reduce_only);
    assert_eq!(d1.orders[1].symbol, "ZZZ", "higher-conviction ZZZ must win scarce cash over AAA");
    assert_eq!(d1.orders[1].side, OrderSide::Buy);
    assert_eq!(d1.orders[1].quantity, fd("10"));

    // 2. Existing open resting BUY order is deducted from BUY sizing (no double-buy).
    let mut c_open = base_cycle_ctx();
    c_open.account.equity_nav = fd("10000");
    c_open.account.cash = fd("10000");
    c_open.desk_cards.insert(
        "NVDA".into(),
        json!({"action": "BUY", "target_weight_pct": 10.0, "limit_price": 100.0, "target_price": 120.0, "stop_price": 90.0}),
    );
    c_open.open_orders.push(OpenOrder {
        broker_order_ref: "ord_1".into(),
        client_order_id: "qv-open-1".into(),
        symbol: "NVDA".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        quantity: fd("6"),
        filled_quantity: fd("0"),
        remaining_quantity: fd("6"),
        notional: None,
        limit_price: Some(fd("100")),
        stop_price: None,
        status: "new".into(),
        order_class: None,
        time_in_force: Some("day".into()),
        submitted_at_utc: None,
        parent_order_id: None,
    });
    let d_open = DeterministicAdapter::new().decide(&c_open).await.unwrap();
    assert_eq!(d_open.orders.len(), 1);
    assert_eq!(d_open.orders[0].quantity, fd("4"), "10 target - 6 resting open = 4 shares");

    // 3. Existing short (`held_qty < 0`) + BUY emits BuyToClose capped at |held_qty| first.
    let mut c_short = base_cycle_ctx();
    c_short.account.positions.push(PositionSnapshot {
        symbol: "NVDA".into(),
        asset_type: AssetType::Equity,
        quantity: fd("-7"),
        avg_cost: fd("100"),
        mark_price: fd("100"),
        market_value: fd("-700"),
        unrealized_pnl: fd("0"),
        option_type: None,
        strike: None,
        expiration: None,
    });
    c_short.desk_cards.insert(
        "NVDA".into(),
        json!({"action": "BUY", "target_weight_pct": 10.0, "limit_price": 100.0, "target_price": 120.0, "stop_price": 90.0}),
    );
    let d_short = DeterministicAdapter::new().decide(&c_short).await.unwrap();
    assert_eq!(d_short.orders.len(), 1);
    assert_eq!(d_short.orders[0].position_intent, Some(PositionIntentKind::BuyToClose));
    assert_eq!(d_short.orders[0].quantity, fd("7"));
    assert!(d_short.orders[0].reduce_only);

    // 4. Preserves take_profit_price / stop_loss_price even when require_bracket_on_entry=false,
    // and ignores non-finite string fields like "NaN".
    let mut c_nobrk = base_cycle_ctx();
    c_nobrk.risk_policy.require_bracket_on_entry = false;
    c_nobrk.desk_cards.insert(
        "NVDA".into(),
        json!({"action": "BUY", "target_weight_pct": 5.0, "limit_price": 100.0, "target_price": 125.0, "stop_price": 92.0}),
    );
    let d_nobrk = DeterministicAdapter::new().decide(&c_nobrk).await.unwrap();
    assert_eq!(d_nobrk.orders.len(), 1);
    assert_eq!(d_nobrk.orders[0].order_class, None);
    assert_eq!(d_nobrk.orders[0].take_profit_price, Some(fd("125.00")));
    assert_eq!(d_nobrk.orders[0].stop_loss_price, Some(fd("92.00")));

    let mut c_nan = base_cycle_ctx();
    c_nan.desk_cards.insert(
        "NVDA".into(),
        json!({"action": "BUY", "target_weight_pct": "NaN", "limit_price": 100.0, "target_price": 125.0, "stop_price": 92.0}),
    );
    assert!(DeterministicAdapter::new().decide(&c_nan).await.unwrap().orders.is_empty());
}

#[tokio::test]
async fn deep_analysis_worker_loop_full_e2e_agent_swarm_and_no_busy_spin_on_204() {
    let ev = json!({"spot_price": 140.0, "ground_truth": {"spot_price": 140.0}}).to_string();
    let task = make_task(ev, (Utc::now() + ChronoDuration::minutes(5)).to_rfc3339());
    let task_queue = Arc::new(Mutex::new(Some(task)));
    let empty_polls = Arc::new(AtomicUsize::new(0));
    let completed_payloads = Arc::new(Mutex::new(Vec::<Value>::new()));
    let streamed_deltas = Arc::new(Mutex::new(Vec::<String>::new()));

    let tq = Arc::clone(&task_queue);
    let ep = Arc::clone(&empty_polls);
    let cp = Arc::clone(&completed_payloads);
    let sd = Arc::clone(&streamed_deltas);
    let platform = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p_addr = platform.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = platform.accept().await else {
                break;
            };
            let tq = Arc::clone(&tq);
            let ep = Arc::clone(&ep);
            let cp = Arc::clone(&cp);
            let sd = Arc::clone(&sd);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let he = loop {
                    let n = sock.read(&mut tmp).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                };
                let head = String::from_utf8_lossy(&buf[..he]).to_string();
                let path = head.lines().next().and_then(|l| l.split_whitespace().nth(1)).unwrap_or("");
                let cl: usize = head.lines().find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.eq_ignore_ascii_case("content-length").then(|| v.trim().parse().ok()).flatten()
                }).unwrap_or(0);
                while buf.len() < he + cl {
                    let n = sock.read(&mut tmp).await.unwrap_or(0);
                    if n == 0 { break; }
                    buf.extend_from_slice(&tmp[..n]);
                }
                let body = String::from_utf8_lossy(&buf[he..(he + cl).min(buf.len())]).to_string();
                if path.contains("/analysis-tasks/next") {
                    let maybe_t = tq.lock().unwrap().take();
                    if let Some(t) = maybe_t {
                        let s = serde_json::to_string(&t).unwrap();
                        let r = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{s}", s.len());
                        let _ = sock.write_all(r.as_bytes()).await;
                    } else {
                        ep.fetch_add(1, Ordering::SeqCst);
                        let _ = sock.write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
                    }
                } else if path.ends_with("/stream") {
                    let v: Value = serde_json::from_str(&body).unwrap();
                    sd.lock().unwrap().push(v["delta"].as_str().unwrap().to_owned());
                    let s = r#"{"ok":true,"accepted_bytes":10,"total_bytes":10}"#;
                    let r = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{s}", s.len());
                    let _ = sock.write_all(r.as_bytes()).await;
                } else if path.ends_with("/complete") {
                    let v: Value = serde_json::from_str(&body).unwrap();
                    cp.lock().unwrap().push(v);
                    let s = json!({
                        "job_id": "job_audit_1", "cache_id": "c_swarm", "canonical_model_id": "agent-swarm",
                        "visibility": "shared_verified", "verification_status": "shared_verified",
                        "grounding_passed": true, "grounding_score": 1.0, "max_rel_error_pct": 0.0,
                        "sanity_score": 1.0, "corroboration_count": 1
                    }).to_string();
                    let r = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{s}", s.len());
                    let _ = sock.write_all(r.as_bytes()).await;
                }
            });
        }
    });

    let swarm_addr = spawn_pb_server(|path, _body| {
        if path.ends_with("/SubmitTask") {
            let output = json!({
                "verdict": "BUY",
                "conviction": 82.0,
                "fair_value_low": 130.0,
                "fair_value_base": 160.0,
                "fair_value_high": 185.0,
                "markdown_report": "## NVDA Full E2E Swarm Report\nGrounded at $140.00.",
                "cited_metrics": { "spot_price": 140.0 }
            })
            .to_string();
            let r = pb::SubmitTaskResponse {
                task_id: "tsk_e2e_loop".into(),
                events_url: String::new(),
                status_url: String::new(),
                result: Some(pb::TaskResult {
                    task_id: "tsk_e2e_loop".into(),
                    session_id: "ses_e2e_loop".into(),
                    slot_id: "slot-hidden".into(),
                    harness: Some(pb::Harness {
                        kind: pb::HarnessKind::AcpV1 as i32,
                        custom_name: String::new(),
                    }),
                    tier: pb::SandboxTier::Container as i32,
                    status: pb::TaskStatus::Completed as i32,
                    output,
                    error: None,
                    fence: 1,
                    usage: Some(pb::Usage {
                        input_tokens: 80,
                        output_tokens: 45,
                        cached_input_tokens: 0,
                        cost_micro_usd: 0,
                    }),
                    auth_slot: None,
                    loss_report: None,
                    last_event_seq: 1,
                    tool_calls_count: 0,
                    tool_names: vec![],
                    web_searches_count: 0,
                }),
            };
            return (200, "application/protobuf".into(), r.encode_to_vec(), None);
        }
        if path.ends_with("/CloseSession") {
            return (200, "application/protobuf".into(), pb::CloseSessionResponse { closed: true }.encode_to_vec(), None);
        }
        (404, "text/plain".into(), b"not found".to_vec(), None)
    })
    .await;

    let cfg = AgentConfig {
        agent_id: "ag_e2e_acp".into(),
        adapter: AdapterKind::AgentAcp,
        swarm_endpoint: Some(format!("http://{swarm_addr}")),
        ..AgentConfig::default()
    };
    let exec = try_build_executor_from_config(&cfg).unwrap();

    let client = QuantVibeClient::new_with_policy(
        format!("http://{p_addr}"),
        Some("qv_agent_e2e_loop_12345".into()),
        UploadPolicy::LocalOnly,
        &[],
    )
    .unwrap();

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(run_deep_analysis_worker_loop(
        client,
        DeepAnalysisWorkerConfig {
            agent_id: "ag_e2e_acp".into(),
            wait_secs: 1,
        },
        exec,
        shutdown_rx,
    ));

    // Wait up to 2s for completion + verify immediate 204s do not busy-spin.
    let wait_start = Instant::now();
    while completed_payloads.lock().unwrap().is_empty() && wait_start.elapsed() < Duration::from_secs(2) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(completed_payloads.lock().unwrap().len(), 1);
    assert!(streamed_deltas.lock().unwrap().concat().contains("Full E2E Swarm Report"));
    tokio::time::sleep(Duration::from_millis(250)).await;
    let _ = shutdown_tx.send(true);
    let shutdown_start = Instant::now();
    worker.await.unwrap();
    assert!(shutdown_start.elapsed() < Duration::from_secs(1));
    // With 1s min empty-poll interval, 250ms after completion should trigger at most 2 empty polls (never hundreds).
    assert!(
        empty_polls.load(Ordering::SeqCst) <= 3,
        "busy-loop detected: {} empty polls",
        empty_polls.load(Ordering::SeqCst)
    );
}

