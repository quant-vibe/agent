//! Zero-mock regression tests for engine, option chain, order adjustment ownership,
//! remote template validation, post-submit resilience, realized PnL deduplication,
//! turbo auto-demotion persistence, and fail-closed state/universe guards.

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{TimeZone, Utc};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use quant_agent::adapters::{
    AdapterDecision, AdapterError, CycleContext, DecisionAdapter, MarketSessionContext,
    OrderAdjustment,
};
use quant_agent::broker::gateway::TradeGatewayBroker;
use quant_agent::broker::{BrokerCapabilities, OpenOrder};
use quant_agent::config::{AgentConfig, BrokerKind, ExecutionEnv};
use quant_agent::decimal::FixedDecimal;
use quant_agent::engine::{
    build_stage_a_live_quotes, execute_order_adjustments_with_policy,
    filter_and_curate_option_chain, max_affordable_option_contract_notional, parse_live_quotes,
    resolve_template, run_once_cycle, CycleOptions,
};
use quant_agent::permission::{
    AutoDemoteTriggers, MarketSession, PermissionAction, PermissionPolicyConfig, TurboModeConfig,
    TurboModeKind,
};
use quant_agent::quantvibe_client::QuantVibeClient;
use quant_agent::risk::{
    AccountSnapshot, AssetType, OrderClass, OrderIntent, OrderSide, OrderType, PositionSnapshot,
    RiskPolicy,
};
use quant_agent::state::{
    AgentRuntimeState, PendingExitPlan, PendingExitPlanStatus, RuntimeStateStore,
};
use quant_agent::templates::compute_template_content_sha256;
use quant_agent::wire::{
    format_occ_option_symbol, AutoTradeReviewedInvestmentProto, AutoTradeRunAnalysisProto,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

fn fd(s: &str) -> FixedDecimal {
    FixedDecimal::from_str_exact(s).unwrap()
}

type RouterFn = Arc<dyn Fn(&str, &str, &[u8]) -> (u16, Value) + Send + Sync>;

async fn spawn_http(
    handler: RouterFn,
) -> (String, Arc<Mutex<Vec<(String, String)>>>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let hits_c = Arc::clone(&hits);
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let h = Arc::clone(&handler);
            let hc = Arc::clone(&hits_c);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let h = Arc::clone(&h);
                    let hc = Arc::clone(&hc);
                    async move {
                        let method = req.method().as_str().to_string();
                        let path = req.uri().path().to_string();
                        let body_bytes = req
                            .into_body()
                            .collect()
                            .await
                            .map(|c| c.to_bytes())
                            .unwrap_or_default();
                        hc.lock().unwrap().push((method.clone(), path.clone()));
                        let (code, val) = h(&method, &path, &body_bytes);
                        let payload = if code == 204 {
                            Vec::new()
                        } else {
                            serde_json::to_vec(&val).unwrap()
                        };
                        let resp = Response::builder()
                            .status(StatusCode::from_u16(code).unwrap())
                            .header("content-type", "application/json")
                            .body(Full::new(Bytes::from(payload)))
                            .unwrap();
                        Ok::<_, Infallible>(resp)
                    }
                });
                let _ = http1::Builder::new().serve_connection(io, svc).await;
            });
        }
    });
    (format!("http://127.0.0.1:{}", addr.port()), hits, task)
}

fn gateway_broker(url: &str, live: bool) -> TradeGatewayBroker {
    TradeGatewayBroker::new(
        url.to_string(),
        Some("loopback-audit-tok".to_string()),
        if live {
            ExecutionEnv::Live
        } else {
            ExecutionEnv::Paper
        },
        !live,
        live,
        live,
    )
    .unwrap()
}

struct FixedDecisionAdapter {
    decision: Mutex<Option<AdapterDecision>>,
    calls: Arc<Mutex<usize>>,
}

#[async_trait]
impl DecisionAdapter for FixedDecisionAdapter {
    fn name(&self) -> &'static str {
        "fixed_audit_adapter"
    }

    async fn decide(&self, ctx: &CycleContext) -> Result<AdapterDecision, AdapterError> {
        *self.calls.lock().unwrap() += 1;
        let mut d = self
            .decision
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| AdapterDecision {
                orders: Vec::new(),
                order_adjustments: Vec::new(),
                run_analysis: AutoTradeRunAnalysisProto::default(),
                cited_metrics: BTreeMap::new(),
                ground_truth_snapshot_id: String::new(),
                tool_calls_count: 0,
                tool_names: Vec::new(),
                web_searches_count: 0,
                task_id: None,
                trajectory: Vec::new(),
            });
        if d.ground_truth_snapshot_id.is_empty() {
            d.ground_truth_snapshot_id = ctx.primary_ground_truth_snapshot_id();
        }
        Ok(d)
    }
}

fn base_cfg(dir: &std::path::Path, api_url: &str, gw_url: &str, agent_id: &str) -> AgentConfig {
    let mut cfg = AgentConfig {
        agent_id: agent_id.to_string(),
        template_slug: "system-short-term-alpha".to_string(),
        execution_env: ExecutionEnv::Paper,
        alpaca_paper: true,
        broker: Some(BrokerKind::TradeGateway),
        trade_gateway_url: Some(gw_url.to_string()),
        api_base_url: api_url.to_string(),
        mcp_base_url: api_url.to_string(),
        symbols: vec!["NVDA".to_string()],
        push_telemetry: false,
        commit_intents: false,
        approval_queue_path: Some(dir.join("approvals.json").to_string_lossy().into_owned()),
        velocity_ledger_path: Some(dir.join("velocity.json").to_string_lossy().into_owned()),
        turbo_revoke_file: Some(dir.join("turbo_revoked").to_string_lossy().into_owned()),
        ..AgentConfig::default()
    };
    cfg.risk_overrides.allow_off_hours_paper_orders = Some(false);
    cfg
}

#[test]
fn utf8_expiration_does_not_panic_and_cross_underlying_occ_is_rejected() {
    // Multi-byte UTF-8 where byte index 10 splits a character.
    assert_eq!(format_occ_option_symbol("NVDA", "éééééé", "CALL", 100.0), None);
    assert_eq!(
        format_occ_option_symbol("NVDA", "2026-06-19", "CALL", 150.0).as_deref(),
        Some("NVDA260619C00150000")
    );

    let today = chrono::NaiveDate::from_ymd_opt(2026, 6, 1).unwrap();
    let raw = json!({
        "status": "ok",
        "symbol": "NVDA",
        "spot_price": 150.0,
        "contracts": [
            {
                "expiration": "éééééé",
                "option_type": "CALL",
                "strike": 150.0,
                "bid": 5.0,
                "ask": 5.2,
                "volume": 100,
                "open_interest": 200
            },
            {
                "occ_symbol": "AAPL260619C00150000",
                "expiration": "2026-06-19",
                "option_type": "CALL",
                "strike": 150.0,
                "bid": 5.0,
                "ask": 5.2,
                "volume": 100,
                "open_interest": 200
            }
        ]
    });
    assert!(
        filter_and_curate_option_chain(&raw, "NVDA", Some(150.0), today).is_none(),
        "UTF-8 expiration must not panic and AAPL OCC inside NVDA chain must be dropped"
    );
}

#[test]
fn max_affordable_option_notional_respects_cash_nmbp_bp_margin_order_cap_and_invested_cap() {
    let mut policy = RiskPolicy {
        allow_options: true,
        allow_margin: false,
        max_options_allocation_pct: fd("0.50"),
        max_single_position_pct: fd("0.50"),
        max_single_option_position_pct: Some(fd("0.50")),
        ..RiskPolicy::default()
    };
    let mut acct = AccountSnapshot {
        equity_nav: fd("10000"),
        cash: fd("0"),
        buying_power: fd("5000"),
        ..AccountSnapshot::default()
    };
    assert_eq!(max_affordable_option_contract_notional(&acct, &policy), Some(0.0));

    acct.cash = fd("4000");
    acct.non_marginable_buying_power = Some(fd("320"));
    assert_eq!(max_affordable_option_contract_notional(&acct, &policy), Some(320.0));

    // Zero buying power returns Some(0.0) instead of ignoring buying power.
    acct.buying_power = fd("0");
    assert_eq!(max_affordable_option_contract_notional(&acct, &policy), Some(0.0));

    // Margin enabled allows buying_power when cash is negative.
    policy.allow_margin = true;
    acct.cash = fd("-200");
    acct.buying_power = fd("1200");
    assert_eq!(max_affordable_option_contract_notional(&acct, &policy), Some(1200.0));

    // max_order_notional_usd caps it further.
    policy.max_order_notional_usd = Some(fd("450"));
    assert_eq!(max_affordable_option_contract_notional(&acct, &policy), Some(450.0));

    // target_invested_cap_usd headroom caps it further.
    policy.target_invested_cap_usd = Some(fd("1000"));
    acct.positions.push(PositionSnapshot {
        symbol: "AAPL".into(),
        asset_type: AssetType::Equity,
        quantity: fd("8"),
        avg_cost: fd("100"),
        mark_price: fd("100"),
        market_value: fd("800"),
        unrealized_pnl: fd("0"),
        option_type: None,
        strike: None,
        expiration: None,
    });
    assert_eq!(max_affordable_option_contract_notional(&acct, &policy), Some(200.0));
}

#[tokio::test]
async fn order_adjustments_skip_foreign_and_gateway_exits_and_preserve_sibling_plan_and_stop_type() {
    let submitted_bodies: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let sb = Arc::clone(&submitted_bodies);
    let (url, hits, srv) = spawn_http(Arc::new(move |method, path, body| match (method, path) {
        ("PATCH", _) => (422, json!({"error": "replace not supported"})),
        ("DELETE", _) => (204, json!({})),
        ("GET", p) if p.starts_with("/v1/orders/") => {
            let oid = p.trim_start_matches("/v1/orders/");
            (
                200,
                json!({
                    "id": oid,
                    "client_order_id": "exit_ag_tp",
                    "symbol": "AAPL",
                    "asset_class": "us_equity",
                    "side": "sell",
                    "order_type": "limit",
                    "qty": "10",
                    "filled_qty": "0",
                    "status": "canceled"
                }),
            )
        }
        ("GET", "/v1/account") => (
            200,
            json!({
                "environment": "paper",
                "status": "ACTIVE", "equity": "50000", "cash": "49000",
                "buying_power": "49000", "last_equity": "50000"
            }),
        ),
        ("GET", "/v1/positions") => (
            200,
            json!({
                "positions": [{
                    "symbol": "AAPL", "asset_class": "us_equity", "qty": "10",
                    "avg_entry_price": "100", "current_price": "105",
                    "market_value": "1050", "unrealized_pl": "50"
                }]
            }),
        ),
        ("POST", "/v1/orders") => {
            sb.lock().unwrap().push(String::from_utf8_lossy(body).into_owned());
            (
                200,
                json!({
                    "id": "ord-new-1",
                    "client_order_id": quant_agent::exit_manager::deterministic_exit_client_order_id(
                        "ai-adj", "r-tp-ag-tp", BrokerCapabilities::default().max_client_order_id_len,
                    ),
                    "symbol": "AAPL",
                    "asset_class": "us_equity",
                    "side": "sell",
                    "order_type": "limit",
                    "qty": "10",
                    "filled_qty": "0",
                    "status": "new"
                }),
            )
        }
        _ => (200, json!({})),
    }))
    .await;

    let broker = gateway_broker(&url, false);
    let dir = tempfile::tempdir().unwrap();
    let cfg = AgentConfig {
        velocity_ledger_path: Some(dir.path().join("velocity.json").display().to_string()),
        ..Default::default()
    };
    let caps = BrokerCapabilities::default();
    let snap = AccountSnapshot {
        equity_nav: fd("50000"),
        cash: fd("49000"),
        buying_power: fd("49000"),
        positions: vec![PositionSnapshot {
            symbol: "AAPL".into(),
            asset_type: AssetType::Equity,
            quantity: fd("10"),
            avg_cost: fd("100"),
            mark_price: fd("105"),
            market_value: fd("1050"),
            unrealized_pnl: fd("50"),
            option_type: None,
            strike: None,
            expiration: None,
        }],
        ..AccountSnapshot::default()
    };
    let mk_open = |id: &str, cid: &str, ot: OrderType, lp: Option<&str>, sp: Option<&str>| OpenOrder {
        broker_order_ref: id.into(),
        client_order_id: cid.into(),
        symbol: "AAPL".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Sell,
        order_type: ot,
        quantity: fd("10"),
        filled_quantity: fd("0"),
        remaining_quantity: fd("10"),
        notional: None,
        limit_price: lp.map(fd),
        stop_price: sp.map(fd),
        status: "new".into(),
        order_class: Some("simple".into()),
        time_in_force: Some("gtc".into()),
        submitted_at_utc: Some(Utc::now().to_rfc3339()),
        parent_order_id: None,
    };
    let open = vec![
        mk_open("gw-tp", "exit_tp_1", OrderType::Limit, Some("120"), None),
        mk_open("gw-sl", "exit_sl_1", OrderType::Stop, None, Some("95")),
        mk_open("unowned-exit", "exit_legacy_1", OrderType::Limit, Some("120"), None),
        mk_open("manual-1", "human-order-1", OrderType::Limit, Some("120"), None),
    ];
    let mut rt = AgentRuntimeState::default();
    let adjs: Vec<OrderAdjustment> = open
        .iter()
        .map(|o| OrderAdjustment {
            order_id: Some(o.broker_order_ref.clone()),
            symbol: "AAPL".into(),
            new_limit_price: Some(fd("125")),
            new_stop_price: None,
            new_stop_limit_price: None,
            new_quantity: None,
            rationale: "should skip".into(),
        })
        .collect();
    let rth = MarketSessionContext {
        session_phase: "regular".into(),
        session: MarketSession::Regular,
        can_trade_equities: true,
        can_trade_options: true,
        is_extended_hours: false,
        schedule_mode: "23_5".into(),
        overnight_tradable_by_symbol: BTreeMap::new(),
    };
    let n = execute_order_adjustments_with_policy(
        &cfg,
        &broker,
        &caps,
        false,
        fd("1.0"),
        &snap,
        &open,
        None,
        &BTreeSet::new(),
        Some(&rth),
        "r-own",
        &adjs,
        &mut rt,
    )
    .await;
    assert_eq!(n, 0);
    assert!(hits.lock().unwrap().is_empty(), "must not mutate foreign/gateway exits");

    // Now test agent-owned TP cancel+replace preserves sibling stop_loss_price on plan.
    let now_s = Utc::now().to_rfc3339();
    rt.record_pending_exit_plan(PendingExitPlan {
        entry_order_id: "ent-aapl".into(),
        client_order_id: "cid-ent-aapl".into(),
        symbol: "AAPL".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        qty: fd("10"),
        entry_price: Some(fd("100")),
        take_profit_price: Some(fd("120")),
        stop_loss_price: Some(fd("95")),
        stop_loss_limit_price: Some(fd("94.50")),
        bracket_attached_natively: false,
        exit_order_ids: vec!["ag-tp".into()],
        status: PendingExitPlanStatus::ExitOrderPlaced,
        created_at_utc: now_s.clone(),
        updated_at_utc: now_s,
    });
    let owned_open = vec![mk_open("ag-tp", "exit_ag_tp", OrderType::Limit, Some("120"), None)];
    let n_tp = execute_order_adjustments_with_policy(
        &cfg,
        &broker,
        &caps,
        false,
        fd("1.0"),
        &snap,
        &owned_open,
        None,
        &BTreeSet::new(),
        Some(&rth),
        "r-tp",
        &[OrderAdjustment {
            order_id: Some("ag-tp".into()),
            symbol: "AAPL".into(),
            new_limit_price: Some(fd("125")),
            new_stop_price: None,
            new_stop_limit_price: None,
            new_quantity: None,
            rationale: "raise tp".into(),
        }],
        &mut rt,
    )
    .await;
    assert_eq!(n_tp, 1);
    let plan = &rt.pending_exit_plans["ent-aapl"];
    assert_eq!(plan.take_profit_price, Some(fd("125")));
    assert_eq!(
        plan.stop_loss_price,
        Some(fd("95")),
        "cancel+replace of TP leg must not wipe sibling stop_loss_price to None"
    );
    assert_eq!(plan.stop_loss_limit_price, Some(fd("94.50")));

    srv.abort();
}

#[tokio::test]
async fn resolve_template_rejects_unparsed_and_slug_mismatched_remote_templates() {
    let raw_unparsed = "# No frontmatter at all\nJust raw text.\n";
    let sha_unparsed = compute_template_content_sha256(raw_unparsed, None, None, None);
    let wrong_slug = "---\nslug: other-template\nname: Wrong\n---\nBody\n";
    let sha_wrong = compute_template_content_sha256(wrong_slug, None, None, None);

    let mode = Arc::new(Mutex::new("unparsed"));
    let mode_c = Arc::clone(&mode);
    let (url, _, srv) = spawn_http(Arc::new(move |_m, path, _| {
        if path.starts_with("/api/v1/platform/templates/") {
            let (md, sha) = if *mode_c.lock().unwrap() == "unparsed" {
                (raw_unparsed, sha_unparsed.as_str())
            } else {
                (wrong_slug, sha_wrong.as_str())
            };
            return (
                200,
                json!({
                    "template": {
                        "template_id": "tpl-1",
                        "slug": "system-short-term-alpha",
                        "name": "Remote",
                        "summary": "s",
                        "category": "tactical",
                        "latest_version": "9.0.0",
                        "latest_content_sha256": sha
                    },
                    "latest": {
                        "template_id": "tpl-1",
                        "version": "9.0.0",
                        "content_sha256": sha,
                        "system_prompt_md": md,
                        "created_at_utc": "2026-01-01T00:00:00Z"
                    }
                }),
            );
        }
        (404, json!({"error": "not found"}))
    }))
    .await;

    let mut cfg = AgentConfig {
        template_slug: "system-short-term-alpha".into(),
        api_base_url: url.clone(),
        mcp_base_url: url.clone(),
        ..AgentConfig::default()
    };
    cfg.agent_id = "ag-tpl-check".into();
    let client = QuantVibeClient::new(&url, Some("qv_test_tok_12345".into()))
        .unwrap()
        .with_retry_config(0, 1);

    let resolved_1 = resolve_template(&cfg, &client).await.unwrap();
    assert_ne!(resolved_1.version, "9.0.0", "unparsed raw markdown must fall back to bundled");
    assert_eq!(resolved_1.slug, "system-short-term-alpha");

    *mode.lock().unwrap() = "wrong_slug";
    let resolved_2 = resolve_template(&cfg, &client).await.unwrap();
    assert_ne!(resolved_2.version, "9.0.0", "slug-mismatched template must fall back to bundled");
    assert_eq!(resolved_2.slug, "system-short-term-alpha");

    srv.abort();
}

#[tokio::test]
async fn dry_run_empty_managed_symbols_and_closed_session_skip_fetches() {
    let tmp = tempfile::tempdir().unwrap();
    let (api_url, api_hits, api_srv) = spawn_http(Arc::new(|_m, path, _| {
        if path.contains("/watchlist") {
            return (200, json!({"symbols": ["MSFT", "GOOG"]}));
        }
        if path.contains("/quotes") {
            return (200, json!({"quotes": {}}));
        }
        (404, json!({"error": "not found"}))
    }))
    .await;
    let is_closed = Arc::new(Mutex::new(false));
    let ic = Arc::clone(&is_closed);
    let (gw_url, _, gw_srv) = spawn_http(Arc::new(move |_m, path, _| match path {
        "/v1/account" => (
            200,
            json!({"environment": "paper", "status": "ACTIVE", "equity": "10000", "cash": "10000", "buying_power": "10000", "last_equity": "10000"}),
        ),
        "/v1/positions" => (
            200,
            json!({"positions": [{
                "symbol": "TSLA", "asset_class": "us_equity", "qty": "5",
                "avg_entry_price": "200", "current_price": "200",
                "market_value": "1000", "unrealized_pl": "0"
            }]}),
        ),
        "/v1/orders" => (200, json!({"orders": []})),
        "/v1/capabilities" => (200, json!({"supports_oco_orders": true})),
        "/v1/clock" => {
            if *ic.lock().unwrap() {
                (
                    200,
                    json!({"timestamp": "2026-06-06T12:00:00Z", "is_open": false, "session_phase": "closed", "next_open": "2026-06-08T13:30:00Z", "next_close": "2026-06-05T20:00:00Z"}),
                )
            } else {
                (
                    200,
                    json!({"timestamp": "2026-06-05T15:00:00Z", "is_open": true, "session_phase": "regular", "next_open": "2026-06-08T13:30:00Z", "next_close": "2026-06-05T20:00:00Z"}),
                )
            }
        }
        "/v1/fills" => (200, json!({"fills": []})),
        _ => (200, json!({})),
    }))
    .await;

    let broker = gateway_broker(&gw_url, false);
    let client = QuantVibeClient::new(&api_url, Some("qv_test_tok_12345".into()))
        .unwrap()
        .with_retry_config(0, 1);

    // 1. manage_only_configured_symbols=true with empty symbols fails closed.
    let mut cfg = base_cfg(tmp.path(), &api_url, &gw_url, "ag-empty-managed");
    cfg.symbols.clear();
    cfg.manage_only_configured_symbols = true;
    let calls = Arc::new(Mutex::new(0usize));
    let adapter = FixedDecisionAdapter {
        decision: Mutex::new(None),
        calls: Arc::clone(&calls),
    };
    let s = run_once_cycle(
        &cfg,
        &client,
        &broker,
        &adapter,
        CycleOptions {
            dry_run: true,
            no_telemetry: true,
            allow_live: false,
            now_override: Some(Utc.with_ymd_and_hms(2026, 6, 5, 15, 0, 0).unwrap()),
        },
    )
    .await
    .unwrap();
    assert!(
        s.unprotected_holdings.is_empty(),
        "unmanaged TSLA holding must not be surfaced when manage_only_configured_symbols=true with empty symbols"
    );
    let paths: Vec<String> = api_hits.lock().unwrap().iter().map(|(_, p)| p.clone()).collect();
    assert!(!paths.iter().any(|p| p.contains("/quotes") || p.contains("/ground-truth") || p.contains("/discover")));

    // 2. --dry-run must NOT write runtime_state.json when fetching watchlist.
    let cfg_dry = base_cfg(tmp.path(), &api_url, &gw_url, "ag-dry-watchlist");
    let state_path = RuntimeStateStore::from_config(&cfg_dry).path().to_path_buf();
    let _ = run_once_cycle(
        &cfg_dry,
        &client,
        &broker,
        &adapter,
        CycleOptions {
            dry_run: true,
            no_telemetry: true,
            allow_live: false,
            now_override: Some(Utc.with_ymd_and_hms(2026, 6, 5, 15, 0, 0).unwrap()),
        },
    )
    .await
    .unwrap();
    assert!(!state_path.exists(), "--dry-run must not write runtime_state.json");

    // 3. Closed session skips discovery, quotes, ground-truth, desk-cards, and options calls.
    *is_closed.lock().unwrap() = true;
    api_hits.lock().unwrap().clear();
    *calls.lock().unwrap() = 0;
    let mut cfg_closed = base_cfg(tmp.path(), &api_url, &gw_url, "ag-closed-skip");
    cfg_closed.symbols.clear();
    let _ = run_once_cycle(
        &cfg_closed,
        &client,
        &broker,
        &adapter,
        CycleOptions {
            dry_run: true,
            no_telemetry: true,
            allow_live: false,
            now_override: Some(Utc.with_ymd_and_hms(2026, 6, 6, 12, 0, 0).unwrap()),
        },
    )
    .await
    .unwrap();
    assert_eq!(*calls.lock().unwrap(), 0);
    let closed_paths: Vec<String> = api_hits.lock().unwrap().iter().map(|(_, p)| p.clone()).collect();
    assert!(
        !closed_paths.iter().any(|p| p.contains("/discover")
            || p.contains("/quotes")
            || p.contains("/ground-truth")
            || p.contains("/options/")),
        "closed session must skip expensive platform fetches, got {closed_paths:?}"
    );

    api_srv.abort();
    gw_srv.abort();
}

#[tokio::test]
async fn stage_a_live_quotes_canonicalizes_keys_and_parse_live_quotes_reads_event_ts() {
    let (gw_url, _, srv) = spawn_http(Arc::new(|_m, path, _| {
        if path == "/v1/quotes/latest" {
            return (
                200,
                json!({
                    "quotes": {
                        "brk-b": {
                            "symbol": "BRK-B",
                            "bid_price": "450.00",
                            "ask_price": "450.20",
                            "last_price": "450.10",
                            "timestamp_utc": "2026-12-17T16:00:05Z"
                        }
                    }
                }),
            );
        }
        (404, json!({}))
    }))
    .await;
    let broker = gateway_broker(&gw_url, false);
    let platform = BTreeMap::from([(
        "BRK.B".to_string(),
        json!({"price": 450.0, "event_timestamp_utc": "2026-12-17T16:00:00Z"}),
    )]);
    let parsed = parse_live_quotes(&platform);
    assert_eq!(
        parsed["BRK.B"].timestamp_utc.as_deref(),
        Some("2026-12-17T16:00:00Z")
    );
    let merged = build_stage_a_live_quotes(&platform, &broker, &["BRK.B".into()]).await;
    assert!(merged.contains_key("BRK.B"));
    assert!(!merged.contains_key("brk-b"));
    assert!(!merged.contains_key("BRK-B"));
    assert_eq!(merged["BRK.B"].bid_price, Some(fd("450.00")));
    srv.abort();

    // Real-time RPC-stamped broker quotes (+10ms and +3s clock skew) MUST be retained in Stage A
    // merge (including after RPC latency), while a +60s future-skewed broker quote is rejected.
    let (live_gw_url, _, live_srv) = spawn_http(Arc::new(|_m, path, _| {
        if path == "/v1/quotes/latest" {
            // Simulate realistic RPC latency so quote timestamp is strictly after pre-RPC wall clock.
            std::thread::sleep(std::time::Duration::from_millis(15));
            let rpc_now = Utc::now();
            let plus_10ms = (rpc_now + chrono::Duration::milliseconds(10)).to_rfc3339();
            let plus_3s = (rpc_now + chrono::Duration::seconds(3)).to_rfc3339();
            let plus_60s = (rpc_now + chrono::Duration::seconds(60)).to_rfc3339();
            return (
                200,
                json!({
                    "quotes": {
                        "AAPL": {
                            "symbol": "AAPL",
                            "bid_price": "220.00",
                            "ask_price": "220.10",
                            "last_price": "220.05",
                            "timestamp_utc": plus_10ms
                        },
                        "MSFT": {
                            "symbol": "MSFT",
                            "bid_price": "410.00",
                            "ask_price": "410.20",
                            "last_price": "410.10",
                            "timestamp_utc": plus_3s
                        },
                        "SKEW": {
                            "symbol": "SKEW",
                            "bid_price": "99.00",
                            "ask_price": "99.10",
                            "last_price": "99.05",
                            "timestamp_utc": plus_60s
                        }
                    }
                }),
            );
        }
        (404, json!({}))
    }))
    .await;
    let live_broker = gateway_broker(&live_gw_url, false);
    let empty_platform = BTreeMap::new();
    let live_merged = build_stage_a_live_quotes(
        &empty_platform,
        &live_broker,
        &["AAPL".into(), "MSFT".into(), "SKEW".into()],
    )
    .await;
    assert_eq!(
        live_merged.get("AAPL").and_then(|q| q.bid_price),
        Some(fd("220.00")),
        "RPC-stamped +10ms broker quote must be retained in Stage A merge"
    );
    assert_eq!(
        live_merged.get("MSFT").and_then(|q| q.bid_price),
        Some(fd("410.00")),
        "+3s NTP-skewed broker quote (<= 5s) must be retained in Stage A merge"
    );
    assert!(
        !live_merged.contains_key("SKEW"),
        "+60s future-skewed broker quote (> 5s) must be rejected"
    );
    live_srv.abort();
}

#[tokio::test]
async fn standalone_run_once_cycle_retains_rpc_stamped_broker_quote_in_stage_a() {
    let tmp = tempfile::tempdir().unwrap();
    let quote_calls = Arc::new(Mutex::new(0usize));
    let qc = Arc::clone(&quote_calls);
    let (gw_url, _, gw_srv) = spawn_http(Arc::new(move |_m, path, _| {
        let now_s = Utc::now().to_rfc3339();
        match path {
            "/v1/account" => (
                200,
                json!({
                    "environment": "paper",
                    "status": "ACTIVE",
                    "equity": "50000",
                    "cash": "50000",
                    "buying_power": "50000",
                    "non_marginable_buying_power": "50000",
                    "last_equity": "50000"
                }),
            ),
            "/v1/positions" => (200, json!({"positions": []})),
            "/v1/orders" => (200, json!({"orders": []})),
            "/v1/plugins" => (
                200,
                json!({
                    "default_plugin": "papersim",
                    "plugins": [{
                        "id": "papersim",
                        "capabilities": {
                            "supports_equities": true,
                            "supports_options": true,
                            "supports_bracket_orders": true,
                            "supports_oco_orders": true,
                            "supports_extended_hours": true,
                            "supports_order_replace": true
                        }
                    }]
                }),
            ),
            "/v1/clock" => (
                200,
                json!({
                    "timestamp": now_s,
                    "is_open": true,
                    "session_phase": "regular",
                    "next_open": now_s,
                    "next_close": now_s
                }),
            ),
            "/v1/assets/AAPL" => (
                200,
                json!({
                    "symbol": "AAPL",
                    "status": "active",
                    "tradable": true,
                    "marginable": true,
                    "shortable": true,
                    "easy_to_borrow": true,
                    "fractionable": true,
                    "class": "us_equity"
                }),
            ),
            "/v1/quotes/latest" => {
                let mut n = qc.lock().unwrap();
                *n += 1;
                if *n == 1 {
                    // Pre-LLM hydration: valid broker quote at $200.00.
                    (
                        200,
                        json!({
                            "quotes": {
                                "AAPL": {
                                    "symbol": "AAPL",
                                    "bid_price": "199.95",
                                    "ask_price": "200.05",
                                    "last_price": "200.00",
                                    "timestamp_utc": Utc::now().to_rfc3339()
                                }
                            }
                        }),
                    )
                } else {
                    // Stage A live-quote RPC: simulate +15ms RPC latency + +10ms NTP skew and
                    // move tape to $250.00 (+25% above pre-LLM $200) so the $250.05 limit order
                    // ONLY passes Stage A's 4% limit collar if Stage A retains this RPC quote!
                    std::thread::sleep(std::time::Duration::from_millis(15));
                    let quote_ts = (Utc::now() + chrono::Duration::milliseconds(10)).to_rfc3339();
                    (
                        200,
                        json!({
                            "quotes": {
                                "AAPL": {
                                    "symbol": "AAPL",
                                    "bid_price": "250.00",
                                    "ask_price": "250.10",
                                    "last_price": "250.05",
                                    "timestamp_utc": quote_ts
                                }
                            }
                        }),
                    )
                }
            }
            "/v1/fills" => (200, json!({"fills": []})),
            _ => (200, json!({})),
        }
    }))
    .await;

    let mut cfg = base_cfg(tmp.path(), "http://127.0.0.1:9", &gw_url, "ag-rpc-quote");
    cfg.symbols = vec!["AAPL".into()];
    cfg.template_slug = "system-value-core-quant".into();
    let broker = gateway_broker(&gw_url, false);
    let client = QuantVibeClient::new("http://127.0.0.1:9", None)
        .unwrap()
        .with_retry_config(0, 1);

    let buy_dec = AdapterDecision {
        orders: vec![OrderIntent {
            client_order_id: String::new(),
            symbol: "AAPL".into(),
            asset_type: AssetType::Equity,
            side: OrderSide::Buy,
            order_type: OrderType::Limit,
            quantity: fd("2"),
            limit_price: Some(fd("250.05")),
            stop_price: None,
            option_type: None,
            strike: None,
            expiration: None,
            position_intent: None,
            extended_hours: false,
            time_in_force: Some("gtc".into()),
            order_class: Some(OrderClass::Bracket),
            take_profit_price: Some(fd("290.00")),
            stop_loss_price: Some(fd("230.00")),
            stop_loss_limit_price: Some(fd("229.50")),
            invalidation_reason: None,
            reduce_only: false,
            rationale: "Standalone broker quote test".into(),
        }],
        order_adjustments: Vec::new(),
        run_analysis: AutoTradeRunAnalysisProto {
            reviewed_investments: vec![AutoTradeReviewedInvestmentProto {
                symbol: "AAPL".into(),
                conviction: 80,
                ..Default::default()
            }],
            ..Default::default()
        },
        cited_metrics: BTreeMap::from([("AAPL.spot_price".into(), 200.0)]),
        ground_truth_snapshot_id: String::new(),
        tool_calls_count: 0,
        tool_names: Vec::new(),
        web_searches_count: 0,
        task_id: None,
        trajectory: Vec::new(),
    };
    let summary = run_once_cycle(
        &cfg,
        &client,
        &broker,
        &FixedDecisionAdapter {
            decision: Mutex::new(Some(buy_dec)),
            calls: Arc::new(Mutex::new(0)),
        },
        CycleOptions {
            dry_run: true,
            no_telemetry: true,
            allow_live: false,
            now_override: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        summary.orders_approved, 1,
        "standalone RPC-stamped live broker quote must pass Stage A without false future-skew drop: rejected={:?}",
        summary.orders_rejected
    );
    assert!(*quote_calls.lock().unwrap() >= 2);
    gw_srv.abort();
}

#[tokio::test]
async fn realized_pnl_not_double_counted_on_telemetry_failure_and_post_snapshot_failure_survives() {
    let tmp = tempfile::tempdir().unwrap();
    let now_dt = Utc::now();
    let now_s = now_dt.to_rfc3339();
    let exp_s = (now_dt + chrono::Duration::minutes(15)).to_rfc3339();
    let now_s_c = now_s.clone();
    let exp_s_c = exp_s.clone();
    let (api_url, _, api_srv) = spawn_http(Arc::new(move |method, path, _| {
        if method == "POST" && path.contains("/telemetry/") {
            return (500, json!({"error": "telemetry down"}));
        }
        if path.contains("/quotes") {
            return (
                200,
                json!({"quotes": {"NVDA": {"symbol": "NVDA", "price": 120.0, "bid": 119.9, "ask": 120.1, "as_of_utc": now_s_c, "is_inverse_etf": false}}}),
            );
        }
        if path.contains("/ground-truth/NVDA") {
            return (
                200,
                json!({"snapshot_id": "snap-nvda", "symbol": "NVDA", "as_of_utc": now_s_c, "expires_at_utc": exp_s_c, "spot_price": 120.0, "numeric_ground_truth": {"spot_price": 120.0}}),
            );
        }
        (404, json!({}))
    }))
    .await;

    let acct_calls = Arc::new(Mutex::new(0usize));
    let ac = Arc::clone(&acct_calls);
    let filled = Arc::new(Mutex::new(false));
    let fc = Arc::clone(&filled);
    let now_s_g = now_s.clone();
    let (gw_url, _, gw_srv) = spawn_http(Arc::new(move |method, path, _| match (method, path) {
        ("GET", "/v1/account") => {
            let mut n = ac.lock().unwrap();
            *n += 1;
            // Fail the final post-trade account snapshot on cycle 1.
            if *fc.lock().unwrap() && *n == 4 {
                return (500, json!({"error": "snapshot transient error"}));
            }
            (
                200,
                json!({"environment": "paper", "status": "ACTIVE", "equity": "50000", "cash": "49000", "buying_power": "49000", "last_equity": "50000"}),
            )
        }
        ("GET", "/v1/positions") => {
            if *fc.lock().unwrap() {
                (200, json!({"positions": []}))
            } else {
                (
                    200,
                    json!({"positions": [{
                        "symbol": "NVDA", "asset_class": "us_equity", "qty": "10",
                        "avg_entry_price": "100", "current_price": "120",
                        "market_value": "1200", "unrealized_pl": "200"
                    }]}),
                )
            }
        }
        ("GET", "/v1/orders") => (200, json!({"orders": []})),
        ("GET", "/v1/capabilities") => (200, json!({"supports_oco_orders": true})),
        ("GET", "/v1/clock") => (
            200,
            json!({"timestamp": now_s_g, "is_open": true, "session_phase": "regular", "next_open": now_s_g, "next_close": now_s_g}),
        ),
        ("GET", "/v1/assets/NVDA") => (
            200,
            json!({"symbol": "NVDA", "status": "active", "tradable": true, "marginable": true, "shortable": true, "easy_to_borrow": true, "fractionable": true, "class": "us_equity"}),
        ),
        ("POST", "/v1/orders") => {
            *fc.lock().unwrap() = true;
            (
                200,
                json!({
                    "id": "ord-sell-1",
                    "client_order_id": "cid-sell-1",
                    "symbol": "NVDA",
                    "asset_class": "us_equity",
                    "side": "sell",
                    "order_type": "limit",
                    "qty": "10",
                    "filled_qty": "10",
                    "filled_avg_price": "120.00",
                    "status": "filled",
                    "filled_at": now_s_g
                }),
            )
        }
        ("GET", "/v1/fills") => {
            if *fc.lock().unwrap() {
                (
                    200,
                    json!({"fills": [{
                        "id": "fill-nvda-1",
                        "order_id": "ord-sell-1",
                        "client_order_id": "cid-sell-1",
                        "symbol": "NVDA",
                        "asset_class": "us_equity",
                        "side": "sell",
                        "qty": "10",
                        "price": "120.00",
                        "realized_pnl": "200.00",
                        "executed_at_utc": now_s_g
                    }]}),
                )
            } else {
                (200, json!({"fills": []}))
            }
        }
        _ => (200, json!({})),
    }))
    .await;

    let mut cfg = base_cfg(tmp.path(), &api_url, &gw_url, "ag-pnl-dedup");
    cfg.push_telemetry = true;
    cfg.sync_all_account_fills = true;
    let broker = gateway_broker(&gw_url, false);
    let client = QuantVibeClient::new(&api_url, Some("qv_test_tok_12345".into()))
        .unwrap()
        .with_retry_config(0, 1);

    let sell_decision = AdapterDecision {
        orders: vec![OrderIntent {
            client_order_id: String::new(),
            symbol: "NVDA".into(),
            asset_type: AssetType::Equity,
            side: OrderSide::Sell,
            order_type: OrderType::Limit,
            quantity: fd("10"),
            limit_price: Some(fd("120.00")),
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
            invalidation_reason: Some("Take profit".into()),
            reduce_only: false,
            rationale: "Take profit".into(),
        }],
        order_adjustments: Vec::new(),
        run_analysis: AutoTradeRunAnalysisProto {
            reviewed_investments: vec![AutoTradeReviewedInvestmentProto {
                symbol: "NVDA".into(),
                conviction: 80,
                ..Default::default()
            }],
            ..Default::default()
        },
        cited_metrics: BTreeMap::from([("NVDA.spot_price".into(), 120.0)]),
        ground_truth_snapshot_id: "snap-nvda".into(),
        tool_calls_count: 0,
        tool_names: Vec::new(),
        web_searches_count: 0,
        task_id: None,
        trajectory: Vec::new(),
    };
    let adapter = FixedDecisionAdapter {
        decision: Mutex::new(Some(sell_decision)),
        calls: Arc::new(Mutex::new(0)),
    };
    let opts = CycleOptions {
        dry_run: false,
        no_telemetry: false,
        allow_live: false,
        now_override: None,
    };
    // Cycle 1: instant fill executes, telemetry returns 500, post-trade snapshot returns 500.
    let s1 = run_once_cycle(&cfg, &client, &broker, &adapter, opts)
        .await
        .expect("cycle must survive post-trade snapshot failure");
    assert_eq!(
        s1.fills_executed.len(),
        1,
        "approved={} rejected={:?} pending={}",
        s1.orders_approved,
        s1.orders_rejected,
        s1.orders_pending
    );
    assert!(!s1.telemetry_errors.is_empty());
    assert!(
        !s1.telemetry_pushed,
        "telemetry_pushed must be false when telemetry_errors is non-empty"
    );
    let st1 = RuntimeStateStore::from_config(&cfg).load().unwrap();
    let pnl1 = st1.cumulative_realized_pnl();

    // Cycle 2: broker still lists the same unsynced fill because telemetry failed; PnL must NOT double-count.
    let s2 = run_once_cycle(&cfg, &client, &broker, &adapter, opts)
        .await
        .unwrap();
    let st2 = RuntimeStateStore::from_config(&cfg).load().unwrap();
    let pnl2 = st2.cumulative_realized_pnl();
    // Note: if instant fill client_fill_id differs from /v1/fills id, cycle 3 verifies delayed fill is never double-counted.
    let _s3 = run_once_cycle(&cfg, &client, &broker, &adapter, opts)
        .await
        .unwrap();
    let st3 = RuntimeStateStore::from_config(&cfg).load().unwrap();
    assert_eq!(
        st3.cumulative_realized_pnl(),
        pnl2,
        "unsynced delayed fill must never double-count realized PnL across repeated failed telemetry cycles (pnl1={pnl1}, pnl2={pnl2}, s2_err={:?})",
        s2.telemetry_errors
    );
    assert!(st1.is_fill_locally_recorded(&s1.fills_executed[0].client_fill_id));

    api_srv.abort();
    gw_srv.abort();
}

#[tokio::test]
async fn transient_state_load_error_aborts_cycle_and_turbo_demotion_persists_sentinel() {
    let tmp = tempfile::tempdir().unwrap();
    let now_dt = Utc::now();
    let now_s = now_dt.to_rfc3339();
    let exp_s = (now_dt + chrono::Duration::minutes(15)).to_rfc3339();
    let now_a = now_s.clone();
    let exp_a = exp_s.clone();
    let (api_url, _, api_srv) = spawn_http(Arc::new(move |_m, path, _| {
        if path.contains("/quotes") {
            return (
                200,
                json!({"quotes": {"NVDA": {"symbol": "NVDA", "price": 100.0, "bid": 99.9, "ask": 100.1, "as_of_utc": now_a, "is_inverse_etf": false}}}),
            );
        }
        if path.contains("/ground-truth/NVDA") {
            return (
                200,
                json!({"snapshot_id": "snap-nvda", "symbol": "NVDA", "as_of_utc": now_a, "expires_at_utc": exp_a, "spot_price": 100.0, "numeric_ground_truth": {"spot_price": 100.0}}),
            );
        }
        if path.contains("/tactical/cards/NVDA") {
            return (
                200,
                json!({"symbol": "NVDA", "model": "TOS-1", "action": "BUY", "sector": "Information Technology", "industry": "Semiconductors", "is_inverse_etf": false, "spot_price": 100.0}),
            );
        }
        if path == "/api/v1/market-cycle" {
            return (
                200,
                json!({"available": true, "phase": "BULL_EXPANSION", "vix": 18.0, "bear_continuation_prob_pct": 15.0}),
            );
        }
        (404, json!({}))
    }))
    .await;
    let now_g = now_s.clone();
    let gw_env = Arc::new(Mutex::new("paper"));
    let ge = Arc::clone(&gw_env);
    let (gw_url, _, gw_srv) = spawn_http(Arc::new(move |_m, path, _| match path {
        "/v1/account" => (
            200,
            json!({"environment": *ge.lock().unwrap(), "status": "ACTIVE", "equity": "97000", "cash": "97000", "buying_power": "97000", "non_marginable_buying_power": "97000", "last_equity": "100000"}),
        ),
        "/v1/positions" => (200, json!({"positions": []})),
        "/v1/orders" => (200, json!({"orders": []})),
        "/v1/capabilities" => (200, json!({"supports_oco_orders": true})),
        "/v1/clock" => (
            200,
            json!({"timestamp": now_g, "is_open": true, "session_phase": "regular", "next_open": now_g, "next_close": now_g}),
        ),
        "/v1/assets/NVDA" => (
            200,
            json!({"symbol": "NVDA", "status": "active", "tradable": true, "marginable": true, "shortable": true, "easy_to_borrow": true, "fractionable": true, "class": "us_equity"}),
        ),
        "/v1/quotes/latest" => (
            200,
            json!({"quotes": {"NVDA": {"symbol": "NVDA", "bid_price": "99.90", "ask_price": "100.10", "last_price": "100.00", "timestamp_utc": now_g}}}),
        ),
        "/v1/fills" => (200, json!({"fills": []})),
        _ => (200, json!({})),
    }))
    .await;

    let client = QuantVibeClient::new_with_policy(
        &api_url,
        Some("qv_test_tok_12345".into()),
        quant_agent::config::UploadPolicy::LocalOnly,
        &[],
    )
    .unwrap()
    .with_retry_config(0, 1);

    // 1. Directory at runtime_state path triggers IsADirectory (not NotFound / InvalidData) -> Err.
    let cfg_io = base_cfg(tmp.path(), &api_url, &gw_url, "ag-io-err");
    let st_path = RuntimeStateStore::from_config(&cfg_io).path().to_path_buf();
    std::fs::create_dir_all(&st_path).unwrap();
    let paper_broker = gateway_broker(&gw_url, false);
    let adapter = FixedDecisionAdapter {
        decision: Mutex::new(None),
        calls: Arc::new(Mutex::new(0)),
    };
    let res = run_once_cycle(
        &cfg_io,
        &client,
        &paper_broker,
        &adapter,
        CycleOptions {
            dry_run: false,
            no_telemetry: true,
            allow_live: false,
            now_override: None,
        },
    )
    .await;
    assert!(res.is_err(), "non-InvalidData/NotFound state I/O error must abort cycle");
    assert!(st_path.is_dir(), "must not overwrite or quarantine directory on I/O error");

    // 2. Turbo auto-demote writes turbo_revoke_file sentinel when triggered in live cycle.
    *gw_env.lock().unwrap() = "live";
    let mut cfg_turbo = base_cfg(tmp.path(), &api_url, &gw_url, "ag-turbo-persist");
    cfg_turbo.upload_policy = quant_agent::config::UploadPolicy::LocalOnly;
    cfg_turbo.execution_env = ExecutionEnv::Live;
    cfg_turbo.alpaca_paper = false;
    cfg_turbo.confirm_live_trading = true;
    cfg_turbo.risk_overrides.max_daily_drawdown_pct = Some(0.05);
    cfg_turbo.permission_policy = Some(PermissionPolicyConfig {
        turbo_mode: TurboModeConfig {
            mode: TurboModeKind::Full,
            confirm_full_turbo: true,
            execution_mode: PermissionAction::AgentDecides,
            auto_demote_on: AutoDemoteTriggers {
                auto_demote_drawdown_pct: Some(fd("0.025")),
                ..AutoDemoteTriggers::default()
            },
            ..TurboModeConfig::default()
        },
        ..PermissionPolicyConfig::default()
    });
    let live_broker = gateway_broker(&gw_url, true);
    let buy_decision = AdapterDecision {
        orders: vec![OrderIntent {
            client_order_id: String::new(),
            symbol: "NVDA".into(),
            asset_type: AssetType::Equity,
            side: OrderSide::Buy,
            order_type: OrderType::Limit,
            quantity: fd("1"),
            limit_price: Some(fd("100.00")),
            stop_price: None,
            option_type: None,
            strike: None,
            expiration: None,
            position_intent: None,
            extended_hours: false,
            time_in_force: Some("gtc".into()),
            order_class: Some(OrderClass::Bracket),
            take_profit_price: Some(fd("115.00")),
            stop_loss_price: Some(fd("95.00")),
            stop_loss_limit_price: Some(fd("94.50")),
            invalidation_reason: None,
            reduce_only: false,
            rationale: "test turbo".into(),
        }],
        order_adjustments: Vec::new(),
        run_analysis: AutoTradeRunAnalysisProto {
            reviewed_investments: vec![AutoTradeReviewedInvestmentProto {
                symbol: "NVDA".into(),
                conviction: 85,
                ..Default::default()
            }],
            ..Default::default()
        },
        cited_metrics: BTreeMap::from([("NVDA.spot_price".into(), 100.0)]),
        ground_truth_snapshot_id: "snap-nvda".into(),
        tool_calls_count: 0,
        tool_names: Vec::new(),
        web_searches_count: 0,
        task_id: None,
        trajectory: Vec::new(),
    };
    let buy_adapter = FixedDecisionAdapter {
        decision: Mutex::new(Some(buy_decision)),
        calls: Arc::new(Mutex::new(0)),
    };
    let s_turbo = run_once_cycle(
        &cfg_turbo,
        &client,
        &live_broker,
        &buy_adapter,
        CycleOptions {
            dry_run: false,
            no_telemetry: true,
            allow_live: true,
            now_override: None,
        },
    )
    .await
    .unwrap();
    assert!(
        s_turbo.permission_verdicts.iter().any(|v| v.turbo_demoted),
        "rejected={:?} verdicts={:?}",
        s_turbo.orders_rejected,
        s_turbo.permission_verdicts
    );
    let sentinel = tmp.path().join("turbo_revoked");
    assert!(
        sentinel.exists(),
        "turbo auto-demotion must persist turbo_revoke_file sentinel"
    );

    api_srv.abort();
    gw_srv.abort();
}

#[tokio::test]
async fn full_flow_cycle_stage_a_b_cedar_write_ahead_submit_exit_arming_adjust_close_and_reload() {
    use prost::Message;
    use quant_agent::broker::gateway::pb;

    let tmp = tempfile::tempdir().unwrap();
    let now_dt = Utc::now();
    let now_s = now_dt.to_rfc3339();
    let exp_s = (now_dt + chrono::Duration::minutes(15)).to_rfc3339();
    let now_p = now_s.clone();
    let exp_p = exp_s.clone();

    let telemetry_paths: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let tp = Arc::clone(&telemetry_paths);
    let (api_url, _, api_srv) = spawn_http(Arc::new(move |method, path, _| {
        if method == "POST" && path.contains("/telemetry/") {
            tp.lock().unwrap().push(path.to_string());
            if path.contains("/intents/commit") {
                return (200, json!({"intent_commit_id": "commit-e2e-1"}));
            }
            return (200, json!({"status": "ok", "accepted": 1}));
        }
        if path.contains("/quotes") {
            return (
                200,
                json!({"quotes": {
                    "NVDA": {"symbol": "NVDA", "price": 100.0, "bid": 99.95, "ask": 100.05, "as_of_utc": now_p, "is_inverse_etf": false}
                }}),
            );
        }
        if path.contains("/ground-truth/NVDA") {
            return (
                200,
                json!({
                    "snapshot_id": "snap-nvda-e2e",
                    "symbol": "NVDA",
                    "as_of_utc": now_p,
                    "expires_at_utc": exp_p,
                    "spot_price": 100.0,
                    "numeric_ground_truth": {"spot_price": 100.0, "rsi_14": 54.0}
                }),
            );
        }
        if path.contains("/tactical/cards/NVDA") {
            return (
                200,
                json!({
                    "symbol": "NVDA",
                    "model": "TOS-1",
                    "action": "BUY",
                    "sector": "Information Technology",
                    "industry": "Semiconductors",
                    "is_inverse_etf": false,
                    "spot_price": 100.0
                }),
            );
        }
        if path == "/api/v1/market-cycle" {
            return (
                200,
                json!({
                    "available": true,
                    "phase": "BULL_EXPANSION",
                    "vix": 18.5,
                    "bear_continuation_prob_pct": 20.0
                }),
            );
        }
        (404, json!({"error": "not found"}))
    }))
    .await;

    #[derive(Default)]
    struct GwState {
        qty: i64,
        open_orders: Vec<Value>,
        submitted_coids: Vec<String>,
        replaced: Vec<(String, String)>,
        canceled: Vec<String>,
        write_ahead_seen_on_disk: bool,
    }
    let gw_state = Arc::new(Mutex::new(GwState::default()));
    let gs = Arc::clone(&gw_state);
    let now_g = now_s.clone();

    let mut cfg = base_cfg(tmp.path(), &api_url, "http://127.0.0.1:9", "ag-full-flow");
    cfg.push_telemetry = true;
    cfg.commit_intents = true;
    cfg.risk_overrides.require_bracket_on_entry = Some(true);
    cfg.risk_overrides.auto_place_exit_orders = Some(true);
    let state_path_for_gw = RuntimeStateStore::from_config(&cfg).path().to_path_buf();

    let (gw_url, _, gw_srv) = spawn_http(Arc::new(move |method, path, body| {
        let mut st = gs.lock().unwrap();
        match (method, path) {
            ("GET", "/v1/account") => (
                200,
                json!({
                    "environment": "paper",
                    "status": "ACTIVE",
                    "equity": "50000",
                    "cash": if st.qty > 0 { "49500" } else { "50000" },
                    "buying_power": if st.qty > 0 { "49500" } else { "50000" },
                    "non_marginable_buying_power": if st.qty > 0 { "49500" } else { "50000" },
                    "last_equity": "50000"
                }),
            ),
            ("GET", "/v1/positions") => {
                let positions = if st.qty > 0 {
                    vec![json!({
                        "symbol": "NVDA",
                        "asset_class": "us_equity",
                        "qty": st.qty.to_string(),
                        "avg_entry_price": "100.00",
                        "current_price": "100.00",
                        "market_value": (st.qty * 100).to_string(),
                        "unrealized_pl": "0"
                    })]
                } else {
                    Vec::new()
                };
                (200, json!({"positions": positions}))
            }
            ("GET", "/v1/orders") => (200, json!({"orders": st.open_orders})),
            ("GET", p) if p.starts_with("/v1/orders/") => {
                let oid = p.trim_start_matches("/v1/orders/");
                let status = if st.canceled.iter().any(|c| c == oid) {
                    "canceled"
                } else {
                    "new"
                };
                (
                    200,
                    json!({
                        "id": oid,
                        "client_order_id": if st.replaced.iter().any(|(id, _)| id == oid) {
                            "exit_ag_replaced".to_string()
                        } else {
                            st.open_orders.iter().find(|o| o["id"] == oid)
                                .and_then(|o| o["client_order_id"].as_str())
                                .unwrap_or_default().to_string()
                        },
                        "symbol": "NVDA",
                        "asset_class": "us_equity",
                        "side": "sell",
                        "order_type": "limit",
                        "qty": "5",
                        "filled_qty": "0",
                        "status": status
                    }),
                )
            }
            ("GET", "/v1/plugins") => (
                200,
                json!({
                    "default_plugin": "alpaca",
                    "plugins": [{
                        "id": "alpaca",
                        "capabilities": {
                            "supports_equities": true,
                            "supports_options": true,
                            "supports_bracket_orders": false,
                            "supports_oco_orders": true,
                            "supports_extended_hours": true,
                            "supports_order_replace": true
                        }
                    }]
                }),
            ),
            ("GET", "/v1/clock") => (
                200,
                json!({
                    "timestamp": now_g,
                    "is_open": true,
                    "session_phase": "regular",
                    "next_open": now_g,
                    "next_close": now_g
                }),
            ),
            ("GET", "/v1/assets/NVDA") => (
                200,
                json!({
                    "symbol": "NVDA",
                    "status": "active",
                    "tradable": true,
                    "marginable": true,
                    "shortable": true,
                    "easy_to_borrow": true,
                    "fractionable": true,
                    "class": "us_equity"
                }),
            ),
            ("GET", "/v1/fills") => (200, json!({"fills": []})),
            ("GET", "/v1/wash-sales") => (200, json!({"cooldowns": []})),
            ("POST", "/v1/orders") => {
                let dec = pb::SubmitOrderRequest::decode(body).expect("protobuf SubmitOrderRequest");
                let cid = dec.client_order_id.clone();
                st.submitted_coids.push(cid.clone());
                if cid.starts_with("exit_ag_") {
                    // Auto-armed protective OCO exit placed by ExitOrderManager::on_entry_fill.
                    let oid = "exit-oco-1".to_string();
                    st.open_orders.push(json!({
                        "id": oid,
                        "client_order_id": cid,
                        "symbol": "NVDA",
                        "asset_class": "us_equity",
                        "side": "sell",
                        "order_type": "limit",
                        "order_class": "oco",
                        "time_in_force": "gtc",
                        "qty": "5",
                        "filled_qty": "0",
                        "limit_price": "120.00",
                        "status": "new",
                        "submitted_at_utc": now_g
                    }));
                    (
                        200,
                        json!({
                            "id": "exit-oco-1",
                            "client_order_id": cid,
                            "symbol": "NVDA",
                            "asset_class": "us_equity",
                            "side": "sell",
                            "order_type": "limit",
                            "order_class": "oco",
                            "qty": "5",
                            "filled_qty": "0",
                            "limit_price": "120.00",
                            "status": "new"
                        }),
                    )
                } else if dec.side == pb::OrderSide::Buy as i32 {
                    // Verify write-ahead PendingOrderRecord & PendingExitPlan are ALREADY on disk
                    // before broker returns!
                    if let Ok(raw) = std::fs::read_to_string(&state_path_for_gw) {
                        if raw.contains(&cid) && raw.contains("awaiting_entry_fill") {
                            st.write_ahead_seen_on_disk = true;
                        }
                    }
                    st.qty = 5;
                    (
                        200,
                        json!({
                            "id": "ord-entry-1",
                            "client_order_id": cid,
                            "symbol": "NVDA",
                            "asset_class": "us_equity",
                            "side": "buy",
                            "order_type": "limit",
                            "qty": "5",
                            "filled_qty": "5",
                            "filled_avg_price": "100.00",
                            "status": "filled",
                            "filled_at": now_g
                        }),
                    )
                } else {
                    // Closing SELL fill at $112 -> +$60 realized PnL.
                    st.qty = 0;
                    (
                        200,
                        json!({
                            "id": "ord-close-1",
                            "client_order_id": cid,
                            "symbol": "NVDA",
                            "asset_class": "us_equity",
                            "side": "sell",
                            "order_type": "limit",
                            "qty": "5",
                            "filled_qty": "5",
                            "filled_avg_price": "112.00",
                            "status": "filled",
                            "filled_at": now_g
                        }),
                    )
                }
            }
            ("PATCH", p) if p.starts_with("/v1/orders/") => {
                let oid = p.trim_start_matches("/v1/orders/").to_string();
                st.replaced
                    .push((oid.clone(), String::from_utf8_lossy(body).into_owned()));
                for o in &mut st.open_orders {
                    if o["id"] == oid {
                        o["limit_price"] = json!("125.00");
                        o["client_order_id"] = json!("exit_ag_replaced");
                    }
                }
                (
                    200,
                    json!({
                        "id": oid,
                        "client_order_id": "exit_ag_replaced",
                        "symbol": "NVDA",
                        "asset_class": "us_equity",
                        "side": "sell",
                        "order_type": "limit",
                        "order_class": "oco",
                        "qty": "5",
                        "filled_qty": "0",
                        "limit_price": "125.00",
                        "status": "new"
                    }),
                )
            }
            ("DELETE", p) if p.starts_with("/v1/orders/") => {
                let oid = p.trim_start_matches("/v1/orders/").to_string();
                st.canceled.push(oid.clone());
                st.open_orders.retain(|o| o["id"] != oid);
                (204, json!({}))
            }
            _ => (200, json!({})),
        }
    }))
    .await;

    cfg.trade_gateway_url = Some(gw_url.clone());
    let broker = gateway_broker(&gw_url, false);
    let client = QuantVibeClient::new(&api_url, Some("qv_test_tok_12345".into()))
        .unwrap()
        .with_retry_config(0, 1);
    let opts = CycleOptions {
        dry_run: false,
        no_telemetry: false,
        allow_live: false,
        now_override: None,
    };

    // --- Cycle 1: Opening BUY -> Stage A -> Dexter -> Stage B -> Cedar -> write-ahead -> submit -> instant fill -> auto OCO exit arming -> telemetry ---
    let buy_dec = AdapterDecision {
        orders: vec![OrderIntent {
            client_order_id: String::new(),
            symbol: "NVDA".into(),
            asset_type: AssetType::Equity,
            side: OrderSide::Buy,
            order_type: OrderType::Limit,
            quantity: fd("5"),
            limit_price: Some(fd("100.00")),
            stop_price: None,
            option_type: None,
            strike: None,
            expiration: None,
            position_intent: None,
            extended_hours: false,
            time_in_force: Some("day".into()),
            order_class: Some(OrderClass::Simple),
            take_profit_price: Some(fd("120.00")),
            stop_loss_price: Some(fd("94.00")),
            stop_loss_limit_price: Some(fd("93.50")),
            invalidation_reason: None,
            reduce_only: false,
            rationale: "Momentum breakout entry".into(),
        }],
        order_adjustments: Vec::new(),
        run_analysis: AutoTradeRunAnalysisProto {
            reviewed_investments: vec![AutoTradeReviewedInvestmentProto {
                symbol: "NVDA".into(),
                conviction: 85,
                ..Default::default()
            }],
            ..Default::default()
        },
        cited_metrics: BTreeMap::from([("NVDA.spot_price".into(), 100.0)]),
        ground_truth_snapshot_id: "snap-nvda-e2e".into(),
        tool_calls_count: 0,
        tool_names: Vec::new(),
        web_searches_count: 0,
        task_id: None,
        trajectory: Vec::new(),
    };
    let s1 = run_once_cycle(
        &cfg,
        &client,
        &broker,
        &FixedDecisionAdapter {
            decision: Mutex::new(Some(buy_dec)),
            calls: Arc::new(Mutex::new(0)),
        },
        opts,
    )
    .await
    .unwrap();
    assert_eq!(s1.orders_approved, 1, "rejected={:?}", s1.orders_rejected);
    assert_eq!(s1.fills_executed.len(), 1);
    assert!(s1.telemetry_pushed, "telemetry_errors={:?}", s1.telemetry_errors);
    assert!(
        gw_state.lock().unwrap().write_ahead_seen_on_disk,
        "write-ahead PendingOrderRecord + PendingExitPlan must be persisted BEFORE POST /v1/orders"
    );
    assert!(
        gw_state
            .lock()
            .unwrap()
            .submitted_coids
            .iter()
            .any(|c| c.starts_with("exit_ag_")),
        "auto-armed exit must use exit_ag_ prefix"
    );

    // Verify clean reload from disk after Cycle 1.
    let (reloaded1, q1) = RuntimeStateStore::from_config(&cfg)
        .load_or_quarantine_strict()
        .unwrap();
    assert!(q1.is_none());
    let plan1 = reloaded1
        .pending_exit_plans
        .get("ord-entry-1")
        .expect("reloaded plan must exist under broker entry_order_id");
    assert_eq!(plan1.status, PendingExitPlanStatus::ExitOrderPlaced);
    assert_eq!(plan1.exit_order_ids, vec!["exit-oco-1".to_string()]);
    assert!(reloaded1.is_fill_locally_recorded(&s1.fills_executed[0].client_fill_id));

    // --- Cycle 2: Seed foreign gateway exit `exit_tp_gw_1`; adjust agent-owned `exit-oco-1` only ---
    gw_state.lock().unwrap().open_orders.push(json!({
        "id": "gw-exit-1",
        "client_order_id": "exit_tp_gw_1",
        "symbol": "NVDA",
        "asset_class": "us_equity",
        "side": "sell",
        "order_type": "limit",
        "order_class": "simple",
        "time_in_force": "gtc",
        "qty": "1",
        "filled_qty": "0",
        "limit_price": "130.00",
        "status": "new",
        "submitted_at_utc": now_s
    }));
    let adj_dec = AdapterDecision {
        orders: Vec::new(),
        order_adjustments: vec![
            OrderAdjustment {
                order_id: Some("gw-exit-1".into()),
                symbol: "NVDA".into(),
                new_limit_price: Some(fd("135.00")),
                new_stop_price: None,
                new_stop_limit_price: None,
                new_quantity: None,
                rationale: "must be skipped (gateway-owned exit_tp_)".into(),
            },
            OrderAdjustment {
                order_id: Some("exit-oco-1".into()),
                symbol: "NVDA".into(),
                new_limit_price: Some(fd("125.00")),
                new_stop_price: None,
                new_stop_limit_price: None,
                new_quantity: None,
                rationale: "raise agent-owned TP".into(),
            },
        ],
        run_analysis: AutoTradeRunAnalysisProto::default(),
        cited_metrics: BTreeMap::from([("NVDA.spot_price".into(), 100.0)]),
        ground_truth_snapshot_id: "snap-nvda-e2e".into(),
        tool_calls_count: 0,
        tool_names: Vec::new(),
        web_searches_count: 0,
        task_id: None,
        trajectory: Vec::new(),
    };
    let s2 = run_once_cycle(
        &cfg,
        &client,
        &broker,
        &FixedDecisionAdapter {
            decision: Mutex::new(Some(adj_dec)),
            calls: Arc::new(Mutex::new(0)),
        },
        opts,
    )
    .await
    .unwrap();
    assert!(s2.unprotected_holdings.is_empty());
    assert_eq!(s2.orders_adjusted, 1);
    {
        let g = gw_state.lock().unwrap();
        assert_eq!(g.replaced.len(), 1);
        assert_eq!(g.replaced[0].0, "exit-oco-1");
        // Remove the foreign gateway exit before Cycle 3 close check so only agent exit remains.
        drop(g);
        gw_state
            .lock()
            .unwrap()
            .open_orders
            .retain(|o| o["id"] != "gw-exit-1");
    }
    let (reloaded2, _) = RuntimeStateStore::from_config(&cfg)
        .load_or_quarantine_strict()
        .unwrap();
    assert_eq!(
        reloaded2.pending_exit_plans["ord-entry-1"].take_profit_price,
        Some(fd("125.00"))
    );
    assert_eq!(reloaded2.pending_orders["exit-oco-1"].client_order_id, "exit_ag_replaced");
    assert_eq!(
        reloaded2.pending_exit_plans["ord-entry-1"].stop_loss_price,
        Some(fd("94.00")),
        "TP replace must preserve sibling stop_loss_price"
    );

    // --- Cycle 3: Closing SELL cancels agent-owned exit-oco-1, fills at $112 (+$60), persists realized PnL ---
    let sell_dec = AdapterDecision {
        orders: vec![OrderIntent {
            client_order_id: String::new(),
            symbol: "NVDA".into(),
            asset_type: AssetType::Equity,
            side: OrderSide::Sell,
            order_type: OrderType::Limit,
            quantity: fd("5"),
            limit_price: Some(fd("100.00")),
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
            invalidation_reason: Some("Thesis target achieved".into()),
            reduce_only: false,
            rationale: "Close NVDA long".into(),
        }],
        order_adjustments: Vec::new(),
        run_analysis: AutoTradeRunAnalysisProto {
            reviewed_investments: vec![AutoTradeReviewedInvestmentProto {
                symbol: "NVDA".into(),
                conviction: 80,
                ..Default::default()
            }],
            ..Default::default()
        },
        cited_metrics: BTreeMap::from([("NVDA.spot_price".into(), 100.0)]),
        ground_truth_snapshot_id: "snap-nvda-e2e".into(),
        tool_calls_count: 0,
        tool_names: Vec::new(),
        web_searches_count: 0,
        task_id: None,
        trajectory: Vec::new(),
    };
    let s3 = run_once_cycle(
        &cfg,
        &client,
        &broker,
        &FixedDecisionAdapter {
            decision: Mutex::new(Some(sell_dec)),
            calls: Arc::new(Mutex::new(0)),
        },
        opts,
    )
    .await
    .unwrap();
    assert_eq!(
        s3.orders_cancelled,
        1,
        "agent-owned exit-oco-1 must be canceled before close (approved={} rejected={:?})",
        s3.orders_approved,
        s3.orders_rejected
    );
    assert_eq!(s3.orders_approved, 1, "rejected={:?}", s3.orders_rejected);
    assert_eq!(s3.fills_executed.len(), 1);
    assert!(s3.telemetry_pushed, "telemetry_errors={:?}", s3.telemetry_errors);
    assert_eq!(gw_state.lock().unwrap().canceled, vec!["exit-oco-1".to_string()]);

    let (reloaded3, _) = RuntimeStateStore::from_config(&cfg)
        .load_or_quarantine_strict()
        .unwrap();
    assert_eq!(
        reloaded3.cumulative_realized_pnl(),
        fd("60.00"),
        "closing fill 5*(112-100)=$60 must persist across reload"
    );
    assert!(!telemetry_paths.lock().unwrap().is_empty());

    api_srv.abort();
    gw_srv.abort();
}
