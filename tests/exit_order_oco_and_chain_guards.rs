//! Zero-mock loopback HTTP integration tests for:
//! 1. Extended-hours (`PreMarket` / `AfterHours`) OCO/bracket & sibling-stop protection guards.
//! 2. Upfront `pending_replace` / `pending_cancel` parent-chain deferral in `execute_order_adjustments`.
//! 3. `QuantVibeClient::get_ground_truth` authenticated `POST` + transparent `GET`/`dash-alias` fallbacks.

use bytes::Bytes;
use chrono::Utc;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use quant_agent::adapters::{MarketSessionContext, OrderAdjustment};
use quant_agent::broker::gateway::TradeGatewayBroker;
use quant_agent::broker::{BrokerCapabilities, OpenOrder};
use quant_agent::config::{AgentConfig, ExecutionEnv, UploadPolicy};
use quant_agent::decimal::FixedDecimal;
use quant_agent::engine::{
    execute_order_adjustments, find_inflight_chain_blocker,
    is_extended_hours_protected_compound_exit,
};
use quant_agent::permission::MarketSession;
use quant_agent::quantvibe_client::QuantVibeClient;
use quant_agent::risk::{AccountSnapshot, AssetType, OrderSide, OrderType, PositionSnapshot};
use quant_agent::state::{AgentRuntimeState, PendingExitPlan, PendingExitPlanStatus};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

fn fd(s: &str) -> FixedDecimal {
    FixedDecimal::from_str_exact(s).unwrap()
}

#[derive(Debug, Clone)]
struct HttpResponseSpec {
    status: u16,
    body: Value,
}

#[derive(Debug, Default)]
struct LoopbackServerState {
    recorded: Vec<(String, String)>,
    routes: BTreeMap<(String, String), VecDeque<HttpResponseSpec>>,
}

impl LoopbackServerState {
    fn push(&mut self, method: &str, path: &str, status: u16, body: Value) {
        self.routes
            .entry((method.to_string(), path.to_string()))
            .or_default()
            .push_back(HttpResponseSpec { status, body });
    }

    fn count(&self, method: &str, path_prefix: &str) -> usize {
        self.recorded
            .iter()
            .filter(|(m, p)| m == method && p.starts_with(path_prefix))
            .count()
    }
}

async fn spawn_loopback_server(
    state: Arc<Mutex<LoopbackServerState>>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let st = Arc::clone(&state);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let st = Arc::clone(&st);
                    async move {
                        let method = req.method().as_str().to_string();
                        let path = req.uri().path().to_string();
                        let _ = req.into_body().collect().await;
                        let spec = {
                            let mut g = st.lock().unwrap();
                            g.recorded.push((method.clone(), path.clone()));
                            g.routes
                                .get_mut(&(method, path))
                                .and_then(|q| {
                                    if q.len() > 1 {
                                        q.pop_front()
                                    } else {
                                        q.front().cloned()
                                    }
                                })
                                .unwrap_or(HttpResponseSpec {
                                    status: 404,
                                    body: json!({ "error": "not_found" }),
                                })
                        };
                        let bytes = serde_json::to_vec(&spec.body).unwrap();
                        let resp = Response::builder()
                            .status(StatusCode::from_u16(spec.status).unwrap())
                            .header("content-type", "application/json")
                            .body(Full::new(Bytes::from(bytes)))
                            .unwrap();
                        Ok::<_, Infallible>(resp)
                    }
                });
                let _ = http1::Builder::new().serve_connection(io, svc).await;
            });
        }
    });
    (format!("http://127.0.0.1:{}", addr.port()), handle)
}

fn build_gateway_broker(base_url: String) -> TradeGatewayBroker {
    TradeGatewayBroker::new(
        base_url,
        Some("test-loopback-token".to_string()),
        ExecutionEnv::Paper,
        true,
        false,
        false,
    )
    .unwrap()
}

fn sample_snapshot(symbol: &str, qty: &str, mark: &str) -> AccountSnapshot {
    let q = fd(qty);
    let px = fd(mark);
    AccountSnapshot {
        equity_nav: fd("50000"),
        cash: fd("40000"),
        buying_power: fd("40000"),
        last_equity: fd("50000"),
        as_of_utc: Utc::now().to_rfc3339(),
        positions: vec![PositionSnapshot {
            symbol: symbol.to_string(),
            asset_type: AssetType::Equity,
            quantity: q,
            avg_cost: px,
            mark_price: px,
            market_value: q.checked_mul(px).unwrap(),
            unrealized_pnl: FixedDecimal::ZERO,
            option_type: None,
            strike: None,
            expiration: None,
        }],
        ..Default::default()
    }
}

fn sample_open_exit(
    oid: &str,
    symbol: &str,
    order_type: OrderType,
    order_class: Option<&str>,
    status: &str,
    parent_order_id: Option<&str>,
) -> OpenOrder {
    OpenOrder {
        broker_order_ref: oid.to_string(),
        client_order_id: format!("cid-{oid}"),
        symbol: symbol.to_string(),
        asset_type: AssetType::Equity,
        side: OrderSide::Sell,
        order_type,
        quantity: fd("10"),
        filled_quantity: FixedDecimal::ZERO,
        remaining_quantity: fd("10"),
        notional: None,
        limit_price: (order_type == OrderType::Limit).then(|| fd("220")),
        stop_price: (order_type != OrderType::Limit).then(|| fd("190")),
        status: status.to_string(),
        order_class: order_class.map(str::to_string),
        time_in_force: Some("gtc".to_string()),
        submitted_at_utc: Some(Utc::now().to_rfc3339()),
        parent_order_id: parent_order_id.map(str::to_string),
    }
}

fn sample_adjustment(oid: &str, symbol: &str, new_limit: &str) -> OrderAdjustment {
    OrderAdjustment {
        order_id: Some(oid.to_string()),
        symbol: symbol.to_string(),
        new_limit_price: Some(fd(new_limit)),
        new_stop_price: None,
        new_stop_limit_price: None,
        new_quantity: None,
        rationale: format!("adjust {symbol} target"),
    }
}

fn sample_runtime_with_plan(symbol: &str, exit_ids: Vec<&str>) -> AgentRuntimeState {
    let mut rt = AgentRuntimeState::default();
    let now = Utc::now().to_rfc3339();
    rt.record_pending_exit_plan(PendingExitPlan {
        entry_order_id: format!("entry-{symbol}"),
        client_order_id: format!("cid-entry-{symbol}"),
        symbol: symbol.to_string(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        qty: fd("10"),
        entry_price: Some(fd("200")),
        take_profit_price: Some(fd("220")),
        stop_loss_price: None,
        stop_loss_limit_price: None,
        bracket_attached_natively: false,
        exit_order_ids: exit_ids.into_iter().map(str::to_string).collect(),
        status: PendingExitPlanStatus::ExitOrderPlaced,
        created_at_utc: now.clone(),
        updated_at_utc: now,
    });
    rt
}

fn ext_session(session: MarketSession) -> MarketSessionContext {
    MarketSessionContext {
        session_phase: session.as_phase_str().to_string(),
        session,
        can_trade_equities: true,
        can_trade_options: false,
        is_extended_hours: session.is_extended_hours(),
        schedule_mode: "23_5".to_string(),
        overnight_tradable_by_symbol: Default::default(),
    }
}

fn default_caps() -> BrokerCapabilities {
    BrokerCapabilities {
        supports_replace: true,
        supports_extended_hours: true,
        ..Default::default()
    }
}

#[tokio::test]
async fn ext_hours_preserves_oco_bracket_and_sibling_stop_while_allowing_plain_simple_limit() {
    let st = Arc::new(Mutex::new(LoopbackServerState::default()));
    {
        let mut g = st.lock().unwrap();
        // 1. OCO TP leg in PreMarket fails replace -> MUST NOT cancel
        g.push(
            "PATCH",
            "/v1/orders/ord-oco-tp",
            422,
            json!({ "error": "cannot_replace_ext" }),
        );
        // 2. Bracket TP leg in AfterHours fails replace -> MUST NOT cancel
        g.push(
            "PATCH",
            "/v1/orders/ord-brk-tp",
            422,
            json!({ "error": "cannot_replace_ext" }),
        );
        // 3. Simple TP leg paired with sibling StopLimit order in PreMarket -> MUST NOT cancel
        g.push(
            "PATCH",
            "/v1/orders/ord-pair-tp",
            422,
            json!({ "error": "cannot_replace_ext" }),
        );
        // 4. Plain Simple limit with NO sibling stop in AfterHours -> normal cancel+replace proceeds
        g.push(
            "PATCH",
            "/v1/orders/ord-simple-tp",
            422,
            json!({ "error": "cannot_replace_ext" }),
        );
        g.push(
            "DELETE",
            "/v1/orders/ord-simple-tp",
            200,
            json!({ "canceled": true }),
        );
        g.push(
            "GET",
            "/v1/orders/ord-simple-tp",
            200,
            json!({
                "id": "ord-simple-tp", "client_order_id": "cid-simple", "plugin_id": "alpaca_paper",
                "symbol": "AAPL", "broker_symbol": "AAPL", "asset_class": "us_equity",
                "side": "sell", "order_type": "limit", "order_class": "simple", "time_in_force": "gtc",
                "qty": "10", "filled_qty": "0", "limit_price": "220",
                "status": "canceled", "raw_status": "canceled", "submitted_at_utc": Utc::now().to_rfc3339()
            }),
        );
        g.push(
            "GET",
            "/v1/account",
            200,
            json!({
                "plugin_id": "alpaca_paper", "environment": "paper", "account_id": "acct-1",
                "account_label": "paper", "status": "ACTIVE", "currency": "USD",
                "cash": "40000", "buying_power": "40000", "equity": "50000", "last_equity": "50000"
            }),
        );
        g.push(
            "GET",
            "/v1/positions",
            200,
            json!([{
                "symbol": "AAPL", "broker_symbol": "AAPL", "asset_class": "us_equity",
                "qty": "10", "avg_entry_price": "200", "current_price": "205",
                "market_value": "2050", "unrealized_pl": "50"
            }]),
        );
        g.push(
            "POST",
            "/v1/orders",
            200,
            json!({
                "id": "ord-simple-new", "client_order_id": "cid-simple-new", "plugin_id": "alpaca_paper",
                "symbol": "AAPL", "broker_symbol": "AAPL", "asset_class": "us_equity",
                "side": "sell", "order_type": "limit", "order_class": "simple", "time_in_force": "day",
                "qty": "10", "filled_qty": "0", "limit_price": "225",
                "status": "new", "raw_status": "new", "submitted_at_utc": Utc::now().to_rfc3339()
            }),
        );
    }

    let (base_url, server) = spawn_loopback_server(Arc::clone(&st)).await;
    let broker = build_gateway_broker(base_url);
    let cfg = AgentConfig::default();
    let caps = default_caps();
    let snap = sample_snapshot("AAPL", "10", "205");

    // 1. PreMarket OCO TP leg
    let oco_open = vec![sample_open_exit(
        "ord-oco-tp",
        "AAPL",
        OrderType::Limit,
        Some("oco"),
        "accepted",
        None,
    )];
    let mut rt_oco = sample_runtime_with_plan("AAPL", vec!["ord-oco-tp"]);
    assert!(is_extended_hours_protected_compound_exit(
        &oco_open[0],
        &oco_open,
        &rt_oco
    ));
    let n1 = execute_order_adjustments(
        &cfg,
        &broker,
        &caps,
        true,
        &snap,
        &oco_open,
        None,
        &BTreeSet::new(),
        Some(&ext_session(MarketSession::PreMarket)),
        "run-ext-oco",
        &[sample_adjustment("ord-oco-tp", "AAPL", "225")],
        &mut rt_oco,
    )
    .await;
    assert_eq!(n1, 0);

    // 2. AfterHours Bracket TP leg
    let brk_open = vec![sample_open_exit(
        "ord-brk-tp",
        "AAPL",
        OrderType::Limit,
        Some("bracket"),
        "accepted",
        Some("entry-parent"),
    )];
    let mut rt_brk = sample_runtime_with_plan("AAPL", vec!["ord-brk-tp"]);
    let n2 = execute_order_adjustments(
        &cfg,
        &broker,
        &caps,
        true,
        &snap,
        &brk_open,
        None,
        &BTreeSet::new(),
        Some(&ext_session(MarketSession::AfterHours)),
        "run-ext-brk",
        &[sample_adjustment("ord-brk-tp", "AAPL", "225")],
        &mut rt_brk,
    )
    .await;
    assert_eq!(n2, 0);

    // 3. PreMarket Simple TP leg with sibling held StopLimit leg
    let paired_open = vec![
        sample_open_exit("ord-pair-tp", "AAPL", OrderType::Limit, None, "new", None),
        sample_open_exit(
            "ord-pair-sl",
            "AAPL",
            OrderType::StopLimit,
            None,
            "held",
            Some("ord-pair-tp"),
        ),
    ];
    let mut rt_pair = sample_runtime_with_plan("AAPL", vec!["ord-pair-tp", "ord-pair-sl"]);
    let n3 = execute_order_adjustments(
        &cfg,
        &broker,
        &caps,
        true,
        &snap,
        &paired_open,
        None,
        &BTreeSet::new(),
        Some(&ext_session(MarketSession::PreMarket)),
        "run-ext-pair",
        &[sample_adjustment("ord-pair-tp", "AAPL", "225")],
        &mut rt_pair,
    )
    .await;
    assert_eq!(n3, 0);

    // 4. AfterHours plain Simple limit with no sibling stop -> cancel+replace succeeds cleanly
    let simple_open = vec![sample_open_exit(
        "ord-simple-tp",
        "AAPL",
        OrderType::Limit,
        Some("simple"),
        "accepted",
        None,
    )];
    let mut rt_simple = sample_runtime_with_plan("AAPL", vec!["ord-simple-tp"]);
    assert!(!is_extended_hours_protected_compound_exit(
        &simple_open[0],
        &simple_open,
        &rt_simple
    ));
    let n4 = execute_order_adjustments(
        &cfg,
        &broker,
        &caps,
        true,
        &snap,
        &simple_open,
        None,
        &BTreeSet::new(),
        Some(&ext_session(MarketSession::AfterHours)),
        "run-ext-simple",
        &[sample_adjustment("ord-simple-tp", "AAPL", "225")],
        &mut rt_simple,
    )
    .await;
    assert_eq!(n4, 1);
    assert_eq!(
        rt_simple.pending_exit_plans["entry-AAPL"].exit_order_ids,
        vec!["ord-simple-new"]
    );

    let g = st.lock().unwrap();
    assert_eq!(g.count("PATCH", "/v1/orders/"), 4);
    assert_eq!(g.count("DELETE", "/v1/orders/ord-oco-tp"), 0);
    assert_eq!(g.count("DELETE", "/v1/orders/ord-brk-tp"), 0);
    assert_eq!(g.count("DELETE", "/v1/orders/ord-pair-tp"), 0);
    assert_eq!(g.count("DELETE", "/v1/orders/ord-simple-tp"), 1);
    assert_eq!(g.count("POST", "/v1/orders"), 1);
    server.abort();
}

#[tokio::test]
async fn defers_upfront_when_parent_or_chain_leg_is_pending_replace_without_patch_or_cancel() {
    let st = Arc::new(Mutex::new(LoopbackServerState::default()));
    st.lock().unwrap().push(
        "PATCH",
        "/v1/orders/ord-unrelated-tp",
        200,
        json!({
            "id": "ord-unrelated-tp-v2", "client_order_id": "cid-rel", "plugin_id": "alpaca_paper",
            "symbol": "AAPL", "broker_symbol": "AAPL", "asset_class": "us_equity",
            "side": "sell", "order_type": "limit", "order_class": "simple", "time_in_force": "gtc",
            "qty": "10", "filled_qty": "0", "limit_price": "226",
            "status": "new", "raw_status": "new", "submitted_at_utc": Utc::now().to_rfc3339()
        }),
    );

    let (base_url, server) = spawn_loopback_server(Arc::clone(&st)).await;
    let broker = build_gateway_broker(base_url);
    let cfg = AgentConfig::default();
    let caps = default_caps();
    let rth = ext_session(MarketSession::Regular);

    // 1. Replacement child reports "new" while replaced parent in open_orders reports "pending_replace"
    let child_with_inflight_parent = vec![
        sample_open_exit(
            "ord-u-parent",
            "U",
            OrderType::Limit,
            None,
            "pending_replace",
            None,
        ),
        sample_open_exit(
            "ord-u-child",
            "U",
            OrderType::Limit,
            None,
            "new",
            Some("ord-u-parent"),
        ),
    ];
    assert!(find_inflight_chain_blocker(
        &child_with_inflight_parent[1],
        &child_with_inflight_parent
    )
    .is_some());
    let mut rt_u = sample_runtime_with_plan("U", vec!["ord-u-child"]);
    let n_u = execute_order_adjustments(
        &cfg,
        &broker,
        &caps,
        true,
        &sample_snapshot("U", "10", "20"),
        &child_with_inflight_parent,
        None,
        &BTreeSet::new(),
        Some(&rth),
        "run-parent-chain",
        &[sample_adjustment("ord-u-child", "U", "25")],
        &mut rt_u,
    )
    .await;
    assert_eq!(n_u, 0);

    // 2. OCO Limit child must ALSO defer upfront when its OCO Stop sibling is pending_replace!
    let oco_chain_open = vec![
        sample_open_exit(
            "ord-oco-sl-inflight",
            "NVDA",
            OrderType::StopLimit,
            Some("oco"),
            "pending_replace",
            None,
        ),
        sample_open_exit(
            "ord-oco-tp-new",
            "NVDA",
            OrderType::Limit,
            Some("oco"),
            "new",
            None,
        ),
    ];
    assert!(find_inflight_chain_blocker(&oco_chain_open[1], &oco_chain_open).is_some());
    let mut rt_nvda = sample_runtime_with_plan("NVDA", vec!["ord-oco-tp-new"]);
    let n_nvda = execute_order_adjustments(
        &cfg,
        &broker,
        &caps,
        true,
        &sample_snapshot("NVDA", "10", "135"),
        &oco_chain_open,
        None,
        &BTreeSet::new(),
        Some(&rth),
        "run-oco-chain",
        &[sample_adjustment("ord-oco-tp-new", "NVDA", "150")],
        &mut rt_nvda,
    )
    .await;
    assert_eq!(n_nvda, 0);

    // 3. Unrelated Simple Stop leg in pending_replace must NOT block replacing a Simple Limit leg
    let unrelated_open = vec![
        sample_open_exit(
            "ord-unrelated-tp",
            "AAPL",
            OrderType::Limit,
            Some("simple"),
            "accepted",
            None,
        ),
        sample_open_exit(
            "ord-unrelated-sl",
            "AAPL",
            OrderType::Stop,
            Some("simple"),
            "pending_replace",
            None,
        ),
    ];
    assert!(find_inflight_chain_blocker(&unrelated_open[0], &unrelated_open).is_none());
    let mut rt_aapl = sample_runtime_with_plan("AAPL", vec!["ord-unrelated-tp"]);
    let n_aapl = execute_order_adjustments(
        &cfg,
        &broker,
        &caps,
        true,
        &sample_snapshot("AAPL", "10", "205"),
        &unrelated_open,
        None,
        &BTreeSet::new(),
        Some(&rth),
        "run-unrelated-ok",
        &[sample_adjustment("ord-unrelated-tp", "AAPL", "226")],
        &mut rt_aapl,
    )
    .await;
    assert_eq!(n_aapl, 1);

    let g = st.lock().unwrap();
    assert_eq!(g.count("PATCH", "/v1/orders/ord-u-child"), 0);
    assert_eq!(g.count("PATCH", "/v1/orders/ord-oco-tp-new"), 0);
    assert_eq!(g.count("DELETE", "/v1/orders/"), 0);
    assert_eq!(g.count("PATCH", "/v1/orders/ord-unrelated-tp"), 1);
    server.abort();
}

#[tokio::test]
async fn get_ground_truth_prefers_post_when_authenticated_and_falls_back_cleanly() {
    let st = Arc::new(Mutex::new(LoopbackServerState::default()));
    {
        let mut g = st.lock().unwrap();
        // 1. Authenticated POST hits 200 directly for NVDA
        g.push(
            "POST",
            "/api/v1/platform/ground-truth/NVDA",
            200,
            json!({ "snapshot_id": "gt_NVDA_post1", "symbol": "nvda", "numeric_ground_truth": { "spot_price": 135.5 } }),
        );
        // 2. Older server returns 405 on POST for AMD -> falls back to GET /ground-truth/AMD
        g.push(
            "POST",
            "/api/v1/platform/ground-truth/AMD",
            405,
            json!({ "error": "method_not_allowed" }),
        );
        g.push(
            "GET",
            "/api/v1/platform/ground-truth/AMD",
            200,
            json!({ "snapshot_id": "gt_AMD_get1", "symbol": "AMD", "numeric_ground_truth": { "spot_price": 162.0 } }),
        );
        // 3. 501 on POST + 404 on dotted GET -> falls back to dash alias BRK-B (POST succeeds)
        g.push(
            "POST",
            "/api/v1/platform/ground-truth/BRK.B",
            501,
            json!({ "error": "not_implemented" }),
        );
        g.push(
            "GET",
            "/api/v1/platform/ground-truth/BRK.B",
            404,
            json!({ "error": "not_found" }),
        );
        g.push(
            "POST",
            "/api/v1/platform/ground-truth/BRK-B",
            200,
            json!({ "snapshot_id": "gt_BRK_B_post", "symbol": "BRK-B", "numeric_ground_truth": { "spot_price": 480.0 } }),
        );
        // 4. Unauthenticated client (QUANTVIBE_LOCAL_ONLY=1) uses GET directly without POST
        g.push(
            "GET",
            "/api/v1/platform/ground-truth/SPY",
            200,
            json!({ "snapshot_id": "gt_SPY_anon", "symbol": "SPY", "numeric_ground_truth": { "spot_price": 590.0 } }),
        );
    }

    let (base_url, server) = spawn_loopback_server(Arc::clone(&st)).await;
    let auth_client = QuantVibeClient::new_with_policy(
        &base_url,
        Some("qv_test_key_gt_post".to_string()),
        UploadPolicy::LocalOnly,
        &[],
    )
    .unwrap();

    let nvda = auth_client.get_ground_truth("NVDA").await.unwrap();
    assert_eq!(nvda.snapshot_id, "gt_NVDA_post1");
    assert_eq!(nvda.symbol, "NVDA");

    let amd = auth_client.get_ground_truth("AMD").await.unwrap();
    assert_eq!(amd.snapshot_id, "gt_AMD_get1");

    let brkb = auth_client.get_ground_truth("BRK.B").await.unwrap();
    assert_eq!(brkb.snapshot_id, "gt_BRK_B_post");
    assert_eq!(brkb.symbol, "BRK.B");

    let anon_client =
        QuantVibeClient::new_with_policy(&base_url, None, UploadPolicy::LocalOnly, &[])
            .unwrap()
            .with_local_anonymous_reads(true);
    let spy = anon_client.get_ground_truth("SPY").await.unwrap();
    assert_eq!(spy.snapshot_id, "gt_SPY_anon");

    let g = st.lock().unwrap();
    assert_eq!(g.count("POST", "/api/v1/platform/ground-truth/NVDA"), 1);
    assert_eq!(g.count("GET", "/api/v1/platform/ground-truth/NVDA"), 0);
    assert_eq!(g.count("POST", "/api/v1/platform/ground-truth/AMD"), 1);
    assert_eq!(g.count("GET", "/api/v1/platform/ground-truth/AMD"), 1);
    assert_eq!(g.count("POST", "/api/v1/platform/ground-truth/BRK-B"), 1);
    assert_eq!(g.count("POST", "/api/v1/platform/ground-truth/SPY"), 0);
    assert_eq!(g.count("GET", "/api/v1/platform/ground-truth/SPY"), 1);
    server.abort();
}
