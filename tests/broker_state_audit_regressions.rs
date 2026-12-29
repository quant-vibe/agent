//! Zero-mock regression tests for broker, exit manager, persistent state, and Web UI audit fixes.
//!
//! Uses real loopback TCP/HTTP servers, real `TradeGatewayBroker` / `AlpacaBroker` clients,
//! real `RuntimeStateStore` / `UiOverridesStore` files, and real `spawn_ui_server` /
//! `spawn_callback_listener` tasks.

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{Duration as ChronoDuration, Utc};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use prost::Message;
use quant_agent::adapters::{
    AdapterDecision, AdapterError, CycleContext, DecisionAdapter, MarketSessionContext,
};
use quant_agent::approvals::ApprovalQueue;
use quant_agent::broker::alpaca::{is_agent_owned_client_order_id, AlpacaBroker};
use quant_agent::broker::gateway::{pb, TradeGatewayBroker};
use quant_agent::broker::{
    Broker, BrokerCapabilities, BrokerError, OpenOrder, ReplaceOrderRequest,
};
use quant_agent::config::{AdapterKind, AgentConfig, BrokerKind, ExecutionEnv, UploadPolicy};
use quant_agent::decimal::FixedDecimal;
use quant_agent::engine::{agent_order_id_prefix, run_once_cycle, CycleOptions};
use quant_agent::exit_manager::{
    build_exit_order_intent_for_side, deterministic_exit_client_order_id,
    sign_gateway_callback_payload, spawn_callback_listener, verify_gateway_callback_signature,
    ExitFillOutcome, ExitOrderManager, FillCallbackHandlerContext, OrderFillCallbackEvent,
    HEADER_GATEWAY_SIGNATURE, HEADER_GATEWAY_TIMESTAMP,
};
use quant_agent::permission::MarketSession;
use quant_agent::quantvibe_client::QuantVibeClient;
use quant_agent::risk::{
    AccountSnapshot, AssetType, OrderClass, OrderIntent, OrderSide, OrderType, PositionIntentKind,
    PositionSnapshot, RiskPolicy,
};
use quant_agent::secrets::{SecretKeyName, SecretStore};
use quant_agent::state::{
    AgentRuntimeState, FundingPerformanceLedger, PendingExitPlan, PendingExitPlanStatus,
    PendingOrderRecord, RuntimeStateStore, MAX_PENDING_ORDER_RECORDS,
};
use quant_agent::ui::{spawn_ui_server, UiControlState};
use quant_agent::ui_config::{
    resolve_ui_overrides_path, UiConfigOverrides, UiHistoryStore, UiOverridesStore,
};
use quant_agent::wash_sale::WashSaleLossRecord;
use quant_agent::wire::{AutoTradeReviewedInvestmentProto, AutoTradeRunAnalysisProto};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Notify};

fn fd(s: &str) -> FixedDecimal {
    FixedDecimal::from_str_exact(s).unwrap()
}

#[derive(Debug, Clone)]
struct RecordedHttpReq {
    method: String,
    path: String,
    query: String,
    body: Vec<u8>,
}

#[derive(Debug, Clone)]
struct LoopbackReply {
    status: u16,
    content_type: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl LoopbackReply {
    fn json(status: u16, val: &Value) -> Self {
        Self {
            status,
            content_type: "application/json".to_string(),
            headers: Vec::new(),
            body: serde_json::to_vec(val).unwrap(),
        }
    }

    fn proto(status: u16, bytes: Vec<u8>) -> Self {
        Self {
            status,
            content_type: "application/x-protobuf".to_string(),
            headers: Vec::new(),
            body: bytes,
        }
    }

    fn with_header(mut self, k: &str, v: &str) -> Self {
        self.headers.push((k.to_string(), v.to_string()));
        self
    }
}

#[derive(Debug, Default)]
struct LoopbackHttpState {
    requests: Vec<RecordedHttpReq>,
    routes: BTreeMap<(String, String), VecDeque<LoopbackReply>>,
    default_reply: Option<LoopbackReply>,
}

impl LoopbackHttpState {
    fn push(&mut self, method: &str, path: &str, reply: LoopbackReply) {
        self.routes
            .entry((method.to_string(), path.to_string()))
            .or_default()
            .push_back(reply);
    }

    fn count(&self, method: &str, path: &str) -> usize {
        self.requests
            .iter()
            .filter(|r| r.method == method && r.path == path)
            .count()
    }
}

async fn spawn_loopback_http(
    state: Arc<Mutex<LoopbackHttpState>>,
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
                let svc = service_fn(move |req: Request<Incoming>| {
                    let st = Arc::clone(&st);
                    async move {
                        let method = req.method().as_str().to_string();
                        let path = req.uri().path().to_string();
                        let query = req.uri().query().unwrap_or("").to_string();
                        let body = req
                            .into_body()
                            .collect()
                            .await
                            .map(|b| b.to_bytes().to_vec())
                            .unwrap_or_default();
                        let reply = {
                            let mut g = st.lock().unwrap();
                            g.requests.push(RecordedHttpReq {
                                method: method.clone(),
                                path: path.clone(),
                                query,
                                body,
                            });
                            g.routes
                                .get_mut(&(method, path))
                                .and_then(|q| {
                                    if q.len() > 1 {
                                        q.pop_front()
                                    } else {
                                        q.front().cloned()
                                    }
                                })
                                .or_else(|| g.default_reply.clone())
                                .unwrap_or_else(|| {
                                    LoopbackReply::json(404, &json!({ "error": "unconfigured" }))
                                })
                        };
                        let mut builder = Response::builder()
                            .status(StatusCode::from_u16(reply.status).unwrap())
                            .header("content-type", reply.content_type);
                        for (k, v) in reply.headers {
                            builder = builder.header(k, v);
                        }
                        Ok::<_, Infallible>(builder.body(Full::new(Bytes::from(reply.body))).unwrap())
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    (format!("http://{addr}"), handle)
}

fn paper_gateway(base_url: String) -> TradeGatewayBroker {
    TradeGatewayBroker::new(
        base_url,
        Some("gw-test-token-12345".to_string()),
        ExecutionEnv::Paper,
        true,
        false,
        false,
    )
    .unwrap()
    .with_retry_config(1, 5)
}

fn sample_order_intent(symbol: &str, side: OrderSide) -> OrderIntent {
    OrderIntent {
        client_order_id: "qv-12345678-ord1".to_string(),
        symbol: symbol.to_string(),
        asset_type: AssetType::Equity,
        side,
        order_type: OrderType::Limit,
        quantity: fd("5"),
        limit_price: Some(fd("100")),
        stop_price: None,
        option_type: None,
        strike: None,
        expiration: None,
        position_intent: None,
        extended_hours: false,
        time_in_force: Some("day".to_string()),
        order_class: Some(OrderClass::Simple),
        take_profit_price: None,
        stop_loss_price: None,
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "audit regression test".to_string(),
    }
}

fn active_paper_account_json(buying_power: Option<Value>) -> Value {
    let mut obj = json!({
        "plugin_id": "alpaca_paper",
        "environment": "paper",
        "account_id": "PA-AUDIT-1",
        "status": "ACTIVE",
        "currency": "USD",
        "cash": "10000",
        "equity": "10000",
        "last_equity": "10000"
    });
    if let Some(bp) = buying_power {
        obj["buying_power"] = bp;
    }
    obj
}

fn sample_pending_order(completed: bool, age_days: i64) -> PendingOrderRecord {
    PendingOrderRecord {
        client_order_id: "qv-12345678-p".to_string(),
        symbol: "NVDA".to_string(),
        side: OrderSide::Buy,
        intent_commit_id: "commit-1".to_string(),
        intent_reveal_nonce: "nonce-1".to_string(),
        close_avg_cost: None,
        created_at_utc: (Utc::now() - ChronoDuration::days(age_days)).to_rfc3339(),
        streak_applied: false,
        rationale: "test".to_string(),
        run_id: "run-1".to_string(),
        completed,
    }
}

#[tokio::test]
async fn gateway_account_fails_closed_on_unspecified_env_empty_status_and_preserves_zero_bp() {
    let st = Arc::new(Mutex::new(LoopbackHttpState::default()));
    {
        let mut g = st.lock().unwrap();
        g.push("GET", "/v1/positions", LoopbackReply::json(200, &json!({ "positions": [] })));
        // 1. Unspecified environment (proto) -> LiveSafetyGateBlocked
        g.push(
            "GET",
            "/v1/account",
            LoopbackReply::proto(
                200,
                pb::Account {
                    environment: pb::ExecutionEnvironment::Unspecified as i32,
                    status: "ACTIVE".into(),
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
        );
        // 2. Empty status (JSON) -> AccountUnhealthy
        let mut empty_status = active_paper_account_json(Some(json!("5000")));
        empty_status["status"] = json!("   ");
        g.push("GET", "/v1/account", LoopbackReply::json(200, &empty_status));
        // 3. Explicit zero buying_power -> stays 0 (not substituted with cash 10000)
        g.push(
            "GET",
            "/v1/account",
            LoopbackReply::json(200, &active_paper_account_json(Some(json!("0")))),
        );
        // 4. Omitted buying_power -> falls back to cash 10000
        g.push(
            "GET",
            "/v1/account",
            LoopbackReply::json(200, &active_paper_account_json(None)),
        );
        // 5. Protobuf-JSON string-encoded int64 units & nanos
        let mut str_units = active_paper_account_json(Some(json!({ "units": "0", "nanos": 0 })));
        str_units["equity"] = json!({ "units": "12345", "nanos": "500000000" });
        g.push("GET", "/v1/account", LoopbackReply::json(200, &str_units));
        // 6. Nanos overflow i32 -> Err
        let mut bad_nanos = active_paper_account_json(None);
        bad_nanos["equity"] = json!({ "units": 1, "nanos": 9_000_000_000i64 });
        g.push("GET", "/v1/account", LoopbackReply::json(200, &bad_nanos));
    }
    let (base, srv) = spawn_loopback_http(Arc::clone(&st)).await;
    let broker = paper_gateway(base);

    assert!(matches!(
        broker.get_account_snapshot().await,
        Err(BrokerError::LiveSafetyGateBlocked(_))
    ));
    assert!(matches!(
        broker.get_account_snapshot().await,
        Err(BrokerError::AccountUnhealthy(_))
    ));
    let zero_bp = broker.get_account_snapshot().await.unwrap();
    assert_eq!(zero_bp.buying_power, FixedDecimal::ZERO);
    assert_eq!(zero_bp.cash, fd("10000"));

    let fallback_bp = broker.get_account_snapshot().await.unwrap();
    assert_eq!(fallback_bp.buying_power, fd("10000"));

    let parsed_str = broker.get_account_snapshot().await.unwrap();
    assert_eq!(parsed_str.equity_nav, fd("12345.5"));
    assert_eq!(parsed_str.buying_power, FixedDecimal::ZERO);

    assert!(broker.get_account_snapshot().await.is_err());
    srv.abort();
}

#[tokio::test]
async fn gateway_kill_switch_orders_quotes_fills_and_submit_guards() {
    let st = Arc::new(Mutex::new(LoopbackHttpState::default()));
    {
        let mut g = st.lock().unwrap();
        g.push(
            "POST",
            "/v1/kill-switch",
            LoopbackReply::json(200, &json!({ "enabled": true })),
        );
        g.push(
            "GET",
            "/v1/orders",
            LoopbackReply::json(200, &json!({ "orders": [] })),
        );
        let now_rfc = Utc::now().to_rfc3339();
        let old_rfc = (Utc::now() - ChronoDuration::days(2)).to_rfc3339();
        g.push(
            "GET",
            "/v1/orders",
            LoopbackReply::json(
                200,
                &json!({
                    "orders": [
                        { "id": "o-today", "symbol": "AAPL", "side": "buy", "order_type": "limit", "qty": "1", "limit_price": "100", "status": "new", "submitted_at_utc": now_rfc },
                        { "id": "o-missing-ts", "symbol": "AAPL", "side": "buy", "order_type": "limit", "qty": "1", "limit_price": "100", "status": "new", "submitted_at_utc": "" },
                        { "id": "o-bad-ts", "symbol": "AAPL", "side": "buy", "order_type": "limit", "qty": "1", "limit_price": "100", "status": "new", "submitted_at_utc": "not-a-timestamp" },
                        { "id": "o-old", "symbol": "AAPL", "side": "buy", "order_type": "limit", "qty": "1", "limit_price": "100", "status": "new", "submitted_at_utc": old_rfc }
                    ]
                }),
            ),
        );
        g.push(
            "GET",
            "/v1/fills",
            LoopbackReply::json(
                200,
                &json!({
                    "fills": [
                        { "id": "f-empty-cid", "order_id": "o-empty", "client_order_id": "", "symbol": "AAPL", "side": "buy", "qty": "1", "price": "100" },
                        { "id": "f-act-1", "order_id": "o-instant", "client_order_id": "qv-12345678-a", "symbol": "AAPL", "side": "buy", "qty": "1", "price": "100" },
                        { "id": "f-act-2", "order_id": "o-rest", "client_order_id": "qv-12345678-b", "symbol": "AAPL", "side": "buy", "qty": "1", "price": "101" }
                    ]
                }),
            ),
        );
        // Empty client_order_id 500 -> must NOT retry or query /by-client-id/
        g.push(
            "POST",
            "/v1/orders",
            LoopbackReply::json(500, &json!({ "error": "transient" })),
        );
        // Opening short Simple Sell -> attaches TP/SL wire legs
        g.push(
            "POST",
            "/v1/orders",
            LoopbackReply::json(
                200,
                &json!({ "id": "gw-short-1", "client_order_id": "qv-12345678-sh", "symbol": "TSLA", "side": "sell", "order_type": "limit", "qty": "5", "filled_qty": "0", "status": "new" }),
            ),
        );
        g.push(
            "POST",
            "/v1/orders",
            LoopbackReply::json(502, &json!({ "error": "upstream" })),
        );
        g.push(
            "GET",
            "/v1/orders/by-client-id/qv-12345678-delay",
            LoopbackReply::json(404, &json!({ "error": "unknown" })),
        );
        g.push("POST", "/v1/orders", LoopbackReply::json(200, &json!({
            "id": "gw-partial", "client_order_id": "qv-12345678-partial", "symbol": "TSLA",
            "side": "sell", "order_type": "limit", "qty": "5", "filled_qty": null, "status": "canceled"
        })));
        // Quote batches (115 symbols -> 3 chunks of <=50)
        g.push(
            "GET",
            "/v1/quotes/latest",
            LoopbackReply::json(200, &json!({ "quotes": { "S0": { "last_price": "10.0" } } })),
        );
        g.push(
            "GET",
            "/v1/quotes/latest",
            LoopbackReply::json(200, &json!({ "quotes": { "S50": { "last_price": "20.0" } } })),
        );
        g.push(
            "GET",
            "/v1/quotes/latest",
            LoopbackReply::json(200, &json!({ "quotes": { "S100": { "last_price": "30.0" } } })),
        );
        // Retry-After u64::MAX must not panic/overflow
        g.push(
            "GET",
            "/v1/health",
            LoopbackReply::json(429, &json!({ "error": "rate" }))
                .with_header("retry-after", "18446744073709551615"),
        );
        g.push(
            "GET",
            "/v1/health",
            LoopbackReply::json(
                200,
                &json!({ "healthy": true, "plugin_id": "alpaca", "environment": "paper", "message": "ok" }),
            ),
        );
    }
    let (base, srv) = spawn_loopback_http(Arc::clone(&st)).await;
    let broker = paper_gateway(base);

    // Kill switch includes allow_risk_reducing_closes: true by default and false when requested
    broker.set_gateway_kill_switch(true, "halt").await.unwrap();
    broker
        .set_gateway_kill_switch_with_options(true, "hard", false)
        .await
        .unwrap();
    let ks_bodies: Vec<Value> = st
        .lock()
        .unwrap()
        .requests
        .iter()
        .filter(|r| r.path == "/v1/kill-switch")
        .map(|r| serde_json::from_slice(&r.body).unwrap())
        .collect();
    assert_eq!(ks_bodies[0]["allow_risk_reducing_closes"], json!(true));
    assert_eq!(ks_bodies[1]["allow_risk_reducing_closes"], json!(false));

    // list_open_orders passes limit=500
    broker.list_open_orders().await.unwrap();
    // get_daily_order_stats passes limit=500 and skips missing/invalid/old submitted_at_utc
    let start_rfc = (Utc::now() - ChronoDuration::hours(1)).to_rfc3339();
    let stats = broker.get_daily_order_stats(&start_rfc).await.unwrap();
    assert_eq!(stats.orders_submitted_today, 1);

    let order_queries: Vec<String> = st
        .lock()
        .unwrap()
        .requests
        .iter()
        .filter(|r| r.method == "GET" && r.path == "/v1/orders")
        .map(|r| r.query.clone())
        .collect();
    assert_eq!(
        order_queries,
        vec!["status=open&limit=500", "status=all&limit=500"]
    );

    // list_recent_fills skips empty client_order_id and deduplicates against synced gateway-o-instant
    broker
        .mark_fills_synced(&["gateway-o-instant".to_string()])
        .await;
    let fills = broker.list_recent_fills(Some("qv-12345678-")).await.unwrap();
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].client_fill_id, "gateway-f-act-2");

    // Empty client_order_id on 500 must NOT retry or call /by-client-id/
    let mut empty_cid_ord = sample_order_intent("AAPL", OrderSide::Buy);
    empty_cid_ord.client_order_id = "   ".to_string();
    assert!(broker.submit_order(&empty_cid_ord, None).await.is_err());
    {
        let g = st.lock().unwrap();
        assert_eq!(g.count("POST", "/v1/orders"), 1);
        assert!(g
            .requests
            .iter()
            .all(|r| !r.path.starts_with("/v1/orders/by-client-id")));
    }

    // Unknown time_in_force rejected in submit_order and replace_order
    let mut bad_tif = sample_order_intent("AAPL", OrderSide::Buy);
    bad_tif.time_in_force = Some("bogus_tif".to_string());
    assert!(broker.submit_order(&bad_tif, None).await.is_err());
    assert!(broker
        .replace_order(
            "ord-1",
            &ReplaceOrderRequest {
                time_in_force: Some("bogus_tif".to_string()),
                ..Default::default()
            }
        )
        .await
        .is_err());

    // Opening short Simple Sell attaches TP/SL wire legs
    let mut short_ord = sample_order_intent("TSLA", OrderSide::Sell);
    short_ord.client_order_id = "qv-12345678-sh".to_string();
    short_ord.position_intent = Some(PositionIntentKind::SellToOpen);
    short_ord.take_profit_price = Some(fd("80"));
    short_ord.stop_loss_price = Some(fd("110"));
    broker.submit_order(&short_ord, Some(fd("100"))).await.unwrap();
    let short_wire = {
        let g = st.lock().unwrap();
        let last_post = g
            .requests
            .iter()
            .rev()
            .find(|r| r.method == "POST" && r.path == "/v1/orders")
            .unwrap();
        pb::SubmitOrderRequest::decode(last_post.body.as_slice()).unwrap()
    };
    assert!(short_wire.take_profit.is_some());
    assert!(short_wire.stop_loss.is_some());

    short_ord.client_order_id = "qv-12345678-delay".into();
    let error = broker
        .submit_order(&short_ord, Some(fd("100")))
        .await
        .unwrap_err();
    assert!(matches!(error, BrokerError::HttpStatus { status: 502, .. }));
    assert!(!quant_agent::approvals::is_definitive_broker_rejection(
        &error
    ));
    {
        let g = st.lock().unwrap();
        assert_eq!(
            g.count("GET", "/v1/orders/by-client-id/qv-12345678-delay"),
            1
        );
        assert_eq!(g.count("POST", "/v1/orders"), 3);
    }
    short_ord.client_order_id = "qv-12345678-partial".into();
    let error = broker
        .submit_order(&short_ord, Some(fd("100")))
        .await
        .unwrap_err();
    assert!(matches!(error, BrokerError::SubmissionUnknown));
    assert!(!quant_agent::approvals::is_definitive_broker_rejection(
        &error
    ));
    assert_eq!(st.lock().unwrap().count("POST", "/v1/orders"), 4);

    // 115 symbols chunked into 3 batches of <=50
    let syms: Vec<String> = (0..115).map(|i| format!("S{i}")).collect();
    let quotes = broker.get_latest_quotes(&syms).await.unwrap();
    assert_eq!(quotes.len(), 3);
    assert_eq!(st.lock().unwrap().count("GET", "/v1/quotes/latest"), 3);

    // Retry-After u64::MAX clamps safely without overflow panic (sleeps MAX_BACKOFF_MS=5s and retries once)
    let health = broker.health_check().await.unwrap();
    assert!(health.contains("alpaca"));
    srv.abort();
}

#[tokio::test]
async fn gateway_rejects_oversized_and_truncated_response_bodies() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        // 1. Oversized Content-Length (> 16 MiB)
        if let Ok((mut s, _)) = listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = s.read(&mut buf).await;
            let _ = s
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 20000000\r\nConnection: close\r\n\r\n{}",
                )
                .await;
        }
        // 2. Truncated body (EOF before Content-Length)
        if let Ok((mut s, _)) = listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = s.read(&mut buf).await;
            let _ = s
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 500\r\nConnection: close\r\n\r\n{\"partial\":",
                )
                .await;
        }
    });
    let broker = TradeGatewayBroker::new(
        format!("http://{addr}"),
        Some("tok".into()),
        ExecutionEnv::Paper,
        true,
        false,
        false,
    )
    .unwrap()
    .with_retry_config(0, 5);

    assert!(broker.health_check().await.is_err());
    assert!(broker.health_check().await.is_err());
    srv.abort();
}

#[tokio::test]
async fn alpaca_replace_order_dual_type_fields_after_validation_and_ownership() {
    let st = Arc::new(Mutex::new(LoopbackHttpState::default()));
    {
        let mut g = st.lock().unwrap();
        g.push(
            "PATCH",
            "/v2/orders/alp-ord-1",
            LoopbackReply::json(
                200,
                &json!({
                    "id": "alp-ord-2",
                    "client_order_id": "exit_ag_rep_1",
                    "symbol": "BRK.B",
                    "status": "new",
                    "type": "limit",
                    "order_type": "limit",
                    "side": "sell_short_exempt",
                    "qty": "8",
                    "filled_qty": "0",
                    "limit_price": "490.00"
                }),
            ),
        );
        g.push(
            "GET",
            "/v2/orders",
            LoopbackReply::json(
                200,
                &json!([
                    {
                        "id": "alp-ts-1",
                        "client_order_id": "exit_ag_ts",
                        "symbol": "NVDA",
                        "status": "new",
                        "type": "trailing_stop",
                        "order_type": "trailing_stop",
                        "side": "sell_short",
                        "qty": "4",
                        "filled_qty": "0",
                        "stop_price": "120.00",
                        "time_in_force": "gtc",
                        "asset_class": "us_equity"
                    }
                ]),
            ),
        );
    }
    let (base, srv) = spawn_loopback_http(Arc::clone(&st)).await;
    let broker = AlpacaBroker::new_with_base_url(
        "PKTEST1234567890ABCD".into(),
        "secret-value-1234567890".into(),
        base,
        false,
    )
    .unwrap();
    assert!(broker.capabilities().supports_replace);
    {
        let mut g = st.lock().unwrap();
        for status in [503, 429, 200] {
            g.push("POST", "/v2/orders", LoopbackReply::json(status, &json!({})));
        }
        for _ in 0..3 {
            g.push("GET", "/v2/orders:by_client_order_id", LoopbackReply::json(404, &json!({})));
        }
    }
    let mut intent = sample_order_intent("BRK.B", OrderSide::Buy);
    let err = broker.submit_order(&intent, None).await.unwrap_err();
    assert!(matches!(err, BrokerError::HttpStatus { status: 503, .. }), "{err:?}");
    assert_eq!(st.lock().unwrap().count("POST", "/v2/orders"), 1);
    // Both the SDK and the adapter probe the 503. Neither may repeat the POST.
    assert_eq!(st.lock().unwrap().count("GET", "/v2/orders:by_client_order_id"), 2);
    intent.client_order_id = "qv-12345678-retry".into();
    let err = broker.submit_order(&intent, None).await.unwrap_err();
    assert!(matches!(err, BrokerError::SubmissionUnknown), "{err:?}");
    assert!(!quant_agent::approvals::is_definitive_broker_rejection(&err));
    assert_eq!(st.lock().unwrap().count("GET", "/v2/orders:by_client_order_id"), 3);
    assert_eq!(st.lock().unwrap().count("POST", "/v2/orders"), 3);

    // Valid replace_order mapping stop_limit_price -> limit_price
    let snap = broker
        .replace_order(
            "alp-ord-1",
            &ReplaceOrderRequest {
                quantity: Some(fd("8")),
                stop_limit_price: Some(fd("490")),
                time_in_force: Some("gtc".into()),
                client_order_id: Some("exit_ag_rep_1".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(snap.broker_order_ref, "alp-ord-2");
    assert_eq!(snap.quantity, fd("8"));
    let patch_body: Value = {
        let g = st.lock().unwrap();
        let req = g.requests.iter().find(|r| r.method == "PATCH").unwrap();
        serde_json::from_slice(&req.body).unwrap()
    };
    assert_eq!(patch_body["limit_price"], json!("490"));
    assert_eq!(patch_body["qty"], json!("8"));

    // Reject empty order ref, conflicting limit_price/stop_limit_price, >48-char cid, invalid TIF
    assert!(broker
        .replace_order("  ", &ReplaceOrderRequest::default())
        .await
        .is_err());
    assert!(broker
        .replace_order(
            "alp-ord-1",
            &ReplaceOrderRequest {
                limit_price: Some(fd("100")),
                stop_limit_price: Some(fd("99")),
                ..Default::default()
            }
        )
        .await
        .is_err());
    assert!(broker
        .replace_order(
            "alp-ord-1",
            &ReplaceOrderRequest {
                client_order_id: Some("x".repeat(49)),
                ..Default::default()
            }
        )
        .await
        .is_err());
    assert!(broker
        .replace_order(
            "alp-ord-1",
            &ReplaceOrderRequest {
                time_in_force: Some("bogus".into()),
                ..Default::default()
            }
        )
        .await
        .is_err());

    // trailing_stop + sell_short + dual type/order_type fields decode cleanly
    let open = broker.list_open_orders().await.unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].order_type, OrderType::Stop);
    assert_eq!(open[0].side, OrderSide::Sell);

    // Invalid RFC 3339 `after` timestamp fails closed
    assert!(broker.get_daily_order_stats("not-a-date").await.is_err());

    // Agent exit ownership prefix rules
    assert!(is_agent_owned_client_order_id("exit_ag_ord1_auto", "qv-12345678-"));
    assert!(is_agent_owned_client_order_id("exit_legacy_ord1", "qv-12345678-"));
    assert!(!is_agent_owned_client_order_id("exit_tp_ord1_r1", "qv-12345678-"));
    assert!(!is_agent_owned_client_order_id("exit_sl_ord1_r1", "qv-12345678-"));
    srv.abort();
}

#[tokio::test]
async fn exit_manager_cid_skew_quantization_scale_in_clock_and_scope() {
    // 1. exit_ag_ prefix and i64::MIN timestamp overflow safety
    assert_eq!(
        deterministic_exit_client_order_id("ord-1", "auto", 64),
        "exit_ag_ord-1_auto"
    );
    assert!(verify_gateway_callback_signature(
        "secret-12345",
        Some(&i64::MIN.to_string()),
        Some("sha256=deadbeef"),
        b"{}",
        1_700_000_000
    )
    .is_err());

    // 2. Strict 1-tick stop-limit offset & invalid OCO geometry rejection
    let caps = BrokerCapabilities {
        supports_oco_orders: true,
        supports_extended_hours: true,
        ..Default::default()
    };
    let long_oco = build_exit_order_intent_for_side(
        "AAPL",
        AssetType::Equity,
        OrderSide::Buy,
        fd("5"),
        Some(fd("120")),
        Some(fd("100")),
        Some(fd("100")),
        &caps,
        false,
        "exit_ag_1".into(),
        "test".into(),
    )
    .unwrap();
    assert_eq!(long_oco.stop_loss_limit_price, Some(fd("99.99")));

    let short_oco = build_exit_order_intent_for_side(
        "AAPL",
        AssetType::Equity,
        OrderSide::Sell,
        fd("5"),
        Some(fd("80")),
        Some(fd("100")),
        Some(fd("100")),
        &caps,
        false,
        "exit_ag_2".into(),
        "test".into(),
    )
    .unwrap();
    assert_eq!(short_oco.stop_loss_limit_price, Some(fd("100.01")));

    // Inverted OCO geometry rejected
    assert!(build_exit_order_intent_for_side(
        "AAPL",
        AssetType::Equity,
        OrderSide::Buy,
        fd("5"),
        Some(fd("99")),
        Some(fd("100")),
        None,
        &caps,
        false,
        "exit_ag_3".into(),
        "test".into(),
    )
    .is_err());

    // 3. on_entry_fill: Lot 2 scale-in is NOT skipped by Lot 1's bracket exit; clock error fails closed
    let st = Arc::new(Mutex::new(LoopbackHttpState::default()));
    let now = Utc::now().to_rfc3339();
    {
        let mut g = st.lock().unwrap();
        g.push(
            "GET",
            "/v1/account",
            LoopbackReply::json(200, &active_paper_account_json(Some(json!("10000")))),
        );
        g.push(
            "GET",
            "/v1/positions",
            LoopbackReply::json(
                200,
                &json!({
                    "positions": [{ "symbol": "AAPL", "asset_class": "us_equity", "qty": "10", "avg_entry_price": "100", "current_price": "101" }]
                }),
            ),
        );
        g.push(
            "GET",
            "/v1/orders",
            LoopbackReply::json(
                200,
                &json!({
                    "orders": [{
                        "id": "lot1-exit", "client_order_id": "exit_ag_lot-1_auto",
                        "parent_order_id": "lot-1", "symbol": "AAPL", "asset_class": "us_equity",
                        "side": "sell", "order_type": "limit", "order_class": "bracket",
                        "qty": "5", "filled_qty": "0", "limit_price": "120", "status": "new"
                    }]
                }),
            ),
        );
        g.push(
            "GET",
            "/v1/plugins",
            LoopbackReply::json(
                200,
                &json!({ "default_plugin": "alpaca", "plugins": [{ "id": "alpaca", "capabilities": { "supports_oco_orders": true, "supports_extended_hours": true } }] }),
            ),
        );
        // First clock returns 500 -> must fail closed and defer without submitting!
        g.push(
            "GET",
            "/v1/clock",
            LoopbackReply::json(500, &json!({ "error": "clock down" })),
        );
        // Second clock returns regular open -> submits Lot 2's 5-share exit!
        g.push(
            "GET",
            "/v1/clock",
            LoopbackReply::json(
                200,
                &json!({ "timestamp": now, "is_open": true, "session_phase": "regular" }),
            ),
        );
        g.push(
            "POST",
            "/v1/orders",
            LoopbackReply::json(
                200,
                &json!({ "id": "lot2-exit", "client_order_id": "exit_ag_lot-2_delta-5-5", "symbol": "AAPL", "side": "sell", "order_type": "limit", "order_class": "oco", "qty": "5", "filled_qty": "0", "status": "new" }),
            ),
        );
    }
    let (base, srv) = spawn_loopback_http(Arc::clone(&st)).await;
    let broker = Arc::new(paper_gateway(base).with_retry_config(0, 1));
    let dir = tempfile::tempdir().unwrap();
    let store = RuntimeStateStore::new(dir.path().join("state.json"));
    store
        .update(|s| {
            s.record_pending_exit_plan(PendingExitPlan {
                entry_order_id: "lot-2".into(),
                client_order_id: "qv-12345678-lot2".into(),
                symbol: "AAPL".into(),
                asset_type: AssetType::Equity,
                side: OrderSide::Buy,
                qty: fd("5"),
                entry_price: Some(fd("100")),
                take_profit_price: Some(fd("125")),
                stop_loss_price: Some(fd("95")),
                stop_loss_limit_price: Some(fd("94.50")),
                bracket_attached_natively: false,
                exit_order_ids: Vec::new(),
                status: PendingExitPlanStatus::AwaitingEntryFill,
                created_at_utc: now.clone(),
                updated_at_utc: now.clone(),
            });
        })
        .unwrap();

    // Send via callback listener to verify priority_review_notify is NOT woken on session-deferred exit
    let secret_store = SecretStore::new(dir.path().join("secrets.json"));
    secret_store
        .save_secret(SecretKeyName::TradeGatewayToken, "cb-secret-0123456789")
        .unwrap();
    let notify = Arc::new(Notify::new());
    let ctx = Arc::new(FillCallbackHandlerContext {
        broker: broker.clone(),
        state_store: store.clone(),
        policy: RiskPolicy::default(),
        secret_store,
        priority_review_notify: Some(Arc::clone(&notify)),
    });
    let (cb_tx, cb_rx) = watch::channel(false);
    let (cb_addr, cb_handle) = spawn_callback_listener("127.0.0.1:0", ctx, cb_rx)
        .await
        .unwrap();

    let ev = OrderFillCallbackEvent {
        fill_id: "fill-lot2".into(),
        order_id: "lot-2".into(),
        client_order_id: "qv-12345678-lot2".into(),
        parent_order_id: None,
        plugin_id: "alpaca".into(),
        symbol: "AAPL".into(),
        asset_type: "equity".into(),
        side: "buy".into(),
        filled_qty: "5".into(),
        filled_avg_price: "100".into(),
        order_status: "filled".into(),
        order_class: "simple".into(),
        has_active_child_legs: false,
        armed_exit_order_ids: Vec::new(),
        occurred_at_utc: now.clone(),
    };
    let ev_bytes = serde_json::to_vec(&ev).unwrap();
    let ts_now = Utc::now().timestamp();
    let sig = sign_gateway_callback_payload("cb-secret-0123456789", ts_now, &ev_bytes);
    let http = reqwest::Client::new();
    let r1: Value = http
        .post(format!("http://{cb_addr}/v1/callbacks/order-filled"))
        .header(HEADER_GATEWAY_TIMESTAMP, ts_now.to_string())
        .header(HEADER_GATEWAY_SIGNATURE, &sig)
        .body(ev_bytes.clone())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r1["ok"], true);
    assert_eq!(st.lock().unwrap().count("POST", "/v1/orders"), 0);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), notify.notified())
            .await
            .is_err(),
        "session-deferred exit must NOT wake priority_review_notify"
    );

    // Retry once clock is healthy -> submits Lot 2 exit for 5 shares (not skipped by Lot 1!)
    let out2 = ExitOrderManager::on_entry_fill(broker.as_ref(), &store, &RiskPolicy::default(), &ev)
        .await
        .unwrap();
    assert!(matches!(out2, ExitFillOutcome::ExitOrderPlaced { .. }));
    assert_eq!(st.lock().unwrap().count("POST", "/v1/orders"), 1);

    {
        let g = st.lock().unwrap();
        let post = g.requests.iter().find(|r| r.method == "POST").unwrap();
        let submitted = pb::SubmitOrderRequest::decode(post.body.as_slice()).unwrap();
        assert_eq!(submitted.client_order_id, "exit_ag_lot-2_delta-5-5");
        assert_eq!(submitted.qty.unwrap().units, 5);
    }

    // 4. reconcile_unprotected_positions_scoped skips unmanaged symbols & skips closed live positions
    let stale_snap = AccountSnapshot {
        positions: vec![PositionSnapshot {
            symbol: "MSFT".into(),
            asset_type: AssetType::Equity,
            quantity: fd("10"),
            avg_cost: fd("300"),
            mark_price: fd("305"),
            market_value: fd("3050"),
            unrealized_pnl: fd("50"),
            option_type: None,
            strike: None,
            expiration: None,
        }],
        ..Default::default()
    };
    let empty_set: HashSet<String> = HashSet::new();
    let scoped_empty = ExitOrderManager::reconcile_unprotected_positions_scoped(
        broker.as_ref(),
        &store,
        &RiskPolicy::default(),
        &stale_snap,
        &[],
        None,
        false,
        Some(&empty_set),
    )
    .await;
    assert!(scoped_empty.unprotected_holdings.is_empty());
    assert!(scoped_empty.auto_armed_refs.is_empty());

    // Add plan for MSFT and re-run with MSFT managed, while live snapshot only has AAPL (MSFT closed)
    store
        .update(|s| {
            s.record_pending_exit_plan(PendingExitPlan {
                entry_order_id: "msft-ent".into(),
                client_order_id: "qv-msft".into(),
                symbol: "MSFT".into(),
                asset_type: AssetType::Equity,
                side: OrderSide::Buy,
                qty: fd("10"),
                entry_price: Some(fd("300")),
                take_profit_price: Some(fd("330")),
                stop_loss_price: Some(fd("285")),
                stop_loss_limit_price: None,
                bracket_attached_natively: false,
                exit_order_ids: Vec::new(),
                status: PendingExitPlanStatus::AwaitingEntryFill,
                created_at_utc: now.clone(),
                updated_at_utc: now.clone(),
            });
        })
        .unwrap();
    st.lock().unwrap().push(
        "GET",
        "/v1/orders",
        LoopbackReply::json(200, &json!({ "orders": [] })),
    );
    let msft_set: HashSet<String> = ["MSFT".to_string()].into_iter().collect();
    let scoped_closed = ExitOrderManager::reconcile_unprotected_positions_scoped(
        broker.as_ref(),
        &store,
        &RiskPolicy::default(),
        &stale_snap,
        &[],
        None,
        false,
        Some(&msft_set),
    )
    .await;
    assert!(scoped_closed.auto_armed_refs.is_empty());
    assert_eq!(st.lock().unwrap().count("POST", "/v1/orders"), 1);

    let _ = cb_tx.send(true);
    cb_handle.abort();
    srv.abort();
}

#[tokio::test]
async fn exit_manager_upsize_adds_filled_qty_and_skips_gateway_or_manual_exits_and_short_sell() {
    let st = Arc::new(Mutex::new(LoopbackHttpState::default()));
    let now = Utc::now().to_rfc3339();
    {
        let mut g = st.lock().unwrap();
        g.push(
            "GET",
            "/v1/account",
            LoopbackReply::json(200, &active_paper_account_json(Some(json!("10000")))),
        );
        g.push(
            "GET",
            "/v1/positions",
            LoopbackReply::json(
                200,
                &json!({
                    "positions": [
                        { "symbol": "NVDA", "asset_class": "us_equity", "qty": "8", "avg_entry_price": "100", "current_price": "100" },
                        { "symbol": "TSLA", "asset_class": "us_equity", "qty": "-4", "avg_entry_price": "200", "current_price": "198" }
                    ]
                }),
            ),
        );
        // 1. Agent exit has filled_qty=2, remaining=1 (total=3), live=8, filled_qty=8 -> PATCH qty=10 (8+2)
        g.push(
            "GET",
            "/v1/orders",
            LoopbackReply::json(
                200,
                &json!({
                    "orders": [{
                        "id": "ag-ex-1", "client_order_id": "exit_ag_ent-nvda_auto",
                        "symbol": "NVDA", "side": "sell", "order_type": "limit",
                        "order_class": "simple", "qty": "3", "filled_qty": "2",
                        "limit_price": "120", "status": "partially_filled"
                    }]
                }),
            ),
        );
        g.push(
            "PATCH",
            "/v1/orders/ag-ex-1",
            LoopbackReply::json(
                200,
                &json!({ "id": "ag-ex-2", "client_order_id": "exit_ag_ent-nvda_auto", "symbol": "NVDA", "side": "sell", "order_type": "limit", "qty": "10", "filled_qty": "2", "status": "partially_filled" }),
            ),
        );
        // 2. Gateway-owned exit_tp_* must NOT be replaced
        g.push(
            "GET",
            "/v1/orders",
            LoopbackReply::json(
                200,
                &json!({
                    "orders": [{
                        "id": "gw-tp-1", "client_order_id": "exit_tp_ent-nvda_r1",
                        "symbol": "NVDA", "side": "sell", "order_type": "limit",
                        "order_class": "simple", "qty": "3", "filled_qty": "0",
                        "limit_price": "120", "status": "new"
                    }]
                }),
            ),
        );
        g.push(
            "GET",
            "/v1/plugins",
            LoopbackReply::json(
                200,
                &json!({ "default_plugin": "alpaca", "plugins": [{ "id": "alpaca", "capabilities": { "supports_oco_orders": false } }] }),
            ),
        );
        g.push(
            "GET",
            "/v1/clock",
            LoopbackReply::json(
                200,
                &json!({ "timestamp": now, "is_open": true, "session_phase": "regular" }),
            ),
        );
        g.push(
            "POST",
            "/v1/orders",
            LoopbackReply::json(
                200,
                &json!({ "id": "ag-delta-1", "client_order_id": "exit_ag_ent-nvda_delta-5-8", "symbol": "NVDA", "side": "sell", "order_type": "limit", "qty": "5", "filled_qty": "0", "status": "new" }),
            ),
        );
        // 3. Bare "sell" with no plan when short position exists (TSLA -4) -> AwaitingAiTargetDecision (not ClosingFillRecorded)
        g.push(
            "GET",
            "/v1/orders",
            LoopbackReply::json(200, &json!({ "orders": [] })),
        );
    }
    let (base, srv) = spawn_loopback_http(Arc::clone(&st)).await;
    let broker = paper_gateway(base).with_retry_config(0, 1);
    let dir = tempfile::tempdir().unwrap();
    let store = RuntimeStateStore::new(dir.path().join("state.json"));
    store
        .update(|s| {
            s.record_pending_exit_plan(PendingExitPlan {
                entry_order_id: "ent-nvda".into(),
                client_order_id: "qv-nvda".into(),
                symbol: "NVDA".into(),
                asset_type: AssetType::Equity,
                side: OrderSide::Buy,
                qty: fd("8"),
                entry_price: Some(fd("100")),
                take_profit_price: Some(fd("120")),
                stop_loss_price: None,
                stop_loss_limit_price: None,
                bracket_attached_natively: false,
                exit_order_ids: vec!["ag-ex-1".into()],
                status: PendingExitPlanStatus::PartiallyProtected,
                created_at_utc: now.clone(),
                updated_at_utc: now.clone(),
            });
        })
        .unwrap();

    let ev1 = OrderFillCallbackEvent {
        fill_id: "f-up-1".into(),
        order_id: "ent-nvda".into(),
        client_order_id: "qv-nvda".into(),
        parent_order_id: None,
        plugin_id: "alpaca".into(),
        symbol: "NVDA".into(),
        asset_type: "equity".into(),
        side: "buy".into(),
        filled_qty: "8".into(),
        filled_avg_price: "100".into(),
        order_status: "filled".into(),
        order_class: "simple".into(),
        has_active_child_legs: false,
        armed_exit_order_ids: Vec::new(),
        occurred_at_utc: now.clone(),
    };
    let r1 = ExitOrderManager::on_entry_fill(&broker, &store, &RiskPolicy::default(), &ev1)
        .await
        .unwrap();
    assert!(matches!(r1, ExitFillOutcome::ExitOrderPlaced { .. }));
    let patch_qty = {
        let g = st.lock().unwrap();
        let req = g.requests.iter().find(|r| r.method == "PATCH").unwrap();
        pb::ReplaceOrderRequest::decode(req.body.as_slice())
            .unwrap()
            .qty
            .unwrap()
            .units
    };
    assert_eq!(patch_qty, 10, "replace_order must pass target (8) + filled (2) = 10");

    // Reset plan to partially protected with gateway exit_tp_1 -> must NOT PATCH gw-tp-1
    store
        .update(|s| {
            let p = s.pending_exit_plans.get_mut("ent-nvda").unwrap();
            p.status = PendingExitPlanStatus::PartiallyProtected;
            p.exit_order_ids = vec!["gw-tp-1".into()];
        })
        .unwrap();
    let mut ev2 = ev1.clone();
    ev2.fill_id = "f-up-2".into();
    let _ = ExitOrderManager::on_entry_fill(&broker, &store, &RiskPolicy::default(), &ev2)
        .await
        .unwrap();
    assert_eq!(st.lock().unwrap().count("PATCH", "/v1/orders/gw-tp-1"), 0);

    {
        let g = st.lock().unwrap();
        let post = g.requests.iter().find(|r| r.method == "POST").unwrap();
        let submitted = pb::SubmitOrderRequest::decode(post.body.as_slice()).unwrap();
        assert_eq!(submitted.client_order_id, "exit_ag_ent-nvda_delta-5-8");
        assert_eq!(submitted.qty.unwrap().units, 5);
    }

    // Bare "sell" with short TSLA position and no plan -> NOT ClosingFillRecorded
    let short_ev = OrderFillCallbackEvent {
        fill_id: "f-short-1".into(),
        order_id: "ent-tsla-short".into(),
        client_order_id: "qv-tsla".into(),
        parent_order_id: None,
        plugin_id: "alpaca".into(),
        symbol: "TSLA".into(),
        asset_type: "equity".into(),
        side: "sell".into(),
        filled_qty: "4".into(),
        filled_avg_price: "200".into(),
        order_status: "filled".into(),
        order_class: "simple".into(),
        has_active_child_legs: false,
        armed_exit_order_ids: Vec::new(),
        occurred_at_utc: now,
    };
    let r_short =
        ExitOrderManager::on_entry_fill(&broker, &store, &RiskPolicy::default(), &short_ev)
            .await
            .unwrap();
    assert_eq!(r_short, ExitFillOutcome::AwaitingAiTargetDecision);
    srv.abort();
}

#[tokio::test]
async fn exit_oco_upgrade_precheck_skips_cancel_on_bad_geometry_gateway_prefix_and_partial_fill() {
    let st = Arc::new(Mutex::new(LoopbackHttpState::default()));
    {
        let mut g = st.lock().unwrap();
        g.push(
            "GET",
            "/v1/plugins",
            LoopbackReply::json(
                200,
                &json!({ "default_plugin": "alpaca", "plugins": [{ "id": "alpaca", "capabilities": { "supports_oco_orders": true, "supports_extended_hours": true } }] }),
            ),
        );
    }
    let (base, srv) = spawn_loopback_http(Arc::clone(&st)).await;
    let broker = paper_gateway(base).with_retry_config(0, 1);
    let dir = tempfile::tempdir().unwrap();
    let store = RuntimeStateStore::new(dir.path().join("state.json"));
    let now = Utc::now().to_rfc3339();
    store
        .update(|s| {
            s.record_pending_exit_plan(PendingExitPlan {
                entry_order_id: "ent-sp".into(),
                client_order_id: "qv-sp".into(),
                symbol: "SPXU".into(),
                asset_type: AssetType::Equity,
                side: OrderSide::Buy,
                qty: fd("5"),
                entry_price: Some(fd("22")),
                take_profit_price: Some(fd("24.50")),
                stop_loss_price: Some(fd("20.50")),
                stop_loss_limit_price: None,
                bracket_attached_natively: false,
                exit_order_ids: vec!["tp-1".into()],
                status: PendingExitPlanStatus::ExitOrderPlaced,
                created_at_utc: now.clone(),
                updated_at_utc: now.clone(),
            });
        })
        .unwrap();
    let ms = MarketSessionContext {
        session_phase: "regular".into(),
        session: MarketSession::Regular,
        can_trade_equities: true,
        can_trade_options: true,
        is_extended_hours: false,
        schedule_mode: "23_5".into(),
        overnight_tradable_by_symbol: BTreeMap::new(),
    };
    let make_open = |cid: &str, filled: &str| OpenOrder {
        broker_order_ref: "tp-1".into(),
        client_order_id: cid.into(),
        symbol: "SPXU".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Sell,
        order_type: OrderType::Limit,
        quantity: fd("5"),
        filled_quantity: fd(filled),
        remaining_quantity: fd("5").checked_sub(fd(filled)).unwrap(),
        notional: None,
        limit_price: Some(fd("24.50")),
        stop_price: None,
        status: "new".into(),
        order_class: Some("simple".into()),
        time_in_force: Some("day".into()),
        submitted_at_utc: None,
        parent_order_id: None,
    };

    // 1. mark_price >= take_profit -> skipped BEFORE cancel (0 DELETEs)
    let crossed_snap = AccountSnapshot {
        positions: vec![PositionSnapshot {
            symbol: "SPXU".into(),
            asset_type: AssetType::Equity,
            quantity: fd("5"),
            avg_cost: fd("22"),
            mark_price: fd("25"),
            market_value: fd("125"),
            unrealized_pnl: fd("15"),
            option_type: None,
            strike: None,
            expiration: None,
        }],
        ..Default::default()
    };
    let _ = ExitOrderManager::reconcile_unprotected_positions(
        &broker,
        &store,
        &RiskPolicy::default(),
        &crossed_snap,
        &[make_open("exit_ag_ent-sp_auto", "0")],
        Some(&ms),
        false,
    )
    .await;
    assert_eq!(st.lock().unwrap().count("DELETE", "/v1/orders/tp-1"), 0);

    // 2. Gateway-owned exit_tp_* prefix -> skipped even though tp-1 is in plan.exit_order_ids
    let good_snap = AccountSnapshot {
        positions: vec![PositionSnapshot {
            mark_price: fd("22.50"),
            ..crossed_snap.positions[0].clone()
        }],
        ..Default::default()
    };
    let _ = ExitOrderManager::reconcile_unprotected_positions(
        &broker,
        &store,
        &RiskPolicy::default(),
        &good_snap,
        &[make_open("exit_tp_ent-sp_r1", "0")],
        Some(&ms),
        false,
    )
    .await;
    assert_eq!(st.lock().unwrap().count("DELETE", "/v1/orders/tp-1"), 0);

    // 3. Partially filled TP order -> skipped (0 DELETEs)
    let _ = ExitOrderManager::reconcile_unprotected_positions(
        &broker,
        &store,
        &RiskPolicy::default(),
        &good_snap,
        &[make_open("exit_ag_ent-sp_auto", "1")],
        Some(&ms),
        false,
    )
    .await;
    assert_eq!(st.lock().unwrap().count("DELETE", "/v1/orders/tp-1"), 0);

    // 4. Post-cancel snapshot failure surfaces in unprotected_holdings
    {
        let mut g = st.lock().unwrap();
        g.push(
            "GET",
            "/v1/orders",
            LoopbackReply::json(
                200,
                &json!({ "orders": [{ "id": "tp-1", "client_order_id": "exit_ag_ent-sp_auto", "symbol": "SPXU", "side": "sell", "order_type": "limit", "order_class": "simple", "qty": "5", "filled_qty": "0", "status": "new" }] }),
            ),
        );
        g.push("GET", "/v1/orders", LoopbackReply::json(200, &json!({ "orders": [] })));
        g.push("DELETE", "/v1/orders/tp-1", LoopbackReply::json(200, &json!({})));
        g.push(
            "GET",
            "/v1/orders/tp-1",
            LoopbackReply::json(
                200,
                &json!({ "id": "tp-1", "symbol": "SPXU", "side": "sell", "order_type": "limit", "qty": "5", "filled_qty": "0", "status": "canceled" }),
            ),
        );
        g.push(
            "GET",
            "/v1/account",
            LoopbackReply::json(503, &json!({ "error": "down" })),
        );
    }
    let out_abort = ExitOrderManager::reconcile_unprotected_positions(
        &broker,
        &store,
        &RiskPolicy::default(),
        &good_snap,
        &[make_open("exit_ag_ent-sp_auto", "0")],
        Some(&ms),
        false,
    )
    .await;
    assert_eq!(out_abort.unprotected_holdings.len(), 1);
    srv.abort();
}

#[test]
fn state_store_quarantine_strict_cycle_lock_merge_eviction_and_opaque_id_preservation() {
    let dir = tempfile::tempdir().unwrap();
    let store = RuntimeStateStore::new(dir.path().join("state.json"));

    // 1. Missing file -> Ok((default, None))
    let (empty, q) = store.load_or_quarantine_strict().unwrap();
    assert!(q.is_none());
    assert!(empty.pending_orders.is_empty());

    // 2. Corrupt file -> quarantined under lock
    std::fs::write(store.path(), "{broken").unwrap();
    let (_, q2) = store.load_or_quarantine_strict().unwrap();
    assert!(q2.as_ref().is_some_and(|p| p.exists()));

    // 3. Unreadable file (chmod 000) -> Err propagated by load_or_quarantine_strict (non-root)
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::write(store.path(), "{}").unwrap();
        std::fs::set_permissions(store.path(), std::fs::Permissions::from_mode(0o000)).unwrap();
        let res = store.load_or_quarantine_strict();
        std::fs::set_permissions(store.path(), std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(res.is_err(), "load_or_quarantine_strict must propagate EACCES");
    }

    // 4. try_acquire_cycle_lock exclusivity
    let lock1 = store.try_acquire_cycle_lock().unwrap();
    assert!(lock1.is_some());
    assert!(store.try_acquire_cycle_lock().unwrap().is_none());
    drop(lock1);
    assert!(store.try_acquire_cycle_lock().unwrap().is_some());

    // 5. record_pending_exit_plan removes old client_order_id key; find_exit_plan_key empty guards
    let mut rt = AgentRuntimeState::default();
    let base_plan = PendingExitPlan {
        entry_order_id: String::new(),
        client_order_id: "cid-1".into(),
        symbol: "AAPL".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        qty: fd("5"),
        entry_price: Some(fd("100")),
        take_profit_price: Some(fd("110")),
        stop_loss_price: None,
        stop_loss_limit_price: None,
        bracket_attached_natively: false,
        exit_order_ids: Vec::new(),
        status: PendingExitPlanStatus::AwaitingEntryFill,
        created_at_utc: "2026-12-01T12:00:00Z".into(),
        updated_at_utc: "2026-12-01T12:00:00Z".into(),
    };
    rt.record_pending_exit_plan(base_plan.clone());
    assert_eq!(rt.find_exit_plan_key("", "other-cid"), None);
    let mut promoted = base_plan;
    promoted.entry_order_id = "oid-1".into();
    rt.record_pending_exit_plan(promoted);
    assert!(!rt.pending_exit_plans.contains_key("cid-1"));
    assert!(rt.pending_exit_plans.contains_key("oid-1"));
    assert_eq!(rt.find_exit_plan_key("oid-1", "").as_deref(), Some("oid-1"));

    // 6. merge_external_pending_orders: RFC 3339 offset comparison, no exit_order_ids resurrection,
    //    fill ledger unions, and funding_ledger/streak preservation when cur is empty.
    let mut cur = AgentRuntimeState::default();
    cur.pending_exit_plans.insert(
        "p1".into(),
        PendingExitPlan {
            entry_order_id: "p1".into(),
            client_order_id: "c1".into(),
            symbol: "NVDA".into(),
            asset_type: AssetType::Equity,
            side: OrderSide::Buy,
            qty: fd("5"),
            entry_price: Some(fd("100")),
            take_profit_price: None,
            stop_loss_price: None,
            stop_loss_limit_price: None,
            bracket_attached_natively: false,
            exit_order_ids: vec!["old-tp".into()],
            status: PendingExitPlanStatus::ExitOrderPlaced,
            created_at_utc: "2026-12-01T12:00:00Z".into(),
            updated_at_utc: "2026-12-01T12:00:00Z".into(),
        },
    );
    let mut disk = AgentRuntimeState::default();
    disk.synced_fill_ids.push("f-disk-sync".into());
    disk.unverifiable_fill_ids.push("f-disk-unv".into());
    disk.locally_recorded_fill_ids.push("f-disk-loc".into());
    disk.consecutive_losses = 3;
    disk.funding_ledger = FundingPerformanceLedger {
        initial_funding_nanos: Some(1_000_000_000_000),
        ..Default::default()
    };
    disk.pending_exit_plans.insert(
        "p1".into(),
        PendingExitPlan {
            entry_order_id: "p1".into(),
            client_order_id: "c1".into(),
            symbol: "NVDA".into(),
            asset_type: AssetType::Equity,
            side: OrderSide::Buy,
            qty: fd("10"),
            entry_price: Some(fd("102")),
            take_profit_price: None,
            stop_loss_price: None,
            stop_loss_limit_price: None,
            bracket_attached_natively: true,
            exit_order_ids: vec!["new-oco".into()],
            status: PendingExitPlanStatus::ExitOrderPlaced,
            created_at_utc: "2026-12-01T12:00:00Z".into(),
            // 08:00-05:00 == 13:00Z > 12:00Z (even though lexicographically "08" < "12"!)
            updated_at_utc: "2026-12-01T08:00:00-05:00".into(),
        },
    );
    cur.merge_external_pending_orders(&disk, &BTreeSet::new());
    let p1 = &cur.pending_exit_plans["p1"];
    assert_eq!(p1.exit_order_ids, vec!["new-oco".to_string()]);
    assert_eq!(p1.qty, fd("10"));
    assert_eq!(p1.entry_price, Some(fd("102")));
    assert!(p1.bracket_attached_natively);
    assert!(cur.synced_fill_ids.contains(&"f-disk-sync".to_string()));
    assert!(cur.unverifiable_fill_ids.contains(&"f-disk-unv".to_string()));
    assert!(cur.locally_recorded_fill_ids.contains(&"f-disk-loc".to_string()));
    assert_eq!(cur.consecutive_losses, 3);
    assert_eq!(cur.funding_ledger.initial_funding_nanos, Some(1_000_000_000_000));

    // 7. record_pending_order evicts completed before active GTC
    let mut evict_st = AgentRuntimeState::default();
    evict_st.record_pending_order("active-oldest", sample_pending_order(false, 100));
    evict_st.record_pending_order("completed-newer", sample_pending_order(true, 1));
    for i in 0..(MAX_PENDING_ORDER_RECORDS - 1) {
        evict_st.record_pending_order(&format!("active-{i}"), sample_pending_order(false, 0));
    }
    assert!(evict_st.pending_orders.contains_key("active-oldest"));
    assert!(!evict_st.pending_orders.contains_key("completed-newer"));

    // 8. sanitize_for_persistence preserves opaque entry_order_id, fill_id, intent_reveal_nonce
    let mut san = AgentRuntimeState::default();
    let opaque_nonce = "sk-proj-OpaqueNonceToken1234567890";
    let opaque_eid = "sk-proj-OpaqueEntryId1234567890";
    let opaque_fid = "sk-proj-OpaqueFillId1234567890";
    let mut rec = sample_pending_order(false, 0);
    rec.intent_reveal_nonce = opaque_nonce.into();
    rec.rationale = "Leak sk-proj-RationaleSecret1234567890".into();
    san.record_pending_order("r1", rec);
    san.record_pending_exit_plan(PendingExitPlan {
        entry_order_id: opaque_eid.into(),
        ..cur.pending_exit_plans["p1"].clone()
    });
    san.wash_sale_losses.push(WashSaleLossRecord {
        symbol: "AAPL".into(),
        underlying: "AAPL".into(),
        fill_id: opaque_fid.into(),
        realized_pnl: fd("-10"),
        loss_executed_at_utc: Utc::now().to_rfc3339(),
        is_call_option: false,
        is_put_option: false,
    });
    san.sanitize_for_persistence();
    assert_eq!(san.pending_orders["r1"].intent_reveal_nonce, opaque_nonce);
    assert!(!san.pending_orders["r1"].rationale.contains("RationaleSecret1234567890"));
    assert_eq!(san.pending_exit_plans[opaque_eid].entry_order_id, opaque_eid);
    assert_eq!(san.wash_sale_losses[0].fill_id, opaque_fid);
}

#[tokio::test]
async fn ui_config_and_http_controls_harden_overrides_callback_kill_switch_and_run_now() {
    // 1. resolve_ui_overrides_path scopes by execution_env
    let paper_cfg = AgentConfig {
        agent_id: "bot-scope".into(),
        execution_env: ExecutionEnv::Paper,
        ..Default::default()
    };
    let live_cfg = AgentConfig {
        agent_id: "bot-scope".into(),
        execution_env: ExecutionEnv::Live,
        ..Default::default()
    };
    assert_ne!(
        resolve_ui_overrides_path(&paper_cfg),
        resolve_ui_overrides_path(&live_cfg)
    );

    let dir = tempfile::tempdir().unwrap();
    let ov_store = UiOverridesStore::new(dir.path().join("ui_overrides.json"));
    // 2. Corrupt JSON quarantines and fails closed paused=true
    std::fs::write(ov_store.path(), "{not-json").unwrap();
    let (ov_q, q_path) = ov_store.load_or_quarantine();
    assert!(ov_q.paused);
    assert!(q_path.as_ref().is_some_and(|p| p.exists()));

    // 3. Concurrent UiOverridesStore::update preserves both writes
    ov_store.save(&UiConfigOverrides::default()).unwrap();
    let s1 = ov_store.clone();
    let s2 = ov_store.clone();
    let t1 = std::thread::spawn(move || {
        s1.update(|o| {
            o.paused = true;
            Ok(())
        })
        .unwrap();
    });
    let t2 = std::thread::spawn(move || {
        s2.update(|o| {
            o.interval_seconds = Some(900);
            Ok(())
        })
        .unwrap();
    });
    t1.join().unwrap();
    t2.join().unwrap();
    let merged_ov = ov_store.load().unwrap();
    assert!(merged_ov.paused);
    assert_eq!(merged_ov.interval_seconds, Some(900));

    // 4. Spawn UI server backed by a loopback gateway whose kill-switch returns 500
    let gw_st = Arc::new(Mutex::new(LoopbackHttpState::default()));
    gw_st.lock().unwrap().push(
        "POST",
        "/v1/kill-switch",
        LoopbackReply::json(500, &json!({ "error": "gw down" })),
    );
    let (gw_base, gw_srv) = spawn_loopback_http(Arc::clone(&gw_st)).await;
    let secret_store = SecretStore::new(dir.path().join("secrets.json"));
    secret_store
        .save_secret(SecretKeyName::TradeGatewayToken, "ui-gw-secret-0123456789")
        .unwrap();
    let cfg = AgentConfig {
        agent_id: "ag-ui-audit".into(),
        broker: Some(BrokerKind::TradeGateway),
        trade_gateway_url: Some(gw_base),
        execution_env: ExecutionEnv::Paper,
        kill_switch_file: Some(dir.path().join("ks").to_string_lossy().into()),
        ..Default::default()
    };
    let ctl = Arc::new(
        UiControlState::with_stores(
            cfg,
            "127.0.0.1:0".into(),
            false,
            true,
            false, // --no-scheduler
            secret_store,
            ov_store.clone(),
            UiHistoryStore::new(dir.path().join("history.json")),
            ApprovalQueue::new(dir.path().join("approvals.json")),
        )
        .with_dry_run(true),
    );
    let (tx, rx) = watch::channel(false);
    let srv = spawn_ui_server("127.0.0.1:0", Arc::clone(&ctl), rx)
        .await
        .unwrap();
    let base = format!("http://{}", srv.local_addr);
    let http = reqwest::Client::new();

    // 5. Partial risk_overrides merges instead of wiping prior field
    let r_a = http
        .post(format!("{base}/api/config"))
        .header("X-Quant-Agent-UI", "1")
        .json(&json!({ "risk_overrides": { "max_single_position_pct": 0.12 } }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_a.status(), 200);
    let r_b = http
        .post(format!("{base}/api/config"))
        .header("X-Quant-Agent-UI", "1")
        .json(&json!({ "risk_overrides": { "max_orders_per_cycle": 4 } }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_b.status(), 200);
    let saved_risk = ov_store.load().unwrap().risk_overrides.unwrap();
    assert_eq!(saved_risk.max_single_position_pct, Some(0.12));
    assert_eq!(saved_risk.max_orders_per_cycle, Some(4));

    // 6. Unauthenticated fill callback -> 401 BEFORE broker construction (even when trade_gateway_url is missing, which would otherwise fail with 503!)
    let broken_cfg = AgentConfig {
        agent_id: "ag-ui-broken".into(),
        broker: Some(BrokerKind::TradeGateway),
        trade_gateway_url: None,
        execution_env: ExecutionEnv::Paper,
        ..Default::default()
    };
    let broken_ctl = Arc::new(UiControlState::with_stores(
        broken_cfg,
        "127.0.0.1:0".into(),
        false,
        true,
        false,
        SecretStore::new(dir.path().join("secrets.json")),
        UiOverridesStore::new(dir.path().join("broken_ov.json")),
        UiHistoryStore::new(dir.path().join("broken_hist.json")),
        ApprovalQueue::new(dir.path().join("broken_appr.json")),
    ));
    let (b_tx, b_rx) = watch::channel(false);
    let b_srv = spawn_ui_server("127.0.0.1:0", broken_ctl, b_rx)
        .await
        .unwrap();
    let r_cb = http
        .post(format!("http://{}/v1/callbacks/order-filled", b_srv.local_addr))
        .body(b"{}".to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(r_cb.status(), 401);
    let _ = b_tx.send(true);
    b_srv.join_handle.abort();

    // 7. Kill switch gateway sync failure -> 502 Bad Gateway
    let r_ks = http
        .post(format!("{base}/api/control/kill-switch"))
        .header("X-Quant-Agent-UI", "1")
        .json(&json!({ "active": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_ks.status(), 502);
    let ks_body: Value = r_ks.json().await.unwrap();
    assert_eq!(ks_body["ok"], false);
    assert_eq!(ks_body["gateway_synced"], false);

    // 8. Gateway approval rejects malformed JSON (400) and >256 KiB payload (413)
    let r_bad_appr = http
        .post(format!("{base}/api/gateway/approvals/appr-1/approve"))
        .header("X-Quant-Agent-UI", "1")
        .header("content-type", "application/json")
        .body("{bad")
        .send()
        .await
        .unwrap();
    assert_eq!(r_bad_appr.status(), 400);
    let r_big_appr = http
        .post(format!("{base}/api/gateway/approvals/appr-1/approve"))
        .header("X-Quant-Agent-UI", "1")
        .header("content-type", "application/json")
        .body(vec![b'a'; 300 * 1024])
        .send()
        .await
        .unwrap();
    assert_eq!(r_big_appr.status(), 413);

    // 9. run-now while paused -> 409 Conflict; run-now while in-flight -> 409 Conflict
    let r_paused = http
        .post(format!("{base}/api/control/run-now"))
        .header("X-Quant-Agent-UI", "1")
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_paused.status(), 409);

    let _held = ctl.run_now_lock.clone().lock_owned().await;
    let r_busy = http
        .post(format!("{base}/api/control/run-now"))
        .header("X-Quant-Agent-UI", "1")
        .json(&json!({ "force": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_busy.status(), 409);
    drop(_held);

    // 10. Verify connection-limit cap allows a normal TCP request after idle connections drop
    let mut conns = Vec::new();
    for _ in 0..8 {
        conns.push(TcpStream::connect(srv.local_addr).await.unwrap());
    }
    let r_health = http.get(format!("{base}/api/health")).send().await.unwrap();
    assert_eq!(r_health.status(), 200);
    drop(conns);

    let _ = tx.send(true);
    srv.join_handle.abort();
    gw_srv.abort();
}

#[tokio::test]
async fn full_end_to_end_cycle_callback_exit_arming_reload_quarantine_and_kill_switch() {
    struct E2eScriptedAdapter {
        orders: Vec<OrderIntent>,
        reviewed: Vec<AutoTradeReviewedInvestmentProto>,
    }

    #[async_trait]
    impl DecisionAdapter for E2eScriptedAdapter {
        fn name(&self) -> &'static str {
            "e2e_broker_state_flow"
        }

        async fn decide(&self, ctx: &CycleContext) -> Result<AdapterDecision, AdapterError> {
            let mut cited = BTreeMap::new();
            for (sym, pack) in &ctx.ground_truth {
                if let Some(spot) = pack.spot_fixed() {
                    cited.insert(format!("{sym}.spot_price"), spot.to_f64());
                }
            }
            Ok(AdapterDecision {
                order_adjustments: Vec::new(),
                orders: self.orders.clone(),
                run_analysis: AutoTradeRunAnalysisProto {
                    schema_version: 1,
                    run_id: ctx.run_id.clone(),
                    reviewed_investments: self.reviewed.clone(),
                    ..Default::default()
                },
                ground_truth_snapshot_id: ctx.primary_ground_truth_snapshot_id(),
                cited_metrics: cited,
                tool_calls_count: 0,
                tool_names: Vec::new(),
                web_searches_count: 0,
                task_id: None,
                trajectory: Vec::new(),
            })
        }
    }

    fn pb_dec(units: i64, nanos: i32) -> Option<pb::DecimalValue> {
        Some(pb::DecimalValue { units, nanos })
    }

    #[derive(Default)]
    struct StatefulGateway {
        positions: Vec<pb::Position>,
        open_orders: Vec<pb::Order>,
        order_by_id: BTreeMap<String, pb::Order>,
        fills: Vec<pb::Fill>,
        submitted_protos: Vec<pb::SubmitOrderRequest>,
        replaced_protos: Vec<(String, pb::ReplaceOrderRequest)>,
        kill_switch_payloads: Vec<Value>,
        next_ord_seq: u64,
    }

    let gw_state = Arc::new(Mutex::new(StatefulGateway::default()));
    let gw_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_addr = gw_listener.local_addr().unwrap();
    let gw_base = format!("http://{gw_addr}");
    let gw_state_srv = Arc::clone(&gw_state);
    let gw_handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = gw_listener.accept().await else {
                break;
            };
            let st = Arc::clone(&gw_state_srv);
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let st = Arc::clone(&st);
                    async move {
                        let method = req.method().as_str().to_string();
                        let path = req.uri().path().to_string();
                        let raw = req
                            .into_body()
                            .collect()
                            .await
                            .map(|b| b.to_bytes().to_vec())
                            .unwrap_or_default();
                        let now = Utc::now().to_rfc3339();
                        let (status, ct, body): (u16, &str, Vec<u8>) = match (method.as_str(), path.as_str()) {
                            ("GET", "/v1/health") => (
                                200,
                                "application/x-protobuf",
                                pb::HealthStatus {
                                    ok: true,
                                    plugin_id: "alpaca_gw".into(),
                                    environment: pb::ExecutionEnvironment::Paper as i32,
                                    message: "ok".into(),
                                    latency_ms: Some(1),
                                }
                                .encode_to_vec(),
                            ),
                            ("GET", "/v1/plugins") => (
                                200,
                                "application/json",
                                serde_json::to_vec(&json!({
                                    "default_plugin": "alpaca_gw",
                                    "plugins": [{
                                        "id": "alpaca_gw",
                                        "capabilities": {
                                            "supports_equities": true,
                                            "supports_options": true,
                                            "supports_short": true,
                                            "supports_fractional": true,
                                            "supports_extended_hours": true,
                                            "supports_bracket_orders": false,
                                            "supports_oco_orders": true,
                                            "supports_replace": true,
                                            "max_client_order_id_len": 64
                                        }
                                    }]
                                }))
                                .unwrap(),
                            ),
                            ("GET", "/v1/account") => (
                                200,
                                "application/x-protobuf",
                                pb::Account {
                                    plugin_id: "alpaca_gw".into(),
                                    environment: pb::ExecutionEnvironment::Paper as i32,
                                    account_id: "GW-E2E-1".into(),
                                    account_label: "Paper E2E".into(),
                                    status: "ACTIVE".into(),
                                    currency: "USD".into(),
                                    cash: pb_dec(100_000, 0),
                                    buying_power: pb_dec(100_000, 0),
                                    equity: pb_dec(100_000, 0),
                                    non_marginable_buying_power: pb_dec(100_000, 0),
                                    last_equity: pb_dec(100_000, 0),
                                    options_trading_level: 2,
                                    shorting_enabled: true,
                                    ..Default::default()
                                }
                                .encode_to_vec(),
                            ),
                            ("GET", "/v1/positions") => {
                                let positions = st.lock().unwrap().positions.clone();
                                (
                                    200,
                                    "application/x-protobuf",
                                    pb::ListPositionsResponse { positions }.encode_to_vec(),
                                )
                            }
                            ("GET", "/v1/orders") => {
                                let orders = st.lock().unwrap().open_orders.clone();
                                (
                                    200,
                                    "application/x-protobuf",
                                    pb::ListOrdersResponse { orders }.encode_to_vec(),
                                )
                            }
                            ("GET", p) if p.starts_with("/v1/orders/") => {
                                let id = p.trim_start_matches("/v1/orders/");
                                let found = st.lock().unwrap().order_by_id.get(id).cloned();
                                match found {
                                    Some(ord) => (200, "application/x-protobuf", ord.encode_to_vec()),
                                    None => (404, "application/json", b"{\"error\":\"not_found\"}".to_vec()),
                                }
                            }
                            ("GET", "/v1/fills") => {
                                let fills = st.lock().unwrap().fills.clone();
                                (
                                    200,
                                    "application/x-protobuf",
                                    pb::ListFillsResponse { fills }.encode_to_vec(),
                                )
                            }
                            ("GET", "/v1/clock") => (
                                200,
                                "application/x-protobuf",
                                pb::MarketClockProto {
                                    timestamp_utc: now,
                                    is_open: true,
                                    session_phase: "regular".into(),
                                    can_trade_equities: true,
                                    can_trade_options: true,
                                    is_extended_hours: false,
                                    schedule_mode: "23_5".into(),
                                    ..Default::default()
                                }
                                .encode_to_vec(),
                            ),
                            ("GET", p) if p.starts_with("/v1/assets/") => {
                                let sym = p.trim_start_matches("/v1/assets/").to_string();
                                (
                                    200,
                                    "application/x-protobuf",
                                    pb::Asset {
                                        symbol: sym.clone(),
                                        broker_symbol: sym,
                                        asset_class: pb::AssetClass::UsEquity as i32,
                                        asset_class_other: String::new(),
                                        name: "Test Equity".into(),
                                        exchange: "NYSE".into(),
                                        status: "active".into(),
                                        tradable: true,
                                        marginable: true,
                                        shortable: true,
                                        easy_to_borrow: true,
                                        fractionable: true,
                                        overnight_tradable: true,
                                    }
                                    .encode_to_vec(),
                                )
                            }
                            ("GET", "/v1/quotes/latest") => (
                                200,
                                "application/x-protobuf",
                                pb::QuotesResponse {
                                    quotes: vec![pb::QuoteProto {
                                        symbol: "BRK.B".into(),
                                        bid_price: pb_dec(484, 900_000_000),
                                        ask_price: pb_dec(485, 100_000_000),
                                        last_price: pb_dec(485, 0),
                                        timestamp_utc: now,
                                    }],
                                }
                                .encode_to_vec(),
                            ),
                            ("POST", "/v1/orders") => {
                                let req_pb =
                                    pb::SubmitOrderRequest::decode(raw.as_slice()).unwrap();
                                let mut g = st.lock().unwrap();
                                g.next_ord_seq += 1;
                                let id = format!("gw-e2e-ord-{}", g.next_ord_seq);
                                let created = pb::Order {
                                    id: id.clone(),
                                    client_order_id: req_pb.client_order_id.clone(),
                                    plugin_id: "alpaca_gw".into(),
                                    symbol: req_pb.symbol.clone(),
                                    broker_symbol: req_pb.symbol.clone(),
                                    asset_class: req_pb.asset_class,
                                    side: req_pb.side,
                                    order_type: req_pb.order_type,
                                    order_class: req_pb.order_class,
                                    time_in_force: req_pb.time_in_force,
                                    qty: req_pb.qty,
                                    filled_qty: pb_dec(0, 0),
                                    limit_price: req_pb.limit_price.or_else(|| {
                                        req_pb.take_profit.as_ref().and_then(|tp| tp.limit_price)
                                    }),
                                    stop_price: req_pb.stop_price.or_else(|| {
                                        req_pb.stop_loss.as_ref().and_then(|sl| sl.stop_price)
                                    }),
                                    status: pb::OrderStatus::New as i32,
                                    raw_status: "new".into(),
                                    submitted_at_utc: now,
                                    ..Default::default()
                                };
                                g.submitted_protos.push(req_pb);
                                g.order_by_id.insert(id, created.clone());
                                // Track exit orders in open_orders immediately
                                if created.side == pb::OrderSide::Sell as i32 {
                                    g.open_orders.push(created.clone());
                                }
                                (200, "application/x-protobuf", created.encode_to_vec())
                            }
                            ("PATCH", p) if p.starts_with("/v1/orders/") => {
                                let old_id = p.trim_start_matches("/v1/orders/").to_string();
                                let req_pb =
                                    pb::ReplaceOrderRequest::decode(raw.as_slice()).unwrap();
                                let mut g = st.lock().unwrap();
                                g.next_ord_seq += 1;
                                let new_id = format!("gw-e2e-rep-{}", g.next_ord_seq);
                                g.replaced_protos.push((old_id.clone(), req_pb.clone()));
                                g.open_orders.retain(|o| o.id != old_id);
                                let replaced = pb::Order {
                                    id: new_id.clone(),
                                    client_order_id: if req_pb.client_order_id.is_empty() {
                                        format!("exit_ag_replaced_{new_id}")
                                    } else {
                                        req_pb.client_order_id
                                    },
                                    plugin_id: "alpaca_gw".into(),
                                    symbol: "BRK.B".into(),
                                    broker_symbol: "BRK.B".into(),
                                    asset_class: pb::AssetClass::UsEquity as i32,
                                    side: pb::OrderSide::Sell as i32,
                                    order_type: pb::OrderType::Limit as i32,
                                    order_class: pb::OrderClass::Oco as i32,
                                    time_in_force: pb::TimeInForce::Gtc as i32,
                                    qty: req_pb.qty.or_else(|| pb_dec(5, 0)),
                                    filled_qty: pb_dec(0, 0),
                                    limit_price: pb_dec(540, 0),
                                    stop_price: pb_dec(450, 0),
                                    status: pb::OrderStatus::New as i32,
                                    raw_status: "new".into(),
                                    submitted_at_utc: now,
                                    ..Default::default()
                                };
                                g.open_orders.push(replaced.clone());
                                g.order_by_id.insert(new_id, replaced.clone());
                                (200, "application/x-protobuf", replaced.encode_to_vec())
                            }
                            ("POST", "/v1/kill-switch") => {
                                let v: Value = serde_json::from_slice(&raw).unwrap_or_else(|_| json!({}));
                                st.lock().unwrap().kill_switch_payloads.push(v);
                                (
                                    200,
                                    "application/json",
                                    serde_json::to_vec(&json!({ "ok": true, "enabled": true }))
                                        .unwrap(),
                                )
                            }
                            _ => (404, "application/json", b"{\"error\":\"unhandled\"}".to_vec()),
                        };
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::from_u16(status).unwrap())
                                .header("content-type", ct)
                                .body(Full::new(Bytes::from(body)))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    // Real loopback QuantVibe Platform server capturing fills telemetry
    let qv_fills_received: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let qv_fills_srv = Arc::clone(&qv_fills_received);
    let qv_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let qv_addr = qv_listener.local_addr().unwrap();
    let qv_base = format!("http://{qv_addr}");
    let qv_handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = qv_listener.accept().await else {
                break;
            };
            let qv_fills = Arc::clone(&qv_fills_srv);
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let qv_fills = Arc::clone(&qv_fills);
                    async move {
                        let method = req.method().as_str().to_string();
                        let path = req.uri().path().to_string();
                        let raw = req
                            .into_body()
                            .collect()
                            .await
                            .map(|b| b.to_bytes().to_vec())
                            .unwrap_or_default();
                        let now = Utc::now().to_rfc3339();
                        let exp = (Utc::now() + ChronoDuration::hours(1)).to_rfc3339();
                        let resp_val = if method == "GET"
                            && path.starts_with("/api/v1/platform/ground-truth/")
                        {
                            json!({
                                "snapshot_id": "gt-e2e-brk-1",
                                "symbol": "BRK.B",
                                "as_of_utc": now,
                                "expires_at_utc": exp,
                                "spot_price": { "units": "485", "nanos": 0 },
                                "metrics": { "spot_price": 485.0 },
                                "source_citations": {}
                            })
                        } else if method == "GET" && path.contains("/desk/cards/") {
                            json!({
                                "symbol": "BRK.B",
                                "model": "VOS-1",
                                "margin_of_safety_pct": 25.0,
                                "valuation": { "margin_of_safety_pct": 25.0 }
                            })
                        } else if method == "POST" && path.ends_with("/telemetry/fills") {
                            let v: Value = serde_json::from_slice(&raw).unwrap();
                            let count = v["fills"].as_array().map_or(0, Vec::len);
                            qv_fills.lock().unwrap().push(v);
                            json!({ "accepted_count": count, "rejected_count": 0, "receipts": [] })
                        } else if method == "POST" && path.ends_with("/telemetry/intents/commit") {
                            json!({ "commit_id": "commit-e2e-001" })
                        } else {
                            json!({ "accepted": true })
                        };
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(
                                    serde_json::to_vec(&resp_val).unwrap(),
                                )))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let tmp = tempfile::tempdir().unwrap();
    let gw_secret = "e2e-gateway-hmac-secret-9876543210";
    let secret_store = SecretStore::new(tmp.path().join("secrets.json"));
    secret_store
        .save_secret(SecretKeyName::TradeGatewayToken, gw_secret)
        .unwrap();
    let mut cfg = AgentConfig {
        agent_id: "ag-full-e2e-audit".into(),
        api_base_url: qv_base,
        execution_env: ExecutionEnv::Paper,
        adapter: AdapterKind::Deterministic,
        broker: Some(BrokerKind::TradeGateway),
        trade_gateway_url: Some(gw_base.clone()),
        symbols: vec!["BRK-B".into()],
        push_telemetry: true,
        commit_intents: true,
        sync_all_account_fills: true,
        upload_policy: UploadPolicy::Allowlist,
        allowed_upload_hosts: vec!["127.0.0.1".into()],
        approval_queue_path: Some(tmp.path().join("approvals.json").to_string_lossy().into()),
        velocity_ledger_path: Some(tmp.path().join("ledger.json").to_string_lossy().into()),
        kill_switch_file: Some(tmp.path().join("kill_switch").to_string_lossy().into()),
        ..AgentConfig::default()
    };
    cfg.template_slug = "system-long-term-player".into();

    let client = QuantVibeClient::new_with_policy(
        &cfg.api_base_url,
        Some("qv_test_e2e_key".into()),
        cfg.upload_policy,
        &cfg.allowed_upload_hosts,
    )
    .unwrap();
    let broker_c1 = TradeGatewayBroker::new(
        gw_base.clone(),
        Some(gw_secret.into()),
        ExecutionEnv::Paper,
        true,
        false,
        false,
    )
    .unwrap();

    // Step 1: Cycle 1 (`run_once_cycle`) -> Stage A -> Stage B -> Cedar -> Protobuf submit -> persists state
    let coid = format!("{}e2ebrk1", agent_order_id_prefix(&cfg.agent_id));
    let brk_order = OrderIntent {
        client_order_id: coid.clone(),
        symbol: "BRK-B".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        quantity: fd("5"),
        limit_price: Some(fd("485")),
        stop_price: None,
        option_type: None,
        strike: None,
        expiration: None,
        extended_hours: false,
        time_in_force: Some("day".into()),
        position_intent: None,
        order_class: Some(OrderClass::Simple),
        take_profit_price: Some(fd("540")),
        stop_loss_price: Some(fd("450")),
        stop_loss_limit_price: Some(fd("449")),
        invalidation_reason: None,
        reduce_only: false,
        rationale: "Full E2E BRK-B wide-moat entry with TP/SL plan.".into(),
    };
    let adapter_c1 = E2eScriptedAdapter {
        orders: vec![brk_order],
        reviewed: vec![AutoTradeReviewedInvestmentProto {
            symbol: "BRK.B".into(),
            verdict: "BUY".into(),
            conviction: 90,
            ..Default::default()
        }],
    };
    let s1 = run_once_cycle(&cfg, &client, &broker_c1, &adapter_c1, CycleOptions::default())
        .await
        .unwrap();
    assert_eq!(s1.orders_approved, 1, "Cycle 1 summary: {s1:?}");
    assert_eq!(s1.orders_pending, 1, "Cycle 1 summary: {s1:?}");

    let state_store = RuntimeStateStore::from_config(&cfg);
    let st_after_c1 = state_store.load().unwrap();
    assert_eq!(st_after_c1.pending_exit_plans.len(), 1);
    let (entry_ord_id, entry_plan) = st_after_c1.pending_exit_plans.iter().next().unwrap();
    assert_eq!(entry_ord_id, "gw-e2e-ord-1");
    assert_eq!(entry_plan.status, PendingExitPlanStatus::AwaitingEntryFill);
    assert_eq!(entry_plan.take_profit_price, Some(fd("540")));
    assert_eq!(entry_plan.stop_loss_price, Some(fd("450")));

    // Step 2: Partial fill (3/5) arrives via HMAC-signed POST /v1/callbacks/order-filled on real UI server
    {
        let mut g = gw_state.lock().unwrap();
        g.positions.push(pb::Position {
            symbol: "BRK.B".into(),
            broker_symbol: "BRK.B".into(),
            asset_class: pb::AssetClass::UsEquity as i32,
            qty: pb_dec(3, 0),
            avg_entry_price: pb_dec(485, 0),
            current_price: pb_dec(486, 0),
            market_value: pb_dec(1458, 0),
            unrealized_pl: pb_dec(3, 0),
            cost_basis: pb_dec(1455, 0),
            ..Default::default()
        });
    }
    let ui_ctl = Arc::new(UiControlState::with_stores(
        cfg.clone(),
        "127.0.0.1:0".into(),
        false,
        true,
        true,
        secret_store,
        UiOverridesStore::new(tmp.path().join("ui_overrides.json")),
        UiHistoryStore::from_config(&cfg),
        ApprovalQueue::from_config(&cfg),
    ));
    let (ui_tx, ui_rx) = watch::channel(false);
    let ui_srv = spawn_ui_server("127.0.0.1:0", ui_ctl, ui_rx).await.unwrap();
    let ui_base = format!("http://{}", ui_srv.local_addr);
    let http = reqwest::Client::new();

    let cb_ev = OrderFillCallbackEvent {
        fill_id: "gw-fill-part-1".into(),
        order_id: "gw-e2e-ord-1".into(),
        client_order_id: coid.clone(),
        parent_order_id: None,
        plugin_id: "alpaca_gw".into(),
        symbol: "BRK.B".into(),
        asset_type: "equity".into(),
        side: "buy".into(),
        filled_qty: "3".into(),
        filled_avg_price: "485".into(),
        order_status: "partially_filled".into(),
        order_class: "simple".into(),
        has_active_child_legs: false,
        armed_exit_order_ids: Vec::new(),
        occurred_at_utc: Utc::now().to_rfc3339(),
    };
    let cb_bytes = serde_json::to_vec(&cb_ev).unwrap();
    let ts_now = Utc::now().timestamp();
    let cb_sig = sign_gateway_callback_payload(gw_secret, ts_now, &cb_bytes);
    let cb_resp = http
        .post(format!("{ui_base}/v1/callbacks/order-filled"))
        .header(HEADER_GATEWAY_TIMESTAMP, ts_now.to_string())
        .header(HEADER_GATEWAY_SIGNATURE, cb_sig)
        .body(cb_bytes)
        .send()
        .await
        .unwrap();
    assert_eq!(cb_resp.status(), 200);
    let cb_json: Value = cb_resp.json().await.unwrap();
    assert_eq!(cb_json["ok"], true);

    let st_after_part = state_store.load().unwrap();
    let part_plan = &st_after_part.pending_exit_plans["gw-e2e-ord-1"];
    assert_eq!(part_plan.status, PendingExitPlanStatus::PartiallyProtected);
    assert_eq!(part_plan.exit_order_ids, vec!["gw-e2e-ord-2".to_string()]);
    {
        let g = gw_state.lock().unwrap();
        assert_eq!(g.submitted_protos.len(), 2);
        assert!(g.submitted_protos[1].client_order_id.starts_with("exit_ag_"));
        assert_eq!(g.submitted_protos[1].order_class, pb::OrderClass::Oco as i32);
        assert_eq!(g.submitted_protos[1].qty, pb_dec(3, 0));
    }

    // Step 3: Remaining 2 shares fill (5/5) -> poll_pending_exit_plans upsizes/covers to 5 shares
    {
        let mut g = gw_state.lock().unwrap();
        g.positions[0].qty = pb_dec(5, 0);
        g.positions[0].market_value = pb_dec(2430, 0);
        g.positions[0].cost_basis = pb_dec(2425, 0);
        if let Some(ent) = g.order_by_id.get_mut("gw-e2e-ord-1") {
            ent.filled_qty = pb_dec(5, 0);
            ent.filled_avg_price = pb_dec(485, 0);
            ent.status = pb::OrderStatus::Filled as i32;
            ent.raw_status = "filled".into();
        }
        g.fills.push(pb::Fill {
            id: "gw-fill-full-1".into(),
            order_id: "gw-e2e-ord-1".into(),
            client_order_id: coid.clone(),
            plugin_id: "alpaca_gw".into(),
            symbol: "BRK.B".into(),
            broker_symbol: "BRK.B".into(),
            side: pb::OrderSide::Buy as i32,
            qty: pb_dec(5, 0),
            price: pb_dec(485, 0),
            executed_at_utc: Utc::now().to_rfc3339(),
        });
    }
    let poll_res = ExitOrderManager::poll_pending_exit_plans(
        &broker_c1,
        &state_store,
        &RiskPolicy::default(),
    )
    .await
    .unwrap();
    assert_eq!(poll_res.len(), 1);
    let st_after_full = state_store.load().unwrap();
    assert_eq!(
        st_after_full.pending_exit_plans["gw-e2e-ord-1"].status,
        PendingExitPlanStatus::ExitOrderPlaced
    );
    // Total exit coverage on gateway equals 5 shares (either via delta submit or replace)
    let total_exit_qty: i64 = gw_state
        .lock()
        .unwrap()
        .open_orders
        .iter()
        .filter(|o| o.side == pb::OrderSide::Sell as i32)
        .filter_map(|o| o.qty.map(|q| q.units))
        .sum();
    assert_eq!(total_exit_qty, 5);

    // Step 4: Restart with fresh TradeGatewayBroker -> Cycle 2 syncs delayed fill & hydrates AI rationale
    let broker_c2 = TradeGatewayBroker::new(
        gw_base.clone(),
        Some(gw_secret.into()),
        ExecutionEnv::Paper,
        true,
        false,
        false,
    )
    .unwrap();
    let stand_pat = E2eScriptedAdapter {
        orders: Vec::new(),
        reviewed: Vec::new(),
    };
    let s2 = run_once_cycle(&cfg, &client, &broker_c2, &stand_pat, CycleOptions::default())
        .await
        .unwrap();
    assert_eq!(s2.delayed_fills_synced, 1);
    {
        let batches = qv_fills_received.lock().unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0]["fills"][0]["rationale"],
            "Full E2E BRK-B wide-moat entry with TP/SL plan."
        );
    }

    // Step 5: Corrupt runtime_state.json -> Cycle 3 quarantines it and recovers cleanly from live broker truth
    std::fs::write(state_store.path(), "{corrupt_json").unwrap();
    let s3 = run_once_cycle(&cfg, &client, &broker_c2, &stand_pat, CycleOptions::default())
        .await
        .unwrap();
    assert_eq!(s3.orders_approved, 0);
    let quarantined_exists = std::fs::read_dir(state_store.path().parent().unwrap())
        .unwrap()
        .filter_map(Result::ok)
        .any(|e| e.file_name().to_string_lossy().contains(".corrupt."));
    assert!(quarantined_exists, "corrupt runtime state file must be quarantined");

    // Step 6: Engage kill switch via Web UI -> propagates allow_risk_reducing_closes: true to gateway & blocks Cycle 4 entry
    let ks_resp = http
        .post(format!("{ui_base}/api/control/kill-switch"))
        .header("X-Quant-Agent-UI", "1")
        .json(&json!({ "active": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(ks_resp.status(), 200);
    let ks_json: Value = ks_resp.json().await.unwrap();
    assert_eq!(ks_json["gateway_synced"], true);
    assert_eq!(
        gw_state.lock().unwrap().kill_switch_payloads[0]["allow_risk_reducing_closes"],
        json!(true)
    );

    let sub_before_ks = gw_state.lock().unwrap().submitted_protos.len();
    let s4 = run_once_cycle(&cfg, &client, &broker_c2, &adapter_c1, CycleOptions::default())
        .await
        .unwrap();
    assert_eq!(s4.orders_approved, 0, "kill switch must block new risk-increasing entries");
    assert_eq!(gw_state.lock().unwrap().submitted_protos.len(), sub_before_ks);

    let _ = ui_tx.send(true);
    ui_srv.join_handle.abort();
    gw_handle.abort();
    qv_handle.abort();
}
