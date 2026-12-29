//! Zero-mock loopback HTTP regression tests for resting exit-order adjustment
//! and cancel+replace fallback hardening in `quant_agent::engine::execute_order_adjustments`
//! and `quant_agent::broker::gateway::TradeGatewayBroker`.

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
use quant_agent::broker::{Broker, BrokerCapabilities, BrokerError, OpenOrder};
use quant_agent::config::{AgentConfig, ExecutionEnv};
use quant_agent::decimal::FixedDecimal;
use quant_agent::engine::{
    execute_order_adjustments, is_non_replaceable_order_status, is_order_chain_replace_conflict,
};
use quant_agent::permission::MarketSession;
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
struct LoopbackGatewayState {
    recorded: Vec<(String, String)>,
    routes: BTreeMap<(String, String), VecDeque<HttpResponseSpec>>,
}

impl LoopbackGatewayState {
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

async fn spawn_loopback_gateway(
    state: Arc<Mutex<LoopbackGatewayState>>,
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
                                    body: json!({ "error": "unconfigured_route" }),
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

fn sample_position(symbol: &str, qty: &str, mark: &str) -> PositionSnapshot {
    let q = fd(qty);
    let px = fd(mark);
    PositionSnapshot {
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
    }
}

fn sample_snapshot(positions: Vec<PositionSnapshot>) -> AccountSnapshot {
    AccountSnapshot {
        equity_nav: fd("50000"),
        cash: fd("40000"),
        buying_power: fd("40000"),
        last_equity: fd("50000"),
        as_of_utc: Utc::now().to_rfc3339(),
        positions,
        ..Default::default()
    }
}

fn sample_open_exit(oid: &str, symbol: &str, qty: &str, limit: &str, status: &str) -> OpenOrder {
    OpenOrder {
        broker_order_ref: oid.to_string(),
        client_order_id: format!("cid-{oid}"),
        symbol: symbol.to_string(),
        asset_type: AssetType::Equity,
        side: OrderSide::Sell,
        order_type: OrderType::Limit,
        quantity: fd(qty),
        filled_quantity: FixedDecimal::ZERO,
        remaining_quantity: fd(qty),
        notional: None,
        limit_price: Some(fd(limit)),
        stop_price: None,
        status: status.to_string(),
        order_class: Some("simple".to_string()),
        time_in_force: Some("gtc".to_string()),
        submitted_at_utc: Some(Utc::now().to_rfc3339()),
        parent_order_id: None,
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
        rationale: format!("adjust {symbol} exit"),
    }
}

fn sample_runtime_with_plan(symbol: &str, exit_ids: Vec<&str>, tp: &str) -> AgentRuntimeState {
    let mut rt = AgentRuntimeState::default();
    let now = Utc::now().to_rfc3339();
    rt.record_pending_exit_plan(PendingExitPlan {
        entry_order_id: format!("entry-{symbol}"),
        client_order_id: format!("cid-entry-{symbol}"),
        symbol: symbol.to_string(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        qty: fd("10"),
        entry_price: Some(fd("10")),
        take_profit_price: Some(fd(tp)),
        stop_loss_price: Some(fd("9")),
        stop_loss_limit_price: None,
        bracket_attached_natively: false,
        exit_order_ids: exit_ids.into_iter().map(str::to_string).collect(),
        status: PendingExitPlanStatus::ExitOrderPlaced,
        created_at_utc: now.clone(),
        updated_at_utc: now,
    });
    rt
}

fn session_ctx(session: MarketSession, overnight_symbol: Option<&str>) -> MarketSessionContext {
    let mut map = BTreeMap::new();
    if let Some(sym) = overnight_symbol {
        map.insert(sym.to_string(), true);
    }
    MarketSessionContext {
        session_phase: session.as_phase_str().to_string(),
        session,
        can_trade_equities: true,
        can_trade_options: session == MarketSession::Regular,
        is_extended_hours: session.is_extended_hours(),
        schedule_mode: "23_5".to_string(),
        overnight_tradable_by_symbol: map,
    }
}

fn active_account_json() -> Value {
    json!({
        "plugin_id": "alpaca_paper", "environment": "paper", "account_id": "acct-loopback-1",
        "account_label": "paper", "status": "ACTIVE", "currency": "USD",
        "cash": "40000", "buying_power": "40000", "equity": "50000", "last_equity": "50000",
        "shorting_enabled": true
    })
}

fn position_json(symbol: &str, qty: &str, mark: &str) -> Value {
    json!([{
        "symbol": symbol, "broker_symbol": symbol, "asset_class": "us_equity",
        "qty": qty, "avg_entry_price": mark, "current_price": mark,
        "market_value": "150", "unrealized_pl": "0"
    }])
}

fn order_json(id: &str, symbol: &str, qty: &str, status: &str, raw_status: &str) -> Value {
    json!({
        "id": id, "client_order_id": format!("cid-{id}"), "plugin_id": "alpaca_paper",
        "symbol": symbol, "broker_symbol": symbol, "asset_class": "us_equity",
        "side": "sell", "order_type": "limit", "order_class": "simple", "time_in_force": "gtc",
        "qty": qty, "filled_qty": "0", "limit_price": "18.50",
        "status": status, "raw_status": raw_status, "submitted_at_utc": Utc::now().to_rfc3339()
    })
}

fn default_caps() -> BrokerCapabilities {
    BrokerCapabilities {
        supports_replace: true,
        supports_extended_hours: true,
        ..Default::default()
    }
}

#[tokio::test]
async fn skips_replace_for_pending_replace_pending_cancel_and_preserves_gateway_raw_status() {
    for bad in [
        "pending_replace",
        "PENDING_CANCEL",
        "pending_new",
        "held",
        "accepted_for_bidding",
        "replaced",
        "done_for_day",
    ] {
        assert!(is_non_replaceable_order_status(bad), "should reject {bad}");
    }
    for ok in ["new", "accepted", "submitted", "partially_filled"] {
        assert!(!is_non_replaceable_order_status(ok), "should allow {ok}");
    }

    let st = Arc::new(Mutex::new(LoopbackGatewayState::default()));
    st.lock().unwrap().push(
        "GET",
        "/v1/orders",
        200,
        json!({
            "orders": [
                order_json("ord-extr-pr", "EXTR", "10", "submitted", "pending_replace"),
                order_json("ord-u-pc", "U", "10", "submitted", "pending_cancel")
            ]
        }),
    );
    let (base_url, server) = spawn_loopback_gateway(Arc::clone(&st)).await;
    let broker = build_gateway_broker(base_url);

    let open_orders = broker.list_open_orders().await.unwrap();
    assert_eq!(open_orders.len(), 2);
    assert_eq!(open_orders[0].status, "pending_replace");
    assert_eq!(open_orders[1].status, "pending_cancel");

    let snap = sample_snapshot(vec![
        sample_position("EXTR", "10", "15"),
        sample_position("U", "10", "20"),
    ]);
    let mut rt = sample_runtime_with_plan("EXTR", vec!["ord-extr-pr"], "18");
    let adjustments = vec![
        sample_adjustment("ord-extr-pr", "EXTR", "19"),
        sample_adjustment("ord-u-pc", "U", "25"),
    ];

    let adjusted = execute_order_adjustments(
        &AgentConfig::default(),
        &broker,
        &default_caps(),
        true,
        &snap,
        &open_orders,
        None,
        &BTreeSet::new(),
        Some(&session_ctx(MarketSession::Regular, None)),
        "run-skip-inflight",
        &adjustments,
        &mut rt,
    )
    .await;

    assert_eq!(adjusted, 0);
    let g = st.lock().unwrap();
    assert_eq!(g.count("PATCH", "/v1/orders/"), 0);
    assert_eq!(g.count("DELETE", "/v1/orders/"), 0);
    assert_eq!(g.count("POST", "/v1/orders"), 0);
    assert_eq!(
        rt.pending_exit_plans["entry-EXTR"].exit_order_ids,
        vec!["ord-extr-pr"]
    );
    server.abort();
}

#[tokio::test]
async fn order_chain_not_fully_replaced_and_overnight_failure_preserve_resting_exit() {
    let chain_err = BrokerError::HttpStatus {
        status: 422,
        body: r#"order_rejected: order rejected (HTTP 422): {"code":42210000,"message":"order chain not fully replaced"}"#
            .to_string(),
    };
    assert!(is_order_chain_replace_conflict(&chain_err));
    let other_err = BrokerError::HttpStatus {
        status: 422,
        body: r#"{"code":42210000,"message":"unable to replace bracket leg"}"#.to_string(),
    };
    assert!(!is_order_chain_replace_conflict(&other_err));

    let st = Arc::new(Mutex::new(LoopbackGatewayState::default()));
    {
        let mut g = st.lock().unwrap();
        g.push(
            "PATCH",
            "/v1/orders/ord-extr-chain",
            422,
            json!({
                "code": "order_rejected",
                "message": r#"order rejected (HTTP 422): {"code":42210000,"message":"order chain not fully replaced"}"#
            }),
        );
        g.push(
            "PATCH",
            "/v1/orders/ord-u-overnight",
            422,
            json!({ "code": "order_rejected", "message": "replace unsupported on overnight order" }),
        );
    }
    let (base_url, server) = spawn_loopback_gateway(Arc::clone(&st)).await;
    let broker = build_gateway_broker(base_url);
    let cfg = AgentConfig::default();
    let caps = default_caps();

    // A: RTH 42210000 order chain conflict -> 0 DELETE, 0 POST, resting exit preserved
    let mut rt_a = sample_runtime_with_plan("EXTR", vec!["ord-extr-chain"], "18");
    let n_a = execute_order_adjustments(
        &cfg,
        &broker,
        &caps,
        true,
        &sample_snapshot(vec![sample_position("EXTR", "10", "15")]),
        &[sample_open_exit(
            "ord-extr-chain",
            "EXTR",
            "10",
            "18",
            "accepted",
        )],
        None,
        &BTreeSet::new(),
        Some(&session_ctx(MarketSession::Regular, None)),
        "run-chain-conflict",
        &[sample_adjustment("ord-extr-chain", "EXTR", "19")],
        &mut rt_a,
    )
    .await;
    assert_eq!(n_a, 0);
    assert_eq!(
        rt_a.pending_exit_plans["entry-EXTR"].exit_order_ids,
        vec!["ord-extr-chain"]
    );

    // B: Overnight generic replace failure -> 0 DELETE, 0 POST, resting exit preserved
    let mut rt_b = sample_runtime_with_plan("U", vec!["ord-u-overnight"], "24");
    let n_b = execute_order_adjustments(
        &cfg,
        &broker,
        &caps,
        true,
        &sample_snapshot(vec![sample_position("U", "10", "20")]),
        &[sample_open_exit(
            "ord-u-overnight",
            "U",
            "10",
            "24",
            "accepted",
        )],
        None,
        &BTreeSet::new(),
        Some(&session_ctx(MarketSession::Overnight, Some("U"))),
        "run-overnight-guard",
        &[sample_adjustment("ord-u-overnight", "U", "25")],
        &mut rt_b,
    )
    .await;
    assert_eq!(n_b, 0);
    assert_eq!(
        rt_b.pending_exit_plans["entry-U"].exit_order_ids,
        vec!["ord-u-overnight"]
    );

    let g = st.lock().unwrap();
    assert_eq!(g.count("PATCH", "/v1/orders/"), 2);
    assert_eq!(g.count("DELETE", "/v1/orders/"), 0);
    assert_eq!(g.count("POST", "/v1/orders"), 0);
    server.abort();
}

#[tokio::test]
async fn cancel_replace_fallback_handles_cancel_err_timeout_replaced_and_snapshot_err_safely() {
    let st = Arc::new(Mutex::new(LoopbackGatewayState::default()));
    {
        let mut g = st.lock().unwrap();
        // A: cancel_order fails -> preserve resting exit, zero POST
        g.push(
            "PATCH",
            "/v1/orders/ord-cancel-err",
            422,
            json!({ "error": "cannot_replace" }),
        );
        g.push(
            "DELETE",
            "/v1/orders/ord-cancel-err",
            422,
            json!({ "error": "cancel_rejected" }),
        );

        // B: cancel poll stays pending_cancel across all 10 attempts -> timeout abort, zero POST
        g.push(
            "PATCH",
            "/v1/orders/ord-timeout",
            422,
            json!({ "error": "cannot_replace" }),
        );
        g.push(
            "DELETE",
            "/v1/orders/ord-timeout",
            200,
            json!({ "canceled": true }),
        );
        g.push(
            "GET",
            "/v1/orders/ord-timeout",
            200,
            order_json("ord-timeout", "NVDA", "10", "submitted", "pending_cancel"),
        );

        // C: cancel poll returns status=canceled + raw_status=replaced -> abort, zero POST (no double-sell)
        g.push(
            "PATCH",
            "/v1/orders/ord-replaced",
            422,
            json!({ "error": "cannot_replace" }),
        );
        g.push(
            "DELETE",
            "/v1/orders/ord-replaced",
            200,
            json!({ "canceled": true }),
        );
        g.push(
            "GET",
            "/v1/orders/ord-replaced",
            200,
            order_json("ord-replaced", "NVDA", "10", "canceled", "replaced"),
        );

        // D: cancel settles cleanly, then get_account_snapshot fails -> abort, zero POST, prune dead oid
        g.push(
            "PATCH",
            "/v1/orders/ord-snap-err",
            422,
            json!({ "error": "cannot_replace" }),
        );
        g.push(
            "DELETE",
            "/v1/orders/ord-snap-err",
            200,
            json!({ "canceled": true }),
        );
        g.push(
            "GET",
            "/v1/orders/ord-snap-err",
            200,
            order_json("ord-snap-err", "NVDA", "10", "canceled", "canceled"),
        );
        g.push(
            "GET",
            "/v1/account",
            400,
            json!({ "error": "snapshot_unavailable" }),
        );
    }
    let (base_url, server) = spawn_loopback_gateway(Arc::clone(&st)).await;
    let broker = build_gateway_broker(base_url);
    let dir = tempfile::tempdir().unwrap();
    let cfg = AgentConfig {
        velocity_ledger_path: Some(dir.path().join("velocity.json").display().to_string()),
        ..Default::default()
    };
    let caps = default_caps();
    let snap = sample_snapshot(vec![sample_position("NVDA", "10", "130")]);

    for (oid, expect_pruned) in [
        ("ord-cancel-err", false),
        ("ord-timeout", false),
        ("ord-replaced", false),
        ("ord-snap-err", true),
    ] {
        let mut rt = sample_runtime_with_plan("NVDA", vec![oid], "145");
        let n = execute_order_adjustments(
            &cfg,
            &broker,
            &caps,
            false,
            &snap,
            &[sample_open_exit(oid, "NVDA", "10", "145", "accepted")],
            None,
            &BTreeSet::new(),
            Some(&session_ctx(MarketSession::Regular, None)),
            &format!("run-{oid}"),
            &[sample_adjustment(oid, "NVDA", "150")],
            &mut rt,
        )
        .await;
        assert_eq!(n, 0, "expected 0 adjustments for {oid}");
        let plan = &rt.pending_exit_plans["entry-NVDA"];
        assert!(!plan.status.is_terminal());
        assert_eq!(plan.take_profit_price, Some(fd("145")));
        if expect_pruned {
            assert!(plan.exit_order_ids.is_empty(), "{oid} should be pruned");
        } else {
            assert_eq!(plan.exit_order_ids, vec![oid], "{oid} must remain tracked");
        }
    }

    // Another writer reserved a close after this adjustment read the position.
    // The existing exit must survive a failed PATCH with no further cancellation.
    let store = quant_agent::state::RuntimeStateStore::from_config(&cfg);
    assert!(store.load().unwrap().pending_orders.is_empty());
    store.update(|disk| {
        disk.record_pending_order("manual", serde_json::from_value(json!({
            "client_order_id":"manual","symbol":"NVDA","side":OrderSide::Sell,
            "created_at_utc":Utc::now().to_rfc3339()
        })).unwrap());
    }).unwrap();
    let oid = "ord-cancel-err";
    let mut stale = sample_runtime_with_plan("NVDA", vec![oid], "145");
    let path = "/v1/orders/ord-cancel-err";
    let before = st.lock().unwrap().count("DELETE", path);
    assert_eq!(before, 1);
    let count = execute_order_adjustments(
        &cfg, &broker, &caps, false, &snap,
        &[sample_open_exit(oid, "NVDA", "10", "145", "accepted")],
        None, &BTreeSet::new(), Some(&session_ctx(MarketSession::Regular, None)),
        "competing-close", &[sample_adjustment(oid, "NVDA", "150")], &mut stale,
    ).await;
    assert_eq!(count, 0);
    assert_eq!(stale.pending_exit_plans["entry-NVDA"].exit_order_ids, [oid]);
    assert_eq!(store.load().unwrap().pending_orders.len(), 1);
    let g = st.lock().unwrap();
    assert_eq!(g.count("DELETE", path), before);
    assert_eq!(g.count("GET", "/v1/orders/ord-timeout"), 10);
    assert_eq!(g.count("GET", "/v1/orders/ord-replaced"), 1);
    assert_eq!(g.count("POST", "/v1/orders"), 0);
    server.abort();
}

#[tokio::test]
async fn cancel_replace_fallback_submit_err_flat_position_and_clean_success() {
    let st = Arc::new(Mutex::new(LoopbackGatewayState::default()));
    {
        let mut g = st.lock().unwrap();
        // A: cancel succeeds, live qty present, submit_order fails 422 -> prunes dead oid, keeps plan
        g.push(
            "PATCH",
            "/v1/orders/ord-sub-err",
            422,
            json!({ "error": "cannot_replace" }),
        );
        g.push(
            "DELETE",
            "/v1/orders/ord-sub-err",
            200,
            json!({ "canceled": true }),
        );
        g.push(
            "GET",
            "/v1/orders/ord-sub-err",
            200,
            order_json("ord-sub-err", "AAPL", "10", "canceled", "canceled"),
        );
        g.push("GET", "/v1/account", 200, active_account_json());
        g.push(
            "GET",
            "/v1/positions",
            200,
            position_json("AAPL", "10", "200"),
        );
        g.push(
            "POST",
            "/v1/orders",
            422,
            json!({ "error": "policy_rejected" }),
        );

        // B: cancel succeeds, snapshot shows flat position -> skips POST cleanly
        g.push(
            "PATCH",
            "/v1/orders/ord-flat",
            422,
            json!({ "error": "cannot_replace" }),
        );
        g.push(
            "DELETE",
            "/v1/orders/ord-flat",
            200,
            json!({ "canceled": true }),
        );
        g.push(
            "GET",
            "/v1/orders/ord-flat",
            200,
            order_json("ord-flat", "AAPL", "10", "canceled", "canceled"),
        );
        g.push("GET", "/v1/account", 200, active_account_json());
        g.push("GET", "/v1/positions", 200, json!([]));

        // C: clean cancel+replace success -> submits 1 order, updates plan & preserves sibling leg id
        g.push(
            "PATCH",
            "/v1/orders/ord-ok-old",
            422,
            json!({ "error": "cannot_replace" }),
        );
        g.push(
            "DELETE",
            "/v1/orders/ord-ok-old",
            200,
            json!({ "canceled": true }),
        );
        g.push(
            "GET",
            "/v1/orders/ord-ok-old",
            200,
            order_json("ord-ok-old", "AAPL", "10", "canceled", "canceled"),
        );
        g.push("GET", "/v1/account", 200, active_account_json());
        g.push(
            "GET",
            "/v1/positions",
            200,
            position_json("AAPL", "10", "200"),
        );
        let mut replacement = order_json("ord-ok-new", "AAPL", "10", "new", "new");
        replacement["client_order_id"] = quant_agent::exit_manager::deterministic_exit_client_order_id(
            "ai-adj", "run-ok-ord-ok-old", default_caps().max_client_order_id_len,
        ).into();
        g.push("POST", "/v1/orders", 200, replacement);
    }
    let (base_url, server) = spawn_loopback_gateway(Arc::clone(&st)).await;
    let broker = build_gateway_broker(base_url);
    let dir = tempfile::tempdir().unwrap();
    let cfg = AgentConfig {
        velocity_ledger_path: Some(dir.path().join("velocity.json").display().to_string()),
        ..Default::default()
    };
    let caps = default_caps();
    let snap = sample_snapshot(vec![sample_position("AAPL", "10", "200")]);
    let rth = session_ctx(MarketSession::Regular, None);

    // A: submit_order fails after cancel
    let mut rt_a = sample_runtime_with_plan("AAPL", vec!["ord-sub-err"], "220");
    let n_a = execute_order_adjustments(
        &cfg,
        &broker,
        &caps,
        false,
        &snap,
        &[sample_open_exit(
            "ord-sub-err",
            "AAPL",
            "10",
            "220",
            "accepted",
        )],
        None,
        &BTreeSet::new(),
        Some(&rth),
        "run-sub-err",
        &[sample_adjustment("ord-sub-err", "AAPL", "225")],
        &mut rt_a,
    )
    .await;
    assert_eq!(n_a, 0);
    assert!(rt_a.pending_exit_plans["entry-AAPL"]
        .exit_order_ids
        .is_empty());
    assert!(!rt_a.pending_exit_plans["entry-AAPL"].status.is_terminal());

    // B: position already flat after cancel
    let mut rt_b = sample_runtime_with_plan("AAPL", vec!["ord-flat"], "220");
    let n_b = execute_order_adjustments(
        &cfg,
        &broker,
        &caps,
        false,
        &snap,
        &[sample_open_exit(
            "ord-flat", "AAPL", "10", "220", "accepted",
        )],
        None,
        &BTreeSet::new(),
        Some(&rth),
        "run-flat",
        &[sample_adjustment("ord-flat", "AAPL", "225")],
        &mut rt_b,
    )
    .await;
    assert_eq!(n_b, 0);
    assert!(rt_b.pending_exit_plans["entry-AAPL"]
        .exit_order_ids
        .is_empty());

    // C: clean cancel+replace success preserves sibling exit id
    let mut rt_c = sample_runtime_with_plan("AAPL", vec!["ord-ok-old", "ord-sl-sibling"], "220");
    let n_c = execute_order_adjustments(
        &cfg,
        &broker,
        &caps,
        false,
        &snap,
        &[sample_open_exit(
            "ord-ok-old",
            "AAPL",
            "10",
            "220",
            "accepted",
        )],
        None,
        &BTreeSet::new(),
        Some(&rth),
        "run-ok",
        &[sample_adjustment("ord-ok-old", "AAPL", "230")],
        &mut rt_c,
    )
    .await;
    assert_eq!(n_c, 1);
    let plan_c = &rt_c.pending_exit_plans["entry-AAPL"];
    assert_eq!(plan_c.exit_order_ids, vec!["ord-ok-new", "ord-sl-sibling"]);
    assert_eq!(plan_c.take_profit_price, Some(fd("230")));

    let g = st.lock().unwrap();
    assert_eq!(g.count("PATCH", "/v1/orders/"), 3);
    assert_eq!(g.count("DELETE", "/v1/orders/"), 3);
    assert_eq!(g.count("POST", "/v1/orders"), 2);
    server.abort();
}
