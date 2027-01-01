//! Zero-mock loopback HTTP integration tests for:
//! 1. Extended-hours (`PreMarket` / `AfterHours`) & regular-session OCO/bracket/sibling-stop/standalone-Stop protection guards.
//! 2. Upfront `pending_replace` / `pending_cancel` parent/shared-parent/share-class chain deferral in `execute_order_adjustments`.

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
use quant_agent::config::{AgentConfig, ExecutionEnv};
use quant_agent::decimal::FixedDecimal;
use quant_agent::engine::{
    execute_order_adjustments, find_inflight_chain_blocker,
    is_extended_hours_protected_compound_exit,
};
use quant_agent::permission::MarketSession;
use quant_agent::risk::{AccountSnapshot, AssetType, OrderSide, OrderType, PositionSnapshot};
use quant_agent::state::{AgentRuntimeState, PendingExitPlan, PendingExitPlanStatus, RuntimeStateStore};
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

fn gw_order_json(id: &str, symbol: &str, tif: &str, limit: &str, status: &str) -> Value {
    json!({
        "id": id, "client_order_id": format!("cid-{id}"), "plugin_id": "alpaca_paper",
        "symbol": symbol, "broker_symbol": symbol, "asset_class": "us_equity",
        "side": "sell", "order_type": "limit", "order_class": "simple", "time_in_force": tif,
        "qty": "10", "filled_qty": "0", "limit_price": limit,
        "status": status, "raw_status": status, "submitted_at_utc": Utc::now().to_rfc3339()
    })
}

async fn run_single_adjustment(
    broker: &TradeGatewayBroker,
    snap: &AccountSnapshot,
    open_orders: &[OpenOrder],
    session: MarketSession,
    run_id: &str,
    adj: OrderAdjustment,
    rt: &mut AgentRuntimeState,
) -> usize {
    let dir = tempfile::tempdir().unwrap();
    let cfg = AgentConfig {
        velocity_ledger_path: Some(dir.path().join("velocity.json").display().to_string()),
        ..Default::default()
    };
    // Confirm replacements against the same durable plans that the cycle loaded.
    let store = RuntimeStateStore::from_config(&cfg);
    store.save(rt).unwrap();
    let adjusted = execute_order_adjustments(
        &cfg,
        broker,
        &default_caps(),
        true,
        snap,
        open_orders,
        None,
        &BTreeSet::new(),
        Some(&ext_session(session)),
        run_id,
        &[adj],
        rt,
    )
    .await;
    if run_id == "run-unrelated-ok" {
        assert_eq!(
            store.load().unwrap().pending_exit_plans["entry-AAPL"].exit_order_ids,
            ["ord-unrelated-tp-v2"]
        );
    }
    adjusted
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
            gw_order_json("ord-simple-tp", "AAPL", "gtc", "220", "canceled"),
        );
        g.push(
            "GET",
            "/v1/account",
            200,
            json!({ "plugin_id": "alpaca_paper", "environment": "paper", "account_id": "acct-1", "account_label": "paper", "status": "ACTIVE", "currency": "USD", "cash": "40000", "buying_power": "40000", "equity": "50000", "last_equity": "50000" }),
        );
        g.push(
            "GET",
            "/v1/positions",
            200,
            json!([{ "symbol": "AAPL", "broker_symbol": "AAPL", "asset_class": "us_equity", "qty": "10", "avg_entry_price": "200", "current_price": "205", "market_value": "2050", "unrealized_pl": "50" }]),
        );
        let mut replacement = gw_order_json("ord-simple-new", "AAPL", "day", "225", "new");
        replacement["client_order_id"] = quant_agent::exit_manager::deterministic_exit_client_order_id(
            "ai-adj", "run-ext-simple-ord-simple-tp", default_caps().max_client_order_id_len,
        ).into();
        g.push("POST", "/v1/orders", 200, replacement);
    }

    let (base_url, server) = spawn_loopback_server(Arc::clone(&st)).await;
    let broker = build_gateway_broker(base_url);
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
    assert_eq!(
        run_single_adjustment(
            &broker,
            &snap,
            &oco_open,
            MarketSession::PreMarket,
            "run-ext-oco",
            sample_adjustment("ord-oco-tp", "AAPL", "225"),
            &mut rt_oco
        )
        .await,
        0
    );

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
    assert_eq!(
        run_single_adjustment(
            &broker,
            &snap,
            &brk_open,
            MarketSession::AfterHours,
            "run-ext-brk",
            sample_adjustment("ord-brk-tp", "AAPL", "225"),
            &mut rt_brk
        )
        .await,
        0
    );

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
    assert_eq!(
        run_single_adjustment(
            &broker,
            &snap,
            &paired_open,
            MarketSession::PreMarket,
            "run-ext-pair",
            sample_adjustment("ord-pair-tp", "AAPL", "225"),
            &mut rt_pair
        )
        .await,
        0
    );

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
    assert_eq!(
        run_single_adjustment(
            &broker,
            &snap,
            &simple_open,
            MarketSession::AfterHours,
            "run-ext-simple",
            sample_adjustment("ord-simple-tp", "AAPL", "225"),
            &mut rt_simple
        )
        .await,
        1
    );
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
    assert_eq!(
        run_single_adjustment(
            &broker,
            &sample_snapshot("U", "10", "20"),
            &child_with_inflight_parent,
            MarketSession::Regular,
            "run-parent-chain",
            sample_adjustment("ord-u-child", "U", "25"),
            &mut rt_u
        )
        .await,
        0
    );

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
    assert_eq!(
        run_single_adjustment(
            &broker,
            &sample_snapshot("NVDA", "10", "135"),
            &oco_chain_open,
            MarketSession::Regular,
            "run-oco-chain",
            sample_adjustment("ord-oco-tp-new", "NVDA", "150"),
            &mut rt_nvda
        )
        .await,
        0
    );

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
    assert_eq!(
        run_single_adjustment(
            &broker,
            &sample_snapshot("AAPL", "10", "205"),
            &unrelated_open,
            MarketSession::Regular,
            "run-unrelated-ok",
            sample_adjustment("ord-unrelated-tp", "AAPL", "226"),
            &mut rt_aapl
        )
        .await,
        1
    );

    let g = st.lock().unwrap();
    assert_eq!(g.count("PATCH", "/v1/orders/ord-u-child"), 0);
    assert_eq!(g.count("PATCH", "/v1/orders/ord-oco-tp-new"), 0);
    assert_eq!(g.count("DELETE", "/v1/orders/"), 0);
    assert_eq!(g.count("PATCH", "/v1/orders/ord-unrelated-tp"), 1);
    server.abort();
}

#[tokio::test]
async fn protects_standalone_stop_plan_sibling_and_regular_oco_while_matching_canonical_chains() {
    let st = Arc::new(Mutex::new(LoopbackServerState::default()));
    {
        let mut g = st.lock().unwrap();
        // 1. Standalone Stop in PreMarket fails replace -> MUST NOT cancel or replace with day Limit
        g.push(
            "PATCH",
            "/v1/orders/ord-ext-stop",
            422,
            json!({ "error": "cannot_replace_ext" }),
        );
        // 2. Plan-only sibling exit ID in AfterHours fails replace -> MUST NOT cancel
        g.push(
            "PATCH",
            "/v1/orders/ord-plan-sib-tp",
            422,
            json!({ "error": "cannot_replace_ext" }),
        );
        // 3. Regular-session OCO TP leg with sl=None fails replace -> MUST NOT cancel (would strip sibling SL!)
        g.push(
            "PATCH",
            "/v1/orders/ord-reg-oco-tp",
            422,
            json!({ "error": "cannot_replace_reg" }),
        );
    }
    let (base_url, server) = spawn_loopback_server(Arc::clone(&st)).await;
    let broker = build_gateway_broker(base_url);

    // 1. Standalone Stop in PreMarket even when adjustment supplies new_limit_price
    let stop_open = vec![sample_open_exit(
        "ord-ext-stop",
        "AAPL",
        OrderType::Stop,
        Some("simple"),
        "accepted",
        None,
    )];
    let mut rt_stop = sample_runtime_with_plan("AAPL", vec!["ord-ext-stop"]);
    let stop_adj = OrderAdjustment {
        order_id: Some("ord-ext-stop".to_string()),
        symbol: "AAPL".to_string(),
        new_limit_price: Some(fd("210")),
        new_stop_price: Some(fd("195")),
        new_stop_limit_price: None,
        new_quantity: None,
        rationale: "adjust stop".to_string(),
    };
    assert_eq!(
        run_single_adjustment(
            &broker,
            &sample_snapshot("AAPL", "10", "205"),
            &stop_open,
            MarketSession::PreMarket,
            "run-ext-stop",
            stop_adj,
            &mut rt_stop
        )
        .await,
        0
    );

    // 2. Isolated pending_exit_plans sibling-leg detection (no Stop in open_orders) + BRK.B vs BRK-B canonical match
    let plan_sib_open = vec![sample_open_exit(
        "ord-plan-sib-tp",
        "BRK.B",
        OrderType::Limit,
        Some("simple"),
        "accepted",
        None,
    )];
    let mut rt_brk = sample_runtime_with_plan("BRK-B", vec!["ord-plan-sib-tp", "ord-plan-sib-sl"]);
    assert!(is_extended_hours_protected_compound_exit(
        &plan_sib_open[0],
        &[],
        &rt_brk
    ));
    assert_eq!(
        run_single_adjustment(
            &broker,
            &sample_snapshot("BRK.B", "10", "480"),
            &plan_sib_open,
            MarketSession::AfterHours,
            "run-plan-sib",
            sample_adjustment("ord-plan-sib-tp", "BRK-B", "495"),
            &mut rt_brk
        )
        .await,
        0
    );

    // 3. Regular-session OCO TP leg with sl=None preserves compound protection
    let reg_oco_open = vec![sample_open_exit(
        "ord-reg-oco-tp",
        "AAPL",
        OrderType::Limit,
        Some("oco"),
        "accepted",
        None,
    )];
    let mut rt_reg_oco = sample_runtime_with_plan("AAPL", vec!["ord-reg-oco-tp"]);
    assert_eq!(
        run_single_adjustment(
            &broker,
            &sample_snapshot("AAPL", "10", "205"),
            &reg_oco_open,
            MarketSession::Regular,
            "run-reg-oco",
            sample_adjustment("ord-reg-oco-tp", "AAPL", "225"),
            &mut rt_reg_oco
        )
        .await,
        0
    );

    // 4. Isolated unit checks: pending_cancel, shared parent_order_id, BRK.B/BRK-B, and empty IDs
    let pc_same_type = [
        sample_open_exit(
            "ord-pc-1",
            "BRK-B",
            OrderType::Limit,
            Some("simple"),
            "pending_cancel",
            None,
        ),
        sample_open_exit(
            "ord-pc-2",
            "BRK.B",
            OrderType::Limit,
            Some("simple"),
            "new",
            None,
        ),
    ];
    assert_eq!(
        find_inflight_chain_blocker(&pc_same_type[1], &pc_same_type)
            .map(|o| o.broker_order_ref.as_str()),
        Some("ord-pc-1")
    );

    let shared_parent = [
        sample_open_exit(
            "ord-sp-1",
            "NVDA",
            OrderType::Stop,
            Some("simple"),
            "pending_replace",
            Some("shared-entry-1"),
        ),
        sample_open_exit(
            "ord-sp-2",
            "NVDA",
            OrderType::Limit,
            Some("simple"),
            "new",
            Some("shared-entry-1"),
        ),
    ];
    assert_eq!(
        find_inflight_chain_blocker(&shared_parent[1], &shared_parent)
            .map(|o| o.broker_order_ref.as_str()),
        Some("ord-sp-1")
    );

    let empty_id_orders = [
        sample_open_exit(
            "",
            "AAPL",
            OrderType::Limit,
            Some("simple"),
            "pending_replace",
            Some("   "),
        ),
        sample_open_exit(
            "   ",
            "AAPL",
            OrderType::Stop,
            Some("simple"),
            "new",
            Some(""),
        ),
        sample_open_exit(
            "ord-ok",
            "AAPL",
            OrderType::Stop,
            Some("simple"),
            "pending_replace",
            Some(""),
        ),
    ];
    assert!(find_inflight_chain_blocker(&empty_id_orders[1], &empty_id_orders).is_none());
    assert!(find_inflight_chain_blocker(&empty_id_orders[0], &empty_id_orders[1..]).is_none());

    let g = st.lock().unwrap();
    assert_eq!(g.count("DELETE", "/v1/orders/"), 0);
    server.abort();
}
