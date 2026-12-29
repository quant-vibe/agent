//! Zero-mock integration tests for cycle-level exit protection, adjustment bounds,
//! closed-session LLM gating, and serialized short-position exit reconciliation.

use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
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
use quant_agent::cycle_guards::{
    should_preserve_agent_open_order, should_skip_closed_session_llm,
    should_skip_non_tradeable_session_llm, validate_order_adjustment_risk_bounds,
};
use quant_agent::decimal::FixedDecimal;
use quant_agent::engine::{execute_order_adjustments_with_policy, run_once_cycle, CycleOptions};
use quant_agent::exit_manager::{ExitFillOutcome, ExitOrderManager, OrderFillCallbackEvent};
use quant_agent::permission::MarketSession;
use quant_agent::quantvibe_client::QuantVibeClient;
use quant_agent::risk::{
    AccountSnapshot, AssetType, OrderClass, OrderIntent, OrderSide, OrderType, PositionSnapshot,
    RiskPolicy,
};
use quant_agent::state::{
    AgentRuntimeState, PendingExitPlan, PendingExitPlanStatus, RuntimeStateStore,
};
use quant_agent::wire::AutoTradeRunAnalysisProto;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

fn fd(s: &str) -> FixedDecimal {
    FixedDecimal::from_str_exact(s).unwrap()
}

#[derive(Debug, Clone)]
struct HttpResponseSpec {
    status: u16,
    body: Value,
    delay_ms: u64,
}

#[derive(Debug, Default)]
struct LoopbackGatewayState {
    recorded: Vec<(String, String, Option<Value>)>,
    routes: BTreeMap<(String, String), VecDeque<HttpResponseSpec>>,
}

impl LoopbackGatewayState {
    fn push(&mut self, method: &str, path: &str, status: u16, body: Value) {
        self.push_delayed(method, path, status, body, 0);
    }

    fn push_delayed(&mut self, method: &str, path: &str, status: u16, body: Value, delay_ms: u64) {
        self.routes
            .entry((method.to_string(), path.to_string()))
            .or_default()
            .push_back(HttpResponseSpec {
                status,
                body,
                delay_ms,
            });
    }

    fn count(&self, method: &str, path_prefix: &str) -> usize {
        self.recorded
            .iter()
            .filter(|(m, p, _)| m == method && p.starts_with(path_prefix))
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
                        let raw = req
                            .into_body()
                            .collect()
                            .await
                            .map(|b| b.to_bytes())
                            .unwrap_or_default();
                        let parsed = (!raw.is_empty())
                            .then(|| serde_json::from_slice::<Value>(&raw).ok())
                            .flatten();
                        let spec = {
                            let mut g = st.lock().unwrap();
                            g.recorded.push((method.clone(), path.clone(), parsed));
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
                                    delay_ms: 0,
                                })
                        };
                        if spec.delay_ms > 0 {
                            tokio::time::sleep(std::time::Duration::from_millis(spec.delay_ms))
                                .await;
                        }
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
        Some("test-loopback-token".into()),
        ExecutionEnv::Paper,
        true,
        false,
        false,
    )
    .unwrap()
}

fn sample_pos(symbol: &str, qty: &str, avg_cost: &str, mark: &str) -> PositionSnapshot {
    let q = fd(qty);
    let m = fd(mark);
    PositionSnapshot {
        symbol: symbol.into(),
        asset_type: AssetType::Equity,
        quantity: q,
        avg_cost: fd(avg_cost),
        mark_price: m,
        market_value: q.checked_mul(m).unwrap(),
        unrealized_pnl: FixedDecimal::ZERO,
        option_type: None,
        strike: None,
        expiration: None,
    }
}

fn active_account(
    cash: &str,
    bp: &str,
    equity: &str,
    positions: Vec<PositionSnapshot>,
) -> AccountSnapshot {
    AccountSnapshot {
        equity_nav: fd(equity),
        cash: fd(cash),
        buying_power: fd(bp),
        last_equity: fd(equity),
        as_of_utc: Utc::now().to_rfc3339(),
        positions,
        ..Default::default()
    }
}

fn bracket_buy(cid: &str, sym: &str, qty: &str, limit: &str, tp: &str, sl: &str) -> OrderIntent {
    OrderIntent {
        client_order_id: cid.into(),
        symbol: sym.into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        quantity: fd(qty),
        limit_price: Some(fd(limit)),
        stop_price: None,
        option_type: None,
        strike: None,
        expiration: None,
        position_intent: None,
        extended_hours: false,
        time_in_force: Some("gtc".into()),
        order_class: Some(OrderClass::Bracket),
        take_profit_price: Some(fd(tp)),
        stop_loss_price: Some(fd(sl)),
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "R1 test bracket".into(),
    }
}

#[tokio::test]
async fn adjustment_bounds_preserve_protective_exits_and_stop_widening() {
    let st = Arc::new(Mutex::new(LoopbackGatewayState::default()));
    let (base_url, server) = spawn_loopback_gateway(Arc::clone(&st)).await;
    let broker = build_gateway_broker(base_url);
    let caps = BrokerCapabilities {
        supports_replace: true,
        supports_oco_orders: true,
        ..Default::default()
    };
    let snap = active_account(
        "40000",
        "40000",
        "50000",
        vec![sample_pos("AAPL", "10", "100", "105")],
    );
    let mut rt = AgentRuntimeState::default();
    let now_s = Utc::now().to_rfc3339();
    rt.record_pending_exit_plan(PendingExitPlan {
        entry_order_id: "ent-1".into(),
        client_order_id: "cid-ent-1".into(),
        symbol: "AAPL".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        qty: fd("10"),
        entry_price: Some(fd("100")),
        take_profit_price: Some(fd("110")),
        stop_loss_price: Some(fd("95")),
        stop_loss_limit_price: None,
        bracket_attached_natively: false,
        exit_order_ids: vec!["sl-1".into(), "tp-1".into()],
        status: PendingExitPlanStatus::ExitOrderPlaced,
        created_at_utc: now_s.clone(),
        updated_at_utc: now_s,
    });
    let open = vec![
        OpenOrder {
            broker_order_ref: "sl-1".into(),
            client_order_id: "exit_sl_1".into(),
            symbol: "AAPL".into(),
            asset_type: AssetType::Equity,
            side: OrderSide::Sell,
            order_type: OrderType::StopLimit,
            quantity: fd("10"),
            filled_quantity: FixedDecimal::ZERO,
            remaining_quantity: fd("10"),
            notional: None,
            limit_price: Some(fd("94.50")),
            stop_price: Some(fd("95")),
            status: "new".into(),
            order_class: Some("oco".into()),
            time_in_force: Some("gtc".into()),
            submitted_at_utc: None,
            parent_order_id: Some("p1".into()),
        },
        OpenOrder {
            broker_order_ref: "tp-1".into(),
            client_order_id: "exit_tp_1".into(),
            symbol: "AAPL".into(),
            asset_type: AssetType::Equity,
            side: OrderSide::Sell,
            order_type: OrderType::Limit,
            quantity: fd("10"),
            filled_quantity: FixedDecimal::ZERO,
            remaining_quantity: fd("10"),
            notional: None,
            limit_price: Some(fd("110")),
            stop_price: None,
            status: "new".into(),
            order_class: Some("oco".into()),
            time_in_force: Some("gtc".into()),
            submitted_at_utc: None,
            parent_order_id: Some("p1".into()),
        },
    ];

    let bad_adjustments = vec![
        OrderAdjustment {
            order_id: Some("sl-1".into()),
            symbol: "AAPL".into(),
            new_limit_price: Some(fd("92.50")),
            new_stop_price: Some(fd("93")),
            new_stop_limit_price: Some(fd("92.50")),
            new_quantity: None,
            rationale: "widen".into(),
        },
        OrderAdjustment {
            order_id: Some("tp-1".into()),
            symbol: "AAPL".into(),
            new_limit_price: Some(fd("104")),
            new_stop_price: None,
            new_stop_limit_price: None,
            new_quantity: None,
            rationale: "degrade RR".into(),
        },
        OrderAdjustment {
            order_id: Some("tp-1".into()),
            symbol: "AAPL".into(),
            new_limit_price: Some(fd("94")),
            new_stop_price: None,
            new_stop_limit_price: None,
            new_quantity: None,
            rationale: "cross SL".into(),
        },
    ];
    let n = execute_order_adjustments_with_policy(
        &AgentConfig::default(),
        &broker,
        &caps,
        false,
        fd("1.50"),
        &snap,
        &open,
        None,
        &BTreeSet::new(),
        None,
        "r1-test",
        &bad_adjustments,
        &mut rt,
    )
    .await;
    assert_eq!(n, 0);
    assert_eq!(st.lock().unwrap().recorded.len(), 0);

    let pos = &snap.positions[0];
    rt.pending_exit_plans
        .get_mut("ent-1")
        .unwrap()
        .stop_loss_price = Some(fd("90"));
    rt.pending_exit_plans
        .get_mut("ent-1")
        .unwrap()
        .take_profit_price = Some(fd("105"));
    let mut sub_open = open.clone();
    sub_open[0].stop_price = Some(fd("90"));
    sub_open[1].limit_price = Some(fd("105"));
    let improve_adj = OrderAdjustment {
        order_id: Some("tp-1".into()),
        symbol: "AAPL".into(),
        new_limit_price: Some(fd("110")),
        new_stop_price: None,
        new_stop_limit_price: None,
        new_quantity: None,
        rationale: "improve RR".into(),
    };
    assert!(validate_order_adjustment_risk_bounds(
        "AAPL",
        pos,
        &improve_adj,
        Some(&sub_open[1]),
        &sub_open,
        &rt,
        fd("1.50")
    )
    .is_ok());

    let tracked_exits: HashSet<String> = ["sl-1".to_string(), "tp-1".to_string()].into();
    let tracked_entries: HashSet<String> = ["p1".to_string()].into();
    let addon_buy = bracket_buy("addon", "AAPL", "5", "102", "120", "96");
    assert!(should_preserve_agent_open_order(
        &open[0],
        &[&addon_buy],
        fd("10"),
        &tracked_exits,
        &tracked_entries,
        false
    ));
    assert!(should_preserve_agent_open_order(
        &open[1],
        &[&addon_buy],
        fd("10"),
        &tracked_exits,
        &tracked_entries,
        true
    ));
    server.abort();
}

#[tokio::test]
async fn reconcile_unprotected_positions_supports_shorts_and_serializes_with_on_entry_fill() {
    let dir = tempfile::tempdir().unwrap();
    let store = RuntimeStateStore::new(dir.path().join("state.json"));
    let now = Utc::now().to_rfc3339();
    store
        .update(|st| {
            st.record_pending_exit_plan(PendingExitPlan {
                entry_order_id: "ent-short-1".into(),
                client_order_id: "cid-short-1".into(),
                symbol: "TSLA".into(),
                asset_type: AssetType::Equity,
                side: OrderSide::Sell,
                qty: fd("10"),
                entry_price: Some(fd("200")),
                take_profit_price: Some(fd("180")),
                stop_loss_price: Some(fd("210")),
                stop_loss_limit_price: Some(fd("211")),
                bracket_attached_natively: false,
                exit_order_ids: Vec::new(),
                status: PendingExitPlanStatus::AwaitingEntryFill,
                created_at_utc: now.clone(),
                updated_at_utc: now.clone(),
            });
        })
        .unwrap();

    let st = Arc::new(Mutex::new(LoopbackGatewayState::default()));
    {
        let mut g = st.lock().unwrap();
        g.push(
            "GET",
            "/v1/account",
            200,
            json!({
                "plugin_id": "alpaca_paper", "environment": "paper", "account_id": "acct-short",
                "account_label": "paper", "status": "ACTIVE", "currency": "USD",
                "cash": "50000", "buying_power": "50000", "equity": "50000", "last_equity": "50000"
            }),
        );
        g.push(
            "GET",
            "/v1/positions",
            200,
            json!({
                "positions": [{
                    "symbol": "TSLA", "broker_symbol": "TSLA", "asset_class": "us_equity",
                    "qty": "-10", "avg_entry_price": "200", "current_price": "195",
                    "market_value": "-1950", "unrealized_pl": "50"
                }]
            }),
        );
        g.push(
            "GET",
            "/v1/clock",
            200,
            json!({
                "timestamp": "2026-06-05T15:00:00Z", "is_open": true, "session_phase": "regular",
                "next_open": "2026-06-08T13:30:00Z", "next_close": "2026-06-05T20:00:00Z"
            }),
        );
        g.push(
            "GET",
            "/v1/capabilities",
            200,
            json!({ "supports_oco_orders": true, "supports_extended_hours": true }),
        );
        g.push("GET", "/v1/orders", 200, json!({ "orders": [] }));
        g.push("GET", "/v1/orders", 200, json!({
            "orders": [{
                "id": "exit-buy-1", "client_order_id": "exit_ag_ent-short-1_auto", "plugin_id": "alpaca_paper",
                "symbol": "TSLA", "broker_symbol": "TSLA", "asset_class": "us_equity", "side": "buy",
                "order_type": "limit", "order_class": "oco", "time_in_force": "gtc",
                "qty": "10", "filled_qty": "0", "limit_price": "180", "status": "new",
                "raw_status": "new", "submitted_at_utc": now
            }]
        }));
        g.push_delayed(
            "POST",
            "/v1/orders",
            200,
            json!({
                "id": "exit-buy-1", "client_order_id": "exit_ag_ent-short-1_auto",
                "symbol": "TSLA", "broker_symbol": "TSLA", "asset_class": "us_equity",
                "side": "buy", "order_type": "limit", "order_class": "oco", "time_in_force": "gtc",
                "qty": "10", "filled_qty": "0", "limit_price": "180",
                "status": "new", "raw_status": "new"
            }),
            40,
        );
    }
    let (base_url, server) = spawn_loopback_gateway(Arc::clone(&st)).await;
    let broker = build_gateway_broker(base_url);
    let snap = active_account(
        "50000",
        "50000",
        "50000",
        vec![sample_pos("TSLA", "-10", "200", "195")],
    );
    let policy = RiskPolicy::default();
    let ms = MarketSessionContext {
        session_phase: "regular".into(),
        session: MarketSession::Regular,
        can_trade_equities: true,
        can_trade_options: true,
        is_extended_hours: false,
        schedule_mode: "23_5".into(),
        overnight_tradable_by_symbol: Default::default(),
    };
    let ev = OrderFillCallbackEvent {
        fill_id: "fill-short-1".into(),
        order_id: "ent-short-1".into(),
        client_order_id: "cid-short-1".into(),
        parent_order_id: None,
        plugin_id: "alpaca_paper".into(),
        symbol: "TSLA".into(),
        asset_type: "equity".into(),
        side: "sell_to_open".into(),
        filled_qty: "10".into(),
        filled_avg_price: "200".into(),
        order_status: "filled".into(),
        order_class: "simple".into(),
        has_active_child_legs: false,
        armed_exit_order_ids: vec![],
        occurred_at_utc: now,
    };

    let (fill_res, rec_out) = tokio::join!(
        ExitOrderManager::on_entry_fill(&broker, &store, &policy, &ev),
        ExitOrderManager::reconcile_unprotected_positions(
            &broker,
            &store,
            &policy,
            &snap,
            &[],
            Some(&ms),
            false
        ),
    );
    match fill_res {
        Ok(ExitFillOutcome::ExitOrderPlaced {
            exit_order_id,
            order_class,
            take_profit_price,
            stop_loss_price,
            ..
        }) => {
            assert_eq!(exit_order_id, "exit-buy-1");
            assert_eq!(order_class, "oco");
            assert_eq!(take_profit_price.as_deref(), Some("180"));
            assert_eq!(stop_loss_price.as_deref(), Some("210"));
        }
        other => panic!("expected ExitOrderPlaced, got {other:?}"),
    }
    assert!(
        rec_out.auto_armed_refs.is_empty() && rec_out.unprotected_holdings.is_empty(),
        "expected serialized skip, got auto_armed={:?} unprotected={:?}",
        rec_out.auto_armed_refs,
        rec_out.unprotected_holdings.len()
    );
    assert_eq!(st.lock().unwrap().count("POST", "/v1/orders"), 1);
    server.abort();
}

struct CountingAdapter {
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl DecisionAdapter for CountingAdapter {
    async fn decide(&self, _ctx: &CycleContext) -> Result<AdapterDecision, AdapterError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(AdapterDecision {
            orders: vec![],
            order_adjustments: vec![],
            run_analysis: AutoTradeRunAnalysisProto::default(),
            cited_metrics: BTreeMap::new(),
            ground_truth_snapshot_id: String::new(),
            tool_calls_count: 0,
            tool_names: vec![],
            web_searches_count: 0,
            task_id: None,
            trajectory: Vec::new(),
        })
    }

    fn name(&self) -> &'static str {
        "counting-adapter"
    }
}

#[tokio::test]
async fn closed_session_llm_gate_skips_adapter_decide_and_completes_cycle() {
    assert!(should_skip_closed_session_llm(MarketSession::Closed, false));
    assert!(should_skip_closed_session_llm(
        MarketSession::MaintenanceBreak,
        false
    ));
    assert!(!should_skip_closed_session_llm(MarketSession::Closed, true));
    assert!(!should_skip_closed_session_llm(
        MarketSession::Overnight,
        false
    ));
    assert!(!should_skip_closed_session_llm(
        MarketSession::Regular,
        false
    ));

    let st = Arc::new(Mutex::new(LoopbackGatewayState::default()));
    {
        let mut g = st.lock().unwrap();
        g.push(
            "GET",
            "/v1/account",
            200,
            json!({
                "plugin_id": "alpaca_paper", "environment": "paper", "account_id": "acct-closed",
                "account_label": "paper", "status": "ACTIVE", "currency": "USD",
                "cash": "50000", "buying_power": "50000", "equity": "50000", "last_equity": "50000"
            }),
        );
        g.push("GET", "/v1/positions", 200, json!({ "positions": [] }));
        g.push("GET", "/v1/orders", 200, json!({ "orders": [] }));
        g.push(
            "GET",
            "/v1/clock",
            200,
            json!({
                "timestamp": "2026-06-06T12:00:00Z", "is_open": false, "session_phase": "closed",
                "next_open": "2026-06-08T13:30:00Z", "next_close": "2026-06-05T20:00:00Z"
            }),
        );
        g.push(
            "GET",
            "/v1/capabilities",
            200,
            json!({ "supports_oco_orders": true }),
        );
        g.push("GET", "/v1/fills", 200, json!({ "fills": [] }));
        g.push("GET", "/v1/wash-sales", 200, json!({ "cooldowns": [] }));
    }
    let (base_url, server) = spawn_loopback_gateway(Arc::clone(&st)).await;
    let broker = build_gateway_broker(base_url);
    let client = QuantVibeClient::new("https://example.com", None).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = AgentConfig {
        agent_id: "ag-closed-gate".into(),
        template_slug: "system-short-term-alpha".into(),
        execution_env: ExecutionEnv::Paper,
        broker: Some(BrokerKind::TradeGateway),
        velocity_ledger_path: Some(dir.path().join("vel.json").to_string_lossy().into_owned()),
        approval_queue_path: Some(dir.path().join("appr.json").to_string_lossy().into_owned()),
        push_telemetry: false,
        commit_intents: false,
        symbols: vec!["SPY".into()],
        ..AgentConfig::default()
    };
    cfg.risk_overrides.allow_off_hours_paper_orders = Some(false);

    let calls = Arc::new(AtomicUsize::new(0));
    let adapter = CountingAdapter {
        calls: Arc::clone(&calls),
    };
    let summary = run_once_cycle(
        &cfg,
        &client,
        &broker,
        &adapter,
        CycleOptions {
            dry_run: true,
            no_telemetry: true,
            allow_live: false,
            now_override: Some(
                chrono::DateTime::parse_from_rfc3339("2026-06-06T12:00:00Z")
                    .unwrap()
                    .with_timezone(&Utc),
            ),
        },
    )
    .await
    .unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(summary.orders_proposed, 0);
    assert_eq!(summary.orders_approved, 0);
    server.abort();
}

#[test]
fn oco_parent_child_sibling_bounds_preserve_and_replace_omits_unchanged_qty() {
    let pos = PositionSnapshot {
        symbol: "BB".into(),
        asset_type: AssetType::Equity,
        quantity: fd("10"),
        avg_cost: fd("100"),
        mark_price: fd("102"),
        market_value: fd("1020"),
        unrealized_pnl: fd("20"),
        option_type: None,
        strike: None,
        expiration: None,
    };
    let parent_tp = OpenOrder {
        broker_order_ref: "bb-oco-P".into(),
        client_order_id: "exit_bb_tp".into(),
        symbol: "BB".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Sell,
        order_type: OrderType::Limit,
        quantity: fd("10"),
        filled_quantity: FixedDecimal::ZERO,
        remaining_quantity: fd("10"),
        notional: None,
        limit_price: Some(fd("130")),
        stop_price: None,
        status: "new".into(),
        order_class: Some("oco".into()),
        time_in_force: Some("gtc".into()),
        submitted_at_utc: None,
        parent_order_id: None,
    };
    let held_child_sl = OpenOrder {
        broker_order_ref: "bb-oco-C".into(),
        client_order_id: "alpaca-child-sl".into(),
        symbol: "BB".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Sell,
        order_type: OrderType::Stop,
        quantity: fd("10"),
        filled_quantity: FixedDecimal::ZERO,
        remaining_quantity: fd("10"),
        notional: None,
        limit_price: None,
        stop_price: Some(fd("80")),
        status: "held".into(),
        order_class: None,
        time_in_force: Some("gtc".into()),
        submitted_at_utc: None,
        parent_order_id: Some("bb-oco-P".into()),
    };

    let rt = AgentRuntimeState::default();
    let lower_tp_adj = OrderAdjustment {
        symbol: "BB".into(),
        order_id: Some("bb-oco-P".into()),
        new_quantity: Some(fd("10")),
        new_limit_price: Some(fd("110")),
        new_stop_price: None,
        new_stop_limit_price: None,
        rationale: "Lower TP below min R:R".into(),
    };
    for orders in [
        vec![parent_tp.clone(), held_child_sl.clone()],
        vec![held_child_sl.clone(), parent_tp.clone()],
    ] {
        // Without a PendingExitPlan, matching parent TP -> held child SL via oco_group_id must
        // find SL=80 (R:R=(110-100)/(100-80)=0.5 < 1.5, degraded from 1.5) and reject!
        assert!(validate_order_adjustment_risk_bounds(
            "BB",
            &pos,
            &lower_tp_adj,
            Some(&parent_tp),
            &orders,
            &rt,
            fd("1.5"),
        )
        .is_err());
    }

    let tracked_exits = std::collections::HashSet::from(["bb-oco-P".to_string()]);
    let opening_addon = OrderIntent {
        client_order_id: "addon".into(),
        symbol: "BB".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        quantity: fd("5"),
        limit_price: Some(fd("102")),
        stop_price: None,
        option_type: None,
        strike: None,
        expiration: None,
        position_intent: None,
        extended_hours: false,
        time_in_force: Some("day".into()),
        order_class: Some(OrderClass::Simple),
        take_profit_price: Some(fd("132")),
        stop_loss_price: Some(fd("82")),
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "Add on".into(),
    };
    assert!(should_preserve_agent_open_order(
        &held_child_sl,
        &[&opening_addon],
        fd("10"),
        &tracked_exits,
        &std::collections::HashSet::new(),
        true,
    ));
}

#[tokio::test]
async fn extended_hours_llm_gate_skips_adapter_when_allow_extended_hours_is_false() {
    // Pure predicate matrix across all sessions.
    assert!(!should_skip_non_tradeable_session_llm(
        MarketSession::Regular,
        false,
        false
    ));
    for ext in [
        MarketSession::PreMarket,
        MarketSession::AfterHours,
        MarketSession::Overnight,
    ] {
        assert!(
            should_skip_non_tradeable_session_llm(ext, false, false),
            "{ext:?} must skip LLM when allow_extended_hours=false"
        );
        assert!(
            !should_skip_non_tradeable_session_llm(ext, true, false),
            "{ext:?} must allow LLM when allow_extended_hours=true"
        );
        assert!(
            !should_skip_non_tradeable_session_llm(ext, false, true),
            "{ext:?} must allow LLM when allow_off_hours_paper_orders=true"
        );
    }
    for closed in [MarketSession::Closed, MarketSession::MaintenanceBreak] {
        assert!(should_skip_non_tradeable_session_llm(closed, true, false));
        assert!(should_skip_non_tradeable_session_llm(closed, false, false));
        assert!(!should_skip_non_tradeable_session_llm(closed, false, true));
    }

    // Full cycle during PreMarket (Mon 07:00 EST = 12:00 UTC) with allow_extended_hours=false
    // must NOT invoke adapter.decide (0 LLM calls).
    let st = Arc::new(Mutex::new(LoopbackGatewayState::default()));
    {
        let mut g = st.lock().unwrap();
        g.push(
            "GET",
            "/v1/account",
            200,
            json!({
                "plugin_id": "alpaca_paper", "environment": "paper", "account_id": "acct-pre",
                "account_label": "paper", "status": "ACTIVE", "currency": "USD",
                "cash": "50000", "buying_power": "50000", "equity": "50000", "last_equity": "50000"
            }),
        );
        g.push("GET", "/v1/positions", 200, json!({ "positions": [] }));
        g.push("GET", "/v1/orders", 200, json!({ "orders": [] }));
        g.push(
            "GET",
            "/v1/clock",
            200,
            json!({
                "timestamp": "2026-12-14T12:00:00Z", "is_open": false, "session_phase": "pre_market",
                "next_open": "2026-12-14T14:30:00Z", "next_close": "2026-12-14T21:00:00Z"
            }),
        );
        g.push(
            "GET",
            "/v1/capabilities",
            200,
            json!({ "supports_oco_orders": true }),
        );
        g.push("GET", "/v1/fills", 200, json!({ "fills": [] }));
        g.push("GET", "/v1/wash-sales", 200, json!({ "cooldowns": [] }));
    }
    let (base_url, server) = spawn_loopback_gateway(Arc::clone(&st)).await;
    let broker = build_gateway_broker(base_url);
    let client = QuantVibeClient::new("https://example.com", None).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = AgentConfig {
        agent_id: "ag-ext-gate".into(),
        template_slug: "system-short-term-alpha".into(),
        execution_env: ExecutionEnv::Paper,
        broker: Some(BrokerKind::TradeGateway),
        velocity_ledger_path: Some(dir.path().join("vel.json").to_string_lossy().into_owned()),
        approval_queue_path: Some(dir.path().join("appr.json").to_string_lossy().into_owned()),
        push_telemetry: false,
        commit_intents: false,
        symbols: vec!["SPY".into()],
        ..AgentConfig::default()
    };
    cfg.risk_overrides.allow_extended_hours = Some(false);
    cfg.risk_overrides.allow_off_hours_paper_orders = Some(false);

    let calls = Arc::new(AtomicUsize::new(0));
    let adapter = CountingAdapter {
        calls: Arc::clone(&calls),
    };
    let summary = run_once_cycle(
        &cfg,
        &client,
        &broker,
        &adapter,
        CycleOptions {
            dry_run: true,
            no_telemetry: true,
            allow_live: false,
            now_override: Some(
                chrono::TimeZone::with_ymd_and_hms(&Utc, 2026, 12, 14, 12, 0, 0).unwrap(),
            ),
        },
    )
    .await
    .unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(summary.orders_proposed, 0);
    assert_eq!(summary.orders_approved, 0);
    server.abort();
}
