//! Zero-mock loopback HTTP `TradeGatewayBroker` regressions for extended-hours GTC OCO
//! preservation, TP-only -> GTC OCO auto-upgrade, and fail-closed safety.

use bytes::Bytes;
use chrono::Utc;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use prost::Message;
use quant_agent::adapters::{MarketSessionContext, OrderAdjustment};
use quant_agent::broker::gateway::{pb, TradeGatewayBroker};
use quant_agent::broker::{BrokerCapabilities, OpenOrder};
use quant_agent::config::{AgentConfig, ExecutionEnv};
use quant_agent::decimal::FixedDecimal;
use quant_agent::engine::execute_order_adjustments_with_policy;
use quant_agent::exit_manager::{ExitFillOutcome, ExitOrderManager, OrderFillCallbackEvent};
use quant_agent::permission::MarketSession;
use quant_agent::risk::{
    AccountSnapshot, AssetType, OrderSide, OrderType, PositionSnapshot, RiskPolicy,
};
use quant_agent::state::{
    AgentRuntimeState, PendingExitPlan, PendingExitPlanStatus, RuntimeStateStore,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

fn fd(s: &str) -> FixedDecimal {
    FixedDecimal::from_str_exact(s).unwrap()
}

#[derive(Debug, Default)]
struct GatewayHarness {
    calls: Vec<(String, String)>,
    submitted: Vec<pb::SubmitOrderRequest>,
    routes: BTreeMap<(String, String), VecDeque<(u16, Value)>>,
    enforce_unique_coid: bool,
    seen_coids: BTreeSet<String>,
}

impl GatewayHarness {
    fn push(&mut self, method: &str, path: &str, status: u16, body: Value) {
        self.routes
            .entry((method.into(), path.into()))
            .or_default()
            .push_back((status, body));
    }

    fn count(&self, method: &str, prefix: &str) -> usize {
        self.calls
            .iter()
            .filter(|(m, p)| m == method && p.starts_with(prefix))
            .count()
    }
}

async fn spawn_gateway(
    st: Arc<Mutex<GatewayHarness>>,
) -> (TradeGatewayBroker, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let st = Arc::clone(&st);
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let st = Arc::clone(&st);
                    async move {
                        let (m, p) = (
                            req.method().as_str().to_string(),
                            req.uri().path().to_string(),
                        );
                        let raw = req
                            .into_body()
                            .collect()
                            .await
                            .map(|b| b.to_bytes())
                            .unwrap_or_default();
                        let (status, body) = {
                            let mut g = st.lock().unwrap();
                            g.calls.push((m.clone(), p.clone()));
                            let pop_route = |g: &mut GatewayHarness, m: String, p: String| {
                                g.routes
                                    .get_mut(&(m, p))
                                    .and_then(|q| {
                                        if q.len() > 1 {
                                            q.pop_front()
                                        } else {
                                            q.front().cloned()
                                        }
                                    })
                                    .unwrap_or((404, json!({ "error": "unconfigured" })))
                            };
                            if m == "POST" && p == "/v1/orders" {
                                if let Ok(dec) = pb::SubmitOrderRequest::decode(raw.as_ref()) {
                                    let is_dup = g.enforce_unique_coid
                                        && !g.seen_coids.insert(dec.client_order_id.clone());
                                    let submitted_cid = dec.client_order_id.clone();
                                    g.submitted.push(dec);
                                    if is_dup {
                                        (422, json!({ "error": "client_order_id must be unique" }))
                                    } else {
                                        let (status, mut order) = pop_route(&mut g, m, p);
                                        if status == 200 && order.get("client_order_id").is_some() {
                                            order["client_order_id"] = submitted_cid.into();
                                        }
                                        (status, order)
                                    }
                                } else {
                                    pop_route(&mut g, m, p)
                                }
                            } else {
                                pop_route(&mut g, m, p)
                            }
                        };
                        let bytes = Bytes::from(serde_json::to_vec(&body).unwrap());
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::from_u16(status).unwrap())
                                .header("content-type", "application/json")
                                .body(Full::new(bytes))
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
    let broker = TradeGatewayBroker::new(
        format!("http://127.0.0.1:{}", addr.port()),
        Some("loopback-token".into()),
        ExecutionEnv::Paper,
        true,
        false,
        false,
    )
    .unwrap();
    (broker, handle)
}

fn equity_pos(sym: &str, qty: &str, avg_cost: &str, mark: &str) -> PositionSnapshot {
    let (q, m) = (fd(qty), fd(mark));
    PositionSnapshot {
        symbol: sym.into(),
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

fn snap_for(positions: Vec<PositionSnapshot>) -> AccountSnapshot {
    AccountSnapshot {
        equity_nav: fd("50000"),
        cash: fd("40000"),
        buying_power: fd("40000"),
        positions,
        as_of_utc: Utc::now().to_rfc3339(),
        ..AccountSnapshot::default()
    }
}

fn open_exit(id: &str, cid: &str, ot: OrderType, sp: Option<&str>) -> OpenOrder {
    OpenOrder {
        broker_order_ref: id.into(),
        client_order_id: cid.into(),
        symbol: "SPXU".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Sell,
        order_type: ot,
        quantity: fd("5"),
        filled_quantity: FixedDecimal::ZERO,
        remaining_quantity: fd("5"),
        notional: None,
        limit_price: Some(fd("24.50")),
        stop_price: sp.map(fd),
        status: "new".into(),
        order_class: Some("simple".into()),
        time_in_force: Some("day".into()),
        submitted_at_utc: None,
        parent_order_id: None,
    }
}

fn ord_json(id: &str, sym: &str, cls: &str, status: &str, filled: &str) -> Value {
    let tif = if cls == "oco" { "gtc" } else { "day" };
    let qty = if sym == "SQQQ" { "2" } else { "5" };
    json!({
        "id": id, "client_order_id": format!("cid-{id}"), "symbol": sym, "asset_class": "us_equity",
        "side": "sell", "order_type": "limit", "order_class": cls, "time_in_force": tif,
        "qty": qty, "filled_qty": filled, "limit_price": "24.50", "status": status
    })
}

type SpxuRunOut = (
    RuntimeStateStore,
    tempfile::TempDir,
    Arc<Mutex<GatewayHarness>>,
    quant_agent::exit_manager::ReconcileExitsOutcome,
);

async fn run_spxu_reconcile(
    entry_id: &str,
    exit_ids: Vec<String>,
    open: Vec<OpenOrder>,
    sess: MarketSession,
    setup: impl FnOnce(&mut GatewayHarness),
) -> SpxuRunOut {
    let dir = tempfile::tempdir().unwrap();
    let store = RuntimeStateStore::new(dir.path().join("state.json"));
    seed_plan(&store, entry_id, "SPXU", "5", exit_ids);
    let st = Arc::new(Mutex::new(GatewayHarness::default()));
    setup(&mut st.lock().unwrap());
    let (broker, srv) = spawn_gateway(Arc::clone(&st)).await;
    let policy = RiskPolicy {
        allow_extended_hours: true,
        ..RiskPolicy::default()
    };
    let out = ExitOrderManager::reconcile_unprotected_positions(
        &broker,
        &store,
        &policy,
        &snap_for(vec![equity_pos("SPXU", "5", "22.00", "22.10")]),
        &open,
        Some(&session_ctx(sess, None)),
        false,
    )
    .await;
    srv.abort();
    (store, dir, st, out)
}

fn session_ctx(session: MarketSession, spxu_overnight: Option<bool>) -> MarketSessionContext {
    let mut overnight_tradable_by_symbol = BTreeMap::new();
    if let Some(v) = spxu_overnight {
        overnight_tradable_by_symbol.insert("SPXU".into(), v);
    }
    MarketSessionContext {
        session_phase: session.as_phase_str().into(),
        session,
        can_trade_equities: session.can_trade_equities(),
        can_trade_options: session.can_trade_options(),
        is_extended_hours: session.is_extended_hours(),
        schedule_mode: "23_5".into(),
        overnight_tradable_by_symbol,
    }
}

fn seed_plan(
    store: &RuntimeStateStore,
    entry_id: &str,
    sym: &str,
    qty: &str,
    exit_ids: Vec<String>,
) {
    let now = Utc::now().to_rfc3339();
    store
        .update(|st| {
            st.record_pending_exit_plan(PendingExitPlan {
                entry_order_id: entry_id.into(),
                client_order_id: format!("cid-{entry_id}"),
                symbol: sym.into(),
                asset_type: AssetType::Equity,
                side: OrderSide::Buy,
                qty: fd(qty),
                entry_price: Some(fd("22.00")),
                take_profit_price: Some(fd("24.50")),
                stop_loss_price: Some(fd("20.50")),
                stop_loss_limit_price: Some(fd("20.50")),
                bracket_attached_natively: false,
                exit_order_ids: exit_ids,
                status: PendingExitPlanStatus::AwaitingEntryFill,
                created_at_utc: now.clone(),
                updated_at_utc: now,
            });
        })
        .unwrap();
}

fn seed_caps(g: &mut GatewayHarness) {
    g.push(
        "GET",
        "/v1/plugins",
        200,
        json!({
            "default_plugin": "alpaca",
            "plugins": [{
                "id": "alpaca",
                "capabilities": {
                    "supports_oco_orders": true,
                    "supports_extended_hours": true
                }
            }]
        }),
    );
}

fn seed_caps_and_account(g: &mut GatewayHarness, sym: &str, qty: &str) {
    seed_caps(g);
    g.push("GET", "/v1/account", 200, json!({ "plugin_id": "alpaca_paper", "environment": "paper", "account_id": "pa-1", "status": "ACTIVE", "currency": "USD", "cash": "40000", "buying_power": "40000", "equity": "50000", "last_equity": "50000" }));
    g.push("GET", "/v1/positions", 200, json!({ "positions": [{ "symbol": sym, "asset_class": "us_equity", "qty": qty, "avg_entry_price": "22.00", "current_price": "22.10" }] }));
}

fn assert_atomic_gtc_oco(ord: &pb::SubmitOrderRequest) {
    assert_eq!(
        (ord.order_class, ord.time_in_force, ord.extended_hours),
        (
            pb::OrderClass::Oco as i32,
            pb::TimeInForce::Gtc as i32,
            false
        )
    );
    assert!(ord.take_profit.is_some() && ord.stop_loss.is_some());
}

#[tokio::test]
async fn reconcile_extended_hours_preserves_atomic_gtc_oco_across_after_pre_overnight() {
    for (i, session) in [
        MarketSession::AfterHours,
        MarketSession::PreMarket,
        MarketSession::Overnight,
    ]
    .into_iter()
    .enumerate()
    {
        let dir = tempfile::tempdir().unwrap();
        let store = RuntimeStateStore::new(dir.path().join("state.json"));
        seed_plan(&store, &format!("ent-spxu-{i}"), "SPXU", "5", Vec::new());
        seed_plan(&store, &format!("ent-sqqq-{i}"), "SQQQ", "2", Vec::new());
        let st = Arc::new(Mutex::new(GatewayHarness::default()));
        {
            let mut g = st.lock().unwrap();
            seed_caps(&mut g);
            g.push(
                "GET",
                "/v1/account",
                200,
                json!({
                    "plugin_id": "alpaca_paper", "environment": "paper", "account_id": "pa-1",
                    "status": "ACTIVE", "currency": "USD", "cash": "40000", "buying_power": "40000",
                    "equity": "50000", "last_equity": "50000"
                }),
            );
            g.push(
                "GET",
                "/v1/positions",
                200,
                json!({
                    "positions": [
                        { "symbol": "SPXU", "asset_class": "us_equity", "qty": "5", "avg_entry_price": "22.00", "current_price": "22.10" },
                        { "symbol": "SQQQ", "asset_class": "us_equity", "qty": "2", "avg_entry_price": "17.50", "current_price": "17.60" }
                    ]
                }),
            );
            g.push("GET", "/v1/orders", 200, json!({ "orders": [] }));
            g.push(
                "POST",
                "/v1/orders",
                200,
                ord_json(&format!("oco-spxu-{i}"), "SPXU", "oco", "new", "0"),
            );
            g.push(
                "POST",
                "/v1/orders",
                200,
                ord_json(&format!("oco-sqqq-{i}"), "SQQQ", "oco", "new", "0"),
            );
        }
        let (broker, srv) = spawn_gateway(Arc::clone(&st)).await;
        let snap = snap_for(vec![
            equity_pos("SPXU", "5", "22.00", "22.10"),
            equity_pos("SQQQ", "2", "17.50", "17.60"),
        ]);
        let policy = RiskPolicy {
            allow_extended_hours: true,
            ..RiskPolicy::default()
        };
        let out = ExitOrderManager::reconcile_unprotected_positions(
            &broker,
            &store,
            &policy,
            &snap,
            &[],
            Some(&session_ctx(session, Some(false))),
            false,
        )
        .await;
        assert_eq!(out.auto_armed_refs.len(), 2, "session={session:?}");
        assert!(out.unprotected_holdings.is_empty());
        let g = st.lock().unwrap();
        assert_eq!(g.submitted.len(), 2);
        g.submitted.iter().for_each(assert_atomic_gtc_oco);
        srv.abort();
    }
}

#[tokio::test]
async fn on_entry_fill_and_ai_attach_preserve_gtc_oco_during_extended_hours_and_defer_when_disabled(
) {
    let dir = tempfile::tempdir().unwrap();
    let store = RuntimeStateStore::new(dir.path().join("state.json"));
    seed_plan(&store, "ent-fill-oco", "SPXU", "5", Vec::new());
    let st = Arc::new(Mutex::new(GatewayHarness::default()));
    {
        let mut g = st.lock().unwrap();
        seed_caps_and_account(&mut g, "SPXU", "5");
        g.push("GET", "/v1/clock", 200, json!({ "timestamp": "2026-12-15T21:44:51Z", "is_open": false, "is_extended_hours": true, "session_phase": "after_hours", "schedule_mode": "23_5" }));
        g.push("GET", "/v1/assets/SPXU", 200, json!({ "symbol": "SPXU", "asset_class": "us_equity", "tradable": true, "overnight_tradable": false }));
        g.push("GET", "/v1/orders", 200, json!({ "orders": [] }));
        g.push(
            "POST",
            "/v1/orders",
            200,
            ord_json("oco-fill-1", "SPXU", "oco", "new", "0"),
        );
        g.push(
            "POST",
            "/v1/orders",
            200,
            ord_json("oco-attach-1", "SQQQ", "oco", "new", "0"),
        );
    }
    let (broker, srv) = spawn_gateway(Arc::clone(&st)).await;
    let policy = RiskPolicy {
        allow_extended_hours: true,
        ..RiskPolicy::default()
    };
    let ev = OrderFillCallbackEvent {
        fill_id: "fill-ah-oco-1".into(),
        order_id: "ent-fill-oco".into(),
        client_order_id: "cid-ent-fill-oco".into(),
        parent_order_id: None,
        plugin_id: "alpaca_paper".into(),
        symbol: "SPXU".into(),
        asset_type: "equity".into(),
        side: "buy".into(),
        filled_qty: "5".into(),
        filled_avg_price: "22.00".into(),
        order_status: "filled".into(),
        order_class: "simple".into(),
        has_active_child_legs: false,
        armed_exit_order_ids: Vec::new(),
        occurred_at_utc: Utc::now().to_rfc3339(),
    };
    let fill_out = ExitOrderManager::on_entry_fill(&broker, &store, &policy, &ev)
        .await
        .unwrap();
    assert!(matches!(fill_out, ExitFillOutcome::ExitOrderPlaced { .. }));

    let cfg = AgentConfig {
        velocity_ledger_path: Some(dir.path().join("velocity.json").display().to_string()),
        ..Default::default()
    };
    let caps = BrokerCapabilities {
        supports_oco_orders: true,
        supports_extended_hours: true,
        ..Default::default()
    };
    let snap = snap_for(vec![equity_pos("SQQQ", "2", "17.50", "17.60")]);
    let adj = vec![OrderAdjustment {
        order_id: None,
        symbol: "SQQQ".into(),
        new_limit_price: Some(fd("19.00")),
        new_stop_price: Some(fd("16.00")),
        new_stop_limit_price: None,
        new_quantity: None,
        rationale: "attach oco".into(),
    }];
    let empty = BTreeSet::new();
    let ms = session_ctx(MarketSession::AfterHours, None);
    let mut rt = AgentRuntimeState::default();
    assert_eq!(
        execute_order_adjustments_with_policy(
            &cfg,
            &broker,
            &caps,
            false,
            fd("1.0"),
            &snap,
            &[],
            None,
            &empty,
            Some(&ms),
            "r1",
            &adj,
            &mut rt
        )
        .await,
        0
    );
    assert_eq!(
        execute_order_adjustments_with_policy(
            &cfg,
            &broker,
            &caps,
            true,
            fd("1.0"),
            &snap,
            &[],
            None,
            &empty,
            Some(&ms),
            "r2",
            &adj,
            &mut rt
        )
        .await,
        1
    );

    let g = st.lock().unwrap();
    assert_eq!(g.submitted.len(), 2);
    g.submitted.iter().for_each(assert_atomic_gtc_oco);
    srv.abort();
}

#[tokio::test]
async fn reconcile_upgrades_agent_owned_tp_only_simple_limit_to_atomic_gtc_oco() {
    let open = vec![open_exit(
        "tp-spxu-old",
        "exit_ent_spxu_reconcile-SPXU-5",
        OrderType::Limit,
        None,
    )];
    let (store, _dir, st, out) = run_spxu_reconcile(
        "ent-spxu-up",
        vec!["tp-spxu-old".into()],
        open,
        MarketSession::AfterHours,
        |g| {
            seed_caps_and_account(g, "SPXU", "5");
            g.push(
                "GET",
                "/v1/orders",
                200,
                json!({ "orders": [ord_json("tp-spxu-old", "SPXU", "simple", "new", "0")] }),
            );
            g.push("GET", "/v1/orders", 200, json!({ "orders": [] }));
            g.push("DELETE", "/v1/orders/tp-spxu-old", 200, json!({}));
            g.push(
                "GET",
                "/v1/orders/tp-spxu-old",
                200,
                ord_json("tp-spxu-old", "SPXU", "simple", "canceled", "0"),
            );
            g.push(
                "POST",
                "/v1/orders",
                200,
                ord_json("oco-spxu-new", "SPXU", "oco", "new", "0"),
            );
        },
    )
    .await;
    assert_eq!(out.auto_armed_refs, vec!["oco-spxu-new".to_string()]);
    assert!(out.unprotected_holdings.is_empty());

    let (persisted, _) = store.load_or_quarantine();
    let plan = persisted.pending_exit_plans.get("ent-spxu-up").unwrap();
    assert_eq!(persisted.pending_orders["oco-spxu-new"].close_avg_cost, Some(fd("22.00")));
    assert_eq!(plan.exit_order_ids, vec!["oco-spxu-new".to_string()]);
    assert_eq!(plan.status, PendingExitPlanStatus::ExitOrderPlaced);

    let g = st.lock().unwrap();
    assert_eq!(g.count("DELETE", "/v1/orders/tp-spxu-old"), 1);
    assert_eq!(g.submitted.len(), 1);
    assert_atomic_gtc_oco(&g.submitted[0]);
    assert_ne!(
        g.submitted[0].client_order_id,
        "exit_ent_spxu_reconcile-SPXU-5"
    );
    assert!(g.submitted[0].client_order_id.len() <= 64);
}

#[tokio::test]
async fn reconcile_tp_only_upgrade_fails_closed_for_manual_orders_fills_during_cancel_and_stops() {
    for (entry_id, ord, sess) in [
        (
            "ent-manual",
            open_exit("ord-manual-1", "manual-tp-1", OrderType::Limit, None),
            MarketSession::AfterHours,
        ),
        (
            "ent-sl",
            open_exit(
                "sl-existing",
                "exit_ent_sl",
                OrderType::StopLimit,
                Some("20.50"),
            ),
            MarketSession::Regular,
        ),
    ] {
        let (_store, _dir, st, out) =
            run_spxu_reconcile(entry_id, Vec::new(), vec![ord], sess, seed_caps).await;
        assert!(out.auto_armed_refs.is_empty());
        let g = st.lock().unwrap();
        assert_eq!(g.count("DELETE", "/v1/orders"), 0);
        assert!(g.submitted.is_empty());
    }

    let open = vec![open_exit(
        "tp-fill-race",
        "exit_ent_race",
        OrderType::Limit,
        None,
    )];
    let (_store, _dir, st, out) = run_spxu_reconcile(
        "ent-race",
        vec!["tp-fill-race".into()],
        open,
        MarketSession::AfterHours,
        |g| {
            seed_caps(g);
            g.push(
                "GET",
                "/v1/orders",
                200,
                json!({ "orders": [ord_json("tp-fill-race", "SPXU", "simple", "new", "0")] }),
            );
            g.push("DELETE", "/v1/orders/tp-fill-race", 200, json!({}));
            g.push(
                "GET",
                "/v1/orders/tp-fill-race",
                200,
                ord_json("tp-fill-race", "SPXU", "simple", "filled", "5"),
            );
        },
    )
    .await;
    assert!(out.auto_armed_refs.is_empty());
    let g = st.lock().unwrap();
    assert_eq!(g.count("DELETE", "/v1/orders/tp-fill-race"), 1);
    assert!(g.submitted.is_empty());
}

#[tokio::test]
async fn reconcile_tp_only_upgrade_polls_past_stale_cancelled_lag_and_aborts_on_unexpected_order() {
    // 1. Eventual-consistency lag: GET /v1/orders keeps returning cancelled TP on 2 post-cancel
    //    polls, then clears on poll 3 -> upgrade succeeds with atomic GTC OCO!
    let open = vec![open_exit(
        "tp-spxu-lag",
        "exit_ent_spxu_lag",
        OrderType::Limit,
        None,
    )];
    let (store, _dir, st, out) = run_spxu_reconcile(
        "ent-spxu-lag",
        vec!["tp-spxu-lag".into()],
        open,
        MarketSession::AfterHours,
        |g| {
            seed_caps_and_account(g, "SPXU", "5");
            let stale =
                json!({ "orders": [ord_json("tp-spxu-lag", "SPXU", "simple", "new", "0")] });
            // Initial refresh under fill lock + 2 stale post-cancel polls + cleared 3rd poll.
            g.push("GET", "/v1/orders", 200, stale.clone());
            g.push("GET", "/v1/orders", 200, stale.clone());
            g.push("GET", "/v1/orders", 200, stale);
            g.push("GET", "/v1/orders", 200, json!({ "orders": [] }));
            g.push("DELETE", "/v1/orders/tp-spxu-lag", 200, json!({}));
            g.push(
                "GET",
                "/v1/orders/tp-spxu-lag",
                200,
                ord_json("tp-spxu-lag", "SPXU", "simple", "canceled", "0"),
            );
            g.push(
                "POST",
                "/v1/orders",
                200,
                ord_json("oco-spxu-after-lag", "SPXU", "oco", "new", "0"),
            );
        },
    )
    .await;
    assert_eq!(out.auto_armed_refs, vec!["oco-spxu-after-lag".to_string()]);
    assert!(out.unprotected_holdings.is_empty());
    let (persisted, _) = store.load_or_quarantine();
    let plan = persisted.pending_exit_plans.get("ent-spxu-lag").unwrap();
    assert_eq!(plan.exit_order_ids, vec!["oco-spxu-after-lag".to_string()]);
    {
        let g = st.lock().unwrap();
        assert_eq!(g.count("GET", "/v1/orders"), 5); // 4 list_open_orders + 1 get_order_status
        assert_eq!(g.submitted.len(), 1);
        assert_atomic_gtc_oco(&g.submitted[0]);
    }

    // 2. Unexpected non-cancelled closing order after cancel -> fail closed immediately!
    let open2 = vec![open_exit(
        "tp-spxu-unexp",
        "exit_ent_spxu_unexp",
        OrderType::Limit,
        None,
    )];
    let (_store2, _dir2, st2, out2) = run_spxu_reconcile(
        "ent-spxu-unexp",
        vec!["tp-spxu-unexp".into()],
        open2,
        MarketSession::AfterHours,
        |g| {
            seed_caps_and_account(g, "SPXU", "5");
            g.push(
                "GET",
                "/v1/orders",
                200,
                json!({ "orders": [ord_json("tp-spxu-unexp", "SPXU", "simple", "new", "0")] }),
            );
            g.push(
                "GET",
                "/v1/orders",
                200,
                json!({ "orders": [ord_json("ord-manual-new", "SPXU", "simple", "new", "0")] }),
            );
            g.push("DELETE", "/v1/orders/tp-spxu-unexp", 200, json!({}));
            g.push(
                "GET",
                "/v1/orders/tp-spxu-unexp",
                200,
                ord_json("tp-spxu-unexp", "SPXU", "simple", "canceled", "0"),
            );
        },
    )
    .await;
    assert!(out2.auto_armed_refs.is_empty());
    let g2 = st2.lock().unwrap();
    assert_eq!(g2.count("DELETE", "/v1/orders/tp-spxu-unexp"), 1);
    // Should NOT wait 8 attempts on an unexpected non-cancelled order (2 list + 1 status = 3).
    assert_eq!(g2.count("GET", "/v1/orders"), 3);
    assert!(g2.submitted.is_empty());
}

#[tokio::test]
async fn reconcile_generates_unique_client_order_id_across_repeated_rearms_after_cancel() {
    let dir = tempfile::tempdir().unwrap();
    let store = RuntimeStateStore::new(dir.path().join("state.json"));
    seed_plan(&store, "ent-spxu-repeat", "SPXU", "5", Vec::new());
    let st = Arc::new(Mutex::new(GatewayHarness {
        enforce_unique_coid: true,
        ..GatewayHarness::default()
    }));
    {
        let mut g = st.lock().unwrap();
        seed_caps_and_account(&mut g, "SPXU", "5");
        g.push("GET", "/v1/orders", 200, json!({ "orders": [] }));
        g.push(
            "POST",
            "/v1/orders",
            200,
            ord_json("oco-spxu-r1", "SPXU", "oco", "new", "0"),
        );
        g.push(
            "POST",
            "/v1/orders",
            200,
            ord_json("oco-spxu-r2", "SPXU", "oco", "new", "0"),
        );
    }
    let (broker, srv) = spawn_gateway(Arc::clone(&st)).await;
    let snap = snap_for(vec![equity_pos("SPXU", "5", "22.00", "22.10")]);
    let policy = RiskPolicy {
        allow_extended_hours: true,
        ..RiskPolicy::default()
    };
    let ms = session_ctx(MarketSession::AfterHours, None);

    let out1 = ExitOrderManager::reconcile_unprotected_positions(
        &broker,
        &store,
        &policy,
        &snap,
        &[],
        Some(&ms),
        false,
    )
    .await;
    assert_eq!(out1.auto_armed_refs, vec!["oco-spxu-r1".to_string()]);

    let missing = ExitOrderManager::reconcile_unprotected_positions(
        &broker, &store, &policy, &snap, &[], Some(&ms), false,
    ).await;
    assert!(missing.auto_armed_refs.is_empty());
    let first = st.lock().unwrap().submitted[0].client_order_id.clone();
    assert_eq!(st.lock().unwrap().submitted.len(), 1);
    // Only an exact cancellation in the broker history permits a new close.
    {
        let disk = store.load().unwrap();
        let prior = &disk.pending_orders["oco-spxu-r1"];
        assert_eq!(prior.client_order_id, first);
        assert!(!prior.completed);
        let mut canceled = ord_json("oco-spxu-r1", "SPXU", "oco", "canceled", "0");
        canceled["client_order_id"] = first.into();
        let mut g = st.lock().unwrap();
        let history = g.routes.get_mut(&("GET".into(), "/v1/orders".into())).unwrap();
        history.front_mut().unwrap().1["orders"] = json!([canceled]);
        // Reconciliation refreshes the live position before it re-arms the exit.
        let positions = g.routes.get_mut(&("GET".into(), "/v1/positions".into())).unwrap();
        positions.front_mut().unwrap().1["positions"][0]["avg_entry_price"] = "0".into();
    }
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    // Keep a usable mark for geometry without treating it as acquisition cost.
    let mut snap = snap;
    snap.positions[0].avg_cost = FixedDecimal::ZERO;
    let out2 = ExitOrderManager::reconcile_unprotected_positions(
        &broker,
        &store,
        &policy,
        &snap,
        &[],
        Some(&ms),
        false,
    )
    .await;
    assert_eq!(out2.auto_armed_refs, vec!["oco-spxu-r2".to_string()]);
    assert!(store.load().unwrap().pending_orders["oco-spxu-r2"].close_avg_cost.is_none());
    assert!(out2.unprotected_holdings.is_empty());

    let g = st.lock().unwrap();
    assert_eq!(g.submitted.len(), 2);
    g.submitted.iter().for_each(assert_atomic_gtc_oco);
    assert_ne!(
        g.submitted[0].client_order_id,
        g.submitted[1].client_order_id
    );
    assert!(g.submitted[0].client_order_id.len() <= 64);
    assert!(g.submitted[1].client_order_id.len() <= 64);
    srv.abort();
}
