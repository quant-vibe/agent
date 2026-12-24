//! Zero-mock regression tests for:
//! 1. Deterministic micro-profit `sell_to_close` payoff guard (`validate_discretionary_close_payoff`).
//! 2. Grounding score honesty (`checked_count == 0` -> not vacuous `1.0`, `effective_grounding_score()` -> `None`).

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
    parse_adapter_decision_json, AdapterDecision, AdapterError, CycleContext, DecisionAdapter,
};
use quant_agent::broker::alpaca::AlpacaBroker;
use quant_agent::broker::OpenOrder;
use quant_agent::config::{AgentConfig, BrokerKind, ExecutionEnv, UploadPolicy};
use quant_agent::cycle_guards::validate_discretionary_close_payoff;
use quant_agent::decimal::{DecimalValue, FixedDecimal};
use quant_agent::dexter::{verify_execution_grounding, verify_grounding};
use quant_agent::engine::{run_once_cycle, CycleOptions};
use quant_agent::quantvibe_client::QuantVibeClient;
use quant_agent::risk::{
    AccountSnapshot, AssetType, OrderClass, OrderIntent, OrderSide, OrderType, PositionIntentKind,
    PositionSnapshot, RiskPolicy,
};
use quant_agent::state::PendingExitPlan;
use quant_agent::templates::get_bundled_template;
use quant_agent::wire::{AutoTradeRunAnalysisProto, GroundTruthPackProto};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

fn fd(s: &str) -> FixedDecimal {
    FixedDecimal::from_str_exact(s).unwrap()
}

fn sample_long_position(sym: &str, qty: &str, avg_cost: &str, mark: &str) -> PositionSnapshot {
    let q = fd(qty);
    let m = fd(mark);
    let c = fd(avg_cost);
    let pnl = q.checked_mul(m.checked_sub(c).unwrap()).unwrap();
    PositionSnapshot {
        symbol: sym.into(),
        asset_type: AssetType::Equity,
        quantity: q,
        avg_cost: c,
        mark_price: m,
        market_value: q.checked_mul(m).unwrap(),
        unrealized_pnl: pnl,
        option_type: None,
        strike: None,
        expiration: None,
    }
}

fn resting_stop_order(sym: &str, sl: &str) -> OpenOrder {
    OpenOrder {
        broker_order_ref: "sl-resting-1".into(),
        client_order_id: format!("exit_{sym}_sl"),
        symbol: sym.into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Sell,
        order_type: OrderType::Stop,
        quantity: fd("10"),
        filled_quantity: FixedDecimal::ZERO,
        remaining_quantity: fd("10"),
        notional: None,
        limit_price: None,
        stop_price: Some(fd(sl)),
        status: "held".into(),
        order_class: Some("oco".into()),
        time_in_force: Some("gtc".into()),
        submitted_at_utc: None,
        parent_order_id: None,
    }
}

fn sell_to_close_order(
    sym: &str,
    qty: &str,
    limit_px: &str,
    invalidation_reason: Option<&str>,
    reduce_only: bool,
) -> OrderIntent {
    OrderIntent {
        client_order_id: "close-1".into(),
        symbol: sym.into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Sell,
        order_type: OrderType::Limit,
        quantity: fd(qty),
        limit_price: Some(fd(limit_px)),
        stop_price: None,
        option_type: None,
        strike: None,
        expiration: None,
        position_intent: Some(PositionIntentKind::SellToClose),
        extended_hours: false,
        time_in_force: Some("day".into()),
        order_class: Some(OrderClass::Simple),
        take_profit_price: None,
        stop_loss_price: None,
        stop_loss_limit_price: None,
        invalidation_reason: invalidation_reason.map(str::to_string),
        reduce_only,
        rationale: "test close".into(),
    }
}

#[test]
fn payoff_guard_blocks_micro_profit_scratch_and_allows_invalidation_reduce_only_and_losses() {
    let min_close_rr = fd("0.50");
    // Entry 100.00, active SL 90.00 (1R = 10.00). Current mark 101.10 (+1.1% = 0.11R < 0.50R).
    let pos_small_gain = sample_long_position("CSCO", "10", "100.00", "101.10");
    let snap_small_gain = AccountSnapshot {
        positions: vec![pos_small_gain],
        ..Default::default()
    };
    let open_orders = vec![resting_stop_order("CSCO", "90.00")];
    let plans = BTreeMap::<String, PendingExitPlan>::new();

    // 1. Sub-0.5R micro-profit discretionary close MUST be blocked.
    let micro_sell = sell_to_close_order("CSCO", "10", "101.10", None, false);
    let err = validate_discretionary_close_payoff(
        &micro_sell,
        &snap_small_gain,
        Some(fd("101.10")),
        &open_orders,
        &plans,
        min_close_rr,
        false,
        false,
    )
    .unwrap_err();
    assert!(
        err.contains("min_discretionary_close_rr"),
        "expected payoff guard error, got: {err}"
    );

    // 2. Non-empty invalidation_reason MUST override and allow the close.
    let catalyst_sell = sell_to_close_order(
        "CSCO",
        "10",
        "101.10",
        Some("Guidance cut after earnings call; thesis invalidated"),
        false,
    );
    assert!(validate_discretionary_close_payoff(
        &catalyst_sell,
        &snap_small_gain,
        Some(fd("101.10")),
        &open_orders,
        &plans,
        min_close_rr,
        false,
        false,
    )
    .is_ok());

    // 3. Explicit reduce_only risk trim MUST be allowed.
    let reduce_sell = sell_to_close_order("CSCO", "5", "101.10", None, true);
    assert!(validate_discretionary_close_payoff(
        &reduce_sell,
        &snap_small_gain,
        Some(fd("101.10")),
        &open_orders,
        &plans,
        min_close_rr,
        false,
        false,
    )
    .is_ok());

    // 4. Losing position invalidation cut MUST NEVER be blocked even without invalidation_reason.
    let pos_loss = sample_long_position("CSCO", "10", "100.00", "97.00");
    let snap_loss = AccountSnapshot {
        positions: vec![pos_loss],
        ..Default::default()
    };
    let loss_cut = sell_to_close_order("CSCO", "10", "97.00", None, false);
    assert!(validate_discretionary_close_payoff(
        &loss_cut,
        &snap_loss,
        Some(fd("97.00")),
        &open_orders,
        &plans,
        min_close_rr,
        false,
        false,
    )
    .is_ok());

    // 5. Position without an active resting SL MUST NOT be blocked.
    assert!(validate_discretionary_close_payoff(
        &micro_sell,
        &snap_small_gain,
        Some(fd("101.10")),
        &[],
        &plans,
        min_close_rr,
        false,
        false,
    )
    .is_ok());

    // 6. Gain >= 0.50R (>= 105.00 when entry=100, SL=90) MUST be allowed.
    let pos_target = sample_long_position("CSCO", "10", "100.00", "105.50");
    let snap_target = AccountSnapshot {
        positions: vec![pos_target],
        ..Default::default()
    };
    let good_take = sell_to_close_order("CSCO", "10", "105.50", None, false);
    assert!(validate_discretionary_close_payoff(
        &good_take,
        &snap_target,
        Some(fd("105.50")),
        &open_orders,
        &plans,
        min_close_rr,
        false,
        false,
    )
    .is_ok());

    // 7. Kill switch and force_exit_to_target MUST bypass payoff guard.
    assert!(validate_discretionary_close_payoff(
        &micro_sell,
        &snap_small_gain,
        Some(fd("101.10")),
        &open_orders,
        &plans,
        min_close_rr,
        true,
        false,
    )
    .is_ok());
    assert!(validate_discretionary_close_payoff(
        &micro_sell,
        &snap_small_gain,
        Some(fd("101.10")),
        &open_orders,
        &plans,
        min_close_rr,
        false,
        true,
    )
    .is_ok());

    // 8. RiskPolicy serde backwards compatibility defaults `min_discretionary_close_rr` to 0.50.
    let policy = RiskPolicy::default();
    assert_eq!(policy.min_discretionary_close_rr, fd("0.50"));
}

#[test]
fn grounding_zero_checked_is_not_vacuous_one() {
    let pack = GroundTruthPackProto {
        snapshot_id: "gt_aapl_001".to_string(),
        symbol: "AAPL".to_string(),
        as_of_utc: "2026-12-15T15:00:00Z".to_string(),
        snapshot_sha256: "abc".to_string(),
        spot_price: Some(DecimalValue::from_str_exact("200.00").unwrap()),
        numeric_ground_truth: BTreeMap::new(),
        decision_card_json: String::new(),
        expires_at_utc: "2026-12-15T16:00:00Z".to_string(),
        hydrated_options: Vec::new(),
    };

    // 1. Empty cited_metrics -> checked_count == 0, grounding_score == 0.0, effective == None
    let r_empty = verify_grounding(&BTreeMap::new(), std::slice::from_ref(&pack));
    assert_eq!(r_empty.checked_count, 0);
    assert_eq!(r_empty.grounding_score, 0.0);
    assert_eq!(r_empty.effective_grounding_score(), None);

    // 2. Only unverified keys -> checked_count == 0, grounding_score == 0.0, effective == None
    let mut unknown = BTreeMap::new();
    unknown.insert("AAPL.invented_metric".to_string(), 42.0);
    let r_unknown = verify_grounding(&unknown, std::slice::from_ref(&pack));
    assert_eq!(r_unknown.checked_count, 0);
    assert_eq!(r_unknown.missing_keys, vec!["AAPL.invented_metric"]);
    assert_eq!(r_unknown.grounding_score, 0.0);
    assert_eq!(r_unknown.effective_grounding_score(), None);

    // 3. No packs at all -> checked_count == 0, grounding_score == 0.0, effective == None
    let mut valid_cited = BTreeMap::new();
    valid_cited.insert("AAPL.spot_price".to_string(), 200.0);
    let r_no_packs = verify_grounding(&valid_cited, &[]);
    assert_eq!(r_no_packs.checked_count, 0);
    assert_eq!(r_no_packs.grounding_score, 0.0);
    assert_eq!(r_no_packs.effective_grounding_score(), None);

    // 4. Verified execution grounding with valid key -> checked_count == 1, score == Some(1.0)
    let now = Utc.with_ymd_and_hms(2026, 12, 15, 15, 30, 0).unwrap();
    let r_ok = verify_execution_grounding(
        &valid_cited,
        std::slice::from_ref(&pack),
        &["AAPL".to_string()],
        &[],
        now,
    );
    assert!(r_ok.passed);
    assert_eq!(r_ok.checked_count, 1);
    assert_eq!(r_ok.grounding_score, 1.0);
    assert_eq!(r_ok.effective_grounding_score(), Some(1.0));
}

#[test]
fn adapter_decision_parses_invalidation_reason_alias_and_reduce_only() {
    let tpl = get_bundled_template("system-long-term-player").unwrap();
    let ctx = CycleContext {
        run_id: "run-parse-inv".into(),
        agent_id: "ag-parse-inv".into(),
        template: tpl,
        account: AccountSnapshot::default(),
        open_orders: Vec::new(),
        quotes: BTreeMap::new(),
        ground_truth: BTreeMap::new(),
        desk_cards: BTreeMap::new(),
        symbols: vec!["CSCO".into()],
        benchmark_symbol: "SPY".into(),
        risk_policy: RiskPolicy::default(),
        market_session: None,
        permission_summary: None,
        permission_feedback: Vec::new(),
        unprotected_holdings: Vec::new(),
        wash_sale_cooldowns: Vec::new(),
        same_session_closed: Vec::new(),
        watched_symbols: Vec::new(),
        strategy_pool_items: Vec::new(),
        option_chains: BTreeMap::new(),
        news_review: Vec::new(),
        price_review: None,
        market_cycle: None,
        effective_regime_guidance: None,
    };

    let raw = r#"{
        "orders": [
            {
                "symbol": "CSCO",
                "side": "SELL_TO_CLOSE",
                "order_type": "LIMIT",
                "quantity": 1,
                "limit_price": 50.5,
                "thesis_invalidation": "Guidance lowered",
                "reduce_only": true,
                "rationale": "cut on catalyst"
            }
        ],
        "cited_metrics": { "CSCO.spot_price": 50.5 },
        "ground_truth_snapshot_id": "gt_csco_1"
    }"#;
    let parsed = parse_adapter_decision_json(raw, &ctx, "trade").unwrap();
    assert_eq!(parsed.orders.len(), 1);
    assert_eq!(
        parsed.orders[0].invalidation_reason.as_deref(),
        Some("Guidance lowered")
    );
    assert!(parsed.orders[0].reduce_only);
}

struct LoopbackHttpState {
    orders_posted: Vec<Value>,
    open_orders_canceled: bool,
}

async fn spawn_loopback_broker_and_platform() -> (
    String,
    Arc<Mutex<LoopbackHttpState>>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = Arc::new(Mutex::new(LoopbackHttpState {
        orders_posted: Vec::new(),
        open_orders_canceled: false,
    }));
    let st_srv = Arc::clone(&state);
    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let st = Arc::clone(&st_srv);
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
                        let now = Utc::now().to_rfc3339();
                        let exp = (Utc::now() + chrono::Duration::minutes(15)).to_rfc3339();
                        let (status, body) = match (method.as_str(), path.as_str()) {
                            ("GET", "/v2/account") => (
                                200,
                                json!({
                                    "account_number": "PA-TEST",
                                    "status": "ACTIVE",
                                    "currency": "USD",
                                    "cash": "40000",
                                    "buying_power": "40000",
                                    "non_marginable_buying_power": "40000",
                                    "equity": "50000",
                                    "last_equity": "50000",
                                    "multiplier": "1"
                                }),
                            ),
                            ("GET", "/v2/positions") => (
                                200,
                                json!([{
                                    "symbol": "CSCO",
                                    "asset_class": "us_equity",
                                    "qty": "10",
                                    "avg_entry_price": "100.00",
                                    "current_price": "101.10",
                                    "market_value": "1011.00",
                                    "unrealized_pl": "11.00"
                                }]),
                            ),
                            ("GET", "/v2/orders") => {
                                if st.lock().unwrap().open_orders_canceled {
                                    (200, json!([]))
                                } else {
                                    (
                                        200,
                                        json!([{
                                            "id": "sl-csco-1",
                                            "client_order_id": "exit_ag_csco_sl",
                                            "symbol": "CSCO",
                                            "asset_class": "us_equity",
                                            "side": "sell",
                                            "type": "stop",
                                            "qty": "10",
                                            "filled_qty": "0",
                                            "stop_price": "90.00",
                                            "status": "held",
                                            "order_class": "oco",
                                            "time_in_force": "gtc"
                                        }]),
                                    )
                                }
                            }
                            ("DELETE", p) if p.starts_with("/v2/orders/") => {
                                st.lock().unwrap().open_orders_canceled = true;
                                (200, json!({}))
                            }
                            ("GET", p) if p.starts_with("/v2/orders/") => {
                                let status_str = if st.lock().unwrap().open_orders_canceled {
                                    "canceled"
                                } else {
                                    "held"
                                };
                                (
                                    200,
                                    json!({
                                        "id": "sl-csco-1",
                                        "client_order_id": "exit_ag_csco_sl",
                                        "symbol": "CSCO",
                                        "asset_class": "us_equity",
                                        "side": "sell",
                                        "type": "stop",
                                        "qty": "10",
                                        "filled_qty": "0",
                                        "stop_price": "90.00",
                                        "status": status_str
                                    }),
                                )
                            }
                            ("GET", "/v2/clock") => (
                                200,
                                json!({
                                    "timestamp": now,
                                    "is_open": true,
                                    "next_open": now,
                                    "next_close": exp
                                }),
                            ),
                            ("GET", "/v2/assets/CSCO") => (
                                200,
                                json!({
                                    "symbol": "CSCO",
                                    "class": "us_equity",
                                    "status": "active",
                                    "tradable": true,
                                    "marginable": true,
                                    "shortable": true,
                                    "easy_to_borrow": true,
                                    "fractionable": true
                                }),
                            ),
                            ("GET", "/v2/stocks/CSCO/quotes/latest") => (
                                200,
                                json!({
                                    "quote": {
                                        "bp": 101.05,
                                        "ap": 101.15,
                                        "t": now
                                    }
                                }),
                            ),
                            ("GET", "/v2/account/activities/FILL") => (200, json!([])),
                            ("GET", "/api/v1/platform/quotes") => (
                                200,
                                json!({ "quotes": [{ "symbol": "CSCO", "price": 101.10, "bid": 101.05, "ask": 101.15, "as_of_utc": now }] }),
                            ),
                            ("GET", "/api/v1/platform/ground-truth/CSCO") => (
                                200,
                                json!({
                                    "snapshot_id": "gt_csco_e2e",
                                    "symbol": "CSCO",
                                    "as_of_utc": now,
                                    "expires_at_utc": exp,
                                    "spot_price": { "units": 101, "nanos": 100_000_000 }
                                }),
                            ),
                            ("GET", "/api/v1/desk/cards/CSCO") => (404, json!({})),
                            ("POST", "/v2/orders") => {
                                let v: Value = serde_json::from_slice(&raw).unwrap_or(Value::Null);
                                st.lock().unwrap().orders_posted.push(v);
                                (
                                    200,
                                    json!({
                                        "id": "ord-csco-close",
                                        "client_order_id": "close-ok",
                                        "symbol": "CSCO",
                                        "asset_class": "us_equity",
                                        "side": "sell",
                                        "type": "limit",
                                        "qty": "10",
                                        "filled_qty": "10",
                                        "filled_avg_price": "101.10",
                                        "status": "filled",
                                        "filled_at": now
                                    }),
                                )
                            }
                            ("POST", p) if p.contains("/telemetry/") => {
                                (200, json!({ "ok": true }))
                            }
                            _ => (200, json!({})),
                        };
                        let bytes = serde_json::to_vec(&body).unwrap();
                        let resp = Response::builder()
                            .status(StatusCode::from_u16(status).unwrap())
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
    (format!("http://127.0.0.1:{}", addr.port()), state, handle)
}

struct StaticTestAdapter {
    decision: AdapterDecision,
}

#[async_trait]
impl DecisionAdapter for StaticTestAdapter {
    async fn decide(&self, _ctx: &CycleContext) -> Result<AdapterDecision, AdapterError> {
        Ok(self.decision.clone())
    }
    fn name(&self) -> &'static str {
        "static-test"
    }
}

#[tokio::test]
async fn engine_cycle_blocks_micro_profit_sell_to_close_and_reports_zero_grounding_on_unverified_keys(
) {
    let (base_url, http_state, server) = spawn_loopback_broker_and_platform().await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = AgentConfig {
        agent_id: "ag-payoff-e2e".into(),
        template_slug: "system-long-term-player".into(),
        execution_env: ExecutionEnv::Paper,
        api_base_url: base_url.clone(),
        mcp_base_url: base_url.clone(),
        alpaca_paper: true,
        symbols: vec!["CSCO".into()],
        broker: Some(BrokerKind::Alpaca),
        push_telemetry: true,
        commit_intents: false,
        approval_queue_path: Some(tmp.path().join("approvals.json").to_string_lossy().into()),
        velocity_ledger_path: Some(tmp.path().join("velocity.json").to_string_lossy().into()),
        ..AgentConfig::default()
    };
    let broker = AlpacaBroker::new_with_base_url(
        "PKPAYOFFTEST12345678".into(),
        "PAYOFF_SECRET_12345678".into(),
        base_url.clone(),
        false,
    )
    .unwrap();
    let client = QuantVibeClient::new_with_policy(
        base_url,
        Some("qv_test_payoff_12345".into()),
        UploadPolicy::Allowlist,
        &[],
    )
    .unwrap();

    // 1. Micro-profit sell_to_close without invalidation_reason + unverified cited key:
    //    must reject with MICRO_PROFIT_CLOSE_BLOCKED and score grounding 0.0 (not vacuous 1.0).
    let mut unverified_cited = BTreeMap::new();
    unverified_cited.insert("CSCO.made_up_metric".to_string(), 1.23);
    let blocked_adapter = StaticTestAdapter {
        decision: AdapterDecision {
            orders: vec![sell_to_close_order("CSCO", "10", "101.10", None, false)],
            order_adjustments: Vec::new(),
            run_analysis: AutoTradeRunAnalysisProto::default(),
            cited_metrics: unverified_cited,
            ground_truth_snapshot_id: "gt_csco_e2e".into(),
            tool_calls_count: 0,
            tool_names: Vec::new(),
            web_searches_count: 0,
            task_id: None,
            trajectory: Vec::new(),
        },
    };
    let s1 = run_once_cycle(
        &cfg,
        &client,
        &broker,
        &blocked_adapter,
        CycleOptions {
            dry_run: false,
            no_telemetry: false,
            allow_live: false,
            now_override: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(s1.orders_approved, 0);
    assert_eq!(s1.orders_rejected.len(), 1);
    assert_eq!(s1.orders_rejected[0].code, "MICRO_PROFIT_CLOSE_BLOCKED");
    assert_eq!(s1.dexter_report.checked_count, 0);
    assert_eq!(s1.dexter_report.grounding_score, 0.0);
    assert_eq!(s1.dexter_report.effective_grounding_score(), None);
    assert!(http_state.lock().unwrap().orders_posted.is_empty());

    // 2. With non-empty invalidation_reason + verified CSCO.spot_price -> order proceeds!
    let mut verified_cited = BTreeMap::new();
    verified_cited.insert("CSCO.spot_price".to_string(), 101.10);
    let allowed_adapter = StaticTestAdapter {
        decision: AdapterDecision {
            orders: vec![sell_to_close_order(
                "CSCO",
                "10",
                "101.10",
                Some("Adverse earnings guidance revision"),
                false,
            )],
            order_adjustments: Vec::new(),
            run_analysis: AutoTradeRunAnalysisProto::default(),
            cited_metrics: verified_cited,
            ground_truth_snapshot_id: "gt_csco_e2e".into(),
            tool_calls_count: 0,
            tool_names: Vec::new(),
            web_searches_count: 0,
            task_id: None,
            trajectory: Vec::new(),
        },
    };
    let s2 = run_once_cycle(
        &cfg,
        &client,
        &broker,
        &allowed_adapter,
        CycleOptions {
            dry_run: false,
            no_telemetry: false,
            allow_live: false,
            now_override: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(s2.orders_approved, 1, "rejected: {:?}", s2.orders_rejected);
    assert_eq!(s2.dexter_report.checked_count, 1);
    assert_eq!(s2.dexter_report.grounding_score, 1.0);
    assert_eq!(s2.dexter_report.effective_grounding_score(), Some(1.0));
    assert_eq!(http_state.lock().unwrap().orders_posted.len(), 1);

    server.abort();
}
