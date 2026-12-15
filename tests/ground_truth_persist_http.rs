//! Zero-mock loopback HTTP integration tests for `QuantVibeClient::get_ground_truth` (strictly
//! `GET`-only), `QuantVibeClient::persist_ground_truth` (`POST {}` without retries on `501`/`503`),
//! and post-DLP best-effort engine invocation (`run_once_cycle`).

mod common;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{Duration as ChronoDuration, Utc};
use common::TestBroker;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use quant_agent::adapters::{AdapterDecision, AdapterError, CycleContext, DecisionAdapter};
use quant_agent::config::{AgentConfig, ExecutionEnv, UploadPolicy};
use quant_agent::engine::{run_once_cycle, CycleOptions};
use quant_agent::quantvibe_client::{QuantVibeClient, QuantVibeClientError};
use quant_agent::wire::AutoTradeRunAnalysisProto;
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

#[derive(Debug, Clone)]
struct RecordedReq {
    method: String,
    path: String,
    content_type: Option<String>,
    authorization: Option<String>,
    body: String,
}

#[derive(Debug, Clone)]
struct HttpResponseSpec {
    status: u16,
    body: Value,
}

#[derive(Debug, Default)]
struct LoopbackPlatformState {
    recorded: Vec<RecordedReq>,
    routes: BTreeMap<(String, String), VecDeque<HttpResponseSpec>>,
}

impl LoopbackPlatformState {
    fn push(&mut self, method: &str, path: &str, status: u16, body: Value) {
        self.routes
            .entry((method.to_string(), path.to_string()))
            .or_default()
            .push_back(HttpResponseSpec { status, body });
    }

    fn requests_for(&self, method: &str, path_prefix: &str) -> Vec<&RecordedReq> {
        self.recorded
            .iter()
            .filter(|r| r.method == method && r.path.starts_with(path_prefix))
            .collect()
    }
}

async fn spawn_platform_server(
    state: Arc<Mutex<LoopbackPlatformState>>,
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
                        let content_type = req
                            .headers()
                            .get("content-type")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        let authorization = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        let body_bytes = req.into_body().collect().await.unwrap().to_bytes();
                        let body = String::from_utf8_lossy(&body_bytes).into_owned();
                        let spec = {
                            let mut g = st.lock().unwrap();
                            g.recorded.push(RecordedReq {
                                method: method.clone(),
                                path: path.clone(),
                                content_type,
                                authorization,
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

#[tokio::test]
async fn get_ground_truth_stays_strictly_get_only_even_with_api_key() {
    let st = Arc::new(Mutex::new(LoopbackPlatformState::default()));
    {
        let mut g = st.lock().unwrap();
        g.push(
            "GET",
            "/api/v1/platform/ground-truth/NVDA",
            200,
            json!({ "snapshot_id": "gt_NVDA_ro", "symbol": "nvda", "numeric_ground_truth": { "spot_price": 135.5 } }),
        );
        g.push(
            "GET",
            "/api/v1/platform/ground-truth/BRK.B",
            404,
            json!({ "error": "not_found" }),
        );
        g.push(
            "GET",
            "/api/v1/platform/ground-truth/BRK-B",
            200,
            json!({ "snapshot_id": "gt_BRK_B_ro", "symbol": "BRK-B", "numeric_ground_truth": { "spot_price": 480.0 } }),
        );
    }
    let (base_url, server) = spawn_platform_server(Arc::clone(&st)).await;
    let client = QuantVibeClient::new_with_policy(
        &base_url,
        Some("qv_test_key_ro".to_string()),
        UploadPolicy::LocalOnly,
        &[],
    )
    .unwrap();

    let nvda = client.get_ground_truth("NVDA").await.unwrap();
    assert_eq!(nvda.symbol, "NVDA");
    let brk = client.get_ground_truth("BRK.B").await.unwrap();
    assert_eq!(brk.symbol, "BRK.B");

    let g = st.lock().unwrap();
    assert_eq!(g.requests_for("POST", "/").len(), 0);
    assert_eq!(
        g.requests_for("GET", "/api/v1/platform/ground-truth/NVDA")
            .len(),
        1
    );
    assert_eq!(
        g.requests_for("GET", "/api/v1/platform/ground-truth/BRK-B")
            .len(),
        1
    );
    server.abort();
}

#[tokio::test]
async fn persist_ground_truth_posts_once_without_retries_and_handles_dash_alias() {
    let st = Arc::new(Mutex::new(LoopbackPlatformState::default()));
    {
        let mut g = st.lock().unwrap();
        g.push(
            "POST",
            "/api/v1/platform/ground-truth/NVDA",
            200,
            json!({ "snapshot_id": "gt_NVDA_ok" }),
        );
        g.push(
            "POST",
            "/api/v1/platform/ground-truth/ERR501",
            501,
            json!({ "error": "not_implemented" }),
        );
        g.push(
            "POST",
            "/api/v1/platform/ground-truth/ERR503",
            503,
            json!({ "error": "upstream_unavailable" }),
        );
        g.push(
            "POST",
            "/api/v1/platform/ground-truth/ERR403",
            403,
            json!({ "error": "forbidden" }),
        );
        g.push(
            "POST",
            "/api/v1/platform/ground-truth/ERR401",
            401,
            json!({ "error": "unauthorized" }),
        );
        g.push(
            "POST",
            "/api/v1/platform/ground-truth/ERR500",
            500,
            json!({ "error": "internal" }),
        );
        g.push(
            "POST",
            "/api/v1/platform/ground-truth/BRK.B",
            404,
            json!({ "error": "not_found" }),
        );
        g.push(
            "POST",
            "/api/v1/platform/ground-truth/BRK-B",
            200,
            json!({ "snapshot_id": "gt_BRK_B_ok" }),
        );
    }
    let (base_url, server) = spawn_platform_server(Arc::clone(&st)).await;

    // Unauthenticated client emits 0 requests
    let anon =
        QuantVibeClient::new_with_policy(&base_url, None, UploadPolicy::LocalOnly, &[]).unwrap();
    anon.persist_ground_truth("NVDA").await.unwrap();
    assert_eq!(st.lock().unwrap().recorded.len(), 0);

    let auth = QuantVibeClient::new_with_policy(
        &base_url,
        Some("qv_test_persist_tok".to_string()),
        UploadPolicy::LocalOnly,
        &[],
    )
    .unwrap();

    auth.persist_ground_truth("NVDA").await.unwrap();
    for (sym, expected_status) in [
        ("ERR501", 501u16),
        ("ERR503", 503u16),
        ("ERR403", 403u16),
        ("ERR401", 401u16),
        ("ERR500", 500u16),
    ] {
        let err = auth.persist_ground_truth(sym).await.unwrap_err();
        assert!(
            matches!(err, QuantVibeClientError::HttpStatus { status, .. } if status == expected_status),
            "expected {expected_status} for {sym}, got {err:?}"
        );
    }
    auth.persist_ground_truth("BRK.B").await.unwrap();

    let g = st.lock().unwrap();
    let nvda_reqs = g.requests_for("POST", "/api/v1/platform/ground-truth/NVDA");
    assert_eq!(nvda_reqs.len(), 1);
    assert_eq!(
        nvda_reqs[0].content_type.as_deref(),
        Some("application/json")
    );
    assert_eq!(
        nvda_reqs[0].authorization.as_deref(),
        Some("Bearer qv_test_persist_tok")
    );
    assert_eq!(nvda_reqs[0].body, "{}");

    // Strictly 1 POST (no retry storm) for 501, 503, 403, 401, 500
    for sym in ["ERR501", "ERR503", "ERR403", "ERR401", "ERR500"] {
        assert_eq!(
            g.requests_for("POST", &format!("/api/v1/platform/ground-truth/{sym}"))
                .len(),
            1,
            "{sym} must issue exactly 1 POST"
        );
    }
    assert_eq!(
        g.requests_for("POST", "/api/v1/platform/ground-truth/BRK.B")
            .len(),
        1
    );
    assert_eq!(
        g.requests_for("POST", "/api/v1/platform/ground-truth/BRK-B")
            .len(),
        1
    );
    assert_eq!(g.requests_for("GET", "/").len(), 0);
    server.abort();
}

struct CitedStandPatAdapter;

#[async_trait]
impl DecisionAdapter for CitedStandPatAdapter {
    async fn decide(&self, ctx: &CycleContext) -> Result<AdapterDecision, AdapterError> {
        Ok(AdapterDecision {
            orders: vec![],
            order_adjustments: vec![],
            run_analysis: AutoTradeRunAnalysisProto {
                schema_version: 1,
                run_id: ctx.run_id.clone(),
                portfolio_id: ctx.agent_id.clone(),
                decision_mode: "stand_pat".into(),
                ..Default::default()
            },
            cited_metrics: BTreeMap::from([("AMD.spot_price".to_string(), 162.0)]),
            ground_truth_snapshot_id: "gt_NVDA_snap1".to_string(),
            tool_calls_count: 0,
            tool_names: Vec::new(),
            web_searches_count: 0,
            task_id: None,
            trajectory: Vec::new(),
        })
    }
    fn name(&self) -> &'static str {
        "cited_stand_pat"
    }
}

#[tokio::test]
async fn engine_persists_gt_and_cited_symbols_only_on_telemetry_and_breaks_cleanly_on_503() {
    let st = Arc::new(Mutex::new(LoopbackPlatformState::default()));
    let exp = (Utc::now() + ChronoDuration::hours(1)).to_rfc3339();
    {
        let mut g = st.lock().unwrap();
        g.push(
            "GET",
            "/api/v1/platform/market-cycle",
            200,
            json!({ "phase": "bull_trend", "vix_ratio": 0.9 }),
        );
        g.push("GET", "/api/v1/platform/quotes", 200, json!({}));
        g.push(
            "GET",
            "/api/v1/platform/ground-truth/NVDA",
            200,
            json!({
                "snapshot_id": "gt_NVDA_snap1", "symbol": "NVDA", "expires_at_utc": exp,
                "spot_price": { "units": 135, "nanos": 500_000_000 }, "numeric_ground_truth": {}
            }),
        );
        g.push(
            "GET",
            "/api/v1/platform/ground-truth/AMD",
            200,
            json!({
                "snapshot_id": "gt_AMD_snap1", "symbol": "AMD", "expires_at_utc": exp,
                "spot_price": { "units": 162, "nanos": 0 }, "numeric_ground_truth": {}
            }),
        );
        // On POST, return 503 for first symbol -> engine must break loop (only 1 GT POST total) and still push_run!
        g.push(
            "POST",
            "/api/v1/platform/ground-truth/AMD",
            503,
            json!({ "error": "upstream_unavailable" }),
        );
        g.push(
            "POST",
            "/api/v1/platform/ground-truth/NVDA",
            503,
            json!({ "error": "upstream_unavailable" }),
        );
        g.push(
            "POST",
            "/api/v1/platform/agents/ag-gt-test/telemetry/snapshots",
            200,
            json!({ "ok": true }),
        );
        g.push(
            "POST",
            "/api/v1/platform/agents/ag-gt-test/telemetry/runs",
            200,
            json!({ "ok": true }),
        );
        g.push(
            "POST",
            "/api/v1/platform/agents/ag-gt-test/telemetry/config",
            200,
            json!({ "ok": true }),
        );
    }
    let (base_url, server) = spawn_platform_server(Arc::clone(&st)).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = AgentConfig {
        agent_id: "ag-gt-test".into(),
        api_base_url: base_url,
        execution_env: ExecutionEnv::Paper,
        upload_policy: UploadPolicy::LocalOnly,
        symbols: vec!["NVDA".into(), "AMD".into()],
        push_telemetry: true,
        approval_queue_path: Some(tmp.path().join("approvals.json").to_string_lossy().into()),
        velocity_ledger_path: Some(tmp.path().join("ledger.json").to_string_lossy().into()),
        ..Default::default()
    };
    let client = QuantVibeClient::from_config(&cfg, Some("qv_test_eng_tok".into())).unwrap();
    let broker = TestBroker::new(50_000.0, None).unwrap();

    // 1. --no-telemetry emits 0 POSTs
    let _ = run_once_cycle(
        &cfg,
        &client,
        &broker,
        &CitedStandPatAdapter,
        CycleOptions {
            dry_run: false,
            no_telemetry: true,
            allow_live: false,
            now_override: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(st.lock().unwrap().requests_for("POST", "/").len(), 0);

    // 2. Live telemetry cycle hits at most 1 GT POST (breaks on 503!) and still delivers push_run cleanly
    let summary = run_once_cycle(
        &cfg,
        &client,
        &broker,
        &CitedStandPatAdapter,
        CycleOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(summary.agent_id, "ag-gt-test");

    let g = st.lock().unwrap();
    assert_eq!(
        g.requests_for("POST", "/api/v1/platform/ground-truth/")
            .len(),
        1
    );
    assert_eq!(
        g.requests_for("POST", "/api/v1/platform/agents/ag-gt-test/telemetry/runs")
            .len(),
        1
    );
    server.abort();
}
