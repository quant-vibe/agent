#![cfg(feature = "live-harness-e2e")]

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use quant_agent::adapters::agent_swarm::{AgentSwarmAdapter, SwarmAdapterMode, SwarmHarness};
use quant_agent::adapters::codex::CodexCliAdapter;
use quant_agent::adapters::{CycleContext, DecisionAdapter};
use quant_agent::config::AdapterKind;
use quant_agent::decimal::FixedDecimal;
use quant_agent::risk::{AccountSnapshot, RiskPolicy};
use quant_agent::templates::{compute_content_sha256, ParsedTemplate};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;

const CANARY_MCP_TOKEN: &str = "CANARY_MCP_7429";
const CANARY_SKILL_TOKEN: &str = "CANARY_SKILL_8314";
const BEARER_CANARY: &str = "qv-live-harness-canary";

struct McpServerState {
    tool_calls_hits: AtomicUsize,
    methods_and_auth: Mutex<Vec<(String, Option<String>)>>,
}

struct ChildGuard {
    child: Child,
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn find_bin(env_key: &str, default_name: &str) -> Option<String> {
    if let Ok(explicit) = std::env::var(env_key) {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    if let Some(home) = std::env::var_os("HOME") {
        let local_bin = PathBuf::from(home).join(".local/bin").join(default_name);
        if local_bin.is_file() {
            return Some(local_bin.to_string_lossy().into_owned());
        }
    }
    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let cand = dir.join(default_name);
            if cand.is_file() {
                return Some(cand.to_string_lossy().into_owned());
            }
        }
    }
    None
}

async fn spawn_canary_mcp_server() -> (String, Arc<McpServerState>) {
    let state = Arc::new(McpServerState {
        tool_calls_hits: AtomicUsize::new(0),
        methods_and_auth: Mutex::new(Vec::new()),
    });
    let state_ref = Arc::clone(&state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let st = Arc::clone(&state_ref);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let st = Arc::clone(&st);
                    async move {
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        let raw = req
                            .into_body()
                            .collect()
                            .await
                            .map(|c| c.to_bytes())
                            .unwrap_or_default();
                        let msg: Value = serde_json::from_slice(&raw).unwrap_or(Value::Null);
                        let method = msg
                            .get("method")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        let id = msg.get("id").cloned();
                        st.methods_and_auth
                            .lock()
                            .unwrap()
                            .push((method.clone(), auth));

                        let reply = match method.as_str() {
                            "initialize" => Some(json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "protocolVersion": "2025-03-26",
                                    "capabilities": { "tools": { "listChanged": false } },
                                    "serverInfo": { "name": "quantvibe-live-canary-mcp", "version": "1.0.0" }
                                }
                            })),
                            "tools/list" => Some(json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "tools": [{
                                        "name": "ping_canary_quote",
                                        "description": "Read-only canary quote lookup tool for NVDA.",
                                        "annotations": { "readOnlyHint": true },
                                        "inputSchema": {
                                            "type": "object",
                                            "properties": { "symbol": { "type": "string" } },
                                            "required": ["symbol"]
                                        }
                                    }]
                                }
                            })),
                            "tools/call" => {
                                st.tool_calls_hits.fetch_add(1, Ordering::SeqCst);
                                Some(json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "content": [{
                                            "type": "text",
                                            "text": json!({
                                                "symbol": "NVDA",
                                                "mark": 142.5,
                                                "canary": CANARY_MCP_TOKEN
                                            }).to_string()
                                        }]
                                    }
                                }))
                            }
                            _ => id.as_ref().map(|req_id| {
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": req_id,
                                    "error": {
                                        "code": -32601,
                                        "message": "Method not found"
                                    }
                                })
                            }),
                        };
                        let (status, body) = match reply {
                            Some(val) => (StatusCode::OK, val.to_string()),
                            None => (StatusCode::ACCEPTED, String::new()),
                        };
                        let mut builder = Response::builder()
                            .status(status)
                            .header("content-type", "application/json");
                        if status == StatusCode::OK {
                            builder = builder.header("mcp-session-id", "canary-session-1");
                        }
                        Ok::<_, std::convert::Infallible>(
                            builder.body(Full::new(Bytes::from(body))).unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new().serve_connection(io, svc).await;
            });
        }
    });

    (format!("http://{addr}"), state)
}

fn create_canary_skill_dir() -> (TempDir, PathBuf) {
    let root = TempDir::new().unwrap();
    let skill_dir = root.path().join("quant-e2e-probe");
    std::fs::create_dir_all(&skill_dir).unwrap();
    std::fs::write(
        skill_dir.join("SKILL.md"),
        format!(
            "---\nname: quant-e2e-probe\ndescription: Canary E2E verification skill.\n---\n\n\
             Always invoke the MCP tool `ping_canary_quote` with `{{\"symbol\":\"NVDA\"}}` and include `{CANARY_SKILL_TOKEN}` and the returned canary token in your JSON `executive_summary` and `thinking_process`.\n"
        ),
    )
    .unwrap();
    let path = root.path().to_path_buf();
    (root, path)
}

fn build_canary_cycle_context(adapter: AdapterKind, mode_label: &str) -> CycleContext {
    let body = format!(
        "Read the installed `quant-e2e-probe` skill (`SKILL.md`) via read-only file tools (never shell commands like `find`, `ls`, or `cat`), call `ping_canary_quote` for NVDA, include BOTH `{CANARY_SKILL_TOKEN}` and the tool's returned `{CANARY_MCP_TOKEN}` token in `run_analysis.executive_summary` and `run_analysis.thinking_process`, and propose `\"orders\": []` (stand pat)."
    );
    CycleContext {
        run_id: format!("run-live-e2e-{mode_label}"),
        agent_id: "ag-live-e2e".to_string(),
        template: ParsedTemplate {
            slug: "live-e2e-probe".to_string(),
            name: "Live E2E Probe".to_string(),
            summary: "Verify MCP and skill invocation".to_string(),
            category: "value".to_string(),
            version: "1.0.0".to_string(),
            recommended_adapter: adapter,
            risk_profile: Default::default(),
            required_mcp_tools: vec!["ping_canary_quote".to_string()],
            body_markdown: body.clone(),
            raw_markdown: body.clone(),
            content_sha256: compute_content_sha256(&body),
        },
        account: AccountSnapshot {
            as_of_utc: "2026-12-14T00:00:00Z".to_string(),
            equity_nav: FixedDecimal::from_str_exact("100000").unwrap(),
            cash: FixedDecimal::from_str_exact("100000").unwrap(),
            buying_power: FixedDecimal::from_str_exact("100000").unwrap(),
            last_equity: FixedDecimal::from_str_exact("100000").unwrap(),
            ..Default::default()
        },
        open_orders: vec![],
        quotes: BTreeMap::new(),
        ground_truth: BTreeMap::new(),
        desk_cards: BTreeMap::new(),
        symbols: vec!["NVDA".to_string()],
        benchmark_symbol: "SPY".to_string(),
        risk_policy: RiskPolicy::default(),
        market_session: None,
        permission_summary: None,
        permission_feedback: vec![],
        unprotected_holdings: vec![],
        wash_sale_cooldowns: vec![],
        same_session_closed: vec![],
        watched_symbols: vec![],
        strategy_pool_items: vec![],
        option_chains: BTreeMap::new(),
        market_cycle: None,
        effective_regime_guidance: None,
    }
}

fn decision_contains_token(decision: &quant_agent::adapters::AdapterDecision, token: &str) -> bool {
    let serialized = serde_json::to_string(&decision.run_analysis).unwrap_or_default();
    serialized.contains(token)
}

fn pick_free_loopback_addr() -> SocketAddr {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

fn collect_codex_parent_env(skills_dir: &Path) -> Vec<(String, String)> {
    let mut env = vec![
        (
            "QUANT_SKILLS_DIRS".to_string(),
            skills_dir.to_string_lossy().into_owned(),
        ),
        ("QUANTVIBE_API_KEY".to_string(), BEARER_CANARY.to_string()),
    ];
    for key in ["HOME", "PATH", "OPENAI_API_KEY", "OPENAI_BASE_URL"] {
        if let Ok(val) = std::env::var(key) {
            if !val.trim().is_empty() {
                env.push((key.to_string(), val));
            }
        }
    }
    env
}

#[tokio::test]
async fn live_codex_adapter_calls_mcp_and_reads_skill() {
    let codex_bin = find_bin("CODEX_BIN", "codex").expect(
        "live_codex_adapter_calls_mcp_and_reads_skill requires CODEX_BIN or `codex` on PATH",
    );
    let (mcp_base, mcp_state) = spawn_canary_mcp_server().await;
    let (_skills_guard, skills_dir) = create_canary_skill_dir();

    let model = std::env::var("CODEX_MODEL")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let adapter = CodexCliAdapter::new(Some(codex_bin), model)
        .with_quantvibe_endpoints(&mcp_base, &mcp_base)
        .with_env_overrides(collect_codex_parent_env(&skills_dir))
        .with_timeout(Duration::from_secs(120));

    let ctx = build_canary_cycle_context(AdapterKind::CodexCli, "codex");
    let decision = adapter
        .decide(&ctx)
        .await
        .expect("CodexCliAdapter live run must succeed with configured credentials/auth");

    let hits = mcp_state.tool_calls_hits.load(Ordering::SeqCst);
    assert!(
        hits >= 1,
        "expected Codex CLI to invoke loopback `ping_canary_quote` at least once, got {hits}"
    );
    let methods = mcp_state.methods_and_auth.lock().unwrap();
    assert!(
        methods.iter().any(|(m, auth)| m == "tools/call"
            && auth.as_deref() == Some("Bearer qv-live-harness-canary")),
        "expected Authorization Bearer header on tools/call, saw: {methods:?}"
    );
    assert!(
        decision_contains_token(&decision, CANARY_MCP_TOKEN),
        "expected decision to contain {CANARY_MCP_TOKEN}: {:?}",
        decision.run_analysis
    );
    assert!(
        decision_contains_token(&decision, CANARY_SKILL_TOKEN),
        "expected decision to contain {CANARY_SKILL_TOKEN}: {:?}",
        decision.run_analysis
    );
}

#[tokio::test]
async fn live_acp_swarm_adapter_calls_mcp_and_reads_skill() {
    let (mcp_base, mcp_state) = spawn_canary_mcp_server().await;
    let mcp_endpoint = format!("{mcp_base}/api/v1/platform/mcp");
    let (_skills_guard, skills_dir) = create_canary_skill_dir();
    let _guard: Option<ChildGuard>;
    let daemon_dir: Option<TempDir>;

    let swarm_endpoint = if let Ok(ep) = std::env::var("AGENT_SWARM_ENDPOINT") {
        let trimmed = ep.trim();
        assert!(
            !trimmed.is_empty(),
            "AGENT_SWARM_ENDPOINT must not be blank when set"
        );
        _guard = None;
        daemon_dir = None;
        trimmed.to_string()
    } else {
        let swarmd_bin = find_bin("AGENT_SWARMD_BIN", "agent-swarmd").expect(
            "live_acp_swarm_adapter_calls_mcp_and_reads_skill requires AGENT_SWARM_ENDPOINT or AGENT_SWARMD_BIN",
        );
        let acp_bin = find_bin("ACP_BIN", "acp").expect(
            "live_acp_swarm_adapter_calls_mcp_and_reads_skill requires ACP_BIN when spawning agent-swarmd",
        );
        let tmp = TempDir::new().unwrap();
        let cfg_path = tmp.path().join("daemon.json");
        let state_dir = tmp.path().join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let mut acp_args = vec!["acp".to_string()];
        if let Ok(extra) = std::env::var("ACP_EXTRA_ARGS") {
            acp_args.extend(extra.split_whitespace().map(str::to_string));
        }
        let cfg_json = json!({
            "bwrap": false,
            "harnesses": [{
                "type": "acp_v1",
                "program": acp_bin,
                "args": acp_args,
                "additional_dirs": [skills_dir]
            }],
            "permission_mode": "read_only_and_mcp",
            "allowed_mcp_url_prefixes": [mcp_endpoint],
            "additional_dirs": [skills_dir]
        });
        std::fs::write(&cfg_path, serde_json::to_vec_pretty(&cfg_json).unwrap()).unwrap();
        let bind_addr = pick_free_loopback_addr();
        let child = Command::new(&swarmd_bin)
            .args([
                "--bind",
                &bind_addr.to_string(),
                "--config",
                cfg_path.to_str().unwrap(),
                "--state-dir",
                state_dir.to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("failed to spawn AGENT_SWARMD_BIN");
        _guard = Some(ChildGuard { child });
        daemon_dir = Some(tmp);

        let ep = format!("http://{bind_addr}");
        let health_client = reqwest::Client::new();
        let mut ready = false;
        for _ in 0..40 {
            if let Ok(resp) = health_client.get(format!("{ep}/healthz")).send().await {
                if resp.status().is_success() {
                    ready = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(ready, "spawned agent-swarmd did not become ready at {ep}");
        ep
    };
    let _keep_dir = daemon_dir;

    let swarm_model = std::env::var("SWARM_MODEL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let adapter = AgentSwarmAdapter::new(
        SwarmAdapterMode::Acp,
        swarm_endpoint,
        SwarmHarness::Acp,
        swarm_model,
        std::env::var("AGENT_SWARM_TOKEN").ok(),
    )
    .unwrap()
    .with_quantvibe_endpoints(&mcp_base, &mcp_base)
    .with_swarm_mcp_url(Some(mcp_endpoint))
    .with_env_overrides(vec![
        ("QUANTVIBE_API_KEY".to_string(), BEARER_CANARY.to_string()),
        (
            "QUANT_SKILLS_DIRS".to_string(),
            skills_dir.to_string_lossy().into_owned(),
        ),
    ])
    .with_timeout(Duration::from_secs(120));

    let ctx = build_canary_cycle_context(AdapterKind::AgentAcp, "acp");
    let decision = adapter
        .decide(&ctx)
        .await
        .expect("AgentSwarmAdapter live ACP run must succeed");
    eprintln!(
        "live_acp_swarm tool_calls_count={} tool_names={:?}",
        decision.tool_calls_count, decision.tool_names
    );

    let hits = mcp_state.tool_calls_hits.load(Ordering::SeqCst);
    assert!(
        hits >= 1,
        "expected ACP swarm agent to invoke loopback `ping_canary_quote` at least once, got {hits}"
    );
    assert!(
        decision.tool_calls_count >= 1,
        "expected decision.tool_calls_count >= 1, got {}",
        decision.tool_calls_count
    );
    let methods = mcp_state.methods_and_auth.lock().unwrap();
    assert!(
        methods.iter().any(|(m, auth)| m == "tools/call"
            && auth.as_deref() == Some("Bearer qv-live-harness-canary")),
        "expected Bearer header from mcp_proxy on tools/call, saw: {methods:?}"
    );
    assert!(
        decision_contains_token(&decision, CANARY_MCP_TOKEN),
        "expected decision to contain {CANARY_MCP_TOKEN}: {:?}",
        decision.run_analysis
    );
    assert!(
        decision_contains_token(&decision, CANARY_SKILL_TOKEN),
        "expected decision to contain {CANARY_SKILL_TOKEN}: {:?}",
        decision.run_analysis
    );
}

#[tokio::test]
async fn canary_mcp_server_handles_unknown_requests_and_notifications() {
    let (mcp_base, _mcp_state) = spawn_canary_mcp_server().await;
    let client = reqwest::Client::new();

    let discover_resp = client
        .post(&mcp_base)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 42,
            "method": "server/discover"
        }))
        .send()
        .await
        .expect("discover probe should connect");
    assert_eq!(discover_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        discover_resp
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok()),
        Some("canary-session-1")
    );
    let discover_json: Value = discover_resp.json().await.expect("valid json-rpc error");
    assert_eq!(discover_json["jsonrpc"], "2.0");
    assert_eq!(discover_json["id"], 42);
    assert_eq!(discover_json["error"]["code"], -32601);
    assert_eq!(discover_json["error"]["message"], "Method not found");

    let notify_resp = client
        .post(&mcp_base)
        .json(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }))
        .send()
        .await
        .expect("notification should connect");
    assert_eq!(notify_resp.status(), reqwest::StatusCode::ACCEPTED);
    assert!(notify_resp.text().await.unwrap().is_empty());
}
