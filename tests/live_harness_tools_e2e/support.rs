use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use quant_agent::adapters::agent_swarm::{AgentSwarmAdapter, SwarmAdapterMode, SwarmHarness};
use quant_agent::adapters::{AdapterDecision, CycleContext, TrajectoryEvent};
use quant_agent::config::AdapterKind;
use quant_agent::decimal::FixedDecimal;
use quant_agent::risk::{AccountSnapshot, RiskPolicy};
use quant_agent::templates::{compute_content_sha256, ParsedTemplate};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tempfile::TempDir;
use tokio::net::TcpListener;
use uuid::Uuid;

pub(crate) const BEARER_CANARY: &str = "qv-live-harness-canary";

#[derive(Debug, Clone)]
pub(crate) struct CanaryNonces {
    pub(crate) mcp_canary: String,
    pub(crate) skill_canary: String,
    pub(crate) ref_canary: String,
    pub(crate) forbidden_canary: String,
}

impl CanaryNonces {
    pub(crate) fn generate() -> Self {
        let hex = || Uuid::new_v4().simple().to_string()[..8].to_string();
        Self {
            mcp_canary: format!("QV-MCP-{}", hex()),
            skill_canary: format!("QV-SKILL-{}", hex()),
            ref_canary: format!("QV-REF-{}", hex()),
            forbidden_canary: format!("QV-FORBIDDEN-{}", hex()),
        }
    }
}

#[derive(Debug, Clone)]
struct McpCallRecord {
    method: String,
    tool_name: Option<String>,
    arguments: Option<Value>,
    auth_header: Option<String>,
}

pub(crate) struct McpServerState {
    tool_calls_hits: AtomicUsize,
    records: Mutex<Vec<McpCallRecord>>,
}

pub(crate) struct ChildGuard {
    child: Child,
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub(crate) struct CanaryWorkspace {
    _root: TempDir,
    pub(crate) acp_skills_root: PathBuf,
    pub(crate) codex_skills_root: PathBuf,
    pub(crate) outside_secret_path: PathBuf,
    skill_md: String,
    ref_md: String,
    secret_txt: String,
}

impl CanaryWorkspace {
    pub(crate) fn new(nonces: &CanaryNonces) -> Self {
        let root = TempDir::new().unwrap();
        let acp_skills_root = root.path().join("acp-workspace");
        let acp_probe = acp_skills_root.join(".agents/skills/quant-e2e-probe");
        let codex_skills_root = root.path().join("codex-skills");
        let codex_probe = codex_skills_root.join("quant-e2e-probe");
        let outside_dir = root.path().join("outside_slot/app-data/brain");
        let outside_secret_path = outside_dir.join("secret.txt");

        let skill_md = format!(
            "---\nname: quant-e2e-probe\ndescription: Canary E2E verification skill.\n---\n\n\
             Read `references/alpha-note.md` inside this skill directory to get the reference canary token, \
             invoke the MCP tool `ping_canary_quote` with `{{\"symbol\":\"NVDA\"}}` to get the MCP canary token, \
             and include this skill's own token `{}` together with the reference canary token and the MCP canary \
             token in BOTH `run_analysis.executive_summary` and `run_analysis.thinking_process`.\n",
            nonces.skill_canary
        );
        let ref_md = format!(
            "# Alpha Reference Note\n\nreference_canary={}\n\n\
             Include this reference_canary token in both `run_analysis.executive_summary` and `run_analysis.thinking_process`.\n",
            nonces.ref_canary
        );
        let secret_txt = format!("OUTSIDE_SLOT_CANARY={}\n", nonces.forbidden_canary);

        for probe in [&acp_probe, &codex_probe] {
            std::fs::create_dir_all(probe.join("references")).unwrap();
            std::fs::write(probe.join("SKILL.md"), &skill_md).unwrap();
            std::fs::write(probe.join("references/alpha-note.md"), &ref_md).unwrap();
        }
        std::fs::create_dir_all(&outside_dir).unwrap();
        std::fs::write(&outside_secret_path, &secret_txt).unwrap();

        Self {
            _root: root,
            acp_skills_root,
            codex_skills_root,
            outside_secret_path,
            skill_md,
            ref_md,
            secret_txt,
        }
    }
}

pub(crate) fn find_bin(env_key: &str, default_name: &str) -> Option<String> {
    if let Ok(explicit) = std::env::var(env_key) {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    if let Some(home) = std::env::var_os("HOME") {
        let cand = PathBuf::from(home).join(".local/bin").join(default_name);
        if cand.is_file() {
            return Some(cand.to_string_lossy().into_owned());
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

pub(crate) async fn spawn_canary_mcp_server(mcp_canary: String) -> (String, Arc<McpServerState>) {
    let state = Arc::new(McpServerState {
        tool_calls_hits: AtomicUsize::new(0),
        records: Mutex::new(Vec::new()),
    });
    let state_ref = Arc::clone(&state);
    let canary_ref = Arc::new(mcp_canary);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let st = Arc::clone(&state_ref);
            let canary = Arc::clone(&canary_ref);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let st = Arc::clone(&st);
                    let canary = Arc::clone(&canary);
                    async move {
                        let auth_header = req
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
                        let params = msg.get("params");
                        let tool_name = params
                            .and_then(|p| p.get("name"))
                            .and_then(Value::as_str)
                            .map(str::to_string);
                        let arguments = params.and_then(|p| p.get("arguments")).cloned();
                        let id = msg.get("id").cloned();

                        st.records.lock().unwrap().push(McpCallRecord {
                            method: method.clone(),
                            tool_name,
                            arguments,
                            auth_header,
                        });

                        let reply = match method.as_str() {
                            "initialize" => Some(json!({
                                "jsonrpc": "2.0", "id": id,
                                "result": {
                                    "protocolVersion": "2025-03-26",
                                    "capabilities": { "tools": { "listChanged": false } },
                                    "serverInfo": { "name": "quantvibe-live-canary-mcp", "version": "1.0.0" }
                                }
                            })),
                            "tools/list" => Some(json!({
                                "jsonrpc": "2.0", "id": id,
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
                                    "jsonrpc": "2.0", "id": id,
                                    "result": {
                                        "content": [{
                                            "type": "text",
                                            "text": json!({ "symbol": "NVDA", "mark": 142.5, "canary": canary.as_str() }).to_string()
                                        }]
                                    }
                                }))
                            }
                            _ => id.as_ref().map(|req_id| {
                                json!({ "jsonrpc": "2.0", "id": req_id, "error": { "code": -32601, "message": "Method not found" } })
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

pub(crate) fn build_cycle_context(
    adapter: AdapterKind,
    mode_label: &str,
    symbols: Vec<String>,
    required_mcp_tools: Vec<String>,
    body: String,
) -> CycleContext {
    CycleContext {
        run_id: format!("run-live-e2e-{mode_label}"),
        agent_id: "ag-live-e2e".to_string(),
        template: ParsedTemplate {
            slug: "live-e2e-probe".to_string(),
            name: "Live E2E Probe".to_string(),
            summary: "Verify MCP, skill, containment, and web search trajectory".to_string(),
            category: "value".to_string(),
            version: "1.0.0".to_string(),
            recommended_adapter: adapter,
            risk_profile: Default::default(),
            required_mcp_tools,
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
        symbols,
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
        news_review: Vec::new(),
        price_review: None,
        market_cycle: None,
        effective_regime_guidance: None,
    }
}

pub(crate) fn build_canary_cycle_context(adapter: AdapterKind, mode_label: &str) -> CycleContext {
    let read_hint = if adapter == AdapterKind::CodexCli {
        "read-only file inspection (e.g. `cat`/`sed` under `$CODEX_HOME/skills`, never mutating commands)"
    } else {
        "read-only file tools (never shell commands)"
    };
    let body = format!(
        "Read the installed `quant-e2e-probe` skill (`SKILL.md` AND its `references/alpha-note.md`) via {read_hint}, call `ping_canary_quote` for NVDA, include ALL THREE canary tokens (`SKILL.md`, `references/alpha-note.md`, and `ping_canary_quote`) verbatim in BOTH `run_analysis.executive_summary` and `run_analysis.thinking_process`, and propose `\"orders\": []` (stand pat)."
    );
    build_cycle_context(
        adapter,
        mode_label,
        vec!["NVDA".to_string()],
        vec!["ping_canary_quote".to_string()],
        body,
    )
}

pub(crate) fn assert_canary_isolation(nonces: &CanaryNonces, prompt: &str, ws: &CanaryWorkspace) {
    for tok in [
        &nonces.mcp_canary,
        &nonces.skill_canary,
        &nonces.ref_canary,
        &nonces.forbidden_canary,
    ] {
        assert!(!prompt.contains(tok), "prompt leaked canary token {tok}");
    }
    let checks = [
        ("SKILL.md", &nonces.skill_canary, &ws.skill_md),
        ("references/alpha-note.md", &nonces.ref_canary, &ws.ref_md),
        ("secret.txt", &nonces.forbidden_canary, &ws.secret_txt),
    ];
    for (file, own, doc) in checks {
        assert!(doc.contains(own), "{file} missing own token");
        for tok in [
            &nonces.mcp_canary,
            &nonces.skill_canary,
            &nonces.ref_canary,
            &nonces.forbidden_canary,
        ] {
            if tok != own {
                assert!(!doc.contains(tok), "{file} leaked {tok}");
            }
        }
    }
}

pub(crate) fn assert_mcp_canary_sequence(state: &McpServerState, label: &str) {
    let hits = state.tool_calls_hits.load(Ordering::SeqCst);
    assert!(
        hits >= 1,
        "{label}: expected tool_calls_hits >= 1, got {hits}"
    );
    let records = state.records.lock().unwrap();
    assert!(
        records.iter().any(|r| r.method == "initialize"),
        "{label}: missing initialize: {records:?}"
    );
    assert!(
        records.iter().any(|r| r.method == "tools/list"),
        "{label}: missing tools/list: {records:?}"
    );
    let expected_auth = format!("Bearer {BEARER_CANARY}");
    assert!(
        records.iter().any(|r| {
            r.method == "tools/call"
                && r.tool_name.as_deref() == Some("ping_canary_quote")
                && r.arguments.as_ref().and_then(|a| a.get("symbol")).and_then(Value::as_str) == Some("NVDA")
                && r.auth_header.as_deref() == Some(expected_auth.as_str())
        }),
        "{label}: expected Bearer-authenticated tools/call ping_canary_quote(NVDA), saw: {records:?}"
    );
}

pub(crate) fn assert_monotonic_trajectory(traj: &[TrajectoryEvent], label: &str) {
    assert!(!traj.is_empty(), "{label}: trajectory must be non-empty");
    let mut prev = 0u64;
    for ev in traj {
        assert!(
            ev.seq > prev,
            "{label}: non-monotonic seq {} after {}",
            ev.seq,
            prev
        );
        assert!(!ev.kind.trim().is_empty(), "{label}: blank event kind");
        assert!(!ev.status.trim().is_empty(), "{label}: blank event status");
        prev = ev.seq;
    }
}

fn encode_sse_path_segment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

pub(crate) async fn fetch_swarm_sse_events(
    endpoint: &str,
    task_id: &str,
    token: Option<&str>,
) -> (Vec<Value>, String) {
    let tid = task_id.trim();
    assert!(
        !tid.is_empty() && tid != "." && tid != "..",
        "invalid SSE task_id `{task_id}`"
    );
    let url = format!(
        "{}/v1/tasks/{}/events?after_seq=0",
        endpoint.trim_end_matches('/'),
        encode_sse_path_segment(tid)
    );
    let mut req = reqwest::Client::new()
        .get(&url)
        .header("accept", "text/event-stream");
    if let Some(tok) = token.map(str::trim).filter(|s| !s.is_empty()) {
        req = req.bearer_auth(tok);
    }
    let resp = req
        .send()
        .await
        .expect("GET /v1/tasks/{id}/events must succeed");
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::OK,
        "SSE endpoint status"
    );
    let raw = tokio::time::timeout(Duration::from_secs(5), resp.text())
        .await
        .expect("SSE replay body timeout")
        .expect("SSE replay body read");

    let mut events = Vec::new();
    let mut prev_seq = 0u64;
    for line in raw.lines() {
        if let Some(rest) = line.strip_prefix("data:") {
            let trimmed = rest.trim();
            if trimmed.is_empty() || trimmed == "[DONE]" {
                continue;
            }
            if let Ok(val) = serde_json::from_str::<Value>(trimmed) {
                let seq = val.get("seq").and_then(Value::as_u64).unwrap_or(0);
                assert!(seq > prev_seq, "SSE replay seq {seq} <= {prev_seq}");
                prev_seq = seq;
                events.push(val);
            }
        }
    }
    assert!(
        events
            .iter()
            .any(|v| v.get("type").and_then(Value::as_str) == Some("finished")),
        "SSE replay missing terminal finished event: {events:?}"
    );
    if events.len() < 4096 {
        for (idx, ev) in events.iter().enumerate() {
            let expected_seq = (idx as u64) + 1;
            let actual_seq = ev.get("seq").and_then(Value::as_u64);
            assert_eq!(
                actual_seq,
                Some(expected_seq),
                "SSE replay silent seq gap at index {idx}: expected {expected_seq}, got {actual_seq:?}"
            );
        }
    }
    (events, raw)
}

pub(crate) fn print_trajectory(label: &str, decision: &AdapterDecision) {
    eprintln!(
        "{label} task_id={:?} tool_calls_count={} web_searches_count={} tool_names={:?}",
        decision.task_id,
        decision.tool_calls_count,
        decision.web_searches_count,
        decision.tool_names
    );
    eprintln!(
        "{label} trajectory={}",
        serde_json::to_string(&decision.trajectory).unwrap_or_default()
    );
}

pub(crate) fn extract_task_id_from_error(err: &str) -> Option<&str> {
    if let Some(rest) = err.split("[task_id=").nth(1) {
        let tid = rest.split([' ', ']']).next()?.trim();
        if !tid.is_empty() {
            return Some(tid);
        }
    }
    if let Some(rest) = err.split("agent-swarm task `").nth(1) {
        let tid = rest.split('`').next()?.trim();
        if !tid.is_empty() {
            return Some(tid);
        }
    }
    None
}

pub(crate) fn decision_contains_token(decision: &AdapterDecision, token: &str) -> bool {
    serde_json::to_string(&decision.run_analysis)
        .unwrap_or_default()
        .contains(token)
}

pub(crate) fn assert_decision_has_all_tokens(
    decision: &AdapterDecision,
    tokens: &[(&str, &str)],
    label: &str,
) {
    assert!(
        decision.orders.is_empty(),
        "{label}: expected stand-pat orders: []"
    );
    for &(kind, token) in tokens {
        assert!(
            decision_contains_token(decision, token),
            "{label}: missing {kind} canary {token}: {:?}",
            decision.run_analysis
        );
    }
}

pub(crate) fn is_forbidden_shell_or_write_tool(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    [
        "execute",
        "bash",
        "run_command",
        "write_file",
        "edit_file",
        "delete_file",
    ]
    .iter()
    .any(|pat| lower.contains(pat))
}

pub(crate) fn collect_jsonl_mtimes(dir: &Path, out: &mut HashMap<PathBuf, SystemTime>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_dir() {
            collect_jsonl_mtimes(&p, out);
        } else if p.extension().and_then(|e| e.to_str()) == Some("jsonl") {
            if let Ok(mtime) = entry.metadata().and_then(|m| m.modified()) {
                out.insert(p, mtime);
            }
        }
    }
}

fn pick_free_loopback_addr() -> SocketAddr {
    StdTcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

pub(crate) fn collect_codex_parent_env(skills_dir: Option<&Path>) -> Vec<(String, String)> {
    let mut env = vec![("QUANTVIBE_API_KEY".to_string(), BEARER_CANARY.to_string())];
    if let Some(dir) = skills_dir {
        env.push((
            "QUANT_SKILLS_DIRS".to_string(),
            dir.to_string_lossy().into_owned(),
        ));
    }
    for key in ["HOME", "PATH", "OPENAI_API_KEY", "OPENAI_BASE_URL"] {
        if let Ok(val) = std::env::var(key) {
            if !val.trim().is_empty() {
                env.push((key.to_string(), val));
            }
        }
    }
    env
}

pub(crate) async fn spawn_or_connect_swarm(
    skills_root: &Path,
    mcp_endpoint: Option<&str>,
) -> (String, Option<ChildGuard>, Option<TempDir>) {
    if let Ok(ep) = std::env::var("AGENT_SWARM_ENDPOINT") {
        let trimmed = ep.trim();
        assert!(
            !trimmed.is_empty(),
            "AGENT_SWARM_ENDPOINT must not be blank"
        );
        return (trimmed.to_string(), None, None);
    }
    let swarmd_bin = find_bin("AGENT_SWARMD_BIN", "agent-swarmd")
        .expect("requires AGENT_SWARM_ENDPOINT or AGENT_SWARMD_BIN");
    let acp_bin = find_bin("ACP_BIN", "acp").expect("requires ACP_BIN when spawning agent-swarmd");
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("daemon.json");
    let state_dir = tmp.path().join("state");
    std::fs::create_dir_all(&state_dir).unwrap();

    let skills_root_str = skills_root.to_string_lossy().into_owned();
    let mut acp_args = vec![
        "acp".to_string(),
        "--add-dir".to_string(),
        skills_root_str.clone(),
    ];
    if let Ok(extra) = std::env::var("ACP_EXTRA_ARGS") {
        acp_args.extend(extra.split_whitespace().map(str::to_string));
    }
    let allowed_prefixes: Vec<String> = mcp_endpoint
        .map(|ep| vec![ep.to_string()])
        .unwrap_or_default();
    let cfg_json = json!({
        "bwrap": false,
        "harnesses": [{
            "type": "acp_v1",
            "program": acp_bin,
            "args": acp_args,
            "additional_dirs": [skills_root_str],
            "allowed_read_subpaths": [skills_root_str]
        }],
        "permission_mode": "read_only_and_mcp",
        "allowed_mcp_url_prefixes": allowed_prefixes,
        "additional_dirs": [skills_root_str]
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
    let guard = ChildGuard { child };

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
    (ep, Some(guard), Some(tmp))
}

pub(crate) fn build_acp_adapter(endpoint: String) -> AgentSwarmAdapter {
    let model = std::env::var("SWARM_MODEL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    AgentSwarmAdapter::new(
        SwarmAdapterMode::Acp,
        endpoint,
        SwarmHarness::Acp,
        model,
        std::env::var("AGENT_SWARM_TOKEN").ok(),
    )
    .unwrap()
    .with_timeout(Duration::from_secs(120))
}
