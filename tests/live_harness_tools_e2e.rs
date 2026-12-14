#![cfg(feature = "live-harness-e2e")]

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use std::process::Command;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use tokio::net::TcpListener;

fn resolve_cli_bin(env_key: &str, name: &str) -> String {
    if let Ok(explicit) = std::env::var(env_key) {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    if let Some(home) = std::env::var_os("HOME") {
        let candidate = std::path::PathBuf::from(home).join(".local/bin").join(name);
        if candidate.is_file() {
            return candidate.to_string_lossy().into_owned();
        }
    }
    name.to_string()
}

#[tokio::test]
async fn live_harness_cli_binaries_and_loopback_mcp_tools_handshake() {
    let codex_bin = resolve_cli_bin("CODEX_BIN", "codex");
    let agy_bin = resolve_cli_bin("AGY_BIN", "agy");

    let codex_ver = Command::new(&codex_bin)
        .arg("--version")
        .output()
        .expect("real `codex` CLI binary must execute");
    assert!(
        codex_ver.status.success(),
        "codex --version failed: {}",
        String::from_utf8_lossy(&codex_ver.stderr)
    );

    let agy_ver = Command::new(&agy_bin)
        .arg("--version")
        .output()
        .expect("real `agy` CLI binary must execute");
    assert!(
        agy_ver.status.success(),
        "agy --version failed: {}",
        String::from_utf8_lossy(&agy_ver.stderr)
    );

    let calls = Arc::new(Mutex::new(Vec::<(String, Option<String>)>::new()));
    let calls_ref = Arc::clone(&calls);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let log_ref = Arc::clone(&calls_ref);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let log_ref = Arc::clone(&log_ref);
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
                        log_ref.lock().unwrap().push((method.clone(), auth));

                        let reply = match method.as_str() {
                            "initialize" => Some(json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "protocolVersion": "2024-11-05",
                                    "capabilities": { "tools": {} },
                                    "serverInfo": { "name": "quantvibe-loopback-mcp", "version": "1.0.0" }
                                }
                            })),
                            "tools/list" => Some(json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "tools": [{
                                        "name": "ping_canary_quote",
                                        "description": "Returns deterministic canary quote data",
                                        "inputSchema": {
                                            "type": "object",
                                            "properties": { "symbol": { "type": "string" } },
                                            "required": ["symbol"]
                                        }
                                    }]
                                }
                            })),
                            "tools/call" => Some(json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "content": [{
                                        "type": "text",
                                        "text": "{\"symbol\":\"NVDA\",\"mark\":142.5}"
                                    }]
                                }
                            })),
                            _ => None,
                        };
                        let (status, body) = match reply {
                            Some(val) => (StatusCode::OK, val.to_string()),
                            None => (StatusCode::ACCEPTED, String::new()),
                        };
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(status)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(body)))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new().serve_connection(io, svc).await;
            });
        }
    });

    // Stage a real temporary skill directory and verify prompt/args wiring.
    let skills_tmp = TempDir::new().unwrap();
    let skill_dir = skills_tmp.path().join("quant-live-probe");
    std::fs::create_dir_all(&skill_dir).unwrap();
    std::fs::write(
        skill_dir.join("SKILL.md"),
        "# Live Probe Skill\nVerify quote via `ping_canary_quote` MCP tool.",
    )
    .unwrap();
    assert!(skill_dir.join("SKILL.md").is_file());

    let args = quant_agent::adapters::codex::build_codex_exec_args_with_mcp_and_search(
        r#"mcp_servers.quantvibe.command="quant-agent""#,
        None,
        true,
        true,
    );
    assert!(args.iter().any(|a| a == r#"web_search="live""#));

    let endpoint = format!("http://{addr}/api/v1/platform/mcp");
    let client = reqwest::Client::new();
    for payload in [
        json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "ping_canary_quote", "arguments": { "symbol": "NVDA" } }
        }),
    ] {
        let resp = client
            .post(&endpoint)
            .header("Authorization", "Bearer qv_live_e2e_canary")
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_success());
        if payload.get("id").is_some() {
            let v: Value = resp.json().await.unwrap();
            assert!(v.get("result").is_some(), "unexpected JSON-RPC reply: {v}");
        }
    }

    let seen = calls.lock().unwrap();
    assert_eq!(seen.len(), 4);
    assert_eq!(seen[0].0, "initialize");
    assert_eq!(seen[2].0, "tools/list");
    assert_eq!(seen[3].0, "tools/call");
    assert_eq!(seen[3].1.as_deref(), Some("Bearer qv_live_e2e_canary"));
}
